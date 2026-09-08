"""Tests for tradebot.backtest.validation_runner (Phase 9 Task 5)."""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import threading
from concurrent.futures import Future, ProcessPoolExecutor, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from tradebot.backtest.artifact_reader import ArtifactIntegrityError
from tradebot.backtest.artifacts import BacktestRunProvenance, build_run_id
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.runner import (
    CapitalSafetyIneligibilityEvidence,
    _capital_safety_evidence_digest,
    _load_backtest_config,
    _load_run_provenance,
)
from tradebot.backtest.validation_models import (
    CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
    CAPITAL_SAFETY_SIDECAR_FILENAME,
    CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION,
    ValidationCandidateIneligibility,
    ValidationRunReceipt,
    build_validation_candidate_ineligibility,
    validation_candidate_scope_digest,
)
from tradebot.backtest.validation_runner import (
    ValidationRunError,
    ValidationRunner,
    ValidationRunRequest,
    build_validation_run_key,
    hash_config_file,
    hash_materialized_data,
    hash_runtime_config_dir,
)
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config, load_settings
from tradebot.execution.admission.risk_context_service import RiskContextService

NOW = datetime(2026, 1, 2, 14, 30, tzinfo=UTC)
_REPLAY_START = NOW - timedelta(days=1)
_REPLAY_END = NOW + timedelta(days=1)


@pytest.fixture(autouse=True)
def _reset_risk_context_service():
    yield
    RiskContextService._reset_for_testing()


def _default_provenance() -> BacktestRunProvenance:
    return BacktestRunProvenance(
        settings=load_settings(DEFAULT_CONFIG_DIR),
        risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
        strategy_configs=(),
    )


def _write_backtest_config(tmp_path: Path, name: str, **fields: object) -> Path:
    path = tmp_path / name
    path.write_text(yaml.safe_dump(fields) if fields else "{}\n", encoding="utf-8")
    return path


def _bar_payload(symbol: str, index: int) -> dict:
    start = NOW + timedelta(minutes=index)
    return {
        "symbol": symbol,
        "timeframe": {"amount": 1, "unit": "minute", "anchor": "calendar"},
        "start": start.isoformat(),
        "end": (start + timedelta(minutes=1)).isoformat(),
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.5,
        "volume": 1000.0,
    }


def _write_bars(tmp_path: Path, name: str, count: int, symbol: str = "SPY") -> Path:
    path = tmp_path / name
    payloads = [_bar_payload(symbol, i) for i in range(count)]
    path.write_text("\n".join(json.dumps(p) for p in payloads) + "\n", encoding="utf-8")
    return path


def _runtime_config_dir(tmp_path: Path, name: str = "runtime-config") -> Path:
    """A local runtime config dir copying the real committed
    settings.yaml/risk.yaml verbatim with an empty strategies/ subdirectory
    -- every real committed strategy remains `enabled: false`, so
    run_backtest composes zero strategies and completes almost instantly."""
    config_dir = tmp_path / name
    (config_dir / "strategies").mkdir(parents=True)
    (config_dir / "settings.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (config_dir / "risk.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    return config_dir


def _make_request(
    tmp_path: Path,
    *,
    name_suffix: str,
    symbol: str = "SPY",
    bar_count: int = 2,
    score_start: datetime | None = None,
    score_end: datetime | None = None,
) -> ValidationRunRequest:
    inputs_dir = tmp_path / f"inputs-{name_suffix}"
    inputs_dir.mkdir()
    config_path = _write_backtest_config(inputs_dir, "config.yaml", starting_cash="10000.00")
    data_path = _write_bars(inputs_dir, "data.jsonl", bar_count, symbol=symbol)
    runtime_dir = _runtime_config_dir(inputs_dir)
    run_key = build_validation_run_key(
        strategy_name=f"strategy-{name_suffix}",
        validation_policy_sha256="a" * 64,
        dataset_manifest_sha256="b" * 64,
        fold_sha256="c" * 64,
        candidate_hash="d" * 64,
        backtest_config=BacktestConfig.model_validate(
            yaml.safe_load(config_path.read_text(encoding="utf-8"))
        ),
        config_sha256=hash_config_file(config_path),
        data_sha256=hash_materialized_data((data_path,)),
        runtime_config_sha256=hash_runtime_config_dir(runtime_dir),
        cost_multiplier=1,
        provenance=_default_provenance(),
        run_stage="training" if score_start is None else "outer_oos",
        replay_start=_REPLAY_START,
        replay_end=_REPLAY_END,
        score_start=score_start,
        score_end=score_end,
    )
    return ValidationRunRequest(
        run_key=run_key,
        config_path=config_path,
        data_paths=(data_path,),
        runtime_config_dir=runtime_dir,
        score_start=score_start,
        score_end=score_end,
    )


def _thread_runner(tmp_path: Path, output_name: str = "out") -> ValidationRunner:
    """A ValidationRunner backed by a ThreadPoolExecutor -- still launches
    every candidate as a genuine `scripts/run_backtest.py` subprocess (see
    `_run_candidate_subprocess`), but keeps tests fast and lets tests
    monkeypatch/instrument that module-level function directly, since
    threads (unlike ProcessPoolExecutor workers) share this test process."""
    return ValidationRunner(
        tmp_path / output_name, max_workers=2, executor_factory=lambda: ThreadPoolExecutor(2)
    )


def _valid_capital_safety_evidence(**overrides: object) -> CapitalSafetyIneligibilityEvidence:
    entry_decision_time = datetime(2026, 1, 2, tzinfo=UTC)
    fields = (
        dict(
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
        | overrides
    )
    digest = _capital_safety_evidence_digest(
        CapitalSafetyIneligibilityEvidence.model_construct(evidence_digest="0" * 64, **fields)
    )
    return CapitalSafetyIneligibilityEvidence(evidence_digest=digest, **fields)


def _expected_run_id_for_request(request: ValidationRunRequest) -> str:
    """The exact run_id `scripts/run_backtest.py` itself would derive for
    `request`'s own config/data/runtime-config/score-window inputs -- reused
    by tests to build a genuinely self-consistent (or deliberately
    mismatched) capital-safety sidecar without launching a real subprocess."""
    config = _load_backtest_config(request.config_path)
    provenance = _load_run_provenance(request.runtime_config_dir)
    return build_run_id(
        config=config,
        data_paths=request.data_paths,
        provenance=provenance,
        score_start=request.score_start,
        score_end=request.score_end,
    )


def _capital_safety_sidecar_payload(
    run_id: str,
    evidence: CapitalSafetyIneligibilityEvidence,
    *,
    validation_run_key_digest: str | None = None,
    validation_candidate_hash: str | None = None,
) -> dict:
    """Mirrors `scripts.run_backtest._capital_safety_sidecar_payload`'s own
    canonical content_hash convention exactly, without importing the CLI
    module (this test module already exercises the parent side only).
    `validation_run_key_digest`/`validation_candidate_hash` default to
    `None` (the standalone-CLI-invocation shape); callers exercising the
    real validation-run binding pass the requesting candidate's own
    `run_key.digest`/`run_key.candidate_hash` explicitly."""
    fields = {
        "schema_version": CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION,
        "run_id": run_id,
        "validation_run_key_digest": validation_run_key_digest,
        "validation_candidate_hash": validation_candidate_hash,
        "evidence": evidence.model_dump(mode="json"),
    }
    content_hash = hashlib.sha256(
        json.dumps(fields, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return {**fields, "content_hash": content_hash}


def _write_sidecar_payload(output_dir: Path, payload: dict) -> None:
    (output_dir / CAPITAL_SAFETY_SIDECAR_FILENAME).write_text(
        json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8"
    )


def _fake_subprocess_run(returncode: int, populate_output_dir):
    """A `subprocess.run` replacement for `tradebot.backtest.validation_
    runner.subprocess.run` -- extracts the real `--output` directory from
    the exact argv `_run_candidate_subprocess` built, lets `populate_output_
    dir` write whatever a real `scripts/run_backtest.py` process would have
    written there, and returns a `completed_process`-shaped stand-in with
    `returncode`/`stdout`/`stderr`. Never launches a real subprocess -- these
    tests exercise the parent-side sidecar parsing/validation logic only,
    since the real CLI-side transport is already covered by
    tests/backtest/test_runner.py's own `TestCliCapitalSafetyIneligibleSidecar`."""

    def _run(argv: list[str], **_kwargs: object) -> SimpleNamespace:
        output_dir = Path(argv[argv.index("--output") + 1])
        output_dir.mkdir(parents=True, exist_ok=True)
        populate_output_dir(output_dir)
        return SimpleNamespace(returncode=returncode, stdout="", stderr="")

    return _run


def _make_scoped_requests(
    tmp_path: Path, *, name_suffix: str, count: int, candidate_hash: str = "d" * 64
) -> tuple[ValidationRunRequest, ...]:
    """`count` distinct requests (different `cost_multiplier`, therefore
    different `run_key.digest`) that all share one identical candidate
    scope (identical `strategy_name`/`candidate_hash`/policy/dataset/
    runtime-config authorities) -- Task 8 aggregation seam fixture."""
    inputs_dir = tmp_path / f"scoped-inputs-{name_suffix}"
    inputs_dir.mkdir()
    config_path = _write_backtest_config(inputs_dir, "config.yaml", starting_cash="10000.00")
    data_path = _write_bars(inputs_dir, "data.jsonl", 2, symbol="SPY")
    runtime_dir = _runtime_config_dir(inputs_dir)
    requests = []
    for index in range(count):
        run_key = build_validation_run_key(
            strategy_name=f"strategy-scoped-{name_suffix}",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash=candidate_hash,
            backtest_config=BacktestConfig.model_validate(
                yaml.safe_load(config_path.read_text(encoding="utf-8"))
            ),
            config_sha256=hash_config_file(config_path),
            data_sha256=hash_materialized_data((data_path,)),
            runtime_config_sha256=hash_runtime_config_dir(runtime_dir),
            cost_multiplier=index + 1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        requests.append(
            ValidationRunRequest(
                run_key=run_key,
                config_path=config_path,
                data_paths=(data_path,),
                runtime_config_dir=runtime_dir,
            )
        )
    return tuple(requests)


def _fake_receipt(run_key) -> ValidationRunReceipt:
    return ValidationRunReceipt(
        run_key=run_key, run_dir=Path("runs") / run_key.digest, result_hash="f" * 64
    )


def _fake_ineligibility(
    run_key, *, terminal_authority_sha256: str = "f" * 64, **evidence_overrides: object
) -> ValidationCandidateIneligibility:
    evidence = _valid_capital_safety_evidence(**evidence_overrides)
    return build_validation_candidate_ineligibility(
        run_key=run_key,
        run_id=f"run-{run_key.digest[:16]}",
        sidecar_content_hash="9" * 64,
        evidence=evidence,
        captured_at=datetime(2026, 1, 2, 3, tzinfo=UTC),
        terminal_authority_sha256=terminal_authority_sha256,
    )


def _canned_run_candidate_subprocess(outcomes: dict):
    """A `_run_candidate_subprocess` replacement keyed by `run_key.digest`
    -- returns each request's own canned outcome without touching disk or
    launching a real subprocess."""

    def _fake(request: ValidationRunRequest, **_kwargs: object):
        return outcomes[request.run_key.digest]

    return _fake


def _finalize_pending_cancellation(future: Future) -> None:
    """`Future.cancel()` alone only transitions a still-`PENDING` future to
    plain `CANCELLED` and invokes its own `_done_callbacks` -- it never
    notifies `as_completed`'s/`wait()`'s own internal waiter (only
    `set_running_or_notify_cancel`, the step a real Executor's worker thread
    performs the instant it picks up a task, does that: transitions
    `CANCELLED` to `CANCELLED_AND_NOTIFIED` and calls `waiter.add_cancelled`
    for every registered waiter). A bare, held `Future()` that this fake
    executor never hands to any worker thread would therefore sit
    permanently in plain `CANCELLED` once `ValidationRunner.run` cancels it
    -- `as_completed`'s own completion loop, still blocked waiting on that
    exact waiter's `threading.Event`, would then hang forever, since nothing
    would ever perform that missing notification step. Registered via
    `add_done_callback` on every held future (invoked synchronously, in the
    cancelling thread, the instant `cancel()` succeeds -- see
    `Future.cancel`'s own call to `self._invoke_callbacks()`), this performs
    exactly that missing transition, mirroring what a real executor's worker
    loop does when it discovers a cancelled task before ever starting it."""
    if future.cancelled():
        future.set_running_or_notify_cancel()


_LATE_DIGEST_CONSUMPTION_TIMEOUT_SECONDS = 5.0


class _ConsumptionSignalingFuture(Future):
    """A `Future` whose own `result()` sets `consumed_event` the instant the
    caller (`ValidationRunner.run`'s own completion loop, at its own
    `future.result()` call) has actually retrieved this future's outcome --
    whether that call returns normally or re-raises this future's stored
    exception -- never merely when `set_result`/`set_exception` was called on
    it. This is the exact, explicit handshake a `late_digests` worker (see
    `_ImmediateExecutor`) waits on: `set_result`/`set_exception` alone proves
    only that *this* future finished computing, never that the *other*,
    designated immediate future's outcome was actually consumed by the
    single-threaded completion loop -- only this future's own `result()`
    call proves that."""

    def __init__(self, consumed_event: threading.Event) -> None:
        super().__init__()
        self._consumed_event = consumed_event

    def result(self, timeout: float | None = None) -> object:
        try:
            return super().result(timeout)
        finally:
            self._consumed_event.set()


class _ImmediateExecutor:
    """A fake `Executor` (Task 8 aggregation cancellation determinism):
    `submit` runs `fn` synchronously on the calling thread and returns an
    already-done `Future`, except for requests whose own `run_key.digest`
    is in `held_digests` -- for those, `submit` returns a bare, genuinely
    never-started `Future()` that the test can inspect directly, with no
    background thread and therefore no race between this module's own
    cancellation attempt and a worker actually starting that request. Every
    held future carries `_finalize_pending_cancellation` as a done callback
    so a `ValidationRunner.run`-issued `.cancel()` still correctly wakes any
    blocked `as_completed` waiter (see that function's own docstring) --
    without it, `test_terminal_discovery_cancels_a_not_yet_started_same_
    scope_pending_future` deadlocks the entire suite instead of failing.

    A digest in `late_digests` (P2-3 remediation, "late same-scope success
    suppression") is instead marked `RUNNING` synchronously, inside this
    exact `submit` call -- so this module's own best-effort `future.cancel()`
    deterministically fails, the same as a real in-flight worker -- and only
    then handed to a background thread. `RUNNING` alone only guarantees this
    future is never misclassified as already-done at `as_completed`'s own
    initial finished/pending partition; it does *not* guarantee the
    single-threaded completion loop has actually finished *processing* the
    other, immediate future's outcome by the time this background thread
    would otherwise call `fn` and publish its own result -- `fn` may return
    near-instantly, so without an explicit handshake this thread could race
    ahead of, and complete before, the loop's own `future.result()` call on
    the immediate future. Every non-late, non-held ("immediate") future
    returned by this class is therefore a `_ConsumptionSignalingFuture`
    sharing this executor's own `self._consumed_event`, and every
    `late_digests` background thread blocks on that exact `Event`, with a
    bounded `_LATE_DIGEST_CONSUMPTION_TIMEOUT_SECONDS` timeout, *before*
    calling `fn` -- so it can only ever call `fn`/publish its result strictly
    after the immediate future's outcome was actually retrieved (whether it
    returned or raised) by `ValidationRunner.run`'s own completion loop,
    never merely after that outcome was computed. A timed-out wait never
    hangs the suite: it fails this future closed with a clear
    `AssertionError` and is also re-raised from `__exit__` so the real defect
    (a broken handshake) is never silently swallowed as an ordinary test
    failure inside `runner.run(...)`."""

    def __init__(
        self, held_digests: frozenset = frozenset(), late_digests: frozenset = frozenset()
    ) -> None:
        self._held_digests = held_digests
        self._late_digests = late_digests
        self.held_futures: dict[str, Future] = {}
        self._late_threads: list[threading.Thread] = []
        self._consumed_event = threading.Event()
        self._late_wait_timeouts: list[str] = []

    def submit(self, fn, request: ValidationRunRequest, **kwargs: object) -> Future:
        digest = request.run_key.digest
        if digest in self._held_digests:
            future: Future = Future()
            future.add_done_callback(_finalize_pending_cancellation)
            self.held_futures[digest] = future
            return future
        if digest in self._late_digests:
            future = Future()
            future.set_running_or_notify_cancel()

            def _run_late() -> None:
                consumed = self._consumed_event.wait(
                    timeout=_LATE_DIGEST_CONSUMPTION_TIMEOUT_SECONDS
                )
                if not consumed:
                    self._late_wait_timeouts.append(digest)
                    future.set_exception(
                        AssertionError(
                            f"late_digests worker for digest {digest!r} timed out after "
                            f"{_LATE_DIGEST_CONSUMPTION_TIMEOUT_SECONDS}s waiting for the "
                            "designated immediate future's result() to be consumed by "
                            "ValidationRunner.run's completion loop -- the consumption "
                            "handshake never fired"
                        )
                    )
                    return
                try:
                    result = fn(request, **kwargs)
                except BaseException as exc:  # noqa: BLE001 - propagated via the future
                    future.set_exception(exc)
                else:
                    future.set_result(result)

            thread = threading.Thread(target=_run_late, daemon=True)
            self._late_threads.append(thread)
            thread.start()
            return future
        future = _ConsumptionSignalingFuture(self._consumed_event)
        try:
            result = fn(request, **kwargs)
        except BaseException as exc:  # noqa: BLE001 - propagated via the future, not swallowed
            future.set_exception(exc)
        else:
            future.set_result(result)
        return future

    def __enter__(self) -> _ImmediateExecutor:
        return self

    def __exit__(self, *exc_info: object) -> bool:
        for thread in self._late_threads:
            thread.join(timeout=5)
            assert not thread.is_alive(), (
                "_ImmediateExecutor late-completion thread did not finish within the 5s bounded "
                "join -- treat as a deadlock, never let the suite hang waiting on it"
            )
        assert not self._late_wait_timeouts, (
            "late_digests worker(s) "
            f"{self._late_wait_timeouts!r} timed out waiting for the consumption handshake -- "
            "the designated immediate future's result() was never retrieved by "
            "ValidationRunner.run's completion loop within "
            f"{_LATE_DIGEST_CONSUMPTION_TIMEOUT_SECONDS}s"
        )
        return False

    def shutdown(self, wait: bool = True) -> None:
        return None


class TestBuildValidationRunKey:
    def test_deterministic_for_identical_inputs(self) -> None:
        config = BacktestConfig()
        provenance = _default_provenance()
        first = build_validation_run_key(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=config,
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=provenance,
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        second = build_validation_run_key(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=config,
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=provenance,
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        assert first == second
        assert first.digest == second.digest

    @pytest.mark.parametrize(
        "field,value",
        [
            ("candidate_hash", "e" * 64),
            ("fold_sha256", "f" * 64),
            ("cost_multiplier", 2),
            ("strategy_name", "other_strategy"),
            ("config_sha256", "6" * 64),
            ("data_sha256", "3" * 64),
            ("runtime_config_sha256", "4" * 64),
        ],
    )
    def test_changing_any_identity_field_changes_the_digest(self, field, value) -> None:
        base_kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**base_kwargs)
        base_kwargs[field] = value
        changed = build_validation_run_key(**base_kwargs)
        assert baseline.digest != changed.digest

    def test_provenance_content_change_changes_the_digest(self) -> None:
        base_kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        settings = load_settings(DEFAULT_CONFIG_DIR)
        risk_config = load_risk_config(DEFAULT_CONFIG_DIR)
        baseline = build_validation_run_key(
            provenance=BacktestRunProvenance(
                settings=settings, risk_config=risk_config, strategy_configs=()
            ),
            **base_kwargs,
        )
        from tradebot.core.config import StrategyConfig

        strategy = StrategyConfig.model_validate(
            yaml.safe_load(
                (DEFAULT_CONFIG_DIR / "strategies" / "spy_mean_reversion.yaml").read_text(
                    encoding="utf-8"
                )
            )
        )
        changed = build_validation_run_key(
            provenance=BacktestRunProvenance(
                settings=settings, risk_config=risk_config, strategy_configs=(strategy,)
            ),
            **base_kwargs,
        )
        assert baseline.digest != changed.digest
        assert baseline.provenance_version != changed.provenance_version
        assert baseline.engine_version == changed.engine_version

    def test_engine_version_changes_when_a_strategy_file_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """ValidationRunKey.engine_version must hash the full transitive
        shared-path source, including every tradebot/strategies/*.py file
        -- proven by perturbing exactly one strategy file's own bytes
        (through a Path.read_bytes monkeypatch, never a real edit to a
        forbidden-path file) and showing the digest moves, independent of
        any schema-version constant."""
        import pathlib

        import tradebot.strategies.mean_reversion as mean_reversion_module

        target = Path(inspect.getsourcefile(mean_reversion_module)).resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_engine_version_changes_when_a_risk_submodule_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """engine_version must hash every tradebot/risk/*.py submodule
        risk_context_service actually imports -- proven by perturbing
        exactly one risk submodule's own bytes (through a Path.read_bytes
        monkeypatch, never a real edit to a forbidden-path file)."""
        import pathlib

        import tradebot.risk.daily_loss_guard as daily_loss_guard_module

        target = Path(inspect.getsourcefile(daily_loss_guard_module)).resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_risk_submodules_imported_by_is_discovered_never_hardcoded(self) -> None:
        """The exact 9 tradebot/risk/*.py submodules the v1 audit named
        (daily_loss_guard, drawdown_guard, control_state, atr_stop_sizing,
        position_limits, spy_qqq_open_risk_guard, account_exclusivity,
        atr_evidence_authority, broker_snapshot_authority) must each be
        discovered by parsing risk_context_service's own real imports --
        never a hand-picked literal list this test could drift from."""
        import tradebot.backtest.validation_runner as validation_runner_module

        discovered = validation_runner_module._risk_submodules_imported_by(
            "tradebot.execution.admission.risk_context_service"
        )
        expected_minimum = {
            "tradebot.risk.daily_loss_guard",
            "tradebot.risk.drawdown_guard",
            "tradebot.risk.control_state",
            "tradebot.risk.atr_stop_sizing",
            "tradebot.risk.position_limits",
            "tradebot.risk.spy_qqq_open_risk_guard",
            "tradebot.risk.account_exclusivity",
            "tradebot.risk.atr_evidence_authority",
            "tradebot.risk.broker_snapshot_authority",
        }
        assert expected_minimum <= set(discovered)

    def test_strategy_source_module_names_covers_every_committed_strategy_file(self) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        discovered = set(validation_runner_module._strategy_source_module_names())
        assert "tradebot.strategies.mean_reversion" in discovered
        assert "tradebot.strategies.momentum_breakout" in discovered
        assert "tradebot.strategies.trend_following" in discovered
        assert "tradebot.strategies.base" in discovered
        assert not any(name.endswith(".__init__") for name in discovered)

    def test_engine_version_is_never_a_fixed_literal(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """engine_version must be derived from actual content (this
        module's own RUN_ID_SCHEMA_VERSION/ARTIFACT_SCHEMA_VERSION import),
        never a hand-picked string -- proven by showing it moves when that
        underlying content moves."""
        import tradebot.backtest.validation_runner as validation_runner_module

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(validation_runner_module, "RUN_ID_SCHEMA_VERSION", 999999)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_engine_version_is_not_aliased_by_swapping_two_modules_own_bytes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 Packet B v5 remediation, invariant (B): engine_version
        must hash ordered (source identity, bytes) pairs -- never a bare
        sorted list of digests alone -- so swapping two already-hashed
        modules' own byte content between their two distinct paths must
        still change engine_version, even though the exact same multiset
        of digests would otherwise reappear under a naive "sort the
        digests" scheme."""
        import pathlib

        import tradebot.core.engine as engine_module
        import tradebot.execution.admission_gateway as gateway_module

        engine_path = Path(inspect.getsourcefile(engine_module)).resolve()
        gateway_path = Path(inspect.getsourcefile(gateway_module)).resolve()
        original_read_bytes = pathlib.Path.read_bytes
        engine_bytes = original_read_bytes(engine_path)
        gateway_bytes = original_read_bytes(gateway_path)

        def _swapped(self: pathlib.Path) -> bytes:
            resolved = self.resolve()
            if resolved == engine_path:
                return gateway_bytes
            if resolved == gateway_path:
                return engine_bytes
            return original_read_bytes(self)

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _swapped)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_engine_version_changes_when_run_backtest_script_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """engine_version must cover scripts/run_backtest.py itself (design
        doc's authoritative closure list), proven by perturbing exactly its
        own bytes (through a Path.read_bytes monkeypatch)."""
        import pathlib

        import tradebot.backtest.validation_runner as validation_runner_module

        target = validation_runner_module._DEFAULT_RUN_BACKTEST_SCRIPT.resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_engine_version_changes_when_a_transitive_control_adapter_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """engine_version's closure must reach genuinely-imported
        execution/control adapters and stores that are neither directly
        listed nor under tradebot/risk/*.py -- e.g.
        ProtectiveExitHandoffStore, imported transitively via
        tradebot.execution.admission_gateway -- proven by perturbing
        exactly that one store module's own bytes."""
        import pathlib

        import tradebot.execution.admission.protective_exit_handoff_store as store_module

        target = Path(inspect.getsourcefile(store_module)).resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest


class TestValidationRunRequestMaterializedInputBinding:
    """Phase 9 Packet B v6c remediation: `ValidationRunRequest` re-hashes
    its own already-materialized `config_path`/`data_paths`/
    `runtime_config_dir` bytes from disk on every ordinary reconstruction,
    and fails closed when any of them disagrees with what `run_key` itself
    already records."""

    def test_rejects_a_config_path_mutated_after_run_key_construction(self, tmp_path: Path) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        request.config_path.write_text(
            yaml.safe_dump({"starting_cash": "20000.00"}), encoding="utf-8"
        )

        with pytest.raises(ValueError, match="config_sha256"):
            ValidationRunRequest.model_validate(request.model_dump(mode="python"))

    def test_rejects_a_data_path_mutated_after_run_key_construction(self, tmp_path: Path) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        request.data_paths[0].write_text(
            request.data_paths[0].read_text(encoding="utf-8") + "\n", encoding="utf-8"
        )

        with pytest.raises(ValueError, match="data_sha256"):
            ValidationRunRequest.model_validate(request.model_dump(mode="python"))

    def test_rejects_a_runtime_config_dir_mutated_after_run_key_construction(
        self, tmp_path: Path
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        settings_path = request.runtime_config_dir / "settings.yaml"
        settings_path.write_text(settings_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")

        with pytest.raises(ValueError, match="runtime_config_sha256"):
            ValidationRunRequest.model_validate(request.model_dump(mode="python"))


class TestRunCandidateSubprocessWorkerSideToctouGuard:
    """Phase 9 Packet B v6c remediation: `_run_candidate_subprocess` itself
    (the code that actually runs inside a `ProcessPoolExecutor` worker) must
    re-verify `request`'s own materialized inputs immediately before
    launching the real subprocess -- closing the TOCTOU window between
    `ValidationRunRequest`'s own parent-process, construction-time re-hash
    and this worker's own later read of the identical paths, which a
    request already validated once (and therefore never re-validated again
    by `ValidationRunRequest`'s own model validators) could otherwise slip
    through unnoticed."""

    def _call_run_candidate_subprocess(self, tmp_path: Path, request: ValidationRunRequest):
        import tradebot.backtest.validation_runner as validation_runner_module

        return validation_runner_module._run_candidate_subprocess(
            request,
            output_root=tmp_path / "out",
            python_executable=validation_runner_module.sys.executable,
            run_backtest_script=validation_runner_module._DEFAULT_RUN_BACKTEST_SCRIPT,
            repo_root=validation_runner_module._REPO_ROOT,
            terminal_authority_sha256="f" * 64,
            subprocess_timeout_seconds=60,
        )

    def test_rejects_a_config_path_mutated_after_request_construction(self, tmp_path: Path) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        request.config_path.write_text(
            yaml.safe_dump({"starting_cash": "20000.00"}), encoding="utf-8"
        )

        with pytest.raises(ValidationRunError, match="config_sha256"):
            self._call_run_candidate_subprocess(tmp_path, request)

    def test_rejects_a_data_path_mutated_after_request_construction(self, tmp_path: Path) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        request.data_paths[0].write_text(
            request.data_paths[0].read_text(encoding="utf-8") + "\n", encoding="utf-8"
        )

        with pytest.raises(ValidationRunError, match="data_sha256"):
            self._call_run_candidate_subprocess(tmp_path, request)

    def test_rejects_a_runtime_config_dir_mutated_after_request_construction(
        self, tmp_path: Path
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        settings_path = request.runtime_config_dir / "settings.yaml"
        settings_path.write_text(settings_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")

        with pytest.raises(ValidationRunError, match="runtime_config_sha256"):
            self._call_run_candidate_subprocess(tmp_path, request)


class TestRunCandidateSubprocessSnapshotsInputsBeforeLaunch:
    """Phase 9 Packet B remediation, Important finding 1: a pre-launch hash
    check alone (`TestRunCandidateSubprocessWorkerSideToctouGuard` above)
    does not close the real race -- arbitrary wall-clock time passes
    between that check and the real child process's own independent read
    of the identical `config_path`/`data_paths`/`runtime_config_dir` paths
    (subprocess spawn overhead alone is enough). `_run_candidate_subprocess`
    must instead copy every input's exact bytes into its own worker-owned
    snapshot *before* ever launching the child, verify the snapshot against
    `request.run_key`'s own bound hashes, and pass only the snapshot paths
    as argv -- so a mutation landing on any original path after the
    snapshot copy can never reach the child, regardless of timing. Each
    test below patches `subprocess.run` to act as a Popen-boundary probe:
    it mutates every original input at the exact instant the real child
    would be launched, then delegates to the real `subprocess.run` with
    the intercepted argv completely unmodified."""

    def _call_run_candidate_subprocess(self, tmp_path: Path, request: ValidationRunRequest):
        import tradebot.backtest.validation_runner as validation_runner_module

        return validation_runner_module._run_candidate_subprocess(
            request,
            output_root=tmp_path / "out",
            python_executable=validation_runner_module.sys.executable,
            run_backtest_script=validation_runner_module._DEFAULT_RUN_BACKTEST_SCRIPT,
            repo_root=validation_runner_module._REPO_ROOT,
            terminal_authority_sha256="f" * 64,
            subprocess_timeout_seconds=60,
        )

    def test_argv_never_contains_original_mutable_paths(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        import tradebot.backtest.validation_runner as validation_runner_module

        real_run = validation_runner_module.subprocess.run
        captured: dict[str, list[str]] = {}

        def _capturing(argv, **kwargs):
            captured["argv"] = list(argv)
            return real_run(argv, **kwargs)

        monkeypatch.setattr(validation_runner_module.subprocess, "run", _capturing)

        self._call_run_candidate_subprocess(tmp_path, request)

        argv = captured["argv"]
        original_paths = {
            str(request.config_path),
            *(str(p) for p in request.data_paths),
            str(request.runtime_config_dir),
        }
        assert not (set(argv) & original_paths), (
            f"argv must never carry an original mutable path: argv={argv!r}, "
            f"original_paths={original_paths!r}"
        )

    def test_child_process_receives_only_pre_mutation_snapshot_bytes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        original_config_bytes = request.config_path.read_bytes()
        original_data_bytes = request.data_paths[0].read_bytes()
        settings_path = request.runtime_config_dir / "settings.yaml"
        original_settings_bytes = settings_path.read_bytes()

        import tradebot.backtest.validation_runner as validation_runner_module

        real_run = validation_runner_module.subprocess.run
        state = {"mutated": False, "verified": False}

        def _mutating_run(argv, **kwargs):
            # Popen-boundary probe: mutate every original input at the
            # exact moment the real child process would be launched --
            # strictly after any pre-launch hash check has already run.
            request.config_path.write_text(
                yaml.safe_dump({"starting_cash": "999999.00"}), encoding="utf-8"
            )
            request.data_paths[0].write_text(
                request.data_paths[0].read_text(encoding="utf-8") + "\n", encoding="utf-8"
            )
            settings_path.write_text(
                settings_path.read_text(encoding="utf-8") + "\n# tampered\n", encoding="utf-8"
            )
            state["mutated"] = True

            config_arg = Path(argv[argv.index("--config") + 1])
            data_start = argv.index("--data") + 1
            output_index = argv.index("--output")
            data_args = [Path(p) for p in argv[data_start:output_index]]
            runtime_dir_arg = Path(argv[argv.index("--runtime-config-dir") + 1])

            assert config_arg.read_bytes() == original_config_bytes
            assert data_args[0].read_bytes() == original_data_bytes
            assert (runtime_dir_arg / "settings.yaml").read_bytes() == original_settings_bytes
            state["verified"] = True

            return real_run(argv, **kwargs)

        monkeypatch.setattr(validation_runner_module.subprocess, "run", _mutating_run)

        receipt = self._call_run_candidate_subprocess(tmp_path, request)

        assert state["mutated"]
        assert state["verified"]
        assert receipt.run_key.digest == request.run_key.digest
        # The originals were genuinely mutated -- this proves the probe is a
        # real race, never a no-op.
        assert request.config_path.read_bytes() != original_config_bytes
        assert request.data_paths[0].read_bytes() != original_data_bytes
        assert settings_path.read_bytes() != original_settings_bytes


class TestValidationRunRequestScoreWindow:
    """Phase 9 Packet B focused Critical remediation, blocker (A):
    `ValidationRunRequest.score_start`/`score_end` (both-or-neither) --
    forwarded verbatim to `scripts/run_backtest.py`'s own `--score-start`/
    `--score-end` flags."""

    def test_accepts_a_valid_score_window(self, tmp_path: Path) -> None:
        request = _make_request(
            tmp_path,
            name_suffix="a",
            score_start=NOW,
            score_end=NOW + timedelta(hours=1),
        )
        assert request.score_start == NOW

    def test_rejects_score_start_without_score_end(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="score_start"):
            _make_request(tmp_path, name_suffix="a", score_start=NOW)

    def test_rejects_naive_score_start(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="UTC"):
            _make_request(
                tmp_path,
                name_suffix="a",
                score_start=datetime(2026, 1, 2, 14, 30),
                score_end=NOW + timedelta(hours=1),
            )

    def test_rejects_score_end_at_or_before_score_start(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="score_end"):
            _make_request(tmp_path, name_suffix="a", score_start=NOW, score_end=NOW)

    def test_real_subprocess_scopes_written_evidence_to_the_score_window(
        self, tmp_path: Path
    ) -> None:
        """A genuine `scripts/run_backtest.py` subprocess, launched with
        `--score-start`/`--score-end`, writes a scoped `equity_curve.jsonl`
        -- proves the flags genuinely reach and are honored by the real
        CLI, not merely stored on the request."""
        score_start = NOW + timedelta(minutes=3)
        score_end = NOW + timedelta(minutes=10)
        unscoped_request = _make_request(tmp_path, name_suffix="unscoped", bar_count=5)
        scoped_request = _make_request(
            tmp_path,
            name_suffix="scoped",
            bar_count=5,
            score_start=score_start,
            score_end=score_end,
        )
        runner = _thread_runner(tmp_path)

        (unscoped_receipt,) = runner.run((unscoped_request,)).receipts
        (scoped_receipt,) = runner.run((scoped_request,)).receipts

        def _equity_count(receipt) -> int:
            run_dir = tmp_path / "out" / receipt.run_dir
            lines = (run_dir / "equity_curve.jsonl").read_text(encoding="utf-8").splitlines()
            return len([line for line in lines if line.strip()])

        unscoped_count = _equity_count(unscoped_receipt)
        scoped_count = _equity_count(scoped_receipt)
        assert unscoped_count == 5
        assert 0 < scoped_count < unscoped_count


class TestValidationRunnerHappyPath:
    def test_runs_and_returns_a_receipt_for_each_unique_request(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        request_b = _make_request(tmp_path, name_suffix="b", symbol="QQQ")
        runner = _thread_runner(tmp_path)

        result = runner.run((request_a, request_b))

        assert result.ineligibilities == ()
        digests = {r.run_key.digest for r in result.receipts}
        assert digests == {request_a.run_key.digest, request_b.run_key.digest}
        for receipt in result.receipts:
            run_dir = tmp_path / "out" / receipt.run_dir
            assert (run_dir / "manifest.json").is_file()

    def test_receipts_are_always_sorted_by_digest_never_by_completion_order(
        self, tmp_path: Path
    ) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        request_b = _make_request(tmp_path, name_suffix="b", symbol="QQQ")
        request_c = _make_request(tmp_path, name_suffix="c", symbol="GLD")
        runner = _thread_runner(tmp_path)

        receipts = runner.run((request_c, request_a, request_b)).receipts

        digests = [r.run_key.digest for r in receipts]
        assert digests == sorted(digests)

    def test_deduplicates_identical_requests(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)

        receipts = runner.run((request_a, request_a, request_a)).receipts

        assert len(receipts) == 1

    def test_run_with_no_requests_returns_empty_tuple(self, tmp_path: Path) -> None:
        runner = _thread_runner(tmp_path)
        result = runner.run(())
        assert result.receipts == ()
        assert result.ineligibilities == ()


class TestValidationRunnerResume:
    def test_second_call_reuses_the_already_verified_receipt_without_relaunching(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        first_receipts = runner.run((request_a,)).receipts
        assert len(first_receipts) == 1

        import tradebot.backtest.validation_runner as validation_runner_module

        call_count = {"n": 0}
        original = validation_runner_module._run_candidate_subprocess

        def _counting(*args, **kwargs):
            call_count["n"] += 1
            return original(*args, **kwargs)

        monkeypatch.setattr(validation_runner_module, "_run_candidate_subprocess", _counting)

        request_b = _make_request(tmp_path, name_suffix="b", symbol="QQQ")
        second_receipts = runner.run((request_a, request_b)).receipts

        assert call_count["n"] == 1, "only the new request should have launched a subprocess"
        assert {r.run_key.digest for r in second_receipts} == {
            request_a.run_key.digest,
            request_b.run_key.digest,
        }
        assert first_receipts[0] in second_receipts

    def test_a_receipt_pointing_at_a_corrupted_run_directory_fails_closed(
        self, tmp_path: Path
    ) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        (receipt,) = runner.run((request_a,)).receipts

        run_dir = tmp_path / "out" / receipt.run_dir
        metrics_path = run_dir / "metrics.json"
        metrics_path.write_bytes(metrics_path.read_bytes() + b" ")

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))

    def test_malformed_receipt_file_fails_closed(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        (receipt,) = runner.run((request_a,)).receipts

        receipt_path = tmp_path / "out" / receipt.run_dir / "receipt.json"
        receipt_path.write_text("not json", encoding="utf-8")

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))

    def test_a_receipt_pointing_at_another_runs_substituted_evidence_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """Cache-authority regression: `receipt.run_key.digest` matching the
        requested digest, the run_dir's own artifacts re-verifying
        internally, and `receipt.result_hash` matching the run_dir's current
        `manifest.json` are each individually satisfiable by copying a
        *different* (but genuinely, internally self-consistent) run B's
        entire artifact set on top of run A's run_dir and refreshing only
        `result_hash` to match the swapped-in `manifest.json` -- run_key
        itself is left untouched (forging it to still claim digest A while
        holding different content is infeasible: `ValidationRunKey`'s own
        validator recomputes `digest` from its other fields). None of the
        three existing checks alone proves the run_dir's actual evidence is
        what request A's own config/data/provenance/score-window identity
        implies -- this must fail closed instead of silently returning B's
        economics labeled as A's."""
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        request_b = _make_request(tmp_path, name_suffix="b", symbol="QQQ")
        runner = _thread_runner(tmp_path)
        (receipt_a,) = runner.run((request_a,)).receipts
        (receipt_b,) = runner.run((request_b,)).receipts

        run_dir_a = tmp_path / "out" / receipt_a.run_dir
        run_dir_b = tmp_path / "out" / receipt_b.run_dir
        for path in run_dir_b.iterdir():
            if path.name == "receipt.json":
                continue
            (run_dir_a / path.name).write_bytes(path.read_bytes())

        receipt_path_a = run_dir_a / "receipt.json"
        payload = json.loads(receipt_path_a.read_text(encoding="utf-8"))
        payload["result_hash"] = hashlib.sha256(
            (run_dir_a / "manifest.json").read_bytes()
        ).hexdigest()
        receipt_path_a.write_text(json.dumps(payload), encoding="utf-8")

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))

    def test_a_validation_run_key_artifact_disagreeing_with_the_request_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """Stage/replay-authority regression: `run_stage`/`replay_start`/
        `replay_end` never reach the child `run_backtest.py` process (see
        `_run_candidate_subprocess`'s own argv), so no Phase 8 artifact
        (`manifest.json`'s `run_id` included) can ever attest to them --
        only the child-produced `validation_run_key.json` sidecar can. A
        sidecar rewritten to a *different*, internally self-consistent
        `ValidationRunKey` (identical strategy/policy/dataset/fold/
        candidate/config/data/runtime-config/cost identity, but a scored
        `outer_oos` stage/window in place of the genuine unscored
        `training` stage this run_dir was actually produced under) must
        fail closed rather than silently letting a request's own protected-
        stage identity be satisfied by an unscored replay's evidence."""
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        (receipt_a,) = runner.run((request_a,)).receipts

        tampered_run_key = build_validation_run_key(
            strategy_name=request_a.run_key.strategy_name,
            validation_policy_sha256=request_a.run_key.validation_policy_sha256,
            dataset_manifest_sha256=request_a.run_key.dataset_manifest_sha256,
            fold_sha256=request_a.run_key.fold_sha256,
            candidate_hash=request_a.run_key.candidate_hash,
            backtest_config=BacktestConfig.model_validate(
                yaml.safe_load(request_a.config_path.read_text(encoding="utf-8"))
            ),
            config_sha256=request_a.run_key.config_sha256,
            data_sha256=request_a.run_key.data_sha256,
            runtime_config_sha256=request_a.run_key.runtime_config_sha256,
            cost_multiplier=request_a.run_key.cost_multiplier,
            provenance=_default_provenance(),
            run_stage="outer_oos",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
            score_start=NOW + timedelta(minutes=1),
            score_end=NOW + timedelta(minutes=2),
        )

        sidecar_path = tmp_path / "out" / receipt_a.run_dir / "validation_run_key.json"
        sidecar_path.write_text(
            json.dumps(tampered_run_key.model_dump(mode="json")), encoding="utf-8"
        )

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))

    def test_a_missing_validation_run_key_artifact_fails_closed(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        (receipt_a,) = runner.run((request_a,)).receipts

        sidecar_path = tmp_path / "out" / receipt_a.run_dir / "validation_run_key.json"
        sidecar_path.unlink()

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))


class TestValidationRunnerFreshRunCacheAuthority:
    """Fresh-run cache-authority regression: `ValidationRunRequest`'s own
    construction-time validator only re-hashes `config_path`'s raw *bytes*
    against `run_key.config_sha256`, and `runtime_config_dir`'s raw bytes
    against `run_key.runtime_config_sha256` -- it never re-parses either
    into the exact `BacktestConfig`/`BacktestRunProvenance` semantics
    `run_key.backtest_config_sha256`/`provenance_version` were actually
    hashed from. A caller that supplies a `backtest_config`/`provenance`
    object to `build_validation_run_key` that disagrees in *semantic*
    content with what genuinely parsing `config_path`/`runtime_config_dir`
    would yield (a caller bug, never legitimate) previously sailed straight
    through a *first*, fresh `_run_candidate_subprocess` launch -- the
    mismatch was only ever caught on a *second* request for the same
    digest, by `_verified_cached_receipt`'s own equivalent checks. The very
    first run must fail exactly the same way, before ever writing the
    sidecar/receipt or returning."""

    def test_a_fresh_run_rejects_config_semantics_disagreeing_with_backtest_config_sha256(
        self, tmp_path: Path
    ) -> None:
        inputs_dir = tmp_path / "inputs-config-mismatch"
        inputs_dir.mkdir()
        config_path = _write_backtest_config(inputs_dir, "config.yaml", starting_cash="10000.00")
        data_path = _write_bars(inputs_dir, "data.jsonl", 2, symbol="SPY")
        runtime_dir = _runtime_config_dir(inputs_dir)
        # `config_path` genuinely parses to `starting_cash=10000.00`, but
        # the `backtest_config` handed to `build_validation_run_key` (and
        # therefore `backtest_config_sha256`) claims a different value --
        # `config_sha256` (raw bytes) still matches, so
        # `ValidationRunRequest`'s own construction-time validator has no
        # way to catch this on its own.
        mismatched_backtest_config = BacktestConfig(starting_cash=Decimal("99999.00"))
        run_key = build_validation_run_key(
            strategy_name="strategy-config-mismatch",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=mismatched_backtest_config,
            config_sha256=hash_config_file(config_path),
            data_sha256=hash_materialized_data((data_path,)),
            runtime_config_sha256=hash_runtime_config_dir(runtime_dir),
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        request = ValidationRunRequest(
            run_key=run_key,
            config_path=config_path,
            data_paths=(data_path,),
            runtime_config_dir=runtime_dir,
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request,))

    def test_a_fresh_run_rejects_runtime_provenance_disagreeing_with_provenance_version(
        self, tmp_path: Path
    ) -> None:
        from tradebot.core.config import StrategyConfig

        inputs_dir = tmp_path / "inputs-provenance-mismatch"
        inputs_dir.mkdir()
        config_path = _write_backtest_config(inputs_dir, "config.yaml", starting_cash="10000.00")
        data_path = _write_bars(inputs_dir, "data.jsonl", 2, symbol="SPY")
        # `runtime_dir`'s own `strategies/` subdirectory is genuinely empty
        # (`_runtime_config_dir`'s own committed contract), so the real
        # `run_backtest.py` process will compose a `BacktestRunProvenance`
        # with `strategy_configs=()` -- but the `provenance` handed to
        # `build_validation_run_key` (and therefore `provenance_version`)
        # claims one enabled strategy. `runtime_config_sha256` (raw bytes)
        # still matches, so `ValidationRunRequest`'s own construction-time
        # validator has no way to catch this on its own either.
        runtime_dir = _runtime_config_dir(inputs_dir)
        strategy = StrategyConfig.model_validate(
            yaml.safe_load(
                (DEFAULT_CONFIG_DIR / "strategies" / "spy_mean_reversion.yaml").read_text(
                    encoding="utf-8"
                )
            )
        )
        mismatched_provenance = BacktestRunProvenance(
            settings=load_settings(DEFAULT_CONFIG_DIR),
            risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
            strategy_configs=(strategy,),
        )
        run_key = build_validation_run_key(
            strategy_name="strategy-provenance-mismatch",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig.model_validate(
                yaml.safe_load(config_path.read_text(encoding="utf-8"))
            ),
            config_sha256=hash_config_file(config_path),
            data_sha256=hash_materialized_data((data_path,)),
            runtime_config_sha256=hash_runtime_config_dir(runtime_dir),
            cost_multiplier=1,
            provenance=mismatched_provenance,
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        request = ValidationRunRequest(
            run_key=run_key,
            config_path=config_path,
            data_paths=(data_path,),
            runtime_config_dir=runtime_dir,
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request,))


class TestValidationRunnerSemanticFailure:
    def test_a_failing_candidate_raises_and_is_never_silently_retried(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        # A config file that exists and whose bytes genuinely match
        # run_key.config_sha256 (so this request's own construction-time
        # re-hash succeeds), but whose content is not valid YAML, makes
        # run_backtest.py itself refuse (exit 1) -- a genuine semantic
        # failure, not a scheduler bug.
        broken_config = tmp_path / "broken-config.yaml"
        broken_config.write_text("not: valid: backtest: config\n", encoding="utf-8")
        broken_run_key = build_validation_run_key(
            strategy_name="strategy-broken",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256=hash_config_file(broken_config),
            data_sha256=hash_materialized_data(request_a.data_paths),
            runtime_config_sha256=hash_runtime_config_dir(request_a.runtime_config_dir),
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        broken_request = ValidationRunRequest(
            run_key=broken_run_key,
            config_path=broken_config,
            data_paths=request_a.data_paths,
            runtime_config_dir=request_a.runtime_config_dir,
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((broken_request,))


class TestValidationRunnerRealProcessPool:
    def test_default_executor_is_a_process_pool_and_a_real_run_completes(
        self, tmp_path: Path
    ) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = ValidationRunner(tmp_path / "out", max_workers=1)
        probe_executor = runner._executor_factory()
        try:
            assert isinstance(probe_executor, ProcessPoolExecutor)
        finally:
            probe_executor.shutdown(wait=True)

        receipts = runner.run((request_a,)).receipts

        assert len(receipts) == 1
        run_dir = tmp_path / "out" / receipts[0].run_dir
        assert (run_dir / "manifest.json").is_file()


_CAPITAL_SAFETY_STRATEGY_TYPE = "mean_reversion"
_CAPITAL_SAFETY_STRATEGY_PARAMETERS = {
    "moving_average_period": 20,
    "entry_threshold_sigma": 1.5,
    "exit_target": "mean",
    "stop_atr_multiple": 2.0,
    "stop_atr_period": 14,
}


def _capital_safety_runtime_config_dir(
    tmp_path: Path,
    name: str,
    *,
    strategy_name: str,
    symbol: str,
    timeframe_config_str: str,
    duplicate_strategy_symbol: str | None = None,
) -> Path:
    """Like `_runtime_config_dir`, but declares exactly one *enabled*
    strategy (Phase 9 sidecar-substitution remediation) -- so the parent's
    own independent `build_strategies_from_config` cross-check
    (`_handle_capital_safety_ineligible_exit`) has a real enabled candidate
    strategy to match `CapitalSafetyIneligibilityEvidence.strategy_id`/
    `symbol`/`timeframe` against. `duplicate_strategy_symbol`, if given,
    writes a *second* enabled strategy file sharing the identical
    `strategy_name` but a different symbol -- an unresolvable ambiguity --
    written before this fixture returns, so the caller's own
    `runtime_config_sha256` is computed over the final, already-ambiguous
    directory content (never mutated after a request already bound to a
    different hash)."""
    config_dir = _runtime_config_dir(tmp_path, name)
    (config_dir / "strategies" / f"{strategy_name}.yaml").write_text(
        yaml.safe_dump(
            {
                "name": strategy_name,
                "symbol": symbol,
                "strategy_type": _CAPITAL_SAFETY_STRATEGY_TYPE,
                "timeframe": timeframe_config_str,
                "enabled": True,
                "parameters": _CAPITAL_SAFETY_STRATEGY_PARAMETERS,
            }
        ),
        encoding="utf-8",
    )
    if duplicate_strategy_symbol is not None:
        (config_dir / "strategies" / "duplicate.yaml").write_text(
            yaml.safe_dump(
                {
                    "name": strategy_name,
                    "symbol": duplicate_strategy_symbol,
                    "strategy_type": _CAPITAL_SAFETY_STRATEGY_TYPE,
                    "timeframe": timeframe_config_str,
                    "enabled": True,
                    "parameters": _CAPITAL_SAFETY_STRATEGY_PARAMETERS,
                }
            ),
            encoding="utf-8",
        )
    return config_dir


def _make_capital_safety_request(
    tmp_path: Path,
    *,
    name_suffix: str,
    strategy_name: str = "spy_mean_reversion",
    symbol: str = "SPY",
    timeframe_config_str: str = "15min",
    candidate_hash: str = "d" * 64,
    bar_count: int = 2,
    duplicate_strategy_symbol: str | None = None,
) -> ValidationRunRequest:
    """A `ValidationRunRequest` whose own `runtime_config_dir` declares
    exactly one enabled strategy matching `strategy_name`/`symbol`/
    `timeframe_config_str` -- `TestCapitalSafetyDedicatedExitCode` uses this
    (instead of the strategy-less `_make_request`) so the parent's Phase 9
    sidecar-substitution cross-checks have a real enabled candidate strategy
    to authenticate evidence against. Defaults exactly match
    `_valid_capital_safety_evidence()`'s own defaults (`strategy_id=
    "spy_mean_reversion"`, `symbol="SPY"`, `timeframe="15minute:
    session_open"` -- `Timeframe.from_config("15min", "equity")` derives
    that exact text), so most tests need only override what they are
    testing."""
    inputs_dir = tmp_path / f"capsafety-inputs-{name_suffix}"
    inputs_dir.mkdir()
    config_path = _write_backtest_config(inputs_dir, "config.yaml", starting_cash="10000.00")
    data_path = _write_bars(inputs_dir, "data.jsonl", bar_count, symbol=symbol)
    runtime_dir = _capital_safety_runtime_config_dir(
        inputs_dir,
        "runtime-config",
        strategy_name=strategy_name,
        symbol=symbol,
        timeframe_config_str=timeframe_config_str,
        duplicate_strategy_symbol=duplicate_strategy_symbol,
    )
    run_key = build_validation_run_key(
        strategy_name=strategy_name,
        validation_policy_sha256="a" * 64,
        dataset_manifest_sha256="b" * 64,
        fold_sha256="c" * 64,
        candidate_hash=candidate_hash,
        backtest_config=BacktestConfig.model_validate(
            yaml.safe_load(config_path.read_text(encoding="utf-8"))
        ),
        config_sha256=hash_config_file(config_path),
        data_sha256=hash_materialized_data((data_path,)),
        runtime_config_sha256=hash_runtime_config_dir(runtime_dir),
        cost_multiplier=1,
        provenance=_default_provenance(),
        run_stage="training",
        replay_start=_REPLAY_START,
        replay_end=_REPLAY_END,
    )
    return ValidationRunRequest(
        run_key=run_key,
        config_path=config_path,
        data_paths=(data_path,),
        runtime_config_dir=runtime_dir,
    )


class TestCapitalSafetyDedicatedExitCode:
    """Task 8 dedicated-exit-code remediation: `_run_candidate_subprocess`
    parses/validates `scripts/run_backtest.py`'s own capital-safety sidecar
    transport and returns a typed `ValidationCandidateIneligibility` --
    never trusted on the strength of the dedicated exit code alone. The
    real CLI-side sidecar write/exit-code transport is already covered by
    tests/backtest/test_runner.py's own `TestCliCapitalSafetyIneligibleSidecar`;
    these tests fake `subprocess.run` to exercise the parent-side parsing/
    validation logic deterministically, without launching a real subprocess."""

    def test_valid_dedicated_exit_code_produces_ineligibility(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        evidence = _valid_capital_safety_evidence()
        payload = _capital_safety_sidecar_payload(
            run_id,
            evidence,
            validation_run_key_digest=request.run_key.digest,
            validation_candidate_hash=request.run_key.candidate_hash,
        )
        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        batch = runner.run((request,))

        assert batch.receipts == ()
        (result,) = batch.ineligibilities
        assert isinstance(result, ValidationCandidateIneligibility)
        assert result.run_key == request.run_key
        assert result.candidate_hash == request.run_key.candidate_hash
        assert result.triggering_run_digest == request.run_key.digest
        assert result.run_id == run_id
        assert result.sidecar_content_hash == payload["content_hash"]
        assert result.evidence == evidence
        assert result.discarded_run_keys == ()
        import tradebot.backtest.validation_runner as validation_runner_module

        assert result.terminal_authority_sha256 == (
            validation_runner_module.validation_terminal_authority_sha256()
        )

    def test_dedicated_exit_code_without_sidecar_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE, lambda output_dir: None),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

    def test_dedicated_exit_code_with_extra_output_workspace_entry_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(run_id, _valid_capital_safety_evidence())

        def _populate(output_dir: Path) -> None:
            _write_sidecar_payload(output_dir, payload)
            (output_dir / "unexpected-extra-file.txt").write_text("stray", encoding="utf-8")

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE, _populate),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

    def test_dedicated_exit_code_with_malformed_json_sidecar_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")

        def _populate(output_dir: Path) -> None:
            (output_dir / CAPITAL_SAFETY_SIDECAR_FILENAME).write_text(
                "{not valid json", encoding="utf-8"
            )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE, _populate),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

    def test_dedicated_exit_code_with_truncated_sidecar_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(run_id, _valid_capital_safety_evidence())
        full_text = json.dumps(payload, sort_keys=True, separators=(",", ":"))

        def _populate(output_dir: Path) -> None:
            (output_dir / CAPITAL_SAFETY_SIDECAR_FILENAME).write_text(
                full_text[: len(full_text) // 2], encoding="utf-8"
            )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE, _populate),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

    def test_dedicated_exit_code_with_missing_field_sidecar_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(run_id, _valid_capital_safety_evidence())
        del payload["evidence"]

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

    def test_dedicated_exit_code_with_tampered_content_hash_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(run_id, _valid_capital_safety_evidence())
        payload["content_hash"] = "0" * 64

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

    def test_dedicated_exit_code_with_tampered_evidence_digest_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A sidecar whose own outer `content_hash` is fully self-consistent
        (recomputed over exactly what is published) but whose *embedded*
        evidence blob was tampered before packaging -- `evidence_digest` no
        longer matches the evidence's own canonical content -- must still be
        fatal. Proves the parent never trusts `content_hash` alone as a
        stand-in for revalidating the nested evidence."""
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        evidence = _valid_capital_safety_evidence()
        evidence_dict = evidence.model_dump(mode="json")
        evidence_dict["filled_quantity"] = evidence_dict["filled_quantity"] + 1
        fields = {
            "schema_version": CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION,
            "run_id": run_id,
            "validation_run_key_digest": request.run_key.digest,
            "validation_candidate_hash": request.run_key.candidate_hash,
            "evidence": evidence_dict,
        }
        content_hash = hashlib.sha256(
            json.dumps(fields, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        payload = {**fields, "content_hash": content_hash}

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

    def test_dedicated_exit_code_with_wrong_run_id_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        payload = _capital_safety_sidecar_payload(
            "0" * 40,  # a well-formed but wrong run_id
            _valid_capital_safety_evidence(),
            validation_run_key_digest=request.run_key.digest,
            validation_candidate_hash=request.run_key.candidate_hash,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="does not match the run identity"):
            runner.run((request,))

    def test_dedicated_exit_code_with_null_validation_binding_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A standalone-CLI-shaped sidecar (explicit `null` `validation_run_
        key_digest`/`validation_candidate_hash`, as `scripts/run_backtest.py`
        emits when neither internal flag is given) must never be trusted by
        the validation-runner parent, even though every other field
        (run_id, content_hash, nested evidence_digest) is genuinely valid."""
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(run_id, _valid_capital_safety_evidence())
        assert payload["validation_run_key_digest"] is None
        assert payload["validation_candidate_hash"] is None

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="no validation run-key binding"):
            runner.run((request,))

    def test_dedicated_exit_code_with_one_null_validation_binding_field_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A sidecar carrying exactly one of `validation_run_key_digest`/
        `validation_candidate_hash` as `null` (never producible by the real
        both-or-neither CLI contract) is a malformed sidecar, fatal at the
        schema level, before this candidate's own identity is ever
        compared."""
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(
            run_id,
            _valid_capital_safety_evidence(),
            validation_run_key_digest=request.run_key.digest,
            validation_candidate_hash=None,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="must both be null or both be set"):
            runner.run((request,))

    def test_dedicated_exit_code_with_wrong_validation_run_key_digest_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A sidecar whose `validation_run_key_digest` is a well-formed
        SHA-256 that simply is not this exact request's own `run_key.digest`
        must be rejected, even though `run_id`/`content_hash`/nested
        `evidence_digest` are all genuinely valid."""
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(
            run_id,
            _valid_capital_safety_evidence(),
            validation_run_key_digest="f" * 64,
            validation_candidate_hash=request.run_key.candidate_hash,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="run_key.digest"):
            runner.run((request,))

    def test_dedicated_exit_code_with_wrong_validation_candidate_hash_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A sidecar whose `validation_candidate_hash` is a well-formed
        SHA-256 that simply is not this exact request's own `run_key.
        candidate_hash` must be rejected, even with a correct
        `validation_run_key_digest`."""
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(
            run_id,
            _valid_capital_safety_evidence(),
            validation_run_key_digest=request.run_key.digest,
            validation_candidate_hash="f" * 64,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="run_key.candidate_hash"):
            runner.run((request,))

    def test_dedicated_exit_code_with_wrong_strategy_id_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """`evidence.strategy_id` must equal `request.run_key.strategy_name`
        -- a sidecar bound (correct digest/candidate_hash/run_id) to this
        exact request but whose embedded evidence names a different strategy
        must still be rejected."""
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(
            run_id,
            _valid_capital_safety_evidence(strategy_id="some_other_strategy"),
            validation_run_key_digest=request.run_key.digest,
            validation_candidate_hash=request.run_key.candidate_hash,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="run_key.strategy_name"):
            runner.run((request,))

    def test_dedicated_exit_code_with_wrong_symbol_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """`evidence.symbol` must match the one exact enabled strategy this
        request's own snapshotted runtime configuration declares for
        `evidence.strategy_id` -- a correctly bound sidecar naming the right
        strategy but the wrong symbol must still be rejected."""
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(
            run_id,
            _valid_capital_safety_evidence(symbol="QQQ"),
            validation_run_key_digest=request.run_key.digest,
            validation_candidate_hash=request.run_key.candidate_hash,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="does not match the exact enabled"):
            runner.run((request,))

    def test_dedicated_exit_code_with_wrong_timeframe_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """`evidence.timeframe` must match the one exact enabled strategy's
        own configured timeframe."""
        request = _make_capital_safety_request(tmp_path, name_suffix="a")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(
            run_id,
            _valid_capital_safety_evidence(timeframe="1hour:session_open"),
            validation_run_key_digest=request.run_key.digest,
            validation_candidate_hash=request.run_key.candidate_hash,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="does not match the exact enabled"):
            runner.run((request,))

    def test_dedicated_exit_code_with_no_matching_enabled_strategy_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A request whose own snapshotted runtime configuration declares
        zero enabled strategies matching `run_key.strategy_name` (e.g. every
        real committed strategy still `enabled: false`) must never be
        allowed to authenticate any capital-safety evidence at all."""
        request = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        run_id = _expected_run_id_for_request(request)
        payload = _capital_safety_sidecar_payload(
            run_id,
            _valid_capital_safety_evidence(strategy_id=request.run_key.strategy_name),
            validation_run_key_digest=request.run_key.digest,
            validation_candidate_hash=request.run_key.candidate_hash,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="exactly one enabled strategy"):
            runner.run((request,))

    def test_dedicated_exit_code_with_ambiguous_enabled_strategy_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Two distinct enabled strategy YAML files that happen to declare
        the identical `name` are an unresolvable ambiguity -- fatal, never
        silently resolved by picking either one."""
        request = _make_capital_safety_request(
            tmp_path, name_suffix="a", duplicate_strategy_symbol="QQQ"
        )
        # A well-formed placeholder, never independently derived: this
        # directory's own duplicate strategy name means `BacktestRunProvenance`
        # (which `_load_run_provenance` uses) refuses to load it at all, so no
        # real run_id could ever be computed here -- but that is exactly why
        # this scenario is fatal before run_id is ever reached: the parent's
        # own ambiguity check (`build_strategies_from_config`, over *enabled*
        # strategies only) runs first and must already have failed closed.
        run_id = "0" * 40
        payload = _capital_safety_sidecar_payload(
            run_id,
            _valid_capital_safety_evidence(),
            validation_run_key_digest=request.run_key.digest,
            validation_candidate_hash=request.run_key.candidate_hash,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="exactly one enabled strategy"):
            runner.run((request,))

    def test_dedicated_exit_code_sidecar_bound_to_one_candidate_is_fatal_for_a_different_candidate(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 sidecar-substitution remediation: two distinct candidates
        (different `candidate_hash`, therefore different `run_key.digest`)
        that happen to share byte-identical config/data/runtime-config
        inputs also share one identical true `run_id` (run_id never depends
        on candidate_hash/fold_sha256). A sidecar's own `validation_run_key_
        digest`/`validation_candidate_hash` binds it to exactly one
        requesting candidate -- reusing it for a *different* candidate must
        be fatal even though it is fully internally self-consistent (correct
        content_hash, correct nested evidence_digest) and even shares the
        identical true run_id. This is the reversal of the pre-remediation
        expectation that one physical sidecar/run_id could legitimately
        disqualify two distinct candidate hashes."""
        request_a = _make_capital_safety_request(tmp_path, name_suffix="shared-a")
        request_b = _make_capital_safety_request(
            tmp_path, name_suffix="shared-b", candidate_hash="e" * 64
        )
        assert request_a.run_key.digest != request_b.run_key.digest
        run_id = _expected_run_id_for_request(request_a)
        assert run_id == _expected_run_id_for_request(request_b)
        payload = _capital_safety_sidecar_payload(
            run_id,
            _valid_capital_safety_evidence(),
            validation_run_key_digest=request_a.run_key.digest,
            validation_candidate_hash=request_a.run_key.candidate_hash,
        )

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(
                CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
                lambda output_dir: _write_sidecar_payload(output_dir, payload),
            ),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="validation_run_key_digest"):
            runner.run((request_a, request_b))

    def test_each_candidate_receives_its_own_correctly_bound_ineligibility(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ordinary success behavior is unaffected by this remediation: two
        distinct candidates that happen to share the identical true run_id
        (see previous test) each still receive their own correctly bound
        ineligibility when their own subprocess's own sidecar genuinely
        carries their own `validation_run_key_digest`/`validation_candidate_
        hash` -- exactly what a real `scripts/run_backtest.py` subprocess,
        launched separately per candidate by `_run_candidate_subprocess`'s
        own argv, always produces."""
        request_a = _make_capital_safety_request(tmp_path, name_suffix="peer-a")
        request_b = _make_capital_safety_request(
            tmp_path, name_suffix="peer-b", candidate_hash="e" * 64
        )
        run_id = _expected_run_id_for_request(request_a)

        def _run(argv: list[str], **_kwargs: object) -> SimpleNamespace:
            output_dir = Path(argv[argv.index("--output") + 1])
            output_dir.mkdir(parents=True, exist_ok=True)
            digest = argv[argv.index("--validation-run-key-digest") + 1]
            candidate_hash = argv[argv.index("--validation-candidate-hash") + 1]
            payload = _capital_safety_sidecar_payload(
                run_id,
                _valid_capital_safety_evidence(),
                validation_run_key_digest=digest,
                validation_candidate_hash=candidate_hash,
            )
            _write_sidecar_payload(output_dir, payload)
            return SimpleNamespace(
                returncode=CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE, stdout="", stderr=""
            )

        monkeypatch.setattr("tradebot.backtest.validation_runner.subprocess.run", _run)
        runner = _thread_runner(tmp_path)

        batch = runner.run((request_a, request_b))

        assert batch.receipts == ()
        by_candidate = {result.candidate_hash: result for result in batch.ineligibilities}
        assert by_candidate[request_a.run_key.candidate_hash].run_key == request_a.run_key
        assert by_candidate[request_b.run_key.candidate_hash].run_key == request_b.run_key

    def test_success_exit_code_with_sidecar_present_is_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")

        def _populate(output_dir: Path) -> None:
            (output_dir / CAPITAL_SAFETY_SIDECAR_FILENAME).write_text("{}", encoding="utf-8")

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(0, _populate),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError, match="ambiguous"):
            runner.run((request,))

    def test_generic_nonzero_exit_with_sidecar_present_remains_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")

        def _populate(output_dir: Path) -> None:
            (output_dir / CAPITAL_SAFETY_SIDECAR_FILENAME).write_text("{}", encoding="utf-8")

        monkeypatch.setattr(
            "tradebot.backtest.validation_runner.subprocess.run",
            _fake_subprocess_run(1, _populate),
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

    def test_preexisting_sidecar_in_staging_workspace_is_never_deleted_to_make_a_rerun_pass(
        self, tmp_path: Path
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        staging_dir = tmp_path / "out" / "staging" / request.run_key.digest
        staging_dir.mkdir(parents=True)
        stale_sidecar = staging_dir / CAPITAL_SAFETY_SIDECAR_FILENAME
        stale_sidecar.write_text("stale-evidence-from-a-prior-attempt", encoding="utf-8")
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

        assert stale_sidecar.read_text(encoding="utf-8") == "stale-evidence-from-a-prior-attempt"

    def test_preexisting_produced_directory_in_staging_workspace_is_never_deleted(
        self, tmp_path: Path
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        staging_dir = tmp_path / "out" / "staging" / request.run_key.digest
        stale_produced_dir = staging_dir / "some-prior-run-id"
        stale_produced_dir.mkdir(parents=True)
        (stale_produced_dir / "manifest.json").write_text("stale", encoding="utf-8")
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

        assert (stale_produced_dir / "manifest.json").is_file()


class TestValidationTerminalAuthoritySha256:
    """Independent-review remediation finding 1: candidate terminal scope
    must be content-bound to the validation orchestration/protocol
    authority, not merely config/data/candidate identity."""

    def test_changes_when_capital_safety_protocol_module_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Proven by perturbing exactly `capital_safety_protocol.py`'s own
        bytes through a `Path.read_bytes` monkeypatch (never a real edit to
        a forbidden-path file) -- mirrors `TestBuildValidationRunKey`'s own
        engine_version drift tests."""
        import pathlib

        import tradebot.backtest.capital_safety_protocol as capital_safety_protocol_module
        import tradebot.backtest.validation_runner as validation_runner_module

        target = Path(inspect.getsourcefile(capital_safety_protocol_module)).resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        baseline = validation_runner_module.validation_terminal_authority_sha256()
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = validation_runner_module.validation_terminal_authority_sha256()
        assert baseline != changed

    def test_changes_when_run_validation_script_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import pathlib

        import tradebot.backtest.validation_runner as validation_runner_module

        target = (validation_runner_module._REPO_ROOT / "scripts" / "run_validation.py").resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        baseline = validation_runner_module.validation_terminal_authority_sha256()
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = validation_runner_module.validation_terminal_authority_sha256()
        assert baseline != changed

    def test_deterministic_for_unchanged_files(self) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        assert (
            validation_runner_module.validation_terminal_authority_sha256()
            == validation_runner_module.validation_terminal_authority_sha256()
        )


class TestValidationRunnerSubprocessTimeout:
    """Independent-review remediation finding 5: a conservative,
    configurable subprocess timeout, fatal (never silently retried) on
    expiry."""

    def test_rejects_nonpositive_or_wrong_type_timeout(self, tmp_path: Path) -> None:
        for bad_timeout in (0, -1, "60", True):
            with pytest.raises(ValueError):
                ValidationRunner(tmp_path / "out", subprocess_timeout_seconds=bad_timeout)

    def test_rejects_nan_and_infinite_timeout(self, tmp_path: Path) -> None:
        """P2-1: `<= 0` alone lets `float("nan")` through (every comparison
        against NaN is false) and lets `float("inf")` through (it is `> 0`)
        -- both must be rejected as a non-finite timeout, never accepted as
        some enormous-but-real bound."""
        for bad_timeout in (math.nan, math.inf, -math.inf):
            with pytest.raises(ValueError):
                ValidationRunner(tmp_path / "out", subprocess_timeout_seconds=bad_timeout)

    def test_accepts_a_positive_float_timeout(self, tmp_path: Path) -> None:
        runner = ValidationRunner(tmp_path / "out", subprocess_timeout_seconds=1.5)
        assert runner._subprocess_timeout_seconds == 1.5

    def test_default_timeout_is_the_conservative_module_default(self, tmp_path: Path) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        runner = ValidationRunner(tmp_path / "out")
        assert (
            runner._subprocess_timeout_seconds
            == validation_runner_module._DEFAULT_SUBPROCESS_TIMEOUT_SECONDS
        )

    def test_subprocess_timeout_expiry_is_fatal_and_never_silently_retried(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import subprocess as subprocess_module

        import tradebot.backtest.validation_runner as validation_runner_module

        request = _make_request(tmp_path, name_suffix="a")
        call_count = {"n": 0}

        def _timeout(argv: list[str], **kwargs: object) -> SimpleNamespace:
            call_count["n"] += 1
            raise subprocess_module.TimeoutExpired(cmd=argv, timeout=kwargs.get("timeout"))

        monkeypatch.setattr(validation_runner_module.subprocess, "run", _timeout)
        runner = ValidationRunner(
            tmp_path / "out",
            max_workers=1,
            executor_factory=lambda: ThreadPoolExecutor(1),
            subprocess_timeout_seconds=1,
        )

        with pytest.raises(ValidationRunError, match="timeout"):
            runner.run((request,))
        assert call_count["n"] == 1

    def test_real_subprocess_within_timeout_still_succeeds(self, tmp_path: Path) -> None:
        """Normal success behavior is unaffected by a generous timeout --
        proven end to end with a real (near-instant, zero-strategy)
        subprocess launch."""
        request = _make_request(tmp_path, name_suffix="a")
        runner = ValidationRunner(
            tmp_path / "out",
            max_workers=2,
            executor_factory=lambda: ThreadPoolExecutor(2),
            subprocess_timeout_seconds=60,
        )

        batch = runner.run((request,))

        assert len(batch.receipts) == 1


class TestValidationRunnerFatalErrorDraining:
    """P2-2 remediation: an early `future.result()` exception must never
    exit the completion loop early -- every already-submitted future is
    still drained (its own legitimate terminal outcome persisted) before
    this call raises the one deterministic fatal error."""

    def test_fatal_error_still_persists_an_unrelated_scopes_terminal_evidence(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Two deterministic orderings, each forced via `_ImmediateExecutor`'s
        `late_digests` -- never via ambiguous submission order: handing both
        requests to a plain `_ImmediateExecutor()` resolves both futures
        synchronously before `as_completed` ever runs, and `as_completed`'s
        own initial finished-set is a plain `set()` of already-done futures,
        so which one the completion loop actually encounters first is
        unspecified there, not "whichever was submitted first" -- swapping
        submission order alone (the prior version of this test) never
        actually forced a different encounter order. `late_digests` instead
        keeps exactly one of the two futures genuinely not-done (`RUNNING`,
        not `PENDING` -- see that fixture's own docstring) at the moment
        `as_completed` partitions finished-vs-pending, so the *other* one is
        deterministically the sole member of the initial finished set and is
        therefore always processed first: "error-first" forces the generic
        failure to be recorded into `fatal_errors` before the unrelated
        scope's terminal disqualification is even computed; "terminal-first"
        forces the reverse, proving a fatal error encountered *after* a
        legitimate terminal outcome was already durably persisted still
        propagates, never masked by that unrelated success. Either way, the
        persisted terminal evidence for the exact same unrelated candidate
        must be byte-identical."""
        import tradebot.backtest.validation_runner as validation_runner_module

        (unrelated_request,) = _make_scoped_requests(
            tmp_path, name_suffix="drain-unrelated", count=1, candidate_hash="e" * 64
        )
        failing_request = _make_request(tmp_path, name_suffix="drain-failing", symbol="QQQ")

        current_authority = validation_runner_module.validation_terminal_authority_sha256()
        unrelated_ineligibility = _fake_ineligibility(
            unrelated_request.run_key, terminal_authority_sha256=current_authority
        )

        def _outcomes(request: ValidationRunRequest, **_kwargs: object):
            digest = request.run_key.digest
            if digest == unrelated_request.run_key.digest:
                return unrelated_ineligibility
            if digest == failing_request.run_key.digest:
                raise RuntimeError("synthetic generic failure")
            raise AssertionError(f"unexpected digest {digest!r}")

        monkeypatch.setattr(validation_runner_module, "_run_candidate_subprocess", _outcomes)

        persisted_contents: list[str] = []
        for scenario_name, late_digest in (
            ("error-first", unrelated_request.run_key.digest),
            ("terminal-first", failing_request.run_key.digest),
        ):
            executor = _ImmediateExecutor(late_digests=frozenset({late_digest}))
            output_root = tmp_path / f"out-{scenario_name}"
            runner = ValidationRunner(
                output_root, executor_factory=lambda executor=executor: executor
            )

            with pytest.raises(RuntimeError, match="synthetic generic failure"):
                runner.run((unrelated_request, failing_request))

            terminal_dir = output_root / "terminal"
            (terminal_file,) = sorted(terminal_dir.iterdir())
            persisted_contents.append(terminal_file.read_text(encoding="utf-8"))

        assert persisted_contents[0] == persisted_contents[1], (
            "the unrelated scope's durable terminal evidence must be byte-identical "
            "regardless of which future the completion loop actually encounters first"
        )

    def test_multiple_fatal_errors_are_selected_deterministically_by_digest(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        request_x = _make_request(tmp_path, name_suffix="fatal-x", symbol="SPY")
        request_y = _make_request(tmp_path, name_suffix="fatal-y", symbol="QQQ")

        def _outcomes(request: ValidationRunRequest, **_kwargs: object):
            raise RuntimeError(f"boom-{request.run_key.digest}")

        monkeypatch.setattr(validation_runner_module, "_run_candidate_subprocess", _outcomes)

        expected_digest = min(request_x.run_key.digest, request_y.run_key.digest)

        for index, ordered_requests in enumerate(((request_x, request_y), (request_y, request_x))):
            runner = ValidationRunner(
                tmp_path / f"out-order-{index}", executor_factory=lambda: _ImmediateExecutor()
            )
            with pytest.raises(RuntimeError, match=f"boom-{expected_digest}"):
                runner.run(ordered_requests)

    def test_normal_success_is_unaffected_by_the_draining_change(self, tmp_path: Path) -> None:
        request = _make_request(tmp_path, name_suffix="normal-success")
        runner = _thread_runner(tmp_path)

        batch = runner.run((request,))

        assert len(batch.receipts) == 1
        assert batch.ineligibilities == ()


class TestTerminalDisqualificationAggregationSeam:
    """Independent-review remediation findings 2-4: exact-equality cache
    collision handling, non-directory fail-closed cache refusal, and honest
    candidate-scope-bound `discarded_run_keys` aggregation."""

    def test_discarded_run_keys_reflect_every_other_same_scope_request_excluding_trigger(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        triggering, other_a, other_b = _make_scoped_requests(
            tmp_path, name_suffix="discard", count=3
        )
        current_authority = validation_runner_module.validation_terminal_authority_sha256()
        outcomes = {
            triggering.run_key.digest: _fake_ineligibility(
                triggering.run_key, terminal_authority_sha256=current_authority
            ),
            other_a.run_key.digest: _fake_receipt(other_a.run_key),
            other_b.run_key.digest: _fake_receipt(other_b.run_key),
        }
        monkeypatch.setattr(
            validation_runner_module,
            "_run_candidate_subprocess",
            _canned_run_candidate_subprocess(outcomes),
        )
        runner = _thread_runner(tmp_path)

        batch = runner.run((triggering, other_a, other_b))

        assert batch.receipts == ()
        (result,) = batch.ineligibilities
        expected_discarded = tuple(
            sorted((other_a.run_key, other_b.run_key), key=lambda key: key.digest)
        )
        assert result.discarded_run_keys == expected_discarded
        assert triggering.run_key not in result.discarded_run_keys

    def test_restart_scan_reuses_durable_terminal_evidence_without_reexecution(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        (request,) = _make_scoped_requests(tmp_path, name_suffix="restart", count=1)
        current_authority = validation_runner_module.validation_terminal_authority_sha256()
        outcomes = {
            request.run_key.digest: _fake_ineligibility(
                request.run_key, terminal_authority_sha256=current_authority
            )
        }
        monkeypatch.setattr(
            validation_runner_module,
            "_run_candidate_subprocess",
            _canned_run_candidate_subprocess(outcomes),
        )
        first_batch = _thread_runner(tmp_path).run((request,))
        (first_result,) = first_batch.ineligibilities

        def _never_called(*_args: object, **_kwargs: object) -> None:
            raise AssertionError("must not relaunch an already-durably-terminal candidate")

        monkeypatch.setattr(validation_runner_module, "_run_candidate_subprocess", _never_called)

        second_batch = _thread_runner(tmp_path).run((request,))

        assert second_batch.receipts == ()
        (second_result,) = second_batch.ineligibilities
        assert second_result == first_result

    def test_terminal_evidence_from_unrelated_scope_never_affects_a_different_scope(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        (scope_a_request,) = _make_scoped_requests(
            tmp_path, name_suffix="scope-a", count=1, candidate_hash="a" * 64
        )
        (scope_b_request,) = _make_scoped_requests(
            tmp_path, name_suffix="scope-b", count=1, candidate_hash="b" * 64
        )

        current_authority = validation_runner_module.validation_terminal_authority_sha256()
        ineligible_outcomes = {
            scope_a_request.run_key.digest: _fake_ineligibility(
                scope_a_request.run_key, terminal_authority_sha256=current_authority
            )
        }
        monkeypatch.setattr(
            validation_runner_module,
            "_run_candidate_subprocess",
            _canned_run_candidate_subprocess(ineligible_outcomes),
        )
        runner = _thread_runner(tmp_path)
        runner.run((scope_a_request,))

        receipt_outcomes = {scope_b_request.run_key.digest: _fake_receipt(scope_b_request.run_key)}
        monkeypatch.setattr(
            validation_runner_module,
            "_run_candidate_subprocess",
            _canned_run_candidate_subprocess(receipt_outcomes),
        )

        batch = runner.run((scope_b_request,))

        assert batch.ineligibilities == ()
        assert len(batch.receipts) == 1
        assert batch.receipts[0].run_key == scope_b_request.run_key

    def test_scan_terminal_evidence_rejects_malformed_json(self, tmp_path: Path) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        output_root = tmp_path / "out"
        terminal_dir = output_root / "terminal"
        terminal_dir.mkdir(parents=True)
        (terminal_dir / (("a" * 64) + "__" + ("b" * 64) + ".json")).write_text(
            "{not valid json", encoding="utf-8"
        )

        with pytest.raises(ValidationRunError):
            validation_runner_module._scan_terminal_evidence(output_root)

    def test_scan_terminal_evidence_rejects_tampered_canonical_hash(self, tmp_path: Path) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        (request,) = _make_scoped_requests(tmp_path, name_suffix="tamper", count=1)
        ineligibility = _fake_ineligibility(request.run_key)
        candidate_scope = validation_candidate_scope_digest(request.run_key)
        terminal_scope = validation_runner_module._terminal_candidate_scope_digest(
            candidate_scope, ineligibility.terminal_authority_sha256
        )
        output_root = tmp_path / "out"
        terminal_dir = output_root / "terminal"
        terminal_dir.mkdir(parents=True)
        payload = ineligibility.model_dump(mode="json")
        payload["canonical_hash"] = "0" * 64
        path = terminal_dir / f"{terminal_scope}__{ineligibility.triggering_run_digest}.json"
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        path.write_text(encoded, encoding="utf-8")

        with pytest.raises(ValidationRunError):
            validation_runner_module._scan_terminal_evidence(output_root)

    def test_scan_terminal_evidence_fails_closed_when_terminal_path_is_a_file(
        self, tmp_path: Path
    ) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        output_root = tmp_path / "out"
        output_root.mkdir(parents=True)
        (output_root / "terminal").write_text("not a directory", encoding="utf-8")

        with pytest.raises(ValidationRunError):
            validation_runner_module._scan_terminal_evidence(output_root)

    def test_run_fails_closed_when_terminal_cache_path_is_a_file(self, tmp_path: Path) -> None:
        (request,) = _make_scoped_requests(tmp_path, name_suffix="run-nondir", count=1)
        output_root = tmp_path / "out"
        output_root.mkdir(parents=True)
        (output_root / "terminal").write_text("not a directory", encoding="utf-8")
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((request,))

    def test_persist_terminal_event_rejects_conflicting_peer_record(self, tmp_path: Path) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        (request,) = _make_scoped_requests(tmp_path, name_suffix="conflict", count=1)
        first = _fake_ineligibility(request.run_key)
        terminal_scope = validation_runner_module._terminal_candidate_scope_digest(
            validation_candidate_scope_digest(request.run_key), first.terminal_authority_sha256
        )
        output_root = tmp_path / "out"
        validation_runner_module._persist_terminal_event(output_root, terminal_scope, first)

        conflicting = _fake_ineligibility(
            request.run_key, entry_reservation_id=first.evidence.entry_reservation_id + "-conflict"
        )

        with pytest.raises(ValidationRunError):
            validation_runner_module._persist_terminal_event(
                output_root, terminal_scope, conflicting
            )

    def test_persist_terminal_event_accepts_an_exactly_equal_peer_record(
        self, tmp_path: Path
    ) -> None:
        """Two honest peers racing to seal the identical triggering run,
        each independently deriving byte-identical evidence, must not be
        treated as a conflict."""
        import tradebot.backtest.validation_runner as validation_runner_module

        (request,) = _make_scoped_requests(tmp_path, name_suffix="agree", count=1)
        first = _fake_ineligibility(request.run_key)
        terminal_scope = validation_runner_module._terminal_candidate_scope_digest(
            validation_candidate_scope_digest(request.run_key), first.terminal_authority_sha256
        )
        output_root = tmp_path / "out"
        validation_runner_module._persist_terminal_event(output_root, terminal_scope, first)

        identical_peer = _fake_ineligibility(request.run_key)
        assert identical_peer == first

        persisted = validation_runner_module._persist_terminal_event(
            output_root, terminal_scope, identical_peer
        )
        assert persisted == first

    def test_terminal_discovery_removes_an_already_cached_same_scope_receipt(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """P2-3 concurrency transition 1: a receipt already cached on disk
        from a *prior* call (never resolved via a future in this exact
        call) must still be discarded once a same-scope sibling proves
        candidate-wide terminal ineligibility in a later call."""
        import tradebot.backtest.validation_runner as validation_runner_module

        cached_request, trigger_request = _make_scoped_requests(
            tmp_path, name_suffix="prior-receipt", count=2
        )
        runner = _thread_runner(tmp_path)
        first_batch = runner.run((cached_request,))
        assert len(first_batch.receipts) == 1

        current_authority = validation_runner_module.validation_terminal_authority_sha256()
        outcomes = {
            trigger_request.run_key.digest: _fake_ineligibility(
                trigger_request.run_key, terminal_authority_sha256=current_authority
            )
        }
        monkeypatch.setattr(
            validation_runner_module,
            "_run_candidate_subprocess",
            _canned_run_candidate_subprocess(outcomes),
        )

        second_batch = runner.run((cached_request, trigger_request))

        assert second_batch.receipts == (), "the prior cached receipt must be removed"
        (result,) = second_batch.ineligibilities
        assert result.discarded_run_keys == (cached_request.run_key,), (
            "discarded_run_keys must be exactly the one other same-scope request, never a "
            "superset/subset nor include the triggering request itself"
        )

    def test_terminal_discovery_cancels_a_not_yet_started_same_scope_pending_future(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """P2-3 concurrency transition 2: a same-scope future that has not
        yet started when a sibling is proven terminal is actually cancelled
        -- forced deterministically via `_ImmediateExecutor`'s `held_digests`
        (a genuinely never-started, inspectable `Future`), never merely
        inferred from a real executor's own timing."""
        import tradebot.backtest.validation_runner as validation_runner_module

        held_request, trigger_request = _make_scoped_requests(
            tmp_path, name_suffix="cancel-pending", count=2
        )
        current_authority = validation_runner_module.validation_terminal_authority_sha256()
        outcomes = {
            trigger_request.run_key.digest: _fake_ineligibility(
                trigger_request.run_key, terminal_authority_sha256=current_authority
            )
        }
        monkeypatch.setattr(
            validation_runner_module,
            "_run_candidate_subprocess",
            _canned_run_candidate_subprocess(outcomes),
        )
        executor = _ImmediateExecutor(held_digests=frozenset({held_request.run_key.digest}))
        runner = ValidationRunner(tmp_path / "out", executor_factory=lambda: executor)

        batch = runner.run((held_request, trigger_request))

        assert batch.receipts == ()
        (result,) = batch.ineligibilities
        assert result.discarded_run_keys == (held_request.run_key,), (
            "discarded_run_keys must be exactly the one other same-scope request, never a "
            "superset/subset nor include the triggering request itself"
        )
        held_future = executor.held_futures[held_request.run_key.digest]
        assert held_future.cancelled(), "the not-yet-started same-scope future must be cancelled"

    def test_late_same_scope_success_is_suppressed_after_terminal_discovery(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """P2-3 concurrency transition 3: a same-scope future that has
        *already started* (so best-effort cancellation deterministically
        fails, mirroring a real in-flight worker) and only completes with a
        successful receipt after its scope already went terminal must have
        that late success ignored -- never added to `receipts`, never
        allowed to resurrect a candidate already sealed ineligible."""
        import tradebot.backtest.validation_runner as validation_runner_module

        late_request, trigger_request = _make_scoped_requests(
            tmp_path, name_suffix="late-success", count=2
        )
        current_authority = validation_runner_module.validation_terminal_authority_sha256()
        outcomes = {
            trigger_request.run_key.digest: _fake_ineligibility(
                trigger_request.run_key, terminal_authority_sha256=current_authority
            ),
            late_request.run_key.digest: _fake_receipt(late_request.run_key),
        }
        monkeypatch.setattr(
            validation_runner_module,
            "_run_candidate_subprocess",
            _canned_run_candidate_subprocess(outcomes),
        )
        executor = _ImmediateExecutor(late_digests=frozenset({late_request.run_key.digest}))
        runner = ValidationRunner(tmp_path / "out", executor_factory=lambda: executor)

        batch = runner.run((late_request, trigger_request))

        assert batch.receipts == (), "the late same-scope success must never be resurrected"
        (result,) = batch.ineligibilities
        assert result.discarded_run_keys == (late_request.run_key,), (
            "discarded_run_keys must be exactly the one other same-scope request, never a "
            "superset/subset nor include the triggering request itself"
        )

    def test_stale_authority_terminal_record_never_blocks_current_authority_execution(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """P3: a terminal record durably persisted under an old/different
        `validation_terminal_authority_sha256` must never disqualify or
        otherwise short-circuit the identical candidate once the current
        authority differs -- the request must actually execute, never reuse
        the stale-authority evidence."""
        import tradebot.backtest.validation_runner as validation_runner_module

        (request,) = _make_scoped_requests(tmp_path, name_suffix="stale-authority", count=1)
        output_root = tmp_path / "out"

        old_authority = "1" * 64
        old_ineligibility = _fake_ineligibility(
            request.run_key, terminal_authority_sha256=old_authority
        )
        old_scope = validation_runner_module._terminal_candidate_scope_digest(
            validation_candidate_scope_digest(request.run_key), old_authority
        )
        validation_runner_module._persist_terminal_event(output_root, old_scope, old_ineligibility)

        new_authority = "2" * 64
        monkeypatch.setattr(
            validation_runner_module, "validation_terminal_authority_sha256", lambda: new_authority
        )
        call_count = {"n": 0}

        def _fake_success(req: ValidationRunRequest, **_kwargs: object):
            call_count["n"] += 1
            return _fake_receipt(req.run_key)

        monkeypatch.setattr(validation_runner_module, "_run_candidate_subprocess", _fake_success)

        runner = _thread_runner(tmp_path, output_name="out")
        batch = runner.run((request,))

        assert (
            call_count["n"] == 1
        ), "current-authority scope must actually execute, never reuse stale-authority evidence"
        assert batch.ineligibilities == ()
        assert len(batch.receipts) == 1
        assert batch.receipts[0].run_key == request.run_key
