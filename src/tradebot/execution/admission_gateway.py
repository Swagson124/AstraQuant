"""AdmissionExecutionGateway: the only path from a strategy Signal through
real Phase 7 admission to execution (Phase 8 Task 5D).

Owns exactly one `ExecutionHandler` and one `RiskContextService`. `route(...)`
admits (or rejects) one Signal and, for an ADMITTED entry, submits the real
Phase 7 OTO parent/protective-child pair through the same
`OtoSubmitter`/T2a-T2b mechanics the sanctioned entry-admission path already
uses; for an exit, it resolves the still-live protective target, prepares the
durable Phase 7C strategy-exit close-reservation handoff, and replaces the
protective stop through the handler's own atomic `replace_protection(...)` --
never a raw cancel-then-submit. `advance(bar)` is the only place this
handler's clock moves: it calls `on_bar`, discovers exactly the orders that
changed (whether filled or merely activated, e.g. an OTO child becoming
live), and atomically journals that batch through
`ExecutionLifecycleStore.ingest_execution_batch`. A pending `advance()` retry
(the batch was captured but ingestion did not yet commit) re-ingests that
exact captured batch on the next call for the same bar rather than calling
`on_bar` again, which would otherwise silently return `()` a second time and
lose the batch (`on_bar`'s own idempotent-replay contract).

Deliberately carries no mode flag: this module is shared by backtest, paper,
and live composition alike (only the concrete `ExecutionHandler`/broker
differ). Backtest-specific behavior (feeds, cost models, result composition)
never lives here.

The OTO submission surface (`submit_oto`/`recover_oto`) is not part of the
neutral `ExecutionHandler` Protocol -- Phase 8 proves simulator semantics
only (`SimulatedExecutionHandler` implements both directly); a handler that
lacks them fails closed with `GatewayHandlerCapabilityError` rather than an
opaque `AttributeError`.

`ProtectiveExitHandoffStore.resolve()`'s own fresh-authentication requires
the target/replacement orders' durable `orders` rows to already reflect the
handler's post-`replace_protection()` projection (target CANCELED,
replacement SUBMITTED) *before* `resolve()` runs.
`ProtectiveExitHandoffStore.stage_confirmed_replacement(...)` is the durable
staging primitive that performs exactly that write for a CONFIRMED outcome
(composing the private `_confirm_protective_exit_supersession_on_connection`
seam on `Phase7BCloseReservationStore`, the "confirm" half of
`_prepare_protective_exit_supersession_on_connection`'s "prepare" half);
`_route_exit_long` calls it between `replace_protection(...)` and
`store.resolve(...)` whenever the outcome is CONFIRMED.

A genuinely AMBIGUOUS outcome has its own dedicated staging primitive,
`ProtectiveExitHandoffStore.stage_ambiguous_replacement(...)`
(task5d-review-rejection.md Important 1): it durably stages whichever of the
three sanctioned quarantine profiles the handler's own reported
`target_order.status` indicates -- "submitted" (the replacement reached the
broker while the target's own fate stays open), "canceled" (the same
CANCELED/SUBMITTED shape `stage_confirmed_replacement` stages, just resolved
to AMBIGUOUS rather than CONFIRMED), or "filled" (the target itself was
genuinely filled, staged through `ExecutionLifecycleStore.
ingest_execution_batch`, never a hand-written fills insert) -- before
`resolve()`'s own fresh authentication will accept it. `REJECTED_NO_CHANGE`
(no order state actually changes), `FILLED_INSTEAD` (a fill-driven transition
`advance()`/`ExecutionLifecycleStore.ingest_execution_batch` already durably
records separately), and a `no live target` resolution need no staging here.

Crash recovery (Task5D Critical 2): a process crash between `store.prepare()`
returning and `store.resolve(...)` completing leaves a durable `PREPARED`
handoff with no further forward progress from this process. `_route_exit_long`
is unconditionally crash-safe for this: `resolve_live_target_for_exit`'s own
`existing_handoff` result already reports a still-`PREPARED` handoff (with its
still-live `target`) whenever one exists for the trigger; `_route_exit_long`
detects it and resumes via `store.reconstruct_prepared_replacement(...)`
(never a second `store.prepare()` call, which is not a safe resume -- see that
method's own docstring) instead of `store.prepare()`. The remaining sequence
-- `handler.replace_protection(...)`, `stage_confirmed_replacement(...)` on
CONFIRMED, `store.resolve(...)` -- is unchanged and is itself what makes every
crash point converge: `SimulatedExecutionHandler.replace_protection`'s own
`authenticated_replay` branch recognizes an already-CONFIRMED target/
replacement pair and returns the identical `CONFIRMED` result again rather
than re-mutating anything; `stage_confirmed_replacement` is its own
documented zero-DML replay-safe no-op against an already-staged projection;
and `resolve()` itself already tolerates a replay carrying the identical
evidence. No caller-invoked recovery method is needed -- a caller never needs
to invoke anything beyond routing the same signal/trigger through `route()`
again after a restart.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from tradebot.backtest.models import ExecutionResult
from tradebot.core.config import DEFAULT_CONFIG_DIR
from tradebot.core.identity import build_bar_identity
from tradebot.core.models import Bar, Fill, Order, OrderSide, OrderStatus, Signal, SignalAction
from tradebot.execution.admission.execution_lifecycle_models import ExecutionLifecycleReceipt
from tradebot.execution.admission.execution_lifecycle_store import ExecutionLifecycleStore
from tradebot.execution.admission.models import T2bIngestionOutcome
from tradebot.execution.admission.protective_exit_handoff_models import (
    ProtectiveExitHandoffIncoherentBrokerEvidenceError,
    ProtectiveExitHandoffNoLiveTargetError,
    ProtectiveExitHandoffStateError,
)
from tradebot.execution.admission.protective_exit_handoff_store import ProtectiveExitHandoffStore
from tradebot.execution.admission.risk_context_service import RiskContextService
from tradebot.execution.broker_evidence_adapter import BrokerEvidenceAdapter
from tradebot.execution.handler import ExecutionHandler
from tradebot.execution.oto_submitter import OtoSubmitter
from tradebot.execution.replacement_models import ReplacementOutcome

_SUPPORTED_SIGNAL_ACTIONS = frozenset({SignalAction.ENTER_LONG, SignalAction.EXIT_LONG})


class AdmissionExecutionGatewayError(Exception):
    """Base class for every domain exception this module raises."""


class GatewayConstructionError(AdmissionExecutionGatewayError):
    """Raised when the gateway is constructed against a non-conforming
    `risk_context_service`/`handler` pair -- the "engine/handler mismatch"
    guard: a caller must never be able to wire a handler that does not
    actually implement `ExecutionHandler`."""


class GatewayInputError(AdmissionExecutionGatewayError):
    """Raised when `route`/`advance` is called with a hostile or
    structurally invalid argument -- never silently coerced."""


class GatewayHandlerCapabilityError(AdmissionExecutionGatewayError):
    """Raised when the owned handler lacks a capability an ENTER_LONG route
    requires (`submit_oto`/`recover_oto`) -- Phase 8 proves simulator
    semantics only; a future paper/live handler must fail closed here until
    it independently implements equivalent OTO submission mechanics."""


class GatewayAdvanceProtocolError(AdmissionExecutionGatewayError):
    """Raised when `advance(bar)` is called for a new bar/symbol while an
    earlier bar's batch for that same symbol is still pending -- either not
    yet durably ingested, or (Task9 exact-review remediation, Finding 2)
    already ingested but not yet synchronized into the high-water mark -- a
    caller must retry `advance()` with the identical bar until it succeeds,
    never silently skip ahead. Also raised when a retry's `symbol`/`end`
    match the pending batch's but the bar's full canonical content
    (`build_bar_identity`) does not -- a same-symbol/end OHLC mutation is a
    different bar, not a legitimate retry of the one already captured, and
    independent-review remediation (Task5D, Minor 2) requires it to fail
    closed rather than being silently accepted."""


@dataclass(frozen=True)
class AdmissionRouteReceipt:
    """The outcome of one `AdmissionExecutionGateway.route(...)` call.
    Never carries a hand-built verdict/reservation/handoff -- every field is
    copied from what `RiskContextService`/`ProtectiveExitHandoffStore`
    itself already durably decided."""

    signal_action: SignalAction
    trigger_key: str
    outcome: str
    rejection_reason: str | None = None
    entry_reservation_id: str | None = None
    contingent_authorization_id: str | None = None
    parent_client_order_id: str | None = None
    protective_client_order_id: str | None = None
    handoff_id: str | None = None
    replacement_outcome: ReplacementOutcome | None = None


@dataclass(frozen=True)
class ExecutionAdvanceReceipt:
    """The outcome of one `AdmissionExecutionGateway.advance(bar)` call.
    `lifecycle_receipt` is `None` exactly when nothing changed this bar (no
    order the handler owns changed state) -- `ingest_execution_batch` is
    never called with an empty batch."""

    bar_end: datetime
    execution_results: tuple[ExecutionResult, ...]
    lifecycle_receipt: ExecutionLifecycleReceipt | None


@dataclass(frozen=True)
class _PendingExecutionBatch:
    """`lifecycle_receipt` is `None` until `ingest_execution_batch` commits
    it (Task9 exact-review remediation, Finding 2) -- a batch pending only
    on the still-uningested side of that call is retried by re-ingesting
    `orders`/`fills` unchanged; a batch already carrying a `lifecycle_
    receipt` is retried by skipping `handler.on_bar`/re-ingestion entirely
    and retrying only the still-pending `synchronize_high_water_mark`."""

    bar_end: datetime
    bar_identity: str
    orders: tuple[Order, ...]
    fills: tuple[Fill, ...]
    execution_results: tuple[ExecutionResult, ...]
    lifecycle_receipt: ExecutionLifecycleReceipt | None = None


def _require_oto_port(handler: ExecutionHandler) -> ExecutionHandler:
    if not (
        callable(getattr(handler, "submit_oto", None))
        and callable(getattr(handler, "recover_oto", None))
    ):
        raise GatewayHandlerCapabilityError(
            "route: ENTER_LONG admission requires a handler exposing submit_oto/recover_oto "
            f"(Phase 8 simulator scope only); got {type(handler)!r}"
        )
    return handler


class AdmissionExecutionGateway:
    """The one router/advancer (Phase 8 Task 5D). See module docstring."""

    def __init__(
        self,
        *,
        risk_context_service: RiskContextService,
        handler: ExecutionHandler,
        config_dir: Path = DEFAULT_CONFIG_DIR,
    ) -> None:
        if type(risk_context_service) is not RiskContextService:
            raise GatewayConstructionError(
                "AdmissionExecutionGateway: risk_context_service must be an exact "
                f"RiskContextService, got {type(risk_context_service)!r}"
            )
        if not isinstance(handler, ExecutionHandler):
            raise GatewayConstructionError(
                "AdmissionExecutionGateway: handler must implement the ExecutionHandler "
                f"protocol, got {type(handler)!r}"
            )
        self._risk_context_service = risk_context_service
        self._handler = handler
        # Independent-review remediation (Finding 2, fourth pass): this is
        # the live production admission-routing path (not just a post-hoc
        # verification helper) -- `_route_exit_long` threads this exact
        # snapshot into every store it constructs, defaulting to the
        # committed `DEFAULT_CONFIG_DIR` for every pre-existing caller's
        # exact prior behavior. A caller composing this gateway for a
        # specific run whose own runtime config genuinely diverges from
        # the committed default (e.g. `tradebot.backtest.runner`, via its
        # own `snapshot_runtime_config_dir`) must pass that exact snapshot
        # explicitly.
        self._config_dir = config_dir
        self._pending_batches: dict[str, _PendingExecutionBatch] = {}

    # --- routing ---

    def route(
        self,
        *,
        signal: Signal,
        source_bar: Bar,
        evaluated_at: datetime,
        ownership_token: str | None = None,
    ) -> AdmissionRouteReceipt:
        if type(signal) is not Signal:
            raise GatewayInputError(f"route: signal must be an exact Signal, got {type(signal)!r}")
        if type(source_bar) is not Bar:
            raise GatewayInputError(
                f"route: source_bar must be an exact Bar, got {type(source_bar)!r}"
            )
        if signal.action not in _SUPPORTED_SIGNAL_ACTIONS:
            raise GatewayInputError(f"route: unsupported signal.action {signal.action!r}")

        # Derived from the signal's own timeframe (Task 5D plan: "Derive
        # expiries from timeframe/config and persisted event evidence") --
        # never a caller-supplied guess, never hand-built evidence.
        expiry = evaluated_at + signal.timeframe.nominal_duration

        if signal.action is SignalAction.ENTER_LONG:
            if ownership_token is None:
                raise GatewayInputError("route: ENTER_LONG requires an ownership_token")
            return self._route_enter_long(
                signal=signal,
                source_bar=source_bar,
                evaluated_at=evaluated_at,
                expiry=expiry,
                ownership_token=ownership_token,
            )
        return self._route_exit_long(
            signal=signal, source_bar=source_bar, evaluated_at=evaluated_at, expiry=expiry
        )

    def _route_enter_long(
        self,
        *,
        signal: Signal,
        source_bar: Bar,
        evaluated_at: datetime,
        expiry: datetime,
        ownership_token: str,
    ) -> AdmissionRouteReceipt:
        verdict = self._risk_context_service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=source_bar,
            economic_expiry_at=expiry,
            entry_reservation_expires_at=expiry,
            evaluated_at=evaluated_at,
            ownership_token=ownership_token,
        )
        if verdict.outcome != "ADMITTED":
            return AdmissionRouteReceipt(
                signal_action=signal.action,
                trigger_key=verdict.trigger_key,
                outcome="REJECTED",
                rejection_reason=verdict.rejection_reason,
            )

        spec = self._risk_context_service.resolve_executable_entry_submission_spec(
            trigger_key=verdict.trigger_key
        )
        port = _require_oto_port(self._handler)
        submitter = OtoSubmitter(port, self._risk_context_service.new_admission_store())
        # A replay of an already-ADMITTED trigger_key (verdict replay) whose
        # OTO submission already fully resolved (T2a and T2b both already
        # committed in an earlier route() call) must never re-submit --
        # AdmissionStore.t2a_presubmit_admission's own replay path only
        # tolerates a retry *before* T2b converts the contingent
        # authorization, not after. `recover` is the sanctioned idempotent
        # seam for "already resolved" (mirrors the precedent all-five
        # entry/protection component test's own recovery call); it returns
        # None only when the broker genuinely has no record yet, in which
        # case this is a real first submission.
        result = submitter.recover(parent_client_order_id=spec.parent_client_order_id)
        if result is None:
            result = submitter.submit(
                entry_reservation_id=spec.entry_reservation_id,
                contingent_authorization_id=spec.contingent_authorization_id,
                parent_client_order_id=spec.parent_client_order_id,
                canonical_identity=spec.canonical_identity,
                strategy_id=spec.strategy_id,
                symbol=spec.symbol,
                quantity=spec.entry_quantity_scaled,
                limit_price=spec.entry_limit_price_scaled,
                stop_price=spec.protective_stop_price_scaled,
                protective_order_type=spec.protective_order_type,
                protective_limit_price=spec.protective_limit_price_scaled,
                time_in_force=spec.entry_time_in_force,
                quantity_scale=spec.quantity_scale,
                price_scale=spec.price_scale,
            )
        if result.outcome not in (
            T2bIngestionOutcome.RESOLVED,
            T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING,
        ):
            raise AdmissionExecutionGatewayError(
                f"route: OTO submission integrity failure {result.outcome!r}: {result.detail}"
            )

        return AdmissionRouteReceipt(
            signal_action=signal.action,
            trigger_key=verdict.trigger_key,
            outcome="ADMITTED",
            entry_reservation_id=spec.entry_reservation_id,
            contingent_authorization_id=spec.contingent_authorization_id,
            parent_client_order_id=spec.parent_client_order_id,
        )

    def _route_exit_long(
        self, *, signal: Signal, source_bar: Bar, evaluated_at: datetime, expiry: datetime
    ) -> AdmissionRouteReceipt:
        intake = self._risk_context_service.record_strategy_exit_signal(
            signal=signal,
            source_bar=source_bar,
            economic_expiry_at=expiry,
            evaluated_at=evaluated_at,
        )
        trigger_key = intake.trigger_key

        conn = self._risk_context_service.open_execution_connection()
        try:
            store = ProtectiveExitHandoffStore(conn, self._handler, config_dir=self._config_dir)
            prepared_partial = store.reconstruct_prepared_partial_entry_exit(
                trigger_key=trigger_key
            )
            if prepared_partial is not None:
                (
                    partial_close_id,
                    parent_client_order_id,
                    target_client_order_id,
                    replacement,
                ) = prepared_partial
                replacement_result = self._handler.replace_protection(
                    target_client_order_id=target_client_order_id,
                    replacement=replacement,
                )
                store.confirm_partial_entry_exit(
                    close_reservation_id=partial_close_id,
                    parent_client_order_id=parent_client_order_id,
                    result=replacement_result,
                )
                return AdmissionRouteReceipt(
                    signal_action=signal.action,
                    trigger_key=trigger_key,
                    outcome="HANDOFF_CONFIRMED",
                    handoff_id=replacement.instruction_id,
                    protective_client_order_id=target_client_order_id,
                    replacement_outcome=replacement_result.outcome,
                )
            try:
                resolved = store.resolve_live_target_for_exit(trigger_key=trigger_key)
            except ProtectiveExitHandoffNoLiveTargetError:
                # `advance(bar)` always runs before that same bar's own
                # strategy dispatch (`EventDrivenEngine`'s own architecture):
                # the protective stop can genuinely have already filled and
                # closed this episode through `ExecutionLifecycleStore.
                # ingest_execution_batch` before this EXIT_LONG signal was
                # ever dispatched. Only this exact resolver failure (zero
                # candidate graphs, no existing handoff) is checked against
                # that sanctioned possibility -- every other
                # `ProtectiveExitHandoffStateError` sibling (malformed
                # trigger/envelope, multiple candidates, relationship
                # mismatches) is a genuine hard failure and propagates
                # unchanged.
                # Codex Ultra remediation (Finding 4), amended by the
                # strict-postclosure duplicate remediation: `has_entry_
                # never_admitted_for_exit` is tested first, strict `find_
                # protective_fill_closed_episode` second. Historically,
                # `find_protective_fill_closed_episode` hard-failed on
                # *every* distinct intervening EXIT_LONG by design, so a
                # stale second, distinct EXIT_LONG reusing an already-
                # consumed protective-fill closure could never resolve as
                # ALREADY_RESOLVED through it; the only sanctioned way such
                # a later, distinct EXIT_LONG resolved was a genuinely fresh
                # ENTER_LONG reactivation in between that was itself
                # authentically REJECTED with zero downstream descendants
                # (Phase 9 Packet B remediation, the one other narrowly-
                # scoped, explicitly authorized soft reject). `find_
                # protective_fill_closed_episode` has since been amended so
                # an intervening EXIT_LONG with a `decision_time` strictly
                # after the matched closure's own `closure_event_at` is
                # skipped rather than hard-failed only once it also has no
                # persisted `close_reservations` row at its own trigger_key
                # (any state/episode) and no persisted order at its own
                # deterministic SELL-side identity -- a rejection of two
                # specific, candidate-linked persisted records, never a
                # claim of exhaustively proven historical inertness.
                # `decision_time` alone is never sufficient: `position_
                # episodes` has no one-OPEN-per-strategy/symbol constraint
                # (schema.py), so an earlier, independently-OPEN episode
                # for the identical strategy/symbol can still be closed by
                # a genuinely admitted such EXIT_LONG. One at or before
                # that closure remains a hard failure, as does every
                # intervening ENTER_LONG regardless of timing. Checking
                # `has_entry_never_admitted_for_exit` first still ensures
                # the fresh-rejected-reentry
                # case is never masked by whichever outcome `find_
                # protective_fill_closed_episode` reaches on the very same
                # evidence graph. `has_entry_never_admitted_for_exit` is an
                # exact causal proof, not an aggregate absence check: it
                # authenticates that the immediately relevant ENTER_LONG for
                # this exact strategy/symbol/timeframe reached a terminal
                # REJECTED admission verdict with zero downstream
                # reservation/order state, and only then returns `True`. A
                # bare EXIT with no candidate at all, a pending/still-
                # admitted candidate, a distinct intervening EXIT that
                # already consumed the rejection, or any other genuine
                # anomaly all fall through to the strict protective-fill-
                # closure check (and, failing that, the hard failure) below
                # unchanged. Any `ProtectiveExitHandoffRelationshipMismatch
                # Error` (or other `ProtectiveExitHandoffStateError`
                # sibling) either check raises is a genuine hard failure and
                # propagates unchanged -- never caught or reinterpreted
                # here.
                if store.has_entry_never_admitted_for_exit(trigger_key=trigger_key):
                    # Local SQLite evidence alone is never sufficient to
                    # soften a hard failure: it is a journal, never the
                    # source of truth (AGENTS.md rule 5). One coherent
                    # broker/handler snapshot -- acquired only now, never
                    # trusted from an earlier point in this call -- must
                    # independently confirm zero *current* broker exposure
                    # for this exact symbol before the local proof of zero
                    # *local* downstream exposure is ever trusted.
                    broker_evidence = BrokerEvidenceAdapter(self._handler).acquire()
                    if not broker_evidence.is_coherent:
                        raise ProtectiveExitHandoffIncoherentBrokerEvidenceError(
                            f"trigger_key {trigger_key!r}: broker evidence did not stabilize "
                            f"after {broker_evidence.retry_count} attempt(s) -- refusing to "
                            "trust ENTRY_NEVER_ADMITTED against unconfirmed broker evidence"
                        )
                    if any(
                        position.symbol == signal.symbol for position in broker_evidence.positions
                    ) or any(
                        order.symbol == signal.symbol
                        for order in broker_evidence.broker_open_orders
                    ):
                        raise ProtectiveExitHandoffStateError(
                            f"trigger_key {trigger_key!r}: local evidence proves the immediately "
                            f"relevant ENTER_LONG for {signal.symbol!r} was never admitted, but "
                            "the broker currently reports a live position or open order for this "
                            "symbol -- refusing to trust local evidence over broker-grounded truth"
                        )
                    return AdmissionRouteReceipt(
                        signal_action=signal.action,
                        trigger_key=trigger_key,
                        outcome="ENTRY_NEVER_ADMITTED",
                    )
                if (
                    store.find_protective_fill_closed_episode(
                        trigger_key=trigger_key, source_bar=source_bar
                    )
                    is not None
                ):
                    # Independent-review remediation (Critical 3): local
                    # SQLite evidence alone is never sufficient to trust
                    # ALREADY_RESOLVED -- it is a journal, never the source
                    # of truth (AGENTS.md rule 5). One fresh coherent
                    # broker/handler snapshot, acquired only now, must
                    # independently confirm zero *current* broker exposure
                    # for this exact symbol before the local proof of a
                    # genuine protective-fill closure is ever trusted.
                    broker_evidence = BrokerEvidenceAdapter(self._handler).acquire()
                    if not broker_evidence.is_coherent:
                        raise ProtectiveExitHandoffIncoherentBrokerEvidenceError(
                            f"trigger_key {trigger_key!r}: broker evidence did not stabilize "
                            f"after {broker_evidence.retry_count} attempt(s) -- refusing to "
                            "trust ALREADY_RESOLVED against unconfirmed broker evidence"
                        )
                    if any(
                        position.symbol == signal.symbol for position in broker_evidence.positions
                    ) or any(
                        order.symbol == signal.symbol
                        for order in broker_evidence.broker_open_orders
                    ):
                        raise ProtectiveExitHandoffStateError(
                            f"trigger_key {trigger_key!r}: local evidence proves a genuine "
                            f"protective-fill closure for {signal.symbol!r}, but the broker "
                            "currently reports a live position or open order for this symbol -- "
                            "refusing to trust local evidence over broker-grounded truth"
                        )
                    return AdmissionRouteReceipt(
                        signal_action=signal.action,
                        trigger_key=trigger_key,
                        outcome="ALREADY_RESOLVED",
                    )
                raise
            if resolved.target is None:
                existing = resolved.existing_handoff
                outcome = (
                    "BLOCKED_FOR_RECONCILIATION"
                    if existing is not None and existing.state == "AMBIGUOUS"
                    else "ALREADY_RESOLVED"
                )
                return AdmissionRouteReceipt(
                    signal_action=signal.action,
                    trigger_key=trigger_key,
                    outcome=outcome,
                    handoff_id=existing.handoff_id if existing is not None else None,
                )

            if store.is_partial_entry_target(
                protective_close_reservation_id=resolved.protective_close_reservation_id
            ):
                partial_close_id, parent_client_order_id, replacement = (
                    store.prepare_partial_entry_exit(
                        trigger_key=trigger_key,
                        protective_close_reservation_id=resolved.protective_close_reservation_id,
                        target=resolved.target,
                        evaluated_at=evaluated_at,
                        expires_at=expiry,
                    )
                )
                replacement_result = self._handler.replace_protection(
                    target_client_order_id=resolved.target.client_order_id,
                    replacement=replacement,
                )
                store.confirm_partial_entry_exit(
                    close_reservation_id=partial_close_id,
                    parent_client_order_id=parent_client_order_id,
                    result=replacement_result,
                )
                return AdmissionRouteReceipt(
                    signal_action=signal.action,
                    trigger_key=trigger_key,
                    outcome="HANDOFF_CONFIRMED",
                    handoff_id=replacement.instruction_id,
                    protective_client_order_id=resolved.target.client_order_id,
                    replacement_outcome=replacement_result.outcome,
                )

            existing = resolved.existing_handoff
            if existing is not None and existing.state == "PREPARED":
                # Task5D Critical 2 crash-recovery: a prior route() call
                # already durably PREPARED this handoff and then crashed
                # somewhere before this call's own prepare()/
                # replace_protection()/resolve() sequence completed
                # (immediately after prepare(); after the handler's own
                # CONFIRMED return before staging; or after staging before
                # resolve()). Never call store.prepare() again -- resume
                # from durable evidence only (reconstruct_prepared_
                # replacement's own docstring explains why a second
                # prepare() call is not a safe resume).
                prepared = store.reconstruct_prepared_replacement(existing.handoff_id)
            else:
                prepared = store.prepare(
                    trigger_key=trigger_key,
                    protective_close_reservation_id=resolved.protective_close_reservation_id,
                    target=resolved.target,
                    evaluated_at=evaluated_at,
                    expires_at=expiry,
                )
            replacement_result = self._handler.replace_protection(
                target_client_order_id=prepared.record.target_client_order_id,
                replacement=prepared.replacement,
            )
            # `resolve()`'s own fresh authentication requires the
            # target/replacement orders' durable rows to already reflect the
            # exact outcome before it runs. REJECTED_NO_CHANGE changes no
            # order state and FILLED_INSTEAD is a fill-driven transition
            # `advance()`/`ingest_execution_batch` already durably records,
            # so neither needs staging here. CONFIRMED and AMBIGUOUS each
            # have their own dedicated staging primitive
            # (`stage_confirmed_replacement`/`stage_ambiguous_replacement`,
            # task5d-review-rejection.md Important 1).
            if replacement_result.outcome is ReplacementOutcome.CONFIRMED:
                store.stage_confirmed_replacement(
                    handoff_id=prepared.record.handoff_id, result=replacement_result
                )
            elif replacement_result.outcome is ReplacementOutcome.AMBIGUOUS:
                if replacement_result.target_order.status is OrderStatus.FILLED:
                    # This module owns every genuine fill-ingestion call
                    # (`ExecutionLifecycleStore.ingest_execution_batch`) --
                    # `ProtectiveExitHandoffStore` never imports that store
                    # (architecture boundary,
                    # tests/test_protective_exit_handoff.py's own
                    # `TestReconcileAmbiguity.
                    # test_no_handler_lifecycle_or_broker_execution_surface_referenced`).
                    # `stage_ambiguous_replacement`'s own "the target itself
                    # was genuinely filled" profile therefore requires this
                    # genuine fill already durably routed through lifecycle
                    # authority -- never a hand-written fills insert --
                    # before it runs.
                    target_order = replacement_result.target_order
                    fill = Fill(
                        fill_id=f"protective-exit-ambiguous-fill-{target_order.client_order_id}",
                        client_order_id=target_order.client_order_id,
                        symbol=target_order.symbol,
                        side=OrderSide.SELL,
                        quantity=target_order.filled_quantity,
                        price=target_order.filled_avg_price,
                        filled_at=(
                            target_order.updated_at
                            if target_order.updated_at is not None
                            else replacement_result.observed_at
                        ),
                    )
                    # protection_expires_at is structurally required but
                    # semantically inert here: this order is close-kind (the
                    # superseded protective stop's own reservation), never
                    # entry-kind, so ingest_execution_batch never applies it
                    # to materialize anything.
                    ExecutionLifecycleStore(conn).ingest_execution_batch(
                        orders=(target_order,),
                        fills=(fill,),
                        event_at=replacement_result.observed_at,
                        protection_expires_at=replacement_result.observed_at + timedelta(days=1),
                    )
                store.stage_ambiguous_replacement(
                    handoff_id=prepared.record.handoff_id, result=replacement_result
                )
            resolved_at = max(replacement_result.observed_at, evaluated_at) + timedelta(
                microseconds=1
            )
            resolved_record = store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=replacement_result,
                resolved_at=resolved_at,
            )
        finally:
            conn.close()

        return AdmissionRouteReceipt(
            signal_action=signal.action,
            trigger_key=trigger_key,
            outcome=f"HANDOFF_{resolved_record.state}",
            handoff_id=resolved_record.handoff_id,
            protective_client_order_id=resolved_record.target_client_order_id,
            replacement_outcome=replacement_result.outcome,
        )

    # --- advancement ---

    def advance(self, bar: Bar) -> ExecutionAdvanceReceipt:
        if type(bar) is not Bar:
            raise GatewayInputError(f"advance: bar must be an exact Bar, got {type(bar)!r}")

        pending = self._pending_batches.get(bar.symbol)
        if pending is not None:
            if pending.bar_end != bar.end:
                raise GatewayAdvanceProtocolError(
                    f"advance: symbol {bar.symbol!r} has an unfinished captured batch for "
                    f"bar_end {pending.bar_end!r} -- retry advance() with that exact bar before "
                    f"advancing to bar_end {bar.end!r}"
                )
            bar_identity = build_bar_identity(bar)
            if pending.bar_identity != bar_identity:
                raise GatewayAdvanceProtocolError(
                    f"advance: symbol {bar.symbol!r} has an unfinished captured batch for "
                    f"bar_end {pending.bar_end!r} whose content does not match this retry's bar "
                    f"(pending bar_identity {pending.bar_identity!r} != retry bar_identity "
                    f"{bar_identity!r}) -- retry advance() with the exact same bar, never a "
                    "same-symbol/end bar with different OHLC/volume content"
                )
            if pending.lifecycle_receipt is not None:
                # Task9 exact-review remediation, Finding 2: this bar's own
                # order/fill batch already durably committed through
                # ExecutionLifecycleStore.ingest_execution_batch on an
                # earlier advance() call that then failed before
                # synchronize_high_water_mark completed. Never re-run
                # handler.on_bar or re-ingest here -- on_bar's own
                # idempotent-replay contract would otherwise silently
                # return () a second time, and this call would report an
                # empty batch/no lifecycle receipt for a bar that already
                # durably committed one. Only the still-pending
                # high-water-mark sync is retried; on success, the
                # original execution_results/lifecycle_receipt this batch
                # already produced are returned unchanged.
                self._risk_context_service.synchronize_high_water_mark(observed_at=bar.end)
                self._pending_batches.pop(bar.symbol, None)
                return ExecutionAdvanceReceipt(
                    bar_end=bar.end,
                    execution_results=pending.execution_results,
                    lifecycle_receipt=pending.lifecycle_receipt,
                )
            orders = pending.orders
            fills = pending.fills
            execution_results = pending.execution_results
        else:
            # Task 9 exact-review remediation (CRITICAL ordering fix): the
            # Phase7D daily-loss baseline must roll from broker evidence
            # acquired *before* `handler.on_bar` ever mutates this bar's own
            # equity -- otherwise a loss on the first bar of a new UTC day
            # is silently absorbed into that same day's own opening
            # baseline instead of being measured against it. Only reached
            # on a genuinely fresh (non-retry) attempt: a captured-batch
            # retry after a mid-ingestion crash must never re-roll (the
            # first attempt's roll, using the true pre-bar evidence, is
            # already durable by the time any retry runs).
            self._risk_context_service.roll_daily_baseline_for_new_trading_day(observed_at=bar.end)
            pre_snapshot = {
                order.client_order_id: order for order in self._handler.list_open_orders()
            }
            execution_results = self._handler.on_bar(bar)
            changed_ids = {result.fill.client_order_id for result in execution_results}
            for client_order_id, pre_order in pre_snapshot.items():
                post_order = self._handler.get_order(client_order_id)
                if post_order is not None and post_order != pre_order:
                    changed_ids.add(client_order_id)
            orders = tuple(
                self._handler.get_order(client_order_id) for client_order_id in sorted(changed_ids)
            )
            fills = tuple(result.fill for result in execution_results)
            bar_identity = build_bar_identity(bar)
            if orders:
                self._pending_batches[bar.symbol] = _PendingExecutionBatch(
                    bar_end=bar.end,
                    bar_identity=bar_identity,
                    orders=orders,
                    fills=fills,
                    execution_results=execution_results,
                )

        if not orders:
            self._pending_batches.pop(bar.symbol, None)
            # Task 9 exact-review remediation: high-water-mark sync runs
            # every bar this gateway advances through -- even a bar with
            # zero order/fill changes for this symbol -- since equity can
            # have moved from a different symbol's own fill this identical
            # bar. Always after this bar's own handler state is already
            # current, always before this exact bar's own strategy
            # dispatch/admission: `EventDrivenEngine.run` calls
            # `gateway.advance(bar)` then immediately dispatches that same
            # bar object's own signals -- this bar's own advance() always
            # precedes its own dispatch, but the engine does not wait for
            # every other same-timestamp symbol's own `advance()` call to
            # return first. The daily baseline was already rolled (if a
            # new day) from pre-bar evidence above -- never here.
            self._risk_context_service.synchronize_high_water_mark(observed_at=bar.end)
            return ExecutionAdvanceReceipt(
                bar_end=bar.end, execution_results=execution_results, lifecycle_receipt=None
            )

        conn = self._risk_context_service.open_execution_connection()
        try:
            # Honestly derived from this bar's own timeframe (mirrors
            # route()'s own expiry derivation from
            # signal.timeframe.nominal_duration above) -- Task5D Important 2
            # remediation (Mark, 2026-08-10 binding decision): protection
            # remains episode-bound until flat. This value is initial OTO
            # materialization/retry metadata only
            # (`OtoProtectionLifecycleStore.materialize_from_entry_fill`'s
            # own first-materialization deadline,
            # `oto_protection_store._canonical_first_materialization_expiry`)
            # -- never an ongoing per-episode deadline. Elapsed
            # materialization time cannot invalidate a later handoff:
            # `ProtectiveExitHandoffStore._prepare_on_connection` never
            # re-checks this stored value against wall/event time.
            receipt = ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=orders,
                fills=fills,
                event_at=bar.end,
                protection_expires_at=bar.end + bar.timeframe.nominal_duration,
            )
        finally:
            conn.close()

        # Task9 exact-review remediation, Finding 2: this batch just
        # durably committed -- retain it (now carrying its own
        # lifecycle_receipt) rather than popping immediately, so a
        # synchronize_high_water_mark failure below leaves this exact
        # committed batch retrievable by the retry branch above on the
        # next advance() call for this identical bar, instead of that
        # retry silently re-running handler.on_bar and losing the batch
        # from its own return value. Only popped once the sync below also
        # succeeds.
        self._pending_batches[bar.symbol] = _PendingExecutionBatch(
            bar_end=bar.end,
            bar_identity=bar_identity,
            orders=orders,
            fills=fills,
            execution_results=execution_results,
            lifecycle_receipt=receipt,
        )
        # Task 9 exact-review remediation: see the identical sync call/
        # rationale on the "no orders" early-return path above -- this
        # bar's own lifecycle batch is now durable, so equity is current;
        # strategy dispatch/admission for this bar has not started.
        self._risk_context_service.synchronize_high_water_mark(observed_at=bar.end)
        self._pending_batches.pop(bar.symbol, None)
        return ExecutionAdvanceReceipt(
            bar_end=bar.end, execution_results=execution_results, lifecycle_receipt=receipt
        )
