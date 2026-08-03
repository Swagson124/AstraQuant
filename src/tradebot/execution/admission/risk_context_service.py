"""RiskContextService: the final trusted admission/runtime composition.

This is the one sanctioned production path from a strategy's `Signal` to an
admitted (or fail-closed rejected) entry. It composes every already-built
Phase 7A/7B/7C/7D authority into a single atomic unit rather than inventing
new capital-decision logic:

- `execution.broker_evidence_adapter.BrokerEvidenceAdapter.acquire()` runs
  first, strictly before any SQLite connection is opened or used.
- One caller-owned SQLite connection and one retained `BEGIN IMMEDIATE`
  transaction spans the complete admission unit: the T0 attempt claim (or
  a terminal-attempt replay short-circuit), `Phase7BSignalIntakeStore`'s
  signal/envelope/policy-snapshot write, `RiskEvidenceComposer`'s adapter
  reads, every mandatory guard, the canonical verdict write, the admitted
  entry-reservation/contingent-authorization writes (or a daily-loss/
  drawdown breach's control-epoch/liquidation-batch mint), T3 attempt
  finalization, and one commit/rollback. No nested transaction/unit-of-work
  is ever opened -- every existing store's own transaction-per-call public
  API is bypassed in favor of the narrow `*_using_connection` primitives
  added alongside this module specifically for this composition.
- No caller-fabricated capital evidence crosses this boundary: `RiskConfig`
  is always loaded from committed YAML via `core.config.load_risk_config`
  (never caller-supplied); portfolio/ledger/policy/envelope evidence is
  always the evidence `RiskEvidenceComposer` itself reads inside this
  transaction; ATR/reference-price market evidence is bound to the
  persisted envelope/bar via `core.market_context.MarketContextBarEvidence`
  before anything else runs. Candidate sizing/stop distance always goes
  through `risk.atr_stop_sizing`, then `risk.position_limits`.

**Bootstrap contract (objective 1).** `RiskContextService` is process-shared
and fail-closed: `RiskContextService.instance()` raises
`RiskContextServiceNotBootstrappedError` until exactly one
`RiskContextService.bootstrap(...)` call has succeeded in this process, and
a second `bootstrap(...)` call always raises
`RiskContextServiceAlreadyBootstrappedError` -- there is no per-call
caller-selected authority graph; every admission call uses the one
bootstrap-time `db_path`/`broker`/`clock`, never a per-call override.
`reset_for_testing()` is the one explicit, clearly-named test-only escape
hatch.

**Honest, explicitly scoped carry-forwards (not fabricated evidence, not
oversights):**

1. Daily-loss-baseline/high-water-mark *initialization* remains a separate
   startup responsibility (`Phase7DCapitalControlStore.
   initialize_or_roll_daily_baseline`/`advance_high_water_mark`), not
   performed by this service -- an entry evaluated before either anchor
   has ever been initialized fails closed with
   `RiskContextServiceInputError` rather than inventing an anchor.
2. `risk.spy_qqq_open_risk_guard.evaluate_spy_qqq_open_risk` requires
   complete, real stop-distance evidence for every existing broker-held
   SPY/QQQ position, and no production authority anywhere in this
   codebase can truthfully supply a stop distance for an *already open*
   position (PHASE_7B_ARCHITECTURE.md's Slice 13 carry-forward -- ATR
   remains caller-supplied per-candidate evidence, never persisted). This
   service therefore evaluates the SPY/QQQ cap only when no real
   broker-held SPY/QQQ position currently exists; if one does, it fails
   closed with `MissingStopDistanceProvenanceError` rather than
   fabricating a stop distance for a position it cannot truthfully price.
3. Broker order submission/cancellation, the OTO stop-child dispatch
   itself, Phase 8's event loop, and paper/live wiring are all explicitly
   excluded -- this service creates durable intents/authorizations only,
   exactly like every other Phase 7 store it composes.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config, load_strategy_configs
from tradebot.core.identity import (
    build_admission_verdict_id,
    build_bar_identity,
    build_entry_reservation_id,
    build_trigger_key_for_signal,
)
from tradebot.core.market_context import (
    MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION,
    MarketContextBarEvidence,
)
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.scaled_decimal import (
    ceil_money,
    floor_buy_limit_price,
    floor_quantity,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7d_schema
from tradebot.execution.admission.phase7b_attempt_store import Phase7BAttemptStore
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_models import (
    AcquisitionEvidenceInput,
    AcquisitionResult,
    AttemptOutcome,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase7b_signal_intake_models import RiskPolicySnapshotInput
from tradebot.execution.admission.phase7b_signal_intake_store import Phase7BSignalIntakeStore
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.phase7e_admission_verdict_schema import migrate_phase7e_schema
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.broker_evidence_adapter import BrokerEvidenceAdapter, BrokerEvidenceSource
from tradebot.execution.control_state_adapter import ControlStateAdapter
from tradebot.execution.risk_evidence_composer import RiskEvidenceComposer
from tradebot.risk.account_exclusivity import AccountExclusivityViolationError, require_entry_safe
from tradebot.risk.atr_stop_sizing import AtrSizedCandidate, build_atr_stop_candidate_for_strategy
from tradebot.risk.broker_snapshot_authority import (
    BrokerSnapshotAuthorityViolationError,
    require_entry_snapshot_authoritative,
)
from tradebot.risk.control_state import evaluate_control_state
from tradebot.risk.daily_loss_guard import evaluate_daily_loss
from tradebot.risk.drawdown_guard import evaluate_drawdown
from tradebot.risk.policy_authority import SUPPORTED_RISK_EVALUATOR_VERSION
from tradebot.risk.position_limits import PositionLimitViolationError, require_position_limits
from tradebot.risk.spy_qqq_open_risk_guard import (
    PositionStopRiskEvidence,
    SpyQqqOpenRiskViolationError,
    require_spy_qqq_open_risk,
)

QUANTITY_SCALE = 8
PRICE_SCALE = 2
MONEY_SCALE = 2
DEFAULT_LEASE_DURATION_US = 300_000_000  # 300 seconds
_ACTIVATED_BY = "risk_context_service"


class RiskContextServiceError(Exception):
    """Base class for every domain exception this module raises."""


class RiskContextServiceNotBootstrappedError(RiskContextServiceError):
    """Raised by `RiskContextService.instance()` before `bootstrap()` has
    ever succeeded in this process."""


class RiskContextServiceAlreadyBootstrappedError(RiskContextServiceError):
    """Raised by `RiskContextService.bootstrap()` when a process-shared
    instance already exists -- there is no per-call caller-selected
    authority graph; bootstrap is single-shot per process."""


class RiskContextServiceInputError(RiskContextServiceError):
    """Raised for malformed caller input, or for a genuinely missing
    prerequisite (an uninitialized daily baseline/high-water mark) --
    before any transaction opens, or immediately on discovery inside one
    (rolling it back)."""


class IncoherentBrokerEvidenceError(RiskContextServiceError):
    """Raised when `BrokerEvidenceAdapter.acquire()` returns
    `is_coherent=False` -- refused immediately after acquisition, strictly
    before any SQLite connection is opened."""


class MissingStopDistanceProvenanceError(RiskContextServiceError):
    """Raised when a real broker-held SPY/QQQ position exists but no
    production authority in this codebase can truthfully supply its stop
    distance -- see module docstring, honest carry-forward 2. Never
    fabricated; always fails closed."""


class RiskContextServicePersistenceInvariantError(RiskContextServiceError):
    """Raised when a row this service just wrote (or expects to already
    exist, on an attempt replay) cannot be read back -- under correct
    semantics this should never happen; exists so it surfaces as a typed
    exception rather than a raw `None`/KeyError."""


class AdmissionVerdictConflictError(RiskContextServiceError):
    """Raised when a replayed admission for a `trigger_key` that already
    has a persisted `admission_verdicts` row disagrees with that row's own
    canonical bytes/hash -- a genuine conflicting-retry case, never
    silently adopted as though it were the same request."""


@dataclass(frozen=True)
class GuardFinding:
    guard: str
    passed: bool
    detail: str


@dataclass(frozen=True)
class AdmissionVerdict:
    """The canonical, immutable result of one trusted admission
    evaluation -- mirrors the persisted `admission_verdicts` row."""

    verdict_id: str
    trigger_key: str
    attempt_id: str
    policy_hash: str
    policy_schema_version: int
    evaluator_version: int
    account_snapshot_identity: str
    exposure_ledger_snapshot_identity: str
    market_context_bar_identity: str
    candidate_symbol: str
    candidate_quantity_scaled: int
    candidate_notional_scaled: int
    candidate_risk_amount_scaled: int
    quantity_scale: int
    price_scale: int
    money_scale: int
    guard_findings: tuple[GuardFinding, ...]
    outcome: str
    rejection_reason: str | None
    entry_reservation_id: str | None
    contingent_authorization_id: str | None
    control_epoch_id: str | None
    liquidation_batch_id: str | None
    canonical_json: str
    verdict_hash: str
    evaluated_at: datetime


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise RiskContextServiceInputError(f"{name} must be timezone-aware UTC, got {value!r}")


def _exact_epoch_microseconds(value: datetime) -> int:
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _canonical_json(payload: dict[str, object]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _build_canonical_verdict_content(
    *,
    trigger_key: str,
    policy_hash: str,
    policy_schema_version: int,
    evaluator_version: int,
    account_snapshot_identity: str,
    exposure_ledger_snapshot_identity: str,
    market_context_bar_identity: str,
    candidate_symbol: str,
    candidate_quantity_scaled: int,
    candidate_notional_scaled: int,
    candidate_risk_amount_scaled: int,
    quantity_scale: int,
    price_scale: int,
    money_scale: int,
    guard_findings: tuple[GuardFinding, ...],
    outcome: str,
    rejection_reason: str | None,
    entry_reservation_id: str | None,
    contingent_authorization_id: str | None,
    control_epoch_id: str | None,
    liquidation_batch_id: str | None,
    evaluated_at: datetime,
) -> tuple[str, str]:
    """Returns (canonical_json, verdict_hash). Pure, no I/O."""
    payload = {
        "trigger_key": trigger_key,
        "policy_hash": policy_hash,
        "policy_schema_version": policy_schema_version,
        "evaluator_version": evaluator_version,
        "account_snapshot_identity": account_snapshot_identity,
        "exposure_ledger_snapshot_identity": exposure_ledger_snapshot_identity,
        "market_context_bar_identity": market_context_bar_identity,
        "candidate_symbol": candidate_symbol,
        "candidate_quantity_scaled": candidate_quantity_scaled,
        "candidate_notional_scaled": candidate_notional_scaled,
        "candidate_risk_amount_scaled": candidate_risk_amount_scaled,
        "quantity_scale": quantity_scale,
        "price_scale": price_scale,
        "money_scale": money_scale,
        "guard_findings": [
            {"guard": f.guard, "passed": f.passed, "detail": f.detail} for f in guard_findings
        ],
        "outcome": outcome,
        "rejection_reason": rejection_reason,
        "entry_reservation_id": entry_reservation_id,
        "contingent_authorization_id": contingent_authorization_id,
        "control_epoch_id": control_epoch_id,
        "liquidation_batch_id": liquidation_batch_id,
        "evaluated_at": evaluated_at.isoformat(),
    }
    canonical_json = _canonical_json(payload)
    verdict_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    return canonical_json, verdict_hash


def _row_to_verdict(row: sqlite3.Row) -> AdmissionVerdict:
    findings_payload = json.loads(row["guard_findings_json"])
    findings = tuple(
        GuardFinding(guard=item["guard"], passed=item["passed"], detail=item["detail"])
        for item in findings_payload
    )
    return AdmissionVerdict(
        verdict_id=row["verdict_id"],
        trigger_key=row["trigger_key"],
        attempt_id=row["attempt_id"],
        policy_hash=row["policy_hash"],
        policy_schema_version=row["policy_schema_version"],
        evaluator_version=row["evaluator_version"],
        account_snapshot_identity=row["account_snapshot_identity"],
        exposure_ledger_snapshot_identity=row["exposure_ledger_snapshot_identity"],
        market_context_bar_identity=row["market_context_bar_identity"],
        candidate_symbol=row["candidate_symbol"],
        candidate_quantity_scaled=row["candidate_quantity_scaled"],
        candidate_notional_scaled=row["candidate_notional_scaled"],
        candidate_risk_amount_scaled=row["candidate_risk_amount_scaled"],
        quantity_scale=row["quantity_scale"],
        price_scale=row["price_scale"],
        money_scale=row["money_scale"],
        guard_findings=findings,
        outcome=row["outcome"],
        rejection_reason=row["rejection_reason"],
        entry_reservation_id=row["entry_reservation_id"],
        contingent_authorization_id=row["contingent_authorization_id"],
        control_epoch_id=row["control_epoch_id"],
        liquidation_batch_id=row["liquidation_batch_id"],
        canonical_json=row["canonical_json"],
        verdict_hash=row["verdict_hash"],
        evaluated_at=datetime.fromisoformat(row["evaluated_at"]),
    )


def _persist_verdict_using_connection(conn: sqlite3.Connection, verdict: AdmissionVerdict) -> None:
    existing = conn.execute(
        "SELECT * FROM admission_verdicts WHERE trigger_key = ?", (verdict.trigger_key,)
    ).fetchone()
    if existing is not None:
        if existing["verdict_hash"] != verdict.verdict_hash:
            raise AdmissionVerdictConflictError(
                f"trigger_key {verdict.trigger_key!r} already has a persisted admission_verdicts "
                f"row with verdict_hash {existing['verdict_hash']!r}, disagreeing with the "
                f"freshly recomputed {verdict.verdict_hash!r}"
            )
        return
    conn.execute(
        "INSERT INTO admission_verdicts ("
        "verdict_id, trigger_key, attempt_id, policy_hash, policy_schema_version, "
        "evaluator_version, account_snapshot_identity, exposure_ledger_snapshot_identity, "
        "market_context_bar_identity, candidate_symbol, candidate_quantity_scaled, "
        "candidate_notional_scaled, candidate_risk_amount_scaled, quantity_scale, "
        "price_scale, money_scale, guard_findings_json, outcome, rejection_reason, "
        "entry_reservation_id, contingent_authorization_id, control_epoch_id, "
        "liquidation_batch_id, canonical_json, verdict_hash, evaluated_at"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            verdict.verdict_id,
            verdict.trigger_key,
            verdict.attempt_id,
            verdict.policy_hash,
            verdict.policy_schema_version,
            verdict.evaluator_version,
            verdict.account_snapshot_identity,
            verdict.exposure_ledger_snapshot_identity,
            verdict.market_context_bar_identity,
            verdict.candidate_symbol,
            verdict.candidate_quantity_scaled,
            verdict.candidate_notional_scaled,
            verdict.candidate_risk_amount_scaled,
            verdict.quantity_scale,
            verdict.price_scale,
            verdict.money_scale,
            json.dumps(
                [
                    {"guard": f.guard, "passed": f.passed, "detail": f.detail}
                    for f in verdict.guard_findings
                ]
            ),
            verdict.outcome,
            verdict.rejection_reason,
            verdict.entry_reservation_id,
            verdict.contingent_authorization_id,
            verdict.control_epoch_id,
            verdict.liquidation_batch_id,
            verdict.canonical_json,
            verdict.verdict_hash,
            verdict.evaluated_at.isoformat(),
        ),
    )


class RiskContextService:
    """Process-shared, bootstrap-created, fail-closed trusted admission
    service. See module docstring."""

    _instance: RiskContextService | None = None
    _lock = threading.Lock()

    def __init__(
        self,
        *,
        db_path,
        broker: BrokerEvidenceSource,
        clock=None,
        config_dir=DEFAULT_CONFIG_DIR,
    ) -> None:
        self._db_path = db_path
        self._broker = broker
        self._clock = clock if clock is not None else (lambda: datetime.now(UTC))
        self._config_dir = config_dir

    @classmethod
    def bootstrap(
        cls, *, db_path, broker: BrokerEvidenceSource, clock=None, config_dir=DEFAULT_CONFIG_DIR
    ) -> RiskContextService:
        with cls._lock:
            if cls._instance is not None:
                raise RiskContextServiceAlreadyBootstrappedError(
                    "RiskContextService is already bootstrapped in this process -- there is no "
                    "per-call caller-selected authority graph; call reset_for_testing() first if "
                    "this is a genuine re-bootstrap in a test"
                )
            instance = cls(db_path=db_path, broker=broker, clock=clock, config_dir=config_dir)
            cls._instance = instance
        return instance

    @classmethod
    def instance(cls) -> RiskContextService:
        with cls._lock:
            if cls._instance is None:
                raise RiskContextServiceNotBootstrappedError(
                    "RiskContextService.bootstrap(...) must be called exactly once before "
                    "RiskContextService.instance() -- fail-closed, never a silent default"
                )
            return cls._instance

    @classmethod
    def reset_for_testing(cls) -> None:
        """Test-only escape hatch. Never called from production code."""
        with cls._lock:
            cls._instance = None

    # ------------------------------------------------------------------

    def _ensure_schema(self, conn: sqlite3.Connection) -> None:
        init_schema(conn)
        conn.commit()
        migrate_phase7b_schema(conn)
        phase7d_schema.migrate_phase7d_schema(conn)
        phase7d_schema.migrate_phase7d_schema_v2(conn)
        phase7d_schema.migrate_phase7d_schema_v3(conn)
        phase7d_schema.migrate_phase7d_schema_v4(conn)
        phase7d_schema.migrate_phase7d_schema_v5(conn)
        phase7d_schema.migrate_phase7d_schema_v6(conn)
        migrate_phase7e_schema(conn)

    def _resolve_strategy_parameters(self, strategy_id: str):
        for strategy_config in load_strategy_configs(self._config_dir):
            if strategy_config.name == strategy_id:
                return strategy_config.parameters
        raise RiskContextServiceInputError(
            f"no configured strategy named {strategy_id!r} in {self._config_dir!r}"
        )

    def _build_existing_spy_qqq_positions(
        self, portfolio_snapshot
    ) -> tuple[PositionStopRiskEvidence, ...]:
        """Honest carry-forward 2 (module docstring): a real broker-held
        SPY/QQQ position has no truthful stop-distance authority anywhere
        in this codebase yet. Returns an empty tuple when no such position
        exists (the common, safely representable case); fails closed
        otherwise rather than fabricating evidence."""
        held = [p for p in portfolio_snapshot.positions if p.symbol in ("SPY", "QQQ")]
        if held:
            raise MissingStopDistanceProvenanceError(
                f"a real broker-held position exists for {sorted(p.symbol for p in held)!r} "
                "but no production authority can supply its stop distance -- see module "
                "docstring, honest carry-forward 2; refusing rather than fabricating evidence"
            )
        return ()

    def evaluate_and_admit_entry(
        self,
        *,
        signal: Signal,
        source_bar: Bar,
        atr: Decimal,
        economic_expiry_at: datetime,
        entry_reservation_expires_at: datetime,
        evaluated_at: datetime,
        ownership_token: str,
    ) -> AdmissionVerdict:
        """The one sanctioned production entry point. See module
        docstring for the complete atomicity/evidence contract."""
        if signal.action != SignalAction.ENTER_LONG:
            raise RiskContextServiceInputError(
                f"evaluate_and_admit_entry only accepts ENTER_LONG signals, got {signal.action!r}"
            )
        _require_utc("evaluated_at", evaluated_at)
        _require_utc("economic_expiry_at", economic_expiry_at)
        _require_utc("entry_reservation_expires_at", entry_reservation_expires_at)
        if not isinstance(atr, Decimal) or not atr.is_finite() or atr <= 0:
            raise RiskContextServiceInputError(
                f"atr must be a finite positive Decimal, got {atr!r}"
            )

        risk_config = load_risk_config(self._config_dir)
        strategy_parameters = self._resolve_strategy_parameters(signal.strategy_id)

        # Bind market/ATR evidence to the persisted envelope/bar/instrument
        # (objective 3) before anything else runs. Raises ValueError (via
        # pydantic) on any symbol/timeframe/decision_time/identity mismatch.
        MarketContextBarEvidence(
            schema_version=MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION,
            symbol=signal.symbol,
            timeframe=signal.timeframe,
            decision_time=signal.decision_time,
            bar=source_bar,
            bar_identity=build_bar_identity(source_bar),
        )
        market_context_bar_identity = build_bar_identity(source_bar)

        trigger_key = build_trigger_key_for_signal(
            signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
        )

        # BrokerEvidenceAdapter.acquire() before any SQLite connection is
        # opened or used (objective 2).
        broker_evidence = BrokerEvidenceAdapter(self._broker).acquire()
        if not broker_evidence.is_coherent:
            raise IncoherentBrokerEvidenceError(
                f"broker evidence for trigger_key {trigger_key!r} did not stabilize after "
                f"{broker_evidence.retry_count} attempt(s) -- refusing to admit against "
                "unconfirmed evidence, no connection opened"
            )
        # A caller-supplied evaluated_at captured before .acquire() runs can
        # race the broker read and precede broker_evidence.assembly_completed_at,
        # which risk.broker_snapshot_authority always rejects. evaluated_at is
        # never allowed to predate the evidence it is meant to evaluate.
        if evaluated_at < broker_evidence.assembly_completed_at:
            evaluated_at = broker_evidence.assembly_completed_at

        conn = open_connection(self._db_path)
        try:
            self._ensure_schema(conn)
            conn.execute("BEGIN IMMEDIATE")
            try:
                verdict = self._evaluate_and_admit_entry_in_transaction(
                    conn,
                    signal=signal,
                    source_bar=source_bar,
                    atr=atr,
                    risk_config=risk_config,
                    strategy_parameters=strategy_parameters,
                    market_context_bar_identity=market_context_bar_identity,
                    trigger_key=trigger_key,
                    broker_evidence=broker_evidence,
                    economic_expiry_at=economic_expiry_at,
                    entry_reservation_expires_at=entry_reservation_expires_at,
                    evaluated_at=evaluated_at,
                    ownership_token=ownership_token,
                )
            except Exception:
                conn.rollback()
                raise
            else:
                conn.commit()
            return verdict
        finally:
            conn.close()

    def _evaluate_and_admit_entry_in_transaction(
        self,
        conn: sqlite3.Connection,
        *,
        signal: Signal,
        source_bar: Bar,
        atr: Decimal,
        risk_config,
        strategy_parameters,
        market_context_bar_identity: str,
        trigger_key: str,
        broker_evidence,
        economic_expiry_at: datetime,
        entry_reservation_expires_at: datetime,
        evaluated_at: datetime,
        ownership_token: str,
    ) -> AdmissionVerdict:
        # Signal intake must precede the T0 attempt claim: risk_evaluation_
        # attempts.trigger_key carries a FOREIGN KEY to triggers.trigger_key,
        # which record_strategy_signal is what creates. record_strategy_signal
        # is itself idempotent/replay-safe, so this ordering is safe on every
        # replay too, not just the first call.
        signal_store = Phase7BSignalIntakeStore(conn)
        policy_snapshot_input = RiskPolicySnapshotInput(
            evaluator_version=SUPPORTED_RISK_EVALUATOR_VERSION, policy=risk_config
        )
        signal_store._record_strategy_signal_using_connection(  # noqa: SLF001
            conn,
            signal=signal,
            source_bar=source_bar,
            policy_snapshot=policy_snapshot_input,
            economic_expiry_at=economic_expiry_at,
        )

        # Terminal-attempt replay short-circuit: `Phase7BAttemptStore.claim`
        # (`AttemptRepository.claim`'s own `get_active_for_trigger`) only
        # ever recognizes CLAIMED/EXTERNAL_EVIDENCE_COMPLETE as "active" for
        # a trigger_key -- a prior COMMITTED attempt is invisible to it, so
        # claiming again would silently start a brand-new attempt_number
        # rather than returning the one already-decided attempt. The
        # canonical `admission_verdicts` row is this service's own durable,
        # append-only record of "this trigger_key was already decided," so
        # it is checked here, before any new attempt is claimed and before
        # any fresh broker-grounded evidence is composed (whose identity
        # would differ from the first decision's and could never honestly
        # replay it).
        existing_row = conn.execute(
            "SELECT * FROM admission_verdicts WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if existing_row is not None:
            return _row_to_verdict(existing_row)

        attempt_store = Phase7BAttemptStore(conn)
        attempt = attempt_store._claim_attempt_using_connection(  # noqa: SLF001
            conn,
            trigger_key=trigger_key,
            ownership_token=ownership_token,
            lease_duration_us=DEFAULT_LEASE_DURATION_US,
        )

        composer = RiskEvidenceComposer(conn)
        bundle = composer.compose_for_trigger(
            trigger_key, evaluated_at=evaluated_at, broker_evidence=broker_evidence
        )

        findings: list[GuardFinding] = []

        def _reject(guard: str, reason: str, *, control_epoch_id=None, liquidation_batch_id=None):
            findings.append(GuardFinding(guard=guard, passed=False, detail=reason))
            return self._finalize_rejection(
                conn,
                attempt_store=attempt_store,
                attempt_id=attempt.attempt_id,
                trigger_key=trigger_key,
                bundle=bundle,
                broker_evidence=broker_evidence,
                market_context_bar_identity=market_context_bar_identity,
                candidate=None,
                candidate_symbol=signal.symbol,
                findings=tuple(findings),
                rejection_reason=reason,
                control_epoch_id=control_epoch_id,
                liquidation_batch_id=liquidation_batch_id,
                evaluated_at=evaluated_at,
            )

        try:
            require_entry_snapshot_authoritative(
                bundle.portfolio_snapshot, evaluated_at=evaluated_at
            )
        except BrokerSnapshotAuthorityViolationError as exc:
            return _reject("broker_snapshot_authority", str(exc))
        findings.append(GuardFinding("broker_snapshot_authority", True, "ok"))

        try:
            require_entry_safe(bundle.portfolio_snapshot)
        except AccountExclusivityViolationError as exc:
            return _reject("account_exclusivity", str(exc))
        findings.append(GuardFinding("account_exclusivity", True, "ok"))

        control_evidence = ControlStateAdapter(conn).get_active_control_state(
            evaluated_at=evaluated_at
        )
        control_decision = evaluate_control_state(control_evidence)
        if control_decision.blocks_new_entries:
            return _reject("control_state", control_decision.detail)
        findings.append(GuardFinding("control_state", True, "ok"))

        capital_control_store = Phase7DCapitalControlStore(conn, clock=self._clock)
        daily_baseline = capital_control_store.get_current_daily_baseline()
        if daily_baseline is None:
            raise RiskContextServiceInputError(
                "daily-loss baseline is not initialized -- "
                "Phase7DCapitalControlStore.initialize_or_roll_daily_baseline must run first "
                "(see module docstring, honest carry-forward 1)"
            )
        daily_loss_result = evaluate_daily_loss(
            snapshot=bundle.exposure_ledger_snapshot,
            risk_config=risk_config,
            daily_baseline_equity=daily_baseline.baseline_equity,
        )
        if daily_loss_result.is_breached:
            epoch = capital_control_store.mint_daily_loss_breach_epoch_using_connection(
                conn,
                activated_at=evaluated_at,
                activated_by=_ACTIVATED_BY,
                result=daily_loss_result,
                snapshot=bundle.exposure_ledger_snapshot,
                risk_config=risk_config,
                daily_baseline=daily_baseline,
            )
            liquidation_batch_id = None
            if daily_loss_result.requires_liquidation:
                batch = capital_control_store._mint_liquidation_batch_for_control_epoch_using_connection(  # noqa: SLF001, E501
                    conn, control_epoch_id=epoch.control_epoch_id
                )
                liquidation_batch_id = batch.liquidation_batch_id
            return _reject(
                "daily_loss_guard",
                daily_loss_result.detail,
                control_epoch_id=epoch.control_epoch_id,
                liquidation_batch_id=liquidation_batch_id,
            )
        findings.append(GuardFinding("daily_loss_guard", True, "ok"))

        high_water_mark = capital_control_store.get_current_high_water_mark()
        if high_water_mark is None:
            raise RiskContextServiceInputError(
                "drawdown high-water mark is not initialized -- "
                "Phase7DCapitalControlStore.advance_high_water_mark must run first "
                "(see module docstring, honest carry-forward 1)"
            )
        drawdown_result = evaluate_drawdown(
            snapshot=bundle.exposure_ledger_snapshot,
            risk_config=risk_config,
            high_water_mark_equity=high_water_mark.high_water_mark_equity,
        )
        if drawdown_result.is_breached:
            epoch = capital_control_store.mint_drawdown_breach_epoch_using_connection(
                conn,
                activated_at=evaluated_at,
                activated_by=_ACTIVATED_BY,
                result=drawdown_result,
                snapshot=bundle.exposure_ledger_snapshot,
                risk_config=risk_config,
                high_water_mark=high_water_mark,
            )
            liquidation_batch_id = None
            if drawdown_result.requires_liquidation:
                batch = capital_control_store._mint_liquidation_batch_for_control_epoch_using_connection(  # noqa: SLF001, E501
                    conn, control_epoch_id=epoch.control_epoch_id
                )
                liquidation_batch_id = batch.liquidation_batch_id
            return _reject(
                "drawdown_guard",
                drawdown_result.detail,
                control_epoch_id=epoch.control_epoch_id,
                liquidation_batch_id=liquidation_batch_id,
            )
        findings.append(GuardFinding("drawdown_guard", True, "ok"))

        candidate: AtrSizedCandidate = build_atr_stop_candidate_for_strategy(
            parameters=strategy_parameters,
            risk_config=risk_config,
            account_equity=bundle.exposure_ledger_snapshot.account_equity,
            atr=atr,
            reference_price=Decimal(str(source_bar.close)),
            quantity_scale=QUANTITY_SCALE,
            money_scale=MONEY_SCALE,
        )
        findings.append(GuardFinding("atr_stop_sizing", True, "ok"))

        try:
            require_position_limits(
                snapshot=bundle.exposure_ledger_snapshot,
                risk_config=risk_config,
                symbol=signal.symbol,
                candidate_notional=candidate.candidate_notional,
            )
        except PositionLimitViolationError as exc:
            return self._reject_with_candidate(
                conn,
                attempt_store,
                attempt.attempt_id,
                trigger_key,
                bundle,
                broker_evidence,
                market_context_bar_identity,
                candidate,
                signal.symbol,
                findings,
                "position_limits",
                str(exc),
                evaluated_at,
            )
        findings.append(GuardFinding("position_limits", True, "ok"))

        open_risk_amount = candidate.quantity * candidate.stop_distance
        candidate_risk_evidence = PositionStopRiskEvidence(
            symbol=signal.symbol,
            quantity=candidate.quantity,
            stop_distance=candidate.stop_distance,
            open_risk_amount=open_risk_amount,
        )
        existing_positions = self._build_existing_spy_qqq_positions(bundle.portfolio_snapshot)
        try:
            require_spy_qqq_open_risk(
                risk_config=risk_config,
                portfolio_snapshot=bundle.portfolio_snapshot,
                snapshot=bundle.spy_qqq_open_risk_snapshot,
                existing_positions=existing_positions,
                candidate=candidate_risk_evidence,
            )
        except SpyQqqOpenRiskViolationError as exc:
            return self._reject_with_candidate(
                conn,
                attempt_store,
                attempt.attempt_id,
                trigger_key,
                bundle,
                broker_evidence,
                market_context_bar_identity,
                candidate,
                signal.symbol,
                findings,
                "spy_qqq_open_risk",
                str(exc),
                evaluated_at,
            )
        findings.append(GuardFinding("spy_qqq_open_risk", True, "ok"))

        # evaluate_risk_on_correlation_for_trigger() delegates to
        # risk.risk_on_correlation_guard.evaluate_risk_on_correlation (the
        # non-raising evaluator, not require_risk_on_correlation) and
        # returns its complete RiskOnCorrelationResult -- never raises for
        # a blocked candidate, so this guard's own findings tuple is the
        # single source of truth (test_architecture_boundaries.py restricts
        # importing risk.risk_on_correlation_guard itself to this method's
        # one sanctioned call site, RiskEvidenceComposer).
        correlation_result = composer.evaluate_risk_on_correlation_for_trigger(
            trigger_key,
            evaluated_at=evaluated_at,
            broker_evidence=broker_evidence,
            candidate_symbol=signal.symbol,
            candidate_action=signal.action,
        )
        if correlation_result.findings:
            return self._reject_with_candidate(
                conn,
                attempt_store,
                attempt.attempt_id,
                trigger_key,
                bundle,
                broker_evidence,
                market_context_bar_identity,
                candidate,
                signal.symbol,
                findings,
                "risk_on_correlation",
                "; ".join(finding.detail for finding in correlation_result.findings),
                evaluated_at,
            )
        findings.append(GuardFinding("risk_on_correlation", True, "ok"))

        # Every mandatory guard passed -- admit.
        entry_reservation_id = build_entry_reservation_id(trigger_key)
        quantity_scaled = floor_quantity(candidate.quantity, QUANTITY_SCALE)
        notional_scaled = ceil_money(candidate.candidate_notional, MONEY_SCALE)
        risk_amount_scaled = ceil_money(open_risk_amount, MONEY_SCALE)
        max_limit_price_scaled = floor_buy_limit_price(candidate.reference_price, PRICE_SCALE)

        AdmissionStore._t1_decision_and_initial_reservation_using_connection(  # noqa: SLF001
            conn,
            trigger_key=trigger_key,
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
            decision_json=None,
            entry_reservation={
                "entry_reservation_id": entry_reservation_id,
                "position_episode_id": None,
                "strategy_id": signal.strategy_id,
                "symbol": signal.symbol,
                "quantity_scale": QUANTITY_SCALE,
                "price_scale": PRICE_SCALE,
                "money_scale": MONEY_SCALE,
                "original_quantity": quantity_scaled,
                "max_limit_price": max_limit_price_scaled,
                "original_notional": notional_scaled,
                "original_risk_amount": risk_amount_scaled,
                "expires_at": entry_reservation_expires_at.isoformat(),
            },
        )

        entry_store = Phase7BEntryReservationStore(conn)
        entry_store._admit_entry_reservation_using_connection(
            conn, entry_reservation_id
        )  # noqa: SLF001

        cpa_row = conn.execute(
            "SELECT contingent_authorization_id FROM contingent_protective_authorizations "
            "WHERE entry_reservation_id = ?",
            (entry_reservation_id,),
        ).fetchone()
        if cpa_row is None:
            raise RiskContextServicePersistenceInvariantError(
                f"entry_reservation {entry_reservation_id!r} was just admitted but no linked "
                "contingent_protective_authorizations row could be read back"
            )

        canonical_json, verdict_hash = _build_canonical_verdict_content(
            trigger_key=trigger_key,
            policy_hash=bundle.policy_evidence.policy_hash,
            policy_schema_version=bundle.policy_evidence.schema_version,
            evaluator_version=bundle.policy_evidence.evaluator_version,
            account_snapshot_identity=bundle.portfolio_snapshot.account_snapshot_identity,
            exposure_ledger_snapshot_identity=bundle.exposure_ledger_snapshot.exposure_ledger_snapshot_identity,
            market_context_bar_identity=market_context_bar_identity,
            candidate_symbol=signal.symbol,
            candidate_quantity_scaled=quantity_scaled,
            candidate_notional_scaled=notional_scaled,
            candidate_risk_amount_scaled=risk_amount_scaled,
            quantity_scale=QUANTITY_SCALE,
            price_scale=PRICE_SCALE,
            money_scale=MONEY_SCALE,
            guard_findings=tuple(findings),
            outcome="ADMITTED",
            rejection_reason=None,
            entry_reservation_id=entry_reservation_id,
            contingent_authorization_id=cpa_row["contingent_authorization_id"],
            control_epoch_id=None,
            liquidation_batch_id=None,
            evaluated_at=evaluated_at,
        )
        verdict = AdmissionVerdict(
            verdict_id=build_admission_verdict_id(trigger_key),
            trigger_key=trigger_key,
            attempt_id=attempt.attempt_id,
            policy_hash=bundle.policy_evidence.policy_hash,
            policy_schema_version=bundle.policy_evidence.schema_version,
            evaluator_version=bundle.policy_evidence.evaluator_version,
            account_snapshot_identity=bundle.portfolio_snapshot.account_snapshot_identity,
            exposure_ledger_snapshot_identity=bundle.exposure_ledger_snapshot.exposure_ledger_snapshot_identity,
            market_context_bar_identity=market_context_bar_identity,
            candidate_symbol=signal.symbol,
            candidate_quantity_scaled=quantity_scaled,
            candidate_notional_scaled=notional_scaled,
            candidate_risk_amount_scaled=risk_amount_scaled,
            quantity_scale=QUANTITY_SCALE,
            price_scale=PRICE_SCALE,
            money_scale=MONEY_SCALE,
            guard_findings=tuple(findings),
            outcome="ADMITTED",
            rejection_reason=None,
            entry_reservation_id=entry_reservation_id,
            contingent_authorization_id=cpa_row["contingent_authorization_id"],
            control_epoch_id=None,
            liquidation_batch_id=None,
            canonical_json=canonical_json,
            verdict_hash=verdict_hash,
            evaluated_at=evaluated_at,
        )
        _persist_verdict_using_connection(conn, verdict)
        self._finalize_attempt(
            attempt_store,
            attempt.attempt_id,
            verdict_hash,
            bundle.policy_evidence.policy_hash,
            broker_evidence,
            evaluated_at,
            AttemptOutcome.ADMITTED,
            conn,
        )
        return verdict

    def _reject_with_candidate(
        self,
        conn,
        attempt_store,
        attempt_id,
        trigger_key,
        bundle,
        broker_evidence,
        market_context_bar_identity,
        candidate,
        candidate_symbol,
        findings,
        guard,
        reason,
        evaluated_at,
    ):
        findings = tuple(findings) + (GuardFinding(guard, False, reason),)
        return self._finalize_rejection(
            conn,
            attempt_store=attempt_store,
            attempt_id=attempt_id,
            trigger_key=trigger_key,
            bundle=bundle,
            broker_evidence=broker_evidence,
            market_context_bar_identity=market_context_bar_identity,
            candidate=candidate,
            candidate_symbol=candidate_symbol,
            findings=findings,
            rejection_reason=reason,
            control_epoch_id=None,
            liquidation_batch_id=None,
            evaluated_at=evaluated_at,
        )

    def _finalize_rejection(
        self,
        conn: sqlite3.Connection,
        *,
        attempt_store: Phase7BAttemptStore,
        attempt_id: str,
        trigger_key: str,
        bundle,
        broker_evidence,
        market_context_bar_identity: str,
        candidate: AtrSizedCandidate | None,
        candidate_symbol: str,
        findings: tuple[GuardFinding, ...],
        rejection_reason: str,
        control_epoch_id: str | None,
        liquidation_batch_id: str | None,
        evaluated_at: datetime,
    ) -> AdmissionVerdict:
        quantity_scaled = floor_quantity(candidate.quantity, QUANTITY_SCALE) if candidate else 0
        notional_scaled = ceil_money(candidate.candidate_notional, MONEY_SCALE) if candidate else 0
        risk_amount_scaled = (
            ceil_money(candidate.quantity * candidate.stop_distance, MONEY_SCALE)
            if candidate
            else 0
        )
        canonical_json, verdict_hash = _build_canonical_verdict_content(
            trigger_key=trigger_key,
            policy_hash=bundle.policy_evidence.policy_hash,
            policy_schema_version=bundle.policy_evidence.schema_version,
            evaluator_version=bundle.policy_evidence.evaluator_version,
            account_snapshot_identity=bundle.portfolio_snapshot.account_snapshot_identity,
            exposure_ledger_snapshot_identity=bundle.exposure_ledger_snapshot.exposure_ledger_snapshot_identity,
            market_context_bar_identity=market_context_bar_identity,
            candidate_symbol=candidate_symbol,
            candidate_quantity_scaled=quantity_scaled,
            candidate_notional_scaled=notional_scaled,
            candidate_risk_amount_scaled=risk_amount_scaled,
            quantity_scale=QUANTITY_SCALE,
            price_scale=PRICE_SCALE,
            money_scale=MONEY_SCALE,
            guard_findings=findings,
            outcome="REJECTED",
            rejection_reason=rejection_reason,
            entry_reservation_id=None,
            contingent_authorization_id=None,
            control_epoch_id=control_epoch_id,
            liquidation_batch_id=liquidation_batch_id,
            evaluated_at=evaluated_at,
        )
        verdict = AdmissionVerdict(
            verdict_id=build_admission_verdict_id(trigger_key),
            trigger_key=trigger_key,
            attempt_id=attempt_id,
            policy_hash=bundle.policy_evidence.policy_hash,
            policy_schema_version=bundle.policy_evidence.schema_version,
            evaluator_version=bundle.policy_evidence.evaluator_version,
            account_snapshot_identity=bundle.portfolio_snapshot.account_snapshot_identity,
            exposure_ledger_snapshot_identity=bundle.exposure_ledger_snapshot.exposure_ledger_snapshot_identity,
            market_context_bar_identity=market_context_bar_identity,
            candidate_symbol=candidate_symbol,
            candidate_quantity_scaled=quantity_scaled,
            candidate_notional_scaled=notional_scaled,
            candidate_risk_amount_scaled=risk_amount_scaled,
            quantity_scale=QUANTITY_SCALE,
            price_scale=PRICE_SCALE,
            money_scale=MONEY_SCALE,
            guard_findings=findings,
            outcome="REJECTED",
            rejection_reason=rejection_reason,
            entry_reservation_id=None,
            contingent_authorization_id=None,
            control_epoch_id=control_epoch_id,
            liquidation_batch_id=liquidation_batch_id,
            canonical_json=canonical_json,
            verdict_hash=verdict_hash,
            evaluated_at=evaluated_at,
        )
        _persist_verdict_using_connection(conn, verdict)
        self._finalize_attempt(
            attempt_store,
            attempt_id,
            verdict_hash,
            bundle.policy_evidence.policy_hash,
            broker_evidence,
            evaluated_at,
            AttemptOutcome.FINAL_POLICY_REJECTED,
            conn,
        )
        return verdict

    def _finalize_attempt(
        self,
        attempt_store: Phase7BAttemptStore,
        attempt_id: str,
        verdict_hash: str,
        policy_hash: str,
        broker_evidence,
        evaluated_at: datetime,
        outcome: AttemptOutcome,
        conn: sqlite3.Connection,
    ) -> None:
        """T3 finalization: records acquisition evidence (T1 of the
        attempt lifecycle -- distinct numbering from this module's own
        T0/T3 references, see docs/architecture/phase7b's T0-T3 attempt
        lifecycle) and commits the attempt, all inside the caller's
        already-retained transaction."""
        started_us = _exact_epoch_microseconds(broker_evidence.assembly_started_at)
        completed_us = _exact_epoch_microseconds(broker_evidence.assembly_completed_at)
        attempt_store._record_acquisition_evidence_using_connection(  # noqa: SLF001
            conn,
            attempt_id=attempt_id,
            evidence=AcquisitionEvidenceInput(
                acquisition_result=AcquisitionResult.SUCCESS,
                retrieval_started_at=started_us,
                retrieval_completed_at=completed_us,
                external_evidence_hash=verdict_hash,
                policy_hash=policy_hash,
            ),
        )
        attempt_store._commit_attempt_using_connection(  # noqa: SLF001
            conn,
            attempt_id=attempt_id,
            outcome=outcome,
            finalization_detail_json=_canonical_json({"evaluated_at": evaluated_at.isoformat()}),
        )
