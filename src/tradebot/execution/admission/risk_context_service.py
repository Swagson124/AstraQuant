"""RiskContextService: the final trusted admission/runtime composition.

This is the one sanctioned production path from a strategy's `Signal` to an
admitted (or fail-closed rejected) entry. It composes every already-built
Phase 7A/7B/7C/7D authority into a single atomic unit rather than inventing
new capital-decision logic:

- `execution.broker_evidence_adapter.BrokerEvidenceAdapter.acquire()` runs
  first, strictly before any SQLite connection is opened or used.
- On the same caller-owned SQLite connection, two transactions run
  strictly in sequence, never nested or interleaved. First, a narrowly
  scoped, already-committed high-water-mark checkpoint transaction
  (`_synchronize_high_water_mark_checkpoint`) durably advances the
  drawdown anchor from `broker_evidence` alone -- before any T0/admission
  work begins, so a real new equity high is never lost to a later
  admission step's rollback (independent-review remediation, 3rd round,
  Finding 1). Second, one retained `BEGIN IMMEDIATE` transaction spans the
  complete admission unit: the T0 attempt claim (or a terminal-attempt
  replay short-circuit), `Phase7BSignalIntakeStore`'s signal/envelope/
  policy-snapshot write, `RiskEvidenceComposer`'s adapter reads, every
  mandatory guard (reading, never re-advancing, the already-durable
  high-water mark), the canonical verdict write, the admitted
  entry-reservation/contingent-authorization writes (or a daily-loss/
  drawdown breach's control-epoch/liquidation-batch mint), T3 attempt
  finalization, and one commit/rollback -- T0 through T3. No nested
  transaction/unit-of-work is ever opened inside either transaction --
  every existing store's own transaction-per-call public API is bypassed
  in favor of the narrow `*_using_connection` primitives added alongside
  this module specifically for this composition.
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
   SPY/QQQ position. Independent-review remediation, 6th round, Finding
   3: `execution.broker_position_stop_provenance_adapter.
   BrokerPositionStopProvenanceAdapter` resolves this durably, from the
   one currently-active `protective_stops` row bound to the position's
   one currently-`OPEN` local `position_episodes` row (both already part
   of this codebase's existing Phase 7B/7C schema) -- never a caller-
   supplied or recomputed value. Missing, ambiguous, stale/cancelled/
   superseded, quantity-incomplete, or identity-mismatched provenance
   still fails closed with `MissingStopDistanceProvenanceError`, exactly
   as the prior unconditional carry-forward did for every real holding --
   only an ordinary, fully-reconciled holding now proceeds.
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
from pathlib import Path
from typing import Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    ValidationError,
    model_validator,
)

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config, load_strategy_configs
from tradebot.core.exposure_ledger import _exact_product
from tradebot.core.identity import (
    build_admission_verdict_id,
    build_atr_evidence_identity,
    build_bar_identity,
    build_control_epoch_id,
    build_entry_reservation_id,
    build_liquidation_batch_id,
    build_trigger_key_for_signal,
)
from tradebot.core.market_context import (
    MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION,
    MarketContextBarEvidence,
)
from tradebot.core.models import AccountInfo, Bar, Signal, SignalAction
from tradebot.core.scaled_decimal import (
    MAX_SUPPORTED_SCALE,
    RoundingDirection,
    ceil_money,
    ceil_protective_stop_price,
    floor_buy_limit_price,
    floor_quantity,
    from_scaled_int,
    to_scaled_int,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7d_schema, phase8_execution_schema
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
from tradebot.execution.admission.phase7b_signal_intake_models import (
    RiskPolicySnapshotInput,
    SignalIntakeRecord,
)
from tradebot.execution.admission.phase7b_signal_intake_store import Phase7BSignalIntakeStore
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.phase7e_admission_verdict_schema import (
    migrate_phase7e_schema,
    migrate_phase7e_schema_v2,
    migrate_phase7e_schema_v3,
)
from tradebot.execution.admission.phase8_execution_schema import migrate_phase8_execution_schema
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.atr_evidence_adapter import AtrEvidenceAdapter, AtrEvidenceSource
from tradebot.execution.broker_evidence_adapter import BrokerEvidenceAdapter, BrokerEvidenceSource
from tradebot.execution.broker_position_stop_provenance_adapter import (
    BrokerPositionStopProvenanceAdapter,
    BrokerPositionStopProvenanceError,
)
from tradebot.execution.control_state_adapter import ControlStateAdapter
from tradebot.execution.risk_evidence_composer import RiskEvidenceComposer
from tradebot.risk.account_exclusivity import AccountExclusivityViolationError, require_entry_safe
from tradebot.risk.atr_evidence_authority import (
    MAX_ATR_EVIDENCE_AGE,
    require_atr_evidence_authoritative,
)
from tradebot.risk.atr_stop_sizing import (
    AtrSizedCandidate,
    build_atr_stop_candidate_for_strategy,
    resolve_atr_period,
)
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


class EconomicSignalExpiredError(RiskContextServiceError):
    """Raised when the final (possibly broker-evidence-clamped)
    evaluated_at is not strictly before economic_expiry_at -- an expired
    signal must never be admitted or mutate any store. Equality is
    expired. Raised before any SQLite connection is opened (independent-
    review remediation, Finding 2)."""


class EntryReservationWindowExpiredError(RiskContextServiceError):
    """Raised when the final (possibly broker-evidence-clamped)
    evaluated_at is not strictly before entry_reservation_expires_at -- an
    already-expired reservation window must never be admitted or mutate
    any store. Equality is expired. Raised before any SQLite connection is
    opened (independent-review remediation, Finding 2)."""


class IncoherentBrokerEvidenceError(RiskContextServiceError):
    """Raised when `BrokerEvidenceAdapter.acquire()` returns
    `is_coherent=False` -- refused immediately after acquisition, strictly
    before any SQLite connection is opened."""


class BrokerAccountEvidenceIntegrityError(RiskContextServiceError):
    """Raised when `broker_evidence.account` does not satisfy `AccountInfo`'s
    own canonical bottom-up reconstruction -- the same defense
    `risk.broker_snapshot_authority._reconstruct_canonical_model` already
    applies to broker-account evidence elsewhere in this codebase. Catches
    a `model_construct`-bypassed `AccountInfo` carrying a hostile field
    value (e.g. a `float` subclass whose own `__str__`/`__repr__` lies
    about its underlying numeric value) that an ordinary nested-model
    field assignment never re-validates. Raised fail-closed before any
    equity value derived from this evidence is ever trusted for the
    durable pre-T0 high-water-mark checkpoint (independent-review
    remediation, 4th round, Finding 1)."""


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


class AdmissionVerdictRowIntegrityError(RiskContextServiceError):
    """Raised when a persisted `admission_verdicts` row (or its companion
    ATR-evidence rows) does not honestly satisfy its own exact SQLite
    storage-class/domain contract -- e.g. a `REAL` or `TEXT` value in a
    column that must be an `INTEGER`, a negative scaled quantity/notional/
    money amount, a non-canonical timestamp spelling, or a stored `outcome`
    outside its enumerated set. SQLite's own column affinity and `CHECK`
    constraints do not guarantee this once the append-only immutability
    trigger is even briefly bypassed and a hostile or corrupted row is
    written directly (independent-review remediation, 3rd round,
    Finding 2) -- this is verified again, independently, in Python, before
    any such value is ever trusted for replay comparison or reused in a
    fresh admission decision. Raised fail-closed; never silently coerces
    or truncates a value into a type it does not honestly already have."""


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
    atr_evidence_identity: str | None
    atr_evidence_acquired_at: datetime | None
    atr_stable_evidence_identity: str | None
    canonical_json: str
    verdict_hash: str
    evaluated_at: datetime


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise RiskContextServiceInputError(f"{name} must be timezone-aware UTC, got {value!r}")


def _derive_admission_reference_price(evidence: MarketContextBarEvidence) -> Decimal:
    """Derive the one normalized ATR-sizing reference price from the
    already-reconstructed ``MarketContextBarEvidence.bar`` -- never from a
    caller-held ``source_bar`` directly, which is no longer authoritative
    once evidence reconstruction has run (Codex Ultra capital/risk
    remediation). Rounds CEIL to ``MAX_SUPPORTED_SCALE`` (never understate a
    sizing input the way a truncated close would) and reconstructs the
    exact resulting Decimal via ``from_scaled_int`` -- matching every other
    scaled-integer boundary in this module, and never consulting the
    ambient Decimal context's precision, rounding, or traps. Raises
    ``RiskContextServiceInputError`` for a non-finite, non-positive, or
    unsupported-magnitude close price, strictly before any broker
    acquisition or SQLite access."""
    raw_close = Decimal(str(evidence.bar.close))
    if not raw_close.is_finite() or raw_close <= 0:
        raise RiskContextServiceInputError(
            f"MarketContextBarEvidence.bar.close must be a finite, strictly positive price "
            f"for admission sizing, got {evidence.bar.close!r}"
        )
    try:
        scaled_close = to_scaled_int(raw_close, MAX_SUPPORTED_SCALE, RoundingDirection.CEIL)
    except ValueError as exc:
        raise RiskContextServiceInputError(
            f"MarketContextBarEvidence.bar.close {evidence.bar.close!r} could not be normalized "
            f"to a scale-{MAX_SUPPORTED_SCALE} admission reference price: {exc}"
        ) from exc
    return from_scaled_int(scaled_close, MAX_SUPPORTED_SCALE)


def _exact_epoch_microseconds(value: datetime) -> int:
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _canonical_json(payload: dict[str, object]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """`object_pairs_hook` for `json.loads` -- Python's `json` module
    otherwise silently keeps only the *last* value for a duplicate JSON
    object key. Used whenever re-parsing a persisted `guard_findings_json`/
    `canonical_json` column for self-consistency verification (independent-
    review remediation, Finding 3)."""
    seen: set[str] = set()
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError(f"duplicate JSON object key: {key!r}")
        seen.add(key)
        result[key] = value
    return result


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
    atr_evidence_identity: str | None,
    atr_evidence_acquired_at: datetime | None,
    atr_stable_evidence_identity: str | None,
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
        "atr_evidence_identity": atr_evidence_identity,
        "atr_evidence_acquired_at": (
            atr_evidence_acquired_at.isoformat() if atr_evidence_acquired_at is not None else None
        ),
        "atr_stable_evidence_identity": atr_stable_evidence_identity,
        "evaluated_at": evaluated_at.isoformat(),
    }
    canonical_json = _canonical_json(payload)
    verdict_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    return canonical_json, verdict_hash


_HEX64_CHARS = frozenset("0123456789abcdef")


def _is_canonical_utc_iso(value: str) -> bool:
    """True only for the exact `.isoformat()` spelling of a real,
    timezone-aware UTC `datetime` -- never a `Z` suffix, never a
    different zero-offset spelling, never a naive value. Mirrors the
    canonical-timestamp contract `phase7d_capital_control_store.py`'s own
    `_parse_utc` already enforces for its own persisted columns."""
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return False
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        return False
    return value == parsed.isoformat()


def _is_hex64(value: str) -> bool:
    return len(value) == 64 and all(c in _HEX64_CHARS for c in value)


def _reconstruct_canonical_broker_account(value: object) -> AccountInfo | None:
    """Bottom-up reconstruction of one `AccountInfo` -- the same defense
    `risk.broker_snapshot_authority._reconstruct_canonical_model` already
    applies to broker-account evidence elsewhere in this codebase. Strict
    pydantic re-validation of every field's *value* (never the original
    object identity) discards any hostile subclass a `model_construct`
    bypass smuggled in (e.g. a `float` subclass whose own `__str__` lies
    about its underlying numeric value) and returns a genuine, built-in-
    typed `AccountInfo` -- pydantic's float validator always returns a
    plain `float` for a numeric input, regardless of strict/lax mode, so
    this always strips a hostile subclass wrapper before any equity value
    is ever read back out of it (independent-review remediation, 4th
    round, Finding 1)."""
    if type(value) is not AccountInfo:
        return None
    try:
        field_values = {name: getattr(value, name) for name in AccountInfo.model_fields}
        return AccountInfo.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


def _reconstruct_canonical_signal(value: object) -> Signal | None:
    """Same defense as `_reconstruct_canonical_broker_account`, for
    `Signal`: exact class match only (rejects any subclass), then a
    strict full revalidation of every field's value -- this re-runs
    `Signal`'s own `@model_validator(mode="after")`, which a
    `model_copy`/`model_construct` bypass otherwise skips (e.g. a naive
    `decision_time`), so a hostile copied field can never reach this
    service's I/O boundary as if it were genuinely validated."""
    if type(value) is not Signal:
        return None
    try:
        field_values = {name: getattr(value, name) for name in Signal.model_fields}
        return Signal.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


def _reconstruct_canonical_bar(value: object) -> Bar | None:
    """Same defense as `_reconstruct_canonical_signal`, for `Bar`."""
    if type(value) is not Bar:
        return None
    try:
        field_values = {name: getattr(value, name) for name in Bar.model_fields}
        return Bar.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


ADMISSION_GUARD_SEQUENCE: tuple[str, ...] = (
    "broker_snapshot_authority",
    "account_exclusivity",
    "control_state",
    "daily_loss_guard",
    "drawdown_guard",
    "atr_evidence_authority",
    "atr_stop_sizing",
    "position_limits",
    "spy_qqq_open_risk",
    "risk_on_correlation",
)
"""The one deterministic order `_evaluate_and_admit_entry_in_transaction`
always evaluates guards in (independent-review remediation, 5th round,
Finding 3). Every persisted `guard_findings` array must be an exact
prefix of this sequence: every entry except possibly the last must be
`passed=True` at its own exact position; the last entry may be
`passed=False` only for a REJECTED verdict, and only for a guard whose
own failure path actually appends a finding at all --
`atr_evidence_authority`/`atr_stop_sizing` never do, since their failure
(a missing/stale/mismatched ATR answer, or a sizing failure) raises
uncaught and rolls back the whole transaction before any verdict is ever
persisted, so a `passed=False` entry for either is itself proof of
forgery. This is what proves ATR authority/evidence for every ADMITTED
verdict and every rejection that reached ATR or any later guard, from
deterministic guard *order* alone -- never from searching for a named
finding, which a forged row could add, remove, or reorder freely
alongside a self-consistently recomputed canonical_json/verdict_hash."""

_ATR_EVIDENCE_AUTHORITY_GUARD_INDEX = ADMISSION_GUARD_SEQUENCE.index("atr_evidence_authority")

_GUARDS_NEVER_PERSISTED_AS_FAILED = frozenset({"atr_evidence_authority", "atr_stop_sizing"})

_CAPITAL_CONTROL_TYPE_BY_GUARD: dict[str, str] = {
    "daily_loss_guard": "daily_loss_breach",
    "drawdown_guard": "drawdown_breach",
}
"""The two guards whose own rejection always mints a `control_epochs`/
`liquidation_batches` pair (independent-review remediation, 6th round,
Finding 2) -- `evaluate_daily_loss`/`evaluate_drawdown` both define
`requires_liquidation=is_breached`, so a breach from either guard always
mints both records together, never just one. Maps each guard name to the
`control_epochs.control_type` its own mint always uses, so a replayed
verdict's referenced epoch can be bound to the specific guard that
supposedly failed, not just checked for bare existence."""


def _validate_admission_guard_sequence(
    guard_findings: list[_CanonicalGuardFinding], outcome: str
) -> None:
    """Requires `guard_findings` to be an exact prefix of
    `ADMISSION_GUARD_SEQUENCE` -- no missing, duplicate, reordered,
    impossible, or skipped guard, and no guard finding persisted as
    failed unless its own failure path could actually have produced one.
    Raises `ValueError` (surfaced by the caller as
    `AdmissionVerdictRowIntegrityError`) on any disagreement."""
    count = len(guard_findings)
    if count < 1 or count > len(ADMISSION_GUARD_SEQUENCE):
        raise ValueError(
            f"guard_findings must contain between 1 and {len(ADMISSION_GUARD_SEQUENCE)} "
            f"entries, got {count}"
        )
    for index, finding in enumerate(guard_findings):
        expected_guard = ADMISSION_GUARD_SEQUENCE[index]
        if finding.guard != expected_guard:
            raise ValueError(
                f"guard_findings[{index}].guard must be {expected_guard!r} at this "
                f"deterministic sequence position, got {finding.guard!r}"
            )
        is_last = index == count - 1
        if not is_last:
            if not finding.passed:
                raise ValueError(
                    f"guard_findings[{index}] ({expected_guard!r}) must be passed=True -- only "
                    "the final entry in the sequence may ever be False"
                )
            continue
        if outcome == "ADMITTED":
            if count != len(ADMISSION_GUARD_SEQUENCE) or not finding.passed:
                raise ValueError(
                    "an ADMITTED verdict must have the complete guard sequence, every entry "
                    "passed=True"
                )
        else:
            if finding.passed:
                raise ValueError(
                    "a REJECTED verdict's final guard_findings entry must be passed=False"
                )
            if expected_guard in _GUARDS_NEVER_PERSISTED_AS_FAILED:
                raise ValueError(
                    f"{expected_guard!r} can never be the failing guard_findings entry -- its "
                    "own failure always raises uncaught before any verdict is persisted"
                )


class _CanonicalGuardFinding(BaseModel):
    """Bottom-up authoritative reconstruction of one `guard_findings_json`
    array element -- `extra=\"forbid\"` rejects any key beyond the exact
    three this codebase ever writes, `passed: StrictBool` rejects a `0`/
    `1` integer masquerading as a boolean (independent-review remediation,
    3rd round, Finding 2)."""

    model_config = ConfigDict(strict=True, extra="forbid")

    guard: StrictStr = Field(min_length=1)
    passed: StrictBool
    detail: StrictStr


class _CanonicalVerdictPayload(BaseModel):
    """Mirrors `_build_canonical_verdict_content`'s exact payload shape --
    the one bottom-up authoritative reconstruction target every value a
    persisted `admission_verdicts` row (and its ATR-evidence companion
    rows) claims must satisfy, independent of whatever the row's own raw
    SQLite storage classes happen to be or whatever `canonical_json`
    claims about itself. `strict=True` rejects a `float` (e.g. a forged
    `REAL` SQLite value, or a JSON number with a decimal point) wherever
    an `int` is required -- never silently coerced -- and
    `extra=\"forbid\"` rejects any key this schema does not name.
    Reused for two independent purposes: (1) validating the exact values
    read from a persisted row's own raw columns (`_row_to_verdict`), and
    (2) independently validating the reparsed `canonical_json` blob's own
    content (`_verify_and_return_replayed_verdict`) -- both must
    independently satisfy this same domain contract (independent-review
    remediation, 3rd round, Finding 2)."""

    model_config = ConfigDict(strict=True, extra="forbid")

    trigger_key: StrictStr = Field(min_length=1)
    policy_hash: StrictStr = Field(min_length=1)
    policy_schema_version: StrictInt = Field(ge=0)
    evaluator_version: StrictInt = Field(ge=0)
    account_snapshot_identity: StrictStr = Field(min_length=1)
    exposure_ledger_snapshot_identity: StrictStr = Field(min_length=1)
    market_context_bar_identity: StrictStr = Field(min_length=1)
    candidate_symbol: StrictStr = Field(min_length=1)
    candidate_quantity_scaled: StrictInt = Field(ge=0)
    candidate_notional_scaled: StrictInt = Field(ge=0)
    candidate_risk_amount_scaled: StrictInt = Field(ge=0)
    quantity_scale: StrictInt = Field(ge=0, le=MAX_SUPPORTED_SCALE)
    price_scale: StrictInt = Field(ge=0, le=MAX_SUPPORTED_SCALE)
    money_scale: StrictInt = Field(ge=0, le=MAX_SUPPORTED_SCALE)
    guard_findings: list[_CanonicalGuardFinding]
    outcome: Literal["ADMITTED", "REJECTED"]
    rejection_reason: StrictStr | None
    entry_reservation_id: StrictStr | None
    contingent_authorization_id: StrictStr | None
    control_epoch_id: StrictStr | None
    liquidation_batch_id: StrictStr | None
    atr_evidence_identity: StrictStr | None
    atr_evidence_acquired_at: StrictStr | None
    atr_stable_evidence_identity: StrictStr | None
    evaluated_at: StrictStr

    @model_validator(mode="after")
    def _validate_domain(self) -> _CanonicalVerdictPayload:
        if self.outcome == "ADMITTED":
            if (
                self.entry_reservation_id is None
                or self.contingent_authorization_id is None
                or self.rejection_reason is not None
            ):
                raise ValueError(
                    "ADMITTED outcome requires entry_reservation_id and "
                    "contingent_authorization_id to be present and rejection_reason to be absent"
                )
        elif (
            self.entry_reservation_id is not None
            or self.contingent_authorization_id is not None
            or self.rejection_reason is None
        ):
            raise ValueError(
                "REJECTED outcome requires entry_reservation_id and "
                "contingent_authorization_id to be absent and rejection_reason to be present"
            )

        atr_fields = (
            self.atr_evidence_identity,
            self.atr_evidence_acquired_at,
            self.atr_stable_evidence_identity,
        )
        if any(f is not None for f in atr_fields) and any(f is None for f in atr_fields):
            raise ValueError(
                "atr_evidence_identity/atr_evidence_acquired_at/atr_stable_evidence_identity "
                "must be either all present or all absent together"
            )

        # Independent-review remediation, 5th round, Finding 3: the prior
        # (4th round, Finding 2a) check here searched guard_findings for a
        # named "atr_evidence_authority" finding -- a forged row that
        # removes that one finding (and its two companion rows, nulling
        # the three ATR fields) while retaining atr_stop_sizing and every
        # later successful guard satisfies that search-based check by
        # construction. `_validate_admission_guard_sequence` instead
        # requires the complete, deterministic, positional guard sequence
        # `_evaluate_and_admit_entry_in_transaction` always produces --
        # atr_evidence_authority can only ever be missing, reordered, or
        # duplicated by also breaking that sequence, which this rejects
        # unconditionally, independent of any single finding's name.
        _validate_admission_guard_sequence(self.guard_findings, self.outcome)

        # Independent-review remediation, 6th round, Finding 2: the prior
        # schema allowed control_epoch_id/liquidation_batch_id to be
        # present or absent independent of which guard actually rejected
        # the trigger -- a forged row that nulled both fields (while
        # daily_loss_guard/drawdown_guard remained the recomputed failing
        # guard) satisfied every pre-existing check. The deterministic
        # failing guard -- the sequence's own final entry, already proven
        # correct above -- is the single source of truth for whether these
        # capital-control artifacts must exist: present together exactly
        # when the failing guard is daily_loss_guard or drawdown_guard,
        # absent together for every other outcome (ADMITTED, or REJECTED
        # at any other guard).
        failing_guard = self.guard_findings[-1].guard if self.outcome == "REJECTED" else None
        requires_capital_control_artifacts = failing_guard in _CAPITAL_CONTROL_TYPE_BY_GUARD
        has_control_epoch_id = self.control_epoch_id is not None
        has_liquidation_batch_id = self.liquidation_batch_id is not None
        if requires_capital_control_artifacts:
            if not has_control_epoch_id or not has_liquidation_batch_id:
                raise ValueError(
                    f"a REJECTED verdict whose failing guard is {failing_guard!r} must carry "
                    "both control_epoch_id and liquidation_batch_id"
                )
        elif has_control_epoch_id or has_liquidation_batch_id:
            raise ValueError(
                "control_epoch_id/liquidation_batch_id must both be absent unless the "
                "deterministic failing guard is daily_loss_guard or drawdown_guard"
            )

        # ATR presence is a direct, positional consequence of the guard
        # sequence above -- the sequence validator guarantees that any
        # persisted array reaching index _ATR_EVIDENCE_AUTHORITY_GUARD_
        # INDEX has that entry `passed=True` (never a forged False, which
        # is rejected above), so "ATR ran" reduces to sequence length
        # alone, never a name search.
        atr_guard_ran = len(self.guard_findings) > _ATR_EVIDENCE_AUTHORITY_GUARD_INDEX
        if atr_guard_ran != (self.atr_evidence_identity is not None):
            raise ValueError(
                "guard_findings' deterministic sequence position of atr_evidence_authority "
                "must exactly agree with atr_evidence_identity/atr_evidence_acquired_at/"
                "atr_stable_evidence_identity being present"
            )

        if not _is_canonical_utc_iso(self.evaluated_at):
            raise ValueError(f"evaluated_at {self.evaluated_at!r} is not canonical UTC ISO-8601")
        if self.atr_evidence_acquired_at is not None and not _is_canonical_utc_iso(
            self.atr_evidence_acquired_at
        ):
            raise ValueError(
                f"atr_evidence_acquired_at {self.atr_evidence_acquired_at!r} is not canonical "
                "UTC ISO-8601"
            )
        for name, value in (
            ("atr_evidence_identity", self.atr_evidence_identity),
            ("atr_stable_evidence_identity", self.atr_stable_evidence_identity),
        ):
            if value is not None and not _is_hex64(value):
                raise ValueError(f"{name} {value!r} is not a 64-character lowercase hex digest")

        # Independent-review remediation, 4th round, Finding 2b: ATR
        # acquisition and this verdict's own evaluation always happen
        # inside the same synchronous call (risk.atr_evidence_authority.
        # require_atr_evidence_authoritative already enforces, at original
        # acquisition time, that acquired_at is neither after evaluated_at
        # nor more than MAX_ATR_EVIDENCE_AGE before it) -- so a persisted
        # atr_evidence_acquired_at that violates that same bound against
        # this row's own persisted evaluated_at could never have been
        # produced by a legitimate acquisition, even though
        # atr_evidence_identity/canonical_json/verdict_hash were all
        # forged to stay internally self-consistent with the forged
        # acquired_at (evidence_identity's own acquisition-inclusive hash
        # cannot be recomputed here -- the raw economic/provenance content
        # it binds is never itself persisted -- so this freshness bound is
        # the fail-closed proof available from what actually is).
        if self.atr_evidence_acquired_at is not None:
            acquired_at = datetime.fromisoformat(self.atr_evidence_acquired_at)
            evaluated_at = datetime.fromisoformat(self.evaluated_at)
            if acquired_at > evaluated_at or evaluated_at - acquired_at > MAX_ATR_EVIDENCE_AGE:
                raise ValueError(
                    f"atr_evidence_acquired_at {self.atr_evidence_acquired_at!r} is not within "
                    f"MAX_ATR_EVIDENCE_AGE ({MAX_ATR_EVIDENCE_AGE!r}) of evaluated_at "
                    f"{self.evaluated_at!r} -- this combination could never have passed the "
                    "original acquisition's own freshness check"
                )
        return self


def _require_row_text(row: sqlite3.Row, column: str) -> str:
    """Reject anything not an exact SQLite TEXT storage-class value for a
    row-only metadata column (never part of the hashed canonical
    content) -- a REAL/INTEGER/NULL/BLOB reading must never be silently
    stringified or trusted."""
    value = row[column]
    if type(value) is not str or not value:
        raise AdmissionVerdictRowIntegrityError(
            f"admission_verdicts.{column} must be a non-empty persisted SQLite TEXT value, "
            f"got {value!r} ({type(value).__name__})"
        )
    return value


def _require_row_hex64(row: sqlite3.Row, column: str) -> str:
    value = _require_row_text(row, column)
    if not _is_hex64(value):
        raise AdmissionVerdictRowIntegrityError(
            f"admission_verdicts.{column} must be a 64-character lowercase hex digest, "
            f"got {value!r}"
        )
    return value


def _row_to_canonical_payload_dict(row: sqlite3.Row) -> dict[str, object]:
    """Builds the exact `_CanonicalVerdictPayload`-shaped dict from a
    persisted row's own raw columns -- every value here is whatever the
    SQLite driver actually handed back for that column's real storage
    class, never coerced or assumed. `guard_findings_json` is parsed with
    the same duplicate-key-rejecting hook `canonical_json` re-parsing
    already uses."""
    findings_payload = json.loads(
        row["guard_findings_json"], object_pairs_hook=_reject_duplicate_keys
    )
    return {
        "trigger_key": row["trigger_key"],
        "policy_hash": row["policy_hash"],
        "policy_schema_version": row["policy_schema_version"],
        "evaluator_version": row["evaluator_version"],
        "account_snapshot_identity": row["account_snapshot_identity"],
        "exposure_ledger_snapshot_identity": row["exposure_ledger_snapshot_identity"],
        "market_context_bar_identity": row["market_context_bar_identity"],
        "candidate_symbol": row["candidate_symbol"],
        "candidate_quantity_scaled": row["candidate_quantity_scaled"],
        "candidate_notional_scaled": row["candidate_notional_scaled"],
        "candidate_risk_amount_scaled": row["candidate_risk_amount_scaled"],
        "quantity_scale": row["quantity_scale"],
        "price_scale": row["price_scale"],
        "money_scale": row["money_scale"],
        "guard_findings": findings_payload,
        "outcome": row["outcome"],
        "rejection_reason": row["rejection_reason"],
        "entry_reservation_id": row["entry_reservation_id"],
        "contingent_authorization_id": row["contingent_authorization_id"],
        "control_epoch_id": row["control_epoch_id"],
        "liquidation_batch_id": row["liquidation_batch_id"],
        "atr_evidence_identity": row["atr_evidence_identity"],
        "atr_evidence_acquired_at": row["atr_evidence_acquired_at"],
        "atr_stable_evidence_identity": row["atr_stable_evidence_identity"],
        "evaluated_at": row["evaluated_at"],
    }


def _row_to_verdict(row: sqlite3.Row) -> AdmissionVerdict:
    """Bottom-up authoritative reconstruction (independent-review
    remediation, 3rd round, Finding 2): every value this function ever
    hands to `AdmissionVerdict` -- whether a row-only metadata column or
    part of the hashed canonical content -- is independently verified
    against its exact SQLite storage-class/domain contract via
    `_CanonicalVerdictPayload`, before it is trusted for replay comparison
    or reused in a fresh admission decision. A forged row that is only
    internally self-consistent (e.g. a `REAL` 1.5 `candidate_quantity_
    scaled` with `canonical_json`/`verdict_hash` recomputed to match it)
    is rejected here, before any hash/identity recomputation ever runs."""
    verdict_id = _require_row_text(row, "verdict_id")
    attempt_id = _require_row_text(row, "attempt_id")
    canonical_json_text = _require_row_text(row, "canonical_json")
    verdict_hash = _require_row_hex64(row, "verdict_hash")

    try:
        payload = _CanonicalVerdictPayload.model_validate(
            _row_to_canonical_payload_dict(row), strict=True
        )
    except ValidationError as exc:
        raise AdmissionVerdictRowIntegrityError(
            f"admission_verdicts row for trigger_key {row['trigger_key']!r} failed exact "
            f"storage-class/domain reconstruction: {exc}"
        ) from exc

    findings = tuple(
        GuardFinding(guard=item.guard, passed=item.passed, detail=item.detail)
        for item in payload.guard_findings
    )
    return AdmissionVerdict(
        verdict_id=verdict_id,
        trigger_key=payload.trigger_key,
        attempt_id=attempt_id,
        policy_hash=payload.policy_hash,
        policy_schema_version=payload.policy_schema_version,
        evaluator_version=payload.evaluator_version,
        account_snapshot_identity=payload.account_snapshot_identity,
        exposure_ledger_snapshot_identity=payload.exposure_ledger_snapshot_identity,
        market_context_bar_identity=payload.market_context_bar_identity,
        candidate_symbol=payload.candidate_symbol,
        candidate_quantity_scaled=payload.candidate_quantity_scaled,
        candidate_notional_scaled=payload.candidate_notional_scaled,
        candidate_risk_amount_scaled=payload.candidate_risk_amount_scaled,
        quantity_scale=payload.quantity_scale,
        price_scale=payload.price_scale,
        money_scale=payload.money_scale,
        guard_findings=findings,
        outcome=payload.outcome,
        rejection_reason=payload.rejection_reason,
        entry_reservation_id=payload.entry_reservation_id,
        contingent_authorization_id=payload.contingent_authorization_id,
        control_epoch_id=payload.control_epoch_id,
        liquidation_batch_id=payload.liquidation_batch_id,
        atr_evidence_identity=payload.atr_evidence_identity,
        atr_evidence_acquired_at=(
            datetime.fromisoformat(payload.atr_evidence_acquired_at)
            if payload.atr_evidence_acquired_at is not None
            else None
        ),
        atr_stable_evidence_identity=payload.atr_stable_evidence_identity,
        canonical_json=canonical_json_text,
        verdict_hash=verdict_hash,
        evaluated_at=datetime.fromisoformat(payload.evaluated_at),
    )


def _require_canonical_content_matches_verdict(verdict: AdmissionVerdict) -> None:
    """The exact non-ATR/non-broker-dependent portion (steps (1)-(4) of
    `_verify_and_return_replayed_verdict`'s own docstring) of this row's own
    authoritative canonical-content reproduction: recompute canonical_json/
    verdict_hash from this same verdict's own other fields via
    `_build_canonical_verdict_content`, require the persisted canonical_json
    is exactly that recomputation, require it independently re-validates
    against `_CanonicalVerdictPayload` on its own reparsed content, and
    require verdict_hash/verdict_id both agree. Reused, never reimplemented,
    by `reconstruct_and_authenticate_admission_verdict_row` (a cross-module,
    pure-SELECT caller with no ATR/broker provider of its own).
    `_verify_and_return_replayed_verdict` applies the identical checks
    inline instead of calling this helper, since a live in-transaction
    replay must raise `AdmissionVerdictConflictError` on disagreement, never
    this helper's `AdmissionVerdictRowIntegrityError` -- the same
    authoritative canonical-content contract, expressed through two
    exception-type-appropriate call sites, not two independently-drifted
    parsers. Raises `AdmissionVerdictRowIntegrityError` fail-closed -- never
    `AdmissionVerdictConflictError`, since there is no in-flight replay
    request here to conflict with, only a persisted row that must prove its
    own honesty."""
    recomputed_canonical_json, recomputed_verdict_hash = _build_canonical_verdict_content(
        trigger_key=verdict.trigger_key,
        policy_hash=verdict.policy_hash,
        policy_schema_version=verdict.policy_schema_version,
        evaluator_version=verdict.evaluator_version,
        account_snapshot_identity=verdict.account_snapshot_identity,
        exposure_ledger_snapshot_identity=verdict.exposure_ledger_snapshot_identity,
        market_context_bar_identity=verdict.market_context_bar_identity,
        candidate_symbol=verdict.candidate_symbol,
        candidate_quantity_scaled=verdict.candidate_quantity_scaled,
        candidate_notional_scaled=verdict.candidate_notional_scaled,
        candidate_risk_amount_scaled=verdict.candidate_risk_amount_scaled,
        quantity_scale=verdict.quantity_scale,
        price_scale=verdict.price_scale,
        money_scale=verdict.money_scale,
        guard_findings=verdict.guard_findings,
        outcome=verdict.outcome,
        rejection_reason=verdict.rejection_reason,
        entry_reservation_id=verdict.entry_reservation_id,
        contingent_authorization_id=verdict.contingent_authorization_id,
        control_epoch_id=verdict.control_epoch_id,
        liquidation_batch_id=verdict.liquidation_batch_id,
        atr_evidence_identity=verdict.atr_evidence_identity,
        atr_evidence_acquired_at=verdict.atr_evidence_acquired_at,
        atr_stable_evidence_identity=verdict.atr_stable_evidence_identity,
        evaluated_at=verdict.evaluated_at,
    )
    if recomputed_canonical_json != verdict.canonical_json:
        raise AdmissionVerdictRowIntegrityError(
            f"admission_verdicts row for trigger_key {verdict.trigger_key!r}: canonical_json "
            "disagrees with content freshly recomputed from this same row's other columns -- "
            "possible persisted-row corruption or a duplicated-column tamper"
        )
    try:
        reparsed_canonical = json.loads(
            verdict.canonical_json, object_pairs_hook=_reject_duplicate_keys
        )
    except ValueError as exc:
        raise AdmissionVerdictRowIntegrityError(
            f"admission_verdicts row for trigger_key {verdict.trigger_key!r}: canonical_json "
            f"does not parse as duplicate-key-free canonical JSON: {exc}"
        ) from exc
    if _canonical_json(reparsed_canonical) != verdict.canonical_json:
        raise AdmissionVerdictRowIntegrityError(
            f"admission_verdicts row for trigger_key {verdict.trigger_key!r}: canonical_json is "
            "not byte-identical to its own canonical serialization -- possible whitespace or "
            "key-order tampering"
        )
    try:
        _CanonicalVerdictPayload.model_validate(reparsed_canonical, strict=True)
    except ValidationError as exc:
        raise AdmissionVerdictRowIntegrityError(
            f"admission_verdicts row for trigger_key {verdict.trigger_key!r}: canonical_json's "
            f"own reparsed content failed exact storage-class/domain reconstruction: {exc}"
        ) from exc
    if recomputed_verdict_hash != verdict.verdict_hash:
        raise AdmissionVerdictRowIntegrityError(
            f"admission_verdicts row for trigger_key {verdict.trigger_key!r}: verdict_hash "
            f"{verdict.verdict_hash!r} disagrees with the hash freshly recomputed from "
            f"canonical_json ({recomputed_verdict_hash!r}) -- possible tampering"
        )
    expected_verdict_id = build_admission_verdict_id(verdict.trigger_key)
    if verdict.verdict_id != expected_verdict_id:
        raise AdmissionVerdictRowIntegrityError(
            f"admission_verdicts row for trigger_key {verdict.trigger_key!r}: verdict_id "
            f"{verdict.verdict_id!r} disagrees with the deterministic id recomputed from "
            f"trigger_key alone ({expected_verdict_id!r}) -- possible identity/basis corruption"
        )


def reconstruct_and_authenticate_admission_verdict_row(row: sqlite3.Row) -> AdmissionVerdict:
    """The narrow, read-only, cross-module authoritative entry point for a
    caller outside this module (e.g.
    `protective_exit_handoff_store.has_entry_never_admitted_for_exit`) that
    must authenticate a persisted `admission_verdicts` row without this
    service's own bootstrapped ATR/broker providers. Applies the exact same
    bottom-up column reconstruction (`_row_to_verdict`) and canonical-
    content reproduction (`_require_canonical_content_matches_verdict`)
    this service's own `_verify_and_return_replayed_verdict` already
    applies for steps (1)-(4) of its own docstring -- deliberately never
    that method's live ATR-reacquisition/entry_reservation-expiry steps
    (5b)/(5c), which require this service's own bootstrapped broker/ATR
    providers and only make sense for a fresh in-transaction replay of a
    request that is still in flight, never a pure historical SELECT against
    an already-terminal row (and, for a REJECTED-before-ATR verdict -- the
    only profile a REJECTED-entry caller like `has_entry_never_admitted_
    for_exit` ever authenticates -- both of those steps are no-ops anyway,
    since `verdict.outcome != \"ADMITTED\"` and
    `verdict.atr_stable_evidence_identity is None` guard them). Never a
    second, weaker reimplementation of this authority -- the same private
    building blocks this service's own replay path uses. Raises
    `AdmissionVerdictRowIntegrityError` fail-closed on any disagreement."""
    verdict = _row_to_verdict(row)
    _require_canonical_content_matches_verdict(verdict)
    return verdict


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
    # atr_evidence_identity lives in the phase7e-v2 companion table
    # (admission_verdict_atr_evidence), never a column on admission_verdicts
    # itself -- see phase7e_admission_verdict_schema.py's v2 docstring for
    # why: v1 (already pushed) fingerprints admission_verdicts's own DDL
    # text on every NOOP re-invocation, so altering that exact table would
    # make v1's own frozen drift check permanently misfire. None means no
    # ATR evidence was ever acquired (a verdict rejected before that guard
    # ran) -- genuinely no row, not a placeholder.
    if verdict.atr_evidence_identity is not None:
        conn.execute(
            "INSERT INTO admission_verdict_atr_evidence (verdict_id, atr_evidence_identity) "
            "VALUES (?, ?)",
            (verdict.verdict_id, verdict.atr_evidence_identity),
        )
    # atr_stable_evidence_identity/atr_evidence_acquired_at live in the
    # phase7e-v3 companion table (admission_verdict_atr_stable_identity),
    # for the same "never ALTER an already-fingerprinted table" reason
    # documented above for v2 (independent-review remediation, 3rd round,
    # Finding 3). None means no ATR evidence was ever acquired -- the same
    # condition atr_evidence_identity's own None already encodes.
    if verdict.atr_stable_evidence_identity is not None:
        conn.execute(
            "INSERT INTO admission_verdict_atr_stable_identity "
            "(verdict_id, atr_evidence_acquired_at, atr_stable_evidence_identity) "
            "VALUES (?, ?, ?)",
            (
                verdict.verdict_id,
                verdict.atr_evidence_acquired_at.isoformat(),
                verdict.atr_stable_evidence_identity,
            ),
        )


class MissingExecutableEntrySpecError(RiskContextServiceError):
    """Raised when an ADMITTED trigger_key has no persisted
    `executable_entry_protective_specs` row -- legacy or otherwise missing evidence
    fails closed rather than reconstructing economics from the verdict or
    a fresh candidate. A REJECTED verdict never raises this: it never has
    (or needs) a spec."""


class ExecutableEntrySpecRowIntegrityError(RiskContextServiceError):
    """Raised when a persisted `executable_entry_protective_specs` row does not
    honestly satisfy its own exact SQLite storage-class/domain contract --
    mirrors `AdmissionVerdictRowIntegrityError`'s reasoning for
    `admission_verdicts`."""


class ExecutableEntrySpecConflictError(RiskContextServiceError):
    """Raised when a persisted `executable_entry_protective_specs` row's own content
    hash, relationship to its referenced `admission_verdicts` row, or
    deterministic identity disagrees with what is freshly recomputed --
    mirrors `AdmissionVerdictConflictError`'s reasoning."""


class ExecutableEntrySpecSchemaAuthorityError(RiskContextServiceError):
    """Raised when the Phase 8 v5 execution-schema ledger/live
    fingerprint (or its Phase 7B predecessor) has drifted -- the resolver
    never trusts a persisted `executable_entry_specs` row read under a
    schema whose own authority cannot be verified."""


@dataclass(frozen=True)
class ExecutableEntrySubmissionSpec:
    """The immutable, bottom-up verified content of one persisted
    `executable_entry_protective_specs` row -- the exact risk-approved quantity, buy
    limit, and protective stop an ADMITTED trigger_key produced. Every
    field is exactly what `RiskContextService.evaluate_and_admit_entry`
    itself persisted inside its own admission transaction; nothing here is
    ever reconstructed from caller input, rounded risk totals, broker
    evidence, ATR, or a fresh clock."""

    spec_id: str
    trigger_key: str
    verdict_id: str
    verdict_hash: str
    entry_reservation_id: str
    contingent_authorization_id: str
    parent_client_order_id: str
    canonical_identity: str
    strategy_id: str
    symbol: str
    quantity_scale: int
    price_scale: int
    entry_quantity_scaled: int
    entry_limit_price_scaled: int
    protective_stop_price_scaled: int
    entry_time_in_force: str
    protective_order_type: str
    protective_limit_price_scaled: int | None
    policy_buffer_bps: int
    config_policy_schema_version: int
    config_policy_hash: str
    canonical_json: str
    spec_hash: str
    created_at: datetime


class _CanonicalExecutableEntryProtectiveSpecPayload(BaseModel):
    """Bottom-up authoritative reconstruction target for one persisted
    `executable_entry_protective_specs` row's own raw columns -- mirrors
    `_CanonicalVerdictPayload`'s exact reasoning/strictness for
    `admission_verdicts`. `strict=True` rejects a `float`/`bool` masquerading
    as an `int`; `extra=\"forbid\"` rejects any key beyond this schema's own."""

    model_config = ConfigDict(strict=True, extra="forbid")

    spec_id: StrictStr = Field(min_length=1)
    trigger_key: StrictStr = Field(min_length=1)
    verdict_id: StrictStr = Field(min_length=1)
    verdict_hash: StrictStr = Field(min_length=1)
    entry_reservation_id: StrictStr = Field(min_length=1)
    contingent_authorization_id: StrictStr = Field(min_length=1)
    parent_client_order_id: StrictStr = Field(min_length=1)
    canonical_identity: StrictStr = Field(min_length=1)
    strategy_id: StrictStr = Field(min_length=1)
    symbol: StrictStr = Field(min_length=1)
    quantity_scale: StrictInt = Field(ge=0, le=MAX_SUPPORTED_SCALE)
    price_scale: StrictInt = Field(ge=0, le=MAX_SUPPORTED_SCALE)
    entry_quantity_scaled: StrictInt = Field(gt=0)
    entry_limit_price_scaled: StrictInt = Field(gt=0)
    protective_stop_price_scaled: StrictInt = Field(gt=0)
    entry_time_in_force: Literal["day", "gtc"]
    protective_order_type: Literal["stop", "stop_limit"]
    protective_limit_price_scaled: StrictInt | None = Field(default=None, gt=0)
    policy_buffer_bps: StrictInt = Field(ge=1, le=9999)
    config_policy_schema_version: StrictInt = Field(ge=1)
    config_policy_hash: StrictStr = Field(min_length=1)
    created_at: StrictStr

    @model_validator(mode="after")
    def _validate_domain(self) -> _CanonicalExecutableEntryProtectiveSpecPayload:
        if not _is_hex64(self.verdict_hash):
            raise ValueError(f"verdict_hash {self.verdict_hash!r} is not a 64-character hex digest")
        if not _is_hex64(self.config_policy_hash):
            raise ValueError(
                f"config_policy_hash {self.config_policy_hash!r} is not a 64-character hex digest"
            )
        if self.spec_id != phase8_execution_schema.build_executable_entry_protective_spec_id(
            self.trigger_key
        ):
            raise ValueError(
                f"spec_id {self.spec_id!r} disagrees with the deterministic id recomputed from "
                f"trigger_key {self.trigger_key!r} alone"
            )
        if not _is_canonical_utc_iso(self.created_at):
            raise ValueError(f"created_at {self.created_at!r} is not canonical UTC ISO-8601")
        if self.protective_stop_price_scaled >= self.entry_limit_price_scaled:
            raise ValueError(
                f"protective_stop_price_scaled {self.protective_stop_price_scaled!r} must be "
                f"strictly less than entry_limit_price_scaled {self.entry_limit_price_scaled!r}"
            )
        if self.protective_order_type == "stop":
            if self.protective_limit_price_scaled is not None:
                raise ValueError("protective_limit_price_scaled must be NULL for a stop")
        else:
            if self.protective_limit_price_scaled is None:
                raise ValueError("protective_limit_price_scaled is required for a stop_limit")
            if self.protective_limit_price_scaled >= self.protective_stop_price_scaled:
                raise ValueError(
                    "protective_limit_price_scaled must be below protective_stop_price_scaled"
                )
        if self.entry_time_in_force != "day" and self.protective_order_type != "stop_limit":
            raise ValueError("non-day entries require stop_limit protection")
        return self


def _row_to_executable_entry_protective_spec(row: sqlite3.Row) -> ExecutableEntrySubmissionSpec:
    """Bottom-up authoritative reconstruction of one `executable_entry_protective_specs`
    row -- mirrors `_row_to_verdict`'s exact reasoning: every value is
    independently verified against its exact SQLite storage-class/domain
    contract, then the persisted `canonical_json`/`spec_hash` are proven to
    be exactly what is freshly recomputed from this same row's other
    columns, before anything here is ever trusted for replay comparison or
    handed back from the public resolver."""
    canonical_json_text = _require_row_text(row, "canonical_json")
    spec_hash = _require_row_hex64(row, "spec_hash")

    try:
        payload = _CanonicalExecutableEntryProtectiveSpecPayload.model_validate(
            {
                "spec_id": row["spec_id"],
                "trigger_key": row["trigger_key"],
                "verdict_id": row["verdict_id"],
                "verdict_hash": row["verdict_hash"],
                "entry_reservation_id": row["entry_reservation_id"],
                "contingent_authorization_id": row["contingent_authorization_id"],
                "parent_client_order_id": row["parent_client_order_id"],
                "canonical_identity": row["canonical_identity"],
                "strategy_id": row["strategy_id"],
                "symbol": row["symbol"],
                "quantity_scale": row["quantity_scale"],
                "price_scale": row["price_scale"],
                "entry_quantity_scaled": row["entry_quantity_scaled"],
                "entry_limit_price_scaled": row["entry_limit_price_scaled"],
                "protective_stop_price_scaled": row["protective_stop_price_scaled"],
                "entry_time_in_force": row["entry_time_in_force"],
                "protective_order_type": row["protective_order_type"],
                "protective_limit_price_scaled": row["protective_limit_price_scaled"],
                "policy_buffer_bps": row["policy_buffer_bps"],
                "config_policy_schema_version": row["config_policy_schema_version"],
                "config_policy_hash": row["config_policy_hash"],
                "created_at": row["created_at"],
            },
            strict=True,
        )
    except ValidationError as exc:
        raise ExecutableEntrySpecRowIntegrityError(
            f"executable_entry_specs row for trigger_key {row['trigger_key']!r} failed exact "
            f"storage-class/domain reconstruction: {exc}"
        ) from exc

    recomputed_canonical_json, recomputed_spec_hash = (
        phase8_execution_schema.build_executable_entry_protective_spec_canonical_content(
            spec_id=payload.spec_id,
            trigger_key=payload.trigger_key,
            verdict_id=payload.verdict_id,
            verdict_hash=payload.verdict_hash,
            entry_reservation_id=payload.entry_reservation_id,
            contingent_authorization_id=payload.contingent_authorization_id,
            parent_client_order_id=payload.parent_client_order_id,
            canonical_identity=payload.canonical_identity,
            strategy_id=payload.strategy_id,
            symbol=payload.symbol,
            quantity_scale=payload.quantity_scale,
            price_scale=payload.price_scale,
            entry_quantity_scaled=payload.entry_quantity_scaled,
            entry_limit_price_scaled=payload.entry_limit_price_scaled,
            protective_stop_price_scaled=payload.protective_stop_price_scaled,
            entry_time_in_force=payload.entry_time_in_force,
            protective_order_type=payload.protective_order_type,
            protective_limit_price_scaled=payload.protective_limit_price_scaled,
            policy_buffer_bps=payload.policy_buffer_bps,
            config_policy_schema_version=payload.config_policy_schema_version,
            config_policy_hash=payload.config_policy_hash,
            created_at=payload.created_at,
        )
    )
    if recomputed_canonical_json != canonical_json_text:
        raise ExecutableEntrySpecConflictError(
            f"executable_entry_specs row for trigger_key {payload.trigger_key!r}: persisted "
            "canonical_json disagrees with content freshly recomputed from this same row's "
            "other columns -- possible persisted-row corruption or a duplicated-column tamper"
        )
    try:
        reparsed = json.loads(canonical_json_text, object_pairs_hook=_reject_duplicate_keys)
    except ValueError as exc:
        raise ExecutableEntrySpecConflictError(
            f"executable_entry_specs.canonical_json for trigger_key {payload.trigger_key!r} "
            f"does not parse as duplicate-key-free canonical JSON: {exc}"
        ) from exc
    if _canonical_json(reparsed) != canonical_json_text:
        raise ExecutableEntrySpecConflictError(
            f"executable_entry_specs.canonical_json for trigger_key {payload.trigger_key!r} is "
            "not byte-identical to its own canonical serialization"
        )
    if recomputed_spec_hash != spec_hash:
        raise ExecutableEntrySpecConflictError(
            f"executable_entry_specs.spec_hash for trigger_key {payload.trigger_key!r} disagrees "
            f"with the hash freshly recomputed from canonical_json"
        )

    _, recomputed_policy_hash = (
        phase8_execution_schema.build_execution_policy_canonical_content_from_persisted(
            payload.policy_buffer_bps, payload.config_policy_schema_version
        )
    )
    if recomputed_policy_hash != payload.config_policy_hash:
        raise ExecutableEntrySpecSchemaAuthorityError(
            "persisted config_policy_hash disagrees with its persisted policy fields"
        )

    return ExecutableEntrySubmissionSpec(
        spec_id=payload.spec_id,
        trigger_key=payload.trigger_key,
        verdict_id=payload.verdict_id,
        verdict_hash=payload.verdict_hash,
        entry_reservation_id=payload.entry_reservation_id,
        contingent_authorization_id=payload.contingent_authorization_id,
        parent_client_order_id=payload.parent_client_order_id,
        canonical_identity=payload.canonical_identity,
        strategy_id=payload.strategy_id,
        symbol=payload.symbol,
        quantity_scale=payload.quantity_scale,
        price_scale=payload.price_scale,
        entry_quantity_scaled=payload.entry_quantity_scaled,
        entry_limit_price_scaled=payload.entry_limit_price_scaled,
        protective_stop_price_scaled=payload.protective_stop_price_scaled,
        entry_time_in_force=payload.entry_time_in_force,
        protective_order_type=payload.protective_order_type,
        protective_limit_price_scaled=payload.protective_limit_price_scaled,
        policy_buffer_bps=payload.policy_buffer_bps,
        config_policy_schema_version=payload.config_policy_schema_version,
        config_policy_hash=payload.config_policy_hash,
        canonical_json=canonical_json_text,
        spec_hash=spec_hash,
        created_at=datetime.fromisoformat(payload.created_at),
    )


def _verify_executable_entry_protective_spec_admission_linkage_using_connection(
    conn: sqlite3.Connection, spec: ExecutableEntrySubmissionSpec
) -> None:
    """Independently re-proves the exact relationship the append-only
    `trg_executable_entry_specs_relationship_shape` trigger already
    enforced at INSERT time, this time in Python against every stable
    identity/economic column in the referenced verdict, reservation,
    contingent authorization, and parent order. Evolving lifecycle state
    (order status, fills, authorization activation) is deliberately not
    part of this replay proof; the immutable basis and economics are."""
    row = conn.execute(
        "SELECT "
        "av.trigger_key AS av_trigger_key, av.verdict_hash AS av_verdict_hash, "
        "av.outcome AS av_outcome, av.candidate_symbol AS av_symbol, "
        "av.candidate_quantity_scaled AS av_quantity, av.quantity_scale AS av_qscale, "
        "av.price_scale AS av_pscale, av.entry_reservation_id AS av_er_id, "
        "av.contingent_authorization_id AS av_cpa_id, av.evaluated_at AS av_evaluated_at, "
        "er.trigger_key AS er_trigger_key, er.strategy_id AS er_strategy_id, "
        "er.symbol AS er_symbol, er.quantity_scale AS er_qscale, "
        "er.price_scale AS er_pscale, er.original_quantity AS er_quantity, "
        "er.max_limit_price AS er_limit, "
        "er.claimed_client_order_id AS er_claimed_client_order_id, "
        "er.expected_client_order_id AS er_expected_client_order_id, "
        "er.client_order_id_scheme AS er_scheme, "
        "er.client_order_id_scheme_version AS er_scheme_version, "
        "er.identity_source_type AS er_identity_source_type, "
        "er.identity_source_id AS er_identity_source_id, "
        "cpa.entry_reservation_id AS cpa_er_id, cpa.symbol AS cpa_symbol, "
        "cpa.strategy_id AS cpa_strategy_id, cpa.quantity_scale AS cpa_qscale, "
        "cpa.authorized_quantity AS cpa_quantity, "
        "cpa.parent_client_order_id AS cpa_parent_id, "
        "o.canonical_identity AS order_identity, o.strategy_id AS order_strategy_id, "
        "o.symbol AS order_symbol, o.side AS order_side, o.quantity AS order_quantity, "
        "o.order_type AS order_type, o.time_in_force AS order_tif, "
        "o.limit_price AS order_limit "
        "FROM admission_verdicts av "
        "LEFT JOIN entry_reservations er ON er.entry_reservation_id = ? "
        "LEFT JOIN contingent_protective_authorizations cpa "
        "ON cpa.contingent_authorization_id = ? "
        "LEFT JOIN orders o ON o.client_order_id = ? "
        "WHERE av.verdict_id = ?",
        (
            spec.entry_reservation_id,
            spec.contingent_authorization_id,
            spec.parent_client_order_id,
            spec.verdict_id,
        ),
    ).fetchone()
    expected_quantity = float(from_scaled_int(spec.entry_quantity_scaled, spec.quantity_scale))
    expected_limit = float(from_scaled_int(spec.entry_limit_price_scaled, spec.price_scale))
    if (
        row is None
        or row["av_trigger_key"] != spec.trigger_key
        or row["av_verdict_hash"] != spec.verdict_hash
        or row["av_outcome"] != "ADMITTED"
        or row["av_symbol"] != spec.symbol
        or row["av_quantity"] != spec.entry_quantity_scaled
        or row["av_qscale"] != spec.quantity_scale
        or row["av_pscale"] != spec.price_scale
        or row["av_er_id"] != spec.entry_reservation_id
        or row["av_cpa_id"] != spec.contingent_authorization_id
        or row["av_evaluated_at"] != spec.created_at.isoformat()
        or row["er_trigger_key"] != spec.trigger_key
        or row["er_strategy_id"] != spec.strategy_id
        or row["er_symbol"] != spec.symbol
        or row["er_qscale"] != spec.quantity_scale
        or row["er_pscale"] != spec.price_scale
        or row["er_quantity"] != spec.entry_quantity_scaled
        or row["er_limit"] != spec.entry_limit_price_scaled
        or row["er_claimed_client_order_id"] != spec.parent_client_order_id
        or row["er_expected_client_order_id"] != spec.parent_client_order_id
        or row["er_scheme"] != "strategy_signal_v1"
        or row["er_scheme_version"] != 1
        or row["er_identity_source_type"] != "trigger_signal_envelope"
        or row["er_identity_source_id"] != spec.trigger_key
        or row["cpa_er_id"] != spec.entry_reservation_id
        or row["cpa_symbol"] != spec.symbol
        or row["cpa_strategy_id"] != spec.strategy_id
        or row["cpa_qscale"] != spec.quantity_scale
        or row["cpa_quantity"] != spec.entry_quantity_scaled
        or row["cpa_parent_id"] != spec.parent_client_order_id
        or row["order_identity"] != spec.canonical_identity
        or row["order_strategy_id"] != spec.strategy_id
        or row["order_symbol"] != spec.symbol
        or row["order_side"] != "buy"
        or type(row["order_quantity"]) is not float
        or row["order_quantity"] != expected_quantity
        or row["order_type"] != "limit"
        or row["order_tif"] != spec.entry_time_in_force
        or type(row["order_limit"]) is not float
        or row["order_limit"] != expected_limit
    ):
        raise ExecutableEntrySpecConflictError(
            f"executable_entry_specs row for trigger_key {spec.trigger_key!r} does not agree "
            "with its referenced admission_verdicts row"
        )


def _verify_phase8_v9_schema_authority_using_connection(conn: sqlite3.Connection) -> None:
    """Verifies the exact source-pinned Phase 8 v9 execution-schema
    ledger/live fingerprint authority (its full v1-v8/Phase 7B predecessor
    chain, re-verified under v9's own sanctioned ambiguous-reconciliation
    trigger ownership transfer) before any persisted `executable_entry_specs`
    row is ever trusted -- never a caller-supplied or assumed authority.
    Never the superseded `verify_v8_schema_authority`: once v9 has applied,
    v8's own chain correctly reports v4's live aggregate as drifted a third
    time (v9 sanctionedly transferred the ambiguous-reconciliation trigger
    away from v4), so only the latest successor's own verifier is ever
    authoritative here."""
    try:
        phase8_execution_schema.verify_v9_schema_authority(conn)
    except phase8_execution_schema.Phase8ExecutionSchemaError as exc:
        raise ExecutableEntrySpecSchemaAuthorityError(str(exc)) from exc


def _resolve_executable_entry_protective_spec_using_connection(
    conn: sqlite3.Connection, trigger_key: str
) -> ExecutableEntrySubmissionSpec:
    _verify_phase8_v9_schema_authority_using_connection(conn)
    rows = conn.execute(
        "SELECT * FROM executable_entry_protective_specs WHERE trigger_key = ?", (trigger_key,)
    ).fetchall()
    if len(rows) == 0:
        raise MissingExecutableEntrySpecError(
            f"no executable_entry_specs row exists for trigger_key {trigger_key!r} -- legacy or "
            "otherwise missing ADMITTED evidence fails closed"
        )
    if len(rows) > 1:
        raise ExecutableEntrySpecConflictError(
            f"more than one executable_entry_specs row exists for trigger_key {trigger_key!r} "
            "-- trigger_key is UNIQUE by schema; this should never happen"
        )
    spec = _row_to_executable_entry_protective_spec(rows[0])
    if spec.trigger_key != trigger_key:
        raise ExecutableEntrySpecConflictError(
            f"executable_entry_specs row's own trigger_key {spec.trigger_key!r} disagrees with "
            f"the queried trigger_key {trigger_key!r}"
        )
    _verify_executable_entry_protective_spec_admission_linkage_using_connection(conn, spec)
    return spec


def resolve_executable_entry_submission_spec(
    db_path, trigger_key: str
) -> ExecutableEntrySubmissionSpec:
    """The one public, read-only resolver for a persisted executable
    entry-submission specification. Opens its own local SQLite connection
    (never the caller's) and performs no DML whatsoever: never calls the
    broker, ATR, or a fresh clock, and never accepts caller-supplied
    economics -- every field returned is exactly what an ADMITTED
    admission decision already durably persisted inside its own admission
    transaction, bottom-up verified against its own content hash and the
    `admission_verdicts` row that produced it."""
    conn = open_connection(db_path)
    try:
        return _resolve_executable_entry_protective_spec_using_connection(conn, trigger_key)
    finally:
        conn.close()


def _persist_executable_entry_protective_spec_using_connection(
    conn: sqlite3.Connection,
    *,
    trigger_key: str,
    verdict: AdmissionVerdict,
    entry_reservation_id: str,
    contingent_authorization_id: str,
    parent_client_order_id: str,
    canonical_identity: str,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    entry_quantity_scaled: int,
    entry_limit_price_scaled: int,
    protective_stop_price_scaled: int,
    config_dir: Path = DEFAULT_CONFIG_DIR,
    fail_at: str | None = None,
) -> None:
    """Persists the one immutable `executable_entry_specs` row an ADMITTED
    trigger_key's first evaluation ever produces, on the caller-owned
    connection, inside the caller's own retained admission transaction --
    never a separate transaction/unit-of-work. `entry_quantity_scaled`/
    `entry_limit_price_scaled`/`protective_stop_price_scaled` are always
    exactly the values the caller already derived from `candidate`
    (`floor_quantity`/`floor_buy_limit_price`/`ceil_protective_stop_price`)
    -- never recomputed or re-derived here."""
    _, entry_time_in_force, protective_order_type = (
        phase8_execution_schema.resolve_expected_entry_execution_terms(
            symbol, config_dir=config_dir
        )
    )
    _, policy_buffer_bps, config_policy_hash = (
        phase8_execution_schema.build_execution_policy_canonical_content(config_dir=config_dir)
    )
    protective_limit_price_scaled = (
        phase8_execution_schema.compute_protective_stop_limit_price_scaled(
            protective_stop_price_scaled, policy_buffer_bps
        )
        if protective_order_type == "stop_limit"
        else None
    )
    spec_id = phase8_execution_schema.build_executable_entry_protective_spec_id(trigger_key)
    canonical_json, spec_hash = (
        phase8_execution_schema.build_executable_entry_protective_spec_canonical_content(
            spec_id=spec_id,
            trigger_key=trigger_key,
            verdict_id=verdict.verdict_id,
            verdict_hash=verdict.verdict_hash,
            entry_reservation_id=entry_reservation_id,
            contingent_authorization_id=contingent_authorization_id,
            parent_client_order_id=parent_client_order_id,
            canonical_identity=canonical_identity,
            strategy_id=strategy_id,
            symbol=symbol,
            quantity_scale=quantity_scale,
            price_scale=price_scale,
            entry_quantity_scaled=entry_quantity_scaled,
            entry_limit_price_scaled=entry_limit_price_scaled,
            protective_stop_price_scaled=protective_stop_price_scaled,
            entry_time_in_force=entry_time_in_force,
            protective_order_type=protective_order_type,
            protective_limit_price_scaled=protective_limit_price_scaled,
            policy_buffer_bps=policy_buffer_bps,
            config_policy_schema_version=phase8_execution_schema.EXECUTION_POLICY_HASH_SCHEMA_VERSION,
            config_policy_hash=config_policy_hash,
            created_at=verdict.evaluated_at.isoformat(),
        )
    )
    conn.execute(
        "INSERT INTO executable_entry_protective_specs ("
        "spec_id, trigger_key, verdict_id, verdict_hash, entry_reservation_id, "
        "contingent_authorization_id, parent_client_order_id, canonical_identity, "
        "strategy_id, symbol, quantity_scale, price_scale, entry_quantity_scaled, "
        "entry_limit_price_scaled, protective_stop_price_scaled, entry_time_in_force, "
        "protective_order_type, protective_limit_price_scaled, policy_buffer_bps, "
        "config_policy_schema_version, config_policy_hash, canonical_json, spec_hash, created_at"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            spec_id,
            trigger_key,
            verdict.verdict_id,
            verdict.verdict_hash,
            entry_reservation_id,
            contingent_authorization_id,
            parent_client_order_id,
            canonical_identity,
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            entry_quantity_scaled,
            entry_limit_price_scaled,
            protective_stop_price_scaled,
            entry_time_in_force,
            protective_order_type,
            protective_limit_price_scaled,
            policy_buffer_bps,
            phase8_execution_schema.EXECUTION_POLICY_HASH_SCHEMA_VERSION,
            config_policy_hash,
            canonical_json,
            spec_hash,
            verdict.evaluated_at.isoformat(),
        ),
    )
    if fail_at == "after_v5_insert":
        raise RuntimeError("forced v5 write failure")


class _RiskContextServiceBootstrapCapability:
    """Module-private construction capability (independent-review
    remediation, Finding 5): the *only* value `RiskContextService.__init__`
    ever accepts as proof of a legitimate call. `bootstrap()` is the sole
    holder of `_THE_BOOTSTRAP_CAPABILITY` below; ordinary code (production
    or test) has no way to construct a second, unregistered, directly-
    usable `RiskContextService` -- `RiskContextService(...)` called
    directly, with no `_capability` (or any other object), always raises
    `RiskContextServiceConstructionForbiddenError` before any authority
    graph is even assigned. This is a structural seam, not merely a
    docstring convention: `test_architecture_boundaries.py` proves no
    other file in this codebase ever references this class or
    `_THE_BOOTSTRAP_CAPABILITY`."""


_THE_BOOTSTRAP_CAPABILITY = _RiskContextServiceBootstrapCapability()


class RiskContextServiceConstructionForbiddenError(RiskContextServiceError):
    """Raised by `RiskContextService.__init__` when called without the
    module-private bootstrap capability -- direct construction is never
    permitted; `RiskContextService.bootstrap(...)` is the sole production
    entry point that can ever produce a usable instance."""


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
        atr_provider: AtrEvidenceSource,
        clock=None,
        config_dir=DEFAULT_CONFIG_DIR,
        _capability: object = None,
    ) -> None:
        if _capability is not _THE_BOOTSTRAP_CAPABILITY:
            raise RiskContextServiceConstructionForbiddenError(
                "RiskContextService can never be constructed directly -- "
                "RiskContextService.bootstrap(...) is the sole production entry point"
            )
        self._db_path = db_path
        self._broker = broker
        self._atr_provider = atr_provider
        self._clock = clock if clock is not None else (lambda: datetime.now(UTC))
        self._config_dir = config_dir

    @classmethod
    def bootstrap(
        cls,
        *,
        db_path,
        broker: BrokerEvidenceSource,
        atr_provider: AtrEvidenceSource,
        clock=None,
        config_dir=DEFAULT_CONFIG_DIR,
    ) -> RiskContextService:
        with cls._lock:
            if cls._instance is not None:
                raise RiskContextServiceAlreadyBootstrappedError(
                    "RiskContextService is already bootstrapped in this process -- there is no "
                    "per-call caller-selected authority graph; call the private "
                    "_reset_for_testing() seam first if this is a genuine re-bootstrap in a test"
                )
            instance = cls(
                db_path=db_path,
                broker=broker,
                atr_provider=atr_provider,
                clock=clock,
                config_dir=config_dir,
                _capability=_THE_BOOTSTRAP_CAPABILITY,
            )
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
    def _reset_for_testing(cls) -> None:
        """Test-only escape hatch -- deliberately private (leading
        underscore), never called from production code
        (`test_architecture_boundaries.py` proves only `tests/` files
        ever call it). Deterministic test isolation still works exactly
        as before; only the seam's visibility changed."""
        with cls._lock:
            cls._instance = None

    # ------------------------------------------------------------------

    def _ensure_schema(self, conn: sqlite3.Connection) -> None:
        init_schema(conn)
        conn.commit()
        migration_ledger_exists = (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations'"
            ).fetchone()
            is not None
        )
        phase8_started = migration_ledger_exists and (
            conn.execute(
                "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                (phase8_execution_schema.MIGRATION_VERSION,),
            ).fetchone()
            is not None
        )
        if phase8_started:
            # v9's own sanctioned ambiguous-reconciliation trigger ownership
            # transfer changes v4's live owned-object aggregate a third time
            # (v7 and v8 each already changed it once), which v6/v7/v8's own
            # NOOP re-verification (unaware of v9) would then (correctly)
            # treat as drift. Once v9 has already applied, re-invoking
            # v6/v7/v8's migrations is skipped entirely -- only v9's own
            # NOOP re-verification (`verify_v9_schema_authority`, which
            # already accounts for its own ownership transfer) ever
            # re-checks this connection.
            v9_started = (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (phase8_execution_schema.MIGRATION_VERSION_V9,),
                ).fetchone()
                is not None
            )
            if not v9_started:
                # v8's own sanctioned release-trigger ownership transfer
                # changes v4's live owned-object aggregate a second time (v7
                # already changed it once), which v6/v7's own NOOP
                # re-verification (unaware of v8) would then (correctly)
                # treat as drift. Once v8 has already applied, re-invoking
                # v6/v7's migrations is skipped entirely -- only v8's own
                # NOOP re-verification (`verify_v8_schema_authority`, which
                # already accounts for its own ownership transfer) ever
                # re-checks this connection.
                v8_started = (
                    conn.execute(
                        "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                        (phase8_execution_schema.MIGRATION_VERSION_V8,),
                    ).fetchone()
                    is not None
                )
                if not v8_started:
                    # v7's own sanctioned successor-trigger ownership
                    # transfer changes v4's live owned-object aggregate,
                    # which v6's own NOOP re-verification
                    # (`verify_v6_schema_authority`, unaware of v7) would
                    # then (correctly) treat as drift. Once v7 has already
                    # applied, re-invoking v6's migration is skipped
                    # entirely -- only v7's own NOOP re-verification
                    # (`verify_v7_schema_authority`, which already accounts
                    # for its own ownership transfer) ever re-checks this
                    # connection.
                    v7_started = (
                        conn.execute(
                            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                            (phase8_execution_schema.MIGRATION_VERSION_V7,),
                        ).fetchone()
                        is not None
                    )
                    if not v7_started:
                        phase8_execution_schema.migrate_phase8_execution_schema_v6(
                            conn, config_dir=self._config_dir
                        )
                    phase8_execution_schema.migrate_phase8_execution_schema_v7(
                        conn, config_dir=self._config_dir
                    )
                phase8_execution_schema.migrate_phase8_execution_schema_v8(
                    conn, config_dir=self._config_dir
                )
            phase8_execution_schema.migrate_phase8_execution_schema_v9(
                conn, config_dir=self._config_dir
            )
            return
        phase7d_started = migration_ledger_exists and (
            conn.execute(
                "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                (phase7d_schema.MIGRATION_VERSION,),
            ).fetchone()
            is not None
        )
        if not phase7d_started:
            migrate_phase7b_schema(conn)
        phase7d_schema.migrate_phase7d_schema(conn)
        phase7d_schema.migrate_phase7d_schema_v2(conn)
        phase7d_schema.migrate_phase7d_schema_v3(conn)
        phase7d_schema.migrate_phase7d_schema_v4(conn)
        phase7d_schema.migrate_phase7d_schema_v5(conn)
        phase7d_schema.migrate_phase7d_schema_v6(conn)
        phase7d_schema.migrate_phase7d_schema_v7(conn)
        if phase7d_started:
            migrate_phase7b_schema(conn)
        migrate_phase7e_schema(conn)
        migrate_phase7e_schema_v2(conn)
        migrate_phase7e_schema_v3(conn)
        migrate_phase8_execution_schema(conn)
        phase8_execution_schema.migrate_phase8_execution_schema_v2(conn)
        phase8_execution_schema.migrate_phase8_execution_schema_v3(conn)
        phase8_execution_schema.migrate_phase8_execution_schema_v4(conn)
        phase8_execution_schema.migrate_phase8_execution_schema_v5(
            conn, config_dir=self._config_dir
        )
        phase8_execution_schema.migrate_phase8_execution_schema_v6(
            conn, config_dir=self._config_dir
        )
        phase8_execution_schema.migrate_phase8_execution_schema_v7(
            conn, config_dir=self._config_dir
        )
        phase8_execution_schema.migrate_phase8_execution_schema_v8(
            conn, config_dir=self._config_dir
        )
        phase8_execution_schema.migrate_phase8_execution_schema_v9(
            conn, config_dir=self._config_dir
        )

    def _resolve_strategy_parameters(self, strategy_id: str):
        for strategy_config in load_strategy_configs(self._config_dir):
            if strategy_config.name == strategy_id:
                return strategy_config.parameters
        raise RiskContextServiceInputError(
            f"no configured strategy named {strategy_id!r} in {self._config_dir!r}"
        )

    def _build_existing_spy_qqq_positions(
        self, conn: sqlite3.Connection, portfolio_snapshot
    ) -> tuple[PositionStopRiskEvidence, ...]:
        """Independent-review remediation, 6th round, Finding 3: for each
        broker-held SPY/QQQ position, resolves its exact stop distance
        from the one currently-active protective stop bound to its one
        currently-open local position episode, via
        ``BrokerPositionStopProvenanceAdapter`` (one read per position,
        on this same caller-owned, already-active connection). Returns an
        empty tuple when no SPY/QQQ position exists (the common, safely
        representable case). Missing, ambiguous, stale, quantity-
        incomplete, or identity-mismatched provenance is never
        distinguished from "no production authority exists" at this
        boundary -- both fail closed with the same stable
        ``MissingStopDistanceProvenanceError``, preserving this service's
        existing public error contract while replacing the unconditional
        block this carry-forward previously raised for every ordinary
        reconciled holding."""
        held = [p for p in portfolio_snapshot.positions if p.symbol in ("SPY", "QQQ")]
        if not held:
            return ()
        adapter = BrokerPositionStopProvenanceAdapter(conn)
        evidence: list[PositionStopRiskEvidence] = []
        for position in sorted(held, key=lambda p: p.symbol):
            try:
                evidence.append(adapter.resolve(position, portfolio_snapshot.broker_open_orders))
            except BrokerPositionStopProvenanceError as exc:
                raise MissingStopDistanceProvenanceError(
                    f"broker-held position {position.symbol!r} has no resolvable "
                    f"stop-distance provenance: {exc}"
                ) from exc
        return tuple(evidence)

    def evaluate_and_admit_entry(
        self,
        *,
        signal: Signal,
        source_bar: Bar,
        economic_expiry_at: datetime,
        entry_reservation_expires_at: datetime,
        evaluated_at: datetime,
        ownership_token: str,
    ) -> AdmissionVerdict:
        """The one sanctioned production entry point. See module
        docstring for the complete atomicity/evidence contract.

        No caller-supplied ``atr`` parameter (independent-review
        remediation, Finding 4): ATR/market evidence is obtained
        internally from this service's bootstrap-owned
        ``AtrEvidenceSource`` after the persisted signal envelope/bar
        evidence is composed, never accepted from a caller."""
        if signal.action != SignalAction.ENTER_LONG:
            raise RiskContextServiceInputError(
                f"evaluate_and_admit_entry only accepts ENTER_LONG signals, got {signal.action!r}"
            )
        _require_utc("evaluated_at", evaluated_at)
        _require_utc("economic_expiry_at", economic_expiry_at)
        _require_utc("entry_reservation_expires_at", entry_reservation_expires_at)

        risk_config = load_risk_config(self._config_dir)
        strategy_parameters = self._resolve_strategy_parameters(signal.strategy_id)

        # Bind market/ATR evidence to the persisted envelope/bar/instrument
        # (objective 3) before anything else runs. Raises ValueError (via
        # pydantic) on any symbol/timeframe/decision_time/identity mismatch.
        market_context_evidence = MarketContextBarEvidence(
            schema_version=MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION,
            symbol=signal.symbol,
            timeframe=signal.timeframe,
            decision_time=signal.decision_time,
            bar=source_bar,
            bar_identity=build_bar_identity(source_bar),
        )
        market_context_bar_identity = build_bar_identity(source_bar)

        # Codex Ultra capital/risk remediation: the ATR-sizing reference
        # price is normalized from the reconstructed evidence's own bound
        # bar -- never the caller-held source_bar, which is no longer
        # authoritative once evidence reconstruction has run -- strictly
        # before any broker acquisition or SQLite access (objective 2),
        # so a non-finite/non-positive/overflowing close fails closed with
        # no side effect of any kind.
        normalized_reference_price = _derive_admission_reference_price(market_context_evidence)

        trigger_key = build_trigger_key_for_signal(
            signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
        )

        # BrokerEvidenceAdapter.acquire() before any SQLite connection is
        # opened or used (objective 2).
        broker_evidence = BrokerEvidenceAdapter(self._broker, clock=self._clock).acquire()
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

        # Independent-review remediation, Finding 2: an expired signal or
        # an already-expired reservation window must never be admitted or
        # mutate any store. Checked against the final evaluated_at (after
        # any broker-evidence clamp above), strictly before any SQLite
        # connection is opened -- broker evidence has already been
        # acquired per the existing ordering contract (objective 2), but
        # no DB use of any kind follows for an expired request. Equality
        # is expired, never admissible.
        if not (evaluated_at < economic_expiry_at):
            raise EconomicSignalExpiredError(
                f"evaluated_at {evaluated_at!r} is not strictly before economic_expiry_at "
                f"{economic_expiry_at!r} for trigger_key {trigger_key!r} -- an expired signal "
                "must never be admitted; equality is expired"
            )
        if not (evaluated_at < entry_reservation_expires_at):
            raise EntryReservationWindowExpiredError(
                f"evaluated_at {evaluated_at!r} is not strictly before "
                f"entry_reservation_expires_at {entry_reservation_expires_at!r} for trigger_key "
                f"{trigger_key!r} -- an already-expired reservation window must never be "
                "admitted; equality is expired"
            )

        conn = open_connection(self._db_path)
        try:
            self._ensure_schema(conn)

            # Independent-review remediation (3rd round), Finding 1
            # (CRITICAL): a real new broker-grounded equity high must be
            # durably recorded even if every downstream admission step
            # (composer/ATR acquisition/guard evaluation/persistence)
            # later fails or crashes -- it must never live only inside the
            # single retained admission transaction below, whose rollback
            # domain can erase it. This is therefore its own narrowly
            # scoped, already-committed checkpoint transaction, using only
            # `broker_evidence` (already acquired above, strictly before
            # any SQLite connection was opened or used) -- never the
            # later-composed `RiskEvidenceComposer` bundle, which requires
            # T0/admission work this checkpoint must precede. There is no
            # window where T0 (the attempt claim inside the retained
            # admission transaction below) is written before this commits.
            self._synchronize_high_water_mark_checkpoint(
                conn, broker_evidence=broker_evidence, evaluated_at=evaluated_at
            )

            conn.execute("BEGIN IMMEDIATE")
            try:
                verdict = self._evaluate_and_admit_entry_in_transaction(
                    conn,
                    signal=signal,
                    source_bar=source_bar,
                    risk_config=risk_config,
                    strategy_parameters=strategy_parameters,
                    market_context_bar_identity=market_context_bar_identity,
                    normalized_reference_price=normalized_reference_price,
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

    def record_strategy_exit_signal(
        self,
        *,
        signal: Signal,
        source_bar: Bar,
        economic_expiry_at: datetime,
        evaluated_at: datetime | None = None,
    ) -> SignalIntakeRecord:
        """Records exit-signal intake evidence ahead of Phase 7C close
        admission (task5d-architecture-map.md, Slice A2). Accepts only
        `SignalAction.EXIT_LONG`. Loads `risk_config` and builds the exact
        `RiskPolicySnapshotInput` this service's own entry path already
        builds (`_evaluate_and_admit_entry_in_transaction`, same
        `SUPPORTED_RISK_EVALUATOR_VERSION` constant) -- this service is the
        sole bootstrap-owned holder of `config_dir`/evaluator-version
        authority; a caller never supplies or guesses one. Opens exactly
        one explicit `BEGIN IMMEDIATE` transaction on its own connection
        (mirroring `evaluate_and_admit_entry`'s own pattern) and calls the
        narrow, connection-scoped `Phase7BSignalIntakeStore.
        _record_strategy_signal_using_connection` primitive -- the same
        primitive `_evaluate_and_admit_entry_in_transaction` already uses --
        committing or rolling back explicitly around it, instead of calling
        the public, transaction-owning `record_strategy_signal` directly
        (which would nest a second transaction inside whatever transaction a
        future caller might already hold open; independent-review
        remediation, Task5D Minor 1). No broker/ATR read, entry attempt,
        verdict, reservation, or handler call happens here.

        `evaluated_at`, when supplied (Task 5D Critical 1 remediation), is
        the trusted event time (the gateway's own EXIT_LONG `evaluated_at`)
        threaded through to the intake primitive's own `now` -- so the
        freshly recorded trigger/envelope agree with the same historical
        instant every other admission-layer evidence uses, never the real
        wall clock intake genuinely ran at. Omitting it preserves the
        exact pre-existing real-wall-clock behavior.

        Independent-review remediation (Task5D Slice A2, High): a
        `StrEnum` raw-string action compares equal to
        `SignalAction.EXIT_LONG`, so a `model_copy`/`model_construct`
        bypass carrying the raw string, a `Signal`/`Bar` subclass, or a
        hostile copied time field must all be rejected here -- before
        `load_risk_config`/`open_connection` -- by exact type/identity
        checks and bottom-up canonical reconstruction, never by the
        permissive `!=` comparison alone."""
        if type(signal) is not Signal:
            raise RiskContextServiceInputError(
                f"record_strategy_exit_signal requires an exact Signal instance, "
                f"got {type(signal)!r}"
            )
        if type(signal.action) is not SignalAction or signal.action is not SignalAction.EXIT_LONG:
            raise RiskContextServiceInputError(
                f"record_strategy_exit_signal only accepts EXIT_LONG signals, "
                f"got {signal.action!r}"
            )
        canonical_signal = _reconstruct_canonical_signal(signal)
        if canonical_signal is None:
            raise RiskContextServiceInputError(
                f"record_strategy_exit_signal requires signal to satisfy canonical Signal "
                f"semantics, got {signal!r}"
            )
        canonical_bar = _reconstruct_canonical_bar(source_bar)
        if canonical_bar is None:
            raise RiskContextServiceInputError(
                f"record_strategy_exit_signal requires source_bar to satisfy canonical Bar "
                f"semantics, got {source_bar!r}"
            )
        if type(economic_expiry_at) is not datetime:
            raise RiskContextServiceInputError(
                f"economic_expiry_at must be an exact datetime, got {economic_expiry_at!r}"
            )
        _require_utc("economic_expiry_at", economic_expiry_at)
        if evaluated_at is not None:
            if type(evaluated_at) is not datetime:
                raise RiskContextServiceInputError(
                    f"evaluated_at must be an exact datetime or None, got {evaluated_at!r}"
                )
            _require_utc("evaluated_at", evaluated_at)

        risk_config = load_risk_config(self._config_dir)
        policy_snapshot_input = RiskPolicySnapshotInput(
            evaluator_version=SUPPORTED_RISK_EVALUATOR_VERSION, policy=risk_config
        )
        conn = open_connection(self._db_path)
        try:
            self._ensure_schema(conn)
            conn.execute("BEGIN IMMEDIATE")
            try:
                record = Phase7BSignalIntakeStore(
                    conn
                )._record_strategy_signal_using_connection(  # noqa: SLF001
                    conn,
                    signal=canonical_signal,
                    source_bar=canonical_bar,
                    policy_snapshot=policy_snapshot_input,
                    economic_expiry_at=economic_expiry_at,
                    now=evaluated_at,
                )
            except Exception:
                conn.rollback()
                raise
            else:
                conn.commit()
            return record
        finally:
            conn.close()

    def resolve_executable_entry_submission_spec(
        self, *, trigger_key: str
    ) -> ExecutableEntrySubmissionSpec:
        """The one gateway-facing accessor for a persisted executable
        entry-submission specification (task5d-architecture-map.md, B2).
        Delegates entirely to the module-level `resolve_executable_entry_
        submission_spec`, using this service's own bootstrap-owned
        `_db_path` -- a caller never supplies or reads a raw database
        path here."""
        return resolve_executable_entry_submission_spec(self._db_path, trigger_key)

    def new_admission_store(self) -> AdmissionStore:
        """Builds an `AdmissionStore` bound to this service's own
        bootstrap-owned `_db_path`/`_config_dir` (task5d-architecture-
        map.md, B2) -- a caller never supplies a raw database path or
        config directory, and can never target a different journal. Also
        threads this service's own bootstrap-owned clock through, so a
        freshly T2a/T2b-inserted order's `submitted_at`/`updated_at`/
        `created_at` agree with the same historical instant every other
        admission-layer evidence (broker acquisition, OTO materialization)
        this service already uses -- never real wall-clock "now" during
        historical replay."""
        return AdmissionStore(db_path=self._db_path, config_dir=self._config_dir, clock=self._clock)

    def open_execution_connection(self) -> sqlite3.Connection:
        """Opens one fully schema-initialized, caller-owned SQLite
        connection against this service's own bootstrap-owned `_db_path`
        (task5d-architecture-map.md, B2) -- the sole seam a future
        gateway uses to build its own `ExecutionLifecycleStore`/
        `ProtectiveExitHandoffStore` against the same journal this
        service itself uses, never a raw path. The caller owns closing
        this connection; if schema initialization itself fails, the
        connection is closed here first so no caller ever receives a
        half-initialized, leaked connection."""
        conn = open_connection(self._db_path)
        try:
            self._ensure_schema(conn)
        except Exception:
            conn.close()
            raise
        return conn

    def _acquire_canonical_account_equity(self, *, caller: str) -> tuple[Decimal, str]:
        """Shared evidence-acquisition primitive for both capital-anchor
        seams below: acquires broker evidence fresh (never a cached/prior
        reading -- each call is its own independent broker read, so a
        caller invoking this twice at two different points in one
        `advance()` call genuinely observes that account's own state at
        each of those two distinct instants), requires coherence, and
        bottom-up reconstructs the account before ever deriving an equity
        value from it (the same canonical-reconstruction defense
        `evaluate_and_admit_entry`/`_synchronize_high_water_mark_
        checkpoint` already apply). Returns `(account_equity,
        account_snapshot_identity)`. No SQLite connection/transaction is
        open while this runs."""
        broker_evidence = BrokerEvidenceAdapter(self._broker, clock=self._clock).acquire()
        if not broker_evidence.is_coherent:
            raise IncoherentBrokerEvidenceError(
                f"{caller}: broker evidence did not stabilize after "
                f"{broker_evidence.retry_count} attempt(s) -- refusing to derive a durable "
                "capital-control anchor from unconfirmed evidence"
            )
        canonical_account = _reconstruct_canonical_broker_account(broker_evidence.account)
        if canonical_account is None:
            raise BrokerAccountEvidenceIntegrityError(
                f"{caller}: broker_evidence.account does not satisfy AccountInfo's own "
                "canonical bottom-up reconstruction -- refusing to derive a durable "
                "capital-control anchor from unvalidated broker account evidence"
            )
        return Decimal(str(canonical_account.equity)), broker_evidence.account_snapshot_identity

    @staticmethod
    def _require_observed_at(observed_at: object) -> datetime:
        if type(observed_at) is not datetime:
            raise RiskContextServiceInputError(
                f"observed_at must be an exact datetime, got {type(observed_at)!r}"
            )
        _require_utc("observed_at", observed_at)
        return observed_at

    def roll_daily_baseline_for_new_trading_day(self, *, observed_at: datetime) -> None:
        """Task 9 exact-review remediation (CRITICAL ordering fix):
        rolls the Phase7D daily-loss baseline to `observed_at`'s own UTC
        trading day *only* when that day genuinely differs from the
        currently-recorded baseline's own `trading_day` -- a pure no-op
        on every other call the same day (`Phase7DCapitalControlStore.
        initialize_or_roll_daily_baseline` itself additionally guards
        this: a same-day call is only ever a safe re-verification, never
        a second write).

        `AdmissionExecutionGateway.advance` calls this *before*
        `handler.on_bar(bar)` ever runs for a bar's first (non-retry)
        attempt -- broker evidence acquired here is therefore always the
        real pre-bar equity, the correct anchor for "how much has today
        lost from where it started," never the post-bar equity that bar's
        own fills/marks are about to produce (the prior combined
        `synchronize_capital_anchors` sequenced this *after* `on_bar`,
        so a loss on the first bar of a new day was silently absorbed
        into that same day's own opening baseline instead of being
        measured against it -- independent real-handler repro: prior-day
        equity $100,000, first-new-day bar marks to $90,000, the old
        combined call recorded that day's baseline as $90,000 instead of
        the true $100,000). Never called again on a captured-batch retry
        for the same bar (the caller only calls this on a genuinely fresh
        `on_bar` attempt), so a retry after a mid-ingestion crash never
        double-rolls or contradicts the already-durable first-attempt
        roll.

        Task9 exact-review remediation, Finding 1: acquiring broker
        evidence before ever checking whether today's baseline already
        exists wasted a full account/positions/orders coherence read on
        every ordinary bar. This now reads the already-durable baseline
        first and returns with zero broker calls whenever it already
        matches `observed_at`'s own trading day; broker evidence is only
        ever acquired -- outside any open connection/transaction -- when
        the baseline is genuinely missing or the trading day genuinely
        changed."""
        observed_at = self._require_observed_at(observed_at)
        trading_day = observed_at.date().isoformat()

        # Task9 exact-review remediation, Finding 1: read the already-
        # durable baseline first, with zero broker calls -- the
        # overwhelming majority of real bars are same-day and return here.
        conn = self.open_execution_connection()
        try:
            existing_baseline = Phase7DCapitalControlStore(
                conn, clock=self._clock
            ).get_current_daily_baseline()
        finally:
            conn.close()
        if existing_baseline is not None and existing_baseline.trading_day == trading_day:
            return

        # Missing or genuinely new trading day only: acquire broker
        # evidence outside any open connection/transaction, then reopen.
        # initialize_or_roll_daily_baseline's own transaction independently
        # rechecks this same condition before writing, so a concurrent
        # roller that already committed in between is resolved by that
        # already-idempotent replay path -- never a stale decision made
        # from this function's own pre-acquisition read above.
        account_equity, account_snapshot_identity = self._acquire_canonical_account_equity(
            caller="roll_daily_baseline_for_new_trading_day"
        )

        conn = self.open_execution_connection()
        try:
            Phase7DCapitalControlStore(conn, clock=self._clock).initialize_or_roll_daily_baseline(
                snapshot_acquired_at=observed_at,
                account_equity=account_equity,
                money_scale=MONEY_SCALE,
                account_snapshot_identity=account_snapshot_identity,
            )
        finally:
            conn.close()

    def synchronize_high_water_mark(self, *, observed_at: datetime) -> None:
        """Task 9 exact-review remediation (CRITICAL ordering fix): advances
        (never regresses) the Phase7D drawdown high-water mark from
        current broker/handler equity at `observed_at`. `AdmissionExecutionGateway.
        advance` calls this once per bar, *after* that bar's own handler/
        lifecycle state (including a just-retried captured batch) is
        already durable, and before any strategy dispatch/admission for
        that same bar -- so a later real `ENTER_LONG` evaluation's own
        drawdown guard always reads whatever this call most recently made
        durable, never a stale anchor left over from whenever this
        process last happened to evaluate an entry
        (`_synchronize_high_water_mark_checkpoint` alone only ever ran on
        an `ENTER_LONG` evaluation attempt, so equity that moved purely
        from an `EXIT_LONG` fill or from many signal-free bars between
        entries was never reflected until, if ever, the next entry
        attempt). Self-initializes on the very first call in a fresh
        journal (`Phase7DCapitalControlStore.advance_high_water_mark`'s
        own `current is None` branch), so the very first bar any real run
        ever processes already has a durable anchor before any
        `ENTER_LONG` can be evaluated."""
        observed_at = self._require_observed_at(observed_at)
        account_equity, account_snapshot_identity = self._acquire_canonical_account_equity(
            caller="synchronize_high_water_mark"
        )

        conn = self.open_execution_connection()
        try:
            Phase7DCapitalControlStore(conn, clock=self._clock).advance_high_water_mark(
                snapshot_acquired_at=observed_at,
                account_equity=account_equity,
                money_scale=MONEY_SCALE,
                account_snapshot_identity=account_snapshot_identity,
            )
        finally:
            conn.close()

    def _synchronize_high_water_mark_checkpoint(
        self, conn: sqlite3.Connection, *, broker_evidence, evaluated_at: datetime
    ) -> None:
        """The pre-T0 durable high-water-mark anchor sync (independent-
        review remediation, 3rd round, Finding 1). A single, narrowly
        scoped, self-contained `BEGIN IMMEDIATE` .. `commit`/`rollback`
        transaction, entirely separate from -- and always committed
        strictly before -- the one retained admission transaction
        (T0 through T3) in `_evaluate_and_admit_entry_in_transaction`.
        Uses only `broker_evidence.account.equity`/`account_snapshot_
        identity` (identical to what `core.exposure_ledger.build_
        exposure_ledger` itself later derives from the same evidence), so
        no composer/ATR work is required first. Before deriving `equity`,
        `broker_evidence.account` is bottom-up reconstructed via
        `_reconstruct_canonical_broker_account` -- the same canonical-
        reconstruction defense `risk.broker_snapshot_authority` already
        applies to broker-account evidence elsewhere -- so a `model_
        construct`-bypassed `AccountInfo` carrying a hostile field value
        (e.g. a `float` subclass whose own `__str__` lies about its
        underlying numeric value, which an ordinary nested-model field
        assignment never re-validates) can never drive the durable
        high-water-mark checkpoint away from the real, broker-grounded
        equity that value is itself part of (independent-review
        remediation, 4th round, Finding 1, CRITICAL). Still fails closed
        with `RiskContextServiceInputError` if the high-water mark was
        never initialized by the separate startup responsibility this
        module's docstring already documents (honest carry-forward 1) --
        this checkpoint only ever advances an existing anchor, never
        silently initializes one."""
        conn.execute("BEGIN IMMEDIATE")
        try:
            capital_control_store = Phase7DCapitalControlStore(conn, clock=self._clock)
            existing_high_water_mark = capital_control_store.get_current_high_water_mark()
            if existing_high_water_mark is None:
                raise RiskContextServiceInputError(
                    "drawdown high-water mark is not initialized -- "
                    "Phase7DCapitalControlStore.advance_high_water_mark must run first "
                    "(see module docstring, honest carry-forward 1)"
                )
            canonical_account = _reconstruct_canonical_broker_account(broker_evidence.account)
            if canonical_account is None:
                raise BrokerAccountEvidenceIntegrityError(
                    "broker_evidence.account does not satisfy AccountInfo's own canonical "
                    "bottom-up reconstruction -- refusing to derive a durable high-water-mark "
                    "equity value from unvalidated broker account evidence"
                )
            capital_control_store.advance_high_water_mark_using_connection(
                conn,
                snapshot_acquired_at=evaluated_at,
                account_equity=Decimal(str(canonical_account.equity)),
                money_scale=existing_high_water_mark.money_scale,
                account_snapshot_identity=broker_evidence.account_snapshot_identity,
            )
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()

    def _evaluate_and_admit_entry_in_transaction(
        self,
        conn: sqlite3.Connection,
        *,
        signal: Signal,
        source_bar: Bar,
        risk_config,
        strategy_parameters,
        market_context_bar_identity: str,
        normalized_reference_price: Decimal,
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
            now=evaluated_at,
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
        atr_period = resolve_atr_period(strategy_parameters)
        existing_row = conn.execute(
            "SELECT av.*, ave.atr_evidence_identity AS atr_evidence_identity, "
            "asi.atr_evidence_acquired_at AS atr_evidence_acquired_at, "
            "asi.atr_stable_evidence_identity AS atr_stable_evidence_identity "
            "FROM admission_verdicts av "
            "LEFT JOIN admission_verdict_atr_evidence ave ON ave.verdict_id = av.verdict_id "
            "LEFT JOIN admission_verdict_atr_stable_identity asi "
            "ON asi.verdict_id = av.verdict_id "
            "WHERE av.trigger_key = ?",
            (trigger_key,),
        ).fetchone()
        if existing_row is not None:
            return self._verify_and_return_replayed_verdict(
                conn,
                existing_row,
                trigger_key=trigger_key,
                market_context_bar_identity=market_context_bar_identity,
                entry_reservation_expires_at=entry_reservation_expires_at,
                signal=signal,
                atr_period=atr_period,
                evaluated_at=evaluated_at,
            )

        attempt_store = Phase7BAttemptStore(conn)
        attempt = attempt_store._claim_attempt_using_connection(  # noqa: SLF001
            conn,
            trigger_key=trigger_key,
            ownership_token=ownership_token,
            lease_duration_us=DEFAULT_LEASE_DURATION_US,
            evaluated_at=evaluated_at,
        )

        # Independent-review remediation, Finding 6: one composer
        # operation returns both the bundle and the risk-on correlation
        # verdict from a single adapter-read pass -- correlation only ever
        # depends on signal.symbol/signal.action (known now), never on
        # anything computed later (candidate sizing), so composing it here
        # is safe; the guard itself is still applied later, in the same
        # position in the guard sequence as before.
        composer = RiskEvidenceComposer(conn)
        composed_evidence = composer.compose_for_trigger_with_risk_on_correlation(
            trigger_key,
            evaluated_at=evaluated_at,
            broker_evidence=broker_evidence,
            candidate_symbol=signal.symbol,
            candidate_action=signal.action,
        )
        bundle = composed_evidence.bundle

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
                atr_evidence_identity=None,
                atr_evidence_acquired_at=None,
                atr_stable_evidence_identity=None,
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

        # Independent-review remediation (3rd round), Finding 1: the
        # durable high-water-mark anchor was already synchronized/advanced
        # from this same broker_evidence, in its own already-committed
        # checkpoint transaction, strictly before this retained admission
        # transaction (and its T0 attempt claim) ever began -- see
        # `_synchronize_high_water_mark_checkpoint`. This is therefore a
        # plain read of the now-durable anchor, never a second advance:
        # advancing again here, inside this transaction's own rollback
        # domain, would silently reintroduce the exact durability gap that
        # checkpoint exists to close.
        high_water_mark = capital_control_store.get_current_high_water_mark()
        if high_water_mark is None:
            raise RiskContextServicePersistenceInvariantError(
                "drawdown high-water mark was durably advanced by the pre-T0 checkpoint "
                "transaction but cannot be read back inside this retained admission "
                "transaction -- this should never happen under correct semantics"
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

        # Independent-review remediation, Finding 4: ATR/market evidence is
        # obtained internally, after the persisted signal envelope/bar
        # evidence is already composed (market_context_bar_identity, bound
        # above), never accepted as a caller-supplied atr parameter. Both
        # acquisition (AtrEvidenceAdapter) and binding/freshness evaluation
        # (risk.atr_evidence_authority) fail closed -- a missing, stale,
        # mismatched, or hostile evidence answer raises uncaught here, the
        # same structural-failure pattern as IncoherentBrokerEvidenceError/
        # MissingStopDistanceProvenanceError: it rolls back the whole
        # transaction with no persisted verdict, rather than being treated
        # as an ordinary capital-policy guard rejection. atr_period was
        # already resolved above, before the terminal-replay check, so a
        # replay's own re-verification (_verify_and_return_replayed_verdict)
        # queries the same authority for the exact same period.
        raw_atr_evidence = AtrEvidenceAdapter(self._atr_provider).acquire(
            symbol=signal.symbol,
            timeframe=signal.timeframe,
            decision_time=signal.decision_time,
            bar_identity=market_context_bar_identity,
            atr_period=atr_period,
        )
        atr_evidence = require_atr_evidence_authoritative(
            raw_atr_evidence,
            symbol=signal.symbol,
            timeframe=signal.timeframe,
            decision_time=signal.decision_time,
            bar_identity=market_context_bar_identity,
            atr_period=atr_period,
            evaluated_at=evaluated_at,
        )
        findings.append(GuardFinding("atr_evidence_authority", True, "ok"))

        candidate: AtrSizedCandidate = build_atr_stop_candidate_for_strategy(
            parameters=strategy_parameters,
            risk_config=risk_config,
            account_equity=bundle.exposure_ledger_snapshot.account_equity,
            atr=atr_evidence.atr_value,
            reference_price=normalized_reference_price,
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
                atr_evidence.evidence_identity,
                atr_evidence.acquired_at,
                atr_evidence.stable_identity,
                findings,
                "position_limits",
                str(exc),
                evaluated_at,
            )
        findings.append(GuardFinding("position_limits", True, "ok"))

        open_risk_amount = _exact_product(candidate.quantity, candidate.stop_distance)
        candidate_risk_evidence = PositionStopRiskEvidence(
            symbol=signal.symbol,
            quantity=candidate.quantity,
            stop_distance=candidate.stop_distance,
            open_risk_amount=open_risk_amount,
        )
        existing_positions = self._build_existing_spy_qqq_positions(conn, bundle.portfolio_snapshot)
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
                atr_evidence.evidence_identity,
                atr_evidence.acquired_at,
                atr_evidence.stable_identity,
                findings,
                "spy_qqq_open_risk",
                str(exc),
                evaluated_at,
            )
        findings.append(GuardFinding("spy_qqq_open_risk", True, "ok"))

        # The correlation verdict was already computed above, in the same
        # single-read-pass composer call as bundle itself (Finding 6) --
        # never re-evaluated or re-composed here. It never raises for a
        # blocked candidate (evaluate_risk_on_correlation is non-raising),
        # so this guard's own findings tuple is the single source of truth
        # (test_architecture_boundaries.py restricts importing
        # risk.risk_on_correlation_guard itself to RiskEvidenceComposer).
        correlation_result = composed_evidence.risk_on_correlation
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
                atr_evidence.evidence_identity,
                atr_evidence.acquired_at,
                atr_evidence.stable_identity,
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
            now=evaluated_at,
        )

        entry_store = Phase7BEntryReservationStore(conn, config_dir=self._config_dir)
        entry_record = entry_store._admit_entry_reservation_using_connection(  # noqa: SLF001
            conn, entry_reservation_id, evaluated_at=evaluated_at
        )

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
            atr_evidence_identity=atr_evidence.evidence_identity,
            atr_evidence_acquired_at=atr_evidence.acquired_at,
            atr_stable_evidence_identity=atr_evidence.stable_identity,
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
            atr_evidence_identity=atr_evidence.evidence_identity,
            atr_evidence_acquired_at=atr_evidence.acquired_at,
            atr_stable_evidence_identity=atr_evidence.stable_identity,
            canonical_json=canonical_json,
            verdict_hash=verdict_hash,
            evaluated_at=evaluated_at,
        )
        _persist_verdict_using_connection(conn, verdict)

        # Task 5A2b: the exact risk-approved scaled entry limit and
        # protective-stop prices are persisted as immutable executable
        # evidence in this same transaction, after the verdict row exists
        # and before attempt finalization -- never reconstructed later
        # from a rounded risk total. protective_stop_price_scaled uses the
        # capital-conservative ceiling (never a subtraction from
        # notional/risk_amount_scaled) directly against candidate.stop_price,
        # the same source `candidate.reference_price`/`candidate.quantity`
        # (via quantity_scaled/max_limit_price_scaled, above) are already
        # bound from.
        order_row = conn.execute(
            "SELECT canonical_identity FROM orders WHERE client_order_id = ?",
            (entry_record.claimed_client_order_id,),
        ).fetchone()
        if order_row is None:
            raise RiskContextServicePersistenceInvariantError(
                f"entry order {entry_record.claimed_client_order_id!r} was just admitted but no "
                "orders row could be read back"
            )
        protective_stop_price_scaled = ceil_protective_stop_price(candidate.stop_price, PRICE_SCALE)
        _persist_executable_entry_protective_spec_using_connection(
            conn,
            trigger_key=trigger_key,
            verdict=verdict,
            entry_reservation_id=entry_reservation_id,
            contingent_authorization_id=cpa_row["contingent_authorization_id"],
            parent_client_order_id=entry_record.claimed_client_order_id,
            canonical_identity=order_row["canonical_identity"],
            strategy_id=signal.strategy_id,
            symbol=signal.symbol,
            quantity_scale=QUANTITY_SCALE,
            price_scale=PRICE_SCALE,
            entry_quantity_scaled=quantity_scaled,
            entry_limit_price_scaled=max_limit_price_scaled,
            protective_stop_price_scaled=protective_stop_price_scaled,
            config_dir=self._config_dir,
        )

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

    def _verify_and_return_replayed_verdict(
        self,
        conn: sqlite3.Connection,
        existing_row: sqlite3.Row,
        *,
        trigger_key: str,
        market_context_bar_identity: str,
        entry_reservation_expires_at: datetime,
        signal: Signal,
        atr_period: int,
        evaluated_at: datetime,
    ) -> AdmissionVerdict:
        """Independent-review remediation, Finding 3: a terminal replay
        must never simply hand back the persisted row. It must (1)
        independently reconstruct/validate every stored primitive/JSON
        field, (2) require `canonical_json` is exact canonical bytes, (3)
        recompute `verdict_hash` and the deterministic `verdict_id` and
        require both agree, (4) verify every duplicated column (values
        that exist both as their own SQL column and inside
        `canonical_json`'s own recorded content) agrees exactly, and (5)
        compare every stable request basis available at this production
        entry point that no earlier layer already validates -- and raise
        `AdmissionVerdictConflictError` fail-closed on any disagreement.
        This holds even if the append-only immutability trigger was
        temporarily bypassed and restored, since every check here is pure
        Python-level recomputation, never a trust of the DB layer alone.

        `economic_expiry_at`/the signal envelope/the source bar's own
        `source_bar_identity` and the trigger's own shape are already
        independently verified on every call, replay or not, by
        `Phase7BSignalIntakeStore`'s own `_verify_replay` (raises
        `EnvelopeConflictError`/`TriggerConflictError`/
        `PolicySnapshotConflictError`), which always runs earlier in this
        same transaction -- never duplicated here. This method verifies
        exactly what only the admission verdict itself binds:
        `entry_reservation_expires_at` (used only at admission time, not
        part of the signal envelope) and the ATR/market evidence
        authority's own answer (Finding 4 removed the caller-supplied
        `atr` parameter that a conflicting retry used to be provable
        with) -- plus this row's own internal integrity.
        """
        verdict = _row_to_verdict(existing_row)

        # (1)-(4): recompute canonical_json/verdict_hash/verdict_id from
        # this row's own other columns and require exact agreement --
        # independent of whether the DB's own immutability trigger is
        # even active right now.
        recomputed_canonical_json, recomputed_verdict_hash = _build_canonical_verdict_content(
            trigger_key=verdict.trigger_key,
            policy_hash=verdict.policy_hash,
            policy_schema_version=verdict.policy_schema_version,
            evaluator_version=verdict.evaluator_version,
            account_snapshot_identity=verdict.account_snapshot_identity,
            exposure_ledger_snapshot_identity=verdict.exposure_ledger_snapshot_identity,
            market_context_bar_identity=verdict.market_context_bar_identity,
            candidate_symbol=verdict.candidate_symbol,
            candidate_quantity_scaled=verdict.candidate_quantity_scaled,
            candidate_notional_scaled=verdict.candidate_notional_scaled,
            candidate_risk_amount_scaled=verdict.candidate_risk_amount_scaled,
            quantity_scale=verdict.quantity_scale,
            price_scale=verdict.price_scale,
            money_scale=verdict.money_scale,
            guard_findings=verdict.guard_findings,
            outcome=verdict.outcome,
            rejection_reason=verdict.rejection_reason,
            entry_reservation_id=verdict.entry_reservation_id,
            contingent_authorization_id=verdict.contingent_authorization_id,
            control_epoch_id=verdict.control_epoch_id,
            liquidation_batch_id=verdict.liquidation_batch_id,
            atr_evidence_identity=verdict.atr_evidence_identity,
            atr_evidence_acquired_at=verdict.atr_evidence_acquired_at,
            atr_stable_evidence_identity=verdict.atr_stable_evidence_identity,
            evaluated_at=verdict.evaluated_at,
        )
        if recomputed_canonical_json != verdict.canonical_json:
            raise AdmissionVerdictConflictError(
                f"trigger_key {trigger_key!r}: admission_verdicts row's canonical_json disagrees "
                "with content freshly recomputed from this same row's other columns -- possible "
                "persisted-row corruption or a duplicated-column tamper"
            )
        try:
            reparsed_canonical = json.loads(
                verdict.canonical_json, object_pairs_hook=_reject_duplicate_keys
            )
        except ValueError as exc:
            raise AdmissionVerdictConflictError(
                f"trigger_key {trigger_key!r}: admission_verdicts.canonical_json does not parse "
                f"as duplicate-key-free canonical JSON: {exc}"
            ) from exc
        if _canonical_json(reparsed_canonical) != verdict.canonical_json:
            raise AdmissionVerdictConflictError(
                f"trigger_key {trigger_key!r}: admission_verdicts.canonical_json is not "
                "byte-identical to its own canonical serialization -- possible whitespace or "
                "key-order tampering"
            )
        # Independent-review remediation, 3rd round, Finding 2: byte-
        # identity alone only proves canonical_json agrees with itself; it
        # never proves canonical_json's own recursive primitive shapes are
        # domain-honest (no float where an int is required, no extra
        # keys, a real enum value, canonical UTC spelling, ...). Re-run
        # the exact same bottom-up domain reconstruction `_row_to_verdict`
        # already applied to the row's raw columns, this time directly
        # against the reparsed JSON structure itself -- defense in depth,
        # independent of whether the row's own columns happen to already
        # be domain-honest.
        try:
            _CanonicalVerdictPayload.model_validate(reparsed_canonical, strict=True)
        except ValidationError as exc:
            raise AdmissionVerdictConflictError(
                f"trigger_key {trigger_key!r}: admission_verdicts.canonical_json's own reparsed "
                f"content failed exact storage-class/domain reconstruction: {exc}"
            ) from exc
        if recomputed_verdict_hash != verdict.verdict_hash:
            raise AdmissionVerdictConflictError(
                f"trigger_key {trigger_key!r}: admission_verdicts.verdict_hash "
                f"{verdict.verdict_hash!r} disagrees with the hash freshly recomputed from "
                f"canonical_json ({recomputed_verdict_hash!r}) -- possible tampering"
            )
        expected_verdict_id = build_admission_verdict_id(trigger_key)
        if verdict.verdict_id != expected_verdict_id:
            raise AdmissionVerdictConflictError(
                f"trigger_key {trigger_key!r}: admission_verdicts.verdict_id "
                f"{verdict.verdict_id!r} disagrees with the deterministic id recomputed from "
                "trigger_key alone "
                f"({expected_verdict_id!r}) -- possible identity/basis corruption"
            )

        # (5a): market_context_bar_identity -- a differently-valued
        # source_bar for the same trigger_key is a conflicting retry.
        if verdict.market_context_bar_identity != market_context_bar_identity:
            raise AdmissionVerdictConflictError(
                f"trigger_key {trigger_key!r}: replay supplied a source_bar whose identity "
                f"{market_context_bar_identity!r} disagrees with the persisted verdict's own "
                f"{verdict.market_context_bar_identity!r} -- a conflicting retry, never silently "
                "replayed against the wrong bar"
            )

        # (5b): entry_reservation_expires_at -- only bound at admission
        # time (never part of the signal envelope), so only checkable
        # here, against the real persisted entry_reservations row.
        if verdict.outcome == "ADMITTED":
            reservation_row = conn.execute(
                "SELECT expires_at FROM entry_reservations WHERE entry_reservation_id = ?",
                (verdict.entry_reservation_id,),
            ).fetchone()
            if reservation_row is None:
                raise RiskContextServicePersistenceInvariantError(
                    f"admission_verdicts row for trigger_key {trigger_key!r} references "
                    f"entry_reservation_id {verdict.entry_reservation_id!r} but no such "
                    "entry_reservations row could be read back"
                )
            persisted_expires_at = datetime.fromisoformat(reservation_row["expires_at"])
            if persisted_expires_at != entry_reservation_expires_at:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: replay supplied entry_reservation_expires_at "
                    f"{entry_reservation_expires_at!r}, disagreeing with the persisted "
                    f"entry_reservations row's own {persisted_expires_at!r} -- a conflicting "
                    "retry, never silently resolved to the first decision's reservation window"
                )

        # (5c): the ATR/market evidence authority's own answer -- Finding
        # 4 removed the caller-supplied atr parameter a conflicting retry
        # used to be provable with; a changed authoritative answer is the
        # replacement proof. Only checked when the original decision ever
        # reached ATR acquisition at all (a verdict rejected by an earlier
        # guard has no companion row -- verdict.atr_stable_evidence_identity
        # is None -- and never needs one to replay honestly).
        #
        # Independent-review remediation (3rd round), Finding 3: this
        # compares the *stable* identity (`core.identity.
        # build_atr_evidence_stable_identity`'s output -- symbol/
        # timeframe/decision_time/bar/period/value/scale/source identity/
        # version, deliberately excluding `acquired_at`), never the full,
        # `acquired_at`-inclusive `evidence_identity`. A real reacquisition
        # of economically unchanged evidence always has a new, real
        # `acquired_at` -- comparing the full identity here would falsely
        # flag every such legitimate reacquisition as a conflicting retry.
        # Only a genuine change to the economics/source/bar/period changes
        # the stable identity, which is the only thing that should ever
        # conflict a replay.
        if verdict.atr_stable_evidence_identity is not None:
            raw_atr_evidence = AtrEvidenceAdapter(self._atr_provider).acquire(
                symbol=signal.symbol,
                timeframe=signal.timeframe,
                decision_time=signal.decision_time,
                bar_identity=market_context_bar_identity,
                atr_period=atr_period,
            )
            fresh_atr_evidence = require_atr_evidence_authoritative(
                raw_atr_evidence,
                symbol=signal.symbol,
                timeframe=signal.timeframe,
                decision_time=signal.decision_time,
                bar_identity=market_context_bar_identity,
                atr_period=atr_period,
                evaluated_at=evaluated_at,
            )
            if fresh_atr_evidence.stable_identity != verdict.atr_stable_evidence_identity:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: the ATR/market evidence authority's freshly "
                    f"acquired stable_identity {fresh_atr_evidence.stable_identity!r} disagrees "
                    f"with the persisted verdict's own {verdict.atr_stable_evidence_identity!r} "
                    "-- a conflicting retry proven by changed economics/source ATR provider "
                    "evidence (acquired_at alone is never a conflict)"
                )

            # Independent-review remediation, 5th round, Finding 2:
            # stable-identity agreement alone only proves this replay's
            # freshly reacquired *economics* are unchanged; it says
            # nothing about whether the persisted acquisition-inclusive
            # atr_evidence_identity is itself internally provable, since
            # acquired_at is never separately reconstructible from
            # stable_identity alone (two disjoint SHA-256 hashes over
            # different content -- one excludes acquired_at, the other
            # requires it). Recompute the full atr_evidence_v1 identity
            # from this same freshly reconstructed economic/provenance
            # content, combined with the row's own persisted
            # atr_evidence_acquired_at (never the fresh reacquisition's
            # own, different acquired_at), and require it agrees exactly
            # with the persisted atr_evidence_identity. A row whose
            # acquired_at was forged -- even while remaining within the
            # freshness bound and staying self-consistent with
            # canonical_json/verdict_hash -- can never satisfy this,
            # because the economics are independently proven unchanged
            # above and acquired_at is part of the hashed content.
            expected_full_atr_identity = build_atr_evidence_identity(
                symbol=fresh_atr_evidence.symbol,
                timeframe=fresh_atr_evidence.timeframe,
                decision_time=fresh_atr_evidence.decision_time,
                bar_identity=fresh_atr_evidence.bar_identity,
                atr_period=fresh_atr_evidence.atr_period,
                atr_value=fresh_atr_evidence.atr_value,
                atr_scale=fresh_atr_evidence.atr_scale,
                source_identity=fresh_atr_evidence.source_identity,
                source_version=fresh_atr_evidence.source_version,
                acquired_at=verdict.atr_evidence_acquired_at,
            )
            if expected_full_atr_identity != verdict.atr_evidence_identity:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: persisted atr_evidence_identity "
                    f"{verdict.atr_evidence_identity!r} is not internally provable from the "
                    "freshly reconstructed ATR economics combined with this row's own "
                    f"persisted atr_evidence_acquired_at {verdict.atr_evidence_acquired_at!r} "
                    "-- possible acquired_at tampering"
                )

        # (5d): control_epoch_id/liquidation_batch_id -- independent-review
        # remediation, 6th round, Finding 2. `_CanonicalVerdictPayload.
        # _validate_domain` (run above, both against this row's raw columns
        # in `_row_to_verdict` and against canonical_json's reparsed
        # content) already proves presence/absence is bound to the
        # deterministic failing guard, but a forged pair could still name
        # real-shaped IDs that reference no real row, or a batch minted for
        # a *different* epoch. Verify both referenced rows actually exist
        # and the batch's own control_epoch_id agrees with the verdict's.
        if verdict.control_epoch_id is not None:
            epoch_row = conn.execute(
                "SELECT control_type, activated_at FROM control_epochs "
                "WHERE control_epoch_id = ?",
                (verdict.control_epoch_id,),
            ).fetchone()
            if epoch_row is None:
                raise RiskContextServicePersistenceInvariantError(
                    f"admission_verdicts row for trigger_key {trigger_key!r} references "
                    f"control_epoch_id {verdict.control_epoch_id!r} but no such control_epochs "
                    "row could be read back"
                )
            failing_guard = verdict.guard_findings[-1].guard
            expected_control_type = _CAPITAL_CONTROL_TYPE_BY_GUARD[failing_guard]
            if epoch_row["control_type"] != expected_control_type:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: control_epochs row "
                    f"{verdict.control_epoch_id!r} has control_type {epoch_row['control_type']!r}, "
                    f"disagreeing with failing guard {failing_guard!r}'s expected "
                    f"{expected_control_type!r} -- a conflicting or substituted epoch"
                )

            # Independent-review remediation, 8th round, Finding 2: (5d)'s
            # existence/type/linkage checks above, and (5e) below's
            # causation-evidence content match, can both be satisfied by a
            # genuinely real, internally-consistent epoch+batch pair that
            # was minted for a wholly different moment -- if that pair's
            # own causation_evidence row is separately overwritten (post-
            # mint) to copy this verdict's own account/exposure identities
            # and evaluated_at. Neither prior check ever reads the
            # epoch's own `activated_at` column against anything. Bind it
            # here, exactly: production always mints with
            # `activated_at=evaluated_at` (see `_reject_via_daily_loss`/
            # `_reject_via_drawdown`'s own real callers), so a genuine
            # epoch's `activated_at` always agrees with this verdict's own
            # `evaluated_at` -- and recompute the deterministic
            # control_epoch_id from (expected_control_type, evaluated_at)
            # via the same identity builder the mint path itself uses, so
            # a same-activated_at-but-wrong-identity forgery is caught
            # too.
            expected_activated_at = verdict.evaluated_at.isoformat()
            if epoch_row["activated_at"] != expected_activated_at:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: control_epochs row "
                    f"{verdict.control_epoch_id!r} has activated_at "
                    f"{epoch_row['activated_at']!r}, disagreeing with this verdict's own "
                    f"evaluated_at {expected_activated_at!r} -- a control epoch minted at a "
                    "different moment can never be this verdict's own causally-bound epoch"
                )
            expected_control_epoch_id = build_control_epoch_id(
                expected_control_type, verdict.evaluated_at
            )
            if expected_control_epoch_id != verdict.control_epoch_id:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: persisted control_epoch_id "
                    f"{verdict.control_epoch_id!r} does not match the deterministic id "
                    f"{expected_control_epoch_id!r} recomputed from the expected control_type "
                    f"{expected_control_type!r} and this verdict's own evaluated_at "
                    f"{expected_activated_at!r} -- possible identity forgery"
                )
        if verdict.liquidation_batch_id is not None:
            batch_row = conn.execute(
                "SELECT control_epoch_id FROM liquidation_batches WHERE liquidation_batch_id = ?",
                (verdict.liquidation_batch_id,),
            ).fetchone()
            if batch_row is None:
                raise RiskContextServicePersistenceInvariantError(
                    f"admission_verdicts row for trigger_key {trigger_key!r} references "
                    f"liquidation_batch_id {verdict.liquidation_batch_id!r} but no such "
                    "liquidation_batches row could be read back"
                )
            if batch_row["control_epoch_id"] != verdict.control_epoch_id:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: liquidation_batches row "
                    f"{verdict.liquidation_batch_id!r} belongs to control_epoch_id "
                    f"{batch_row['control_epoch_id']!r}, disagreeing with the verdict's own "
                    f"{verdict.control_epoch_id!r} -- a conflicting or substituted batch"
                )
            # `verdict.control_epoch_id` is already proven, above, to be
            # the deterministic id for (expected_control_type, evaluated_
            # at) -- recomputing the batch id from it the same way the
            # mint path itself does catches a batch forged to a
            # non-deterministic id even while genuinely belonging (per
            # the `batch_row` check above) to this exact control_epoch_id.
            expected_liquidation_batch_id = build_liquidation_batch_id(verdict.control_epoch_id)
            if expected_liquidation_batch_id != verdict.liquidation_batch_id:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: persisted liquidation_batch_id "
                    f"{verdict.liquidation_batch_id!r} does not match the deterministic id "
                    f"{expected_liquidation_batch_id!r} recomputed from control_epoch_id "
                    f"{verdict.control_epoch_id!r} -- possible identity forgery"
                )

        # (5e): control_epoch_causation_evidence -- independent-review
        # remediation, 7th round, Finding 3. (5d) above only proves the
        # named control_epoch_id/liquidation_batch_id exist, agree on
        # control_type, and are linked to each other -- it never proves
        # *this* epoch/batch pair was actually caused by *this* verdict's
        # own evaluation. A forged row can name a real, internally-
        # consistent, type-matching epoch+batch pair minted for a wholly
        # unrelated daily-loss/drawdown breach (a different account
        # snapshot, a different moment) and pass every (5d) check. Neither
        # `control_epochs` nor `triggers` carries a direct FK back to this
        # admission_verdicts row, so causation is instead proven via the
        # deterministic evidence `Phase7DCapitalControlStore._mint_control_
        # epoch` already binds, atomically, into `control_epoch_causation_
        # evidence` at mint time: the exact `account_snapshot_identity`/
        # `exposure_ledger_snapshot_identity`/`evaluated_at` of the
        # composed evidence bundle that justified the mint (`_prepare_
        # daily_loss_breach_evidence`/`_prepare_drawdown_breach_evidence`
        # both embed the same three keys). Requiring these agree exactly
        # with this same verdict's own persisted values is what makes a
        # same-type, internally-consistent but causally-unrelated
        # substitution detectable: an unrelated breach was acquired from a
        # different broker read (a different account_snapshot_identity)
        # and, since `control_epochs` enforces `UNIQUE(control_type,
        # activated_at)` and `activated_at` is always this exact
        # `evaluated_at`, a genuinely different mint always has a
        # different `evaluated_at` too.
        if verdict.control_epoch_id is not None:
            causation_row = conn.execute(
                "SELECT evidence_json, evidence_hash FROM control_epoch_causation_evidence "
                "WHERE control_epoch_id = ?",
                (verdict.control_epoch_id,),
            ).fetchone()
            if causation_row is None:
                raise RiskContextServicePersistenceInvariantError(
                    f"admission_verdicts row for trigger_key {trigger_key!r} references "
                    f"control_epoch_id {verdict.control_epoch_id!r} but no matching "
                    "control_epoch_causation_evidence row could be read back -- Phase 7D's own "
                    "atomic co-creation invariant is violated"
                )
            try:
                causation_evidence = json.loads(
                    causation_row["evidence_json"], object_pairs_hook=_reject_duplicate_keys
                )
            except ValueError as exc:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: control_epoch_causation_evidence row for "
                    f"control_epoch_id {verdict.control_epoch_id!r} does not parse as "
                    f"duplicate-key-free canonical JSON: {exc}"
                ) from exc
            if (
                not isinstance(causation_evidence, dict)
                or _canonical_json(causation_evidence) != causation_row["evidence_json"]
            ):
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: control_epoch_causation_evidence row for "
                    f"control_epoch_id {verdict.control_epoch_id!r} is not a byte-identical "
                    "canonical JSON object"
                )
            recomputed_evidence_hash = hashlib.sha256(
                causation_row["evidence_json"].encode("utf-8")
            ).hexdigest()
            if recomputed_evidence_hash != causation_row["evidence_hash"]:
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: control_epoch_causation_evidence row for "
                    f"control_epoch_id {verdict.control_epoch_id!r} recomputed evidence_hash "
                    f"{recomputed_evidence_hash!r} disagrees with the persisted "
                    f"{causation_row['evidence_hash']!r}"
                )
            causation_account_identity = causation_evidence.get("account_snapshot_identity")
            causation_exposure_identity = causation_evidence.get(
                "exposure_ledger_snapshot_identity"
            )
            causation_evaluated_at = causation_evidence.get("evaluated_at")
            if (
                causation_account_identity != verdict.account_snapshot_identity
                or causation_exposure_identity != verdict.exposure_ledger_snapshot_identity
                or causation_evaluated_at != verdict.evaluated_at.isoformat()
            ):
                raise AdmissionVerdictConflictError(
                    f"trigger_key {trigger_key!r}: control_epoch_id "
                    f"{verdict.control_epoch_id!r}'s own causation evidence "
                    f"(account_snapshot_identity={causation_account_identity!r}, "
                    f"exposure_ledger_snapshot_identity={causation_exposure_identity!r}, "
                    f"evaluated_at={causation_evaluated_at!r}) does not match this verdict's own "
                    f"(account_snapshot_identity={verdict.account_snapshot_identity!r}, "
                    "exposure_ledger_snapshot_identity="
                    f"{verdict.exposure_ledger_snapshot_identity!r}, "
                    f"evaluated_at={verdict.evaluated_at.isoformat()!r}) -- a same-type but "
                    "causally-unrelated control epoch can never be a genuine replay's own epoch"
                )

        # Task 5A2b: an ADMITTED replay must require and independently
        # re-verify its own already-persisted executable_entry_specs row
        # (zero DML -- a plain SELECT-only bottom-up reconstruction) --
        # missing/legacy evidence, a hash/relationship mismatch, or a
        # drifted Phase 8 v1/v2 schema authority all fail closed here,
        # before this replay is ever handed back. A REJECTED verdict has
        # no spec and never checks for one.
        if verdict.outcome == "ADMITTED":
            spec = _resolve_executable_entry_protective_spec_using_connection(conn, trigger_key)
            if spec.verdict_id != verdict.verdict_id or spec.verdict_hash != verdict.verdict_hash:
                raise ExecutableEntrySpecConflictError(
                    f"executable_entry_specs row for trigger_key {trigger_key!r} references "
                    f"verdict_id/verdict_hash ({spec.verdict_id!r}, {spec.verdict_hash!r}) "
                    f"disagreeing with this replay's own verdict ({verdict.verdict_id!r}, "
                    f"{verdict.verdict_hash!r})"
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
        atr_evidence_identity,
        atr_evidence_acquired_at,
        atr_stable_evidence_identity,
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
            atr_evidence_identity=atr_evidence_identity,
            atr_evidence_acquired_at=atr_evidence_acquired_at,
            atr_stable_evidence_identity=atr_stable_evidence_identity,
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
        atr_evidence_identity: str | None,
        atr_evidence_acquired_at: datetime | None,
        atr_stable_evidence_identity: str | None,
        findings: tuple[GuardFinding, ...],
        rejection_reason: str,
        control_epoch_id: str | None,
        liquidation_batch_id: str | None,
        evaluated_at: datetime,
    ) -> AdmissionVerdict:
        quantity_scaled = floor_quantity(candidate.quantity, QUANTITY_SCALE) if candidate else 0
        notional_scaled = ceil_money(candidate.candidate_notional, MONEY_SCALE) if candidate else 0
        risk_amount_scaled = (
            ceil_money(_exact_product(candidate.quantity, candidate.stop_distance), MONEY_SCALE)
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
            atr_evidence_identity=atr_evidence_identity,
            atr_evidence_acquired_at=atr_evidence_acquired_at,
            atr_stable_evidence_identity=atr_stable_evidence_identity,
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
            atr_evidence_identity=atr_evidence_identity,
            atr_evidence_acquired_at=atr_evidence_acquired_at,
            atr_stable_evidence_identity=atr_stable_evidence_identity,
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
            evaluated_at=evaluated_at,
        )
        attempt_store._commit_attempt_using_connection(  # noqa: SLF001
            conn,
            attempt_id=attempt_id,
            outcome=outcome,
            finalization_detail_json=_canonical_json({"evaluated_at": evaluated_at.isoformat()}),
            evaluated_at=evaluated_at,
        )
