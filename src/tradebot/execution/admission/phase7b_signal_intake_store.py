"""Phase7BSignalIntakeStore: Slice 4's one public operation,
record_strategy_signal() — Phase 7B Slice 4, Strategy Signal Intake and
Evidence Capture (PROJECT.md §16).

Durably records a strategy Signal's evidence — the triggers row that gives
it a generalized admission-layer identity, the trigger_signal_envelopes row
that captures the Signal/Bar evidence itself, and the risk_policy_snapshots
row that content-addresses the risk policy in force at the moment of the
signal — inside exactly one Phase7BUnitOfWork transaction. All identity and
hash values are derived only from signal/source_bar/policy_snapshot content;
there is no caller-supplied identity, hash, or database key of any kind.

Mandatory production ordering: this operation must run strictly before
AdmissionStore.t1_decision_and_initial_reservation for every strategy_signal
trigger_key. Phase 7B Slice 5 makes T1 enforce that ordering itself: T1
fails closed before any write or replay unless this operation has already
created the matching trigger and envelope. This store still rejects a bare
trigger as a persistence invariant rather than adopting or backfilling it.

A replay (an identical or near-identical call for a trigger_key that
already has both rows) never rewrites anything: every persisted column is
re-verified against freshly re-derived values, and the risk_policy_snapshots
row referenced by the *persisted* envelope is independently re-verified
against its own recomputed content — not merely trusted because a hash
column matches — so corruption of an already-written row is still caught on
replay, not just a caller-supplied content change.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from tradebot.core.identity import build_bar_identity, build_trigger_key_for_signal
from tradebot.core.models import Bar, Signal
from tradebot.core.timeframe import Timeframe
from tradebot.execution.admission.phase7b_signal_intake_models import (
    EconomicExpiryNotAfterDecisionTimeError,
    EnvelopeConflictError,
    InvalidRiskPolicySnapshotError,
    NonFiniteBarValueError,
    NonFinitePolicyValueError,
    PartialSourceBarRejectedError,
    PolicySnapshotConflictError,
    RiskPolicySnapshotInput,
    SignalBarDecisionTimeMismatchError,
    SignalBarSymbolMismatchError,
    SignalBarTimeframeMismatchError,
    SignalIntakePersistenceInvariantError,
    SignalIntakeRecord,
    TriggerConflictError,
)
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.risk.policy_authority import (
    LATEST_POLICY_CONTENT_SCHEMA_VERSION,
    InvalidRiskPolicyError,
    UnsupportedPolicyContentSchemaVersionError,
    build_canonical_policy,
    require_supported_evaluator_version,
)

_ENVELOPE_SCHEMA_VERSION = 1


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _timeframe_text(timeframe: Timeframe) -> str:
    return f"{timeframe.amount}{timeframe.unit.value}:{timeframe.anchor.value}"


def _dumps_or_raise(obj: object, error_cls: type[Exception]) -> str:
    try:
        return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (ValueError, TypeError) as exc:
        raise error_cls(f"failed to serialize {obj!r}: {exc}") from exc


def _parse_persisted_utc_timestamp(field_label: str, raw_value: str | None) -> datetime:
    """Parses a persisted TEXT timestamp (triggers.created_at,
    trigger_signal_envelopes.recorded_at, or risk_policy_snapshots.
    first_recorded_at) as timezone-aware UTC. Never lets a raw
    ValueError/TypeError escape — malformed, missing, naive, or
    non-UTC-offset persisted evidence is a persistence invariant failure,
    not a parsing error, because by the time this store reads it back, it
    was this store's own prior write (or, on replay, evidence written by a
    possibly-tampered database) — not caller input to validate ordinarily.
    """
    try:
        parsed = datetime.fromisoformat(raw_value)
    except (ValueError, TypeError) as exc:
        raise SignalIntakePersistenceInvariantError(
            f"{field_label} {raw_value!r} could not be parsed as an ISO-8601 timestamp"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise SignalIntakePersistenceInvariantError(
            f"{field_label} {raw_value!r} must be a timezone-aware UTC timestamp"
        )
    return parsed


@dataclass(frozen=True)
class _IdentityContent:
    """Every identity/hash value this operation needs that is independent
    of which policy-content schema version ultimately applies -- computed
    exactly once per call, before either the create or replay path is
    known."""

    trigger_key: str
    trigger_id: str
    timeframe_text: str
    source_bar_identity: str
    payload_json: str
    payload_hash: str


@dataclass(frozen=True)
class _CanonicalContent:
    trigger_key: str
    trigger_id: str
    timeframe_text: str
    source_bar_identity: str
    payload_json: str
    payload_hash: str
    canonical_policy_json: str
    policy_hash: str


def _validate_and_derive_identity(
    signal: Signal,
    source_bar: Bar,
    policy_snapshot: RiskPolicySnapshotInput,
    economic_expiry_at: datetime,
) -> _IdentityContent:
    """Pure computation, no I/O: validates every input and derives every
    identity/hash value this operation needs that does not depend on which
    policy-content schema version applies (plan §6.1 step 1). Which schema
    version applies is only known after the database is consulted (a new
    trigger always uses the latest version; a replay must match whichever
    version its trigger's evidence was originally persisted under) — see
    :func:`_derive_policy_content`, deliberately kept separate from this
    function so a replay of a genuinely older, still-supported
    policy-content schema version is verified against its own historical
    bytes, never forced to match the latest version's shape.
    """
    require_supported_evaluator_version(policy_snapshot.evaluator_version)
    if signal.symbol != source_bar.symbol:
        raise SignalBarSymbolMismatchError(
            f"signal.symbol {signal.symbol!r} != source_bar.symbol {source_bar.symbol!r}"
        )
    if signal.timeframe != source_bar.timeframe:
        raise SignalBarTimeframeMismatchError(
            f"signal.timeframe {signal.timeframe!r} != source_bar.timeframe "
            f"{source_bar.timeframe!r}"
        )
    if signal.decision_time != source_bar.end:
        raise SignalBarDecisionTimeMismatchError(
            f"signal.decision_time {signal.decision_time!r} != source_bar.end "
            f"{source_bar.end!r}"
        )
    if source_bar.is_partial:
        raise PartialSourceBarRejectedError(
            "source_bar.is_partial is True — a partial bar's evidence is not a stable, "
            "replay-safe fingerprint of the bar that closed"
        )
    for field_name, value in (
        ("open", source_bar.open),
        ("high", source_bar.high),
        ("low", source_bar.low),
        ("close", source_bar.close),
        ("volume", source_bar.volume),
    ):
        if not math.isfinite(value):
            raise NonFiniteBarValueError(f"source_bar.{field_name} is not finite: {value!r}")

    # Every canonical-policy-content precondition that does not depend on
    # which schema version applies is still checked here, up front — only
    # the schema-version-scoped build itself (build_canonical_policy) is
    # deferred to _derive_policy_content.
    try:
        full_policy_dump = policy_snapshot.policy.model_dump()
    except (AttributeError, TypeError) as exc:
        raise InvalidRiskPolicySnapshotError(
            "policy snapshot does not contain every canonical RiskConfig field"
        ) from exc
    for field_name, value in full_policy_dump.items():
        if isinstance(value, float) and not math.isfinite(value):
            raise NonFinitePolicyValueError(f"policy.{field_name} is not finite: {value!r}")

    if economic_expiry_at.tzinfo is None or economic_expiry_at.utcoffset() != timedelta(0):
        raise EconomicExpiryNotAfterDecisionTimeError(
            f"economic_expiry_at must be timezone-aware UTC, got {economic_expiry_at!r}"
        )
    if economic_expiry_at <= signal.decision_time:
        raise EconomicExpiryNotAfterDecisionTimeError(
            f"economic_expiry_at {economic_expiry_at!r} must be strictly after decision_time "
            f"{signal.decision_time!r}"
        )

    trigger_key = build_trigger_key_for_signal(
        signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
    )
    timeframe_text = _timeframe_text(signal.timeframe)
    source_bar_identity = build_bar_identity(source_bar)

    payload_obj = {
        "schema_version": _ENVELOPE_SCHEMA_VERSION,
        "strategy_id": signal.strategy_id,
        "symbol": signal.symbol,
        "timeframe": {
            "amount": signal.timeframe.amount,
            "unit": signal.timeframe.unit.value,
            "anchor": signal.timeframe.anchor.value,
        },
        "action": signal.action.value,
        "decision_time": signal.decision_time.isoformat(),
        "reason": signal.reason,
    }
    payload_json = _dumps_or_raise(payload_obj, SignalIntakePersistenceInvariantError)
    payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()

    return _IdentityContent(
        trigger_key=trigger_key,
        trigger_id=f"trg-id-{trigger_key}",
        timeframe_text=timeframe_text,
        source_bar_identity=source_bar_identity,
        payload_json=payload_json,
        payload_hash=payload_hash,
    )


def _derive_policy_content(
    policy_snapshot: RiskPolicySnapshotInput, *, schema_version: object
) -> tuple[str, str]:
    """Build ``(canonical_policy_json, policy_hash)`` at exactly
    ``schema_version`` -- :data:`LATEST_POLICY_CONTENT_SCHEMA_VERSION` for a
    brand-new trigger, or whichever schema version an existing trigger's
    persisted ``risk_policy_snapshots`` row already recorded, for a replay.
    Never silently substitutes the latest version for an older one still
    in :data:`~tradebot.risk.policy_authority.
    SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS` — that would make a genuinely
    historical row's replay fail to reproduce its own committed bytes.
    """
    try:
        canonical_policy = build_canonical_policy(
            policy_snapshot.policy, policy_snapshot.evaluator_version, schema_version=schema_version
        )
    except InvalidRiskPolicyError as exc:
        raise InvalidRiskPolicySnapshotError(
            "policy snapshot violates canonical RiskConfig semantics"
        ) from exc
    except UnsupportedPolicyContentSchemaVersionError as exc:
        raise PolicySnapshotConflictError(
            f"risk_policy_snapshots row references unsupported schema_version "
            f"{schema_version!r}"
        ) from exc
    return canonical_policy.canonical_policy_json, canonical_policy.policy_hash


def _row_to_record(
    trigger_row: sqlite3.Row,
    envelope_row: sqlite3.Row,
    *,
    signal: Signal,
    economic_expiry_at: datetime,
) -> SignalIntakeRecord:
    # triggers.created_at is parse-validated (timezone-aware UTC) for its
    # own sake but deliberately not exposed on the public DTO — see
    # SignalIntakeRecord's docstring.
    _parse_persisted_utc_timestamp("triggers.created_at", trigger_row["created_at"])
    return SignalIntakeRecord(
        trigger_key=envelope_row["trigger_key"],
        trigger_id=trigger_row["trigger_id"],
        trigger_type="strategy_signal",
        envelope_schema_version=envelope_row["schema_version"],
        strategy_id=envelope_row["strategy_id"],
        symbol=envelope_row["symbol"],
        action=signal.action,
        decision_time=signal.decision_time,
        timeframe=signal.timeframe,
        source_bar_identity=envelope_row["source_bar_identity"],
        payload_hash=envelope_row["payload_hash"],
        policy_hash=envelope_row["policy_hash"],
        economic_expiry_at=economic_expiry_at,
        recorded_at=_parse_persisted_utc_timestamp(
            "trigger_signal_envelopes.recorded_at", envelope_row["recorded_at"]
        ),
    )


def _create(
    conn: sqlite3.Connection,
    *,
    signal: Signal,
    policy_snapshot: RiskPolicySnapshotInput,
    economic_expiry_at: datetime,
    content: _CanonicalContent,
    now: datetime | None = None,
) -> SignalIntakeRecord:
    """`now`, when supplied (Task 5D Critical 1 remediation), replaces the
    wall-clock read (`_now_iso()`) for the freshly-created `triggers.
    created_at`/`trigger_signal_envelopes.recorded_at`/`risk_policy_
    snapshots.first_recorded_at` -- so this durable evidence agrees with
    the same trusted historical instant (RiskContextService's own
    `evaluated_at`) every other admission-layer write already uses during
    historical replay. Every existing caller that never supplies it keeps
    the exact pre-existing real-wall-clock behavior."""
    now = now.isoformat() if now is not None else _now_iso()
    existing_snapshot = conn.execute(
        "SELECT * FROM risk_policy_snapshots WHERE policy_hash = ?", (content.policy_hash,)
    ).fetchone()
    if existing_snapshot is None:
        conn.execute(
            "INSERT INTO risk_policy_snapshots "
            "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
            "first_recorded_at) VALUES (?, ?, ?, ?, ?)",
            (
                content.policy_hash,
                LATEST_POLICY_CONTENT_SCHEMA_VERSION,
                content.canonical_policy_json,
                policy_snapshot.evaluator_version,
                now,
            ),
        )
    else:
        _parse_persisted_utc_timestamp(
            "risk_policy_snapshots.first_recorded_at", existing_snapshot["first_recorded_at"]
        )
        if (
            existing_snapshot["schema_version"] != LATEST_POLICY_CONTENT_SCHEMA_VERSION
            or existing_snapshot["canonical_policy_json"] != content.canonical_policy_json
            or existing_snapshot["evaluator_version"] != policy_snapshot.evaluator_version
        ):
            raise PolicySnapshotConflictError(
                f"risk_policy_snapshots row at policy_hash {content.policy_hash!r} disagrees "
                "with freshly derived content — possible persisted-row corruption or a "
                "cryptographic collision"
            )

    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
        "control_epoch_id, liquidation_batch_id, created_at) "
        "VALUES (?, ?, 'strategy_signal', NULL, NULL, NULL, ?)",
        (content.trigger_id, content.trigger_key, now),
    )
    conn.execute(
        "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
        "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
        "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            content.trigger_key,
            _ENVELOPE_SCHEMA_VERSION,
            signal.strategy_id,
            signal.symbol,
            signal.action.value,
            signal.decision_time.isoformat(),
            content.timeframe_text,
            content.source_bar_identity,
            content.payload_json,
            content.payload_hash,
            content.policy_hash,
            economic_expiry_at.isoformat(),
            now,
        ),
    )

    trigger_row = conn.execute(
        "SELECT * FROM triggers WHERE trigger_key = ?", (content.trigger_key,)
    ).fetchone()
    envelope_row = conn.execute(
        "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?", (content.trigger_key,)
    ).fetchone()
    if trigger_row is None or envelope_row is None:
        raise SignalIntakePersistenceInvariantError(
            f"just-inserted trigger/envelope for trigger_key {content.trigger_key!r} could not "
            "be read back in the same transaction"
        )
    return _row_to_record(
        trigger_row,
        envelope_row,
        signal=signal,
        economic_expiry_at=economic_expiry_at,
    )


def _verify_replay(
    *,
    signal: Signal,
    policy_snapshot: RiskPolicySnapshotInput,
    economic_expiry_at: datetime,
    content: _CanonicalContent,
    trigger_row: sqlite3.Row,
    envelope_row: sqlite3.Row,
    snapshot_row: sqlite3.Row,
) -> SignalIntakeRecord:
    trigger_mismatches: dict[str, tuple[object, object]] = {}
    if trigger_row["trigger_id"] != content.trigger_id:
        trigger_mismatches["trigger_id"] = (trigger_row["trigger_id"], content.trigger_id)
    if trigger_row["trigger_type"] != "strategy_signal":
        trigger_mismatches["trigger_type"] = (trigger_row["trigger_type"], "strategy_signal")
    if trigger_row["source_signal_key"] is not None:
        trigger_mismatches["source_signal_key"] = (trigger_row["source_signal_key"], None)
    if trigger_row["control_epoch_id"] is not None:
        trigger_mismatches["control_epoch_id"] = (trigger_row["control_epoch_id"], None)
    if trigger_row["liquidation_batch_id"] is not None:
        trigger_mismatches["liquidation_batch_id"] = (trigger_row["liquidation_batch_id"], None)
    if trigger_mismatches:
        raise TriggerConflictError(
            f"triggers row for trigger_key {content.trigger_key!r} disagrees with the required "
            f"strategy_signal shape: {trigger_mismatches!r}"
        )
    _parse_persisted_utc_timestamp("triggers.created_at", trigger_row["created_at"])

    expected_envelope = {
        "schema_version": _ENVELOPE_SCHEMA_VERSION,
        "strategy_id": signal.strategy_id,
        "symbol": signal.symbol,
        "action": signal.action.value,
        "decision_time": signal.decision_time.isoformat(),
        "timeframe": content.timeframe_text,
        "source_bar_identity": content.source_bar_identity,
        "payload_json": content.payload_json,
        "payload_hash": content.payload_hash,
        "policy_hash": content.policy_hash,
        "economic_expiry_at": economic_expiry_at.isoformat(),
    }
    envelope_mismatches = {
        field: (envelope_row[field], expected)
        for field, expected in expected_envelope.items()
        if envelope_row[field] != expected
    }
    if envelope_mismatches:
        raise EnvelopeConflictError(
            f"trigger_signal_envelopes row for trigger_key {content.trigger_key!r} disagrees "
            f"with freshly derived values: {envelope_mismatches!r}"
        )
    _parse_persisted_utc_timestamp(
        "trigger_signal_envelopes.recorded_at", envelope_row["recorded_at"]
    )

    # snapshot_row's own schema_version already determined which schema
    # version _derive_policy_content built `content` at (see
    # record_strategy_signal) -- a persisted row at an older, still-
    # supported schema version (e.g. schema_version=1, predating
    # risk_on_symbols) is therefore compared against content rebuilt at
    # that same historical version, not silently forced to the latest.
    if snapshot_row["canonical_policy_json"] != content.canonical_policy_json:
        raise PolicySnapshotConflictError(
            f"risk_policy_snapshots row at policy_hash {envelope_row['policy_hash']!r} has "
            "canonical_policy_json disagreeing with freshly derived content — possible "
            "persisted-row corruption since it was written"
        )
    if snapshot_row["evaluator_version"] != policy_snapshot.evaluator_version:
        raise PolicySnapshotConflictError(
            f"risk_policy_snapshots row at policy_hash {envelope_row['policy_hash']!r} has "
            f"evaluator_version {snapshot_row['evaluator_version']!r}, expected "
            f"{policy_snapshot.evaluator_version!r}"
        )
    _parse_persisted_utc_timestamp(
        "risk_policy_snapshots.first_recorded_at", snapshot_row["first_recorded_at"]
    )

    return _row_to_record(
        trigger_row,
        envelope_row,
        signal=signal,
        economic_expiry_at=economic_expiry_at,
    )


class Phase7BSignalIntakeStore:
    """Public API. Owns exactly one Phase7BUnitOfWork per caller-supplied
    connection; never opens or closes the connection itself."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._uow = Phase7BUnitOfWork(conn)

    def record_strategy_signal(
        self,
        *,
        signal: Signal,
        source_bar: Bar,
        policy_snapshot: RiskPolicySnapshotInput,
        economic_expiry_at: datetime,
        now: datetime | None = None,
    ) -> SignalIntakeRecord:
        with self._uow.transaction() as conn:
            return self._record_strategy_signal_using_connection(
                conn,
                signal=signal,
                source_bar=source_bar,
                policy_snapshot=policy_snapshot,
                economic_expiry_at=economic_expiry_at,
                now=now,
            )

    @staticmethod
    def _record_strategy_signal_using_connection(
        conn: sqlite3.Connection,
        *,
        signal: Signal,
        source_bar: Bar,
        policy_snapshot: RiskPolicySnapshotInput,
        economic_expiry_at: datetime,
        now: datetime | None = None,
    ) -> SignalIntakeRecord:
        """Narrow internal primitive: identical body to
        `record_strategy_signal`, but assumes `conn` already has an active,
        caller-owned transaction rather than opening its own via
        `Phase7BUnitOfWork.transaction()`. Exists so a trusted orchestrator
        can compose signal intake with other admission-table writes inside
        one retained transaction. The public method above is the only
        caller-facing API and delegates here unchanged.

        `now`, when supplied (Task 5D Critical 1 remediation), is the
        trusted event `evaluated_at` a caller composing this primitive
        against historical-clock evidence must thread through so a freshly
        created trigger/envelope agrees with the same historical instant
        every other admission-layer evidence uses -- never the real wall
        clock intake genuinely ran at. Omitting it preserves the exact
        pre-existing real-wall-clock behavior."""
        identity = _validate_and_derive_identity(
            signal, source_bar, policy_snapshot, economic_expiry_at
        )
        trigger_row = conn.execute(
            "SELECT * FROM triggers WHERE trigger_key = ?", (identity.trigger_key,)
        ).fetchone()
        envelope_row = conn.execute(
            "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (identity.trigger_key,),
        ).fetchone()

        if trigger_row is None and envelope_row is None:
            canonical_policy_json, policy_hash = _derive_policy_content(
                policy_snapshot, schema_version=LATEST_POLICY_CONTENT_SCHEMA_VERSION
            )
            content = _CanonicalContent(
                **vars(identity),
                canonical_policy_json=canonical_policy_json,
                policy_hash=policy_hash,
            )
            return _create(
                conn,
                signal=signal,
                policy_snapshot=policy_snapshot,
                economic_expiry_at=economic_expiry_at,
                content=content,
                now=now,
            )
        if trigger_row is not None and envelope_row is not None:
            snapshot_row = conn.execute(
                "SELECT * FROM risk_policy_snapshots WHERE policy_hash = ?",
                (envelope_row["policy_hash"],),
            ).fetchone()
            if snapshot_row is None:
                raise SignalIntakePersistenceInvariantError(
                    f"trigger_signal_envelopes row for trigger_key {identity.trigger_key!r} "
                    f"references policy_hash {envelope_row['policy_hash']!r} with no "
                    "corresponding risk_policy_snapshots row"
                )
            canonical_policy_json, policy_hash = _derive_policy_content(
                policy_snapshot, schema_version=snapshot_row["schema_version"]
            )
            content = _CanonicalContent(
                **vars(identity),
                canonical_policy_json=canonical_policy_json,
                policy_hash=policy_hash,
            )
            return _verify_replay(
                signal=signal,
                policy_snapshot=policy_snapshot,
                economic_expiry_at=economic_expiry_at,
                content=content,
                trigger_row=trigger_row,
                envelope_row=envelope_row,
                snapshot_row=snapshot_row,
            )
        raise SignalIntakePersistenceInvariantError(
            f"trigger_key {identity.trigger_key!r} has a triggers row "
            f"({trigger_row is not None}) and trigger_signal_envelopes row "
            f"({envelope_row is not None}) in disagreement — PHASE_7B_ARCHITECTURE.md:117 "
            "requires atomic co-creation, and neither state is adoptable/backfillable after "
            "the fact"
        )
