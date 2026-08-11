"""Phase7BAttemptStore: Slice 2's persistence layer and T0-T3
risk-evaluation-attempt lifecycle, over Slice 1's production schema
(phase7b_schema.py's risk_evaluation_attempts/risk_evaluation_evidence).

AttemptRepository and EvidenceRepository are thin — every method takes an
explicit `conn` and performs exactly one SQL operation's worth of work,
never opening a transaction of its own. Phase7BAttemptStore is the public
API: each method wraps one Phase7BUnitOfWork transaction around both
repositories, so a caller is never able to split one logical operation
(e.g. inserting evidence and transitioning the attempt to
EXTERNAL_EVIDENCE_COMPLETE, which trg_completion_requires_evidence
requires to happen atomically) across two connections or two commits.

Where a caller-visible invariant is already enforced by an approved
Slice 1 trigger, this module still validates it in Python first (mirroring
execution/admission/store.py's established pattern: check, raise a clear
domain exception, only then write) so failures are attributable and typed
rather than a raw sqlite3.IntegrityError — the trigger itself is never
bypassed or weakened; it remains defense-in-depth for exactly the cases
this module does not (or, for the flagged EXTERNAL_EVIDENCE_COMPLETE ->
ABANDONED case, cannot) pre-validate.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime

from tradebot.execution.admission.phase7b_models import (
    AcquisitionEvidenceInput,
    AcquisitionResult,
    AttemptBlockedByHoldError,
    AttemptNotFoundError,
    AttemptOutcome,
    AttemptOwnershipMismatchError,
    AttemptPersistenceInvariantError,
    AttemptRecord,
    AttemptState,
    EvidenceConflictError,
    EvidenceRecord,
    FinalizationConflictError,
    InvalidAttemptTransitionError,
)
from tradebot.execution.admission.phase7b_schema import new_id, now_epoch_us
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork

_TERMINAL_STATES = frozenset({AttemptState.COMMITTED, AttemptState.FAILED, AttemptState.ABANDONED})

# trg_attempt_insert_blocked_by_hold's exact RAISE(ABORT, ...) message
# (phase7b_schema.TRIGGER_DDL) — matched here to distinguish "blocked by an
# active hold" from any other sqlite3.IntegrityError at the same INSERT.
_HOLD_BLOCK_MESSAGE_FRAGMENT = "ACTIVE integrity hold"

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _datetime_to_epoch_us(value: datetime) -> int:
    """Same conversion `now_epoch_us()` applies to the real wall clock
    (phase7b_schema.now_epoch_us), applied instead to an explicit
    caller-supplied `evaluated_at` (Task 5D Critical 1 remediation) --
    lets T0/T1/T3's own microsecond-epoch columns agree with a trusted
    historical instant during replay."""
    delta = value - _EPOCH
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _row_to_attempt(row: sqlite3.Row) -> AttemptRecord:
    return AttemptRecord(
        attempt_id=row["attempt_id"],
        trigger_key=row["trigger_key"],
        attempt_number=row["attempt_number"],
        ownership_token=row["ownership_token"],
        state=AttemptState(row["state"]),
        acquisition_result=(
            AcquisitionResult(row["acquisition_result"])
            if row["acquisition_result"] is not None
            else None
        ),
        claimed_at=row["claimed_at"],
        lease_expires_at=row["lease_expires_at"],
        finalized_at=row["finalized_at"],
        outcome=AttemptOutcome(row["outcome"]) if row["outcome"] is not None else None,
        failure_reason=row["failure_reason"],
        counts_toward_evidence_limit=row["counts_toward_evidence_limit"],
        observed_terminal_evaluation_id=row["observed_terminal_evaluation_id"],
        provenance_verified=row["provenance_verified"],
        finalization_detail_json=row["finalization_detail_json"],
    )


def _row_to_evidence(row: sqlite3.Row) -> EvidenceRecord:
    return EvidenceRecord(
        attempt_id=row["attempt_id"],
        evidence_schema_version=row["evidence_schema_version"],
        acquisition_result=AcquisitionResult(row["acquisition_result"]),
        broker_evidence_json=row["broker_evidence_json"],
        market_context_json=row["market_context_json"],
        nested_order_evidence_json=row["nested_order_evidence_json"],
        protection_request_plan_json=row["protection_request_plan_json"],
        protection_request_plan_hash=row["protection_request_plan_hash"],
        error_detail_json=row["error_detail_json"],
        retrieval_started_at=row["retrieval_started_at"],
        retrieval_completed_at=row["retrieval_completed_at"],
        external_evidence_hash=row["external_evidence_hash"],
        policy_hash=row["policy_hash"],
        evidence_completed_at=row["evidence_completed_at"],
    )


class AttemptRepository:
    def get(self, conn: sqlite3.Connection, attempt_id: str) -> AttemptRecord | None:
        row = conn.execute(
            "SELECT * FROM risk_evaluation_attempts WHERE attempt_id = ?", (attempt_id,)
        ).fetchone()
        return _row_to_attempt(row) if row is not None else None

    def get_active_for_trigger(
        self, conn: sqlite3.Connection, trigger_key: str
    ) -> AttemptRecord | None:
        row = conn.execute(
            "SELECT * FROM risk_evaluation_attempts WHERE trigger_key = ? "
            "AND state IN ('CLAIMED', 'EXTERNAL_EVIDENCE_COMPLETE')",
            (trigger_key,),
        ).fetchone()
        return _row_to_attempt(row) if row is not None else None

    def _next_attempt_number(self, conn: sqlite3.Connection, trigger_key: str) -> int:
        row = conn.execute(
            "SELECT COALESCE(MAX(attempt_number), 0) AS n FROM risk_evaluation_attempts "
            "WHERE trigger_key = ?",
            (trigger_key,),
        ).fetchone()
        return row["n"] + 1

    def claim(
        self,
        conn: sqlite3.Connection,
        *,
        trigger_key: str,
        ownership_token: str,
        lease_duration_us: int,
        claimed_at: int | None = None,
    ) -> AttemptRecord:
        """T0. Idempotent on (trigger_key, ownership_token): a retry by the
        same claimer while its attempt is still active returns the existing
        row rather than claiming a second one. A different ownership_token
        attempting to claim while one is already active is a real conflict,
        never silently allowed (trg_attempt_insert_blocked_by_hold and
        idx_one_active_attempt_per_trigger remain defense-in-depth below).

        `claimed_at`, when supplied (Task 5D Critical 1 remediation),
        replaces the wall-clock read (`now_epoch_us()`) for this fresh
        claim's own `claimed_at`/`lease_expires_at` -- every caller that
        never supplies it keeps the exact pre-existing real-wall-clock
        behavior."""
        active = self.get_active_for_trigger(conn, trigger_key)
        if active is not None:
            if active.ownership_token == ownership_token:
                return active
            raise AttemptOwnershipMismatchError(
                f"trigger_key {trigger_key!r} already has an active attempt "
                f"{active.attempt_id!r} owned by {active.ownership_token!r}, not "
                f"{ownership_token!r}"
            )

        attempt_id = new_id("att")
        claimed_at = claimed_at if claimed_at is not None else now_epoch_us()
        try:
            conn.execute(
                "INSERT INTO risk_evaluation_attempts "
                "(attempt_id, trigger_key, attempt_number, ownership_token, state, "
                "claimed_at, lease_expires_at, counts_toward_evidence_limit) "
                "VALUES (?, ?, ?, ?, 'CLAIMED', ?, ?, 0)",
                (
                    attempt_id,
                    trigger_key,
                    self._next_attempt_number(conn, trigger_key),
                    ownership_token,
                    claimed_at,
                    claimed_at + lease_duration_us,
                ),
            )
        except sqlite3.IntegrityError as exc:
            if _HOLD_BLOCK_MESSAGE_FRAGMENT in str(exc):
                raise AttemptBlockedByHoldError(
                    f"cannot claim trigger_key {trigger_key!r}: {exc}"
                ) from exc
            raise

        claimed = self.get(conn, attempt_id)
        if claimed is None:
            raise AttemptPersistenceInvariantError(
                f"just-inserted attempt {attempt_id!r} could not be read back in the same "
                "transaction"
            )
        return claimed


class EvidenceRepository:
    def get(self, conn: sqlite3.Connection, attempt_id: str) -> EvidenceRecord | None:
        row = conn.execute(
            "SELECT * FROM risk_evaluation_evidence WHERE attempt_id = ?", (attempt_id,)
        ).fetchone()
        return _row_to_evidence(row) if row is not None else None

    def insert(
        self,
        conn: sqlite3.Connection,
        attempt_id: str,
        evidence: AcquisitionEvidenceInput,
        *,
        evidence_completed_at: int | None = None,
    ) -> EvidenceRecord:
        """`evidence_completed_at`, when supplied (Task 5D Critical 1
        remediation), replaces the wall-clock read (`now_epoch_us()`) for
        this evidence row's own completion timestamp -- every caller that
        never supplies it keeps the exact pre-existing real-wall-clock
        behavior."""
        evidence_completed_at = (
            evidence_completed_at if evidence_completed_at is not None else now_epoch_us()
        )
        conn.execute(
            "INSERT INTO risk_evaluation_evidence ("
            "attempt_id, evidence_schema_version, acquisition_result, broker_evidence_json, "
            "market_context_json, nested_order_evidence_json, protection_request_plan_json, "
            "protection_request_plan_hash, error_detail_json, retrieval_started_at, "
            "retrieval_completed_at, external_evidence_hash, policy_hash, "
            "evidence_completed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                attempt_id,
                evidence.evidence_schema_version,
                evidence.acquisition_result.value,
                evidence.broker_evidence_json,
                evidence.market_context_json,
                evidence.nested_order_evidence_json,
                evidence.protection_request_plan_json,
                evidence.protection_request_plan_hash,
                evidence.error_detail_json,
                evidence.retrieval_started_at,
                evidence.retrieval_completed_at,
                evidence.external_evidence_hash,
                evidence.policy_hash,
                evidence_completed_at,
            ),
        )
        inserted = self.get(conn, attempt_id)
        if inserted is None:
            raise AttemptPersistenceInvariantError(
                f"just-inserted evidence for attempt {attempt_id!r} could not be read back in "
                "the same transaction"
            )
        return inserted


class Phase7BAttemptStore:
    """Public API. Owns exactly one Phase7BUnitOfWork per caller-supplied
    connection; never opens or closes the connection itself."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._uow = Phase7BUnitOfWork(conn)
        self._attempts = AttemptRepository()
        self._evidence = EvidenceRepository()

    def _require_attempt(self, conn: sqlite3.Connection, attempt_id: str) -> AttemptRecord:
        attempt = self._attempts.get(conn, attempt_id)
        if attempt is None:
            raise AttemptNotFoundError(f"no risk_evaluation_attempts row for {attempt_id!r}")
        return attempt

    def claim_attempt(
        self,
        *,
        trigger_key: str,
        ownership_token: str,
        lease_duration_us: int,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        with self._uow.transaction() as conn:
            return self._claim_attempt_using_connection(
                conn,
                trigger_key=trigger_key,
                ownership_token=ownership_token,
                lease_duration_us=lease_duration_us,
                evaluated_at=evaluated_at,
            )

    def _claim_attempt_using_connection(
        self,
        conn: sqlite3.Connection,
        *,
        trigger_key: str,
        ownership_token: str,
        lease_duration_us: int,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        """Narrow internal primitive: identical to `claim_attempt`, but
        assumes `conn` already has an active, caller-owned transaction
        rather than opening its own via `Phase7BUnitOfWork.transaction()`.
        Exists so a trusted orchestrator can compose the T0 claim with
        other admission-table writes inside one retained transaction.

        `evaluated_at`, when supplied (Task 5D Critical 1 remediation), is
        the trusted event time a caller composing this primitive against
        historical-clock evidence must thread through so `claimed_at`/
        `lease_expires_at` agree with the same historical instant every
        other admission-layer evidence uses -- never the real wall clock
        the claim genuinely ran at. Omitting it preserves the exact
        pre-existing real-wall-clock behavior."""
        return self._attempts.claim(
            conn,
            trigger_key=trigger_key,
            ownership_token=ownership_token,
            lease_duration_us=lease_duration_us,
            claimed_at=_datetime_to_epoch_us(evaluated_at) if evaluated_at is not None else None,
        )

    def record_acquisition_evidence(
        self,
        *,
        attempt_id: str,
        evidence: AcquisitionEvidenceInput,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        """T1. Inserts the evidence row and transitions the attempt to
        EXTERNAL_EVIDENCE_COMPLETE atomically (trg_completion_requires_evidence
        requires the evidence row to already exist at the moment of that
        transition). A replay with identical acquisition_result and
        external_evidence_hash is a safe no-op; a replay that disagrees is
        never silently overwritten."""
        with self._uow.transaction() as conn:
            return self._record_acquisition_evidence_using_connection(
                conn, attempt_id=attempt_id, evidence=evidence, evaluated_at=evaluated_at
            )

    def _record_acquisition_evidence_using_connection(
        self,
        conn: sqlite3.Connection,
        *,
        attempt_id: str,
        evidence: AcquisitionEvidenceInput,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        """Narrow internal primitive mirroring `record_acquisition_evidence`
        — see `_claim_attempt_using_connection`'s docstring for why this
        exists and for `evaluated_at`'s meaning."""
        attempt = self._require_attempt(conn, attempt_id)

        if attempt.state == AttemptState.EXTERNAL_EVIDENCE_COMPLETE:
            existing = self._evidence.get(conn, attempt_id)
            if (
                existing is not None
                and existing.acquisition_result == evidence.acquisition_result
                and existing.external_evidence_hash == evidence.external_evidence_hash
            ):
                return attempt
            existing_result = existing.acquisition_result if existing else None
            existing_hash = existing.external_evidence_hash if existing else None
            raise EvidenceConflictError(
                f"attempt {attempt_id!r} already has evidence recorded "
                f"(acquisition_result={existing_result!r}, external_evidence_hash="
                f"{existing_hash!r}) conflicting with replayed "
                f"(acquisition_result={evidence.acquisition_result!r}, "
                f"external_evidence_hash={evidence.external_evidence_hash!r})"
            )

        if attempt.state != AttemptState.CLAIMED:
            raise InvalidAttemptTransitionError(
                f"cannot record acquisition evidence for attempt {attempt_id!r} in state "
                f"{attempt.state.value!r} — evidence may only be recorded from CLAIMED"
            )

        self._evidence.insert(
            conn,
            attempt_id,
            evidence,
            evidence_completed_at=(
                _datetime_to_epoch_us(evaluated_at) if evaluated_at is not None else None
            ),
        )
        conn.execute(
            "UPDATE risk_evaluation_attempts SET state = 'EXTERNAL_EVIDENCE_COMPLETE', "
            "acquisition_result = ?, counts_toward_evidence_limit = 1 WHERE attempt_id = ?",
            (evidence.acquisition_result.value, attempt_id),
        )
        return self._require_attempt(conn, attempt_id)

    def _finalize(
        self,
        conn: sqlite3.Connection,
        attempt: AttemptRecord,
        *,
        target_state: AttemptState,
        precondition_ok: bool,
        outcome: AttemptOutcome | None,
        failure_reason: str | None,
        finalization_detail_json: str | None,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        if attempt.state == target_state:
            if (
                attempt.outcome == outcome
                and attempt.failure_reason == failure_reason
                and attempt.finalization_detail_json == finalization_detail_json
            ):
                return attempt
            raise FinalizationConflictError(
                f"attempt {attempt.attempt_id!r} is already {target_state.value} with "
                f"outcome={attempt.outcome!r} failure_reason={attempt.failure_reason!r} "
                f"finalization_detail_json={attempt.finalization_detail_json!r}, conflicting "
                f"with replayed outcome={outcome!r} failure_reason={failure_reason!r} "
                f"finalization_detail_json={finalization_detail_json!r}"
            )
        if attempt.state in _TERMINAL_STATES:
            raise InvalidAttemptTransitionError(
                f"attempt {attempt.attempt_id!r} is already terminal ({attempt.state.value}); "
                f"cannot transition to {target_state.value}"
            )
        if not precondition_ok:
            raise InvalidAttemptTransitionError(
                f"attempt {attempt.attempt_id!r} in state {attempt.state.value} "
                f"(acquisition_result={attempt.acquisition_result!r}) does not satisfy the "
                f"precondition for transitioning to {target_state.value}"
            )

        conn.execute(
            "UPDATE risk_evaluation_attempts SET state = ?, outcome = ?, failure_reason = ?, "
            "finalized_at = ?, finalization_detail_json = ? WHERE attempt_id = ?",
            (
                target_state.value,
                outcome.value if outcome is not None else None,
                failure_reason,
                _datetime_to_epoch_us(evaluated_at) if evaluated_at is not None else now_epoch_us(),
                finalization_detail_json,
                attempt.attempt_id,
            ),
        )
        return self._require_attempt(conn, attempt.attempt_id)

    def commit_attempt(
        self,
        *,
        attempt_id: str,
        outcome: AttemptOutcome,
        finalization_detail_json: str | None = None,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        """Requires EXTERNAL_EVIDENCE_COMPLETE with acquisition_result=SUCCESS
        (the table's own CHECK constraint requires the same for COMMITTED)."""
        with self._uow.transaction() as conn:
            return self._commit_attempt_using_connection(
                conn,
                attempt_id=attempt_id,
                outcome=outcome,
                finalization_detail_json=finalization_detail_json,
                evaluated_at=evaluated_at,
            )

    def _commit_attempt_using_connection(
        self,
        conn: sqlite3.Connection,
        *,
        attempt_id: str,
        outcome: AttemptOutcome,
        finalization_detail_json: str | None = None,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        """Narrow internal primitive mirroring `commit_attempt` — see
        `_claim_attempt_using_connection`'s docstring for why this exists
        (T3 finalization for a trusted orchestrator's retained transaction)
        and for `evaluated_at`'s meaning."""
        attempt = self._require_attempt(conn, attempt_id)
        precondition_ok = (
            attempt.state == AttemptState.EXTERNAL_EVIDENCE_COMPLETE
            and attempt.acquisition_result == AcquisitionResult.SUCCESS
        )
        return self._finalize(
            conn,
            attempt,
            target_state=AttemptState.COMMITTED,
            precondition_ok=precondition_ok,
            outcome=outcome,
            failure_reason=None,
            finalization_detail_json=finalization_detail_json,
            evaluated_at=evaluated_at,
        )

    def fail_attempt(
        self,
        *,
        attempt_id: str,
        failure_reason: str,
        outcome: AttemptOutcome | None = None,
        finalization_detail_json: str | None = None,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        """Requires EXTERNAL_EVIDENCE_COMPLETE, any acquisition_result — an
        unsuccessful acquisition still reaches EXTERNAL_EVIDENCE_COMPLETE
        before being finalized as FAILED (architecture doc, T0-T3 lifecycle)."""
        with self._uow.transaction() as conn:
            return self._fail_attempt_using_connection(
                conn,
                attempt_id=attempt_id,
                failure_reason=failure_reason,
                outcome=outcome,
                finalization_detail_json=finalization_detail_json,
                evaluated_at=evaluated_at,
            )

    def _fail_attempt_using_connection(
        self,
        conn: sqlite3.Connection,
        *,
        attempt_id: str,
        failure_reason: str,
        outcome: AttemptOutcome | None = None,
        finalization_detail_json: str | None = None,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        """Narrow internal primitive mirroring `fail_attempt` — see
        `_claim_attempt_using_connection`'s docstring for why this exists
        (T3 finalization for a trusted orchestrator's retained transaction)
        and for `evaluated_at`'s meaning."""
        attempt = self._require_attempt(conn, attempt_id)
        precondition_ok = attempt.state == AttemptState.EXTERNAL_EVIDENCE_COMPLETE
        return self._finalize(
            conn,
            attempt,
            target_state=AttemptState.FAILED,
            precondition_ok=precondition_ok,
            outcome=outcome,
            failure_reason=failure_reason,
            finalization_detail_json=finalization_detail_json,
            evaluated_at=evaluated_at,
        )

    def abandon_attempt(
        self,
        *,
        attempt_id: str,
        failure_reason: str | None = None,
        finalization_detail_json: str | None = None,
        evaluated_at: datetime | None = None,
    ) -> AttemptRecord:
        """Requires CLAIMED. EXTERNAL_EVIDENCE_COMPLETE -> ABANDONED is
        described as valid by the architecture doc's prose and permitted by
        trg_attempt_state_transition's own WHEN clause, but is
        schema-unreachable: risk_evaluation_attempts' shape CHECK requires
        an ABANDONED row to have acquisition_result IS NULL, and
        trg_acquisition_result_immutable forbids ever clearing an
        already-set acquisition_result. Rejected here explicitly, with a
        clear reason, rather than left to surface as a raw
        sqlite3.IntegrityError. See phase7b_models.InvalidAttemptTransitionError."""
        with self._uow.transaction() as conn:
            attempt = self._require_attempt(conn, attempt_id)
            if attempt.state == AttemptState.EXTERNAL_EVIDENCE_COMPLETE:
                raise InvalidAttemptTransitionError(
                    f"cannot abandon attempt {attempt_id!r} from EXTERNAL_EVIDENCE_COMPLETE: "
                    "schema-unreachable given trg_acquisition_result_immutable — see "
                    "phase7b_models.InvalidAttemptTransitionError"
                )
            precondition_ok = attempt.state == AttemptState.CLAIMED
            return self._finalize(
                conn,
                attempt,
                target_state=AttemptState.ABANDONED,
                precondition_ok=precondition_ok,
                outcome=None,
                failure_reason=failure_reason,
                finalization_detail_json=finalization_detail_json,
                evaluated_at=evaluated_at,
            )

    def get_attempt(self, attempt_id: str) -> AttemptRecord | None:
        return self._attempts.get(self._uow.conn, attempt_id)

    def get_active_attempt(self, trigger_key: str) -> AttemptRecord | None:
        return self._attempts.get_active_for_trigger(self._uow.conn, trigger_key)

    def get_evidence(self, attempt_id: str) -> EvidenceRecord | None:
        return self._evidence.get(self._uow.conn, attempt_id)
