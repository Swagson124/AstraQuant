"""Read-only adapter for trigger-bound persisted risk-policy evidence."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from tradebot.core.config import RiskConfig
from tradebot.risk.policy_authority import (
    CanonicalRiskPolicy,
    PolicyVerificationError,
    verify_persisted_policy,
)


class RiskPolicyAdapterError(RuntimeError):
    """Base class for persisted risk-policy adapter failures."""


class RiskPolicyAdapterIntegrityError(RiskPolicyAdapterError):
    """Raised when trigger-bound policy evidence is missing or corrupt."""


class PersistedRiskPolicyEvidence(BaseModel):
    """Immutable, self-verifying policy evidence bound to one trigger."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    trigger_key: str
    policy_hash: str
    schema_version: int
    evaluator_version: int
    risk_config: RiskConfig
    canonical_policy_json: str
    first_recorded_at: datetime

    @model_validator(mode="after")
    def _verify_evidence(self) -> PersistedRiskPolicyEvidence:
        canonical = verify_persisted_policy(
            self.canonical_policy_json,
            self.policy_hash,
            schema_version=self.schema_version,
            evaluator_version=self.evaluator_version,
        )
        if type(self.risk_config) is not RiskConfig or self.risk_config != canonical.risk_config:
            raise ValueError("risk_config disagrees with canonical persisted content")
        if self.first_recorded_at.tzinfo is None or self.first_recorded_at.utcoffset() != timedelta(
            0
        ):
            raise ValueError("first_recorded_at must be timezone-aware UTC")
        return self


class RiskPolicyAdapter:
    """Retrieve one verified persisted policy using one caller-owned read."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def get_for_trigger(self, trigger_key: str) -> PersistedRiskPolicyEvidence:
        """Return the exact policy captured for one strategy-signal trigger."""
        if type(trigger_key) is not str or not trigger_key.strip():
            raise RiskPolicyAdapterIntegrityError("trigger_key must be exact nonempty text")

        try:
            cursor = self._conn.execute(
                "SELECT t.trigger_key AS trigger_key, t.trigger_type AS trigger_type, "
                "e.trigger_key AS envelope_trigger_key, e.policy_hash AS envelope_policy_hash, "
                "p.policy_hash AS snapshot_policy_hash, "
                "p.schema_version AS policy_schema_version, "
                "p.canonical_policy_json AS canonical_policy_json, "
                "p.evaluator_version AS evaluator_version, "
                "p.first_recorded_at AS first_recorded_at "
                "FROM triggers AS t "
                "LEFT JOIN trigger_signal_envelopes AS e ON e.trigger_key = t.trigger_key "
                "LEFT JOIN risk_policy_snapshots AS p ON p.policy_hash = e.policy_hash "
                "WHERE t.trigger_key = ?",
                (trigger_key,),
            )
            try:
                columns = tuple(description[0] for description in cursor.description)
                raw_row = cursor.fetchone()
            finally:
                cursor.close()
        except sqlite3.Error as exc:
            raise RiskPolicyAdapterIntegrityError("persisted policy SQLite read failed") from exc
        if raw_row is None:
            raise RiskPolicyAdapterIntegrityError("missing persisted trigger evidence")
        row = dict(zip(columns, raw_row, strict=True))
        return self._validate_row(row, trigger_key)

    @staticmethod
    def _require_text(row: dict[str, object], field: str) -> str:
        value = row[field]
        if type(value) is not str or not value.strip():
            raise RiskPolicyAdapterIntegrityError(f"{field} must be exact nonempty text")
        return value

    @classmethod
    def _validate_row(
        cls, row: dict[str, object], requested_trigger_key: str
    ) -> PersistedRiskPolicyEvidence:
        if row["trigger_key"] != requested_trigger_key:
            raise RiskPolicyAdapterIntegrityError("trigger identity disagrees with requested key")
        if row["trigger_type"] != "strategy_signal":
            raise RiskPolicyAdapterIntegrityError(
                "persisted trigger must have strategy_signal trigger type"
            )
        if row["envelope_trigger_key"] is None:
            raise RiskPolicyAdapterIntegrityError("missing strategy-signal envelope evidence")
        if row["snapshot_policy_hash"] is None:
            raise RiskPolicyAdapterIntegrityError("missing persisted risk-policy snapshot")

        envelope_hash = cls._require_text(row, "envelope_policy_hash")
        snapshot_hash = cls._require_text(row, "snapshot_policy_hash")
        if not envelope_hash == snapshot_hash:
            raise RiskPolicyAdapterIntegrityError("envelope and snapshot policy hashes disagree")
        first_recorded_text = cls._require_text(row, "first_recorded_at")
        try:
            first_recorded_at = datetime.fromisoformat(first_recorded_text)
        except ValueError as exc:
            raise RiskPolicyAdapterIntegrityError(
                "first_recorded_at must be a valid timezone-aware UTC timestamp"
            ) from exc
        if first_recorded_at.tzinfo is None or first_recorded_at.utcoffset() != timedelta(0):
            raise RiskPolicyAdapterIntegrityError(
                "first_recorded_at must be a timezone-aware UTC timestamp"
            )

        try:
            canonical: CanonicalRiskPolicy = verify_persisted_policy(
                row["canonical_policy_json"],
                snapshot_hash,
                schema_version=row["policy_schema_version"],
                evaluator_version=row["evaluator_version"],
            )
            return PersistedRiskPolicyEvidence(
                trigger_key=requested_trigger_key,
                policy_hash=snapshot_hash,
                schema_version=canonical.schema_version,
                evaluator_version=canonical.evaluator_version,
                risk_config=canonical.risk_config,
                canonical_policy_json=canonical.canonical_policy_json,
                first_recorded_at=first_recorded_at,
            )
        except (PolicyVerificationError, ValidationError, TypeError, ValueError) as exc:
            raise RiskPolicyAdapterIntegrityError(
                f"corrupt persisted risk-policy evidence: {exc}"
            ) from exc
