"""Read-only adapter for trigger-bound persisted strategy-signal envelope
evidence (Phase 7B Slice 12, Task 1).

Retrieves the exact evidence Slice 4's `Phase7BSignalIntakeStore` durably
wrote for one `trigger_key` — without the caller re-supplying the original
`Signal` or `Bar` — through exactly one caller-owned, zero-write SQLite
read. Task 1 proves only the first valid `PersistedSignalEnvelopeEvidence`
construction; canonical payload/hash/trigger-identity/source-bar/policy-hash
corruption coverage is Slice 12 Task 2's job.
"""

from __future__ import annotations

import re
import sqlite3
from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from tradebot.core.models import SignalAction
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit

_TIMEFRAME_TEXT_PATTERN = re.compile(
    r"^(?P<amount>\d+)(?P<unit>minute|hour):(?P<anchor>session_open|calendar)$"
)


class SignalEnvelopeAdapterError(RuntimeError):
    """Base class for persisted signal-envelope adapter failures."""


class SignalEnvelopeAdapterIntegrityError(SignalEnvelopeAdapterError):
    """Raised when trigger-bound signal-envelope evidence is missing or
    corrupt."""


def _timeframe_text(timeframe: Timeframe) -> str:
    return f"{timeframe.amount}{timeframe.unit.value}:{timeframe.anchor.value}"


def _parse_timeframe_text(text: str) -> Timeframe:
    match = _TIMEFRAME_TEXT_PATTERN.match(text)
    if match is None:
        raise SignalEnvelopeAdapterIntegrityError(
            f"timeframe {text!r} is not a valid persisted timeframe representation"
        )
    return Timeframe(
        amount=int(match.group("amount")),
        unit=TimeframeUnit(match.group("unit")),
        anchor=AnchorMode(match.group("anchor")),
    )


def _parse_utc_timestamp(field_label: str, raw_value: object) -> datetime:
    if type(raw_value) is not str:
        raise SignalEnvelopeAdapterIntegrityError(f"{field_label} must be exact text")
    try:
        parsed = datetime.fromisoformat(raw_value)
    except ValueError as exc:
        raise SignalEnvelopeAdapterIntegrityError(
            f"{field_label} {raw_value!r} could not be parsed as an ISO-8601 timestamp"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise SignalEnvelopeAdapterIntegrityError(
            f"{field_label} {raw_value!r} must be a timezone-aware UTC timestamp"
        )
    return parsed


class PersistedSignalEnvelopeEvidence(BaseModel):
    """Immutable, self-verifying strategy-signal envelope evidence bound to
    one trigger."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    trigger_key: str
    trigger_id: str
    trigger_type: Literal["strategy_signal"]
    envelope_schema_version: int
    strategy_id: str
    symbol: str
    action: SignalAction
    decision_time: datetime
    timeframe: Timeframe
    source_bar_identity: str
    payload_json: str
    payload_hash: str
    policy_hash: str
    economic_expiry_at: datetime
    trigger_created_at: datetime
    recorded_at: datetime

    @model_validator(mode="after")
    def _verify_evidence(self) -> PersistedSignalEnvelopeEvidence:
        for field_name, value in (
            ("decision_time", self.decision_time),
            ("economic_expiry_at", self.economic_expiry_at),
            ("trigger_created_at", self.trigger_created_at),
            ("recorded_at", self.recorded_at),
        ):
            if value.tzinfo is None or value.utcoffset() != timedelta(0):
                raise ValueError(f"{field_name} must be timezone-aware UTC")
        if self.economic_expiry_at <= self.decision_time:
            raise ValueError("economic_expiry_at must be strictly after decision_time")
        if _parse_timeframe_text(_timeframe_text(self.timeframe)) != self.timeframe:
            raise ValueError("timeframe must round-trip through its canonical flat representation")
        return self


class SignalEnvelopeAdapter:
    """Retrieve one verified persisted strategy-signal envelope using one
    caller-owned read. Never opens, closes, commits, or rolls back the
    caller connection."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def get_for_trigger(self, trigger_key: str) -> PersistedSignalEnvelopeEvidence:
        """Return the exact strategy-signal envelope captured for one
        trigger."""
        if type(trigger_key) is not str or not trigger_key.strip():
            raise SignalEnvelopeAdapterIntegrityError("trigger_key must be exact nonempty text")

        try:
            cursor = self._conn.execute(
                "SELECT t.trigger_key AS trigger_key, t.trigger_id AS trigger_id, "
                "t.trigger_type AS trigger_type, t.created_at AS trigger_created_at, "
                "e.trigger_key AS envelope_trigger_key, "
                "e.schema_version AS envelope_schema_version, "
                "e.strategy_id AS strategy_id, e.symbol AS symbol, e.action AS action, "
                "e.decision_time AS decision_time, e.timeframe AS timeframe_text, "
                "e.source_bar_identity AS source_bar_identity, "
                "e.payload_json AS payload_json, e.payload_hash AS payload_hash, "
                "e.policy_hash AS policy_hash, "
                "e.economic_expiry_at AS economic_expiry_at, e.recorded_at AS recorded_at "
                "FROM triggers AS t "
                "LEFT JOIN trigger_signal_envelopes AS e ON e.trigger_key = t.trigger_key "
                "WHERE t.trigger_key = ?",
                (trigger_key,),
            )
            try:
                columns = tuple(description[0] for description in cursor.description)
                raw_row = cursor.fetchone()
            finally:
                cursor.close()
        except sqlite3.Error as exc:
            raise SignalEnvelopeAdapterIntegrityError(
                "persisted signal-envelope SQLite read failed"
            ) from exc

        if raw_row is None:
            raise SignalEnvelopeAdapterIntegrityError("missing persisted trigger evidence")
        row = dict(zip(columns, raw_row, strict=True))
        return self._validate_row(row)

    @staticmethod
    def _require_text(row: dict[str, object], field: str) -> str:
        value = row[field]
        if type(value) is not str or not value.strip():
            raise SignalEnvelopeAdapterIntegrityError(f"{field} must be exact nonempty text")
        return value

    @staticmethod
    def _require_int(row: dict[str, object], field: str) -> int:
        value = row[field]
        if type(value) is not int:
            raise SignalEnvelopeAdapterIntegrityError(f"{field} must be exact integer")
        return value

    @classmethod
    def _validate_row(cls, row: dict[str, object]) -> PersistedSignalEnvelopeEvidence:
        if row["trigger_type"] != "strategy_signal":
            raise SignalEnvelopeAdapterIntegrityError(
                "persisted trigger must have strategy_signal trigger type"
            )
        if row["envelope_trigger_key"] is None:
            raise SignalEnvelopeAdapterIntegrityError("missing strategy-signal envelope evidence")

        trigger_key = cls._require_text(row, "trigger_key")
        trigger_id = cls._require_text(row, "trigger_id")
        strategy_id = cls._require_text(row, "strategy_id")
        symbol = cls._require_text(row, "symbol")
        action_text = cls._require_text(row, "action")
        timeframe_text = cls._require_text(row, "timeframe_text")
        source_bar_identity = cls._require_text(row, "source_bar_identity")
        payload_json = cls._require_text(row, "payload_json")
        payload_hash = cls._require_text(row, "payload_hash")
        policy_hash = cls._require_text(row, "policy_hash")
        envelope_schema_version = cls._require_int(row, "envelope_schema_version")

        try:
            action = SignalAction(action_text)
        except ValueError as exc:
            raise SignalEnvelopeAdapterIntegrityError(
                f"action {action_text!r} is not a supported SignalAction"
            ) from exc

        timeframe = _parse_timeframe_text(timeframe_text)
        if _timeframe_text(timeframe) != timeframe_text:
            raise SignalEnvelopeAdapterIntegrityError(
                "persisted timeframe does not round-trip to its canonical flat representation"
            )

        decision_time = _parse_utc_timestamp("decision_time", row["decision_time"])
        trigger_created_at = _parse_utc_timestamp("trigger_created_at", row["trigger_created_at"])
        economic_expiry_at = _parse_utc_timestamp("economic_expiry_at", row["economic_expiry_at"])
        recorded_at = _parse_utc_timestamp("recorded_at", row["recorded_at"])

        try:
            return PersistedSignalEnvelopeEvidence(
                trigger_key=trigger_key,
                trigger_id=trigger_id,
                trigger_type="strategy_signal",
                envelope_schema_version=envelope_schema_version,
                strategy_id=strategy_id,
                symbol=symbol,
                action=action,
                decision_time=decision_time,
                timeframe=timeframe,
                source_bar_identity=source_bar_identity,
                payload_json=payload_json,
                payload_hash=payload_hash,
                policy_hash=policy_hash,
                economic_expiry_at=economic_expiry_at,
                trigger_created_at=trigger_created_at,
                recorded_at=recorded_at,
            )
        except ValidationError as exc:
            raise SignalEnvelopeAdapterIntegrityError(
                f"corrupt persisted signal-envelope evidence: {exc}"
            ) from exc
