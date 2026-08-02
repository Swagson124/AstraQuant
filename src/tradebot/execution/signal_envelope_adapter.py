"""Read-only adapter for trigger-bound persisted strategy-signal envelope
evidence (Phase 7B Slice 12, Tasks 1-2).

Retrieves the exact evidence Slice 4's `Phase7BSignalIntakeStore` durably
wrote for one `trigger_key` — without the caller re-supplying the original
`Signal` or `Bar` — through exactly one caller-owned, zero-write SQLite
read. Task 2 recomputes the deterministic trigger key and canonical
payload bytes/hash from the persisted evidence itself and requires exact
agreement; it does not, and cannot, recompute the source-bar hash, since
the original OHLCV bytes are not present in the envelope payload — shape
and persistence agreement are the exact honest guarantee for
`source_bar_identity`. `policy_hash` shape is verified here without
reading `risk_policy_snapshots`; Slice 11's adapter owns policy content
verification.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from tradebot.core.identity import build_trigger_key_for_signal
from tradebot.core.models import SignalAction
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit

_ENVELOPE_SCHEMA_VERSION = 1
_TIMEFRAME_TEXT_PATTERN = re.compile(
    r"^(?P<amount>\d+)(?P<unit>minute|hour):(?P<anchor>session_open|calendar)$"
)
# Comfortably below Python's default integer string-conversion digit limit
# (4300) and far above any real or reasonably foreseeable persisted
# timeframe (15/60/240 minutes today), so `int(...)` is never called on an
# attacker-controlled digit string long enough to raise a raw ValueError.
_MAX_TIMEFRAME_AMOUNT_DIGITS = 6
_MAX_TIMEFRAME_AMOUNT = 100_000
_SOURCE_BAR_IDENTITY_PATTERN = re.compile(r"^bar-[0-9a-f]{64}$")
_POLICY_HASH_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_EXPECTED_PAYLOAD_KEYS = frozenset(
    {"schema_version", "strategy_id", "symbol", "timeframe", "action", "decision_time", "reason"}
)
_EXPECTED_PAYLOAD_TIMEFRAME_KEYS = frozenset({"amount", "unit", "anchor"})


class SignalEnvelopeAdapterError(RuntimeError):
    """Base class for persisted signal-envelope adapter failures."""


class SignalEnvelopeAdapterIntegrityError(SignalEnvelopeAdapterError):
    """Raised when trigger-bound signal-envelope evidence is missing or
    corrupt."""


def _timeframe_text(timeframe: Timeframe) -> str:
    return f"{timeframe.amount}{timeframe.unit.value}:{timeframe.anchor.value}"


def _parse_timeframe_text(text: str) -> Timeframe:
    match = _TIMEFRAME_TEXT_PATTERN.fullmatch(text)
    if match is None:
        raise SignalEnvelopeAdapterIntegrityError(
            f"timeframe {text!r} is not a valid persisted timeframe representation"
        )
    amount_text = match.group("amount")
    if len(amount_text) > _MAX_TIMEFRAME_AMOUNT_DIGITS:
        raise SignalEnvelopeAdapterIntegrityError(
            f"timeframe amount {amount_text!r} exceeds the maximum supported "
            f"{_MAX_TIMEFRAME_AMOUNT_DIGITS}-digit persisted length"
        )
    amount = int(amount_text)
    if amount <= 0 or amount > _MAX_TIMEFRAME_AMOUNT:
        raise SignalEnvelopeAdapterIntegrityError(
            f"timeframe amount {amount} must be a positive integer no greater than the "
            f"maximum supported amount {_MAX_TIMEFRAME_AMOUNT}"
        )
    return Timeframe(
        amount=amount,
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
    if parsed.isoformat() != raw_value:
        raise SignalEnvelopeAdapterIntegrityError(
            f"{field_label} {raw_value!r} is not canonical ISO-8601 text"
        )
    return parsed


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    seen: dict[str, object] = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError(f"duplicate JSON key {key!r}")
        seen[key] = value
    return seen


def _reject_nonfinite_constant(constant: str) -> None:
    raise ValueError(f"payload_json contains a non-finite numeric constant: {constant}")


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
        if self.envelope_schema_version != _ENVELOPE_SCHEMA_VERSION:
            raise ValueError(f"envelope_schema_version must be exactly {_ENVELOPE_SCHEMA_VERSION}")

        timeframe_amount = getattr(self.timeframe, "amount", None)
        timeframe_unit = getattr(self.timeframe, "unit", None)
        timeframe_anchor = getattr(self.timeframe, "anchor", None)
        if (
            type(timeframe_amount) is not int
            or not isinstance(timeframe_unit, TimeframeUnit)
            or not isinstance(timeframe_anchor, AnchorMode)
        ):
            raise ValueError("timeframe must have an exact int amount and enum unit/anchor fields")
        if timeframe_amount <= 0 or timeframe_amount > _MAX_TIMEFRAME_AMOUNT:
            raise ValueError(
                f"timeframe amount must be a positive integer no greater than the maximum "
                f"supported amount {_MAX_TIMEFRAME_AMOUNT}"
            )

        timeframe_text = _timeframe_text(self.timeframe)
        match = _TIMEFRAME_TEXT_PATTERN.fullmatch(timeframe_text)
        if (
            match is None
            or int(match.group("amount")) != timeframe_amount
            or TimeframeUnit(match.group("unit")) is not timeframe_unit
            or AnchorMode(match.group("anchor")) is not timeframe_anchor
        ):
            raise ValueError(
                "timeframe must have a positive amount that round-trips through its canonical "
                "flat representation"
            )

        if _SOURCE_BAR_IDENTITY_PATTERN.fullmatch(self.source_bar_identity) is None:
            raise ValueError(
                "source_bar_identity must be canonical 'bar-' plus 64 lowercase hex characters"
            )
        if _POLICY_HASH_PATTERN.fullmatch(self.policy_hash) is None:
            raise ValueError("policy_hash must be a 64-character lowercase SHA-256 hex digest")

        expected_trigger_key = build_trigger_key_for_signal(
            self.strategy_id, self.symbol, self.action.value, self.decision_time
        )
        if self.trigger_key != expected_trigger_key:
            raise ValueError(
                "trigger_key disagrees with its recomputed strategy/symbol/action/decision_time "
                "identity"
            )
        if self.trigger_id != f"trg-id-{self.trigger_key}":
            raise ValueError("trigger_id disagrees with its expected trigger_key-derived identity")

        try:
            payload = json.loads(
                self.payload_json,
                object_pairs_hook=_reject_duplicate_keys,
                parse_constant=_reject_nonfinite_constant,
            )
        except ValueError as exc:
            raise ValueError(f"payload_json is not valid JSON: {exc}") from exc
        if not isinstance(payload, dict) or set(payload) != _EXPECTED_PAYLOAD_KEYS:
            raise ValueError(
                "payload_json must contain exactly the persisted signal-envelope fields"
            )
        if type(payload["schema_version"]) is not int or payload["schema_version"] != (
            _ENVELOPE_SCHEMA_VERSION
        ):
            raise ValueError(f"payload schema_version must be exactly {_ENVELOPE_SCHEMA_VERSION}")
        if type(payload["strategy_id"]) is not str or payload["strategy_id"] != self.strategy_id:
            raise ValueError("payload strategy_id disagrees with persisted strategy_id")
        if type(payload["symbol"]) is not str or payload["symbol"] != self.symbol:
            raise ValueError("payload symbol disagrees with persisted symbol")
        if type(payload["action"]) is not str or payload["action"] != self.action.value:
            raise ValueError("payload action disagrees with persisted action")
        if type(payload["decision_time"]) is not str or payload["decision_time"] != (
            self.decision_time.isoformat()
        ):
            raise ValueError("payload decision_time disagrees with persisted decision_time")
        if payload["reason"] is not None and type(payload["reason"]) is not str:
            raise ValueError("payload reason must be exact text or null")

        timeframe_payload = payload["timeframe"]
        if (
            not isinstance(timeframe_payload, dict)
            or set(timeframe_payload) != _EXPECTED_PAYLOAD_TIMEFRAME_KEYS
            or type(timeframe_payload["amount"]) is not int
            or timeframe_payload["amount"] != self.timeframe.amount
            or type(timeframe_payload["unit"]) is not str
            or timeframe_payload["unit"] != self.timeframe.unit.value
            or type(timeframe_payload["anchor"]) is not str
            or timeframe_payload["anchor"] != self.timeframe.anchor.value
        ):
            raise ValueError("payload timeframe disagrees with persisted timeframe")

        canonical_payload_json = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), allow_nan=False
        )
        if canonical_payload_json != self.payload_json:
            raise ValueError("payload_json is not canonical compact sorted JSON")
        recomputed_payload_hash = hashlib.sha256(self.payload_json.encode("utf-8")).hexdigest()
        if recomputed_payload_hash != self.payload_hash:
            raise ValueError("payload_hash disagrees with the recomputed SHA-256 over payload_json")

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
                "t.trigger_type AS trigger_type, t.source_signal_key AS source_signal_key, "
                "t.control_epoch_id AS control_epoch_id, "
                "t.liquidation_batch_id AS liquidation_batch_id, "
                "t.created_at AS trigger_created_at, "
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
        return self._validate_row(row, trigger_key)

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
    def _validate_row(
        cls, row: dict[str, object], requested_trigger_key: str
    ) -> PersistedSignalEnvelopeEvidence:
        if row["trigger_key"] != requested_trigger_key:
            raise SignalEnvelopeAdapterIntegrityError(
                "trigger identity disagrees with requested key"
            )
        if row["trigger_type"] != "strategy_signal":
            raise SignalEnvelopeAdapterIntegrityError(
                "persisted trigger must have strategy_signal trigger type"
            )
        for alternate_identity_field in (
            "source_signal_key",
            "control_epoch_id",
            "liquidation_batch_id",
        ):
            if row[alternate_identity_field] is not None:
                raise SignalEnvelopeAdapterIntegrityError(
                    f"strategy_signal trigger must have {alternate_identity_field} NULL"
                )
        if row["envelope_trigger_key"] is None:
            raise SignalEnvelopeAdapterIntegrityError("missing strategy-signal envelope evidence")
        if row["envelope_trigger_key"] != row["trigger_key"]:
            raise SignalEnvelopeAdapterIntegrityError(
                "joined envelope trigger key disagrees with trigger identity"
            )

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
