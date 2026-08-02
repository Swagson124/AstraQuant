"""Read-only SQLite adapter for currently-active control-epoch evidence
(Phase 7D).

Reads every ``control_epochs`` row not yet deactivated
(``deactivated_at IS NULL``) over one caller-owned connection and
canonicalizes it into ``risk.control_state.ControlStateEvidence`` for
``risk.control_state.evaluate_control_state``. No table is written --
this adapter mirrors ``execution.risk_policy_adapter.RiskPolicyAdapter``'s
one-read, caller-owned-connection contract exactly.

Minting a new control epoch (a daily-loss/drawdown breach or a manual
kill-switch activation) is write-side orchestration for a future slice --
see ``risk.control_state``'s own module docstring.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime

from pydantic import ValidationError

from tradebot.risk.control_state import ActiveControlEpoch, ControlStateEvidence


class ControlStateAdapterError(RuntimeError):
    """Raised when persisted control-epoch evidence cannot be read or is
    malformed."""


class ControlStateAdapter:
    """Reads every currently-active control epoch using one caller-owned
    SQLite read."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def get_active_control_state(self, *, evaluated_at: datetime) -> ControlStateEvidence:
        """Return the complete, canonical :class:`ControlStateEvidence` for
        every ``control_epochs`` row currently active."""
        try:
            cursor = self._conn.execute(
                "SELECT control_epoch_id, control_type, activated_at, activated_by "
                "FROM control_epochs WHERE deactivated_at IS NULL "
                "ORDER BY control_epoch_id"
            )
        except sqlite3.Error as exc:
            raise ControlStateAdapterError("active control_epochs SQLite read failed") from exc

        primary_error: sqlite3.Error | None = None
        columns: tuple[str, ...] = ()
        rows: tuple[dict[str, object], ...] = ()
        try:
            columns = tuple(item[0] for item in cursor.description)
            rows = tuple(dict(zip(columns, row, strict=True)) for row in cursor.fetchall())
        except sqlite3.Error as exc:
            primary_error = exc
        finally:
            try:
                cursor.close()
            except sqlite3.Error as close_exc:
                if primary_error is None:
                    primary_error = close_exc

        if primary_error is not None:
            raise ControlStateAdapterError(
                "active control_epochs SQLite read failed"
            ) from primary_error

        try:
            active_epochs = tuple(self._to_active_epoch(row) for row in rows)
            return ControlStateEvidence(evaluated_at=evaluated_at, active_epochs=active_epochs)
        except (TypeError, ValueError, ValidationError) as exc:
            raise ControlStateAdapterError(
                f"malformed persisted control-epoch evidence: {exc}"
            ) from exc

    @staticmethod
    def _to_active_epoch(row: dict[str, object]) -> ActiveControlEpoch:
        control_epoch_id = row["control_epoch_id"]
        if type(control_epoch_id) is not str:
            raise ControlStateAdapterError(
                "control_epochs.control_epoch_id must be a SQLite TEXT storage-class value, "
                f"got {control_epoch_id!r} ({type(control_epoch_id).__name__})"
            )
        control_type = row["control_type"]
        if type(control_type) is not str:
            raise ControlStateAdapterError(
                "control_epochs.control_type must be a SQLite TEXT storage-class value, "
                f"got {control_type!r} ({type(control_type).__name__})"
            )
        activated_at_text = row["activated_at"]
        if type(activated_at_text) is not str:
            raise ControlStateAdapterError(
                "control_epochs.activated_at must be a SQLite TEXT storage-class value, "
                f"got {activated_at_text!r} ({type(activated_at_text).__name__})"
            )
        try:
            activated_at = datetime.fromisoformat(activated_at_text)
        except ValueError as exc:
            raise ControlStateAdapterError(
                f"control_epochs.activated_at is not a valid ISO timestamp: {activated_at_text!r}"
            ) from exc
        activated_by = row["activated_by"]
        if activated_by is not None and type(activated_by) is not str:
            raise ControlStateAdapterError(
                "control_epochs.activated_by must be null or a SQLite TEXT storage-class "
                f"value, got {activated_by!r} ({type(activated_by).__name__})"
            )
        return ActiveControlEpoch(
            control_epoch_id=control_epoch_id,
            control_type=control_type,
            activated_at=activated_at,
            activated_by=activated_by,
        )
