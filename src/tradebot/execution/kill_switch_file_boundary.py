"""The one local kill-switch file/command boundary (Phase 7D).

PROJECT.md §6: "Manual flag file/command stops all trading immediately."
This module is the exact boundary between that local file and the
`control_epochs` store (`Phase7DCapitalControlStore`) -- it never touches
a broker, and its every decision is derived only from the file's own
*content*, never its filesystem permissions/owner/mode (a caller on
Windows or a caller running as a different OS user must observe identical
semantics from identical bytes).

Content, not existence alone, is authoritative: the file must contain
exactly one canonical JSON object --

    {"command": "ACTIVATE" | "DEACTIVATE", "operator": "<nonempty text>",
     "reason": "<nonempty text>", "requested_at": "<ISO-8601 UTC>"}

`requested_at` becomes the control epoch's `activated_at`/`deactivated_at`
-- the file's own caller-supplied timestamp, never a fresh
`datetime.now()` read here, so re-reading and re-applying the identical
file after a restart always resolves to the identical epoch (exact
idempotency, matching `Phase7DCapitalControlStore.activate_kill_switch`/
`deactivate_control_epoch`'s own contract).

Fail-closed malformed-state handling means exactly what it means
throughout this codebase's other adapters (`ControlStateAdapter`,
`RiskPolicyAdapter`): a file that exists but does not parse into this
exact shape raises `KillSwitchFileMalformedError` and leaves every
persisted `control_epochs` row untouched -- it is never silently treated
as "no request" (which would fail *open*, the opposite of what a
kill-switch file exists to guarantee) and never guessed into some
best-effort partial interpretation. A caller must fix the file before this
boundary will act on it again. A missing file is not an error: it means
no local kill-switch action is currently requested, exactly as if the
file had never been created.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, ValidationError, field_validator

from tradebot.execution.admission.phase7d_capital_control_models import ControlEpochRecord
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore


class KillSwitchFileMalformedError(Exception):
    """Raised when a present kill-switch file's content does not parse
    into the exact required shape -- fail-closed: the caller must fix the
    file, and no `control_epochs` row is ever touched as a result of this
    error."""


class KillSwitchFileCommand(BaseModel):
    """One parsed, validated kill-switch file command."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    command: Literal["ACTIVATE", "DEACTIVATE"]
    operator: str
    reason: str
    requested_at: datetime

    @field_validator("operator", "reason")
    @classmethod
    def _require_nonempty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must be nonempty text")
        return value

    @field_validator("requested_at")
    @classmethod
    def _require_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("requested_at must be timezone-aware UTC")
        return value


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """`object_pairs_hook` for `json.loads`: Python's `json` module
    otherwise silently keeps only the *last* value for a duplicate JSON
    object key, which could let a hostile or corrupted kill-switch file
    smuggle a second, unreviewed value past a human skimming the file's
    first occurrence of a key. Fails closed instead."""
    seen: set[str] = set()
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError(f"duplicate JSON object key: {key!r}")
        seen.add(key)
        result[key] = value
    return result


def parse_kill_switch_file_content(text: str) -> KillSwitchFileCommand:
    """Pure parse: the file's raw text to one validated
    `KillSwitchFileCommand`. Raises `KillSwitchFileMalformedError` for
    invalid JSON, a duplicate object key, a wrong/missing field, or a
    non-UTC timestamp -- never a raw
    `json.JSONDecodeError`/`ValueError`/`ValidationError`."""
    try:
        raw = json.loads(text, object_pairs_hook=_reject_duplicate_keys)
    except ValueError as exc:
        # json.JSONDecodeError is itself a ValueError subclass, and
        # _reject_duplicate_keys above raises a plain ValueError for a
        # duplicate key -- both malformed-content cases are handled
        # identically here.
        raise KillSwitchFileMalformedError(f"kill-switch file is not valid JSON: {exc}") from exc
    if type(raw) is not dict:
        raise KillSwitchFileMalformedError(
            f"kill-switch file must contain one JSON object, got {type(raw).__name__}"
        )
    unexpected_fields = set(raw) - {"command", "operator", "reason", "requested_at"}
    if unexpected_fields:
        raise KillSwitchFileMalformedError(
            f"kill-switch file contains unexpected field(s): {sorted(unexpected_fields)!r}"
        )

    # requested_at is parsed from its ISO-8601 text form here, before
    # strict pydantic construction -- KillSwitchFileCommand's own
    # model_config(strict=True) deliberately never coerces a raw JSON
    # string into a datetime (mirroring risk.control_state.
    # ActiveControlEpoch's own precedent: every caller parses a persisted/
    # transmitted ISO timestamp itself, then passes an already-typed
    # datetime into the strict model).
    requested_at_raw = raw.get("requested_at")
    if type(requested_at_raw) is not str:
        raise KillSwitchFileMalformedError(
            f"requested_at must be an ISO-8601 text timestamp, got {requested_at_raw!r}"
        )
    try:
        requested_at = datetime.fromisoformat(requested_at_raw)
    except ValueError as exc:
        raise KillSwitchFileMalformedError(
            f"requested_at {requested_at_raw!r} could not be parsed as an ISO-8601 timestamp"
        ) from exc

    try:
        return KillSwitchFileCommand(
            command=raw.get("command"),
            operator=raw.get("operator"),
            reason=raw.get("reason"),
            requested_at=requested_at,
        )
    except ValidationError as exc:
        raise KillSwitchFileMalformedError(
            f"kill-switch file content does not match the required shape: {exc}"
        ) from exc


def read_kill_switch_file(path: Path) -> KillSwitchFileCommand | None:
    """Returns the parsed command, or `None` if `path` does not exist.
    Reads only the file's bytes/text -- never inspects its mode, owner, or
    any other permission metadata."""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    return parse_kill_switch_file_content(text)


def apply_kill_switch_file_state(
    store: Phase7DCapitalControlStore, path: Path
) -> ControlEpochRecord | None:
    """Reads `path` and applies it to `store`:

    - missing file: no-op, returns `None`.
    - `ACTIVATE`: mints (or, if already active, idempotently confirms) the
      one currently-active `kill_switch` control epoch.
    - `DEACTIVATE`: deactivates the currently-active `kill_switch` control
      epoch, if any (a no-op if none is active).

    Raises `KillSwitchFileMalformedError` fail-closed for a malformed
    file, touching no `control_epochs` row.
    """
    command = read_kill_switch_file(path)
    if command is None:
        return None

    if command.command == "ACTIVATE":
        return store.activate_kill_switch(
            activated_at=command.requested_at,
            activated_by=command.operator,
            reason=command.reason,
        )

    # DEACTIVATE: a single atomic store call that selects-and-deactivates
    # the sole active kill_switch epoch inside one transaction. Never
    # composed from a separate get_*_kill_switch_epoch() read followed by
    # a second, separately-transacted deactivate_control_epoch() call --
    # that would leave a genuine select-then-deactivate TOCTOU window for
    # a concurrent activation between the two.
    return store.deactivate_active_kill_switch(
        deactivated_at=command.requested_at,
        operator=command.operator,
        justification=command.reason,
    )
