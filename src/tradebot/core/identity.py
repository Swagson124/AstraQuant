"""Deterministic identity generation for Phase 7's admission layer.

Separate from execution/idempotency.py (Phase 4, unchanged) — that module
derives `client_order_id`, the *execution*-layer identity used to submit
one order to the broker. This module derives the *admission*-layer
identities introduced by Phase 7: `trigger_key` (the deduplication
identity for a Trigger — a Signal, a protective-stop breach, a daily-loss
breach, etc., per the Phase 7 architecture review's generalized-identity
requirement), `expected_child_spec_id` (the deterministic identity of
an OTO child's *specification*, established before the child itself has
any broker- or self-assigned identity — see the Phase 7A Step 0 empirical
spike: an OTO child's client_order_id is Alpaca-generated, not
caller-derivable, so what Phase 7 can and does derive deterministically is
the specification the eventual real child must match, not the child's own
identity), and `build_bar_identity` (the shared `bar_identity_v1`
content-identity scheme for the exact `Bar` a signal was decided against,
originally private to
execution/admission/phase7b_signal_intake_store.py and extracted here in
Phase 7B Slice 13 so any future caller holding a real `Bar` can produce
or verify the same identity without duplicating the scheme).

Pure functions only — no I/O, no SQLite, no broker calls. hashlib.sha256
is used instead of Python's built-in hash() for the same reason
execution/idempotency.py uses it: str hashing is randomized per-process
(PYTHONHASHSEED) unless disabled, which would silently break
reproducibility across a restart.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta

from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe

_DELIMITER = "|"
_HASH_HEX_LENGTH = 32  # 128 bits — collision risk is negligible at any realistic volume


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


def _require_no_delimiter(name: str, value: str) -> None:
    if not value.strip():
        raise ValueError(f"{name} must not be empty")
    if _DELIMITER in value:
        raise ValueError(f"{name} must not contain {_DELIMITER!r}, got {value!r}")


def build_trigger_key_for_signal(
    strategy_id: str, symbol: str, action: str, decision_time: datetime
) -> str:
    """Deduplication identity for a strategy_signal Trigger. Deterministic:
    the same Signal (including after a strategy fail-stop rebuild and bar
    replay, Phase 6 §13.8) always produces the same trigger_key, which is
    what lets a durable risk_decisions row be found and resumed rather
    than re-decided (Phase 7 architecture review item 4)."""
    for name, value in (("strategy_id", strategy_id), ("symbol", symbol), ("action", action)):
        _require_no_delimiter(name, value)
    _require_utc("decision_time", decision_time)
    canonical = _DELIMITER.join(
        ["strategy_signal", strategy_id, symbol, action, decision_time.isoformat()]
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"trg-{digest[:_HASH_HEX_LENGTH]}"


def build_trigger_key_for_protective_stop_breach(
    symbol: str, strategy_id: str, position_episode_id: str
) -> str:
    """Deduplication identity for a protective_stop_breach Trigger — keyed
    by episode, not by decision time, so repeated breach detection against
    the same still-open episode never mints a second trigger."""
    for name, value in (
        ("symbol", symbol),
        ("strategy_id", strategy_id),
        ("position_episode_id", position_episode_id),
    ):
        _require_no_delimiter(name, value)
    canonical = _DELIMITER.join(
        ["protective_stop_breach", symbol, strategy_id, position_episode_id]
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"trg-{digest[:_HASH_HEX_LENGTH]}"


def build_expected_child_spec_id(parent_client_order_id: str, role: str) -> str:
    """Deterministic identity of an OTO child's *specification* — not the
    child's own client_order_id, which is Alpaca-generated and unknown
    before submission (Phase 7A Step 0 spike finding)."""
    _require_no_delimiter("parent_client_order_id", parent_client_order_id)
    _require_no_delimiter("role", role)
    canonical = _DELIMITER.join(["oto_expected_child", parent_client_order_id, role])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"ecs-{digest[:_HASH_HEX_LENGTH]}"


def _bar_timeframe_text(timeframe: Timeframe) -> str:
    return f"{timeframe.amount}{timeframe.unit.value}:{timeframe.anchor.value}"


def build_bar_identity(bar: Bar) -> str:
    """The `bar_identity_v1` content-identity scheme for one closed `Bar` —
    the exact bar a signal was decided against. Byte-for-byte identical to
    the scheme execution/admission/phase7b_signal_intake_store.py already
    persists as trigger_signal_envelopes.source_bar_identity; this
    function is the shared authority that scheme now delegates to, not a
    new or parallel derivation."""
    canonical = (
        f"bar_identity_v1|{bar.symbol}|{_bar_timeframe_text(bar.timeframe)}|"
        f"{bar.start.isoformat()}|{bar.end.isoformat()}|{bar.open!r}|{bar.high!r}|"
        f"{bar.low!r}|{bar.close!r}|{bar.volume!r}|{bar.is_partial}"
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"bar-{digest}"
