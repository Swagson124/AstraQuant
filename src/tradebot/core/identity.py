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
from decimal import Decimal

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


def _build_prefixed_identity(prefix: str, domain: str, source_id: str) -> str:
    """Build a deterministic domain-separated admission identity."""
    _require_no_delimiter("source_id", source_id)
    canonical = _DELIMITER.join([domain, source_id])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"{prefix}-{digest[:_HASH_HEX_LENGTH]}"


def build_oto_position_episode_id(parent_client_order_id: str) -> str:
    """Build the deterministic position-episode identity for an OTO parent."""
    return _build_prefixed_identity("pe", "oto_position_episode", parent_client_order_id)


def build_oto_close_reservation_id(expected_child_spec_id: str) -> str:
    """Build the deterministic close-reservation identity for an OTO child."""
    return _build_prefixed_identity("cr", "oto_close_reservation", expected_child_spec_id)


def build_oto_protective_stop_id(expected_child_spec_id: str) -> str:
    """Build the deterministic protective-stop identity for an OTO child."""
    return _build_prefixed_identity("ps", "oto_protective_stop", expected_child_spec_id)


def _bar_timeframe_text(timeframe: Timeframe) -> str:
    return f"{timeframe.amount}{timeframe.unit.value}:{timeframe.anchor.value}"


def build_control_epoch_id(control_type: str, activated_at: datetime) -> str:
    """Deterministic identity for one `control_epochs` row (Phase 7D). Keyed
    by exactly the columns `control_epochs.UNIQUE(control_type, activated_at)`
    already enforces, so a retried mint of the same breach/kill-switch
    activation (same control_type, same caller-supplied activated_at — never
    a fresh `datetime.now()` read here) always resolves to the same row
    rather than colliding with, or duplicating, an existing one."""
    _require_no_delimiter("control_type", control_type)
    _require_utc("activated_at", activated_at)
    canonical = _DELIMITER.join(["control_epoch", control_type, activated_at.isoformat()])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"cep-{digest[:_HASH_HEX_LENGTH]}"


def build_liquidation_batch_id(control_epoch_id: str) -> str:
    """Deterministic identity for the one `liquidation_batches` row a
    control epoch mandating liquidation ever mints — keyed only by
    `control_epoch_id` so a retried liquidation-batch mint for the same
    epoch always resolves to the same batch."""
    _require_no_delimiter("control_epoch_id", control_epoch_id)
    canonical = _DELIMITER.join(["liquidation_batch", control_epoch_id])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"lb-{digest[:_HASH_HEX_LENGTH]}"


def build_trigger_key_for_control_liquidation(
    control_epoch_id: str, position_episode_id: str
) -> str:
    """Deduplication identity for the `triggers` row minted to liquidate one
    open `position_episodes` row under one control epoch — keyed by both, so
    the same episode reconciled again under the same still-active epoch
    never mints a second trigger."""
    for name, value in (
        ("control_epoch_id", control_epoch_id),
        ("position_episode_id", position_episode_id),
    ):
        _require_no_delimiter(name, value)
    canonical = _DELIMITER.join(["control_liquidation", control_epoch_id, position_episode_id])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"trg-{digest[:_HASH_HEX_LENGTH]}"


def build_control_liquidation_hold_id(trigger_key: str) -> str:
    """Deterministic identity for the `trigger_integrity_holds` row (hold_type
    `CONTROL_LIQUIDATION_MANDATE`) authorizing one control-liquidation
    trigger's emergency exit — keyed by `trigger_key` alone."""
    _require_no_delimiter("trigger_key", trigger_key)
    canonical = _DELIMITER.join(["control_liquidation_hold", trigger_key])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"hold-{digest[:_HASH_HEX_LENGTH]}"


def build_safety_authorization_id(hold_id: str) -> str:
    """Deterministic identity for the one `hold_safety_authorizations` row a
    control-liquidation hold ever mints — keyed by `hold_id` alone (the
    schema's own `idx_one_authorized_safety_per_episode` already guarantees
    at most one AUTHORIZED row per episode; this makes the row's own
    primary key idempotent across a retried mint as well)."""
    _require_no_delimiter("hold_id", hold_id)
    canonical = _DELIMITER.join(["safety_authorization", hold_id])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"sa-{digest[:_HASH_HEX_LENGTH]}"


def build_expected_client_order_id_for_safety_authorization(safety_authorization_id: str) -> str:
    """Scheme `safety_authorization_v1` (`hold_safety_authorizations.
    client_order_id_scheme`) — the client_order_id a future real emergency-
    exit order must use, deterministically re-derivable from the
    authorization's own identity alone, with no broker or instrument
    evidence involved."""
    _require_no_delimiter("safety_authorization_id", safety_authorization_id)
    canonical = _DELIMITER.join(["safety_authorization_v1", safety_authorization_id])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"tb-safety-{digest[:_HASH_HEX_LENGTH]}"


def build_daily_baseline_rollover_event_id(trading_day: str) -> str:
    """Deterministic identity for the one `daily_baseline_events` row that
    initializes/rolls the daily baseline for one UTC calendar trading day —
    keyed by `trading_day` alone, matching the schema's own
    `idx_one_rollover_per_trading_day` partial unique index."""
    _require_no_delimiter("trading_day", trading_day)
    canonical = _DELIMITER.join(["daily_baseline_rollover", trading_day])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"dbe-{digest[:_HASH_HEX_LENGTH]}"


def build_daily_baseline_activity_event_id(activity_id: str) -> str:
    """Deterministic identity for the one `daily_baseline_events` row
    applying one broker account-activity's adjustment to the daily baseline
    — keyed by the broker's own `activity_id` alone, so the same activity
    page replayed after a restart can never be applied twice."""
    _require_no_delimiter("activity_id", activity_id)
    canonical = _DELIMITER.join(["daily_baseline_activity_adjustment", activity_id])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"dbe-{digest[:_HASH_HEX_LENGTH]}"


def build_high_water_mark_activity_event_id(activity_id: str) -> str:
    """Deterministic identity for the one `high_water_mark_events` row
    applying one broker account-activity's adjustment to the high-water
    mark — keyed by the broker's own `activity_id` alone."""
    _require_no_delimiter("activity_id", activity_id)
    canonical = _DELIMITER.join(["high_water_mark_activity_adjustment", activity_id])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"hwe-{digest[:_HASH_HEX_LENGTH]}"


def build_entry_reservation_id(trigger_key: str) -> str:
    """Deterministic identity for the one `entry_reservations` row a
    trusted admission decision mints for a `trigger_key` -- keyed by
    `trigger_key` alone, matching `entry_reservations`' own one-decision-
    per-trigger convention (Phase 7A's `risk_decisions.trigger_key`
    primary key already enforces single-shot-per-trigger; this makes the
    reservation's own identity just as reproducible before that row is
    ever read back, so a caller retrying the same trusted admission unit
    always derives the same reservation id rather than a fresh random
    one)."""
    _require_no_delimiter("trigger_key", trigger_key)
    canonical = _DELIMITER.join(["entry_reservation", trigger_key])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"er-{digest[:_HASH_HEX_LENGTH]}"


def build_admission_verdict_id(trigger_key: str) -> str:
    """Deterministic identity for the one append-only `admission_verdicts`
    row a trusted admission decision mints for a `trigger_key` -- keyed by
    `trigger_key` alone, matching that table's own `UNIQUE(trigger_key)`
    constraint."""
    _require_no_delimiter("trigger_key", trigger_key)
    canonical = _DELIMITER.join(["admission_verdict", trigger_key])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"vrd-{digest[:_HASH_HEX_LENGTH]}"


def build_atr_evidence_identity(
    *,
    symbol: str,
    timeframe: Timeframe,
    decision_time: datetime,
    bar_identity: str,
    atr_period: int,
    atr_value: Decimal,
    atr_scale: int,
    source_identity: str,
    source_version: str,
    acquired_at: datetime,
) -> str:
    """The `atr_evidence_v1` content-identity scheme for one bootstrap-
    owned ATR/market evidence authority's answer to one candidate's ATR
    query (independent-review remediation, Finding 4): binds the exact
    symbol/timeframe/decision_time/bar_identity the evidence was acquired
    for, the configured ATR period, the resulting value/scale, the
    source's own identity/version, and the acquisition time. A bare
    64-character lowercase-hex sha256 digest -- no prefix -- matching the
    `account_snapshot_identity`/`exposure_ledger_snapshot_identity` style
    already used for other evidence-identity columns in this table."""
    for name, value in (
        ("symbol", symbol),
        ("bar_identity", bar_identity),
        ("source_identity", source_identity),
        ("source_version", source_version),
    ):
        _require_no_delimiter(name, value)
    _require_utc("decision_time", decision_time)
    _require_utc("acquired_at", acquired_at)
    canonical = _DELIMITER.join(
        [
            "atr_evidence_v1",
            symbol,
            _bar_timeframe_text(timeframe),
            decision_time.isoformat(),
            bar_identity,
            repr(atr_period),
            repr(atr_value),
            repr(atr_scale),
            source_identity,
            source_version,
            acquired_at.isoformat(),
        ]
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_atr_evidence_stable_identity(
    *,
    symbol: str,
    timeframe: Timeframe,
    decision_time: datetime,
    bar_identity: str,
    atr_period: int,
    atr_value: Decimal,
    atr_scale: int,
    source_identity: str,
    source_version: str,
) -> str:
    """The `atr_evidence_stable_v1` content-identity scheme (independent-
    review remediation, 3rd round, Finding 3): the same economic/
    provenance binding `build_atr_evidence_identity` hashes, deliberately
    *excluding* the volatile `acquired_at` acquisition timestamp.

    `build_atr_evidence_identity`'s own full identity is correct for what
    it was built for -- a truthful, tamper-evident audit record of exactly
    when one specific acquisition happened -- but it is the wrong
    comparison target for deciding whether a *replayed* admission's freshly
    re-acquired ATR evidence is economically the same request: a legitimate
    reacquisition of unchanged evidence (same symbol/timeframe/decision_
    time/bar/period/value/scale/source identity/version) always has a new,
    real `acquired_at`, which would otherwise make the full identity
    disagree on every single replay and falsely flag it as a conflicting
    retry. This stable identity is the one `risk_context_service`'s replay
    conflict-detection compares against; the full `evidence_identity`
    remains the one persisted for freshness/audit provenance."""
    for name, value in (
        ("symbol", symbol),
        ("bar_identity", bar_identity),
        ("source_identity", source_identity),
        ("source_version", source_version),
    ):
        _require_no_delimiter(name, value)
    _require_utc("decision_time", decision_time)
    canonical = _DELIMITER.join(
        [
            "atr_evidence_stable_v1",
            symbol,
            _bar_timeframe_text(timeframe),
            decision_time.isoformat(),
            bar_identity,
            repr(atr_period),
            repr(atr_value),
            repr(atr_scale),
            source_identity,
            source_version,
        ]
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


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
