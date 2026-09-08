"""Non-mutating, preloaded zero-downstream-authority verifier.

Third-pass architectural remediation: the backtest runner's own broker-inert-
signal classifier previously duplicated a runner-local graph sweep (one
targeted `SELECT ... WHERE trigger_key = ?` per table, per candidate) and
compared risk-policy identity by deserialized `RiskConfig` value-equality
rather than by canonical policy hash. Both defects are fixed here, and the
sweep itself is relocated to `execution/admission/` -- the package that
already owns the Phase 7B/8 schema and every deterministic-identity builder
this module consumes -- so `runner.py` only ever calls a single, typed,
comprehensively-tested entry point instead of maintaining its own copy of
this authority graph.

`build_zero_downstream_authority_index` is called exactly once per causal-
origin window scan (never once per candidate pair): every table this module
checks is read with a bounded number of `trigger_key IN (...)` or
deterministic-identity `IN (...)` queries -- each chunked below this
connection's real `SQLITE_LIMIT_VARIABLE_NUMBER`, with a documented, bounded
in-memory-scan fallback for the degenerate case where even one chunked value
cannot fit alongside a query's own fixed prefix parameters -- and
`execution_batches` is read and canonically reconstructed exactly once
regardless of candidate count. A caller-supplied `QueryCounter` makes the
query-count bound a checked fact rather than an assumed one.

Deterministic-identity checks (`build_entry_reservation_id`,
`generate_client_order_id`, `build_expected_child_spec_id`,
`build_oto_close_reservation_id`, `build_oto_protective_stop_id`,
`build_oto_position_episode_id`, `build_control_liquidation_hold_id`,
`build_safety_authorization_id`, `build_expected_client_order_id_for_
safety_authorization`, `build_executable_entry_spec_id`, `build_executable_
entry_protective_spec_id`, ...) never require the row they would normally
key off of to exist first -- a corrupt, archived, or orphaned downstream row
is still caught by matching its own stored self-identity/alternate-owner
column value, never merely inferred absent because its own expected parent
row, or even its own `trigger_key` column, is corrupted or missing. Every
table that is not itself trigger-keyed or deterministic-identity-keyed, but
that authoritatively archives/audits *another* table's own row by that
other table's name and primary key (`migration_anomaly_archive`,
`integrity_hold_targets`, `integrity_target_repair_verifications`,
`operator_actions`), is swept generically for every self-identity this
module has -- deterministic (e.g. `entry_reservation_id`) and genuinely
*loaded* alike (e.g. `evaluation_id`, `step_id`, `fill_id`, `archive_id`,
each queried via an already-owned column, never guessed) -- proof from the
schema's own recorded attribution, never a guessed join through a non-
deterministic middle key. `operator_actions.target_table` carries no
schema restriction at all (unlike the three archive/repair-evidence
tables, whose own CHECK constraints admit only `entry_reservations`/
`close_reservations`/`migration_anomaly_archive`), so it is attributed
against every table this module has any identity for at all -- see
`build_zero_downstream_authority_index`'s own inline table-to-owner-domain
mapping for the complete, reviewable list.

A `risk_last_trade_outcome` row that cannot be resolved through any owned
identity at all (its own episode permanently gone, or its own opening
link corrupted) is not silently treated as unrelated: see
`_mark_unresolvable_risk_last_trade_outcomes`.

Execution-batch projections (`execution_batch_receipt`) are never checked
against one undifferentiated identity set: `accepted_order_ids` is a real
`client_order_id` space, `accepted_fill_ids`/`newly_applied_fill_ids` is a
real, broker-opaque `fill_id` space only ever discoverable by *loading*
`fills` (never deterministically reconstructed), and `materialized_episode_
ids`/`closed_episode_ids`/`materialized_protective_stop_ids` are real
`position_episode_id`/`protective_stop_id` spaces that are deterministic
only for OTO-parented rows and otherwise require *loading* the real,
broker/admission-assigned identity via `position_episodes`/`protective_
stops`. Testing a reservation/episode/stop identity against the wrong
projection's domain would prove nothing about production's real receipt
shape; each projection is matched only against its own genuine domain.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from tradebot.core.config import load_risk_config
from tradebot.core.identity import (
    build_admission_verdict_id,
    build_control_liquidation_hold_id,
    build_entry_reservation_id,
    build_expected_child_spec_id,
    build_expected_client_order_id_for_safety_authorization,
    build_oto_close_reservation_id,
    build_oto_position_episode_id,
    build_oto_protective_stop_id,
    build_safety_authorization_id,
)
from tradebot.core.models import OrderSide
from tradebot.execution.admission.execution_batch_receipt import _receipt_from_row
from tradebot.execution.admission.execution_lifecycle_models import (
    ExecutionLifecycleConflictError,
)
from tradebot.execution.admission.phase7b_models import AcquisitionEvidenceInput
from tradebot.execution.admission.phase8_execution_schema import (
    build_executable_entry_protective_spec_id,
    build_executable_entry_spec_id,
    build_protective_exit_handoff_id,
)
from tradebot.execution.admission.risk_context_service import (
    AdmissionVerdictRowIntegrityError,
    _canonical_json,
    reconstruct_and_authenticate_admission_verdict_row,
)
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.risk_policy_adapter import (
    RiskPolicyAdapter,
    RiskPolicyAdapterIntegrityError,
)
from tradebot.risk.policy_authority import (
    LATEST_POLICY_CONTENT_SCHEMA_VERSION,
    SUPPORTED_RISK_EVALUATOR_VERSION,
    build_canonical_policy,
)

_STOP_CHILD_ROLE = "stop_child"
_DEFAULT_SQLITE_VARIABLE_LIMIT = 999

# `entry_reservations`/`close_reservations`.`identity_source_type` is
# schema-CHECK-constrained (whenever `expected_client_order_id` is set) to
# exactly these four values -- each names a distinct, non-overlapping
# identity space for the sibling `identity_source_id` column. See
# `_mark_reservation_identity_source`. `oto_expected_child` is `close_
# reservations`-only in the schema's own CHECK (`entry_reservations`' own
# CHECK never lists it) -- every OTO-protected FILLED entry's protective-
# stop `close_reservations` row carries it in normal production operation
# (`oto_protection_store.py`'s own `_materialize_close_and_stop`), never
# corruption; routed here to its own real `expected_child_spec_id` space
# so this everyday shape is never mistaken for the genuinely-unknown-type
# fail-closed case below.
_IDENTITY_SOURCE_TRIGGER_SIGNAL_ENVELOPE = "trigger_signal_envelope"
_IDENTITY_SOURCE_SAFETY_AUTHORIZATION = "safety_authorization"
_IDENTITY_SOURCE_LEGACY_MIGRATION = "legacy_migration"
_IDENTITY_SOURCE_OTO_EXPECTED_CHILD = "oto_expected_child"
_KNOWN_IDENTITY_SOURCE_TYPES: tuple[str, ...] = (
    _IDENTITY_SOURCE_TRIGGER_SIGNAL_ENVELOPE,
    _IDENTITY_SOURCE_SAFETY_AUTHORIZATION,
    _IDENTITY_SOURCE_LEGACY_MIGRATION,
    _IDENTITY_SOURCE_OTO_EXPECTED_CHILD,
)

# Trigger_key-direct tables: every one of these carries its own real
# `trigger_key` column, checked via one bounded `IN (...)` sweep across all
# candidate trigger_keys at once -- never a per-candidate lookup.
_TRIGGER_KEY_TABLES: tuple[str, ...] = (
    "entry_reservations",
    "close_reservations",
    "risk_decisions",
    "risk_decision_evaluation_log",
    "risk_evaluation_attempts",
    "execution_plans",
    "trigger_integrity_holds",
    "admission_verdicts",
    "executable_entry_specs",
    "executable_entry_protective_specs",
    "liquidation_batch_members",
    "hold_safety_authorizations",
)

# Archive/audit tables that record *another* table's own name and primary
# key, rather than carrying a trigger_key or deterministic identity of their
# own. Swept generically per attributed table below. `target_table`/
# `original_table` are restricted by their own schema CHECK constraints to
# `entry_reservations`/`close_reservations` (migration_anomaly_archive) or
# `entry_reservations`/`close_reservations`/`migration_anomaly_archive`
# (integrity_hold_targets/integrity_target_repair_verifications) -- other
# attributed table names simply never match any row there, which is
# correct, not a coverage gap.
_ARCHIVE_TABLES: tuple[tuple[str, str, str], ...] = (
    ("migration_anomaly_archive", "original_table", "original_primary_key"),
    ("integrity_hold_targets", "target_table", "target_row_id"),
    ("integrity_target_repair_verifications", "target_table", "target_row_id"),
)


def _sql_variable_limit(conn: sqlite3.Connection) -> int:
    """The real, this-connection SQLite bound-parameter ceiling: a `... IN
    (...)` query built from an unbounded candidate/identity set can exceed
    `SQLITE_LIMIT_VARIABLE_NUMBER` and raise `sqlite3.OperationalError: too
    many SQL variables` -- silently correct at small scale, a real,
    deterministic failure at the actual 640-trigger/320-pair causal-window
    scale this module exists to handle cheaply. Queried directly from the
    live connection (`getlimit`, Python 3.11+) rather than assumed at
    SQLite's own historical default of 999 -- a connection/build configured
    lower (this module's own tests exercise 1, 2, and 512) is respected
    exactly, never overrun."""
    try:
        limit = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    except (AttributeError, sqlite3.Error):
        limit = _DEFAULT_SQLITE_VARIABLE_LIMIT
    return max(1, limit)


def _chunked(values: tuple[str, ...], chunk_size: int) -> Iterable[tuple[str, ...]]:
    for start in range(0, len(values), chunk_size):
        yield values[start : start + chunk_size]


@dataclass
class QueryCounter:
    """Mutable, test-visible count of every SQL statement one preload call
    issued -- a caller can pass one in and assert a real, scale-independent
    query-count bound instead of trusting an unverified complexity claim in
    a docstring."""

    queries: int = 0


def _execute_in_chunks(
    conn: sqlite3.Connection,
    sql_template: str,
    values: tuple[str, ...],
    *,
    variable_limit: int,
    counter: QueryCounter | None = None,
    prefix_params: tuple = (),
    scan_sql: str | None = None,
) -> list[sqlite3.Row]:
    """Runs `sql_template` (containing exactly one `{placeholders}` slot)
    once per chunk of `values`, each chunk sized to stay strictly below
    `variable_limit` after accounting for any fixed `prefix_params` bound
    ahead of the chunk, and returns every row across every chunk. Bounded,
    deterministic query count: `ceil(len(values) / chunk_size)`, never one
    query per candidate.

    Floor case: if `variable_limit` cannot even fit `len(prefix_params) + 1`
    bound parameters (e.g. `variable_limit=1` with one fixed prefix
    parameter already claiming that one slot), no `IN (...)` chunk of size
    >= 1 can ever be issued without exceeding the connection's own real
    limit. `scan_sql` (the same query with the `IN (...)` clause dropped,
    filtered by `prefix_params` alone) is required for this floor: exactly
    one query is issued, its result filtered in memory against `values`.
    This is the one place in this module where cost is bounded by table
    size rather than candidate count -- documented, not silent -- and is
    reached only at this degenerate limit, never at any ordinary scale."""
    if not values:
        return []
    available = variable_limit - len(prefix_params)
    if available < 1:
        if scan_sql is None:
            raise ValueError(
                "variable_limit too low for prefix_params and no scan_sql fallback provided"
            )
        if counter is not None:
            counter.queries += 1
        value_set = set(values)
        rows = conn.execute(scan_sql, prefix_params).fetchall()
        return [row for row in rows if row[0] in value_set]
    results: list[sqlite3.Row] = []
    for chunk in _chunked(values, available):
        placeholders = ",".join("?" * len(chunk))
        if counter is not None:
            counter.queries += 1
        results.extend(
            conn.execute(
                sql_template.format(placeholders=placeholders), prefix_params + chunk
            ).fetchall()
        )
    return results


@dataclass(frozen=True)
class SignalIdentity:
    """One strategy-signal candidate this index must authenticate."""

    trigger_key: str
    side: OrderSide
    strategy_id: str
    symbol: str
    decision_time: datetime


@dataclass(frozen=True)
class TerminalRejectedEnterExclusion:
    """One candidate's own exact, already-authenticated physical rows to
    subtract from `build_zero_downstream_authority_index`'s authority sweep
    -- `attempt_id` (its `risk_evaluation_attempts`/`risk_evaluation_
    evidence` row, both keyed 1:1 by that same globally-unique primary key)
    and `verdict_id` (its `admission_verdicts` row's own primary key).
    Never a value to remove from a search domain: `admission_verdicts.
    attempt_id` carries no UNIQUE constraint, so a second, genuinely
    different verdict row (a different trigger_key, a different verdict_id)
    can legally reuse this exact `attempt_id` -- real, additional authority
    that must still be found. See `build_zero_downstream_authority_index`'s
    own docstring for how `exclusions` is consumed."""

    trigger_key: str
    attempt_id: str
    verdict_id: str


@dataclass(frozen=True)
class ZeroDownstreamAuthorityIndex:
    """Preloaded, typed result: which candidate trigger_keys already carry
    *any* downstream admission/risk/execution authority, and this run's own
    current authoritative risk-policy hash."""

    trigger_keys_with_authority: frozenset[str]
    current_policy_hash: str

    def is_broker_inert(self, trigger_key: str) -> bool:
        """True only when `trigger_key` carries zero downstream authority
        of any kind across every table this index swept."""
        return trigger_key not in self.trigger_keys_with_authority

    def matches_current_policy(self, policy_hash: str) -> bool:
        """True only when `policy_hash` is byte-identical to this run's own
        current authoritative canonical-policy hash -- never a `RiskConfig`
        value comparison, which cannot distinguish two schema versions that
        happen to reconstruct an equal `RiskConfig`."""
        return policy_hash == self.current_policy_hash


def fetch_unique_entry_reservation_for_trigger(
    conn: sqlite3.Connection, trigger_key: str
) -> sqlite3.Row | None:
    """Fetch the one `entry_reservations` row bound to `trigger_key`,
    requiring exact cardinality one (`entry_reservations.trigger_key` is
    not declared UNIQUE; a bare `.fetchone()` silently accepts an arbitrary
    row out of a real duplicate). Also fails closed if a `strategy_exit`-
    kind `close_reservations` row exists at the identical `trigger_key` --
    a genuine entry trigger must never also carry a strategy-dispatched
    EXIT's own closure identity. Never confused with the routine OTO-
    attached `protective_stop` close_reservations row every FILLED/
    PARTIALLY_FILLED entry with a live stop legitimately carries at this
    exact same trigger_key by design."""
    rows = conn.execute(
        "SELECT entry_reservation_id, trigger_key, strategy_id, symbol, state, "
        "position_episode_id, quantity_scale, price_scale, max_limit_price, "
        "original_quantity, filled_quantity, remaining_quantity, released_quantity, "
        "claimed_client_order_id, expected_client_order_id, client_order_id_scheme, "
        "client_order_id_scheme_version, identity_source_type, identity_source_id, "
        "claimed_at FROM entry_reservations WHERE trigger_key = ?",
        (trigger_key,),
    ).fetchall()
    if len(rows) != 1:
        return None
    # Opposite-side collision: a genuine `strategy_exit` close_reservations
    # row sharing this exact `trigger_key` would mean this trigger_key is
    # simultaneously claimed as both an ENTER's own identity and a
    # strategy-dispatched EXIT's own closure identity -- real, unexplained
    # identity confusion. Never confused with the routine OTO-attached
    # `protective_stop` close_reservations row every FILLED/PARTIALLY_
    # FILLED entry with a live stop legitimately carries at this exact same
    # trigger_key by design (the protective stop is the ENTER's own OTO
    # child, not an independent strategy signal) -- that row is routine and
    # must never be treated as a collision.
    has_opposite_side_exit = (
        conn.execute(
            "SELECT 1 FROM close_reservations WHERE trigger_key = ? "
            "AND reservation_kind = 'strategy_exit' LIMIT 1",
            (trigger_key,),
        ).fetchone()
        is not None
    )
    if has_opposite_side_exit:
        return None
    return rows[0]


def current_authoritative_policy_hash(config_dir: Path) -> str:
    return build_canonical_policy(
        load_risk_config(config_dir),
        SUPPORTED_RISK_EVALUATOR_VERSION,
        schema_version=LATEST_POLICY_CONTENT_SCHEMA_VERSION,
    ).policy_hash


def trigger_matches_current_policy_hash_value(
    conn: sqlite3.Connection, trigger_key: str, current_policy_hash: str
) -> bool:
    """Same proof as `trigger_matches_current_policy_hash`, for a caller
    that has already computed this run's own current authoritative policy
    hash once -- e.g. `_authenticate_capital_safety_ineligibility`, which
    must load `config/risk.yaml` exactly once for its entire causal-origin
    scan and thread that one hash into every role checked, never reload it
    per role (complexity fix, Codex review: the origin trigger's own
    closure-graph check and the strict window index build were each
    independently reloading/reparsing `config/risk.yaml`)."""
    try:
        policy = RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    except RiskPolicyAdapterIntegrityError:
        return False
    return policy.policy_hash == current_policy_hash


def trigger_matches_current_policy_hash(
    conn: sqlite3.Connection, trigger_key: str, config_dir: Path
) -> bool:
    """Same proof as `trigger_matches_current_policy`, for a caller that
    has not (and, by its own position in the call chain, cannot yet have)
    built a `ZeroDownstreamAuthorityIndex` -- computes the current
    authoritative hash directly from `config_dir` rather than requiring a
    preloaded index. Used for the "origin trigger" role (Finding 6): the
    causal origin's own stale-closure opening ENTER, authenticated by
    `_authenticate_origin_closure_graph` strictly before the window scan
    that builds the index ever runs. Prefer `trigger_matches_current_
    policy_hash_value` when a `current_policy_hash` is already computed --
    this convenience wrapper always reloads/reparses `config_dir` itself."""
    return trigger_matches_current_policy_hash_value(
        conn, trigger_key, current_authoritative_policy_hash(config_dir)
    )


def trigger_matches_current_policy(
    conn: sqlite3.Connection, trigger_key: str, index: ZeroDownstreamAuthorityIndex
) -> bool:
    """One trigger's own persisted risk-policy evidence must carry the
    exact current authoritative canonical-policy hash (schema v2, evaluator
    v1, current config) -- never a `RiskConfig` value-equality comparison,
    which a stale schema version can satisfy despite being a genuinely
    different canonical policy. Fails closed on any missing/corrupt
    persisted policy evidence. Shared by every role `_authenticate_origin_
    intervening_window` accepts as legitimate (Finding 6): the origin
    trigger, the current EXIT, the fresh partial ENTER, and any unpaired/
    equality-time historical EXIT -- never only the paired inert-cycle
    legs `both_legs_share_current_policy_identity` already covers."""
    try:
        policy = RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    except RiskPolicyAdapterIntegrityError:
        return False
    return index.matches_current_policy(policy.policy_hash)


def both_legs_share_current_policy_identity(
    conn: sqlite3.Connection,
    *,
    enter_trigger_key: str,
    exit_trigger_key: str,
    index: ZeroDownstreamAuthorityIndex,
) -> bool:
    """Both legs of a candidate broker-inert cycle must carry the exact
    current authoritative canonical-policy hash -- never merely agree with
    each other in isolation, and never a `RiskConfig` value-equality
    comparison, which two different policy schema versions can both
    satisfy despite being genuinely different canonical policies."""
    return trigger_matches_current_policy(
        conn, enter_trigger_key, index
    ) and trigger_matches_current_policy(conn, exit_trigger_key, index)


class TerminalPolicyRejectedEnterIntegrityError(Exception):
    """Raised by `authenticate_terminal_policy_rejected_enter` when a
    candidate's own evidence is internally inconsistent -- a REJECTED
    verdict contradicted by a stray downstream row, a corrupted attempt/
    evidence binding, or a policy-hash disagreement between the verdict and
    its own trigger's persisted evidence. Never raised for merely
    insufficient evidence (no attempt yet, a non-terminal attempt, an
    ADMITTED outcome, or a stale policy hash) -- those return `False`, the
    ordinary "not proven eligible" outcome a caller must still leave the
    candidate to every existing cardinality/authority rule for. Propagates
    to `_authenticate_capital_safety_ineligibility`'s own outer broad catch,
    which treats any detected inconsistency exactly like every other
    malformed-evidence case this module already fails the whole call closed
    on."""


def _exact_epoch_microseconds(value: datetime) -> int:
    """Converts an aware UTC timestamp without floating-point precision
    loss -- identical conversion `risk_context_service.py`/
    `protective_exit_handoff_store.py` already use to bind a
    `risk_evaluation_attempts.finalized_at`/`risk_evaluation_evidence.
    evidence_completed_at` integer column to a verdict's own `evaluated_at`."""
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _authenticate_rejected_enter_graph(
    conn: sqlite3.Connection,
    *,
    trigger_key: str,
    symbol: str,
    current_policy_hash: str,
) -> tuple[str, str] | None:
    """Proves the graph half of one narrow, pair-local excusal:
    `trigger_key` (an ENTER_LONG candidate) carries a genuine, terminal,
    broker-incapable policy rejection -- the exact real shape a strategy
    re-dispatching an ENTER every bar while already positioned elsewhere
    leaves behind (the risk pipeline evaluates and durably rejects it every
    time, but never reserves, orders, or fills anything). Shared by both
    `authenticate_terminal_policy_rejected_enter` (single-candidate) and
    `authenticate_terminal_policy_rejected_enter_batch` (window-scoped):
    `current_policy_hash` is always caller-supplied, loaded exactly once
    per window regardless of candidate count, never recomputed here.
    Returns `(attempt_id, verdict_id)` -- this candidate's own exact
    physical rows, ready to feed `TerminalRejectedEnterExclusion` -- only
    on an exact, unambiguous match:

    - exactly one `risk_evaluation_attempts` row for `trigger_key`, itself
      `state='COMMITTED'`, `acquisition_result='SUCCESS'`,
      `outcome='FINAL_POLICY_REJECTED'` (never `FINAL_IGNORED` -- no
      production writer anywhere in this codebase ever sets that outcome,
      so its own real terminal/broker-incapable semantics are unproven;
      treated exactly like any other unrecognized outcome, i.e. `None`);
    - a same-trigger `admission_verdicts` row (+ATR companions), reproduced
      and authenticated through the exact same authoritative
      `reconstruct_and_authenticate_admission_verdict_row`
      (`risk_context_service.py`) production's own replay path uses --
      never a second, weaker parser -- proving `outcome='REJECTED'`,
      `entry_reservation_id`/`contingent_authorization_id` both NULL, a
      non-NULL `rejection_reason`, and `candidate_symbol` agreeing with
      `symbol`;
    - the verdict's own `attempt_id` naming exactly this same attempt row,
      and that attempt row's own `finalized_at`/`finalization_detail_json`
      genuinely bound to this exact verdict's own `evaluated_at` (the
      identical binding `protective_exit_handoff_store.has_entry_never_
      admitted_for_exit` already requires for its own sibling REJECTED-
      entry proof), with NULL `failure_reason`/`observed_terminal_
      evaluation_id`/`provenance_verified`;
    - a same-attempt `risk_evaluation_evidence` row whose own
      `evidence_schema_version`/`acquisition_result`/`external_evidence_
      hash`/`policy_hash`/`evidence_completed_at` all bind exactly to this
      verdict, with every optional broker/market/nested/plan/error JSON
      field NULL (the genuine REJECTED-before-external-evidence shape);
    - the verdict's own `policy_hash` agreeing both with `trigger_key`'s own
      persisted `RiskPolicyAdapter` evidence *and* with `current_policy_
      hash` -- a stale-schema rejection is real history, but never eligible
      for this exact excusal, which requires the exact same current-policy
      identity every other accepted role in this module already requires.

    Returns `None` for every "insufficient evidence" profile: no attempt
    yet, a non-terminal/wrong-outcome attempt, no verdict yet, or a stale
    (non-current) policy hash. The final comprehensive-index recheck --
    "zero downstream descendant of any other kind anywhere" -- is never
    performed here: both callers build it themselves, at most once per
    call, scoped to every graph-authenticated candidate at once, never once
    per candidate. Raises `TerminalPolicyRejectedEnterIntegrityError` (or
    lets `AdmissionVerdictRowIntegrityError`/`RiskPolicyAdapterIntegrityError`
    propagate unchanged) only for a genuinely detected inconsistency in the
    canonical rejection graph itself -- a corrupted attempt/verdict/evidence
    binding, or a policy-hash disagreement between the verdict and its own
    trigger's persisted evidence -- exactly like every other malformed-
    evidence case this module's own callers already fail the whole proof
    closed on."""
    attempt_rows = conn.execute(
        "SELECT * FROM risk_evaluation_attempts WHERE trigger_key = ?", (trigger_key,)
    ).fetchall()
    if len(attempt_rows) != 1:
        return None
    attempt_row = attempt_rows[0]
    if (
        attempt_row["state"] != "COMMITTED"
        or attempt_row["acquisition_result"] != "SUCCESS"
        or attempt_row["outcome"] != "FINAL_POLICY_REJECTED"
    ):
        return None

    verdict_row = conn.execute(
        "SELECT av.*, ave.atr_evidence_identity AS atr_evidence_identity, "
        "asi.atr_evidence_acquired_at AS atr_evidence_acquired_at, "
        "asi.atr_stable_evidence_identity AS atr_stable_evidence_identity "
        "FROM admission_verdicts av "
        "LEFT JOIN admission_verdict_atr_evidence ave ON ave.verdict_id = av.verdict_id "
        "LEFT JOIN admission_verdict_atr_stable_identity asi ON asi.verdict_id = av.verdict_id "
        "WHERE av.trigger_key = ?",
        (trigger_key,),
    ).fetchone()
    if verdict_row is None or verdict_row["outcome"] != "REJECTED":
        return None
    if (
        verdict_row["attempt_id"] != attempt_row["attempt_id"]
        or verdict_row["entry_reservation_id"] is not None
        or verdict_row["contingent_authorization_id"] is not None
        or verdict_row["rejection_reason"] is None
        or verdict_row["candidate_symbol"] != symbol
    ):
        raise TerminalPolicyRejectedEnterIntegrityError(
            f"trigger_key {trigger_key!r}: REJECTED admission_verdicts row is not genuinely "
            "bound to this exact terminal attempt, or carries an inconsistent downstream-state "
            "or duplicated-column projection"
        )

    try:
        verdict = reconstruct_and_authenticate_admission_verdict_row(verdict_row)
    except AdmissionVerdictRowIntegrityError as exc:
        raise TerminalPolicyRejectedEnterIntegrityError(
            f"trigger_key {trigger_key!r}: admission_verdicts row failed authoritative "
            f"RiskContextService reconstruction: {exc}"
        ) from exc
    if verdict.trigger_key != trigger_key or verdict.attempt_id != attempt_row["attempt_id"]:
        raise TerminalPolicyRejectedEnterIntegrityError(
            f"trigger_key {trigger_key!r}: reconstructed verdict disagrees with its own "
            "already-authenticated trigger_key/attempt_id"
        )

    try:
        policy_evidence = RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    except RiskPolicyAdapterIntegrityError:
        return None
    if verdict.policy_hash != policy_evidence.policy_hash:
        raise TerminalPolicyRejectedEnterIntegrityError(
            f"trigger_key {trigger_key!r}: admission_verdicts row disagrees with its own "
            "trigger's persisted risk-policy evidence"
        )
    if verdict.policy_hash != current_policy_hash:
        return None

    expected_finalization_detail_json = _canonical_json(
        {"evaluated_at": verdict.evaluated_at.isoformat()}
    )
    expected_evaluated_at_us = _exact_epoch_microseconds(verdict.evaluated_at)
    if (
        attempt_row["finalized_at"] != expected_evaluated_at_us
        or attempt_row["finalization_detail_json"] != expected_finalization_detail_json
        or attempt_row["failure_reason"] is not None
        or attempt_row["observed_terminal_evaluation_id"] is not None
        or attempt_row["provenance_verified"] is not None
    ):
        raise TerminalPolicyRejectedEnterIntegrityError(
            f"trigger_key {trigger_key!r}: risk_evaluation_attempts row is not genuinely "
            "finalized against this exact verdict's own evaluated_at"
        )

    evidence_row = conn.execute(
        "SELECT * FROM risk_evaluation_evidence WHERE attempt_id = ?",
        (attempt_row["attempt_id"],),
    ).fetchone()
    expected_evidence_schema_version = AcquisitionEvidenceInput.model_fields[
        "evidence_schema_version"
    ].default
    if (
        evidence_row is None
        or evidence_row["evidence_schema_version"] != expected_evidence_schema_version
        or evidence_row["acquisition_result"] != "SUCCESS"
        or evidence_row["external_evidence_hash"] != verdict.verdict_hash
        or evidence_row["policy_hash"] != verdict.policy_hash
        or evidence_row["evidence_completed_at"] != expected_evaluated_at_us
        or evidence_row["broker_evidence_json"] is not None
        or evidence_row["market_context_json"] is not None
        or evidence_row["nested_order_evidence_json"] is not None
        or evidence_row["protection_request_plan_json"] is not None
        or evidence_row["protection_request_plan_hash"] is not None
        or evidence_row["error_detail_json"] is not None
    ):
        raise TerminalPolicyRejectedEnterIntegrityError(
            f"trigger_key {trigger_key!r}: risk_evaluation_evidence row is missing or does not "
            "bind exactly to this verdict's own REJECTED-before-external-evidence shape"
        )

    return attempt_row["attempt_id"], verdict.verdict_id


def authenticate_terminal_policy_rejected_enter(
    conn: sqlite3.Connection,
    *,
    trigger_key: str,
    strategy_id: str,
    symbol: str,
    decision_time: datetime,
    config_dir: Path,
) -> bool:
    """Single-candidate convenience wrapper around `_authenticate_rejected_
    enter_graph`: loads its own current policy hash and builds its own
    single-candidate exclusion-aware index. Real window scans should prefer
    `authenticate_terminal_policy_rejected_enter_batch`, which authenticates
    every candidate in a window against one shared, already-loaded policy
    hash and builds at most one exclusion-aware index for the whole batch,
    instead of one policy load and one index build per candidate. Never a
    weakening of `ZeroDownstreamAuthorityIndex.is_broker_inert` -- that
    comprehensive sweep is never modified, and a `risk_evaluation_attempts`/
    `admission_verdicts` row for this exact trigger_key still marks it
    there, exactly as it always has, for every other caller/role.

    Redesign (independent review rejection: the previous ~20-table hand-
    rolled `_stray` sweep here was a second, incomplete authority
    attribution implementation that could diverge from -- and miss real
    authority `ZeroDownstreamAuthorityIndex` itself already detects, e.g. a
    corrupt-FK CPA, an alternate-owner column, a real ATR-evidence row, or a
    malformed execution-batch projection). There is now exactly ONE
    comprehensive authority attribution implementation in this module:
    "zero downstream descendant of any other kind anywhere" is proven by
    re-running `build_zero_downstream_authority_index` -- the identical
    engine every other role in this module already trusts -- scoped to this
    one candidate, with a row-specific, identity-specific `exclusions` entry
    for exactly the two rows `_authenticate_rejected_enter_graph` just
    authenticated: this attempt's own `attempt_id` (which also subtracts its
    bound `risk_evaluation_evidence` row, joined by that same `attempt_id`)
    and this verdict's own `verdict_id`. Batch exact-row exclusion redesign
    (independent review rejection, second pass): the exclusion never removes
    an owner-map *value* -- `admission_verdicts.attempt_id` carries no
    UNIQUE constraint, so a second, genuinely different verdict row (a
    different trigger_key, a different verdict_id) can legally reuse this
    exact attempt_id, and must still count as authority. Every domain this
    index attributes is still swept in full against the full, never-shrunk
    owner map; only the one already-authenticated physical row per
    candidate -- identified by its own real primary key -- is ever skipped.
    A second, duplicate, or otherwise malformed row in either table, an
    operator action targeting these exact rows (including this candidate's
    own ATR-evidence companions, by their own real `verdict_id`), a
    foreign candidate's own real ATR-evidence row, a `trigger_integrity_
    holds.observing_attempt_id`/`observed_terminal_evaluation_id`
    reference, or any other independent alternate-owner column this module
    attributes, still counts as authority. Only this exact candidate's own
    already-authenticated `admission_verdict_atr_evidence`/`admission_
    verdict_atr_stable_identity` companion rows (attempt-6 remediation) are
    ever excluded here, mirroring the `admission_verdicts` row itself. If the
    recheck still finds zero authority for `trigger_key`, this candidate is
    proven a clean terminal rejection; if any authority remains, this
    candidate is not excused.

    Returns `False` for every "insufficient evidence" or "authority
    remains" profile: no attempt yet, a non-terminal/wrong-outcome attempt,
    no verdict yet, a stale (non-current) policy hash, or the post-
    exclusion recheck still finding downstream authority. See
    `_authenticate_rejected_enter_graph`'s own docstring for the exact
    `TerminalPolicyRejectedEnterIntegrityError` contract."""
    current_policy_hash = current_authoritative_policy_hash(config_dir)
    graph = _authenticate_rejected_enter_graph(
        conn,
        trigger_key=trigger_key,
        symbol=symbol,
        current_policy_hash=current_policy_hash,
    )
    if graph is None:
        return False
    attempt_id, verdict_id = graph
    recheck_index = build_zero_downstream_authority_index(
        conn,
        identities=(
            SignalIdentity(
                trigger_key=trigger_key,
                side=OrderSide.BUY,
                strategy_id=strategy_id,
                symbol=symbol,
                decision_time=decision_time,
            ),
        ),
        config_dir=config_dir,
        current_policy_hash=current_policy_hash,
        exclusions=(
            TerminalRejectedEnterExclusion(
                trigger_key=trigger_key, attempt_id=attempt_id, verdict_id=verdict_id
            ),
        ),
    )
    return recheck_index.is_broker_inert(trigger_key)


def authenticate_terminal_policy_rejected_enter_batch(
    conn: sqlite3.Connection,
    *,
    candidates: Iterable[SignalIdentity],
    config_dir: Path,
    current_policy_hash: str,
) -> frozenset[str]:
    """Batched, window-scoped entry point every real causal-origin-window
    scan should prefer over calling `authenticate_terminal_policy_rejected_
    enter` once per candidate. `current_policy_hash` is always caller-
    supplied (typically a window's own already-built strict `Zero
    DownstreamAuthorityIndex.current_policy_hash`) -- never reloaded here,
    so an entire window's worth of terminal-rejected ENTER graphs is
    authenticated against exactly one `config/risk.yaml` load.

    Authenticates every `candidates` graph first (`_authenticate_rejected_
    enter_graph`, cheap indexed point queries per candidate, never a table
    sweep), then builds AT MOST ONE exclusion-aware `ZeroDownstreamAuthority
    Index` -- scoped to every graph-authenticated candidate at once, each
    excluding only its own exact `risk_evaluation_attempts`/`risk_
    evaluation_evidence` row (by attempt_id) and `admission_verdicts` row
    (by verdict_id), keyed per candidate by its own trigger_key -- instead
    of the O(candidate count) index rebuild the prior per-candidate recheck
    performed. Never builds the exclusion-aware index at all when zero
    candidates pass graph authentication. A candidate's own hostile/
    corrupted row (a shared attempt_id, an operator action, a stray
    descendant, a malformed execution batch) only ever disqualifies that
    exact candidate -- never a sibling candidate authenticated in the same
    call. Returns the trigger_keys among `candidates` proven a genuine,
    isolated terminal policy rejection. Propagates `TerminalPolicyRejected
    EnterIntegrityError` (or `AdmissionVerdictRowIntegrityError`/
    `RiskPolicyAdapterIntegrityError`) exactly like the single-candidate
    wrapper -- a genuinely detected inconsistency in any one candidate's own
    canonical rejection graph fails the whole batch closed, never silently
    skipping just that candidate."""
    graphs: list[tuple[SignalIdentity, str, str]] = []
    for candidate in candidates:
        graph = _authenticate_rejected_enter_graph(
            conn,
            trigger_key=candidate.trigger_key,
            symbol=candidate.symbol,
            current_policy_hash=current_policy_hash,
        )
        if graph is not None:
            attempt_id, verdict_id = graph
            graphs.append((candidate, attempt_id, verdict_id))
    if not graphs:
        return frozenset()
    recheck_index = build_zero_downstream_authority_index(
        conn,
        identities=tuple(candidate for candidate, _, _ in graphs),
        config_dir=config_dir,
        current_policy_hash=current_policy_hash,
        exclusions=tuple(
            TerminalRejectedEnterExclusion(
                trigger_key=candidate.trigger_key, attempt_id=attempt_id, verdict_id=verdict_id
            )
            for candidate, attempt_id, verdict_id in graphs
        ),
    )
    return frozenset(
        candidate.trigger_key
        for candidate, _, _ in graphs
        if recheck_index.is_broker_inert(candidate.trigger_key)
    )


def _mark_trigger_key_tables(
    conn: sqlite3.Connection,
    trigger_keys: tuple[str, ...],
    authority: set[str],
    *,
    variable_limit: int,
    counter: QueryCounter | None,
    excluded_attempt_id_by_trigger_key: dict[str, str] | None = None,
    excluded_verdict_id_by_trigger_key: dict[str, str] | None = None,
) -> None:
    """`excluded_attempt_id_by_trigger_key`/`excluded_verdict_id_by_
    trigger_key` are row-specific, per-candidate exclusions consumed only
    by `authenticate_terminal_policy_rejected_enter`/`_batch`'s own recheck
    call (empty for every ordinary caller, byte-identical to the
    unparameterized sweep). Every matched row is always found first against
    the full `trigger_keys` search domain -- no candidate's own attempt_id/
    verdict_id value is ever removed from that domain -- and is excluded
    only when its own `attempt_id`/`verdict_id` primary key equals *that
    exact row-owning trigger_key's own* recorded exclusion: a second,
    unrelated (duplicate/malformed) row in either table sharing the same
    trigger_key but carrying a *different* own primary key still counts as
    authority, and one candidate's own exclusion can never suppress a
    different candidate's row in the same batched call."""
    if not trigger_keys:
        return
    excluded_attempt_id_by_trigger_key = excluded_attempt_id_by_trigger_key or {}
    excluded_verdict_id_by_trigger_key = excluded_verdict_id_by_trigger_key or {}
    for table in _TRIGGER_KEY_TABLES:
        if table == "risk_evaluation_attempts" and excluded_attempt_id_by_trigger_key:
            rows = _execute_in_chunks(
                conn,
                "SELECT DISTINCT trigger_key, attempt_id FROM risk_evaluation_attempts "
                "WHERE trigger_key IN ({placeholders})",
                trigger_keys,
                variable_limit=variable_limit,
                counter=counter,
            )
            authority.update(
                row["trigger_key"]
                for row in rows
                if excluded_attempt_id_by_trigger_key.get(row["trigger_key"]) != row["attempt_id"]
            )
        elif table == "admission_verdicts" and excluded_verdict_id_by_trigger_key:
            rows = _execute_in_chunks(
                conn,
                "SELECT DISTINCT trigger_key, verdict_id FROM admission_verdicts "
                "WHERE trigger_key IN ({placeholders})",
                trigger_keys,
                variable_limit=variable_limit,
                counter=counter,
            )
            authority.update(
                row["trigger_key"]
                for row in rows
                if excluded_verdict_id_by_trigger_key.get(row["trigger_key"]) != row["verdict_id"]
            )
        else:
            rows = _execute_in_chunks(
                conn,
                f"SELECT DISTINCT trigger_key FROM {table} WHERE trigger_key IN ({{placeholders}})",
                trigger_keys,
                variable_limit=variable_limit,
                counter=counter,
            )
            authority.update(row[0] for row in rows)
    # risk_evaluation_evidence is keyed by attempt_id, not trigger_key
    # directly -- joined through risk_evaluation_attempts so a real
    # evidence row still counts as authority even though its own table
    # carries no trigger_key column at all.
    rows = _execute_in_chunks(
        conn,
        "SELECT DISTINCT a.trigger_key AS trigger_key, ev.attempt_id AS attempt_id "
        "FROM risk_evaluation_attempts a "
        "JOIN risk_evaluation_evidence ev ON ev.attempt_id = a.attempt_id "
        "WHERE a.trigger_key IN ({placeholders})",
        trigger_keys,
        variable_limit=variable_limit,
        counter=counter,
    )
    authority.update(
        row["trigger_key"]
        for row in rows
        if excluded_attempt_id_by_trigger_key.get(row["trigger_key"]) != row["attempt_id"]
    )
    # safety_consumption_evidence is keyed by safety_authorization_id, not
    # trigger_key directly -- joined through hold_safety_authorizations
    # (already directly trigger-keyed above) the identical way.
    rows = _execute_in_chunks(
        conn,
        "SELECT DISTINCT h.trigger_key FROM hold_safety_authorizations h "
        "JOIN safety_consumption_evidence sc "
        "ON sc.safety_authorization_id = h.safety_authorization_id "
        "WHERE h.trigger_key IN ({placeholders})",
        trigger_keys,
        variable_limit=variable_limit,
        counter=counter,
    )
    authority.update(row[0] for row in rows)


def _mark_by_column(
    conn: sqlite3.Connection,
    table: str,
    column: str,
    owner_by_value: dict[str, str],
    authority: set[str],
    *,
    variable_limit: int,
    counter: QueryCounter | None,
) -> None:
    values = tuple(owner_by_value)
    if not values:
        return
    rows = _execute_in_chunks(
        conn,
        f"SELECT DISTINCT {column} FROM {table} WHERE {column} IN ({{placeholders}})",
        values,
        variable_limit=variable_limit,
        counter=counter,
    )
    for row in rows:
        authority.add(owner_by_value[row[0]])


def _mark_by_column_excluding_exact_rows(
    conn: sqlite3.Connection,
    table: str,
    search_column: str,
    exact_column: str,
    owner_by_search_value: dict[str, str],
    excluded_exact_value_by_trigger_key: dict[str, str],
    authority: set[str],
    *,
    variable_limit: int,
    counter: QueryCounter | None,
) -> None:
    """Batch exact-row exclusion (terminal-policy-rejected-enter redesign,
    independent review rejection): sweeps `table` by `search_column`
    against the FULL, never-shrunk `owner_by_search_value` domain --
    `admission_verdicts.attempt_id` carries no UNIQUE constraint, so a
    candidate's own `search_column` value is never removed from the search
    domain itself; doing so would silently stop searching for a genuinely
    different, foreign row that happens to share that same value (e.g. a
    second, independent verdict reusing this candidate's own attempt_id),
    real additional authority. A matched row is excluded from authority only
    when its own `exact_column` value equals the row-owning candidate's own
    recorded exclusion (`excluded_exact_value_by_trigger_key`, keyed by that
    candidate's own trigger_key) -- i.e. only the exact physical row that
    exact candidate already independently authenticated. A different row (a
    different `exact_column` value) sharing the same `search_column` value,
    or any row owned by a candidate with no recorded exclusion at all, still
    counts as authority."""
    values = tuple(owner_by_search_value)
    if not values:
        return
    rows = _execute_in_chunks(
        conn,
        f"SELECT DISTINCT {search_column}, {exact_column} FROM {table} "
        f"WHERE {search_column} IN ({{placeholders}})",
        values,
        variable_limit=variable_limit,
        counter=counter,
    )
    for row in rows:
        owner_trigger_key = owner_by_search_value[row[0]]
        if excluded_exact_value_by_trigger_key.get(owner_trigger_key) == row[1]:
            continue
        authority.add(owner_trigger_key)


def _mark_reservation_identity_source(
    conn: sqlite3.Connection,
    table: str,
    *,
    self_id_owner: dict[str, str],
    trigger_key_owner: dict[str, str],
    safety_authorization_id_owner: dict[str, str],
    oto_expected_child_owner: dict[str, str],
    authority: set[str],
    variable_limit: int,
    counter: QueryCounter | None,
) -> None:
    """`identity_source_id`'s own meaning depends on the sibling
    `identity_source_type` column -- never trusted uncorrupted -- so each
    row is attributed against exactly the one identity space its own
    claimed type names, never a shared catch-all checked against every
    domain this module has (which would wrongly accept a value that
    happens to collide with an unrelated candidate's own identity in a
    completely different space): `trigger_signal_envelope` -> this run's
    own `trigger_key` space (the production write site sets `identity_
    source_id` to the row's own `trigger_key`, never its `client_order_id`
    or `entry_reservation_id`); `safety_authorization` -> this run's own
    `safety_authorization_id` space; `legacy_migration` -> this exact
    row's own table-native self-identity (`self_id_owner`: `entry_
    reservation_id_owner` for `entry_reservations`, `close_reservation_id_
    owner_all` for `close_reservations` -- the schema's own CHECK
    constraint requires self-reference for this type, per table);
    `oto_expected_child` -> this run's own `expected_child_spec_id` space
    (`oto_protection_store.py`'s own `_materialize_close_and_stop` sets
    `identity_source_id = expected["expected_child_spec_id"]` -- never a
    `close_reservation_id`/`trigger_key`). Passed identically for both
    `entry_reservations` and `close_reservations` -- the schema's own CHECK
    only ever permits this type on `close_reservations`, so passing this
    domain for `entry_reservations` is harmless (never matches a real row
    there) rather than a second, weaker rule per table.

    A row whose own `identity_source_type` is populated but is none of
    the four schema-permitted values is corruption this module cannot
    positively resolve to any owner at all -- rather than silently treat
    it as unrelated, every candidate in this call is marked as carrying
    authority, the identical all-or-nothing fail-closed contract
    `_mark_execution_batches` already applies to a corrupted ledger. This
    is never triggered by `oto_expected_child` itself -- a normal, everyday
    production shape, not corruption -- now that it is one of the four
    known, individually-routed types."""
    for source_type, domain in (
        (_IDENTITY_SOURCE_TRIGGER_SIGNAL_ENVELOPE, trigger_key_owner),
        (_IDENTITY_SOURCE_SAFETY_AUTHORIZATION, safety_authorization_id_owner),
        (_IDENTITY_SOURCE_LEGACY_MIGRATION, self_id_owner),
        (_IDENTITY_SOURCE_OTO_EXPECTED_CHILD, oto_expected_child_owner),
    ):
        values = tuple(domain)
        if not values:
            continue
        rows = _execute_in_chunks(
            conn,
            f"SELECT DISTINCT identity_source_id FROM {table} "
            "WHERE identity_source_type = ? AND identity_source_id IN ({placeholders})",
            values,
            variable_limit=variable_limit,
            counter=counter,
            prefix_params=(source_type,),
            scan_sql=(
                f"SELECT DISTINCT identity_source_id FROM {table} WHERE identity_source_type = ?"
            ),
        )
        for row in rows:
            authority.add(domain[row[0]])

    if counter is not None:
        counter.queries += 1
    # The three known-type literals are hardcoded module constants, never
    # candidate/row-derived values -- inlined directly (never bound
    # parameters) so this fixed-shape query never competes with a
    # candidate-scaled `IN (...)` chunk for the connection's own real
    # `variable_limit` (a `variable_limit` as low as 1 -- this module's own
    # tests exercise exactly that -- could never fit 3 bound parameters at
    # all, unlike every candidate-scaled query above, which already
    # accounts for its own bound parameters via `_execute_in_chunks`).
    _known_types_sql_literal = ",".join(f"'{t}'" for t in _KNOWN_IDENTITY_SOURCE_TYPES)
    unknown_type_row = conn.execute(
        f"SELECT 1 FROM {table} WHERE identity_source_type IS NOT NULL "
        f"AND identity_source_type NOT IN ({_known_types_sql_literal}) LIMIT 1"
    ).fetchone()
    if unknown_type_row is not None:
        authority.update(trigger_key_owner.values())


def _load_owned_column(
    conn: sqlite3.Connection,
    select_column: str,
    table: str,
    filter_column: str,
    owner_by_filter_value: dict[str, str],
    *,
    variable_limit: int,
    counter: QueryCounter | None,
) -> dict[str, str]:
    """Loads the real `select_column` value for every row whose own
    `filter_column` is owned, and returns `{select_column_value: owner}` --
    a genuine, queried ownership map (never a deterministic guess) for a
    column that is not itself derivable from any candidate identity (a
    broker-opaque `fill_id`, or a `position_episode_id`/`protective_stop_id`
    minted outside the OTO-parented deterministic scheme)."""
    values = tuple(owner_by_filter_value)
    if not values:
        return {}
    rows = _execute_in_chunks(
        conn,
        f"SELECT {select_column}, {filter_column} FROM {table} "
        f"WHERE {filter_column} IN ({{placeholders}})",
        values,
        variable_limit=variable_limit,
        counter=counter,
    )
    return {row[0]: owner_by_filter_value[row[1]] for row in rows}


def _mark_attributed_tables(
    conn: sqlite3.Connection,
    attribution_tables: tuple[tuple[str, str, str], ...],
    attributions: tuple[tuple[str, dict[str, str]], ...],
    authority: set[str],
    *,
    variable_limit: int,
    counter: QueryCounter | None,
) -> None:
    """Sweeps every `(table, table_column, id_column)` in `attribution_tables`
    for each `(attributed_table_name, owner_by_self_id)` pair in
    `attributions`: a row surviving only as an archived/quarantined/repair-
    verification/operator-action record of another table's own primary key
    (or a candidate's own `trigger_key` directly, for `operator_actions`) is
    still attributed to its owning candidate by that recorded `(table,
    id)` pair -- proof from the schema's own authoritative attribution,
    never a guessed join through a non-deterministic middle key."""
    for attributed_table, owner_by_value in attributions:
        values = tuple(owner_by_value)
        if not values:
            continue
        for table, table_column, id_column in attribution_tables:
            rows = _execute_in_chunks(
                conn,
                f"SELECT DISTINCT {id_column} FROM {table} "
                f"WHERE {table_column} = ? AND {id_column} IN ({{placeholders}})",
                values,
                variable_limit=variable_limit,
                counter=counter,
                prefix_params=(attributed_table,),
                scan_sql=f"SELECT DISTINCT {id_column} FROM {table} WHERE {table_column} = ?",
            )
            for row in rows:
                authority.add(owner_by_value[row[0]])


def _mark_execution_batches(
    conn: sqlite3.Connection,
    *,
    order_owner: dict[str, str],
    fill_owner: dict[str, str],
    episode_owner: dict[str, str],
    stop_owner: dict[str, str],
    authority: set[str],
    counter: QueryCounter | None,
) -> None:
    """Reuses `execution_batch_receipt._receipt_from_row`'s own full
    canonical reconstruction -- rebuilding every JSON projection column,
    not merely `accepted_order_ids_json`, and verifying each row's own
    `canonical_json`/`batch_id` agreement -- exactly once across all rows.
    Each projection is checked only against its own genuine identity
    domain, never a shared, undifferentiated identity set:
    `accepted_order_ids` against real `client_order_id`s (`order_owner`);
    `accepted_fill_ids`/`newly_applied_fill_ids` against genuinely loaded,
    broker-opaque `fill_id`s (`fill_owner`); `materialized_episode_ids`/
    `closed_episode_ids` against deterministic-or-loaded `position_episode_
    id`s (`episode_owner`); `materialized_protective_stop_ids` against
    deterministic-or-loaded `protective_stop_id`s (`stop_owner`). Any
    single malformed/noncanonical row fails the whole sweep closed: every
    candidate across every domain is treated as carrying authority,
    matching this module's existing all-or-nothing fail-closed contract
    for a corrupted ledger.

    `replay=False`: `_receipt_from_row(row, replay=True)` deliberately
    zeroes `newly_applied_fill_ids` to model a live caller's "exact zero-
    DML replay" outcome -- passing that flag here for a bare read
    authenticated a persisted row's own `newly_applied_fill_ids_json` right
    off the persisted content, then silently discarded the very field it
    just verified. `replay=False` returns the row's real persisted
    `newly_applied_fill_ids` -- this reader never performed any DML
    itself, live or replayed."""
    domains = (order_owner, fill_owner, episode_owner, stop_owner)
    if not any(domains):
        return
    if counter is not None:
        counter.queries += 1
    for row in conn.execute("SELECT * FROM execution_batches").fetchall():
        try:
            receipt = _receipt_from_row(row, replay=False)
        except ExecutionLifecycleConflictError:
            for owner in domains:
                authority.update(owner.values())
            return
        for identity_value in receipt.accepted_order_ids:
            if identity_value in order_owner:
                authority.add(order_owner[identity_value])
        for identity_value in (*receipt.accepted_fill_ids, *receipt.newly_applied_fill_ids):
            if identity_value in fill_owner:
                authority.add(fill_owner[identity_value])
        for identity_value in (*receipt.materialized_episode_ids, *receipt.closed_episode_ids):
            if identity_value in episode_owner:
                authority.add(episode_owner[identity_value])
        for identity_value in receipt.materialized_protective_stop_ids:
            if identity_value in stop_owner:
                authority.add(stop_owner[identity_value])


def _risk_last_trade_outcome_names_a_genuine_unrelated_episode(
    conn: sqlite3.Connection,
    position_episode_id: str,
    *,
    strategy_id: str,
    symbol: str,
    outcome_closed_at: str,
    counter: QueryCounter | None,
) -> bool:
    """Codex review: an outcome row not resolvable through `episode_owner`
    (no candidate in *this* call owns its episode) is not automatically
    ambiguous -- it may simply name a real, valid, already fully-resolved
    historical episode belonging to a genuinely different reservation/
    trigger this call was never asked about at all (a legitimate,
    unrelated predecessor for the same `(strategy_id, symbol)`). True only
    when `position_episode_id` names a real `position_episodes` row, for
    this exact `(strategy_id, symbol)` (never a mismatched one -- that
    would itself be corruption, not a genuine predecessor), whose own
    `opening_entry_reservation_id` resolves, in turn, to a real `entry_
    reservations` row naming a real `triggers` row. Any break in that
    chain -- a missing episode row, a strategy/symbol mismatch, a NULL or
    dangling `opening_entry_reservation_id`, or a dangling `trigger_key`
    -- is genuine, unresolvable corruption/ambiguity this function's own
    caller must still fail closed on, never silently waved through as "just
    unrelated."

    Independent review, Finding 2: a genuine unrelated predecessor must
    also be an actually-*completed* historical trade, never merely an
    episode row whose identity chain happens to resolve. `position_
    episodes` carries no CHECK tying `state`/`closed_at` together -- only
    the sole production writer's own atomicity does
    (`execution_lifecycle_store.py`'s closing `UPDATE position_episodes
    SET state='CLOSED', closed_at=?` always sets both together, exactly
    once, only when every share of the entry's own fills is genuinely
    exited) -- so this function itself must require `state = 'CLOSED'`, a
    non-NULL `closed_at`, and that `closed_at` to agree, exactly, with
    this outcome row's own claimed `closed_at` (`outcome_closed_at`). An
    `OPEN` episode, a `CLOSED` episode with a NULL `closed_at` (dangling
    closure evidence no CHECK forbids), or a `CLOSED` episode whose real
    `closed_at` disagrees with the outcome's own claim, is genuine,
    unresolvable incoherence between the two rows -- never proof of an
    unrelated trade -- and must fail closed exactly like a missing
    episode.

    Never candidate-scaled: `risk_last_trade_outcome`'s own PRIMARY KEY is
    `(strategy_id, symbol)`, so at most one row exists per pair this is
    ever called for -- these are point lookups at the same `(strategy_id,
    symbol)`-pair granularity the caller's own loop already uses, not a
    per-candidate cost."""
    if counter is not None:
        counter.queries += 1
    episode_row = conn.execute(
        "SELECT opening_entry_reservation_id, strategy_id, symbol, state, closed_at "
        "FROM position_episodes WHERE position_episode_id = ?",
        (position_episode_id,),
    ).fetchone()
    if episode_row is None:
        return False
    if episode_row["strategy_id"] != strategy_id or episode_row["symbol"] != symbol:
        return False
    if episode_row["state"] != "CLOSED":
        return False
    if episode_row["closed_at"] is None or episode_row["closed_at"] != outcome_closed_at:
        return False
    opening_entry_reservation_id = episode_row["opening_entry_reservation_id"]
    if opening_entry_reservation_id is None:
        return False
    if counter is not None:
        counter.queries += 1
    entry_row = conn.execute(
        "SELECT trigger_key FROM entry_reservations WHERE entry_reservation_id = ?",
        (opening_entry_reservation_id,),
    ).fetchone()
    if entry_row is None:
        return False
    if counter is not None:
        counter.queries += 1
    trigger_row = conn.execute(
        "SELECT 1 FROM triggers WHERE trigger_key = ? LIMIT 1", (entry_row["trigger_key"],)
    ).fetchone()
    return trigger_row is not None


def _mark_unresolvable_risk_last_trade_outcomes(
    conn: sqlite3.Connection,
    identities: list[SignalIdentity],
    episode_owner: dict[str, str],
    authority: set[str],
    *,
    variable_limit: int,
    counter: QueryCounter | None,
) -> None:
    """Finding 5: `risk_last_trade_outcome` rows are never deleted, so a row
    can outlive its own `position_episodes` row entirely, or survive a
    corrupted `opening_entry_reservation_id` link -- at that point its own
    `position_episode_id` is a truly opaque, non-deterministic value no
    identity scheme (deterministic or loaded) can positively resolve.
    `_mark_by_column`'s ordinary `episode_owner` sweep only ever attributes
    a row it *can* resolve; a row it cannot resolve is silently invisible
    to it, which would be a false-inert result for a row that may well
    belong to this exact candidate.

    Rather than infer "unresolved therefore unrelated", any outcome row
    that (a) shares a candidate's own `(strategy_id, symbol)`, (b) cannot
    be resolved through `episode_owner`, (c) closed at or before that
    candidate's own `decision_time` -- the only rows that could possibly be
    causally antecedent to it -- and (d) does not itself independently
    resolve to a genuine, unrelated, already-fully-verified episode/entry/
    trigger graph (`_risk_last_trade_outcome_names_a_genuine_unrelated_
    episode`; Codex review -- a valid unrelated historical predecessor for
    the same `(strategy_id, symbol)` must never falsely mark a later,
    wholly unrelated candidate) -- marks that candidate as carrying
    authority. This never sweeps a `(strategy_id, symbol)` pair no
    candidate in this call owns, and never an outcome that closed strictly
    after the candidate's own signal (which could not possibly be
    causally related to it); genuine ambiguity among the remainder (a
    truly missing episode, or any break in its own opening-link chain)
    still fails closed rather than being silently swept aside.

    This query's own fixed 2-parameter `WHERE` clause is itself bounded by
    `variable_limit` (never candidate-scaled) -- at the degenerate
    `variable_limit < 2` floor, the identical documented in-memory-scan
    fallback `_execute_in_chunks` uses elsewhere in this module applies
    here too: the whole table is read once and filtered in Python, bounded
    by table size, never silently exceeding the connection's real limit."""
    pairs = {(identity.strategy_id, identity.symbol) for identity in identities}
    for strategy_id, symbol in pairs:
        if counter is not None:
            counter.queries += 1
        if variable_limit >= 2:
            rows = conn.execute(
                "SELECT position_episode_id, closed_at FROM risk_last_trade_outcome "
                "WHERE strategy_id = ? AND symbol = ?",
                (strategy_id, symbol),
            ).fetchall()
        else:
            rows = [
                row
                for row in conn.execute(
                    "SELECT position_episode_id, closed_at, strategy_id, symbol "
                    "FROM risk_last_trade_outcome"
                ).fetchall()
                if row["strategy_id"] == strategy_id and row["symbol"] == symbol
            ]
        unresolved_closed_ats = [
            datetime.fromisoformat(row["closed_at"])
            for row in rows
            if row["position_episode_id"] not in episode_owner
            and not _risk_last_trade_outcome_names_a_genuine_unrelated_episode(
                conn,
                row["position_episode_id"],
                strategy_id=strategy_id,
                symbol=symbol,
                outcome_closed_at=row["closed_at"],
                counter=counter,
            )
        ]
        if not unresolved_closed_ats:
            continue
        for identity in identities:
            if identity.strategy_id != strategy_id or identity.symbol != symbol:
                continue
            if any(closed_at <= identity.decision_time for closed_at in unresolved_closed_ats):
                authority.add(identity.trigger_key)


def build_zero_downstream_authority_index(
    conn: sqlite3.Connection,
    *,
    identities: Iterable[SignalIdentity],
    config_dir: Path,
    query_counter: QueryCounter | None = None,
    exclusions: tuple[TerminalRejectedEnterExclusion, ...] = (),
    current_policy_hash: str | None = None,
) -> ZeroDownstreamAuthorityIndex:
    """Preload one comprehensive zero-downstream-authority index covering
    every `identities` candidate at once. See module docstring for the
    complexity contract. `query_counter`, if supplied, is incremented once
    per SQL statement this preload issues. `current_policy_hash`, if
    supplied, is used verbatim instead of reloading/reparsing
    `config/risk.yaml` -- a caller that already holds a freshly-computed
    hash (e.g. a prior call to this same function within the same window)
    must reuse it rather than pay the cost again.

    `exclusions` (empty for every ordinary caller -- the unparameterized
    sweep every existing consumer already relies on is byte-identical) is
    consumed only by `authenticate_terminal_policy_rejected_enter`/`_batch`'s
    own recheck call: each `TerminalRejectedEnterExclusion` subtracts
    exactly one already-authenticated `risk_evaluation_attempts`/`risk_
    evaluation_evidence` row (by its own `attempt_id`) and exactly one
    already-authenticated `admission_verdicts` row (by its own `verdict_id`)
    from what counts as authority for that one candidate, keyed by that
    candidate's own `trigger_key` -- never a table, a trigger_key wholesale,
    or an owner-map *value*. Batch exact-row exclusion redesign (independent
    review rejection): `admission_verdicts.attempt_id` carries no UNIQUE
    constraint (`phase7e_admission_verdict_schema.py`), so a candidate's own
    attempt_id value is never removed from the search domain used to sweep
    `admission_verdicts` by that column -- doing so would silently stop
    searching for a genuinely different, foreign verdict row that happens to
    reuse the same attempt_id, real additional authority (something else
    derived a second verdict from the same attempt). Every domain is always
    swept in full against the full owner map; only the one already-
    authenticated physical row per candidate -- identified by its own real
    primary key -- is ever skipped, and only for that same candidate.

    Attempt-6 remediation (root cause): `admission_verdict_atr_evidence`/
    `admission_verdict_atr_stable_identity` are the one exception to "never
    excludable" -- they are ordinary, atomic 1:1 verdict projections
    (`risk_context_service.py`'s own `_persist_verdict_using_connection`
    writes them together with `admission_verdicts` itself whenever ATR
    sizing ran before the rejecting guard), already reproduced and
    authenticated as part of the verdict's own canonical content by
    `reconstruct_and_authenticate_admission_verdict_row` during graph
    authentication -- so the identical row-specific `verdict_id` exclusion
    already applied to `admission_verdicts` is safe for these two companion
    tables too. Never applied to `executable_entry_specs`/`executable_
    entry_protective_specs`' own independent `verdict_id` checks (a REJECTED
    verdict's own `entry_reservation_id`/`contingent_authorization_id` are
    both NULL, so either row existing at all is genuine, unexplained
    capital exposure, never routine), to `trigger_integrity_holds.
    observing_attempt_id`/`observed_terminal_evaluation_id`, nor to either
    archive-table or `operator_actions` attribution (including against
    `admission_verdict_atr_evidence`/`admission_verdict_atr_stable_identity`
    themselves, by their own real `verdict_id` primary key): an integrity-
    hold observation or an operator action targeting the exact allowed
    attempt/verdict is still genuine, additional authority this exact
    excusal must never absorb."""
    identities = list(identities)
    variable_limit = _sql_variable_limit(conn)
    trigger_keys = tuple(sorted({identity.trigger_key for identity in identities}))
    authority: set[str] = set()
    excluded_attempt_id_by_trigger_key = {
        exclusion.trigger_key: exclusion.attempt_id for exclusion in exclusions
    }
    excluded_verdict_id_by_trigger_key = {
        exclusion.trigger_key: exclusion.verdict_id for exclusion in exclusions
    }
    _mark_trigger_key_tables(
        conn,
        trigger_keys,
        authority,
        variable_limit=variable_limit,
        counter=query_counter,
        excluded_attempt_id_by_trigger_key=excluded_attempt_id_by_trigger_key,
        excluded_verdict_id_by_trigger_key=excluded_verdict_id_by_trigger_key,
    )

    trigger_key_owner: dict[str, str] = {}
    trigger_id_owner: dict[str, str] = {}
    canonical_identity_owner: dict[str, str] = {}
    client_order_id_owner: dict[str, str] = {}
    entry_reservation_id_owner: dict[str, str] = {}
    close_reservation_id_owner: dict[str, str] = {}
    protective_stop_id_owner: dict[str, str] = {}
    oto_position_episode_id_owner: dict[str, str] = {}
    verdict_id_owner: dict[str, str] = {}
    expected_child_spec_id_owner: dict[str, str] = {}
    safety_authorization_id_owner: dict[str, str] = {}
    hold_id_owner: dict[str, str] = {}
    executable_entry_spec_id_owner: dict[str, str] = {}
    executable_entry_protective_spec_id_owner: dict[str, str] = {}
    cpa_id_owner: dict[str, str] = {}

    for identity in identities:
        canonical_identity = build_canonical_identity(
            identity.strategy_id, identity.symbol, identity.side, identity.decision_time
        )
        client_order_id = generate_client_order_id(
            identity.strategy_id, identity.symbol, identity.side, identity.decision_time
        )
        descendant_identity = f"{client_order_id}|stop_child"
        entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
        verdict_id = build_admission_verdict_id(identity.trigger_key)
        expected_child_spec_id = build_expected_child_spec_id(client_order_id, _STOP_CHILD_ROLE)
        close_reservation_id = build_oto_close_reservation_id(expected_child_spec_id)
        protective_stop_id = build_oto_protective_stop_id(expected_child_spec_id)
        oto_position_episode_id = build_oto_position_episode_id(client_order_id)
        hold_id = build_control_liquidation_hold_id(identity.trigger_key)
        safety_authorization_id = build_safety_authorization_id(hold_id)
        safety_client_order_id = build_expected_client_order_id_for_safety_authorization(
            safety_authorization_id
        )
        executable_entry_spec_id = build_executable_entry_spec_id(identity.trigger_key)
        executable_entry_protective_spec_id = build_executable_entry_protective_spec_id(
            identity.trigger_key
        )
        # Finding 2: `contingent_protective_authorizations.contingent_
        # authorization_id` is minted as `f"cpa-{entry_reservation_id}"`
        # (`store.py`'s own `_convert_or_release_contingent_protection`)
        # -- deterministic from the entry_reservation_id alone, checked
        # even when `entry_reservation_id`'s own FK column on the CPA row
        # is corrupted.
        cpa_id = f"cpa-{entry_reservation_id}"

        trigger_key_owner[identity.trigger_key] = identity.trigger_key
        canonical_identity_owner[canonical_identity] = identity.trigger_key
        canonical_identity_owner[descendant_identity] = identity.trigger_key
        client_order_id_owner[client_order_id] = identity.trigger_key
        client_order_id_owner[safety_client_order_id] = identity.trigger_key
        entry_reservation_id_owner[entry_reservation_id] = identity.trigger_key
        close_reservation_id_owner[close_reservation_id] = identity.trigger_key
        protective_stop_id_owner[protective_stop_id] = identity.trigger_key
        oto_position_episode_id_owner[oto_position_episode_id] = identity.trigger_key
        verdict_id_owner[verdict_id] = identity.trigger_key
        expected_child_spec_id_owner[expected_child_spec_id] = identity.trigger_key
        safety_authorization_id_owner[safety_authorization_id] = identity.trigger_key
        hold_id_owner[hold_id] = identity.trigger_key
        executable_entry_spec_id_owner[executable_entry_spec_id] = identity.trigger_key
        executable_entry_protective_spec_id_owner[executable_entry_protective_spec_id] = (
            identity.trigger_key
        )
        cpa_id_owner[cpa_id] = identity.trigger_key
        # Codex review: `triggers`' own real primary key is `trigger_id`
        # (`schema.py`: `trigger_id TEXT PRIMARY KEY`, `trigger_key TEXT
        # NOT NULL UNIQUE` -- a sibling column, never the PK itself),
        # deterministic from `trigger_key` alone as `f"trg-id-{trigger_
        # key}"` (the identical scheme every real writer uses --
        # `phase7b_signal_intake_store.py`'s own `trigger_id=f"trg-id-
        # {trigger_key}"`). `operator_actions.target_table = 'triggers'`
        # rows are attributed by this real PK below, never by the
        # candidate's own `trigger_key` (which the table's schema never
        # uses as an identity for this purpose).
        trigger_id_owner[f"trg-id-{identity.trigger_key}"] = identity.trigger_key

    # Genuine, loaded ownership (Finding 3/5): several real identity spaces
    # are only *deterministic* for the OTO-parented shape this module's own
    # candidate is built from -- a real graph can equally mint them through
    # an ordinary, non-OTO admission path, where the only way to attribute
    # the real row back to a candidate is to load it via the candidate's
    # own already-known deterministic identity (`entry_reservation_id`,
    # `trigger_key`, `expected_child_spec_id`), never to guess or
    # reconstruct the target identity itself. Computed once, before any
    # column sweep, so every sweep below -- direct columns, archive/
    # operator-action attribution, and batch-projection domains alike --
    # shares the identical, comprehensive ownership.
    def _load(
        select_column: str, table: str, filter_column: str, owner: dict[str, str]
    ) -> dict[str, str]:
        return _load_owned_column(
            conn,
            select_column,
            table,
            filter_column,
            owner,
            variable_limit=variable_limit,
            counter=query_counter,
        )

    close_reservation_id_owner_all = dict(close_reservation_id_owner)
    close_reservation_id_owner_all.update(
        {
            row[0]: row[1]
            for row in _execute_in_chunks(
                conn,
                "SELECT close_reservation_id, trigger_key FROM close_reservations "
                "WHERE trigger_key IN ({placeholders})",
                trigger_keys,
                variable_limit=variable_limit,
                counter=query_counter,
            )
        }
    )
    oto_child_client_order_id_owner = _load(
        "child_client_order_id",
        "oto_children",
        "expected_child_spec_id",
        expected_child_spec_id_owner,
    )
    order_owner = {**client_order_id_owner, **oto_child_client_order_id_owner}
    fill_owner = _load("fill_id", "fills", "client_order_id", order_owner)
    episode_owner = dict(oto_position_episode_id_owner)
    episode_owner.update(
        _load(
            "position_episode_id",
            "position_episodes",
            "opening_entry_reservation_id",
            entry_reservation_id_owner,
        )
    )
    stop_owner = dict(protective_stop_id_owner)
    stop_owner.update(
        _load(
            "protective_stop_id",
            "protective_stops",
            "parent_entry_reservation_id",
            entry_reservation_id_owner,
        )
    )
    attempt_id_owner = _load(
        "attempt_id", "risk_evaluation_attempts", "trigger_key", trigger_key_owner
    )
    plan_id_owner = _load("plan_id", "execution_plans", "trigger_key", trigger_key_owner)
    # `risk_decision_evaluation_log`'s own primary key is `evaluation_id`,
    # never `trigger_key` (Finding 2: an earlier `operator_actions`
    # attribution wrongly used `trigger_key_owner` for this exact table --
    # a real `operator_actions` row can only ever target this log row by
    # its own real `evaluation_id`). Loaded, never guessed.
    evaluation_id_owner = _load(
        "evaluation_id", "risk_decision_evaluation_log", "trigger_key", trigger_key_owner
    )
    # `execution_plan_steps.step_id` and `cancellation_intents.
    # cancellation_intent_id`/`safety_consumption_evidence.
    # consumption_evidence_id` are each that table's own real primary key,
    # never deterministic from any candidate identity -- loaded via the
    # already-loaded `plan_id_owner`/`order_owner`/`safety_authorization_
    # id_owner` respectively, so `operator_actions` can attribute a genuine
    # target row by its own real PK, not by guessing one.
    step_id_owner = _load("step_id", "execution_plan_steps", "plan_id", plan_id_owner)
    cancellation_intent_id_owner = _load(
        "cancellation_intent_id", "cancellation_intents", "target_client_order_id", order_owner
    )
    consumption_evidence_id_owner = _load(
        "consumption_evidence_id",
        "safety_consumption_evidence",
        "safety_authorization_id",
        safety_authorization_id_owner,
    )
    # protective_exit_handoffs.handoff_id is deterministic from its own
    # strategy_exit_close_reservation_id alone (`build_protective_exit_
    # handoff_id`) -- computed over every loaded/deterministic close-
    # reservation identity a candidate could own (real handoffs are only
    # ever minted from a `strategy_exit`-kind reservation, but computing it
    # for every kind is harmless: a `protective_stop`-kind reservation's
    # derived id simply never matches a real row).
    handoff_id_owner = {
        build_protective_exit_handoff_id(close_reservation_id): trigger_key
        for close_reservation_id, trigger_key in close_reservation_id_owner_all.items()
    }
    # `migration_anomaly_archive.archive_id`/`integrity_hold_targets.
    # target_id`/`integrity_target_repair_verifications.verification_id`
    # are each that table's own real primary key -- loaded via the exact
    # column this module's own `_mark_attributed_tables` sweep above just
    # proved is a real, attributed `original_primary_key`/`target_row_id`
    # (restricted by schema CHECK to entry_reservation_id/close_
    # reservation_id values), so `operator_actions` can attribute one of
    # these audit rows by its own real PK too, never a guessed value.
    reservation_id_owner_all = {**entry_reservation_id_owner, **close_reservation_id_owner_all}
    archive_id_owner = _load(
        "archive_id", "migration_anomaly_archive", "original_primary_key", reservation_id_owner_all
    )
    # Independent review, Finding 3: `integrity_hold_targets.hold_id` is a
    # real, NOT NULL FK to this candidate's own deterministic `hold_id` --
    # an independent alternate-owner column, checked in addition to the
    # pre-existing `target_row_id`-based load above (never replacing it: a
    # row can be genuinely attributable via either its own `hold_id` or its
    # own `target_row_id`, and a corrupted value in one column must never
    # hide real evidence from the other). Merged so `operator_actions` can
    # attribute this row's own real `target_id` PK even when its own
    # `target_row_id` is corrupted/orphaned, so long as `hold_id` still
    # resolves.
    integrity_target_id_owner = {
        **_load("target_id", "integrity_hold_targets", "target_row_id", reservation_id_owner_all),
        **_load("target_id", "integrity_hold_targets", "hold_id", hold_id_owner),
    }
    repair_verification_id_owner = _load(
        "verification_id",
        "integrity_target_repair_verifications",
        "target_row_id",
        reservation_id_owner_all,
    )

    def _mark(table: str, column: str, owner: dict[str, str]) -> None:
        _mark_by_column(
            conn,
            table,
            column,
            owner,
            authority,
            variable_limit=variable_limit,
            counter=query_counter,
        )

    # Parent-link / FK columns.
    _mark("orders", "canonical_identity", canonical_identity_owner)
    _mark("orders", "client_order_id", client_order_id_owner)
    _mark("fills", "client_order_id", client_order_id_owner)
    _mark("protective_stops", "parent_entry_reservation_id", entry_reservation_id_owner)
    _mark(
        "contingent_protective_authorizations", "entry_reservation_id", entry_reservation_id_owner
    )
    _mark("position_episodes", "opening_entry_reservation_id", entry_reservation_id_owner)
    # Codex review, Finding: `entry_reservations.position_episode_id`/
    # `close_reservations.position_episode_id` are real columns naming the
    # episode this reservation belongs to -- exactly like `protective_
    # stops.position_episode_id`/`contingent_protective_authorizations.
    # position_episode_id` below, already checked -- but were previously
    # never checked here at all. A row whose own `trigger_key` is
    # corrupted but whose `position_episode_id` still names this
    # candidate's own real (loaded-or-deterministic) episode is real
    # evidence.
    _mark("entry_reservations", "position_episode_id", episode_owner)
    _mark("close_reservations", "position_episode_id", episode_owner)
    # Codex review, Finding: `close_reservations.safety_authorization_id`
    # (an additive Phase 7B column, `FINAL_CLOSE_RESERVATIONS_DDL`) names
    # the safety authorization this close reservation was minted under --
    # a real, independent alternate-owner column, never checked here
    # before.
    _mark("close_reservations", "safety_authorization_id", safety_authorization_id_owner)
    _mark("oto_expected_children", "parent_client_order_id", client_order_id_owner)
    _mark("protective_exit_handoffs", "parent_entry_client_order_id", client_order_id_owner)
    _mark("oto_expected_children", "expected_child_spec_id", expected_child_spec_id_owner)
    # Codex review, Finding: `oto_expected_children.contingent_
    # authorization_id` is a real, NOT NULL FK to this candidate's own
    # deterministic CPA row -- a corrupted `parent_client_order_id`/
    # `expected_child_spec_id` must never hide this independent link.
    _mark("oto_expected_children", "contingent_authorization_id", cpa_id_owner)
    _mark("oto_children", "expected_child_spec_id", expected_child_spec_id_owner)
    _mark(
        "oto_expected_child_protective_limits",
        "expected_child_spec_id",
        expected_child_spec_id_owner,
    )
    # Fresh Claude review, Finding 2: this table's own `parent_client_
    # order_id` (UNIQUE, NOT NULL) is a real, independently-derivable
    # client-order-id-space column, exactly like its sibling `oto_
    # expected_children.parent_client_order_id` above -- a corrupted/
    # mislabeled `expected_child_spec_id` must never hide real evidence
    # this candidate's own entry order already has a protective-limits row.
    _mark(
        "oto_expected_child_protective_limits",
        "parent_client_order_id",
        client_order_id_owner,
    )
    # Attempt-6 remediation (root cause): `admission_verdict_atr_evidence`/
    # `admission_verdict_atr_stable_identity` are ordinary, atomic 1:1
    # verdict projections -- written together with `admission_verdicts`
    # itself (`risk_context_service.py`'s own `_persist_verdict_using_
    # connection`) whenever ATR sizing ran before the guard that ultimately
    # rejected the candidate -- never a corruption signal by themselves.
    # `reconstruct_and_authenticate_admission_verdict_row` (consulted
    # earlier, during graph authentication) already reproduces and
    # authenticates these exact companion values as part of the verdict's
    # own canonical content, so the same row-specific `verdict_id`
    # exclusion already applied to `admission_verdicts` itself is safe here
    # too: only the exact, already-authenticated companion row for this
    # candidate's own excluded verdict_id is ever skipped, never a
    # different candidate's real companion row, and never the
    # `operator_actions` attribution against these same tables below
    # (untouched, always authority).
    _mark_by_column_excluding_exact_rows(
        conn,
        "admission_verdict_atr_evidence",
        "verdict_id",
        "verdict_id",
        verdict_id_owner,
        excluded_verdict_id_by_trigger_key,
        authority,
        variable_limit=variable_limit,
        counter=query_counter,
    )
    _mark_by_column_excluding_exact_rows(
        conn,
        "admission_verdict_atr_stable_identity",
        "verdict_id",
        "verdict_id",
        verdict_id_owner,
        excluded_verdict_id_by_trigger_key,
        authority,
        variable_limit=variable_limit,
        counter=query_counter,
    )
    _mark("cancellation_intents", "target_client_order_id", client_order_id_owner)
    _mark("safety_consumption_evidence", "safety_authorization_id", safety_authorization_id_owner)
    _mark("close_reservations", "parent_entry_reservation_id", entry_reservation_id_owner)
    # Finding 5: `risk_last_trade_outcome.position_episode_id` is checked
    # against the *combined* deterministic-or-loaded `episode_owner` first
    # -- never the deterministic-only OTO map alone -- so a surviving
    # outcome row naming a real, resolvable episode still attributes
    # directly. A row this cannot resolve at all (its own episode row
    # missing, or its own opening link corrupted) is never simply
    # skipped: `_mark_unresolvable_risk_last_trade_outcomes` below fails
    # closed on that genuinely opaque remainder instead.
    _mark("risk_last_trade_outcome", "position_episode_id", episode_owner)
    _mark_unresolvable_risk_last_trade_outcomes(
        conn,
        identities,
        episode_owner,
        authority,
        variable_limit=variable_limit,
        counter=query_counter,
    )
    _mark("hold_safety_authorizations", "expected_client_order_id", client_order_id_owner)
    _mark("hold_safety_authorizations", "consumed_client_order_id", client_order_id_owner)
    _mark(
        "hold_safety_authorizations", "linked_close_reservation_id", close_reservation_id_owner_all
    )
    _mark(
        "hold_safety_authorizations",
        "consumed_close_reservation_id",
        close_reservation_id_owner_all,
    )
    _mark(
        "safety_consumption_evidence", "linked_close_reservation_id", close_reservation_id_owner_all
    )
    _mark(
        "safety_consumption_evidence",
        "consumed_by_close_reservation_id",
        close_reservation_id_owner_all,
    )
    _mark("contingent_protective_authorizations", "contingent_authorization_id", cpa_id_owner)
    _mark("executable_entry_specs", "contingent_authorization_id", cpa_id_owner)
    _mark("executable_entry_protective_specs", "contingent_authorization_id", cpa_id_owner)
    _mark("admission_verdicts", "contingent_authorization_id", cpa_id_owner)
    _mark("admission_verdicts", "entry_reservation_id", entry_reservation_id_owner)
    _mark_by_column_excluding_exact_rows(
        conn,
        "admission_verdicts",
        "attempt_id",
        "verdict_id",
        attempt_id_owner,
        excluded_verdict_id_by_trigger_key,
        authority,
        variable_limit=variable_limit,
        counter=query_counter,
    )
    _mark("contingent_protective_authorizations", "position_episode_id", episode_owner)
    _mark("contingent_protective_authorizations", "parent_client_order_id", order_owner)
    _mark("close_reservations", "originating_contingent_authorization_id", cpa_id_owner)
    _mark("close_reservations", "supersedes_close_reservation_id", close_reservation_id_owner_all)
    _mark("protective_stops", "position_episode_id", episode_owner)
    _mark("protective_stops", "close_reservation_id", close_reservation_id_owner_all)
    # `risk_decisions.reservation_id` is polymorphic (its own sibling
    # `reservation_kind` column names which space it is, never trusted
    # uncorrupted) -- checked against both the entry- and the loaded
    # (never deterministic-only) close-reservation identity spaces.
    _mark("risk_decisions", "reservation_id", entry_reservation_id_owner)
    _mark("risk_decisions", "reservation_id", close_reservation_id_owner_all)
    _mark("risk_decisions", "plan_id", plan_id_owner)

    # Finding 3: reservation-row alternate client-order-identity columns --
    # a corrupted/mislabeled `claimed_client_order_id`/`expected_client_
    # order_id` never hides real evidence this candidate's own order was
    # claimed or expected somewhere, independent of the reservation's own
    # `trigger_key`/self-id columns already swept above.
    for reservation_table, self_id_owner in (
        ("entry_reservations", entry_reservation_id_owner),
        ("close_reservations", close_reservation_id_owner_all),
    ):
        _mark(reservation_table, "claimed_client_order_id", client_order_id_owner)
        _mark(reservation_table, "expected_client_order_id", client_order_id_owner)
        _mark_reservation_identity_source(
            conn,
            reservation_table,
            self_id_owner=self_id_owner,
            trigger_key_owner=trigger_key_owner,
            safety_authorization_id_owner=safety_authorization_id_owner,
            oto_expected_child_owner=expected_child_spec_id_owner,
            authority=authority,
            variable_limit=variable_limit,
            counter=query_counter,
        )

    # Finding 3: handoff alternate reservation/stop identity columns.
    _mark(
        "protective_exit_handoffs",
        "strategy_exit_close_reservation_id",
        close_reservation_id_owner_all,
    )
    _mark(
        "protective_exit_handoffs",
        "superseded_close_reservation_id",
        close_reservation_id_owner_all,
    )
    _mark("protective_exit_handoffs", "protective_stop_id", stop_owner)
    _mark("protective_exit_handoffs", "handoff_id", handoff_id_owner)

    # execution_plan_steps.required_reservation_id is polymorphic (entry-kind
    # vs. close-kind) -- checked against both the entry-reservation space
    # and the *loaded* (never deterministic-only) close-reservation space,
    # since a corrupted/mislabeled `required_reservation_kind` must never
    # hide a real match to a genuine, non-OTO close reservation.
    _mark("execution_plan_steps", "required_reservation_id", entry_reservation_id_owner)
    _mark("execution_plan_steps", "required_reservation_id", close_reservation_id_owner_all)

    # Self-identity / alternate-owner columns: a corrupted or mislabeled
    # trigger_key/FK link must never hide a row this module can still
    # attribute by the table's own deterministic primary key.
    _mark("entry_reservations", "entry_reservation_id", entry_reservation_id_owner)
    _mark("trigger_integrity_holds", "hold_id", hold_id_owner)
    # `trigger_integrity_holds.observing_attempt_id`/`observed_terminal_
    # evaluation_id` are real, independent alternate-owner columns (a hold
    # created while observing a provenance conflict elsewhere can still
    # reference this candidate's own attempt/terminal-evaluation row) --
    # never subject to the terminal-policy-rejected-enter recheck's
    # row-specific exclusion, always swept against the full owner map.
    _mark("trigger_integrity_holds", "observing_attempt_id", attempt_id_owner)
    _mark("trigger_integrity_holds", "observed_terminal_evaluation_id", evaluation_id_owner)
    _mark("close_reservations", "close_reservation_id", close_reservation_id_owner)
    _mark("protective_stops", "protective_stop_id", protective_stop_id_owner)
    _mark("position_episodes", "position_episode_id", oto_position_episode_id_owner)
    _mark_by_column_excluding_exact_rows(
        conn,
        "admission_verdicts",
        "verdict_id",
        "verdict_id",
        verdict_id_owner,
        excluded_verdict_id_by_trigger_key,
        authority,
        variable_limit=variable_limit,
        counter=query_counter,
    )
    _mark("executable_entry_specs", "spec_id", executable_entry_spec_id_owner)
    _mark("executable_entry_specs", "entry_reservation_id", entry_reservation_id_owner)
    _mark("executable_entry_specs", "verdict_id", verdict_id_owner)
    _mark("executable_entry_specs", "parent_client_order_id", client_order_id_owner)
    # Codex review, Finding: `executable_entry_specs.canonical_identity`/
    # `executable_entry_protective_specs.canonical_identity` are real
    # columns holding the identical canonical-identity string `orders.
    # canonical_identity` above is already checked against -- a corrupted
    # `spec_id`/`trigger_key`/`entry_reservation_id` must never hide this
    # independent alternate identity.
    _mark("executable_entry_specs", "canonical_identity", canonical_identity_owner)
    _mark("executable_entry_protective_specs", "spec_id", executable_entry_protective_spec_id_owner)
    _mark("executable_entry_protective_specs", "entry_reservation_id", entry_reservation_id_owner)
    _mark("executable_entry_protective_specs", "verdict_id", verdict_id_owner)
    _mark("executable_entry_protective_specs", "parent_client_order_id", client_order_id_owner)
    _mark("executable_entry_protective_specs", "canonical_identity", canonical_identity_owner)
    _mark("protective_exit_handoffs", "target_client_order_id", client_order_id_owner)
    _mark("protective_exit_handoffs", "replacement_client_order_id", client_order_id_owner)
    # Codex review, Finding: this alternate-owner column must be checked
    # against the *combined* deterministic-or-loaded `episode_owner` --
    # never the deterministic-only OTO map alone -- exactly like `risk_
    # last_trade_outcome.position_episode_id` above: a real handoff for a
    # non-OTO-parented (loaded) episode was previously invisible here.
    _mark("protective_exit_handoffs", "position_episode_id", episode_owner)
    _mark("hold_safety_authorizations", "safety_authorization_id", safety_authorization_id_owner)
    # Codex review, Finding: `hold_safety_authorizations.hold_id`/
    # `position_episode_id` are real, NOT NULL FK columns -- a corrupted
    # `trigger_key` (this table is trigger-keyed via `_TRIGGER_KEY_TABLES`
    # above) must never hide these independent alternate-owner links.
    _mark("hold_safety_authorizations", "hold_id", hold_id_owner)
    _mark("hold_safety_authorizations", "position_episode_id", episode_owner)
    # Independent review, Finding 3: `integrity_hold_targets.hold_id` is a
    # real, NOT NULL FK to `trigger_integrity_holds.hold_id` -- an
    # independent alternate-owner column, never merely inferred through
    # this row's own `target_table`/`target_row_id` archive attribution
    # (already swept below via `_mark_attributed_tables`), which a
    # corrupted `target_row_id` -- or a genuinely missing parent
    # `trigger_integrity_holds` row -- would otherwise hide entirely.
    _mark("integrity_hold_targets", "hold_id", hold_id_owner)

    # Archive/audit tables: every table above with a real, deterministic
    # self-identity is also swept as an *attributed* row in migration_
    # anomaly_archive / integrity_hold_targets / integrity_target_repair_
    # verifications, keyed by that other table's own recorded (original_
    # table/target_table, primary_key) pair.
    _mark_attributed_tables(
        conn,
        _ARCHIVE_TABLES,
        (
            ("entry_reservations", entry_reservation_id_owner),
            ("close_reservations", close_reservation_id_owner),
            ("protective_stops", protective_stop_id_owner),
            ("position_episodes", oto_position_episode_id_owner),
            ("orders", client_order_id_owner),
            ("admission_verdicts", verdict_id_owner),
            ("oto_expected_children", expected_child_spec_id_owner),
            ("oto_children", expected_child_spec_id_owner),
            ("hold_safety_authorizations", safety_authorization_id_owner),
            ("executable_entry_specs", executable_entry_spec_id_owner),
            ("executable_entry_protective_specs", executable_entry_protective_spec_id_owner),
        ),
        authority,
        variable_limit=variable_limit,
        counter=query_counter,
    )

    # operator_actions.target_table is not schema-restricted (unlike the
    # archive/repair-evidence tables): an operator action can target any
    # table by name, by that table's own real primary key. This is a
    # complete, reviewable table -> owner-domain mapping, one row per
    # table this module has *any* attributable identity for; each row's
    # own owner map is that table's actual primary key -- never a
    # column that merely happens to be present:
    #   triggers                              -> trigger_id (PK; never
    #                                             trigger_key, which this
    #                                             table carries only as a
    #                                             UNIQUE sibling column,
    #                                             not its primary key)
    #   risk_decisions                        -> trigger_key (PK)
    #   risk_decision_evaluation_log          -> evaluation_id (PK; its
    #                                             own real PK, never
    #                                             trigger_key, which this
    #                                             table does not use as
    #                                             its identity)
    #   risk_evaluation_attempts              -> attempt_id (PK)
    #   risk_evaluation_evidence              -> attempt_id (PK, 1:1)
    #   trigger_signal_envelopes              -> trigger_key (PK)
    #   execution_plans                       -> plan_id (PK)
    #   execution_plan_steps                  -> step_id (PK)
    #   entry_reservations                    -> entry_reservation_id (PK)
    #   close_reservations                    -> close_reservation_id (PK)
    #   contingent_protective_authorizations  -> contingent_authorization_id (PK)
    #   protective_stops                      -> protective_stop_id (PK)
    #   position_episodes                     -> position_episode_id (PK)
    #   orders                                -> client_order_id (PK)
    #   fills                                 -> fill_id (PK)
    #   cancellation_intents                  -> cancellation_intent_id (PK)
    #   safety_consumption_evidence           -> consumption_evidence_id (PK)
    #   admission_verdicts (+ATR companions)  -> verdict_id (PK)
    #   oto_expected_children (+protective
    #     limits)/oto_children                -> expected_child_spec_id (PK)
    #   hold_safety_authorizations            -> safety_authorization_id (PK)
    #   trigger_integrity_holds               -> hold_id (PK)
    #   executable_entry_specs(_protective)   -> spec_id (PK)
    #   protective_exit_handoffs              -> handoff_id (PK)
    #   migration_anomaly_archive             -> archive_id (PK)
    #   integrity_hold_targets                -> target_id (PK)
    #   integrity_target_repair_verifications -> verification_id (PK)
    _mark_attributed_tables(
        conn,
        (("operator_actions", "target_table", "target_id"),),
        (
            ("triggers", trigger_id_owner),
            ("risk_decisions", trigger_key_owner),
            ("risk_decision_evaluation_log", evaluation_id_owner),
            ("risk_evaluation_attempts", attempt_id_owner),
            ("risk_evaluation_evidence", attempt_id_owner),
            ("trigger_signal_envelopes", trigger_key_owner),
            ("execution_plans", plan_id_owner),
            ("execution_plan_steps", step_id_owner),
            ("entry_reservations", entry_reservation_id_owner),
            ("close_reservations", close_reservation_id_owner_all),
            ("contingent_protective_authorizations", cpa_id_owner),
            ("protective_stops", stop_owner),
            ("position_episodes", episode_owner),
            ("orders", order_owner),
            ("fills", fill_owner),
            ("cancellation_intents", cancellation_intent_id_owner),
            ("safety_consumption_evidence", consumption_evidence_id_owner),
            ("admission_verdicts", verdict_id_owner),
            ("admission_verdict_atr_evidence", verdict_id_owner),
            ("admission_verdict_atr_stable_identity", verdict_id_owner),
            ("oto_expected_children", expected_child_spec_id_owner),
            ("oto_children", expected_child_spec_id_owner),
            ("oto_expected_child_protective_limits", expected_child_spec_id_owner),
            ("hold_safety_authorizations", safety_authorization_id_owner),
            ("trigger_integrity_holds", hold_id_owner),
            ("executable_entry_specs", executable_entry_spec_id_owner),
            ("executable_entry_protective_specs", executable_entry_protective_spec_id_owner),
            ("protective_exit_handoffs", handoff_id_owner),
            ("migration_anomaly_archive", archive_id_owner),
            ("integrity_hold_targets", integrity_target_id_owner),
            ("integrity_target_repair_verifications", repair_verification_id_owner),
        ),
        authority,
        variable_limit=variable_limit,
        counter=query_counter,
    )

    # Genuine execution-batch projection domains (fill_id and non-OTO
    # episode/stop identities are never deterministic -- loaded above,
    # never guessed).
    _mark_execution_batches(
        conn,
        order_owner=order_owner,
        fill_owner=fill_owner,
        episode_owner=episode_owner,
        stop_owner=stop_owner,
        authority=authority,
        counter=query_counter,
    )

    return ZeroDownstreamAuthorityIndex(
        trigger_keys_with_authority=frozenset(authority),
        current_policy_hash=(
            current_policy_hash
            if current_policy_hash is not None
            else current_authoritative_policy_hash(config_dir)
        ),
    )
