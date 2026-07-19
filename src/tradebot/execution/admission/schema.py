"""Phase 7 admission-layer schema: all 22 tables from the architecture
review (v5, v5.1, and the Phase 7A implementation corrections), created in
the *same* SQLite file as execution/journal.py's `orders`/`fills` tables —
required so T2a/T2b (and, in later phases, T4/T7) can write a journal
order row and an admission row inside one atomic transaction.

All monetary/quantity/price columns are scaled INTEGER (core.scaled_decimal)
with an explicit, independently-tracked *_scale column alongside — never a
SQLite REAL, and never one shared scale reused across quantity/price/money
(architecture review item 8). Every table declares its own PRIMARY KEY,
FOREIGN KEY, and UNIQUE constraints explicitly; nothing here is an "if
needed" placeholder (item 13). PRAGMA foreign_keys=ON must be set on the
connection before executing this (see core.sqlite_util.open_connection) —
this module does not set it itself, so it composes correctly with a
caller who has already opened the connection.

Table creation order mostly follows a topological sort of the FOREIGN KEY
graph for readability, but is **not** strictly topological (Phase 7A audit
amendment, item 9, correcting this docstring's earlier claim):
`risk_decisions.plan_id` forward-references `execution_plans(plan_id)`,
a table created later in this same script. SQLite does not validate
FOREIGN KEY targets at CREATE TABLE time — only `PRAGMA foreign_key_check`
(run by `tests/test_admission_schema.py`) validates the whole graph — so
this forward reference is harmless, but it means no caller should rely on
"declared before" as a proxy for "referenced by."
"""

from __future__ import annotations

import sqlite3

from tradebot.execution.journal import _SCHEMA as _JOURNAL_SCHEMA

_ADMISSION_SCHEMA = """
-- One row per process boot. Referenced by a startup_protection_sweep
-- Trigger's identity so repeated reconciliation passes within one process
-- lifetime never mint a second sweep trigger.
CREATE TABLE IF NOT EXISTS process_starts (
    process_start_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL
);

-- Generalizes v5's breach_epochs to also cover kill_switch (architecture
-- review item 13) — a manually-triggered control event, not a
-- threshold-crossing one, but sharing the same "one epoch, many possible
-- liquidation-batch members" shape.
CREATE TABLE IF NOT EXISTS control_epochs (
    control_epoch_id TEXT PRIMARY KEY,
    control_type TEXT NOT NULL CHECK (control_type IN
        ('daily_loss_breach', 'drawdown_breach', 'kill_switch')),
    activated_at TEXT NOT NULL,
    deactivated_at TEXT,
    activated_by TEXT,
    UNIQUE (control_type, activated_at)
);

CREATE TABLE IF NOT EXISTS liquidation_batches (
    liquidation_batch_id TEXT PRIMARY KEY,
    control_epoch_id TEXT NOT NULL REFERENCES control_epochs(control_epoch_id),
    created_at TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('OPEN', 'COMPLETE'))
);

-- One row per continuous (strategy_id, symbol) holding period. Minted
-- flat -> non-flat, closed non-flat -> flat. Referenced by
-- entry_reservations/close_reservations/protective_stops/
-- risk_last_trade_outcome for full-history, per-episode accounting.
CREATE TABLE IF NOT EXISTS position_episodes (
    position_episode_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    opened_at TEXT NOT NULL,
    closed_at TEXT,
    state TEXT NOT NULL CHECK (state IN ('OPEN', 'CLOSED')),
    max_attributed_quantity_reached INTEGER NOT NULL DEFAULT 0,
    quantity_scale INTEGER NOT NULL,
    actual_avg_entry_price INTEGER,
    price_scale INTEGER,
    UNIQUE (symbol, strategy_id, opened_at)
);

-- Generalized identity (architecture review item 5): a strategy Signal,
-- a protective-stop breach, a daily-loss/drawdown breach, a kill switch,
-- or a startup protection sweep — one table, one trigger_key namespace,
-- deduplicated via UNIQUE(trigger_key) (core.identity builds trigger_key).
CREATE TABLE IF NOT EXISTS triggers (
    trigger_id TEXT PRIMARY KEY,
    trigger_key TEXT NOT NULL UNIQUE,
    trigger_type TEXT NOT NULL CHECK (trigger_type IN
        ('strategy_signal', 'protective_stop_breach', 'daily_loss_breach',
         'drawdown_breach', 'kill_switch', 'startup_protection_sweep')),
    source_signal_key TEXT,
    control_epoch_id TEXT REFERENCES control_epochs(control_epoch_id),
    liquidation_batch_id TEXT REFERENCES liquidation_batches(liquidation_batch_id),
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS liquidation_batch_members (
    liquidation_batch_id TEXT NOT NULL REFERENCES liquidation_batches(liquidation_batch_id),
    trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),
    symbol TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    PRIMARY KEY (liquidation_batch_id, trigger_key)
);

-- Durable decision lifecycle (architecture review item 4). One row per
-- trigger_key, mutated in place across retries — never re-inserted, which
-- is what makes DEFERRED_RETRYABLE safe (no duplicate reservation/order
-- on a retried evaluation of the same trigger).
CREATE TABLE IF NOT EXISTS risk_decisions (
    trigger_key TEXT PRIMARY KEY REFERENCES triggers(trigger_key),
    state TEXT NOT NULL CHECK (state IN
        ('PENDING_EVALUATION', 'DEFERRED_RETRYABLE', 'ADMITTED', 'EXECUTION_IN_PROGRESS',
         'FINAL_POLICY_REJECTED', 'FINAL_IGNORED', 'FINAL_EXECUTED',
         'INTEGRITY_BLOCKED', 'MANUAL_RESOLUTION_REQUIRED')),
    -- latest_evaluation_id deliberately carries no FOREIGN KEY to
    -- risk_decision_evaluation_log(evaluation_id) (Phase 7A audit
    -- amendment, item 9 — inspected, not just assumed): T1
    -- (AdmissionStore.t1_decision_and_initial_reservation) always inserts
    -- the evaluation_log row before the risk_decisions row referencing it
    -- within the same transaction, so today's only writer is already
    -- FK-safe. But Phase 7B's re-evaluation path (retrying a
    -- DEFERRED_RETRYABLE decision, updating this same row's
    -- latest_evaluation_id in place) is not designed or implemented yet,
    -- and its insertion ordering is not yet guaranteed the same way. A FK
    -- added now could not distinguish "safe because T1 orders it
    -- correctly" from "Phase 7B code not yet written" — so it is left
    -- unconstrained here rather than risk a future correct write being
    -- rejected by a constraint whose safety was never re-verified for the
    -- code path that would actually exercise it.
    latest_evaluation_id TEXT NOT NULL,
    decision_json TEXT,
    reservation_id TEXT,
    reservation_kind TEXT CHECK (reservation_kind IN ('entry', 'close')),
    plan_id TEXT REFERENCES execution_plans(plan_id),
    updated_at TEXT NOT NULL
);

-- Append-only audit of every evaluation attempt for a trigger_key —
-- separate from risk_decisions' single mutable row so the full retry
-- history is never lost to an overwrite.
CREATE TABLE IF NOT EXISTS risk_decision_evaluation_log (
    evaluation_id TEXT PRIMARY KEY,
    trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),
    outcome TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    evaluated_at TEXT NOT NULL
);

-- BUY-side commitment. original/filled/remaining/released are four
-- independently-updated columns (not derived at read time) so the
-- exposure formula only ever sums `remaining_quantity`, never
-- `original_quantity` — the fix for the double-counting bug identified
-- in the architecture review (item 4 of the v4->v5 review cycle).
CREATE TABLE IF NOT EXISTS entry_reservations (
    entry_reservation_id TEXT PRIMARY KEY,
    trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),
    position_episode_id TEXT REFERENCES position_episodes(position_episode_id),
    strategy_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    quantity_scale INTEGER NOT NULL,
    price_scale INTEGER NOT NULL,
    money_scale INTEGER NOT NULL,
    original_quantity INTEGER NOT NULL,
    filled_quantity INTEGER NOT NULL DEFAULT 0,
    remaining_quantity INTEGER NOT NULL,
    released_quantity INTEGER NOT NULL DEFAULT 0,
    max_limit_price INTEGER NOT NULL,
    original_notional INTEGER NOT NULL,
    original_risk_amount INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN
        ('RESERVED', 'CLAIMED', 'SUBMITTED', 'PARTIALLY_FILLED', 'FILLED',
         'RELEASED', 'UNCONFIRMED', 'CANCELLATION_PENDING')),
    claimed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id),
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    released_at TEXT,
    release_reason TEXT,
    CHECK (remaining_quantity >= 0),
    CHECK (filled_quantity + remaining_quantity + released_quantity = original_quantity)
);

-- Distinct from entry_reservations/close_reservations (architecture
-- review item 4): reserves the *right* for a not-yet-existing position's
-- protective stop to later sell up to the entry quantity, since an
-- ordinary close reservation cannot authorize a SELL before a position
-- exists. State machine exactly as specified for Phase 7A:
--   PENDING_ENTRY -> CLAIMED
--   CLAIMED -> PARTIALLY_ACTIVE | FULLY_ACTIVE | RELEASED
--   PARTIALLY_ACTIVE -> FULLY_ACTIVE | CONVERTED | RELEASED | TERMINAL
--   FULLY_ACTIVE -> CONVERTED | TERMINAL
CREATE TABLE IF NOT EXISTS contingent_protective_authorizations (
    contingent_authorization_id TEXT PRIMARY KEY,
    entry_reservation_id TEXT NOT NULL UNIQUE
        REFERENCES entry_reservations(entry_reservation_id),
    position_episode_id TEXT REFERENCES position_episodes(position_episode_id),
    parent_client_order_id TEXT REFERENCES orders(client_order_id),
    symbol TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    quantity_scale INTEGER NOT NULL,
    authorized_quantity INTEGER NOT NULL,
    activated_quantity INTEGER NOT NULL DEFAULT 0,
    released_quantity INTEGER NOT NULL DEFAULT 0,
    converted_quantity INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL CHECK (state IN
        ('PENDING_ENTRY', 'CLAIMED', 'PARTIALLY_ACTIVE', 'FULLY_ACTIVE',
         'CONVERTED', 'RELEASED', 'TERMINAL')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK (activated_quantity <= authorized_quantity),
    CHECK (released_quantity <= authorized_quantity),
    CHECK (activated_quantity + released_quantity <= authorized_quantity),
    CHECK (converted_quantity <= activated_quantity)
);

-- SELL-side commitment. One ledger for every kind of close — strategy
-- exit, protective stop, daily-loss/drawdown liquidation, pending-entry
-- partial-fill close — so a protective stop's resting order and a
-- strategy exit's SELL both draw against the same closable_ceiling and
-- can never double-claim the same shares (architecture review item 1).
CREATE TABLE IF NOT EXISTS close_reservations (
    close_reservation_id TEXT PRIMARY KEY,
    trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),
    position_episode_id TEXT NOT NULL REFERENCES position_episodes(position_episode_id),
    parent_entry_reservation_id TEXT REFERENCES entry_reservations(entry_reservation_id),
    originating_contingent_authorization_id TEXT
        REFERENCES contingent_protective_authorizations(contingent_authorization_id),
    reservation_kind TEXT NOT NULL CHECK (reservation_kind IN
        ('strategy_exit', 'protective_stop', 'daily_loss_liquidation',
         'drawdown_liquidation', 'pending_entry_partial_close')),
    strategy_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    quantity_scale INTEGER NOT NULL,
    price_scale INTEGER NOT NULL,
    requested_quantity INTEGER NOT NULL,
    granted_quantity INTEGER NOT NULL,
    filled_quantity INTEGER NOT NULL DEFAULT 0,
    remaining_quantity INTEGER NOT NULL,
    released_quantity INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL CHECK (state IN
        ('RESERVED', 'CLAIMED', 'SUBMITTED', 'PARTIALLY_FILLED', 'FILLED',
         'RELEASED', 'UNCONFIRMED', 'CANCELLATION_PENDING')),
    claimed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id),
    supersedes_close_reservation_id TEXT REFERENCES close_reservations(close_reservation_id),
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    released_at TEXT,
    release_reason TEXT,
    CHECK (remaining_quantity >= 0),
    CHECK (granted_quantity <= requested_quantity),
    CHECK (filled_quantity + remaining_quantity + released_quantity = granted_quantity)
);

-- Ties a protective stop to its episode, its parent entry, and its own
-- close_reservations row (which is what actually reserves the shares —
-- see close_reservations docstring above). PARTIAL_COVERAGE and
-- TRIGGERED_UNFILLED must never be treated as fully protected by any
-- caller (architecture review item 14) — the schema does not encode this
-- itself (a CHECK cannot express "the caller must branch correctly"), but
-- the state vocabulary makes the distinction representable.
CREATE TABLE IF NOT EXISTS protective_stops (
    protective_stop_id TEXT PRIMARY KEY,
    position_episode_id TEXT NOT NULL REFERENCES position_episodes(position_episode_id),
    parent_entry_reservation_id TEXT NOT NULL
        REFERENCES entry_reservations(entry_reservation_id),
    close_reservation_id TEXT NOT NULL UNIQUE REFERENCES close_reservations(close_reservation_id),
    protection_mode TEXT NOT NULL CHECK (protection_mode IN
        ('oto_stop_attached', 'post_fill_best_effort_broker_stop',
         'post_fill_best_effort_synthetic')),
    state TEXT NOT NULL CHECK (state IN
        ('PENDING_ENTRY_FILL', 'PENDING', 'ACTIVE', 'PARTIAL_COVERAGE',
         'TRIGGERED_UNFILLED', 'REJECTED', 'REPLACE_PENDING',
         'REPLACE_AMBIGUOUS', 'CANCELED', 'SUPERSEDED')),
    stop_price INTEGER NOT NULL,
    limit_price INTEGER,
    price_scale INTEGER NOT NULL,
    covered_quantity INTEGER NOT NULL DEFAULT 0,
    quantity_scale INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);

-- T2a's output: everything about the intended OTO stop-loss child except
-- its identity, which cannot exist before Alpaca assigns it (Phase 7A
-- Step 0 spike finding — the child's client_order_id is broker-generated,
-- not caller-derivable). expected_child_spec_id is deterministic
-- (core.identity.build_expected_child_spec_id) so recovery after a crash
-- can look up "what were we expecting" without depending on anything
-- that might not have survived the crash.
CREATE TABLE IF NOT EXISTS oto_expected_children (
    expected_child_spec_id TEXT PRIMARY KEY,
    parent_client_order_id TEXT NOT NULL UNIQUE REFERENCES orders(client_order_id),
    contingent_authorization_id TEXT NOT NULL
        REFERENCES contingent_protective_authorizations(contingent_authorization_id),
    symbol TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side = 'sell'),
    max_quantity INTEGER NOT NULL,
    quantity_scale INTEGER NOT NULL,
    stop_price INTEGER NOT NULL,
    price_scale INTEGER NOT NULL,
    order_type TEXT NOT NULL CHECK (order_type IN ('stop', 'stop_limit')),
    time_in_force TEXT NOT NULL,
    created_at TEXT NOT NULL
);

-- T2b's output. Presence of a row = resolved; absence = unresolved
-- (architecture review, this implementation round). child_client_order_id
-- is NOT NULL and UNIQUE — a row is only ever inserted once resolution
-- evidence exists, never as a placeholder. broker_child_order_id is
-- deliberately NOT duplicated here — it lives on the referenced child's
-- own `orders` row, so there is exactly one place it can drift from the
-- truth (this implementation round's explicit correction).
CREATE TABLE IF NOT EXISTS oto_children (
    expected_child_spec_id TEXT PRIMARY KEY
        REFERENCES oto_expected_children(expected_child_spec_id),
    child_client_order_id TEXT NOT NULL UNIQUE REFERENCES orders(client_order_id),
    resolved_at TEXT NOT NULL,
    last_nested_check_at TEXT,
    reconciliation_evidence_json TEXT
);

CREATE TABLE IF NOT EXISTS execution_plans (
    plan_id TEXT PRIMARY KEY,
    trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),
    created_at TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('ACTIVE', 'DONE', 'FAILED'))
);

CREATE TABLE IF NOT EXISTS execution_plan_steps (
    step_id TEXT PRIMARY KEY,
    plan_id TEXT NOT NULL REFERENCES execution_plans(plan_id),
    step_index INTEGER NOT NULL,
    step_type TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    -- required_reservation_id is intentionally NOT a FOREIGN KEY (Phase 7A
    -- audit amendment, item 9, documenting a deliberate omission): it is
    -- polymorphic, pointing at entry_reservations.entry_reservation_id
    -- when required_reservation_kind = 'entry' and at
    -- close_reservations.close_reservation_id when 'close'. SQLite has no
    -- way to express a FOREIGN KEY conditional on a sibling column's
    -- value, and a single REFERENCES clause naming one table would
    -- silently accept a garbage value for the other kind rather than
    -- catch it. The (id, kind) pair is validated at the application layer
    -- (AdmissionStore), not the schema layer.
    required_reservation_id TEXT,
    required_reservation_kind TEXT CHECK (required_reservation_kind IN ('entry', 'close')),
    state TEXT NOT NULL CHECK (state IN
        ('PENDING', 'IN_PROGRESS', 'DONE', 'FAILED', 'UNCONFIRMED')),
    max_permitted_quantity INTEGER,
    price_constraints_json TEXT,
    success_evidence_json TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    UNIQUE (plan_id, step_index)
);

-- Crash-safe cancellation-attempt lifecycle, distinct from the target
-- order's own OrderStatus (architecture review item 6: "do not leave
-- PENDING_CANCEL as an unnamed future row" — this table is that name).
CREATE TABLE IF NOT EXISTS cancellation_intents (
    cancellation_intent_id TEXT PRIMARY KEY,
    target_client_order_id TEXT NOT NULL REFERENCES orders(client_order_id),
    step_id TEXT REFERENCES execution_plan_steps(step_id),
    state TEXT NOT NULL CHECK (state IN
        ('REQUESTED', 'SUBMITTED_TO_BROKER', 'CONFIRMED_CANCELED',
         'CONFIRMED_FILLED_INSTEAD', 'CONFIRMED_PARTIAL_THEN_CANCELED',
         'AMBIGUOUS', 'RESOLVED_MANUALLY')),
    requested_at TEXT NOT NULL,
    broker_ack_at TEXT,
    resolved_at TEXT,
    resolution_evidence_json TEXT,
    resolved_by TEXT
);

CREATE TABLE IF NOT EXISTS risk_last_trade_outcome (
    strategy_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    position_episode_id TEXT NOT NULL REFERENCES position_episodes(position_episode_id),
    realized_pnl INTEGER NOT NULL,
    risk_amount INTEGER NOT NULL,
    money_scale INTEGER NOT NULL,
    closed_at TEXT NOT NULL,
    PRIMARY KEY (strategy_id, symbol)
);

CREATE TABLE IF NOT EXISTS equity_adjustments (
    adjustment_id TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    amount INTEGER NOT NULL,
    money_scale INTEGER NOT NULL,
    adjusted_baseline_by INTEGER NOT NULL,
    adjusted_high_water_by INTEGER NOT NULL,
    operator TEXT NOT NULL,
    at TEXT NOT NULL
);

-- Single-row cursor for the account-activity adapter. opaque_cursor is
-- never parsed or reconstructed here — it is whatever the adapter last
-- received, round-tripped verbatim (architecture review item 6: an empty
-- successful response must not invent a new cursor).
CREATE TABLE IF NOT EXISTS account_activity_cursor (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    opaque_cursor TEXT,
    updated_at TEXT NOT NULL
);

-- money_scale (Phase 7A audit amendment, item 3): baseline_adjustment/
-- high_water_adjustment are scaled integers whose scale was previously
-- implicit and unrecorded — indistinguishable from any other money_scale
-- once persisted. Recorded per-row (not assumed global) so two activities
-- applied under different money scales remain independently
-- interpretable after reload, matching every other scaled value in this
-- schema (core.scaled_decimal's governing rule: never conflate or share
-- a scale across independently-chosen values). See _migrate_schema below
-- for how a database created by the original Phase 7A schema (commit
-- c845b30, before this column existed) is safely brought forward.
CREATE TABLE IF NOT EXISTS account_activity_applications (
    activity_id TEXT PRIMARY KEY,
    applied_at TEXT NOT NULL,
    baseline_adjustment INTEGER NOT NULL,
    high_water_adjustment INTEGER NOT NULL,
    money_scale INTEGER NOT NULL DEFAULT 4
);

-- Immutable append-only audit of every manual-resolution action anywhere
-- in Phase 7 (architecture review item 13) — one shared table rather than
-- a scattered `resolved_by` column per state machine.
CREATE TABLE IF NOT EXISTS operator_actions (
    operator_action_id TEXT PRIMARY KEY,
    action_type TEXT NOT NULL CHECK (action_type IN
        ('RESOLVE_MANUAL_DECISION', 'RESOLVE_CANCELLATION_AMBIGUITY',
         'ACKNOWLEDGE_DRAWDOWN_RESET', 'CONFIRM_EQUITY_ADJUSTMENT',
         'INITIALIZE_DAILY_BASELINE', 'CLEAR_INTEGRITY_BLOCK',
         'DEACTIVATE_KILL_SWITCH')),
    target_table TEXT NOT NULL,
    target_id TEXT NOT NULL,
    justification TEXT NOT NULL,
    operator TEXT NOT NULL,
    performed_at TEXT NOT NULL
);
"""


def _migrate_schema(conn: sqlite3.Connection) -> None:
    """Additive, idempotent post-creation migrations for databases that
    already exist from an earlier committed schema (Phase 7A audit
    amendment, item 3). `CREATE TABLE IF NOT EXISTS` alone cannot add a
    column to a table that already exists under an older definition — it
    is a no-op in that case, which is exactly the gap this closes.

    Safe against every database this system can encounter:
    - a fresh database: `account_activity_applications` does not exist
      yet when this runs (called before the `CREATE TABLE` below), so
      `PRAGMA table_info` returns no rows and this is a no-op; the table
      is then created already carrying the new column.
    - a Phase 6 database (no admission tables at all yet): same as fresh
      — `PRAGMA table_info` on a nonexistent table returns no rows.
    - a database initialized by the original Phase 7A schema (commit
      c845b30, before `money_scale` existed): the table exists without
      the column, so this adds it via `ALTER TABLE ... ADD COLUMN` with
      the same default (4, hundredths of a cent) as the column's own
      `DEFAULT` — every row written before this fix is backfilled under
      the assumption it used the codebase's one established money scale,
      since Phase 7A never recorded any other. Every row written after
      this fix carries its own real, non-defaulted `money_scale`.
    - a database already migrated (this function already ran against it
      once): `PRAGMA table_info` reports the column present, so this is
      again a no-op — safe to call on every startup, not just once.
    """
    columns = {
        row["name"]
        for row in conn.execute("PRAGMA table_info(account_activity_applications)").fetchall()
    }
    if columns and "money_scale" not in columns:
        conn.execute(
            "ALTER TABLE account_activity_applications "
            "ADD COLUMN money_scale INTEGER NOT NULL DEFAULT 4"
        )


def init_schema(conn: sqlite3.Connection) -> None:
    """Create every Phase 7 table (and, if not already present, the
    journal's own `orders`/`fills` tables — reused, not duplicated, since
    admission tables carry FOREIGN KEYs against `orders`). Idempotent:
    every statement is `CREATE TABLE IF NOT EXISTS`, plus additive
    migrations for tables that already existed under an earlier schema
    version (see `_migrate_schema`). `conn` must already have
    `PRAGMA foreign_keys=ON` set (core.sqlite_util.open_connection)."""
    conn.executescript(_JOURNAL_SCHEMA)
    _migrate_schema(conn)
    conn.executescript(_ADMISSION_SCHEMA)
