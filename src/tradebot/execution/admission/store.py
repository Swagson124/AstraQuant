"""AdmissionStore: the one place admission-owned tables are mutated.

Architecture review (this implementation round, item 8): "execution must
not contain raw SQL for admission tables" — execution/oto_submitter.py and
any future execution/ workflow code call methods on this class; they never
open a connection or write SQL against triggers/reservations/contingent
authorizations/oto_* tables themselves. This module is also the one place
that writes to the journal's `orders` table *from within an admission
transaction* — a deliberate, narrow, documented exception: T2a/T2b must
insert/update an `orders` row atomically with admission rows in the same
commit, which `execution.journal.OrderJournal` (Phase 4, its own
connection-per-call) cannot participate in. `_insert_order_row`/
`_update_order_row` below mirror OrderJournal's insert shape exactly
(same columns, same values) rather than reimplementing journal logic —
they exist only because atomicity requires writing within this
transaction, not because the journal's design was wrong for Phase 4's
purposes.

admission/ never imports brokers/ (enforced by
tests/test_architecture_boundaries.py) — every method here is pure
database mechanics; nothing calls out to a broker.
"""

from __future__ import annotations

import hashlib
import math
import sqlite3
from collections.abc import Callable
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_settings
from tradebot.core.identity import build_expected_child_spec_id
from tradebot.core.models import OrderStatus, SignalAction
from tradebot.core.scaled_decimal import RoundingDirection, from_scaled_int, to_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.models import (
    ExpectedChildSpec,
    ResolvedChildEvidence,
    T2bIngestionOutcome,
    T2bResult,
)
from tradebot.execution.admission.schema import init_schema

DEFAULT_DB_PATH = Path(__file__).resolve().parents[4] / "data" / "journal.sqlite3"

_PARENT_OTO_STATUS_TO_CANONICAL: dict[str, str] = {
    "accepted": OrderStatus.SUBMITTED.value,
    OrderStatus.SUBMITTED.value: OrderStatus.SUBMITTED.value,
    OrderStatus.PARTIALLY_FILLED.value: OrderStatus.PARTIALLY_FILLED.value,
    OrderStatus.FILLED.value: OrderStatus.FILLED.value,
}
"""17th-round independent-review remediation, Finding 2 (CRITICAL): the only
statuses a synchronous OTO submit response (or a crash-recovery lookup) can
legitimately report for the parent BUY entry order — the shapes covered by
every existing production/test caller of t2b_response_ingestion. Anything
else (e.g. a broker-side rejection code passed through unchecked, or an
outright hostile value) is never legitimate parent evidence at this stage."""

_LEGITIMATE_CHILD_BROKER_STATUSES: frozenset[str] = frozenset({"held"})
"""The only legitimate freshly-submitted OTO child broker status."""

# --- contingent_protective_authorizations exact transition table
# (architecture review, this implementation round, item 4). Public (no
# leading underscore): Phase 7B Slice 3's admission-reconciliation store
# imports this exact table by reference rather than duplicating its values,
# to avoid drift between the two modules (PROJECT.md §16). ---
CONTINGENT_AUTHORIZATION_TRANSITIONS: dict[str, frozenset[str]] = {
    "PENDING_ENTRY": frozenset({"CLAIMED"}),
    "CLAIMED": frozenset({"PARTIALLY_ACTIVE", "FULLY_ACTIVE", "RELEASED"}),
    "PARTIALLY_ACTIVE": frozenset({"FULLY_ACTIVE", "CONVERTED", "RELEASED", "TERMINAL"}),
    "FULLY_ACTIVE": frozenset({"CONVERTED", "TERMINAL"}),
    "CONVERTED": frozenset(),
    "RELEASED": frozenset(),
    "TERMINAL": frozenset(),
}

# --- cancellation_intents exact transition table (Phase 7A audit
# amendment, item 4): T7 previously performed an unconditional UPDATE with
# no existence check and no transition validation — a cancellation_intent_id
# for a row that didn't exist silently "succeeded", and a stale/reordered
# call could regress a terminal outcome back to an earlier state. Every
# terminal state (the three CONFIRMED_* outcomes and RESOLVED_MANUALLY) has
# no outgoing transitions; a same-state replay is handled separately as an
# idempotent no-op, not as a table lookup.
_CANCELLATION_INTENT_TRANSITIONS: dict[str, frozenset[str]] = {
    "REQUESTED": frozenset(
        {
            "SUBMITTED_TO_BROKER",
            "CONFIRMED_CANCELED",
            "CONFIRMED_FILLED_INSTEAD",
            "CONFIRMED_PARTIAL_THEN_CANCELED",
            "AMBIGUOUS",
        }
    ),
    "SUBMITTED_TO_BROKER": frozenset(
        {
            "CONFIRMED_CANCELED",
            "CONFIRMED_FILLED_INSTEAD",
            "CONFIRMED_PARTIAL_THEN_CANCELED",
            "AMBIGUOUS",
        }
    ),
    "AMBIGUOUS": frozenset(
        {
            "RESOLVED_MANUALLY",
            "CONFIRMED_CANCELED",
            "CONFIRMED_FILLED_INSTEAD",
            "CONFIRMED_PARTIAL_THEN_CANCELED",
        }
    ),
    "CONFIRMED_CANCELED": frozenset(),
    "CONFIRMED_FILLED_INSTEAD": frozenset(),
    "CONFIRMED_PARTIAL_THEN_CANCELED": frozenset(),
    "RESOLVED_MANUALLY": frozenset(),
}


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


class InvalidStateTransitionError(Exception):
    """Raised when a caller attempts a transition not present in the
    reviewed transition table — never silently allowed."""


class InvalidContingentAuthorizationQuantityError(Exception):
    """Raised when a contingent-authorization state transition's caller-
    supplied `activated_quantity`/`released_quantity`/`converted_quantity`
    are missing where the target state requires them, supplied where the
    target state forbids them, of the wrong type, non-monotonic (would
    decrease an already-durably-recorded quantity), or violate this
    table's own quantity-lifecycle shape for the target state (11th-round
    independent-review remediation, Finding 2: the prior `state`-only
    transition let a `CONVERTED` row keep its default
    `activated_quantity=0`/`released_quantity=0`/`converted_quantity=0`
    forever, an impossible shape for a materialized, executed OTO child).
    Never silently defaults a missing quantity to zero."""


class ReservationConflictError(Exception):
    """Raised when T2a is asked to claim a reservation that is already
    claimed by a *different* client_order_id — a real conflict, not a safe
    idempotent replay."""


class AdmissionRowMissingError(Exception):
    """Raised when a caller-referenced admission row that must already
    exist (a risk_decisions row a trigger is being blocked against, a
    cancellation_intents row an outcome is being resolved against) is
    absent — never treated as a silent no-op. This is deliberately
    distinct from the plain ValueError this module raises for "no such
    reservation/spec" caller-usage errors: an AdmissionRowMissingError
    means a row that Phase 7A's own prior steps should have durably
    created is missing, which is an invariant violation, not a bad
    argument (Phase 7A audit amendment, items 2 and 4)."""


class T2aBindingViolationError(Exception):
    """14th-round independent-review remediation, Finding 1 (CRITICAL):
    raised when a T2a caller's own asserted values -- the contingent
    authorization it names, or the parent order's strategy_id/symbol/
    quantity/limit_price/time_in_force/canonical_identity/expected-child
    economics -- disagree with the entry_reservation's (and its exactly
    one linked contingent_protective_authorizations row's) own durably
    persisted truth. Previously, T2a proved only the reservation's own
    state/claimed_client_order_id and blindly trusted every other caller
    value: a caller could claim entry_reservation er1 while naming
    cpa-er2 (a different, unrelated reservation's own contingent
    authorization) and an oversized parent quantity, and T2a would
    insert/transition against whatever it was told, with no proof any of
    it belonged to er1 at all. Raised before any mutation in the same
    transaction, so the whole T2a call rolls back with no partial
    order/reservation/CPA write."""


MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS: dict[str, tuple[str, str, str]] = {
    "equity": ("limit", "day", "stop"),
    "crypto": ("limit", "gtc", "stop_limit"),
}
"""(entry_order_type, entry_time_in_force, protective_order_type) -- the one committed,
config/settings.yaml-market_type-keyed entry-execution-shape authority. Owned here, the lowest of
the three layers that need it, so Phase 7B (phase7b_entry_reservation_store.py) and Phase 8
(phase8_execution_schema.py) both import it without inverting either existing dependency edge. Never
reused for the unrelated exit-side target_time_in_force authority
(phase8_execution_schema._MARKET_TYPE_TO_TARGET_TIME_IN_FORCE), which governs a different order (the
protective-exit *replacement*, not the entry or its original protective child)."""


class UnsupportedMarketTypeForEntryExecutionError(T2aBindingViolationError):
    """Raised by resolve_entry_execution_terms for a market_type outside {"equity", "crypto"}, a
    config/settings.yaml load failure, a duplicated symbol entry, or a symbol absent from
    config/settings.yaml entirely -- fail-closed, never a silent default."""


def resolve_entry_execution_terms(
    symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR
) -> tuple[str, str, str]:
    """Resolves (entry_order_type, entry_time_in_force, protective_order_type) for `symbol` from
    the committed config/settings.yaml via core.config.load_settings -- never a caller-supplied
    override. Raises UnsupportedMarketTypeForEntryExecutionError fail-closed for a config-load
    failure, a duplicated symbol entry, a symbol missing from config/settings.yaml, or a
    market_type outside MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS."""
    try:
        settings = load_settings(config_dir)
    except (
        Exception
    ) as exc:  # noqa: BLE001 -- deliberately catches any config-load failure, fail-closed
        raise UnsupportedMarketTypeForEntryExecutionError(
            f"failed to load config/settings.yaml from {config_dir!r}: {exc!r}"
        ) from exc
    seen_symbols: set[str] = set()
    market_type_by_symbol: dict[str, str] = {}
    for entry in settings.symbols:
        if entry.symbol in seen_symbols:
            raise UnsupportedMarketTypeForEntryExecutionError(
                f"config/settings.yaml declares symbol {entry.symbol!r} more than once"
            )
        seen_symbols.add(entry.symbol)
        market_type_by_symbol[entry.symbol] = entry.market_type
    market_type = market_type_by_symbol.get(symbol)
    if market_type is None:
        raise UnsupportedMarketTypeForEntryExecutionError(
            f"symbol {symbol!r} is not present in config/settings.yaml"
        )
    terms = MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS.get(market_type)
    if terms is None:
        raise UnsupportedMarketTypeForEntryExecutionError(
            f"market_type {market_type!r} for symbol {symbol!r} has no entry-execution-terms "
            f"support (supported market types: {sorted(MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS)})"
        )
    return terms


# --- v6 (`oto_expected_child_protective_limits`) owned-object authority.
# Owned here, the lowest of the three layers (Section 1/4 of the all-five
# entry protection design), so both this module's own future T2a/T2b
# preflight and phase8_execution_schema.py's migration/verifier import the
# identical constants and fingerprint function -- no duplicate literal, no
# import cycle (phase8_execution_schema.py already imports
# resolve_entry_execution_terms from this module; this direction is never
# inverted).

MIGRATION_VERSION_V6 = "phase_8_execution_v6"
_V6_OWNED_TABLE_NAME = "oto_expected_child_protective_limits"
_V6_OWNED_TRIGGER_NAMES = (
    "trg_oto_expected_child_protective_limits_immutable_update",
    "trg_oto_expected_child_protective_limits_immutable_delete",
    "trg_oto_expected_child_protective_limits_relationship_shape",
)
OWNED_SCHEMA_FINGERPRINT_V6 = "4a962e4d71896134a60154bb2538a1e88c96f1e476b95dce6cd335d17acdd368"


def compute_owned_schema_fingerprint_v6(conn: sqlite3.Connection) -> str:
    """sha256 hex over the live sqlite_master `sql` text of exactly the v6-owned table and its
    three triggers (_V6_OWNED_TABLE_NAME, _V6_OWNED_TRIGGER_NAMES), ordered deterministically --
    mirrors every compute_owned_schema_fingerprint_v*'s existing shape in
    phase8_execution_schema.py, scoped to v6's own four object names only, and defined here (not
    phase8_execution_schema.py) so both this module's own T2a/T2b preflight and
    phase8_execution_schema.py's migration/verifier read the identical function -- no duplicate
    literal, no import cycle."""
    names = (_V6_OWNED_TABLE_NAME, *_V6_OWNED_TRIGGER_NAMES)
    placeholders = ",".join("?" * len(names))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        names,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


class MigratedT2aOrderingError(T2aBindingViolationError):
    """T2a was called before the migrated entry-admission authority."""


class V6CompanionSchemaAuthorityMissingError(T2aBindingViolationError):
    """The Phase 8 v6 companion schema is absent before T2a or T2b."""


class V6CompanionSchemaAuthorityDriftError(T2aBindingViolationError):
    """The live, ledger, and source-pinned v6 schema authorities disagree."""


def _require_v6_companion_schema_authority(conn: sqlite3.Connection) -> None:
    """Fail closed unless the complete v6 schema matches its immutable authority."""
    if (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations'"
        ).fetchone()
        is None
    ):
        raise V6CompanionSchemaAuthorityMissingError(
            "v6 companion schema authority missing: schema_migrations does not exist"
        )
    ledger_row = conn.execute(
        "SELECT schema_fingerprint FROM schema_migrations WHERE migration_version = ?",
        (MIGRATION_VERSION_V6,),
    ).fetchone()
    table_row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (_V6_OWNED_TABLE_NAME,),
    ).fetchone()
    trigger_rows = {
        name: conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = ?", (name,)
        ).fetchone()
        for name in _V6_OWNED_TRIGGER_NAMES
    }
    missing = [
        label
        for label, row in (
            ("ledger", ledger_row),
            ("table", table_row),
            *((f"trigger:{name}", row) for name, row in trigger_rows.items()),
        )
        if row is None
    ]
    if missing:
        raise V6CompanionSchemaAuthorityMissingError(
            f"v6 companion schema authority missing: {missing!r}"
        )
    live = compute_owned_schema_fingerprint_v6(conn)
    ledger = ledger_row["schema_fingerprint"]
    if not (live == ledger == OWNED_SCHEMA_FINGERPRINT_V6):
        raise V6CompanionSchemaAuthorityDriftError(
            f"v6 companion schema authority drift: live={live!r} ledger={ledger!r} "
            f"source-pinned={OWNED_SCHEMA_FINGERPRINT_V6!r}"
        )


class StrategySignalEnvelopePrerequisiteError(AdmissionRowMissingError):
    """Raised when T1 cannot prove its required strategy-signal envelope
    (Phase 7B Slice 5). Phase7BSignalIntakeStore.record_strategy_signal
    must run strictly before T1 for every strategy_signal trigger_key,
    atomically co-creating the triggers row and its trigger_signal_
    envelopes row — T1 itself never creates or adopts a strategy_signal
    trigger, whether the trigger row is entirely absent, the envelope row
    is absent while a bare trigger already exists, or the requested and
    already-persisted trigger types disagree about being strategy_signal.
    A missing Phase 7B evidence table (trigger_signal_envelopes not yet
    migrated in) is treated the same way: fail closed, never adopt."""


class StrategySignalEntryReservationActionMismatchError(Exception):
    """Raised when T1 is asked to create an entry reservation for a
    strategy_signal trigger whose authoritative envelope action is not
    SignalAction.ENTER_LONG (Phase 7B Slice 6). Only an ENTER_LONG signal
    may reserve entry capacity — EXIT_LONG, ENTER_SHORT, EXIT_SHORT, or any
    other persisted action must never be allowed to claim one, whether on
    first admission or on replay. This check runs before the risk-decision
    replay query and before every T1 write, so it can never be bypassed by
    a prior risk_decisions row for the same trigger_key."""


class AdmissionStore:
    def __init__(
        self,
        db_path: Path = DEFAULT_DB_PATH,
        *,
        config_dir: Path = DEFAULT_CONFIG_DIR,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._db_path = db_path
        self._config_dir = config_dir
        # Defaults to the real wall clock -- correct for live/paper, where a
        # T2a/T2b write genuinely happens at real "now". A caller composing
        # this store against historical-clock evidence (Phase 8 backtest
        # replay, via RiskContextService.new_admission_store()) injects its
        # own bootstrap-owned clock so freshly inserted orders.submitted_at/
        # updated_at/created_at agree with the same historical instant every
        # other admission-layer evidence (broker acquisition, OTO
        # materialization) already uses (mirrors BrokerEvidenceAdapter's own
        # optional-clock pattern, Task 5A1).
        self._clock = clock if clock is not None else (lambda: datetime.now(UTC))

    def _now_iso(self) -> str:
        return self._clock().isoformat()

    @contextmanager
    def _unit_of_work(self):
        """TradingUnitOfWork: one sqlite3 connection, one BEGIN IMMEDIATE,
        one commit or rollback. Schema initialization runs BEFORE the
        transaction starts (Connection.executescript() implicitly commits
        any open transaction, so it cannot run after BEGIN IMMEDIATE)."""
        conn = open_connection(self._db_path)
        try:
            init_schema(conn)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()
        finally:
            conn.close()

    # --- shared order-row helpers (see module docstring) ---

    def _insert_order_row(
        self,
        conn: sqlite3.Connection,
        *,
        client_order_id: str,
        canonical_identity: str,
        strategy_id: str,
        symbol: str,
        side: str,
        quantity: float,
        order_type: str,
        time_in_force: str,
        status: str,
        limit_price: float | None = None,
        stop_price: float | None = None,
        broker_order_id: str | None = None,
        filled_quantity: float = 0.0,
    ) -> None:
        now = self._now_iso()
        conn.execute(
            """
            INSERT INTO orders (
                client_order_id, canonical_identity, strategy_id, symbol, side,
                quantity, order_type, time_in_force, status, limit_price, stop_price,
                broker_order_id, filled_quantity, filled_avg_price, submitted_at,
                updated_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?)
            """,
            (
                client_order_id,
                canonical_identity,
                strategy_id,
                symbol,
                side,
                quantity,
                order_type,
                time_in_force,
                status,
                limit_price,
                stop_price,
                broker_order_id,
                filled_quantity,
                now,
                now,
                now,
            ),
        )

    def _update_order_row(
        self,
        conn: sqlite3.Connection,
        *,
        client_order_id: str,
        status: str,
        broker_order_id: str | None = None,
        filled_quantity: float | None = None,
    ) -> None:
        row = conn.execute(
            "SELECT filled_quantity FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        if row is None:
            raise ValueError(f"_update_order_row: no existing order row for {client_order_id!r}")
        new_filled = filled_quantity if filled_quantity is not None else row["filled_quantity"]
        conn.execute(
            "UPDATE orders SET status = ?, broker_order_id = COALESCE(?, broker_order_id), "
            "filled_quantity = ?, updated_at = ? WHERE client_order_id = ?",
            (status, broker_order_id, new_filled, self._now_iso(), client_order_id),
        )

    # --- T1: decision_and_initial_reservation (Phase 7A primitive) ---

    @staticmethod
    def _guard_strategy_signal_envelope_prerequisite(
        conn: sqlite3.Connection,
        trigger_key: str,
        trigger_type: str,
        entry_reservation: dict | None,
    ) -> None:
        """Phase 7B Slice 5: fail-closed T1 prerequisite. Never lets T1
        create or adopt a strategy_signal trigger — that trigger and its
        trigger_signal_envelopes row must already exist together, written
        atomically by Phase7BSignalIntakeStore.record_strategy_signal.
        Runs before T1's risk_decisions replay lookup and before its own
        `INSERT OR IGNORE INTO triggers`, so a missing/deleted envelope is
        caught even when a prior risk_decisions row would otherwise let a
        replay shortcut past it. Does not parse or duplicate-check Slice 4
        payload/hash/policy contents — only proves the envelope exists and
        agrees about trigger_type.

        Phase 7B Slice 6: also reads the same envelope row's authoritative
        `action`. When entry_reservation is requested, only an ENTER_LONG
        envelope may proceed — every other action raises
        StrategySignalEntryReservationActionMismatchError here, before the
        risk_decisions replay lookup and before any T1 write."""
        existing_trigger = conn.execute(
            "SELECT trigger_type FROM triggers WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        persisted_type = existing_trigger["trigger_type"] if existing_trigger is not None else None
        if trigger_type != "strategy_signal" and persisted_type != "strategy_signal":
            return

        evidence_table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' "
            "AND name = 'trigger_signal_envelopes'"
        ).fetchone()
        if evidence_table is None:
            raise StrategySignalEnvelopePrerequisiteError(
                f"trigger_key {trigger_key!r} requires a strategy_signal envelope but the "
                "Phase 7B trigger_signal_envelopes evidence table is not present"
            )
        envelope_row = conn.execute(
            "SELECT action FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()

        if (
            existing_trigger is None
            or envelope_row is None
            or persisted_type != "strategy_signal"
            or trigger_type != "strategy_signal"
        ):
            raise StrategySignalEnvelopePrerequisiteError(
                f"trigger_key {trigger_key!r}: T1 cannot create or adopt a strategy_signal "
                "trigger — Phase7BSignalIntakeStore.record_strategy_signal must already have "
                f"recorded both the triggers row and its trigger_signal_envelopes row "
                f"(requested trigger_type={trigger_type!r}, persisted trigger_type="
                f"{persisted_type!r}, envelope present={envelope_row is not None})"
            )

        if (
            entry_reservation is not None
            and envelope_row["action"] != SignalAction.ENTER_LONG.value
        ):
            raise StrategySignalEntryReservationActionMismatchError(
                f"trigger_key {trigger_key!r}: entry_reservation requires an ENTER_LONG "
                f"strategy_signal envelope, got action={envelope_row['action']!r}"
            )

    def t1_decision_and_initial_reservation(
        self,
        *,
        trigger_key: str,
        trigger_type: str,
        decision_state: str,
        decision_json: str | None = None,
        entry_reservation: dict | None = None,
        now: datetime | None = None,
    ) -> str:
        """Durably records a decision, atomically with the entry
        reservation it authorizes (if any). Idempotent on trigger_key: an
        existing risk_decisions row is returned unchanged, never
        re-decided (single-shot-per-trigger, architecture review item 4).

        The exposure-limit math that would decide `decision_state` and the
        contents of `entry_reservation` is Phase 7B's ExposureLedger — not
        implemented here. This method's only job is the atomic, durable
        write of whatever decision it is given.

        `now`, when supplied (Task 5D Critical 1 remediation), is the
        trusted event `evaluated_at` a caller composing this primitive
        against historical-clock evidence must thread through so the
        freshly created trigger/decision/reservation/CPA rows agree with
        the same historical instant every other admission-layer evidence
        uses — never the real wall clock T1 genuinely ran at. Omitting it
        preserves the exact pre-existing real-wall-clock behavior.
        """
        with self._unit_of_work() as conn:
            return self._t1_decision_and_initial_reservation_using_connection(
                conn,
                trigger_key=trigger_key,
                trigger_type=trigger_type,
                decision_state=decision_state,
                decision_json=decision_json,
                entry_reservation=entry_reservation,
                now=now,
            )

    @staticmethod
    def _t1_decision_and_initial_reservation_using_connection(
        conn: sqlite3.Connection,
        *,
        trigger_key: str,
        trigger_type: str,
        decision_state: str,
        decision_json: str | None = None,
        entry_reservation: dict | None = None,
        now: datetime | None = None,
    ) -> str:
        """Narrow internal primitive: identical body to
        `t1_decision_and_initial_reservation`, but assumes `conn` already
        has an active, caller-owned transaction rather than opening its
        own via `_unit_of_work()`. Exists so a trusted orchestrator (e.g.
        a future `RiskContextService`) can compose this write with other
        admission-table writes inside one retained transaction, without
        `AdmissionStore` ever nesting a second `BEGIN`. The public method
        above is the only caller-facing API and delegates here unchanged;
        behavior is identical either way. `now`'s meaning is identical to
        the public method's own docstring."""
        AdmissionStore._guard_strategy_signal_envelope_prerequisite(
            conn, trigger_key, trigger_type, entry_reservation
        )

        existing = conn.execute(
            "SELECT state FROM risk_decisions WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if existing is not None:
            return existing["state"]

        now = now.isoformat() if now is not None else _now_iso()
        conn.execute(
            "INSERT OR IGNORE INTO triggers "
            "(trigger_id, trigger_key, trigger_type, created_at) VALUES (?, ?, ?, ?)",
            (f"trg-id-{trigger_key}", trigger_key, trigger_type, now),
        )
        evaluation_id = f"eval-{uuid4().hex}"
        conn.execute(
            "INSERT INTO risk_decision_evaluation_log "
            "(evaluation_id, trigger_key, outcome, detail_json, evaluated_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (evaluation_id, trigger_key, decision_state, decision_json or "{}", now),
        )

        reservation_id = None
        reservation_kind = None
        if entry_reservation is not None:
            reservation_id = entry_reservation["entry_reservation_id"]
            reservation_kind = "entry"
            conn.execute(
                """
                INSERT INTO entry_reservations (
                    entry_reservation_id, trigger_key, position_episode_id, strategy_id,
                    symbol, quantity_scale, price_scale, money_scale, original_quantity,
                    remaining_quantity, max_limit_price, original_notional,
                    original_risk_amount, state, created_at, expires_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?)
                """,
                (
                    reservation_id,
                    trigger_key,
                    entry_reservation.get("position_episode_id"),
                    entry_reservation["strategy_id"],
                    entry_reservation["symbol"],
                    entry_reservation["quantity_scale"],
                    entry_reservation["price_scale"],
                    entry_reservation["money_scale"],
                    entry_reservation["original_quantity"],
                    entry_reservation["original_quantity"],
                    entry_reservation["max_limit_price"],
                    entry_reservation["original_notional"],
                    entry_reservation["original_risk_amount"],
                    now,
                    entry_reservation["expires_at"],
                ),
            )
            # Contingent protective authorization is created atomically with
            # the entry reservation (architecture review item 4).
            conn.execute(
                """
                INSERT INTO contingent_protective_authorizations (
                    contingent_authorization_id, entry_reservation_id, position_episode_id,
                    symbol, strategy_id, quantity_scale, authorized_quantity, state,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING_ENTRY', ?, ?)
                """,
                (
                    f"cpa-{reservation_id}",
                    reservation_id,
                    entry_reservation.get("position_episode_id"),
                    entry_reservation["symbol"],
                    entry_reservation["strategy_id"],
                    entry_reservation["quantity_scale"],
                    entry_reservation["original_quantity"],
                    now,
                    now,
                ),
            )

        conn.execute(
            "INSERT INTO risk_decisions "
            "(trigger_key, state, latest_evaluation_id, decision_json, reservation_id, "
            "reservation_kind, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                trigger_key,
                decision_state,
                evaluation_id,
                decision_json,
                reservation_id,
                reservation_kind,
                now,
            ),
        )
        return decision_state

    # --- T2a: oto_presubmit_admission ---

    def t2a_presubmit_admission(
        self,
        *,
        entry_reservation_id: str,
        contingent_authorization_id: str,
        parent_client_order_id: str,
        canonical_identity: str,
        strategy_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
        expected_child: ExpectedChildSpec,
    ) -> str:
        """T2a: claims the entry reservation and contingent authorization,
        journals the parent PENDING_SUBMIT order, and records the expected
        child specification — all in one commit, entirely before any
        broker call. Idempotent: retrying with the same
        parent_client_order_id after a prior successful T2a is a no-op
        that returns the already-admitted expected_child_spec_id, never a
        second claim or a second journal row.

        15th-round independent-review remediation, Finding 1 (CRITICAL):
        the replay branch previously returned the already-persisted
        expected_child_spec_id immediately, before any of the validation
        below ever ran — the exact accepted repro: a durable T2a anchor
        for a genuine 100-share entry (crash before the broker RPC),
        retried with a caller-asserted quantity of 1000. The retry's own
        conflicting arguments were never checked; T2a silently returned
        the OLD (100-share) expected_child_spec_id while OtoSubmitter.
        submit went on to call the broker port with the NEW (1000-share)
        real_quantity it computes independently from its own raw caller
        arguments — only T2b's spec-mismatch check caught the resulting
        inconsistency, after the broker RPC had already been made. Every
        retry argument is now validated in full, inside this same
        transaction, before this method ever returns for a replay —
        OtoSubmitter.submit's own call order (T2a fully completes, then
        its one broker RPC) is then sufficient on its own to guarantee
        validation precedes the RPC.
        """
        with self._unit_of_work() as conn:
            _require_v6_companion_schema_authority(conn)
            # 18th-round remediation (Phase 7 audit, Task 1): `SELECT *`
            # rather than a fixed column list, so this one query works
            # unchanged against both the legacy pre-migration schema and
            # the Phase 7B-migrated schema (which adds `expected_client_
            # order_id`/`client_order_id_scheme`/`identity_source_type`/
            # `identity_source_id`) — `"expected_client_order_id" in
            # reservation.keys()` below is how this method tells the two
            # schemas apart, never a caller-supplied flag.
            reservation = conn.execute(
                "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
                (entry_reservation_id,),
            ).fetchone()
            if reservation is None:
                raise ValueError(f"No entry_reservation {entry_reservation_id!r}")

            # 14th-round independent-review remediation, Finding 1
            # (CRITICAL): the exact accepted repro claimed entry_
            # reservation er1 while naming cpa-er2 -- a real, PENDING_
            # ENTRY contingent_protective_authorizations row, just not
            # er1's own. contingent_protective_authorizations.
            # entry_reservation_id is UNIQUE (schema.py), so the CPA
            # this reservation actually owns is looked up here by that
            # column -- never by trusting the caller's own contingent_
            # authorization_id as a bare primary-key lookup -- and the
            # caller's id is then required to name that exact row. Loaded
            # and checked unconditionally, before the replay/fresh fork
            # below, so a replay's own contingent_authorization_id
            # argument is bound too (15th-round remediation, Finding 1).
            cpa_row = conn.execute(
                "SELECT contingent_authorization_id, strategy_id, symbol, quantity_scale, "
                "authorized_quantity, activated_quantity, released_quantity, "
                "converted_quantity, state, position_episode_id, parent_client_order_id "
                "FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
                (entry_reservation_id,),
            ).fetchone()
            if cpa_row is None:
                raise AdmissionRowMissingError(
                    "t2a_presubmit_admission: no contingent_protective_authorizations row "
                    f"for entry_reservation {entry_reservation_id!r} — T1 must run first"
                )
            if cpa_row["contingent_authorization_id"] != contingent_authorization_id:
                raise T2aBindingViolationError(
                    f"contingent_authorization_id {contingent_authorization_id!r} does not "
                    f"belong to entry_reservation {entry_reservation_id!r} — its own "
                    f"contingent_protective_authorizations row is "
                    f"{cpa_row['contingent_authorization_id']!r}"
                )
            self._require_cpa_matches_reservation(entry_reservation_id, reservation, cpa_row)

            existing_expected = conn.execute(
                "SELECT oec.*, ocpl.protective_order_type AS expected_protective_order_type, "
                "ocpl.limit_price AS expected_limit_price "
                "FROM oto_expected_children oec "
                "LEFT JOIN oto_expected_child_protective_limits ocpl "
                "ON ocpl.expected_child_spec_id = oec.expected_child_spec_id "
                "WHERE oec.parent_client_order_id = ?",
                (parent_client_order_id,),
            ).fetchone()

            if existing_expected is not None:
                # 16th-round independent-review remediation, Finding 1
                # (CRITICAL): _require_cpa_matches_reservation proves the
                # CPA's protective basis agrees with the reservation, but
                # never checked the CPA's own parent_client_order_id
                # column at all -- a durable T2a anchor whose persisted
                # CPA row was then corrupted (e.g. parent_client_order_id
                # set to NULL or to some other real order) still passed
                # every other replay check, letting this method return
                # successfully and OtoSubmitter.submit proceed to its one
                # broker RPC before only T2b's own _full_chain_mismatch
                # ever caught the corruption -- after the broker had
                # already been called. A replay's own persisted CPA must
                # still be bound to exactly this parent_client_order_id,
                # never NULL and never a different one. The same shared
                # validator is reused by _full_chain_mismatch (T2b's
                # defense-in-depth), so the two call sites can never
                # independently drift.
                self._require_cpa_bound_to_parent(
                    cpa_row,
                    contingent_authorization_id=contingent_authorization_id,
                    expected_parent_client_order_id=parent_client_order_id,
                )
                # 17th-round independent-review remediation, Finding 1
                # (CRITICAL): a durable T2a anchor's own CPA must still
                # be in one of the states a legitimate T2a replay can
                # ever observe -- CLAIMED (a crash before T2b ever ran,
                # or before it ever succeeded), or PARTIALLY_ACTIVE/
                # FULLY_ACTIVE/CONVERTED (a replay of the whole
                # OtoSubmitter.submit call *after* T2b already
                # succeeded, e.g. a supervisor retrying blindly --
                # test_submit_is_idempotent_on_retry_after_full_success's
                # own exact shape) -- never PENDING_ENTRY (impossible
                # once this row exists at all), RELEASED, or TERMINAL
                # (both genuine abandonment). A schema-valid mutation of
                # contingent_protective_authorizations.state alone (e.g.
                # to TERMINAL) previously passed this replay path
                # entirely unchecked, since no code path here ever read
                # cpa_row['state'] at all. Same allowed-state set as
                # _full_chain_mismatch's own defense-in-depth call below.
                self._require_cpa_lifecycle_valid(
                    cpa_row,
                    contingent_authorization_id=contingent_authorization_id,
                    allowed_states=frozenset({"CLAIMED"}),
                )
                # 15th-round independent-review remediation, Finding 1: a
                # replay is never trusted on the strength of a prior row's
                # mere existence -- every argument this exact call asserts
                # is checked against the exact persisted truth from the
                # first successful T2a, before returning.
                self._require_t2a_replay_matches_persisted(
                    conn,
                    contingent_authorization_id=contingent_authorization_id,
                    parent_client_order_id=parent_client_order_id,
                    canonical_identity=canonical_identity,
                    strategy_id=strategy_id,
                    symbol=symbol,
                    quantity=quantity,
                    limit_price=limit_price,
                    time_in_force=time_in_force,
                    expected_child=expected_child,
                    existing_expected=existing_expected,
                )
                return existing_expected["expected_child_spec_id"]

            if reservation["state"] not in ("RESERVED", "CLAIMED"):
                raise ReservationConflictError(
                    f"entry_reservation {entry_reservation_id!r} is in state "
                    f"{reservation['state']!r}, not claimable"
                )
            if (
                reservation["state"] == "CLAIMED"
                and reservation["claimed_client_order_id"] != parent_client_order_id
            ):
                raise ReservationConflictError(
                    f"entry_reservation {entry_reservation_id!r} is already claimed by "
                    f"{reservation['claimed_client_order_id']!r}, not {parent_client_order_id!r}"
                )

            # Phase 7 audit remediation, Task 1: the migrated schema's
            # `Phase7BEntryReservationStore.admit_entry_reservation` is
            # the sole authority that derives a migrated reservation's
            # parent client-order identity, journals the parent order,
            # claims the reservation, and claims its CPA — T2a must never
            # duplicate that (the legacy branch below does, which is
            # exactly why it cannot run unchanged against a migrated
            # CLAIMED reservation: its own `_insert_order_row` call would
            # collide with the parent order admit_entry_reservation
            # already journaled). A migrated RESERVED reservation has not
            # yet gone through that authority at all — T2a must not race
            # ahead of it. `"expected_client_order_id" in reservation.
            # keys()` is schema-level (the column only exists after
            # `phase7b_schema.migrate_phase7b_schema`), never dependent on
            # this particular row's own claim state.
            if "expected_client_order_id" in reservation.keys():
                if reservation["state"] == "RESERVED":
                    raise MigratedT2aOrderingError(
                        f"entry_reservation {entry_reservation_id!r} is RESERVED on a "
                        "migrated schema — Phase7BEntryReservationStore."
                        "admit_entry_reservation must run before t2a_presubmit_admission"
                    )
                self._require_phase7b_parent_adoption(
                    conn,
                    reservation=reservation,
                    cpa_row=cpa_row,
                    parent_client_order_id=parent_client_order_id,
                    canonical_identity=canonical_identity,
                    strategy_id=strategy_id,
                    symbol=symbol,
                    quantity=quantity,
                    limit_price=limit_price,
                    time_in_force=time_in_force,
                )
                # The migrated claimer leaves the CPA CLAIMED; revalidate it
                # here so authority cannot become terminal before broker I/O.
                self._require_cpa_lifecycle_valid(
                    cpa_row,
                    contingent_authorization_id=contingent_authorization_id,
                    allowed_states=frozenset({"CLAIMED"}),
                )
                self._require_expected_child_binds_to_cpa(
                    reservation,
                    cpa_row,
                    expected_child.model_dump(),
                    parent_client_order_id=parent_client_order_id,
                    parent_limit_price=limit_price,
                )
                expected_child_spec_id = build_expected_child_spec_id(
                    parent_client_order_id, "stop_child"
                )
                self._insert_oto_expected_children_row(
                    conn,
                    expected_child_spec_id=expected_child_spec_id,
                    parent_client_order_id=parent_client_order_id,
                    contingent_authorization_id=contingent_authorization_id,
                    expected_child=expected_child,
                )
                self._insert_verified_companion(conn, expected_child_spec_id, expected_child)
                return expected_child_spec_id

            # --- explicitly named legacy/pre-migration path: T2a itself
            # claims the reservation and journals the parent order (the
            # migrated schema's own authority above does not exist yet on
            # this schema) — unchanged. ---

            # 16th-round independent-review remediation, Finding 1
            # (CRITICAL): the reservation-state checks above already prove
            # this fresh-admission path is either a genuinely new claim
            # (state RESERVED) or a legitimate retry of a CLAIMED
            # reservation naming its own exact parent (state CLAIMED,
            # claimed_client_order_id == parent_client_order_id) -- the
            # CPA's own parent_client_order_id, which T1 and this method
            # always set in lockstep with the reservation's own claim,
            # must agree: None in the RESERVED case, this exact
            # parent_client_order_id in the CLAIMED case. Disagreement
            # here is persisted corruption, never a legitimate double-
            # claim (that is ReservationConflictError's job, above).
            self._require_cpa_bound_to_parent(
                cpa_row,
                contingent_authorization_id=contingent_authorization_id,
                expected_parent_client_order_id=(
                    parent_client_order_id if reservation["state"] == "CLAIMED" else None
                ),
            )
            # 17th-round independent-review remediation, Finding 1
            # (CRITICAL): the fresh-admission path's own preclaim CPA
            # state must agree with the reservation's own state proven
            # above -- CLAIMED (a legitimate retry of an already-claimed
            # reservation, not yet a replay of a completed T2a) or
            # PENDING_ENTRY (a genuinely new claim), each with every
            # lifecycle quantity still zero. A CPA corrupted to any other
            # state before T2a ever runs is caught here, before the
            # CLAIMED transition below (and therefore before the parent
            # order is ever journaled or the broker is ever called).
            self._require_cpa_lifecycle_valid(
                cpa_row,
                contingent_authorization_id=contingent_authorization_id,
                allowed_states=frozenset(
                    {"CLAIMED"} if reservation["state"] == "CLAIMED" else {"PENDING_ENTRY"}
                ),
            )

            self._require_parent_order_terms_agree(
                reservation,
                strategy_id=strategy_id,
                symbol=symbol,
                quantity=quantity,
                limit_price=limit_price,
                time_in_force=time_in_force,
                canonical_identity=canonical_identity,
            )
            self._require_expected_child_binds_to_cpa(
                reservation,
                cpa_row,
                expected_child.model_dump(),
                parent_client_order_id=parent_client_order_id,
                parent_limit_price=limit_price,
            )

            # The parent order row must exist BEFORE anything that
            # FOREIGN KEY-references orders(client_order_id) — both
            # entry_reservations.claimed_client_order_id and
            # contingent_protective_authorizations.parent_client_order_id
            # do, so the order insert comes first within this transaction.
            self._insert_order_row(
                conn,
                client_order_id=parent_client_order_id,
                canonical_identity=canonical_identity,
                strategy_id=strategy_id,
                symbol=symbol,
                side="buy",
                quantity=quantity,
                order_type="limit",
                time_in_force=time_in_force,
                status="pending_submit",
                limit_price=limit_price,
            )

            conn.execute(
                "UPDATE entry_reservations SET state = 'CLAIMED', claimed_client_order_id = ? "
                "WHERE entry_reservation_id = ?",
                (parent_client_order_id, entry_reservation_id),
            )
            self._transition_contingent_authorization(conn, contingent_authorization_id, "CLAIMED")
            conn.execute(
                "UPDATE contingent_protective_authorizations SET parent_client_order_id = ? "
                "WHERE contingent_authorization_id = ?",
                (parent_client_order_id, contingent_authorization_id),
            )

            expected_child_spec_id = build_expected_child_spec_id(
                parent_client_order_id, "stop_child"
            )
            self._insert_oto_expected_children_row(
                conn,
                expected_child_spec_id=expected_child_spec_id,
                parent_client_order_id=parent_client_order_id,
                contingent_authorization_id=contingent_authorization_id,
                expected_child=expected_child,
            )
            self._insert_verified_companion(conn, expected_child_spec_id, expected_child)
            return expected_child_spec_id

    @staticmethod
    def _insert_oto_expected_child_protective_limit(
        conn: sqlite3.Connection,
        *,
        expected_child_spec_id: str,
        parent_client_order_id: str,
        protective_order_type: str,
        protective_limit_price_scaled: int | None,
    ) -> None:
        """Insert the v6 companion through one transaction-local seam."""
        conn.execute(
            "INSERT INTO oto_expected_child_protective_limits "
            "(expected_child_spec_id, parent_client_order_id, protective_order_type, limit_price) "
            "VALUES (?, ?, ?, ?)",
            (
                expected_child_spec_id,
                parent_client_order_id,
                protective_order_type,
                protective_limit_price_scaled,
            ),
        )

    def _insert_verified_companion(
        self,
        conn: sqlite3.Connection,
        expected_child_spec_id: str,
        expected_child: ExpectedChildSpec,
    ) -> None:
        row = self._verify_oec_binds_to_v5(
            conn, parent_client_order_id=expected_child.parent_client_order_id
        )
        mismatches = {
            field: (row[field], getattr(expected_child, field))
            for field in ("order_type", "stop_price", "price_scale")
            if row[field] != getattr(expected_child, field)
        }
        if row["protective_limit_price_scaled"] != expected_child.limit_price:
            mismatches["limit_price"] = (
                row["protective_limit_price_scaled"],
                expected_child.limit_price,
            )
        if mismatches:
            raise T2aBindingViolationError(
                f"fresh T2a expected child disagrees with v5 authority: {mismatches!r}"
            )
        self._insert_oto_expected_child_protective_limit(
            conn,
            expected_child_spec_id=expected_child_spec_id,
            parent_client_order_id=expected_child.parent_client_order_id,
            protective_order_type=expected_child.order_type,
            protective_limit_price_scaled=expected_child.limit_price,
        )

    def _insert_oto_expected_children_row(
        self,
        conn: sqlite3.Connection,
        *,
        expected_child_spec_id: str,
        parent_client_order_id: str,
        contingent_authorization_id: str,
        expected_child: ExpectedChildSpec,
    ) -> None:
        """Shared by both the legacy fresh-admission path and the
        migrated-schema adoption path (Phase 7 audit remediation, Task 1)
        — one INSERT shape, never two independently-drifting copies. Uses
        `self._now_iso()` (Task 5D Critical 1 remediation) rather than the
        module-level wall clock, so this fresh T2a evidence agrees with
        this instance's own injected clock, exactly like every other
        order-row primitive on this store."""
        conn.execute(
            """
            INSERT INTO oto_expected_children (
                expected_child_spec_id, parent_client_order_id, contingent_authorization_id,
                symbol, side, max_quantity, quantity_scale, stop_price, price_scale,
                order_type, time_in_force, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                expected_child_spec_id,
                parent_client_order_id,
                contingent_authorization_id,
                expected_child.symbol,
                expected_child.side,
                expected_child.max_quantity,
                expected_child.quantity_scale,
                expected_child.stop_price,
                expected_child.price_scale,
                expected_child.order_type,
                expected_child.time_in_force,
                self._now_iso(),
            ),
        )

    @staticmethod
    def _verify_oec_binds_to_v5(
        conn: sqlite3.Connection, *, parent_client_order_id: str
    ) -> sqlite3.Row:
        """Read and authenticate the complete OEC/v5/companion relationship graph."""
        row = conn.execute(
            "SELECT oec.expected_child_spec_id, oec.parent_client_order_id, "
            "oec.contingent_authorization_id, oec.symbol, oec.side, oec.max_quantity, "
            "oec.quantity_scale, oec.stop_price, oec.price_scale, oec.order_type, "
            "oec.time_in_force, xep.contingent_authorization_id AS v5_contingent_authorization_id, "
            "xep.symbol AS v5_symbol, xep.entry_quantity_scaled, "
            "xep.quantity_scale AS v5_quantity_scale, xep.protective_stop_price_scaled, "
            "xep.price_scale AS v5_price_scale, xep.protective_order_type, "
            "xep.entry_time_in_force, xep.protective_limit_price_scaled, "
            "ocpl.protective_order_type AS companion_protective_order_type, "
            "ocpl.limit_price AS companion_limit_price "
            "FROM oto_expected_children oec "
            "JOIN executable_entry_protective_specs xep "
            "ON xep.parent_client_order_id = oec.parent_client_order_id "
            "LEFT JOIN oto_expected_child_protective_limits ocpl "
            "ON ocpl.expected_child_spec_id = oec.expected_child_spec_id "
            "WHERE oec.parent_client_order_id = ?",
            (parent_client_order_id,),
        ).fetchone()
        if row is None:
            raise AdmissionRowMissingError(
                f"no executable_entry_protective_specs (v5) row for {parent_client_order_id!r}"
            )
        checks = (
            (
                "contingent_authorization_id",
                row["contingent_authorization_id"],
                row["v5_contingent_authorization_id"],
            ),
            ("symbol", row["symbol"], row["v5_symbol"]),
            ("order_type", row["order_type"], row["protective_order_type"]),
            ("price_scale", row["price_scale"], row["v5_price_scale"]),
            ("side", row["side"], "sell"),
            ("max_quantity", row["max_quantity"], row["entry_quantity_scaled"]),
            ("quantity_scale", row["quantity_scale"], row["v5_quantity_scale"]),
            ("stop_price", row["stop_price"], row["protective_stop_price_scaled"]),
            ("time_in_force", row["time_in_force"], row["entry_time_in_force"]),
        )
        mismatches = {
            name: (actual, expected) for name, actual, expected in checks if actual != expected
        }
        if row["companion_protective_order_type"] is not None:
            if row["companion_protective_order_type"] != row["protective_order_type"]:
                mismatches["companion_protective_order_type"] = (
                    row["companion_protective_order_type"],
                    row["protective_order_type"],
                )
            if row["companion_limit_price"] != row["protective_limit_price_scaled"]:
                mismatches["companion_limit_price"] = (
                    row["companion_limit_price"],
                    row["protective_limit_price_scaled"],
                )
        if mismatches:
            raise T2aBindingViolationError(
                "oto_expected_children for "
                f"{parent_client_order_id!r} disagrees with v5: {mismatches!r}"
            )
        return row

    def _require_t2a_replay_matches_persisted(
        self,
        conn: sqlite3.Connection,
        *,
        contingent_authorization_id: str,
        parent_client_order_id: str,
        canonical_identity: str,
        strategy_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
        expected_child: ExpectedChildSpec,
        existing_expected: sqlite3.Row,
    ) -> None:
        """15th-round independent-review remediation, Finding 1 (CRITICAL):
        a T2a call for a parent_client_order_id that already has an
        oto_expected_children row is a replay -- either a genuine retry
        (identical arguments) or a conflicting one (a caller asserting
        different values for an identity that was already durably
        admitted). The persisted parent `orders` row and the persisted
        `oto_expected_children` row are reloaded here and compared, field
        by field, against every argument this exact call asserts. A
        genuine retry matches every field exactly and this returns
        normally, letting the caller receive the deterministic stored
        expected_child_spec_id; any disagreement raises here, before this
        method (and therefore OtoSubmitter.submit's one broker RPC, which
        always runs strictly after t2a_presubmit_admission returns) can
        ever proceed."""
        self._verify_oec_binds_to_v5(conn, parent_client_order_id=parent_client_order_id)
        if existing_expected["expected_protective_order_type"] is None:
            raise AdmissionRowMissingError(
                f"T2a replay has no v6 companion row for {parent_client_order_id!r}"
            )
        order_row = conn.execute(
            "SELECT canonical_identity, strategy_id, symbol, side, quantity, order_type, "
            "time_in_force, limit_price FROM orders WHERE client_order_id = ?",
            (parent_client_order_id,),
        ).fetchone()
        if order_row is None:
            raise AdmissionRowMissingError(
                "t2a_presubmit_admission: an oto_expected_children row exists for "
                f"{parent_client_order_id!r} but its own parent orders row is missing"
            )

        mismatches: dict[str, tuple[object, object]] = {}
        if existing_expected["contingent_authorization_id"] != contingent_authorization_id:
            mismatches["contingent_authorization_id"] = (
                existing_expected["contingent_authorization_id"],
                contingent_authorization_id,
            )
        if order_row["canonical_identity"] != canonical_identity:
            mismatches["canonical_identity"] = (order_row["canonical_identity"], canonical_identity)
        if order_row["strategy_id"] != strategy_id:
            mismatches["strategy_id"] = (order_row["strategy_id"], strategy_id)
        if order_row["symbol"] != symbol:
            mismatches["symbol"] = (order_row["symbol"], symbol)
        if order_row["side"] != "buy":
            mismatches["side"] = (order_row["side"], "buy")
        if order_row["order_type"] != "limit":
            mismatches["order_type"] = (order_row["order_type"], "limit")
        if order_row["quantity"] != quantity:
            mismatches["quantity"] = (order_row["quantity"], quantity)
        if order_row["limit_price"] != limit_price:
            mismatches["limit_price"] = (order_row["limit_price"], limit_price)
        if order_row["time_in_force"] != time_in_force:
            mismatches["time_in_force"] = (order_row["time_in_force"], time_in_force)

        for field in (
            "parent_client_order_id",
            "symbol",
            "side",
            "max_quantity",
            "quantity_scale",
            "stop_price",
            "price_scale",
            "order_type",
            "limit_price",
            "time_in_force",
        ):
            persisted_value = (
                existing_expected["expected_limit_price"]
                if field == "limit_price"
                else existing_expected[field]
            )
            caller_value = getattr(expected_child, field)
            if persisted_value != caller_value:
                mismatches[f"expected_child.{field}"] = (persisted_value, caller_value)

        if mismatches:
            raise T2aBindingViolationError(
                f"T2a replay for {parent_client_order_id!r} disagrees with its own "
                f"already-persisted admission: {mismatches!r}"
            )

    def _require_phase7b_parent_adoption(
        self,
        conn: sqlite3.Connection,
        *,
        reservation: sqlite3.Row,
        cpa_row: sqlite3.Row,
        parent_client_order_id: str,
        canonical_identity: str,
        strategy_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
    ) -> None:
        """Phase 7 audit remediation, Task 1: proves a migrated CLAIMED
        `entry_reservation` was genuinely claimed by `Phase7BEntryReservationStore.
        admit_entry_reservation` — never merely schema-shaped — before T2a
        adopts its already-journaled parent order and writes only the
        `oto_expected_children` row for it. Performs no UPDATE or INSERT of
        its own; a mismatch here always raises before any mutation.

        Reuses `_require_cpa_bound_to_parent` (the CPA must already be
        bound to this exact parent — never a different one or NULL) and
        `_require_parent_order_terms_agree` (this call's own strategy_id/
        symbol/quantity/limit_price/time_in_force/canonical_identity must
        agree with the reservation's own persisted terms) rather than
        reimplementing either — the same two validators the legacy
        fresh-admission path below already runs. What only this path
        needs is proof that those *caller-asserted* terms also agree with
        the *already-persisted parent `orders` row* — the reservation-vs-
        caller agreement those two reused validators check is not, by
        itself, proof that the specific parent order this method is about
        to adopt (rather than some other row) matches, since that order
        was never journaled by this call in the first place."""
        entry_reservation_id = reservation["entry_reservation_id"]
        if reservation["expected_client_order_id"] != parent_client_order_id:
            raise T2aBindingViolationError(
                f"entry_reservation {entry_reservation_id!r}'s own expected_client_order_id "
                f"{reservation['expected_client_order_id']!r} disagrees with "
                f"parent_client_order_id {parent_client_order_id!r}"
            )
        if reservation["claimed_client_order_id"] != parent_client_order_id:
            raise T2aBindingViolationError(
                f"entry_reservation {entry_reservation_id!r}'s own claimed_client_order_id "
                f"{reservation['claimed_client_order_id']!r} disagrees with "
                f"parent_client_order_id {parent_client_order_id!r}"
            )
        if reservation["client_order_id_scheme"] != "strategy_signal_v1":
            raise T2aBindingViolationError(
                f"entry_reservation {entry_reservation_id!r}'s own client_order_id_scheme "
                f"{reservation['client_order_id_scheme']!r} disagrees with the one migrated-"
                "schema scheme T2a adoption ever accepts, 'strategy_signal_v1'"
            )
        if reservation["identity_source_type"] != "trigger_signal_envelope":
            raise T2aBindingViolationError(
                f"entry_reservation {entry_reservation_id!r}'s own identity_source_type "
                f"{reservation['identity_source_type']!r} disagrees with the one migrated-"
                "schema source type T2a adoption ever accepts, 'trigger_signal_envelope'"
            )
        if reservation["identity_source_id"] != reservation["trigger_key"]:
            raise T2aBindingViolationError(
                f"entry_reservation {entry_reservation_id!r}'s own identity_source_id "
                f"{reservation['identity_source_id']!r} disagrees with its own trigger_key "
                f"{reservation['trigger_key']!r}"
            )

        AdmissionStore._require_cpa_bound_to_parent(
            cpa_row,
            contingent_authorization_id=cpa_row["contingent_authorization_id"],
            expected_parent_client_order_id=parent_client_order_id,
        )
        self._require_parent_order_terms_agree(
            reservation,
            strategy_id=strategy_id,
            symbol=symbol,
            quantity=quantity,
            limit_price=limit_price,
            time_in_force=time_in_force,
            canonical_identity=canonical_identity,
        )

        order_row = conn.execute(
            "SELECT canonical_identity, strategy_id, symbol, side, quantity, order_type, "
            "time_in_force, limit_price FROM orders WHERE client_order_id = ?",
            (parent_client_order_id,),
        ).fetchone()
        if order_row is None:
            raise AdmissionRowMissingError(
                f"entry_reservation {entry_reservation_id!r} is CLAIMED at "
                f"{parent_client_order_id!r} on a migrated schema but its own parent orders "
                "row is missing — Phase7BEntryReservationStore.admit_entry_reservation always "
                "journals the parent atomically with the claim"
            )
        mismatches: dict[str, tuple[object, object]] = {}
        if order_row["canonical_identity"] != canonical_identity:
            mismatches["canonical_identity"] = (order_row["canonical_identity"], canonical_identity)
        if order_row["strategy_id"] != strategy_id:
            mismatches["strategy_id"] = (order_row["strategy_id"], strategy_id)
        if order_row["symbol"] != symbol:
            mismatches["symbol"] = (order_row["symbol"], symbol)
        if order_row["side"] != "buy":
            mismatches["side"] = (order_row["side"], "buy")
        if order_row["order_type"] != "limit":
            mismatches["order_type"] = (order_row["order_type"], "limit")
        if order_row["quantity"] != quantity:
            mismatches["quantity"] = (order_row["quantity"], quantity)
        if order_row["limit_price"] != limit_price:
            mismatches["limit_price"] = (order_row["limit_price"], limit_price)
        if order_row["time_in_force"] != time_in_force:
            mismatches["time_in_force"] = (order_row["time_in_force"], time_in_force)
        if mismatches:
            raise T2aBindingViolationError(
                f"migrated parent order {parent_client_order_id!r} disagrees with T2a's own "
                f"caller-asserted terms: {mismatches!r}"
            )

    @staticmethod
    def _require_cpa_matches_reservation(
        entry_reservation_id: str, reservation: sqlite3.Row, cpa_row: sqlite3.Row
    ) -> None:
        """14th-round independent-review remediation, Finding 1: defense-in-
        depth proof that the CPA now proven to belong to this exact
        entry_reservation (by entry_reservation_id, just above) also agrees
        with it on the protective basis T1 atomically created them both
        with — mirrors phase7b_entry_reservation_store._validate_
        authorization_basis's own field set (that module cannot be
        imported here without a circular import, since it itself imports
        from this one)."""
        mismatches: dict[str, tuple[object, object]] = {}
        if cpa_row["strategy_id"] != reservation["strategy_id"]:
            mismatches["strategy_id"] = (cpa_row["strategy_id"], reservation["strategy_id"])
        if cpa_row["symbol"] != reservation["symbol"]:
            mismatches["symbol"] = (cpa_row["symbol"], reservation["symbol"])
        if cpa_row["quantity_scale"] != reservation["quantity_scale"]:
            mismatches["quantity_scale"] = (
                cpa_row["quantity_scale"],
                reservation["quantity_scale"],
            )
        if cpa_row["authorized_quantity"] != reservation["original_quantity"]:
            mismatches["authorized_quantity_vs_original_quantity"] = (
                cpa_row["authorized_quantity"],
                reservation["original_quantity"],
            )
        if (
            cpa_row["position_episode_id"] is not None
            and reservation["position_episode_id"] is not None
            and cpa_row["position_episode_id"] != reservation["position_episode_id"]
        ):
            mismatches["position_episode_id"] = (
                cpa_row["position_episode_id"],
                reservation["position_episode_id"],
            )
        if mismatches:
            raise T2aBindingViolationError(
                f"contingent_protective_authorizations "
                f"{cpa_row['contingent_authorization_id']!r} linked to entry_reservation "
                f"{entry_reservation_id!r} disagrees with it on its protective basis: "
                f"{mismatches!r}"
            )

    @staticmethod
    def _require_cpa_bound_to_parent(
        cpa_row: sqlite3.Row,
        *,
        contingent_authorization_id: str,
        expected_parent_client_order_id: str | None,
    ) -> None:
        """16th-round independent-review remediation, Finding 1 (CRITICAL):
        the CPA's own persisted parent_client_order_id column is proven
        here against exactly what the caller expects it to be --
        `None` on a fresh admission (the CPA must not already be bound to
        any parent) or the real parent_client_order_id on a replay (the
        CPA must still be bound to exactly the parent this replay names,
        never NULL and never a different one). Reused unchanged by T2a's
        own t2a_presubmit_admission (both its fresh and replay paths) and
        by T2b's _full_chain_mismatch defense-in-depth, so persisted CPA-
        to-parent corruption is caught before OtoSubmitter.submit's one
        broker RPC is ever attempted, not only after it."""
        if cpa_row["parent_client_order_id"] != expected_parent_client_order_id:
            raise T2aBindingViolationError(
                f"contingent_protective_authorizations {contingent_authorization_id!r}'s own "
                f"parent_client_order_id {cpa_row['parent_client_order_id']!r} disagrees with "
                f"the expected {expected_parent_client_order_id!r}"
            )

    @staticmethod
    def _require_cpa_lifecycle_valid(
        cpa_row: sqlite3.Row,
        *,
        contingent_authorization_id: str,
        allowed_states: frozenset[str],
    ) -> None:
        """17th-round independent-review remediation, Finding 1 (CRITICAL):
        a CPA's own persisted state/activated_quantity/released_quantity/
        converted_quantity are proven here before T2a lets any pre-submit
        admission (fresh or replay) proceed to OtoSubmitter.submit's one
        broker RPC -- _require_cpa_matches_reservation and
        _require_cpa_bound_to_parent together prove the CPA's protective
        *basis* and its parent binding, but neither ever read its own
        lifecycle state at all. `allowed_states` is always one of the
        pre-activation states T2a itself can legitimately see before its
        own CLAIMED transition/replay return ('PENDING_ENTRY' for a
        genuinely new claim, 'CLAIMED' for a legitimate retry or replay
        of an already-admitted parent) or, for T2b's own
        _full_chain_mismatch defense-in-depth, the wider set of states a
        CPA can legitimately be in by T2b time. Any state in
        CONTINGENT_AUTHORIZATION_TRANSITIONS that is NOT one of
        PARTIALLY_ACTIVE/FULLY_ACTIVE/CONVERTED/RELEASED (this module's
        own _QUANTITY_REQUIRED_STATES) has never had anything activated,
        released, or converted -- its own quantity columns must still all
        read exactly zero, a schema-valid-but-impossible shape (e.g. a
        CLAIMED row with a directly-tampered nonzero activated_quantity)
        that no state-machine transition through this module's own API
        could ever produce. The exact accepted repro this closes: a valid
        durable T2a anchor (CPA CLAIMED, zero quantities), then only
        contingent_protective_authorizations.state mutated directly to
        TERMINAL -- an exact retry previously passed T2a's replay path
        entirely unchecked, reached the broker, and only failed
        afterward inside T2b's own _activate_and_convert_contingent_
        authorization call."""
        state = cpa_row["state"]
        if state not in allowed_states:
            raise T2aBindingViolationError(
                f"contingent_protective_authorizations {contingent_authorization_id!r} is in "
                f"state {state!r}, not one of the states valid at this stage: "
                f"{sorted(allowed_states)}"
            )
        if state not in AdmissionStore._QUANTITY_REQUIRED_STATES:
            for field in ("activated_quantity", "released_quantity", "converted_quantity"):
                if cpa_row[field] != 0:
                    raise T2aBindingViolationError(
                        f"contingent_protective_authorizations {contingent_authorization_id!r} "
                        f"in state {state!r} must have {field} == 0 (nothing activated/"
                        f"released/converted yet), got {cpa_row[field]!r}"
                    )
        else:
            # 17th-round independent-review remediation, Finding 1: a
            # replay reaching a legitimate post-activation state (e.g.
            # CONVERTED, after T2b already succeeded) must still have an
            # internally coherent quantity shape for that state — the
            # same rule _transition_contingent_authorization enforces at
            # write time, reused here read-only so a row corrupted to
            # (say) state='CONVERTED' with activated_quantity still 0
            # cannot pass merely because CONVERTED is an allowed state.
            try:
                AdmissionStore._require_cpa_quantity_shape_valid(
                    state=state,
                    authorized_quantity=cpa_row["authorized_quantity"],
                    activated_quantity=cpa_row["activated_quantity"],
                    released_quantity=cpa_row["released_quantity"],
                    converted_quantity=cpa_row["converted_quantity"],
                )
            except InvalidContingentAuthorizationQuantityError as exc:
                raise T2aBindingViolationError(
                    f"contingent_protective_authorizations {contingent_authorization_id!r} in "
                    f"state {state!r} has an internally incoherent quantity shape: {exc}"
                ) from exc

    @staticmethod
    def _require_cpa_quantity_shape_valid(
        *,
        state: str,
        authorized_quantity: int,
        activated_quantity: int,
        released_quantity: int,
        converted_quantity: int,
    ) -> None:
        """Shared per-state contingent-authorization quantity-lifecycle
        shape check. Originally inline in _transition_contingent_
        authorization (11th/12th-round independent-review remediation);
        extracted here (17th round, Finding 1) so _require_cpa_lifecycle_
        valid can reuse the exact same coherence rules, read-only,
        against an already-persisted row — never a second,
        independently-drifting copy of the same state-shape logic."""
        if (
            activated_quantity > authorized_quantity
            or released_quantity > authorized_quantity
            or activated_quantity + released_quantity > authorized_quantity
            or converted_quantity > activated_quantity
        ):
            raise InvalidContingentAuthorizationQuantityError(
                f"activated_quantity {activated_quantity}/released_quantity "
                f"{released_quantity}/converted_quantity {converted_quantity} disagree with "
                f"authorized_quantity {authorized_quantity}"
            )
        fully_accounted_for = activated_quantity + released_quantity == authorized_quantity
        under_accounted_for = activated_quantity + released_quantity < authorized_quantity
        if state == "PARTIALLY_ACTIVE":
            if activated_quantity <= 0 or converted_quantity != 0 or not under_accounted_for:
                raise InvalidContingentAuthorizationQuantityError(
                    "'PARTIALLY_ACTIVE' requires activated_quantity > 0 and activated_quantity + "
                    "released_quantity to remain strictly below authorized_quantity, with "
                    "converted_quantity == 0 — a "
                    "fully-accounted-for authorization is 'FULLY_ACTIVE', not 'PARTIALLY_ACTIVE'"
                )
        elif state == "FULLY_ACTIVE":
            if activated_quantity <= 0 or converted_quantity != 0 or not fully_accounted_for:
                raise InvalidContingentAuthorizationQuantityError(
                    "'FULLY_ACTIVE' requires activated_quantity > 0 and activated_quantity + "
                    "released_quantity to exactly equal authorized_quantity, with "
                    "converted_quantity == 0"
                )
        elif state == "CONVERTED":
            if activated_quantity <= 0 or not fully_accounted_for:
                raise InvalidContingentAuthorizationQuantityError(
                    "'CONVERTED' requires activated_quantity > 0 and activated_quantity + "
                    "released_quantity to exactly equal authorized_quantity — every authorized "
                    "share must already be accounted for, as activated or released, before "
                    "conversion"
                )
            if converted_quantity != activated_quantity:
                raise InvalidContingentAuthorizationQuantityError(
                    "'CONVERTED' requires converted_quantity to exactly equal "
                    "activated_quantity — a materialized OTO child either converts in full or "
                    "the authorization is not really 'CONVERTED'"
                )
        elif state == "RELEASED":
            # 12th-round independent-review remediation, Finding 3:
            # PARTIALLY_ACTIVE/FULLY_ACTIVE/CONVERTED each require every
            # authorized share to be exactly accounted for — RELEASED
            # had no such requirement at all, letting activated_
            # quantity=0/released_quantity=0 (nothing genuinely
            # released, nothing accounted for) reach a terminal state
            # that claims the authorization is fully resolved.
            # released_quantity > 0 is required because a RELEASED
            # authorization that released nothing is a contradiction —
            # that shape (activated_quantity == authorized_quantity,
            # released_quantity == 0) belongs to FULLY_ACTIVE/CONVERTED,
            # never RELEASED.
            if released_quantity <= 0 or not fully_accounted_for:
                raise InvalidContingentAuthorizationQuantityError(
                    "'RELEASED' requires released_quantity > 0 and activated_quantity + "
                    "released_quantity to exactly equal authorized_quantity — every authorized "
                    "share must already be accounted for, as activated or released, and "
                    "something must genuinely have been released"
                )

    @staticmethod
    def _require_canonical_order_identifier(label: str, value: object) -> str:
        if (
            type(value) is not str
            or not value
            or value.strip() != value
            or len(value) > 128
            or any(character.isspace() or not character.isprintable() for character in value)
        ):
            raise T2aBindingViolationError(
                f"{label} {value!r} must be a canonical, non-empty identifier of at most "
                "128 printable non-whitespace characters"
            )
        return value

    @staticmethod
    def _require_valid_parent_broker_evidence(
        *,
        parent_broker_order_id: object,
        parent_status: object,
        parent_filled_quantity: object,
        parent_quantity: float,
        quantity_scale: int,
    ) -> str:
        """17th-round independent-review remediation, Finding 2 (CRITICAL):
        parent_broker_order_id must be a non-empty canonical string;
        parent_status must be one of the statuses a synchronous OTO
        submit response (or crash-recovery lookup) can legitimately
        report; parent_filled_quantity must be a real, finite,
        non-negative number, exactly representable at its own quantity
        scale (round-tripped through the same FLOOR scaled-integer
        conversion _require_finite_positive_at_scale uses), and never an
        overfill (never exceeding the parent order's own persisted
        quantity). Deliberately does not require filled_quantity/status
        coherence beyond the overfill bound — a status of 'filled' with
        filled_quantity below the parent's own quantity, or 'accepted'
        with a nonzero-but-bounded filled_quantity, is not asserted on
        here; those are legitimate-shaped values that a persisted-
        evidence comparison (the already-resolved replay's own
        conflicting-evidence check) is responsible for catching against
        the durable original, not this domain check."""
        AdmissionStore._require_canonical_order_identifier(
            "parent_broker_order_id", parent_broker_order_id
        )
        if type(parent_status) is not str or parent_status not in _PARENT_OTO_STATUS_TO_CANONICAL:
            raise T2aBindingViolationError(
                f"parent_status {parent_status!r} is not one of the statuses a synchronous OTO "
                "submit response/crash-recovery lookup can legitimately report: "
                f"{sorted(_PARENT_OTO_STATUS_TO_CANONICAL)}"
            )
        canonical_status = _PARENT_OTO_STATUS_TO_CANONICAL[parent_status]
        if type(parent_filled_quantity) is bool or not isinstance(
            parent_filled_quantity, (int, float)
        ):
            raise T2aBindingViolationError(
                f"parent_filled_quantity {parent_filled_quantity!r} must be a real finite number"
            )
        if not math.isfinite(parent_filled_quantity):
            raise T2aBindingViolationError(
                f"parent_filled_quantity {parent_filled_quantity!r} must be finite"
            )
        if parent_filled_quantity < 0:
            raise T2aBindingViolationError(
                f"parent_filled_quantity {parent_filled_quantity!r} must be non-negative"
            )
        if parent_filled_quantity == 0 and math.copysign(1.0, float(parent_filled_quantity)) < 0:
            raise T2aBindingViolationError(
                "parent_filled_quantity must use canonical positive zero, never signed "
                "negative zero"
            )
        scaled = to_scaled_int(
            Decimal(str(parent_filled_quantity)), quantity_scale, RoundingDirection.FLOOR
        )
        if float(from_scaled_int(scaled, quantity_scale)) != parent_filled_quantity:
            raise T2aBindingViolationError(
                f"parent_filled_quantity {parent_filled_quantity!r} carries precision beyond "
                f"its own quantity scale {quantity_scale!r}"
            )
        if parent_filled_quantity > parent_quantity:
            raise T2aBindingViolationError(
                f"parent_filled_quantity {parent_filled_quantity!r} exceeds the parent order's "
                f"own quantity {parent_quantity!r} — an overfill is never legitimate evidence"
            )
        if canonical_status == OrderStatus.FILLED.value:
            if parent_filled_quantity != parent_quantity:
                raise T2aBindingViolationError(
                    "parent_status 'filled' requires parent_filled_quantity to exactly equal "
                    f"the parent quantity {parent_quantity!r}"
                )
        elif canonical_status == OrderStatus.PARTIALLY_FILLED.value:
            if not 0 < parent_filled_quantity < parent_quantity:
                raise T2aBindingViolationError(
                    "parent_status 'partially_filled' requires 0 < parent_filled_quantity < "
                    f"parent quantity {parent_quantity!r}"
                )
        elif parent_filled_quantity != 0:
            raise T2aBindingViolationError(
                f"parent_status {canonical_status!r} requires parent_filled_quantity == 0"
            )
        return canonical_status

    @staticmethod
    def _require_valid_child_identity(
        *, child_client_order_id: object, parent_client_order_id: str
    ) -> None:
        AdmissionStore._require_canonical_order_identifier(
            "child_client_order_id", child_client_order_id
        )
        if child_client_order_id == parent_client_order_id:
            raise T2aBindingViolationError(
                "child_client_order_id must differ from its parent_client_order_id"
            )

    @staticmethod
    def _require_valid_child_broker_evidence(
        *,
        broker_child_order_id: object,
        status: object,
        evidence: object,
    ) -> None:
        """17th-round independent-review remediation, Finding 3
        (IMPORTANT): broker_child_order_id must be a non-empty string;
        status must be the one shape a freshly-submitted OTO stop-loss
        child can legitimately report; evidence must be a non-empty
        string. Run before a child's evidence is ever anchored as the
        durable original (first ingestion) and before an already-
        resolved replay's own evidence is trusted for comparison against
        that original."""
        AdmissionStore._require_canonical_order_identifier(
            "broker_child_order_id", broker_child_order_id
        )
        if not isinstance(status, str) or status not in _LEGITIMATE_CHILD_BROKER_STATUSES:
            raise T2aBindingViolationError(
                f"child status {status!r} is not one of the statuses a freshly-submitted OTO "
                f"stop-loss child can legitimately report: "
                f"{sorted(_LEGITIMATE_CHILD_BROKER_STATUSES)}"
            )
        if (
            type(evidence) is not str
            or not evidence
            or evidence.strip() != evidence
            or len(evidence) > 4096
            or any(not character.isprintable() for character in evidence)
        ):
            raise T2aBindingViolationError(
                f"child evidence {evidence!r} must be canonical non-empty printable text "
                "of at most 4096 characters"
            )

    @staticmethod
    def _unexpected_broker_order_id_owners(
        conn: sqlite3.Connection,
        *,
        broker_order_id: str,
        permitted_client_order_id: str,
    ) -> tuple[str, ...]:
        """Return every local order improperly claiming a broker identity.

        Broker order IDs are provenance, not descriptive metadata.  A valid
        parent or child may own its own ID, but no other journal row may claim
        that same broker-side identity.  The ordered tuple keeps diagnostics
        deterministic even in a corrupt database containing multiple owners.
        """
        rows = conn.execute(
            "SELECT client_order_id FROM orders WHERE broker_order_id = ? "
            "ORDER BY client_order_id",
            (broker_order_id,),
        ).fetchall()
        return tuple(
            row["client_order_id"]
            for row in rows
            if row["client_order_id"] != permitted_client_order_id
        )

    @staticmethod
    def _require_finite_positive_at_scale(label: str, value: float, scale: int) -> None:
        """15th-round independent-review remediation, Finding 3: every
        parent limit/stop price must be a real, finite, strictly positive
        number that is exactly representable at its own declared price
        scale -- never NaN/inf (both silently pass a bare `>` ceiling
        comparison in Python), never negative/zero, never a hostile type
        (a `bool` is technically an `int` but is never a legitimate price;
        a `Decimal` or a numeric-looking `str` bypasses the float-only
        contract this module's callers already commit to). Exact-scale
        representability is checked by round-tripping through the same
        FLOOR scaled-integer conversion every other price in this module
        uses -- a value carrying precision finer than `scale` would
        silently lose it on the next conversion, and this catches that
        before it ever happens."""
        if type(value) is bool or not isinstance(value, (int, float)):
            raise T2aBindingViolationError(f"{label} {value!r} must be a real finite number")
        if not math.isfinite(value):
            raise T2aBindingViolationError(f"{label} {value!r} must be finite")
        if value <= 0:
            raise T2aBindingViolationError(f"{label} {value!r} must be strictly positive")
        scaled = to_scaled_int(Decimal(str(value)), scale, RoundingDirection.FLOOR)
        if float(from_scaled_int(scaled, scale)) != value:
            raise T2aBindingViolationError(
                f"{label} {value!r} carries precision beyond its own price scale {scale!r}"
            )

    def _require_parent_order_terms_agree(
        self,
        reservation: sqlite3.Row,
        *,
        strategy_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
        canonical_identity: str,
    ) -> None:
        """14th-round independent-review remediation, Finding 1: the
        parent order's own strategy_id/symbol/quantity/time_in_force/
        canonical_identity are proven against the entry_reservation's own
        persisted truth here, before any mutation — never journaled from
        raw caller trust. quantity is required to exactly equal the
        reservation's own original_quantity (the one quantity T2a ever
        claims a reservation for — entry_reservations.remaining_quantity
        always equals original_quantity at T2a's own pre-fill claim time,
        since T2a only ever runs against a RESERVED/still-unfilled
        reservation); limit_price is bounded at (never above) the
        reservation's own max_limit_price ceiling, matching that column's
        name. canonical_identity is proven by its strategy_id|symbol|side
        prefix — the fourth segment (decision_time) is not asserted on
        here: unlike Phase 7B's fully envelope-derived entry-admission
        path, an entry_reservation claimed via this OTO path is not
        required to trace back to a strategy_signal trigger (T1's own
        _guard_strategy_signal_envelope_prerequisite only applies when
        trigger_type is or was 'strategy_signal'), so a trigger_signal_
        envelopes join is not a sound universal precondition here."""
        if strategy_id != reservation["strategy_id"]:
            raise T2aBindingViolationError(
                f"strategy_id {strategy_id!r} disagrees with entry_reservation's own "
                f"strategy_id {reservation['strategy_id']!r}"
            )
        if symbol != reservation["symbol"]:
            raise T2aBindingViolationError(
                f"symbol {symbol!r} disagrees with entry_reservation's own symbol "
                f"{reservation['symbol']!r}"
            )
        expected_quantity = float(
            from_scaled_int(reservation["original_quantity"], reservation["quantity_scale"])
        )
        if quantity != expected_quantity:
            raise T2aBindingViolationError(
                f"quantity {quantity!r} disagrees with entry_reservation's own "
                f"original_quantity {expected_quantity!r} (scale "
                f"{reservation['quantity_scale']!r})"
            )
        # 15th-round independent-review remediation, Finding 3: previously
        # only the ceiling comparison below existed -- `nan > x` and
        # `inf > x` are both False in Python, so a NaN or +inf limit_price
        # silently passed it, and a negative/zero limit_price was never
        # rejected at all. Finiteness/positivity/scale-domain are proven
        # here, before the ceiling comparison, which now only needs to
        # reason about ordinary finite numbers.
        AdmissionStore._require_finite_positive_at_scale(
            "limit_price", limit_price, reservation["price_scale"]
        )
        max_limit_price = float(
            from_scaled_int(reservation["max_limit_price"], reservation["price_scale"])
        )
        if limit_price > max_limit_price:
            raise T2aBindingViolationError(
                f"limit_price {limit_price!r} exceeds entry_reservation's own max_limit_price "
                f"ceiling {max_limit_price!r} (scale {reservation['price_scale']!r})"
            )
        expected_time_in_force = resolve_entry_execution_terms(symbol, config_dir=self._config_dir)[
            1
        ]
        if time_in_force != expected_time_in_force:
            raise T2aBindingViolationError(
                f"time_in_force {time_in_force!r} disagrees with configured entry "
                f"time_in_force {expected_time_in_force!r}"
            )
        expected_prefix = f"{reservation['strategy_id']}|{reservation['symbol']}|buy|"
        if not canonical_identity.startswith(expected_prefix):
            raise T2aBindingViolationError(
                f"canonical_identity {canonical_identity!r} does not start with the expected "
                f"strategy_id|symbol|side prefix {expected_prefix!r}"
            )

    def _require_expected_child_binds_to_cpa(
        self,
        reservation: sqlite3.Row,
        cpa_row: sqlite3.Row,
        expected_child: dict,
        *,
        parent_client_order_id: str,
        parent_limit_price: float,
    ) -> None:
        """14th-round independent-review remediation, Finding 1: binds the
        persisted oto_expected_children row's own symbol/quantity_scale/
        max_quantity to the CPA's own (now proven-to-belong) protective
        basis and protectable quantity, before any mutation — narrowing
        the window t2b_response_ingestion's own pre-existing
        _authorization_quantity_mismatch check (13th round) already
        closes at T2b time, so a mismatch is caught here too, before the
        parent is ever journaled or a broker RPC is even attempted.
        order_type/time_in_force are bound to the one values
        OtoSubmitter.submit ever constructs.

        15th-round independent-review remediation, Finding 3: previously
        omitted parent_client_order_id/side/stop_price/price_scale
        entirely — a hostile or corrupted expected_child could name a
        different parent, a BUY-side "protective" child, or a stop price
        with no relationship to any real entry price, and none of it was
        ever checked. `expected_child` is a plain field mapping (not the
        `ExpectedChildSpec` model directly) so this same validator can
        run unchanged against a freshly-constructed T2a call, a T2b
        persisted `oto_expected_children` row read back as a `dict`, or
        any other future caller — one pure function, never two
        independently-drifting copies.

        16th-round independent-review remediation, Finding 2: the stop-
        price economic-sanity check below previously compared against
        the entry_reservation's own max_limit_price CEILING -- an upper
        authority over what the parent's own limit_price is ever allowed
        to be, never a proxy for what it actually IS. The exact accepted
        repro: a BUY parent admitted with a real limit_price of $10.00
        (a reservation authorizing up to $250.00) together with a
        protective SELL stop of $200.00 — below the $250.00 ceiling, but
        far above the $10.00 the parent could actually pay to enter,
        an economically backwards "protective" stop that still RESOLVED
        and CONVERTED. `parent_limit_price` is now the caller's own
        validated argument at T2a's fresh-admission call, or the
        persisted parent `orders` row's own limit_price at T2b's
        `_full_chain_mismatch` — never the reservation's ceiling, which
        remains authority only over the parent's own limit_price via
        `_require_parent_order_terms_agree`, not over this stop/limit
        relationship."""
        if expected_child["parent_client_order_id"] != parent_client_order_id:
            raise T2aBindingViolationError(
                "expected_child parent_client_order_id "
                f"{expected_child['parent_client_order_id']!r} disagrees with the actual "
                f"parent_client_order_id {parent_client_order_id!r}"
            )
        if expected_child["symbol"] != cpa_row["symbol"]:
            raise T2aBindingViolationError(
                f"expected_child symbol {expected_child['symbol']!r} disagrees with its "
                f"contingent_protective_authorizations row's own symbol {cpa_row['symbol']!r}"
            )
        if expected_child["side"] != "sell":
            raise T2aBindingViolationError(
                f"expected_child side {expected_child['side']!r} disagrees with the one side "
                "a protective stop-loss child on a long position can ever be, 'sell'"
            )
        if expected_child["quantity_scale"] != cpa_row["quantity_scale"]:
            raise T2aBindingViolationError(
                f"expected_child quantity_scale {expected_child['quantity_scale']!r} disagrees "
                "with its contingent_protective_authorizations row's own quantity_scale "
                f"{cpa_row['quantity_scale']!r}"
            )
        protectable_quantity = cpa_row["authorized_quantity"] - cpa_row["released_quantity"]
        if expected_child["max_quantity"] != protectable_quantity:
            raise T2aBindingViolationError(
                f"expected_child max_quantity {expected_child['max_quantity']!r} disagrees with "
                "its contingent_protective_authorizations row's own protectable quantity "
                f"{protectable_quantity!r} (authorized {cpa_row['authorized_quantity']!r} minus "
                f"released {cpa_row['released_quantity']!r})"
            )
        _entry_order_type, expected_time_in_force, expected_protective_order_type = (
            resolve_entry_execution_terms(expected_child["symbol"], config_dir=self._config_dir)
        )
        if expected_child["order_type"] != expected_protective_order_type:
            raise T2aBindingViolationError(
                f"expected_child order_type {expected_child['order_type']!r} disagrees with the "
                "one order_type OtoSubmitter.submit ever constructs, 'stop'. (No production "
                "call site ever constructs 'stop_limit', so its own limit-price semantics have "
                "nothing to validate here — this check rejects it outright rather than silently "
                "admitting an order shape nothing downstream is proven to handle.)"
            )
        if expected_child["time_in_force"] != expected_time_in_force:
            raise T2aBindingViolationError(
                f"expected_child time_in_force {expected_child['time_in_force']!r} disagrees "
                f"with the one production time_in_force this equity-only OTO path ever uses, "
                f"{expected_time_in_force!r}"
            )
        if expected_child["price_scale"] != reservation["price_scale"]:
            raise T2aBindingViolationError(
                f"expected_child price_scale {expected_child['price_scale']!r} disagrees with "
                f"its entry_reservation's own authoritative price_scale "
                f"{reservation['price_scale']!r}"
            )
        AdmissionStore._require_finite_positive_at_scale(
            "expected_child stop_price",
            float(from_scaled_int(expected_child["stop_price"], expected_child["price_scale"])),
            expected_child["price_scale"],
        )
        real_stop_price = float(
            from_scaled_int(expected_child["stop_price"], expected_child["price_scale"])
        )
        if real_stop_price >= parent_limit_price:
            raise T2aBindingViolationError(
                f"expected_child stop_price {real_stop_price!r} must be strictly below the "
                f"actual parent entry limit_price {parent_limit_price!r} — a protective "
                "sell-stop on a long position can never sit at or above what the parent is "
                "actually entering at"
            )

        if expected_protective_order_type == "stop_limit":
            if expected_child["limit_price"] is None:
                raise T2aBindingViolationError(
                    "expected_child limit_price is required for a stop_limit child"
                )
            real_limit_price = float(
                from_scaled_int(expected_child["limit_price"], expected_child["price_scale"])
            )
            self._require_finite_positive_at_scale(
                "expected_child limit_price", real_limit_price, expected_child["price_scale"]
            )
            if real_limit_price >= real_stop_price:
                raise T2aBindingViolationError(
                    "expected_child limit_price must be strictly below its own stop_price"
                )
        elif expected_child["limit_price"] is not None:
            raise T2aBindingViolationError(
                "expected_child limit_price must be None for a stop child"
            )

    # --- T2b: oto_response_ingestion ---

    def t2b_response_ingestion(
        self,
        *,
        parent_client_order_id: str,
        parent_broker_order_id: str,
        parent_status: str,
        parent_filled_quantity: float,
        children: list[ResolvedChildEvidence],
    ) -> T2bResult:
        """T2b: ingests the synchronous submit response (or crash-recovery
        evidence) for one OTO parent. Strictly idempotent (architecture
        review item 3): validates exactly one child matching the expected
        specification before accepting it; a repeat call with identical
        evidence is a no-op; zero children, multiple children, or any
        specification mismatch blocks the associated trigger rather than
        guessing; a *conflicting* replay (different child identity for the
        same expected spec) is never silently overwritten.
        """
        with self._unit_of_work() as conn:
            _require_v6_companion_schema_authority(conn)
            self._verify_oec_binds_to_v5(conn, parent_client_order_id=parent_client_order_id)
            expected_row = conn.execute(
                "SELECT oec.*, ocpl.protective_order_type AS expected_protective_order_type, "
                "ocpl.limit_price AS expected_limit_price, ocpl.limit_price "
                "FROM oto_expected_children oec "
                "JOIN oto_expected_child_protective_limits ocpl "
                "ON ocpl.expected_child_spec_id = oec.expected_child_spec_id "
                "WHERE oec.parent_client_order_id = ?",
                (parent_client_order_id,),
            ).fetchone()
            if expected_row is None:
                raise ValueError(
                    f"t2b_response_ingestion: no oto_expected_children row for "
                    f"{parent_client_order_id!r} — T2a must run first"
                )

            trigger_key = self._trigger_key_for_parent(conn, parent_client_order_id)

            # 17th-round independent-review remediation, Finding 2
            # (CRITICAL): the caller-supplied parent_broker_order_id/
            # parent_status/parent_filled_quantity were previously never
            # validated at all before being trusted -- the exact accepted
            # repro: parent_broker_order_id='', parent_status=
            # 'NOT_A_STATUS', parent_filled_quantity=-1.0 alongside an
            # otherwise-valid matching child returned RESOLVED, persisted
            # exactly those values, and CONVERTED the CPA. This runs
            # unconditionally, before any parent UPDATE, child insert,
            # expected resolution, or CPA transition -- including every
            # blocked path below (each of which calls
            # _preserve_parent_evidence) and the already-resolved
            # replay's own equality comparison, so a bad replay is never
            # merely treated as trustworthy on the strength of an
            # already-resolved match.
            parent_order_row = conn.execute(
                "SELECT quantity FROM orders WHERE client_order_id = ?", (parent_client_order_id,)
            ).fetchone()
            if parent_order_row is None:
                raise AdmissionRowMissingError(
                    f"t2b_response_ingestion: no orders row for parent "
                    f"{parent_client_order_id!r} — T2a must run first"
                )
            try:
                canonical_parent_status = self._require_valid_parent_broker_evidence(
                    parent_broker_order_id=parent_broker_order_id,
                    parent_status=parent_status,
                    parent_filled_quantity=parent_filled_quantity,
                    parent_quantity=parent_order_row["quantity"],
                    quantity_scale=expected_row["quantity_scale"],
                )
            except T2aBindingViolationError as exc:
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_PARENT_EVIDENCE,
                    detail=str(exc),
                )

            # Blocked-path parent-evidence preservation (Phase 7A audit
            # amendment, item 6): the parent's own broker evidence
            # (broker_order_id/status/filled_quantity) came from the same
            # synchronous response or crash-recovery lookup as the
            # malformed child data, and is independently trustworthy — it
            # is retained on every blocked path below for reconciliation
            # and operator diagnosis. Only the *child* evidence is ever
            # withheld. This never links or accepts an invalid child row.
            def _preserve_parent_evidence() -> None:
                self._update_order_row(
                    conn,
                    client_order_id=parent_client_order_id,
                    status=canonical_parent_status,
                    broker_order_id=parent_broker_order_id,
                    filled_quantity=parent_filled_quantity,
                )

            if len(children) == 0:
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_ZERO_CHILDREN,
                    detail="Nested response contained zero children for an OTO parent.",
                )
            if len(children) > 1:
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_MULTIPLE_CHILDREN,
                    detail=f"Nested response contained {len(children)} children, expected 1.",
                )

            child = children[0]
            try:
                self._require_valid_child_identity(
                    child_client_order_id=child.child_client_order_id,
                    parent_client_order_id=parent_client_order_id,
                )
                self._require_valid_child_broker_evidence(
                    broker_child_order_id=child.broker_child_order_id,
                    status=child.status,
                    evidence=child.evidence,
                )
            except T2aBindingViolationError as exc:
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE,
                    detail=str(exc),
                )
            mismatch = self._spec_mismatch(expected_row, child)
            if mismatch is not None:
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH,
                    detail=mismatch,
                )

            # 13th-round independent-review remediation, Finding 2:
            # `_spec_mismatch` only ever binds `child` to the caller-
            # persisted `oto_expected_children` row -- it never ties either
            # of those back to the *authorization's own* economically-
            # protectable quantity. Without this, a caller could persist
            # (at T2a) an `expected_child` sized nothing like what the CPA
            # actually authorizes, and a broker-confirmed child matching
            # that wrong spec would still convert the CPA at its full real
            # quantity -- the exact accepted repro: a CPA authorizing 100.0
            # real shares converts to CONVERTED while the real protective
            # child covers only 0.0001 shares. The CPA row is re-fetched
            # fresh here (never assumed from whatever T2a saw) so a
            # legitimate release that races in between T2a and T2b is
            # caught too, not just a spec that was already wrong at T2a
            # time. Every comparison is by economic quantity
            # (`from_scaled_int`), and quantity_scale identity is required
            # even when two different scales would coincidentally produce
            # the same economic value -- a same-value spoof through a
            # different scale is never silently accepted.
            cpa_row_for_quantity_check = conn.execute(
                "SELECT quantity_scale, authorized_quantity, released_quantity "
                "FROM contingent_protective_authorizations WHERE contingent_authorization_id = ?",
                (expected_row["contingent_authorization_id"],),
            ).fetchone()
            if cpa_row_for_quantity_check is None:
                raise AdmissionRowMissingError(
                    "t2b_response_ingestion: no contingent_protective_authorizations row for "
                    f"{expected_row['contingent_authorization_id']!r} — T1 must run first"
                )
            authorization_mismatch = self._authorization_quantity_mismatch(
                cpa_row_for_quantity_check, expected_row
            )
            if authorization_mismatch is not None:
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH,
                    detail=authorization_mismatch,
                )

            # 15th-round independent-review remediation, Finding 2: every
            # check above binds `child`/`expected_row` to each other and
            # to the CPA's own protectable quantity -- none of it re-
            # proves the persisted entry_reservation/CPA/parent-order
            # chain is still internally consistent with itself. Exact
            # repro: a legitimate 100-share T2a, then the persisted
            # parent `orders.quantity` mutated to 1000 directly (tampering
            # or corruption) strictly between T2a and T2b -- T2b would
            # previously still RESOLVED and CONVERTED the CPA at 100
            # while the parent order it is nominally protecting reads
            # 1000. The full chain is reloaded and revalidated here,
            # reusing the exact same pure validators T2a's own fresh-
            # admission path already enforces, so the two call sites can
            # never independently drift.
            existing_child = conn.execute(
                "SELECT child_client_order_id FROM oto_children WHERE expected_child_spec_id = ?",
                (expected_row["expected_child_spec_id"],),
            ).fetchone()
            if existing_child is None:
                colliding_order = conn.execute(
                    "SELECT client_order_id FROM orders WHERE client_order_id = ?",
                    (child.child_client_order_id,),
                ).fetchone()
                if colliding_order is not None:
                    return T2bResult(
                        outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE,
                        detail=(
                            f"child_client_order_id {child.child_client_order_id!r} collides with "
                            "an existing order that is not this expected OTO child"
                        ),
                    )

            # Preserve the established deterministic classification for a
            # replay naming a different child.  Broker-ID ownership belongs
            # to first ingestion and to an identity-matching resolved replay;
            # a different child identity is already an explicit conflicting
            # replay and must not be reclassified merely because it repeats
            # the durable child's broker ID.
            if (
                existing_child is not None
                and existing_child["child_client_order_id"] != child.child_client_order_id
            ):
                caller_child_already_materialized = conn.execute(
                    "SELECT client_order_id FROM orders WHERE client_order_id = ?",
                    (child.child_client_order_id,),
                ).fetchone()
                if caller_child_already_materialized is None:
                    _preserve_parent_evidence()
                    self._block_trigger(conn, trigger_key, "MANUAL_RESOLUTION_REQUIRED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_REPLAY,
                    detail=(
                        f"Existing child {existing_child['child_client_order_id']!r} conflicts "
                        f"with replayed evidence for {child.child_client_order_id!r} — never "
                        "overwritten; zero writes made."
                    ),
                )

            # Nineteenth-round independent-review remediation (CRITICAL):
            # broker order IDs must have one unambiguous local owner.  Client
            # order identity checks alone previously allowed a protective
            # child to reuse its parent's broker ID or an unrelated order's
            # broker ID, and also allowed a parent broker ID already owned by
            # an unrelated order.  Validate both directions before the first
            # successful-ingestion write.  On a resolved replay, re-prove
            # ownership as well so later journal corruption cannot pass the
            # otherwise-exact replay fast path.
            if parent_broker_order_id == child.broker_child_order_id:
                outcome = (
                    T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_CHILD_EVIDENCE
                    if existing_child is not None
                    else T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE
                )
                return T2bResult(
                    outcome=outcome,
                    detail=(
                        f"child broker order ID {child.broker_child_order_id!r} reuses its "
                        "parent's broker order ID; broker provenance must be unique; zero "
                        "writes made."
                    ),
                )

            unexpected_parent_owners = self._unexpected_broker_order_id_owners(
                conn,
                broker_order_id=parent_broker_order_id,
                permitted_client_order_id=parent_client_order_id,
            )
            if unexpected_parent_owners:
                outcome = (
                    T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_PARENT_EVIDENCE
                    if existing_child is not None
                    else T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_PARENT_EVIDENCE
                )
                return T2bResult(
                    outcome=outcome,
                    detail=(
                        f"parent broker order ID {parent_broker_order_id!r} is also owned by "
                        f"unexpected local order(s) {unexpected_parent_owners!r}; zero writes "
                        "made."
                    ),
                )

            unexpected_child_owners = self._unexpected_broker_order_id_owners(
                conn,
                broker_order_id=child.broker_child_order_id,
                permitted_client_order_id=child.child_client_order_id,
            )
            if unexpected_child_owners:
                outcome = (
                    T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_CHILD_EVIDENCE
                    if existing_child is not None
                    else T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE
                )
                return T2bResult(
                    outcome=outcome,
                    detail=(
                        f"child broker order ID {child.broker_child_order_id!r} is also owned by "
                        f"unexpected local order(s) {unexpected_child_owners!r}; zero writes "
                        "made."
                    ),
                )

            chain_mismatch = self._full_chain_mismatch(
                conn,
                entry_reservation_id=self._entry_reservation_id_for_parent(
                    conn, parent_client_order_id
                ),
                contingent_authorization_id=expected_row["contingent_authorization_id"],
                parent_client_order_id=parent_client_order_id,
                expected_row=expected_row,
                allowed_cpa_states=frozenset(
                    {"CONVERTED"} if existing_child is not None else {"CLAIMED"}
                ),
            )
            if chain_mismatch is not None:
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH,
                    detail=chain_mismatch,
                )

            if existing_child is not None:
                if existing_child["child_client_order_id"] == child.child_client_order_id:
                    # 16th-round independent-review remediation, Finding 3:
                    # a matching child identity alone was previously
                    # sufficient to return ALREADY_RESOLVED_MATCHING --
                    # this replay's own parent_broker_order_id/
                    # parent_status/parent_filled_quantity were never
                    # checked against what the ORIGINAL resolution
                    # actually persisted on the parent orders row. The
                    # exact accepted repro: an exact child replay but
                    # parent_broker_order_id='DIFFERENT'/parent_status=
                    # 'filled'/parent_filled_quantity=99.0 previously still
                    # returned a deterministic "matching" replay, silently
                    # discarding disagreeing parent broker evidence. The
                    # persisted parent orders row is reloaded and compared
                    # field by field before this fast path is trusted; any
                    # disagreement returns the new MANUAL_RESOLUTION_
                    # REQUIRED_CONFLICTING_PARENT_EVIDENCE outcome with
                    # zero writes, preserving the already-resolved state
                    # exactly as it was -- never _preserve_parent_evidence
                    # (which would itself write the very evidence just
                    # proven untrustworthy).
                    persisted_parent = conn.execute(
                        "SELECT broker_order_id, status, filled_quantity FROM orders "
                        "WHERE client_order_id = ?",
                        (parent_client_order_id,),
                    ).fetchone()
                    if persisted_parent is None:
                        raise AdmissionRowMissingError(
                            "t2b_response_ingestion: already-resolved replay for "
                            f"{parent_client_order_id!r} but its own orders row is missing"
                        )
                    parent_evidence_mismatches: dict[str, tuple[object, object]] = {}
                    if persisted_parent["broker_order_id"] != parent_broker_order_id:
                        parent_evidence_mismatches["parent_broker_order_id"] = (
                            persisted_parent["broker_order_id"],
                            parent_broker_order_id,
                        )
                    if persisted_parent["status"] != canonical_parent_status:
                        parent_evidence_mismatches["parent_status"] = (
                            persisted_parent["status"],
                            canonical_parent_status,
                        )
                    if persisted_parent["filled_quantity"] != parent_filled_quantity:
                        parent_evidence_mismatches["parent_filled_quantity"] = (
                            persisted_parent["filled_quantity"],
                            parent_filled_quantity,
                        )
                    if parent_evidence_mismatches:
                        conflicting_parent_evidence_outcome = (
                            T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_PARENT_EVIDENCE
                        )
                        return T2bResult(
                            outcome=conflicting_parent_evidence_outcome,
                            detail=(
                                f"Already-resolved replay for {parent_client_order_id!r} "
                                "disagrees with its own persisted parent broker evidence: "
                                f"{parent_evidence_mismatches!r} — never silently accepted; "
                                "zero writes made."
                            ),
                        )

                    # 17th-round independent-review remediation, Finding 3
                    # (IMPORTANT): the existing-child query above loads
                    # only child_client_order_id -- this replay's own
                    # broker_child_order_id/status/evidence were never
                    # validated or compared against the durable original.
                    # The exact accepted repro: an ordinary resolved T2b,
                    # then a replay with the same child_client_order_id
                    # and economics but broker_child_order_id=
                    # 'DIFFERENT-BROKER-CHILD'/status='canceled'/evidence=
                    # 'contradictory replay' previously still returned
                    # ALREADY_RESOLVED_MATCHING. First, this replay's own
                    # evidence is validated through the same domain check
                    # first ingestion uses (never trusted merely because
                    # the child identity matches); then it is compared
                    # field by field against the durable original.
                    child_chain_mismatch = self._materialized_child_mismatch(
                        conn,
                        expected_row=expected_row,
                        parent_client_order_id=parent_client_order_id,
                        child=child,
                    )
                    if child_chain_mismatch is not None:
                        conflicting_child_evidence_outcome = (
                            T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_CHILD_EVIDENCE
                        )
                        return T2bResult(
                            outcome=conflicting_child_evidence_outcome,
                            detail=(
                                f"Already-resolved replay for {child.child_client_order_id!r} "
                                "disagrees with its complete persisted child chain: "
                                f"{child_chain_mismatch} — never silently accepted; "
                                "zero writes made."
                            ),
                        )
                    self._activate_and_convert_contingent_authorization(
                        conn, expected_row["contingent_authorization_id"]
                    )
                    return T2bResult(
                        outcome=T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING,
                        detail="Identical evidence already recorded — safe no-op replay.",
                    )
                caller_child_already_materialized = conn.execute(
                    "SELECT client_order_id FROM orders WHERE client_order_id = ?",
                    (child.child_client_order_id,),
                ).fetchone()
                if caller_child_already_materialized is None:
                    _preserve_parent_evidence()
                    self._block_trigger(conn, trigger_key, "MANUAL_RESOLUTION_REQUIRED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_REPLAY,
                    detail=(
                        f"Existing child {existing_child['child_client_order_id']!r} conflicts "
                        f"with replayed evidence for {child.child_client_order_id!r} — never "
                        "overwritten; zero writes made."
                    ),
                )

            # First successful ingestion.
            self._update_order_row(
                conn,
                client_order_id=parent_client_order_id,
                status=canonical_parent_status,
                broker_order_id=parent_broker_order_id,
                filled_quantity=parent_filled_quantity,
            )
            # child.quantity/child.stop_price are scaled integers
            # (core.scaled_decimal), matching every other admission-layer
            # value — but orders.quantity/orders.stop_price are the
            # journal's real-unit REAL columns (execution/journal.py, a
            # Phase 4 contract this table intentionally mirrors, see this
            # module's docstring). Phase 7A audit amendment item 1: these
            # must be converted at this exact seam, exactly once — not
            # reinterpreted as already being real units.
            real_child_quantity = float(from_scaled_int(child.quantity, child.quantity_scale))
            real_child_stop_price = float(from_scaled_int(child.stop_price, child.price_scale))
            real_child_limit_price = (
                float(from_scaled_int(child.limit_price, child.price_scale))
                if child.limit_price is not None
                else None
            )
            self._insert_order_row(
                conn,
                client_order_id=child.child_client_order_id,
                canonical_identity=f"{parent_client_order_id}|stop_child",
                strategy_id=self._strategy_id_for_parent(conn, parent_client_order_id),
                symbol=child.symbol,
                side=child.side,
                quantity=real_child_quantity,
                order_type=child.order_type,
                time_in_force=child.time_in_force,
                status=child.status,
                limit_price=real_child_limit_price,
                stop_price=real_child_stop_price,
                broker_order_id=child.broker_child_order_id,
            )
            conn.execute(
                """
                INSERT INTO oto_children (
                    expected_child_spec_id, child_client_order_id, resolved_at,
                    last_nested_check_at, reconciliation_evidence_json
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    expected_row["expected_child_spec_id"],
                    child.child_client_order_id,
                    self._now_iso(),
                    self._now_iso(),
                    child.evidence,
                ),
            )
            conn.execute(
                "UPDATE entry_reservations SET state = 'SUBMITTED' "
                "WHERE claimed_client_order_id = ?",
                (parent_client_order_id,),
            )
            self._activate_and_convert_contingent_authorization(
                conn, expected_row["contingent_authorization_id"]
            )
            return T2bResult(
                outcome=T2bIngestionOutcome.RESOLVED,
                detail=f"Child {child.child_client_order_id!r} resolved and journaled.",
            )

    def _activate_and_convert_contingent_authorization(
        self, conn: sqlite3.Connection, contingent_authorization_id: str
    ) -> None:
        """12th-round independent-review remediation, Finding 2: a
        successful T2b (fresh or an idempotent replay of the same
        already-resolved child) must atomically advance the linked CPA
        through the real transition table (`CLAIMED`/`PARTIALLY_ACTIVE` ->
        `FULLY_ACTIVE` -> `CONVERTED`) to its terminal `CONVERTED` state,
        in this exact transaction — never left at `CLAIMED` forever, and
        never derived from the T2b caller's own `ResolvedChildEvidence.
        quantity` (which a caller could fabricate). The activated/
        converted quantity is instead derived strictly from the CPA row's
        own durably-recorded `authorized_quantity`/`released_quantity`,
        set at T1 long before any T2a/T2b caller ever runs — an OTO
        child's real broker-confirmed quantity is proven equal to the
        expected spec by `_spec_mismatch` already; this binds the
        *authorization's* own economic size, not the broker response.

        A CPA already `CONVERTED` (the normal replay case) is left to the
        idempotent same-state branch inside
        `_transition_contingent_authorization`, which independently
        verifies the persisted quantities still agree rather than
        re-mutating anything. A CPA in any other terminal state (e.g.
        `RELEASED`, from an out-of-band release that raced ahead of this
        T2b) has no `FULLY_ACTIVE`/`CONVERTED` transition in
        `CONTINGENT_AUTHORIZATION_TRANSITIONS` and fails closed — the
        raised `InvalidStateTransitionError` propagates out of the
        enclosing unit-of-work and rolls back the whole T2b call, leaving
        no half-converted state.
        """
        cpa_row = conn.execute(
            "SELECT state, authorized_quantity, released_quantity "
            "FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = ?",
            (contingent_authorization_id,),
        ).fetchone()
        if cpa_row is None:
            raise AdmissionRowMissingError(
                "_activate_and_convert_contingent_authorization: no "
                f"contingent_protective_authorizations row for "
                f"{contingent_authorization_id!r} — T2a must run first"
            )
        target_activated = cpa_row["authorized_quantity"] - cpa_row["released_quantity"]
        if cpa_row["state"] != "CONVERTED":
            self._transition_contingent_authorization(
                conn,
                contingent_authorization_id,
                "FULLY_ACTIVE",
                activated_quantity=target_activated,
                released_quantity=cpa_row["released_quantity"],
            )
        self._transition_contingent_authorization(
            conn,
            contingent_authorization_id,
            "CONVERTED",
            activated_quantity=target_activated,
            released_quantity=cpa_row["released_quantity"],
            converted_quantity=target_activated,
        )

    @staticmethod
    def _spec_mismatch(expected_row: sqlite3.Row, child: ResolvedChildEvidence) -> str | None:
        checks = (
            ("symbol", expected_row["symbol"], child.symbol),
            ("side", expected_row["side"], child.side),
            ("quantity", expected_row["max_quantity"], child.quantity),
            ("quantity_scale", expected_row["quantity_scale"], child.quantity_scale),
            ("stop_price", expected_row["stop_price"], child.stop_price),
            ("limit_price", expected_row["expected_limit_price"], child.limit_price),
            ("price_scale", expected_row["price_scale"], child.price_scale),
            ("order_type", expected_row["order_type"], child.order_type),
            ("time_in_force", expected_row["time_in_force"], child.time_in_force),
        )
        for field, expected, actual in checks:
            if expected != actual:
                return f"{field} mismatch: expected {expected!r}, got {actual!r}"
        return None

    def _materialized_child_mismatch(
        self,
        conn: sqlite3.Connection,
        *,
        expected_row: sqlite3.Row,
        parent_client_order_id: str,
        child: ResolvedChildEvidence,
    ) -> str | None:
        """Re-prove the complete durable child on every resolved replay."""
        persisted = conn.execute(
            "SELECT oc.expected_child_spec_id, oc.child_client_order_id, "
            "oc.reconciliation_evidence_json AS evidence, o.canonical_identity, "
            "o.strategy_id, o.symbol, o.side, o.quantity, o.order_type, o.time_in_force, "
            "o.status, o.limit_price, o.stop_price, o.broker_order_id, o.filled_quantity "
            "FROM oto_children oc JOIN orders o "
            "ON o.client_order_id = oc.child_client_order_id "
            "WHERE oc.child_client_order_id = ?",
            (child.child_client_order_id,),
        ).fetchone()
        if persisted is None:
            return "materialized orders/oto_children row is missing"
        try:
            self._require_valid_child_identity(
                child_client_order_id=persisted["child_client_order_id"],
                parent_client_order_id=parent_client_order_id,
            )
            self._require_valid_child_broker_evidence(
                broker_child_order_id=persisted["broker_order_id"],
                status=persisted["status"],
                evidence=persisted["evidence"],
            )
        except T2aBindingViolationError as exc:
            return f"persisted child evidence is malformed: {exc}"

        expected_values = {
            "expected_child_spec_id": expected_row["expected_child_spec_id"],
            "child_client_order_id": child.child_client_order_id,
            "canonical_identity": f"{parent_client_order_id}|stop_child",
            "strategy_id": self._strategy_id_for_parent(conn, parent_client_order_id),
            "symbol": child.symbol,
            "side": child.side,
            "quantity": float(from_scaled_int(child.quantity, child.quantity_scale)),
            "order_type": child.order_type,
            "time_in_force": child.time_in_force,
            "status": child.status,
            "limit_price": (
                float(from_scaled_int(child.limit_price, child.price_scale))
                if child.limit_price is not None
                else None
            ),
            "stop_price": float(from_scaled_int(child.stop_price, child.price_scale)),
            "broker_order_id": child.broker_child_order_id,
            "filled_quantity": 0.0,
            "evidence": child.evidence,
        }
        mismatches: dict[str, tuple[object, object]] = {}
        for field, expected_value in expected_values.items():
            if persisted[field] != expected_value:
                mismatches[field] = (persisted[field], expected_value)
        return repr(mismatches) if mismatches else None

    @staticmethod
    def _authorization_quantity_mismatch(
        cpa_row: sqlite3.Row, expected_row: sqlite3.Row
    ) -> str | None:
        """13th-round independent-review remediation, Finding 2: the
        `oto_expected_children` row this parent's child was checked
        against by `_spec_mismatch` must itself economically equal the
        CPA's own currently-protectable quantity
        (`authorized_quantity - released_quantity`, in the CPA's own
        `quantity_scale`) -- never merely internally self-consistent with
        whatever a caller happened to persist at T2a. `child` is not
        re-checked here directly: `_spec_mismatch` (run immediately before
        this, in the same T2b call) already proved `child` and
        `expected_row` economically identical, so binding `expected_row`
        to the CPA transitively binds `child` to it too."""
        cpa_scale = cpa_row["quantity_scale"]
        expected_scale = expected_row["quantity_scale"]
        if expected_scale != cpa_scale:
            return (
                f"expected_child quantity_scale {expected_scale!r} disagrees with its "
                f"contingent authorization's own quantity_scale {cpa_scale!r}"
            )
        cpa_protectable_quantity = from_scaled_int(
            cpa_row["authorized_quantity"] - cpa_row["released_quantity"], cpa_scale
        )
        expected_quantity = from_scaled_int(expected_row["max_quantity"], expected_scale)
        if expected_quantity != cpa_protectable_quantity:
            return (
                f"expected_child max_quantity {expected_quantity} disagrees with its "
                f"contingent authorization's protectable quantity {cpa_protectable_quantity} "
                f"(authorized {from_scaled_int(cpa_row['authorized_quantity'], cpa_scale)} minus "
                f"released {from_scaled_int(cpa_row['released_quantity'], cpa_scale)})"
            )
        return None

    @staticmethod
    def _trigger_key_for_parent(conn: sqlite3.Connection, parent_client_order_id: str) -> str:
        row = conn.execute(
            "SELECT trigger_key FROM entry_reservations WHERE claimed_client_order_id = ?",
            (parent_client_order_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"No entry_reservation claimed by {parent_client_order_id!r}")
        return row["trigger_key"]

    @staticmethod
    def _strategy_id_for_parent(conn: sqlite3.Connection, parent_client_order_id: str) -> str:
        row = conn.execute(
            "SELECT strategy_id FROM entry_reservations WHERE claimed_client_order_id = ?",
            (parent_client_order_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"No entry_reservation claimed by {parent_client_order_id!r}")
        return row["strategy_id"]

    @staticmethod
    def _entry_reservation_id_for_parent(
        conn: sqlite3.Connection, parent_client_order_id: str
    ) -> str:
        row = conn.execute(
            "SELECT entry_reservation_id FROM entry_reservations WHERE claimed_client_order_id = ?",
            (parent_client_order_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"No entry_reservation claimed by {parent_client_order_id!r}")
        return row["entry_reservation_id"]

    def _full_chain_mismatch(
        self,
        conn: sqlite3.Connection,
        *,
        entry_reservation_id: str,
        contingent_authorization_id: str,
        parent_client_order_id: str,
        expected_row: sqlite3.Row,
        allowed_cpa_states: frozenset[str],
    ) -> str | None:
        """15th-round independent-review remediation, Finding 2: T2b
        defense-in-depth. Reloads and revalidates the complete admission
        chain -- the entry_reservation, its own uniquely-linked CPA, the
        persisted parent `orders` row, and the persisted expected-child
        row -- against each other, immediately before any child insert,
        OTO resolution, or CPA state transition. Reuses the exact same
        pure validators T2a's own fresh-admission path already enforces
        (`_require_cpa_matches_reservation`/`_require_parent_order_terms_
        agree`/`_require_expected_child_binds_to_cpa`), so the two call
        sites can never independently drift. A `T2aBindingViolationError`
        raised by any of them is converted to this method's plain string
        return (the same soft-block contract every other T2b mismatch
        check in this method already uses, preserving the parent's own
        broker evidence and never leaving a half-journaled child row); a
        missing row that Phase 7A's own prior steps should already have
        durably created still raises `AdmissionRowMissingError`, a hard
        invariant violation that rolls back the whole T2b call."""
        reservation = conn.execute(
            "SELECT state, claimed_client_order_id, strategy_id, symbol, quantity_scale, "
            "price_scale, original_quantity, max_limit_price, position_episode_id "
            "FROM entry_reservations WHERE entry_reservation_id = ?",
            (entry_reservation_id,),
        ).fetchone()
        if reservation is None:
            raise AdmissionRowMissingError(
                f"_full_chain_mismatch: no entry_reservation {entry_reservation_id!r}"
            )
        cpa_row = conn.execute(
            "SELECT contingent_authorization_id, strategy_id, symbol, quantity_scale, "
            "authorized_quantity, activated_quantity, released_quantity, "
            "converted_quantity, state, position_episode_id, parent_client_order_id "
            "FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
            (entry_reservation_id,),
        ).fetchone()
        if cpa_row is None:
            raise AdmissionRowMissingError(
                "_full_chain_mismatch: no contingent_protective_authorizations row for "
                f"entry_reservation {entry_reservation_id!r}"
            )
        order_row = conn.execute(
            "SELECT canonical_identity, strategy_id, symbol, side, quantity, order_type, "
            "time_in_force, limit_price FROM orders WHERE client_order_id = ?",
            (parent_client_order_id,),
        ).fetchone()
        if order_row is None:
            raise AdmissionRowMissingError(
                f"_full_chain_mismatch: no orders row for parent {parent_client_order_id!r}"
            )

        try:
            if cpa_row["contingent_authorization_id"] != contingent_authorization_id:
                raise T2aBindingViolationError(
                    f"contingent_authorization_id {contingent_authorization_id!r} does not "
                    f"belong to entry_reservation {entry_reservation_id!r} — its own "
                    f"contingent_protective_authorizations row is "
                    f"{cpa_row['contingent_authorization_id']!r}"
                )
            # 16th-round independent-review remediation, Finding 1: this
            # was previously an inline duplicate of the same check --
            # now delegated to the one shared validator T2a's own
            # t2a_presubmit_admission also calls, so the two call sites
            # can never independently drift.
            self._require_cpa_bound_to_parent(
                cpa_row,
                contingent_authorization_id=contingent_authorization_id,
                expected_parent_client_order_id=parent_client_order_id,
            )
            # 17th-round independent-review remediation, Finding 1:
            # defense-in-depth reuse of the same shared validator T2a's
            # own fresh/replay paths call -- by T2b time the CPA can
            # legitimately be CLAIMED (first ingestion, nothing yet
            # activated), PARTIALLY_ACTIVE/FULLY_ACTIVE (an in-progress
            # activation from some other process), or CONVERTED (an
            # already-resolved replay of a prior successful T2b) --
            # never PENDING_ENTRY (impossible once T2a's own CLAIMED
            # transition has run), RELEASED, or TERMINAL (both genuine
            # abandonment, incompatible with any legitimate T2b
            # resolution).
            self._require_cpa_lifecycle_valid(
                cpa_row,
                contingent_authorization_id=contingent_authorization_id,
                allowed_states=allowed_cpa_states,
            )
            if reservation["claimed_client_order_id"] != parent_client_order_id:
                raise T2aBindingViolationError(
                    f"entry_reservation {entry_reservation_id!r}'s own "
                    f"claimed_client_order_id {reservation['claimed_client_order_id']!r} "
                    f"disagrees with {parent_client_order_id!r}"
                )
            if order_row["side"] != "buy" or order_row["order_type"] != "limit":
                raise T2aBindingViolationError(
                    f"parent order {parent_client_order_id!r} side/order_type "
                    f"{order_row['side']!r}/{order_row['order_type']!r} disagrees with the one "
                    "shape T2a ever journals, 'buy'/'limit'"
                )
            self._require_cpa_matches_reservation(entry_reservation_id, reservation, cpa_row)
            self._require_parent_order_terms_agree(
                reservation,
                strategy_id=order_row["strategy_id"],
                symbol=order_row["symbol"],
                quantity=order_row["quantity"],
                limit_price=order_row["limit_price"],
                time_in_force=order_row["time_in_force"],
                canonical_identity=order_row["canonical_identity"],
            )
            self._require_expected_child_binds_to_cpa(
                reservation,
                cpa_row,
                dict(expected_row),
                parent_client_order_id=parent_client_order_id,
                parent_limit_price=order_row["limit_price"],
            )
        except T2aBindingViolationError as exc:
            return str(exc)
        return None

    def _block_trigger(self, conn: sqlite3.Connection, trigger_key: str, state: str) -> None:
        """Phase 7A audit amendment, item 2: previously an unconditional
        UPDATE — a trigger_key with no risk_decisions row (should never
        happen given T1 always inserts one, but "should never happen" is
        exactly what a durable invariant guard exists for) silently
        reported success while blocking nothing. rowcount is checked and
        this raises rather than letting T2b's caller believe the trigger
        was blocked when it wasn't; the raise propagates out of the
        enclosing unit-of-work, which rolls back the whole transaction —
        no successful T2bResult is ever returned in that case."""
        cursor = conn.execute(
            "UPDATE risk_decisions SET state = ?, updated_at = ? WHERE trigger_key = ?",
            (state, self._now_iso(), trigger_key),
        )
        if cursor.rowcount != 1:
            raise AdmissionRowMissingError(
                f"_block_trigger: expected exactly one risk_decisions row for "
                f"trigger_key {trigger_key!r}, affected {cursor.rowcount}"
            )

    # --- contingent_protective_authorizations transitions (item 4;
    # quantity-lifecycle binding, 11th-round independent-review
    # remediation, Finding 2) ---

    # Target states whose real-world meaning requires an explicit
    # activated_quantity/released_quantity (and, for CONVERTED,
    # converted_quantity) — never silently defaulted to zero. CLAIMED
    # (freshly claimed, nothing yet activated) and TERMINAL (abandonment
    # from whatever quantities already stand) both leave the existing
    # quantities untouched instead.
    _QUANTITY_REQUIRED_STATES = frozenset(
        {"PARTIALLY_ACTIVE", "FULLY_ACTIVE", "CONVERTED", "RELEASED"}
    )

    def _transition_contingent_authorization(
        self,
        conn: sqlite3.Connection,
        contingent_authorization_id: str,
        new_state: str,
        *,
        activated_quantity: int | None = None,
        released_quantity: int | None = None,
        converted_quantity: int | None = None,
    ) -> None:
        row = conn.execute(
            "SELECT state, authorized_quantity, activated_quantity, released_quantity, "
            "converted_quantity FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = ?",
            (contingent_authorization_id,),
        ).fetchone()
        if row is None:
            raise ValueError(
                f"No contingent_protective_authorization {contingent_authorization_id!r}"
            )
        current = row["state"]
        authorized = row["authorized_quantity"]
        stored_activated = row["activated_quantity"]
        stored_released = row["released_quantity"]
        stored_converted = row["converted_quantity"]

        # Every shape/CHECK-lifecycle validation below derives the exact
        # activated_quantity/released_quantity/converted_quantity this call
        # would persist for `new_state`, regardless of whether this is a
        # fresh transition or an idempotent replay of the already-current
        # state -- so a replay is judged by the exact same rules a fresh
        # transition would be, and the two code paths can never drift.
        if new_state not in self._QUANTITY_REQUIRED_STATES:
            if (
                activated_quantity is not None
                or released_quantity is not None
                or converted_quantity is not None
            ):
                raise InvalidContingentAuthorizationQuantityError(
                    f"contingent_protective_authorizations: {current!r} -> {new_state!r} never "
                    "takes an activated_quantity/released_quantity/converted_quantity — this "
                    "transition leaves the existing quantities untouched"
                )
            final_activated = 0 if new_state == "CLAIMED" else stored_activated
            final_released = 0 if new_state == "CLAIMED" else stored_released
            final_converted = 0 if new_state == "CLAIMED" else stored_converted
        else:
            if activated_quantity is None or released_quantity is None:
                raise InvalidContingentAuthorizationQuantityError(
                    f"contingent_protective_authorizations: {current!r} -> {new_state!r} "
                    "requires an explicit activated_quantity and released_quantity — never "
                    "silently defaulted to zero"
                )
            if new_state == "CONVERTED" and converted_quantity is None:
                raise InvalidContingentAuthorizationQuantityError(
                    "contingent_protective_authorizations: ... -> 'CONVERTED' requires an "
                    "explicit converted_quantity — never silently defaulted to zero"
                )
            if new_state != "CONVERTED" and converted_quantity is not None:
                raise InvalidContingentAuthorizationQuantityError(
                    f"contingent_protective_authorizations: {current!r} -> {new_state!r} never "
                    "takes a converted_quantity — conversion only ever happens exactly at the "
                    "'CONVERTED' transition itself"
                )
            final_converted = converted_quantity if new_state == "CONVERTED" else 0

            for name, value in (
                ("activated_quantity", activated_quantity),
                ("released_quantity", released_quantity),
                ("converted_quantity", final_converted),
            ):
                if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                    raise InvalidContingentAuthorizationQuantityError(
                        f"{name} must be a non-negative int, got {value!r}"
                    )
            if activated_quantity < stored_activated or released_quantity < stored_released:
                raise InvalidContingentAuthorizationQuantityError(
                    f"contingent_protective_authorizations {contingent_authorization_id!r}: "
                    f"activated_quantity/released_quantity can never decrease (currently "
                    f"{stored_activated}/{stored_released}, requested "
                    f"{activated_quantity}/{released_quantity})"
                )
            # Defense-in-depth re-validation of this table's own CHECK-
            # constrained quantity lifecycle (never trusted as a
            # write-time-only guarantee — mirrors the adapter's own
            # re-validation elsewhere in this codebase). 17th-round
            # independent-review remediation, Finding 1: extracted into
            # the shared _require_cpa_quantity_shape_valid, reused
            # read-only by _require_cpa_lifecycle_valid to prove an
            # ALREADY-persisted row's own quantities are still coherent
            # with its own state — one set of rules, never two
            # independently-drifting copies.
            self._require_cpa_quantity_shape_valid(
                state=new_state,
                authorized_quantity=authorized,
                activated_quantity=activated_quantity,
                released_quantity=released_quantity,
                converted_quantity=final_converted,
            )
            final_activated = activated_quantity
            final_released = released_quantity

        # Idempotent replay: an identical state whose derived final
        # quantities exactly match what is already durably persisted is a
        # safe no-op — never re-raise InvalidStateTransitionError merely
        # because CONTINGENT_AUTHORIZATION_TRANSITIONS has no same-state
        # self-edge. A replay whose derived quantities disagree with the
        # already-persisted row is a real conflict, never silently
        # overwritten.
        if current == new_state:
            if (final_activated, final_released, final_converted) == (
                stored_activated,
                stored_released,
                stored_converted,
            ):
                return
            raise InvalidContingentAuthorizationQuantityError(
                f"contingent_protective_authorizations {contingent_authorization_id!r} is "
                f"already in state {current!r} with quantities "
                f"{(stored_activated, stored_released, stored_converted)!r}, disagreeing with "
                f"this replay's own {(final_activated, final_released, final_converted)!r} — "
                "never silently overwritten"
            )

        allowed = CONTINGENT_AUTHORIZATION_TRANSITIONS.get(current, frozenset())
        if new_state not in allowed:
            raise InvalidStateTransitionError(
                f"contingent_protective_authorizations: {current!r} -> {new_state!r} is not a "
                f"permitted transition (allowed from {current!r}: {sorted(allowed)})"
            )

        conn.execute(
            "UPDATE contingent_protective_authorizations SET state = ?, updated_at = ?, "
            "activated_quantity = ?, released_quantity = ?, converted_quantity = ? "
            "WHERE contingent_authorization_id = ?",
            (
                new_state,
                self._now_iso(),
                final_activated,
                final_released,
                final_converted,
                contingent_authorization_id,
            ),
        )

    def transition_contingent_authorization(
        self,
        contingent_authorization_id: str,
        new_state: str,
        *,
        activated_quantity: int | None = None,
        released_quantity: int | None = None,
        converted_quantity: int | None = None,
    ) -> None:
        """Public entry point for transitioning a contingent protective
        authorization outside the T2a flow (e.g. later phases converting
        PARTIALLY_ACTIVE -> CONVERTED as fills accrue). Validated against
        the exact transition table above; an invalid transition raises
        rather than silently applying.

        `activated_quantity`/`released_quantity`/`converted_quantity` are
        exact scaled integers (`contingent_protective_authorizations.
        quantity_scale`, the same scale as `authorized_quantity`) —
        required exactly for the transitions whose target state's real
        meaning depends on them (`PARTIALLY_ACTIVE`/`FULLY_ACTIVE`/
        `CONVERTED`/`RELEASED`), forbidden for the others (`CLAIMED`/
        `TERMINAL`, which never change the existing quantities). 11th-round
        independent-review remediation, Finding 2: the prior state-only
        API let a `CONVERTED` row keep its default all-zero quantities
        forever, an impossible shape for a materialized, executed OTO
        child — this call now atomically validates and persists them
        together with the state, fail-closed on any impossible input."""
        with self._unit_of_work() as conn:
            self._transition_contingent_authorization(
                conn,
                contingent_authorization_id,
                new_state,
                activated_quantity=activated_quantity,
                released_quantity=released_quantity,
                converted_quantity=converted_quantity,
            )

    # --- T5: cancellation_intent ---

    def t5_record_cancellation_intent(
        self,
        *,
        cancellation_intent_id: str,
        target_client_order_id: str,
        step_id: str | None = None,
    ) -> None:
        """T5: durably records a cancellation attempt as REQUESTED before
        any broker cancel RPC — mirrors OrderManager.submit_order's
        existing PENDING_SUBMIT-before-broker-call pattern."""
        with self._unit_of_work() as conn:
            existing = conn.execute(
                "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = ?",
                (cancellation_intent_id,),
            ).fetchone()
            if existing is not None:
                return
            conn.execute(
                "INSERT INTO cancellation_intents "
                "(cancellation_intent_id, target_client_order_id, step_id, state, requested_at) "
                "VALUES (?, ?, ?, 'REQUESTED', ?)",
                (cancellation_intent_id, target_client_order_id, step_id, _now_iso()),
            )

    # --- T7: cancellation_outcome_resolution ---

    def t7_cancellation_outcome_resolution(
        self,
        *,
        cancellation_intent_id: str,
        resolved_state: str,
        evidence: str,
        resolved_by: str | None = None,
    ) -> None:
        """T7: durably records the resolved (or still-ambiguous) outcome
        of a cancellation attempt. Reservation-quantity release, contingent
        authorization conversion, and fallback-protection installation are
        Phase 7C concerns layered on top of this primitive — this method
        only makes the cancellation_intents row's own state transition
        atomic and durable.

        Phase 7A audit amendment, item 4: previously an unconditional
        UPDATE with no existence check and no transition validation — a
        cancellation_intent_id for a row that doesn't exist silently
        "succeeded" (zero rows affected, no error), and nothing prevented
        a stale or reordered call from regressing a terminal outcome
        (a confirmed cancellation, RESOLVED_MANUALLY) back to an earlier
        state. This now: raises AdmissionRowMissingError if the target row
        doesn't exist; treats a replay of the row's *current* state as a
        safe idempotent no-op rather than a transition; and validates
        every real transition against _CANCELLATION_INTENT_TRANSITIONS,
        raising InvalidStateTransitionError for anything not explicitly
        permitted — including every regression out of a terminal state.
        """
        with self._unit_of_work() as conn:
            row = conn.execute(
                "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = ?",
                (cancellation_intent_id,),
            ).fetchone()
            if row is None:
                raise AdmissionRowMissingError(
                    f"t7_cancellation_outcome_resolution: no cancellation_intents row for "
                    f"{cancellation_intent_id!r} — t5_record_cancellation_intent must run first"
                )
            current = row["state"]
            if current == resolved_state:
                # Idempotent same-state replay — a safe no-op, not a
                # transition subject to the allowed-transition table.
                return
            allowed = _CANCELLATION_INTENT_TRANSITIONS.get(current, frozenset())
            if resolved_state not in allowed:
                raise InvalidStateTransitionError(
                    f"cancellation_intents: {current!r} -> {resolved_state!r} is not a "
                    f"permitted transition (allowed from {current!r}: {sorted(allowed)})"
                )
            cursor = conn.execute(
                "UPDATE cancellation_intents SET state = ?, resolved_at = ?, "
                "resolution_evidence_json = ?, resolved_by = ? WHERE cancellation_intent_id = ?",
                (resolved_state, _now_iso(), evidence, resolved_by, cancellation_intent_id),
            )
            if cursor.rowcount != 1:
                raise AdmissionRowMissingError(
                    f"t7_cancellation_outcome_resolution: expected exactly one "
                    f"cancellation_intents row for {cancellation_intent_id!r}, affected "
                    f"{cursor.rowcount}"
                )

    # --- parent-client-order-id -> strategy_id authority (Phase 8 Task 9) ---

    def resolve_strategy_id_for_client_order_id(self, client_order_id: str) -> str:
        """The exact, durable parent-order-id -> strategy_id authority
        (`entry_reservations.claimed_client_order_id`) -- the same lookup
        `_strategy_id_for_parent` already performs internally for a
        protective-child insert, now exposed for any caller (e.g. a
        multi-strategy `SimulatedExecutionHandler.strategy_resolver`) that
        needs to resolve a real admitted parent's strategy identity without
        maintaining its own in-memory `client_order_id -> strategy_id`
        table. Correct for any number of concurrently admitted strategies
        sharing this store -- never limited to exactly one caller-known
        mapping. Raises `ValueError` (mirroring `_strategy_id_for_parent`'s
        own contract) if no `entry_reservation` was ever claimed by
        `client_order_id`."""
        with self._unit_of_work() as conn:
            return self._strategy_id_for_parent(conn, client_order_id)

    # --- account-activity cursor (architecture review v5.1 item 6) ---

    def get_account_activity_cursor(self) -> str | None:
        with self._unit_of_work() as conn:
            row = conn.execute(
                "SELECT opaque_cursor FROM account_activity_cursor WHERE id = 1"
            ).fetchone()
            return row["opaque_cursor"] if row is not None else None

    def apply_account_activity_page(
        self, activities: list[dict], opaque_next_cursor: str | None
    ) -> int:
        """Idempotently applies every activity in `activities` (each a
        dict with activity_id/baseline_adjustment/high_water_adjustment/
        money_scale) not already recorded in account_activity_applications,
        then advances the cursor to `opaque_next_cursor` — atomically.
        Returns the number of newly-applied activities (0 for an empty or
        fully already-applied page, which never invents a new cursor
        value — it simply writes back whatever `opaque_next_cursor` the
        caller supplies, which for an empty page is expected to be the
        same cursor that was read).

        money_scale (Phase 7A audit amendment, item 3) is recorded
        alongside each activity's adjustment amounts rather than assumed —
        two activities applied under different money scales must remain
        independently interpretable after persistence and reload, exactly
        like every other scaled-integer value in this store (never a
        single implicit shared scale, core.scaled_decimal's governing
        rule).
        """
        with self._unit_of_work() as conn:
            applied = 0
            now = _now_iso()
            for activity in activities:
                existing = conn.execute(
                    "SELECT 1 FROM account_activity_applications WHERE activity_id = ?",
                    (activity["activity_id"],),
                ).fetchone()
                if existing is not None:
                    continue
                conn.execute(
                    "INSERT INTO account_activity_applications "
                    "(activity_id, applied_at, baseline_adjustment, high_water_adjustment, "
                    "money_scale) VALUES (?, ?, ?, ?, ?)",
                    (
                        activity["activity_id"],
                        now,
                        activity["baseline_adjustment"],
                        activity["high_water_adjustment"],
                        activity["money_scale"],
                    ),
                )
                applied += 1

            conn.execute(
                "INSERT INTO account_activity_cursor (id, opaque_cursor, updated_at) "
                "VALUES (1, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET opaque_cursor = excluded.opaque_cursor, "
                "updated_at = excluded.updated_at",
                (opaque_next_cursor, now),
            )
            return applied
