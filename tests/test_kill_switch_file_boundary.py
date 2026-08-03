"""Tests for tradebot.execution.kill_switch_file_boundary: the local
kill-switch file/command boundary (Phase 7D). No broker access; content,
not filesystem permissions, is authoritative."""

from __future__ import annotations

import json
import stat
import subprocess
import sys
import textwrap
from datetime import datetime

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase7d_capital_control_models import (
    ControlEpochConflictError,
    ControlEpochInvalidTimeRangeError,
    StaleControlCommandError,
)
from tradebot.execution.admission.phase7d_capital_control_store import (
    Phase7DCapitalControlStore,
)
from tradebot.execution.admission.phase7d_schema import (
    migrate_phase7d_schema,
    migrate_phase7d_schema_v2,
    migrate_phase7d_schema_v3,
    migrate_phase7d_schema_v4,
    migrate_phase7d_schema_v5,
    migrate_phase7d_schema_v6,
)
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.kill_switch_file_boundary import (
    KillSwitchFileCommand,
    KillSwitchFileMalformedError,
    apply_kill_switch_file_state,
    parse_kill_switch_file_content,
    read_kill_switch_file,
)


@pytest.fixture
def store(tmp_path) -> Phase7DCapitalControlStore:
    conn = open_connection(tmp_path / "kill.sqlite3")
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    migrate_phase7d_schema(conn)
    migrate_phase7d_schema_v2(conn)
    migrate_phase7d_schema_v3(conn)
    migrate_phase7d_schema_v4(conn)
    migrate_phase7d_schema_v5(conn)
    migrate_phase7d_schema_v6(conn)
    s = Phase7DCapitalControlStore(conn)
    yield s
    conn.close()


def _write(path, **fields):
    path.write_text(json.dumps(fields), encoding="utf-8")


# ---------------------------------------------------------------------------
# Pure parse
# ---------------------------------------------------------------------------


def test_parse_valid_activate_command():
    cmd = parse_kill_switch_file_content(
        json.dumps(
            {
                "command": "ACTIVATE",
                "operator": "mark",
                "reason": "manual halt",
                "requested_at": "2026-08-02T12:00:00+00:00",
            }
        )
    )
    assert cmd.command == "ACTIVATE"
    assert cmd.operator == "mark"
    assert cmd.requested_at == datetime.fromisoformat("2026-08-02T12:00:00+00:00")


def test_parse_valid_deactivate_command():
    cmd = parse_kill_switch_file_content(
        json.dumps(
            {
                "command": "DEACTIVATE",
                "operator": "mark",
                "reason": "resolved",
                "requested_at": "2026-08-02T13:00:00+00:00",
            }
        )
    )
    assert cmd.command == "DEACTIVATE"


def test_parse_rejects_invalid_json():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content("not json {{{")


def test_parse_rejects_non_object_json():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(json.dumps(["ACTIVATE"]))


def test_parse_rejects_unknown_command():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(
            json.dumps(
                {
                    "command": "PAUSE",
                    "operator": "mark",
                    "reason": "x",
                    "requested_at": "2026-08-02T12:00:00+00:00",
                }
            )
        )


def test_parse_rejects_missing_field():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(
            json.dumps({"command": "ACTIVATE", "operator": "mark", "reason": "x"})
        )


def test_parse_rejects_empty_operator():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(
            json.dumps(
                {
                    "command": "ACTIVATE",
                    "operator": "  ",
                    "reason": "x",
                    "requested_at": "2026-08-02T12:00:00+00:00",
                }
            )
        )


def test_parse_rejects_empty_reason():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(
            json.dumps(
                {
                    "command": "ACTIVATE",
                    "operator": "mark",
                    "reason": "",
                    "requested_at": "2026-08-02T12:00:00+00:00",
                }
            )
        )


def test_parse_rejects_naive_requested_at():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(
            json.dumps(
                {
                    "command": "ACTIVATE",
                    "operator": "mark",
                    "reason": "x",
                    "requested_at": "2026-08-02T12:00:00",
                }
            )
        )


def test_parse_rejects_non_utc_offset_requested_at():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(
            json.dumps(
                {
                    "command": "ACTIVATE",
                    "operator": "mark",
                    "reason": "x",
                    "requested_at": "2026-08-02T12:00:00+05:00",
                }
            )
        )


def test_parse_rejects_unparseable_requested_at_text():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(
            json.dumps(
                {
                    "command": "ACTIVATE",
                    "operator": "mark",
                    "reason": "x",
                    "requested_at": "not-a-timestamp",
                }
            )
        )


def test_parse_rejects_duplicate_json_keys():
    text = (
        '{"command": "ACTIVATE", "operator": "mark", "operator": "someone-else", '
        '"reason": "x", "requested_at": "2026-08-02T12:00:00+00:00"}'
    )
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(text)


def test_parse_rejects_duplicate_json_keys_even_when_values_are_identical():
    """Even an identical duplicate value is rejected -- the file's shape
    itself is malformed, not merely its resolved values."""
    text = (
        '{"command": "ACTIVATE", "command": "ACTIVATE", "operator": "mark", '
        '"reason": "x", "requested_at": "2026-08-02T12:00:00+00:00"}'
    )
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(text)


def test_parse_rejects_extra_unknown_fields():
    with pytest.raises(KillSwitchFileMalformedError):
        parse_kill_switch_file_content(
            json.dumps(
                {
                    "command": "ACTIVATE",
                    "operator": "mark",
                    "reason": "x",
                    "requested_at": "2026-08-02T12:00:00+00:00",
                    "unexpected_field": "value",
                }
            )
        )


def test_parse_is_deterministic():
    text = json.dumps(
        {
            "command": "ACTIVATE",
            "operator": "mark",
            "reason": "x",
            "requested_at": "2026-08-02T12:00:00+00:00",
        }
    )
    assert parse_kill_switch_file_content(text) == parse_kill_switch_file_content(text)


def test_command_model_is_frozen():
    cmd = KillSwitchFileCommand(
        command="ACTIVATE",
        operator="mark",
        reason="x",
        requested_at=datetime.fromisoformat("2026-08-02T12:00:00+00:00"),
    )
    with pytest.raises(Exception):
        cmd.operator = "someone-else"


# ---------------------------------------------------------------------------
# File read: existence, permission-independence
# ---------------------------------------------------------------------------


def test_read_missing_file_returns_none(tmp_path):
    assert read_kill_switch_file(tmp_path / "does-not-exist") is None


def test_read_ignores_file_mode_permissions(tmp_path):
    """Semantics must be permissions-independent: read-only-marked content
    is still read and interpreted identically."""
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="x",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    original_mode = path.stat().st_mode
    try:
        path.chmod(stat.S_IREAD)
        cmd = read_kill_switch_file(path)
        assert cmd is not None
        assert cmd.command == "ACTIVATE"
    finally:
        path.chmod(original_mode)


# ---------------------------------------------------------------------------
# Boundary <-> store orchestration
# ---------------------------------------------------------------------------


def test_apply_missing_file_is_a_no_op(store, tmp_path):
    assert apply_kill_switch_file_state(store, tmp_path / "KILL_SWITCH") is None


def test_apply_activate_mints_kill_switch_epoch(store, tmp_path):
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="manual halt",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    result = apply_kill_switch_file_state(store, path)
    assert result.control_type == "kill_switch"
    assert result.activated_by == "mark"
    assert result.deactivated_at is None


def test_apply_activate_is_idempotent_replay(store, tmp_path):
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="manual halt",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    a = apply_kill_switch_file_state(store, path)
    b = apply_kill_switch_file_state(store, path)
    assert a == b


def test_apply_deactivate_when_active_deactivates(store, tmp_path):
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="manual halt",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    apply_kill_switch_file_state(store, path)

    _write(
        path,
        command="DEACTIVATE",
        operator="mark",
        reason="resolved",
        requested_at="2026-08-02T13:00:00+00:00",
    )
    result = apply_kill_switch_file_state(store, path)
    assert result.deactivated_at == datetime.fromisoformat("2026-08-02T13:00:00+00:00")


def test_apply_deactivate_is_idempotent_replay(store, tmp_path):
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="manual halt",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    apply_kill_switch_file_state(store, path)
    _write(
        path,
        command="DEACTIVATE",
        operator="mark",
        reason="resolved",
        requested_at="2026-08-02T13:00:00+00:00",
    )
    a = apply_kill_switch_file_state(store, path)
    b = apply_kill_switch_file_state(store, path)
    assert a == b


def test_apply_deactivate_with_conflicting_time_raises(store, tmp_path):
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="manual halt",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    apply_kill_switch_file_state(store, path)
    _write(
        path,
        command="DEACTIVATE",
        operator="mark",
        reason="resolved",
        requested_at="2026-08-02T13:00:00+00:00",
    )
    apply_kill_switch_file_state(store, path)

    _write(
        path,
        command="DEACTIVATE",
        operator="mark",
        reason="resolved again, different time",
        requested_at="2026-08-02T14:00:00+00:00",
    )
    with pytest.raises(ControlEpochConflictError):
        apply_kill_switch_file_state(store, path)


def test_apply_deactivate_before_activation_time_raises(store, tmp_path):
    """A stale/out-of-order DEACTIVATE command requesting a time before
    the active epoch's own activated_at is rejected fail-closed."""
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="manual halt",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    apply_kill_switch_file_state(store, path)

    _write(
        path,
        command="DEACTIVATE",
        operator="mark",
        reason="stale",
        requested_at="2026-08-02T11:00:00+00:00",
    )
    with pytest.raises(ControlEpochInvalidTimeRangeError):
        apply_kill_switch_file_state(store, path)
    active = store.get_active_kill_switch_epoch()
    assert active is not None


def test_apply_activate_rejects_stale_out_of_order_activation(store, tmp_path):
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="manual halt",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    apply_kill_switch_file_state(store, path)
    _write(
        path,
        command="DEACTIVATE",
        operator="mark",
        reason="resolved",
        requested_at="2026-08-02T13:00:00+00:00",
    )
    apply_kill_switch_file_state(store, path)

    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="stale re-activation",
        requested_at="2026-08-02T11:00:00+00:00",
    )
    with pytest.raises(StaleControlCommandError):
        apply_kill_switch_file_state(store, path)


def test_apply_deactivate_is_one_atomic_transaction_no_toctou(store, tmp_path):
    """The boundary composes deactivate_active_kill_switch -- a single
    store call -- never a separate get-then-deactivate pair across two
    transactions."""
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="manual halt",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    apply_kill_switch_file_state(store, path)

    conn = store._uow.conn  # noqa: SLF001
    statements: list[str] = []
    conn.set_trace_callback(statements.append)
    try:
        _write(
            path,
            command="DEACTIVATE",
            operator="mark",
            reason="resolved",
            requested_at="2026-08-02T13:00:00+00:00",
        )
        apply_kill_switch_file_state(store, path)
    finally:
        conn.set_trace_callback(None)
    begin_count = sum(1 for s in statements if s.strip() == "BEGIN IMMEDIATE")
    assert begin_count == 1


def test_apply_deactivate_when_never_activated_is_a_no_op(store, tmp_path):
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="DEACTIVATE",
        operator="mark",
        reason="noop",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    assert apply_kill_switch_file_state(store, path) is None


def test_apply_malformed_file_raises_and_touches_nothing(store, tmp_path):
    path = tmp_path / "KILL_SWITCH"
    path.write_text("not json {{{", encoding="utf-8")
    with pytest.raises(KillSwitchFileMalformedError):
        apply_kill_switch_file_state(store, path)
    assert store.get_active_kill_switch_epoch() is None


def test_apply_malformed_file_does_not_deactivate_existing_active_switch(store, tmp_path):
    path = tmp_path / "KILL_SWITCH"
    _write(
        path,
        command="ACTIVATE",
        operator="mark",
        reason="manual halt",
        requested_at="2026-08-02T12:00:00+00:00",
    )
    apply_kill_switch_file_state(store, path)

    path.write_text("{ malformed", encoding="utf-8")
    with pytest.raises(KillSwitchFileMalformedError):
        apply_kill_switch_file_state(store, path)

    active = store.get_active_kill_switch_epoch()
    assert active is not None
    assert active.deactivated_at is None


# ---------------------------------------------------------------------------
# python -O parity
# ---------------------------------------------------------------------------

_OPTIMIZED_SUBPROCESS_SCRIPT = textwrap.dedent("""
    import sys, json, pathlib, tempfile
    from tradebot.core.sqlite_util import open_connection
    from tradebot.execution.admission.schema import init_schema
    from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
    from tradebot.execution.admission.phase7d_schema import (
        migrate_phase7d_schema, migrate_phase7d_schema_v2, migrate_phase7d_schema_v3,
        migrate_phase7d_schema_v4, migrate_phase7d_schema_v5,
        migrate_phase7d_schema_v6,
    )
    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore,
    )
    from tradebot.execution.kill_switch_file_boundary import (
        apply_kill_switch_file_state, KillSwitchFileMalformedError,
    )

    d = tempfile.mkdtemp()
    conn = open_connection(pathlib.Path(d) / "opt.sqlite3")
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    migrate_phase7d_schema(conn)
    migrate_phase7d_schema_v2(conn)
    migrate_phase7d_schema_v3(conn)
    migrate_phase7d_schema_v4(conn)
    migrate_phase7d_schema_v5(conn)
    migrate_phase7d_schema_v6(conn)
    store = Phase7DCapitalControlStore(conn)

    path = pathlib.Path(d) / "KILL_SWITCH"
    path.write_text(json.dumps({
        "command": "ACTIVATE", "operator": "mark", "reason": "halt",
        "requested_at": "2026-08-02T12:00:00+00:00",
    }))
    r1 = apply_kill_switch_file_state(store, path)
    r2 = apply_kill_switch_file_state(store, path)
    if r1 != r2:
        print("FAIL: replay mismatch under -O", file=sys.stderr)
        sys.exit(2)

    path.write_text("not json {{{")
    try:
        apply_kill_switch_file_state(store, path)
        print("FAIL: malformed file did not raise under -O", file=sys.stderr)
        sys.exit(3)
    except KillSwitchFileMalformedError:
        pass

    dup_key_text = (
        '{"command": "DEACTIVATE", "operator": "mark", "operator": "x", '
        '"reason": "y", "requested_at": "2026-08-02T13:00:00+00:00"}'
    )
    path.write_text(dup_key_text)
    try:
        apply_kill_switch_file_state(store, path)
        print("FAIL: duplicate JSON key did not raise under -O", file=sys.stderr)
        sys.exit(4)
    except KillSwitchFileMalformedError:
        pass

    path.write_text(json.dumps({
        "command": "DEACTIVATE", "operator": "mark", "reason": "resolved",
        "requested_at": "2026-08-02T13:00:00+00:00",
    }))
    r3 = apply_kill_switch_file_state(store, path)
    if r3 is None or r3.deactivated_at is None:
        print("FAIL: deactivation did not apply under -O", file=sys.stderr)
        sys.exit(5)

    conn.close()
    print("OK")
    sys.exit(0)
    """)


def test_boundary_is_optimization_safe_under_python_dash_o(tmp_path):
    script_path = tmp_path / "kill_switch_optimized_regression.py"
    script_path.write_text(_OPTIMIZED_SUBPROCESS_SCRIPT, encoding="utf-8")

    result = subprocess.run(
        [sys.executable, "-O", str(script_path)],
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, (
        "optimized (-O) subprocess regression failed "
        f"(exit code {result.returncode}):\n"
        f"--- stdout ---\n{result.stdout}\n"
        f"--- stderr ---\n{result.stderr}"
    )
