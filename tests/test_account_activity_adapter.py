"""Tests for tradebot.execution.account_activity_adapter and the
AdmissionStore account-activity methods it depends on (Phase 7 architecture
review v5.1 item 6): opaque cursor, idempotent application, duplicate
replay."""

from datetime import UTC, datetime

from tradebot.core.account_activity import AccountActivity, AccountActivityPage
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.account_activity_adapter import AccountActivityAdapter
from tradebot.execution.admission.store import AdmissionStore

NOW = datetime(2026, 7, 19, 12, 0, tzinfo=UTC)


def _store(tmp_path) -> AdmissionStore:
    return AdmissionStore(db_path=tmp_path / "journal.sqlite3")


class _FakeActivityProvider:
    def __init__(self, pages: list[AccountActivityPage]):
        self._pages = list(pages)
        self.calls: list[str | None] = []

    def get_activities_since(self, cursor: str | None) -> AccountActivityPage:
        self.calls.append(cursor)
        return self._pages.pop(0)


def _activity(**overrides) -> AccountActivity:
    defaults = dict(
        activity_id="act-1", activity_type="CSD", amount=500000, money_scale=4, occurred_at=NOW
    )
    defaults.update(overrides)
    return AccountActivity(**defaults)


def _page(**overrides) -> AccountActivityPage:
    defaults = dict(
        activities=(),
        opaque_next_cursor=None,
        retrieval_window_started_at=NOW,
        retrieval_window_completed_at=NOW,
        evidence="test",
    )
    defaults.update(overrides)
    return AccountActivityPage(**defaults)


# --- cursor mechanics ---


def test_cursor_is_none_before_any_sync(tmp_path):
    store = _store(tmp_path)
    assert store.get_account_activity_cursor() is None


def test_empty_page_does_not_invent_a_new_cursor(tmp_path):
    """An empty successful response must round-trip whatever cursor it
    was given, never synthesize a new one."""
    store = _store(tmp_path)
    provider = _FakeActivityProvider([_page(activities=(), opaque_next_cursor="cursor-A")])
    adapter = AccountActivityAdapter(provider, store)

    adapter.sync()
    assert store.get_account_activity_cursor() == "cursor-A"

    # A second sync starting from "cursor-A", also empty, staying at "cursor-A".
    provider2 = _FakeActivityProvider([_page(activities=(), opaque_next_cursor="cursor-A")])
    adapter2 = AccountActivityAdapter(provider2, store)
    adapter2.sync()
    assert provider2.calls == ["cursor-A"]
    assert store.get_account_activity_cursor() == "cursor-A"


def test_sync_passes_the_stored_cursor_to_the_provider(tmp_path):
    store = _store(tmp_path)
    provider = _FakeActivityProvider([_page(opaque_next_cursor="cursor-1")])
    AccountActivityAdapter(provider, store).sync()

    provider2 = _FakeActivityProvider([_page(opaque_next_cursor="cursor-2")])
    AccountActivityAdapter(provider2, store).sync()
    assert provider2.calls == ["cursor-1"]


# --- idempotent application ---


def test_activities_are_applied_and_recorded(tmp_path):
    store = _store(tmp_path)
    provider = _FakeActivityProvider(
        [_page(activities=(_activity(),), opaque_next_cursor="cursor-1")]
    )
    AccountActivityAdapter(provider, store).sync()

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT baseline_adjustment, high_water_adjustment FROM account_activity_applications "
            "WHERE activity_id = 'act-1'"
        ).fetchone()
        assert row["baseline_adjustment"] == 500000
        assert row["high_water_adjustment"] == 500000
    finally:
        conn.close()


def test_duplicate_activity_replay_is_not_double_applied(tmp_path):
    """The same activity_id appearing again in a later page (e.g. the
    broker's cursor semantics overlap pages) must never be applied twice."""
    store = _store(tmp_path)
    provider1 = _FakeActivityProvider(
        [
            _page(
                activities=(_activity(activity_id="act-1", amount=500000),),
                opaque_next_cursor="cursor-1",
            )
        ]
    )
    AccountActivityAdapter(provider1, store).sync()

    # A second page that re-includes the same activity_id (idempotent replay).
    provider2 = _FakeActivityProvider(
        [
            _page(
                activities=(_activity(activity_id="act-1", amount=500000),),
                opaque_next_cursor="cursor-1",
            )
        ]
    )
    AccountActivityAdapter(provider2, store).sync()

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute(
            "SELECT COUNT(*) AS c FROM account_activity_applications WHERE activity_id = 'act-1'"
        ).fetchone()["c"]
        assert count == 1
    finally:
        conn.close()


def test_multiple_distinct_activities_in_one_page_are_all_applied(tmp_path):
    store = _store(tmp_path)
    provider = _FakeActivityProvider(
        [
            _page(
                activities=(
                    _activity(activity_id="act-1", amount=500000),
                    _activity(activity_id="act-2", amount=-200000, activity_type="CSW"),
                ),
                opaque_next_cursor="cursor-1",
            )
        ]
    )
    AccountActivityAdapter(provider, store).sync()

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute("SELECT COUNT(*) AS c FROM account_activity_applications").fetchone()[
            "c"
        ]
        assert count == 2
    finally:
        conn.close()


# --- item 3 (Phase 7A audit amendment): money_scale must be preserved,
# per-activity, not lost or assumed shared ---


def test_money_scale_is_persisted_and_independently_interpretable_per_activity(tmp_path):
    """Two activities applied under different money scales must remain
    independently interpretable after persistence and reload — never
    conflated into one implicit shared scale."""
    store = _store(tmp_path)
    provider = _FakeActivityProvider(
        [
            _page(
                activities=(
                    _activity(activity_id="act-scale-4", amount=500000, money_scale=4),
                    _activity(activity_id="act-scale-2", amount=1234, money_scale=2),
                ),
                opaque_next_cursor="cursor-1",
            )
        ]
    )
    AccountActivityAdapter(provider, store).sync()

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        scale_4 = conn.execute(
            "SELECT baseline_adjustment, money_scale FROM account_activity_applications "
            "WHERE activity_id = 'act-scale-4'"
        ).fetchone()
        scale_2 = conn.execute(
            "SELECT baseline_adjustment, money_scale FROM account_activity_applications "
            "WHERE activity_id = 'act-scale-2'"
        ).fetchone()
        assert scale_4["money_scale"] == 4
        assert scale_4["baseline_adjustment"] == 500000  # $50.0000 at scale 4
        assert scale_2["money_scale"] == 2
        assert scale_2["baseline_adjustment"] == 1234  # $12.34 at scale 2
    finally:
        conn.close()
