"""The short-thread backfill, end to end: real warehouse SQL, a simulated Slack.

A thread stored in part used to be invisible to every repair: the backfill asked
only for threads holding *no* reply, and a sync state whose cursor reached the
latest reply counted as complete whatever was missing below it.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import pytest

from personal_data_warehouse import slack_sync
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.schema import SLACK_CONVERSATION_COLUMNS
from personal_data_warehouse.slack_sync import (
    THREAD_BACKFILL_DRAINED_COOLDOWN,
    THREAD_BACKFILL_WALK_TYPE,
    SlackApiCallError,
    SlackRateLimitedError,
    SlackSyncRunner,
    message_to_row,
)
from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.local_test_runtime import provisions_template

ACCOUNT, TEAM = "zrl", "T1"
NOW = datetime(2026, 6, 1, 12, tzinfo=UTC)
OLD = NOW - timedelta(days=200)


@provisions_template
def _provision_slack(warehouse) -> None:
    warehouse.ensure_slack_tables()


@pytest.fixture()
def warehouse():
    wh = open_test_warehouse(os.environ["POSTGRES_DATABASE_URL"])
    try:
        _provision_slack(wh)
        yield wh
    finally:
        cleanup_test_warehouse(wh)


class _Logger:
    def info(self, *args):
        pass

    warning = info


class FakeSlack:
    """conversations.replies over threads it holds: pages, ``oldest``, faults."""

    def __init__(self):
        self.threads: dict[tuple[str, str], list[dict]] = {}
        self.errors: dict[object, str] = {}  # (channel, ts) or channel -> code
        self.asked: list[tuple[str, str]] = []
        self.rate_limit_after: int | None = None
        self.history: list[dict] = []

    def call(self, method, **params):
        if method == "auth.test":
            return {"ok": True, "team_id": TEAM, "user_id": "U1"}
        if method == "team.info":
            return {"ok": True, "team": {"id": TEAM}}
        if method == "conversations.history":
            return {"ok": True, "messages": self.history}
        assert method == "conversations.replies", method
        key = (params["channel"], params["ts"])
        if self.rate_limit_after is not None and len(self.asked) >= self.rate_limit_after:
            raise SlackRateLimitedError(retry_after=10)
        self.asked.append(key)
        code = self.errors.get(key) or self.errors.get(key[0])
        if code:
            raise SlackApiCallError(f"conversations.replies failed: {code}", code=code)
        parent, *replies = self.threads[key]
        replies = [r for r in replies if float(r["ts"]) > float(params.get("oldest") or 0)]
        start, limit = int(params.get("cursor") or 0), params["limit"]
        end = start + limit
        return {
            "ok": True,
            "messages": [parent, *replies[start:end]],
            "response_metadata": {"next_cursor": str(end) if end < len(replies) else ""},
        }


class World:
    def __init__(self, warehouse, monkeypatch):
        monkeypatch.setenv("SLACK_ACCOUNTS", ACCOUNT)
        monkeypatch.setenv("SLACK_ZRL_TOKEN", "test-token")
        monkeypatch.setenv("SLACK_PAGE_SIZE", "2")
        self.settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
        self.warehouse = warehouse
        self.slack = FakeSlack()
        self.now = NOW

    def conversation(self, conversation_id, *, member=1, archived=0):
        row = {
            column: ("" if not column.startswith(("is_", "num_", "sync_")) else 0)
            for column in SLACK_CONVERSATION_COLUMNS
        }
        row.update(
            account=ACCOUNT, team_id=TEAM, conversation_id=conversation_id,
            conversation_type="public_channel", name=conversation_id.lower(), is_channel=1,
            is_member=member, is_archived=archived, created_at=OLD, synced_at=OLD,
            sync_version=1, raw_json="{}",
        )
        self.warehouse.insert_slack_conversations([row])

    def thread(self, conversation_id, at, *, replies, held=(), claims=None, broadcast=()):
        """A thread Slack has ``replies`` of; PDW holds the parent and ``held``."""
        base = int(at.timestamp())
        ts = f"{base}.000100"
        stamps = [f"{base + i + 1}.000100" for i in range(replies)]
        parent = {
            "ts": ts, "thread_ts": ts, "user": "U1", "text": "parent",
            "reply_count": replies if claims is None else claims,
            "latest_reply": stamps[-1] if stamps else "",
        }
        messages = [
            {"ts": stamp, "thread_ts": ts, "user": "U2", "text": "reply",
             **({"subtype": "thread_broadcast"} if i in broadcast else {})}
            for i, stamp in enumerate(stamps)
        ]
        self.slack.threads[(conversation_id, ts)] = [parent, *messages]
        self.store(conversation_id, [parent, *(messages[i] for i in held)])
        return ts

    def store(self, conversation_id, messages, *, at=OLD):
        self.warehouse.insert_slack_messages([
            message_to_row(account=ACCOUNT, team_id=TEAM, conversation_id=conversation_id, message=m, synced_at=at)
            for m in messages
        ])

    def state(self, conversation_id, ts, *, cursor, status="ok"):
        self.warehouse.insert_slack_sync_state(
            account=ACCOUNT, team_id=TEAM, object_type="thread", object_id=f"{conversation_id}:{ts}",
            cursor_ts=cursor, last_sync_type="thread_replies", status=status, error="",
            updated_at=OLD, sync_version=1,
        )

    def runner(self, **overrides):
        options = dict(
            sync_users=False, sync_members=False, sync_thread_replies_only=True,
            skip_completed_threads=True, skip_known_errors=True, thread_limit=100,
            thread_call_limit=100, thread_missing_replies_only=True, max_rate_limit_sleep_seconds=0,
        )
        options.update(overrides)
        return SlackSyncRunner(
            settings=self.settings, warehouse=self.warehouse, logger=_Logger(),
            client_factory=lambda account: self.slack, now=lambda: self.now,
            sleep=lambda seconds: None, **options,
        )

    def run(self, **overrides):
        """One scheduled run, five minutes after the last; the threads it asked for."""
        self.now += timedelta(minutes=5)
        self.slack.asked = []
        self.runner(**overrides).sync_all()
        return self.slack.asked

    def next_walk(self, **overrides):
        self.now += THREAD_BACKFILL_DRAINED_COOLDOWN
        return self.run(**overrides)

    def held(self, conversation_id, ts):
        return self.warehouse._query(
            "SELECT count(*) FROM @slack_messages WHERE conversation_id = %s AND thread_ts = %s"
            " AND is_thread_reply = 1 AND is_deleted = 0",
            (conversation_id, ts),
        )[0][0]

    def walks(self):
        return {
            key[3]: state
            for key, state in self.warehouse.load_slack_non_thread_sync_state().items()
            if key[2] == THREAD_BACKFILL_WALK_TYPE
        }


@pytest.fixture()
def world(warehouse, monkeypatch):
    world = World(warehouse, monkeypatch)
    world.conversation("C1")
    return world


# --- what is asked for -------------------------------------------------------


@pytest.mark.parametrize("age", [timedelta(days=200), timedelta(days=2)], ids=["old", "recent"])
@pytest.mark.parametrize(
    "held, broadcast",
    [((), ()), ((0, 1), ()), ((3,), (3,))],
    ids=["none-held", "part-held", "only-a-broadcast-held"],
)
def test_a_short_thread_is_completed_whatever_it_holds(world, held, broadcast, age):
    ts = world.thread("C1", NOW - age, replies=5, held=held, broadcast=broadcast)

    assert set(world.run()) == {("C1", ts)}
    assert world.held("C1", ts) == 5
    assert world.run() == [] and world.next_walk() == []


def test_a_broadcast_from_channel_history_is_stored_as_a_reply(world):
    """How a thread nobody ever read comes to hold a reply."""
    row = message_to_row(
        account=ACCOUNT, team_id=TEAM, conversation_id="C1", synced_at=NOW,
        message={"ts": "1700000005.000100", "thread_ts": "1700000000.000100", "subtype": "thread_broadcast"},
    )
    assert (row["is_thread_reply"], row["thread_ts"]) == (1, "1700000000.000100")


@pytest.mark.parametrize("age", [timedelta(days=200), timedelta(days=2)], ids=["old", "recent"])
def test_a_complete_thread_is_never_asked_for(world, age):
    world.thread("C1", NOW - age, replies=3, held=(0, 1, 2))
    assert world.run() == [] and world.next_walk() == []


@pytest.mark.parametrize("missing_only", [True, False], ids=["backfill", "recent-audit"])
def test_an_ok_state_at_the_latest_reply_does_not_hide_missing_replies(world, missing_only):
    at = NOW - timedelta(days=2)
    ts = world.thread("C1", at, replies=4, held=(0, 3))
    world.state("C1", ts, cursor=f"{int(at.timestamp()) + 4}.000100")
    options = dict(thread_missing_replies_only=missing_only, thread_since_days=None if missing_only else 30)

    assert set(world.run(**options)) == {("C1", ts)}
    assert world.held("C1", ts) == 4
    assert world.run(**options) == []


# --- threads that can never be complete --------------------------------------


@pytest.mark.parametrize("missing_only", [True, False], ids=["backfill", "recent-audit"])
def test_a_stale_count_is_settled_by_one_full_read_until_it_changes(world, missing_only):
    ts = world.thread("C1", NOW - timedelta(days=2), replies=2, held=(0,), claims=5)
    options = dict(thread_missing_replies_only=missing_only, thread_since_days=None if missing_only else 30)

    assert set(world.run(**options)) == {("C1", ts)}
    for _ in range(3):
        assert world.next_walk(**options) == []

    # The count moves: one more read, then settled again.
    parent = world.slack.threads[("C1", ts)][0]
    parent["reply_count"] = 6
    world.store("C1", [parent], at=world.now)
    assert set(world.next_walk(**options)) == {("C1", ts)}
    assert world.next_walk(**options) == []

    # The latest reply moves while the count stands still.
    parent["latest_reply"] = f"{int(float(ts)) + 90}.000100"
    world.store("C1", [parent], at=world.now)
    assert set(world.next_walk(**options)) == {("C1", ts)}
    assert world.next_walk(**options) == []


AUDIT = dict(thread_missing_replies_only=False, thread_since_days=30, thread_call_limit=None)


def _claim_a_later_reply(world, ts):
    """The newest reply was deleted and the parent still names it."""
    parent = world.slack.threads[("C1", ts)][0]
    parent["latest_reply"] = f"{int(float(ts)) + 90}.000100"
    world.store("C1", [parent], at=NOW)


@pytest.mark.parametrize("options", [{}, AUDIT], ids=["backfill", "recent-audit"])
@pytest.mark.parametrize("claims", [2, 3], ids=["count-right", "count-stale"])
def test_a_latest_reply_no_read_can_reach_is_settled_by_one_read(world, options, claims):
    ts = world.thread("C1", NOW - timedelta(days=2), replies=2, held=(0,), claims=claims)
    _claim_a_later_reply(world, ts)
    assert [len(world.run(**options)) for _ in range(5)] == [1, 0, 0, 0, 0]
    assert world.held("C1", ts) == 2


def test_the_runner_and_the_query_agree_a_settled_thread_is_complete(world):
    """The runner checks state itself, for refs the query did not filter."""
    ts = world.thread("C1", NOW - timedelta(days=2), replies=2)
    _claim_a_later_reply(world, ts)
    world.run()

    def complete():
        ref, = world.warehouse.load_slack_thread_parent_refs(account=ACCOUNT, team_id=TEAM)
        states = world.warehouse.load_slack_thread_sync_state(
            account=ACCOUNT, team_id=TEAM, object_ids=[f"C1:{ts}"]
        )
        return world.runner()._thread_is_complete(states[(ACCOUNT, TEAM, "thread", f"C1:{ts}")], ref)

    assert complete()
    _grow(world, ts, 1)
    assert not complete()


def test_settled_threads_do_not_starve_the_audit(world):
    for minutes in range(3):
        ts = world.thread("C1", NOW - timedelta(days=2, minutes=minutes), replies=1, claims=2)
        _claim_a_later_reply(world, ts)
    older = world.thread("C1", NOW - timedelta(days=5), replies=2)

    assert len(world.run(**AUDIT, thread_limit=3)) == 3
    assert world.run(**AUDIT, thread_limit=3) == [("C1", older)]
    assert world.held("C1", older) == 2


def test_a_deleted_parent_is_asked_for_once(world):
    ts = world.thread("C1", OLD, replies=3)
    other = world.thread("C1", OLD - timedelta(days=1), replies=1)
    world.slack.errors[("C1", ts)] = "thread_not_found"

    assert world.run() == [("C1", ts), ("C1", other)]
    assert world.next_walk() == []


@pytest.mark.parametrize("archived", [0, 1], ids=["live", "archived"])
def test_a_conversation_slack_no_longer_serves_costs_one_call(world, archived):
    world.conversation("C_GONE", archived=archived)
    for day in range(4):
        world.thread("C_GONE", OLD - timedelta(days=day), replies=2)
    world.slack.errors["C_GONE"] = "channel_not_found"

    assert len(world.run()) == 1
    assert world.next_walk() == []

    # Slack lists it as live again: the old verdict no longer holds.
    del world.slack.errors["C_GONE"]
    world.warehouse._command("UPDATE @slack_conversations SET is_archived = 0 WHERE conversation_id = 'C_GONE'")
    assert len(world.next_walk()) == 3


def test_a_thread_that_keeps_failing_does_not_hold_up_the_older_ones(world):
    bad = world.thread("C1", OLD, replies=1)
    older = world.thread("C1", OLD - timedelta(days=1), replies=1)
    world.slack.errors[("C1", bad)] = "internal_error"

    assert world.run() == [("C1", bad)]
    assert world.run() == [("C1", bad), ("C1", older)]
    assert world.run() == []
    world.slack.errors.clear()
    assert world.next_walk() == [("C1", bad)]
    assert world.held("C1", bad) == 1


# --- budgets and restarts ----------------------------------------------------


def test_a_rate_limit_part_way_through_a_thread_resumes_after_the_stored_replies(world):
    ts = world.thread("C1", OLD, replies=7)
    newer = world.thread("C1", OLD + timedelta(days=1), replies=1)
    world.slack.rate_limit_after = 3

    assert world.run() == [("C1", newer), ("C1", ts), ("C1", ts)]
    assert world.held("C1", ts) == 4

    world.slack.rate_limit_after = None
    assert world.run() == [("C1", ts), ("C1", ts)]  # the last three, not all seven
    assert world.held("C1", ts) == 7
    assert world.next_walk() == []


def test_a_thread_longer_than_a_runs_allowance_still_finishes(world):
    ts = world.thread("C1", OLD, replies=11)
    runs = 0
    while world.held("C1", ts) < 11:
        assert 0 < len(world.run(thread_call_limit=2)) <= 2
        runs += 1
        assert runs <= 3


def _grow(world, ts, count, **extra):
    """Slack's thread gains ``count`` replies and PDW's parent learns of them."""
    parent, *replies = world.slack.threads[("C1", ts)]
    last = int(float(replies[-1]["ts"]))
    new = [
        {"ts": f"{last + i + 1}.000100", "thread_ts": ts, "user": "U2", "text": "later", **extra}
        for i in range(count)
    ]
    parent = {**parent, "reply_count": parent["reply_count"] + count, "latest_reply": new[-1]["ts"]}
    world.slack.threads[("C1", ts)] = [parent, *replies, *new]
    world.store("C1", [parent], at=world.now)
    return new


def test_growth_after_a_full_read_costs_only_the_new_pages(world):
    ts = world.thread("C1", OLD, replies=20)  # ten pages of two
    assert len(world.run()) == 10

    for count, pages in ((1, 1), (2, 1), (5, 3)):
        new = _grow(world, ts, count)
        assert len(world.next_walk()) == pages
        state = world.warehouse.load_slack_thread_sync_state(
            account=ACCOUNT, team_id=TEAM, object_ids=[f"C1:{ts}"]
        )[(ACCOUNT, TEAM, "thread", f"C1:{ts}")]
        held = world.held("C1", ts)
        assert held == len(world.slack.threads[("C1", ts)]) - 1
        assert (state["status"], state["cursor_ts"]) == ("ok", new[-1]["ts"])
        assert (state["settled_reply_count"], state["settled_latest_reply_ts"]) == (held, new[-1]["ts"])
        assert world.next_walk() == []


def _edit_and_react(world, ts, index):
    messages = world.slack.threads[("C1", ts)]
    messages[index] = {
        **messages[index], "text": "edited",
        "reactions": [{"name": "eyes", "users": ["U1"], "count": 1}],
    }
    return messages[index]["ts"]


def _text_and_reactions(world, message_ts):
    text, = world.warehouse._query("SELECT text FROM @slack_messages WHERE message_ts = %s", (message_ts,))
    reactions, = world.warehouse._query(
        "SELECT count(*) FROM @slack_message_reactions WHERE message_ts = %s", (message_ts,)
    )
    return text[0], reactions[0]


@pytest.mark.parametrize("options", [{}, AUDIT], ids=["backfill", "recent-audit"])
@pytest.mark.parametrize("replies", [1, 3], ids=["one-reply", "a-full-page-with-the-parent"])
def test_growth_of_a_one_page_thread_brings_edits_and_reactions(world, monkeypatch, options, replies):
    monkeypatch.setenv("SLACK_PAGE_SIZE", "4")
    world.settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    ts = world.thread("C1", NOW - timedelta(days=2), replies=replies)
    assert len(world.run(**options)) == 1
    earlier = _edit_and_react(world, ts, 1)
    _grow(world, ts, 1)

    assert len(world.run(**options)) == 1
    assert _text_and_reactions(world, earlier) == ("edited", 1)
    assert world.held("C1", ts) == replies + 1


@pytest.mark.parametrize("replies", [2, 20], ids=["just-over-one-page", "ten-pages"])
def test_growth_of_a_longer_thread_leaves_its_earlier_replies_alone(world, replies):
    """The stated limit: the new page is all that is read, edits below it stay."""
    ts = world.thread("C1", OLD, replies=replies)
    world.run()
    earlier = _edit_and_react(world, ts, 1)
    _grow(world, ts, 1)

    assert len(world.next_walk()) == 1
    assert _text_and_reactions(world, earlier) == ("reply", 0)
    assert world.held("C1", ts) == replies + 1


def test_growth_longer_than_a_runs_allowance_resumes_inside_the_growth(world):
    ts = world.thread("C1", OLD, replies=20)
    world.run()
    _grow(world, ts, 6)
    assert [len(world.next_walk(thread_call_limit=2)), len(world.run(thread_call_limit=2))] == [2, 1]
    assert world.held("C1", ts) == 26
    assert world.next_walk() == []


def test_a_thread_never_settled_is_read_from_page_one(world):
    """An older read's cursor can sit past replies that were never stored."""
    ts = world.thread("C1", OLD, replies=20, held=(19,))
    world.state("C1", ts, cursor=f"{int(float(ts)) + 20}.000100")
    assert len(world.run()) == 10
    assert world.held("C1", ts) == 20


def test_a_reply_missing_below_a_settled_cursor_brings_one_full_read(world):
    ts = world.thread("C1", OLD, replies=20)
    world.run()
    # One more reply than the tail can explain: it sits below the cursor.
    parent, *replies = world.slack.threads[("C1", ts)]
    late = {**replies[4], "ts": f"{int(float(replies[4]['ts']))}.000500"}
    world.slack.threads[("C1", ts)] = [parent, *replies[:5], late, *replies[5:]]
    _grow(world, ts, 1)
    grown = world.slack.threads[("C1", ts)][0]
    grown["reply_count"] = 22
    world.store("C1", [grown], at=world.now)

    assert len(world.next_walk()) == 1 + 11
    assert world.held("C1", ts) == 22
    assert world.next_walk() == []


def test_a_busy_old_thread_costs_its_new_replies_per_broadcast(world):
    ts = world.thread("C1", OLD, replies=20)
    world.run()
    for _ in range(3):
        broadcast, _unseen = _grow(world, ts, 2)
        root = world.slack.threads[("C1", ts)][0]
        _freshness(world, [{**broadcast, "subtype": "thread_broadcast", "root": root}])
        assert len(world.next_walk()) == 1
    assert world.held("C1", ts) == 26


def test_the_walk_resumes_across_restarts_and_asks_for_each_thread_once(world, monkeypatch):
    monkeypatch.setattr(slack_sync, "THREAD_BACKFILL_SCAN_ROWS", 3)
    monkeypatch.setattr(slack_sync, "THREAD_BACKFILL_SCAN_PAGES", 2)
    short = [
        world.thread("C1", OLD - timedelta(days=day), replies=2, held=(0, 1) if day % 3 else (1,))
        for day in range(20)
    ][::3]

    asked: list[tuple[str, str]] = []
    for _ in range(40):
        asked += world.run(thread_limit=2)  # a new process every time
        if world.walks()["live_member"]["status"] == "ok":
            break
    else:
        pytest.fail("the walk never reached the oldest parent")
    assert asked == [("C1", ts) for ts in short]


def test_a_stretch_of_complete_threads_cannot_widen_a_run(world, monkeypatch):
    monkeypatch.setattr(slack_sync, "THREAD_BACKFILL_SCAN_ROWS", 2)
    monkeypatch.setattr(slack_sync, "THREAD_BACKFILL_SCAN_PAGES", 2)
    for day in range(10):
        world.thread("C1", OLD - timedelta(days=day), replies=1, held=(0,))
    reads = []
    load = world.warehouse.load_slack_short_threads
    monkeypatch.setattr(
        world.warehouse, "load_slack_short_threads", lambda **kw: reads.append(kw) or load(**kw)
    )
    world.run()
    assert [read.get("scan_limit") for read in reads] == [None, 2, 2]
    assert reads[0]["since_ts"] is not None
    assert world.walks()["live_member"]["status"] == "running"


def test_a_drained_lane_waits_out_its_cooldown_but_a_new_gap_does_not(world):
    world.run()
    assert {lane: walk["status"] for lane, walk in world.walks().items()} == {
        "live_member": "ok", "archived_member": "ok", "live_other": "ok",
    }
    old = world.thread("C1", OLD, replies=2, held=(1,))
    recent = world.thread("C1", NOW - timedelta(days=3), replies=2, held=(1,))

    assert world.run() == [("C1", recent)]
    assert world.next_walk() == [("C1", old)]


def test_the_retired_walk_marker_is_dropped_and_does_not_delay_the_first_walk(world):
    ts = world.thread("C1", OLD, replies=1)
    world.warehouse.insert_slack_sync_state(
        account=ACCOUNT, team_id=TEAM, object_type=THREAD_BACKFILL_WALK_TYPE, object_id="drained",
        cursor_ts="1600000000.000100|C1", last_sync_type="thread_backfill_walk", status="ok",
        error="", updated_at=NOW, sync_version=1,
    )
    assert world.run() == [("C1", ts)]
    assert "drained" not in world.walks()


# --- order -------------------------------------------------------------------


def test_live_member_conversations_drain_first_then_archived_then_the_rest(world):
    world.conversation("C_ARCHIVED", archived=1)
    world.conversation("C_OTHER", member=0)
    world.conversation("C_OTHER_ARCHIVED", member=0, archived=1)
    other = world.thread("C_OTHER", OLD + timedelta(days=9), replies=1)
    archived = world.thread("C_ARCHIVED", OLD + timedelta(days=8), replies=1)
    world.thread("C_OTHER_ARCHIVED", OLD + timedelta(days=7), replies=1)
    mine = world.thread("C1", OLD, replies=1)

    assert world.run() == [("C1", mine), ("C_ARCHIVED", archived), ("C_OTHER", other)]


def test_a_new_gap_is_closed_ahead_of_the_backlog_and_member_conversations_lead(world):
    world.conversation("C_OTHER", member=0)
    backlog = [world.thread("C1", OLD - timedelta(days=day), replies=1) for day in range(3)]
    world.run(thread_limit=1)

    other = world.thread("C_OTHER", NOW - timedelta(hours=1), replies=1)
    mine = world.thread("C1", NOW - timedelta(days=4), replies=1)
    assert world.run(thread_limit=3) == [("C1", mine), ("C_OTHER", other), ("C1", backlog[1])]


# --- a thread that grows after its parent left the polled window -------------


def _freshness(world, messages):
    world.now += timedelta(minutes=5)
    world.slack.history = messages
    world.runner(sync_thread_replies_only=False, thread_missing_replies_only=False)._sync_conversation_messages(
        account=ACCOUNT, team_id=TEAM, conversation_id="C1", client=world.slack,
        synced_at=world.now, sync_version=int(world.now.timestamp() * 1_000_000),
        oldest_ts=(world.now - timedelta(hours=4)).timestamp(),
    )


def test_a_broadcast_on_an_old_thread_reveals_the_replies_it_grew(world):
    ts = world.thread("C1", OLD, replies=2, held=(0, 1))
    world.run()
    parent, *replies = world.slack.threads[("C1", ts)]
    grown = [
        {"ts": f"{int(world.now.timestamp()) + i}.000100", "thread_ts": ts, "user": "U2", "text": "late"}
        for i in range(3)
    ]
    parent = {**parent, "reply_count": 5, "latest_reply": grown[-1]["ts"]}
    world.slack.threads[("C1", ts)] = [parent, *replies, *grown]
    _freshness(world, [{**grown[-1], "subtype": "thread_broadcast", "root": parent}])
    assert world.held("C1", ts) == 3

    assert set(world.next_walk()) == {("C1", ts)}
    assert world.held("C1", ts) == 5
    assert world.next_walk() == []


def test_a_broadcast_never_lowers_a_parents_counts(world):
    ts = world.thread("C1", OLD, replies=4, held=(0, 1, 2, 3))
    stale_reply = world.slack.threads[("C1", ts)][2]
    stale_root = {"ts": ts, "reply_count": 2, "latest_reply": stale_reply["ts"]}
    _freshness(world, [{**stale_reply, "subtype": "thread_broadcast", "root": stale_root}])
    assert world.warehouse._query(
        "SELECT reply_count FROM @slack_messages WHERE message_ts = %s", (ts,)
    ) == [(4,)]


def test_the_walk_reads_only_its_two_indexes(world):
    for day in range(30):
        world.thread("C1", OLD - timedelta(days=day), replies=2, held=(0,))
    world.warehouse._command("ANALYZE @slack_messages")
    captured = {}
    query = world.warehouse._query

    def spy(sql, params=None):
        captured.update(sql=sql, params=params)
        return query(sql, params)

    world.warehouse._query = spy
    page = world.warehouse.load_slack_short_threads(
        account=ACCOUNT, team_id=TEAM, lanes=("live_member",), scan_limit=10, limit=100
    )
    world.warehouse._query = query
    assert (len(page.refs), page.scanned) == (10, 10)
    with world.warehouse._connection.cursor() as cursor:
        cursor.execute("BEGIN")
        cursor.execute("SET LOCAL enable_seqscan = off")
        cursor.execute("SET LOCAL enable_bitmapscan = off")
        cursor.execute(world.warehouse._expand_relations("EXPLAIN " + captured["sql"]), captured["params"])
        plan = "\n".join(row[0] for row in cursor.fetchall())
        cursor.execute("ROLLBACK")
    assert "slack_messages_thread_parent_walk_idx" in plan
    assert "slack_messages_thread_replies_live_idx" in plan


def test_a_deleted_reply_does_not_count_as_held(world):
    ts = world.thread("C1", OLD, replies=2, held=(0, 1))
    world.warehouse._command(
        "UPDATE @slack_messages SET is_deleted = 1 WHERE thread_ts = %s AND is_thread_reply = 1", (ts,)
    )
    assert world.run() == [("C1", ts)]


def test_the_walk_through_old_threads_stores_no_file_rows(world):
    old = world.thread("C1", OLD, replies=1)
    recent = world.thread("C1", NOW - timedelta(days=2), replies=1)
    for ts, file_id in ((old, "F_OLD"), (recent, "F_RECENT")):
        world.slack.threads[("C1", ts)][1]["files"] = [{"id": file_id, "name": "a.png", "mimetype": "image/png"}]
    world.run()

    assert world.warehouse._query("SELECT file_id FROM @slack_files") == [("F_RECENT",)]
    ((raw,),) = world.warehouse._query(
        "SELECT raw_json FROM @slack_messages WHERE thread_ts = %s AND is_thread_reply = 1", (old,)
    )
    assert "F_OLD" in raw


def test_a_state_table_from_before_settling_gains_the_columns(world):
    wh = world.warehouse
    wh._command("ALTER TABLE @slack_sync_state DROP COLUMN settled_reply_count, DROP COLUMN settled_latest_reply_ts")
    world.state("C1", "1700000000.000100", cursor="1700000001.000100")
    wh.ensure_slack_tables()
    assert wh._query("SELECT settled_reply_count, settled_latest_reply_ts FROM @slack_sync_state") == [(0, "")]


def test_recent_threads_that_keep_failing_do_not_block_the_walk(world):
    for minutes in range(3):
        ts = world.thread("C1", NOW - timedelta(days=2, minutes=minutes), replies=1)
        world.slack.errors[("C1", ts)] = "internal_error"
    old = world.thread("C1", OLD, replies=1)
    for _ in range(4):
        world.run(thread_limit=4)
    assert world.held("C1", old) == 1
