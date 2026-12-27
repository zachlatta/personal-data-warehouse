"""Every Slack conversation is read from its first message, end to end.

Real warehouse SQL, the real freshness and coverage stages, a simulated Slack and
clock. Until 2026-12 "read this one from its start" lived for one pass, so a chat
first polled empty, or first polled late, kept only what one recent window held.
"""

from __future__ import annotations

import dataclasses
import functools
import os
from datetime import UTC, datetime, timedelta

import pytest

from personal_data_warehouse import slack_sync
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.defs import slack_sync as slack_defs
from personal_data_warehouse.slack_sync import (
    SlackApiCallError,
    SlackRateLimitedError,
    SlackSyncRunner,
    SlackTransientError,
)
from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.local_test_runtime import provisions_template

ACCOUNT, TEAM = "zrl", "T1"
START = datetime(2026, 6, 1, 12, tzinfo=UTC)
PAGE = 2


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
    """conversations.list and conversations.history over the chats that exist by ``now``."""

    def __init__(self):
        self.now = START
        self.chats: dict[str, dict] = {}
        self.sent: dict[str, list[datetime]] = {}
        self.asked: list[tuple[str, dict]] = []
        self.pages_left: int | None = None  # history pages served before a 429
        self.faults: dict[str, BaseException] = {}  # chat -> what asking for its history raises

    def add(self, chat, kind="mpim", *, created=START, listed_created=None, sent=(), **extra):
        self.chats[chat] = {
            "id": chat, f"is_{kind}": True, "is_member": True, "_exists": created,
            "created": int((listed_created or created).timestamp()),
            "updated": int(created.timestamp() * 1000), **extra,
        }
        self.sent[chat] = sorted(sent)

    def _payload(self, chat):
        return {key: value for key, value in self.chats[chat].items() if key != "_exists"}

    def call(self, method, **params):
        if method == "auth.test":
            return {"ok": True, "team_id": TEAM, "user_id": "U1"}
        if method == "team.info":
            return {"ok": True, "team": {"id": TEAM}}
        if method == "conversations.list":
            types = params["types"].split(",")
            return {
                "ok": True,
                "channels": [
                    self._payload(chat) for chat, held in self.chats.items()
                    if held["_exists"] <= self.now and slack_sync.conversation_type(held) in types
                ],
            }
        assert method == "conversations.history", method
        if self.pages_left == 0:
            raise SlackRateLimitedError(retry_after=30)
        if self.pages_left is not None:
            self.pages_left -= 1
        self.asked.append((params["channel"], params))
        if params["channel"] in self.faults:
            raise self.faults[params["channel"]]
        oldest = float(params.get("oldest") or 0)
        latest = float(params.get("latest") or "inf")
        newest_first = [
            sent for sent in reversed(self.sent[params["channel"]])
            if sent <= self.now and oldest <= sent.timestamp() < latest
        ]
        at = int(params.get("cursor") or 0)
        more = at + PAGE < len(newest_first)
        return {
            "ok": True,
            "messages": [{"ts": f"{sent.timestamp():.6f}", "user": "U2", "text": "hi",
                          "files": [{"id": f"F{sent.timestamp():.0f}", "name": "a.png"}]} for sent in newest_first[at:at + PAGE]],
            "response_metadata": {"next_cursor": str(at + PAGE)} if more else {},
        }


class Sync:
    """The production stages, run at the simulated clock."""

    def __init__(self, warehouse, monkeypatch):
        monkeypatch.setenv("SLACK_ACCOUNTS", ACCOUNT)
        monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
        monkeypatch.setenv("SLACK_ASSET_READ_STATE_WITH_FRESHNESS", "0")
        monkeypatch.setenv("SLACK_ASSET_RATE_LIMIT_BUDGET_SECONDS", "0")
        self.slack, self.warehouse, self.monkeypatch = FakeSlack(), warehouse, monkeypatch
        self.stages = {stage["key"]: stage for stage in slack_defs.COVERAGE_STAGES}
        self.settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
        monkeypatch.setattr(warehouse, "refresh_slack_account_state_items", lambda **_: None)
        monkeypatch.setattr(slack_sync, "SlackWebApiClient", lambda token: self.slack)
        monkeypatch.setattr(
            slack_defs, "SlackSyncRunner",
            functools.partial(SlackSyncRunner, now=lambda: self.slack.now, sleep=lambda seconds: None),
        )

    def _run(self, stage, at, pages, **kwargs):
        self.slack.now, self.slack.pages_left = at, pages
        self.slack.asked.clear()
        stage(settings=self.settings, warehouse=self.warehouse, logger=_Logger(), **kwargs)
        return [chat for chat, _params in self.slack.asked]

    def freshness(self, at, *, pages=None, seconds=180):
        self.monkeypatch.setenv("SLACK_ASSET_FRESHNESS_PASS_SECONDS", str(seconds))
        return self._run(slack_defs.run_slack_freshness_sync, at, pages)

    def coverage(self, at, *, kind="mpim", pages=None, limit=50):
        stage = self.stages[kind]
        self.monkeypatch.setattr(slack_defs, "COVERAGE_STAGES", (stage,))
        self.monkeypatch.setenv(stage["limit_env"], str(limit))
        return self._run(slack_defs.run_slack_coverage_sync, at, pages, now=at)

    def coverage_any(self, at):
        """One coverage run over whichever stage the schedule picks."""
        self.monkeypatch.setattr(slack_defs, "COVERAGE_STAGES", tuple(self.stages.values()))
        return self._run(slack_defs.run_slack_coverage_sync, at, None, now=at)

    def file_ids(self):
        return {row[0] for row in self.warehouse._query("SELECT file_id FROM @slack_files")}

    def metadata(self, at):
        for _type in slack_defs.METADATA_CONVERSATION_TYPE_ORDER:
            self._run(slack_defs.run_slack_metadata_sync, at, None, now=at)

    def held(self, chat):
        return [
            row[0] for row in self.warehouse._query(
                "SELECT message_datetime FROM @slack_messages WHERE conversation_id = %s ORDER BY 1", (chat,)
            )
        ]


@pytest.fixture()
def sync(warehouse, monkeypatch):
    return Sync(warehouse, monkeypatch)


def _minutes(*values, after=START):
    return [after + timedelta(minutes=value) for value in values]


def test_a_chat_whose_first_pass_ended_before_its_poll_is_read_from_its_start(sync):
    sent = _minutes(1, 2, 290)
    sync.slack.add("G_CUT", sent=sent)

    assert sync.freshness(START + timedelta(minutes=5), seconds=0) == [], "the pass found it and stopped"
    sync.freshness(START + timedelta(hours=5))

    assert sync.held("G_CUT") == sent


def test_a_chat_the_metadata_walk_stored_first_is_read_from_its_start(sync):
    sent = _minutes(1, 2, 290)
    sync.slack.add("G_WALKED", sent=sent)

    sync.metadata(START + timedelta(minutes=5))
    sync.freshness(START + timedelta(hours=5))

    assert sync.held("G_WALKED") == sent


def test_a_first_read_the_rate_limit_cut_is_finished_down_to_the_start(sync):
    # Older than any freshness window: only a read from the start can bring them.
    sent = [START - timedelta(days=20 - day) for day in range(9)]
    sync.slack.add("G_LONG", sent=sent)

    sync.freshness(START + timedelta(minutes=15), pages=1)
    assert sync.held("G_LONG") == sent[-PAGE:]
    # Polled on schedule in between, as a live chat is.
    sync.freshness(START + timedelta(minutes=20))
    sync.coverage(START + timedelta(minutes=21), pages=1)
    assert sync.held("G_LONG") == sent[-2 * PAGE:], "a cut repair resumes below what it stored"
    sync.freshness(START + timedelta(minutes=25))
    sync.coverage(START + timedelta(minutes=26))
    assert sync.held("G_LONG") == sent

    assert sync.freshness(START + timedelta(hours=1)) == ["G_LONG"]
    assert sync.coverage(START + timedelta(minutes=61)) == [], "its start is known; no poll may forget that"


def test_a_chat_first_polled_empty_is_read_from_its_start_and_soon(sync):
    """Listed right after creation, read while empty, and never marked by Slack."""
    sent = _minutes(6, 9, 60, 200)
    sync.slack.add("G_YOUNG", created=START, sent=sent)

    sync.freshness(START + timedelta(seconds=40))
    assert sync.held("G_YOUNG") == []
    sync.freshness(START + timedelta(minutes=15))
    assert sync.held("G_YOUNG") == sent[:2], "a new chat's first message does not wait for the empty-chat rotation"
    sync.freshness(START + timedelta(hours=21))
    assert sync.held("G_YOUNG") == sent


def test_an_empty_chat_is_neither_repaired_nor_forgotten(sync):
    sync.slack.add("G_EMPTY")
    sync.freshness(START + timedelta(minutes=5))

    assert sync.coverage(START + timedelta(minutes=6)) == [], "an empty chat costs the repair nothing"

    # Written in days later, first polled hours after: everything is still read.
    sent = [START + timedelta(days=3), START + timedelta(days=3, hours=9)]
    sync.slack.sent["G_EMPTY"] = sent
    sync.freshness(START + timedelta(days=3, hours=10))
    assert sync.held("G_EMPTY") == sent


@pytest.mark.parametrize("listed", [START - timedelta(hours=9, minutes=20), START + timedelta(days=30), datetime(1970, 1, 1, tzinfo=UTC)])
def test_a_wrong_creation_time_changes_nothing(sync, listed):
    sent = _minutes(1, 2, 290)
    sync.slack.add("G_ODD", listed_created=listed, sent=sent)

    sync.freshness(START + timedelta(minutes=5), seconds=0)
    sync.freshness(START + timedelta(hours=5))

    assert sync.held("G_ODD") == sent
    assert sync.coverage(START + timedelta(hours=5, minutes=1)) == [], "its start was reached whatever Slack says"


def test_a_chat_that_really_starts_late_is_asked_once_and_remembered(sync):
    late = [START + timedelta(days=3)]
    sync.slack.add("G_LATE", sent=late)
    sync.freshness(START + timedelta(minutes=5))
    sync.freshness(START + timedelta(days=3, minutes=5))
    assert sync.held("G_LATE") == late

    sync.coverage(START + timedelta(days=3, minutes=6))
    sync.freshness(START + timedelta(days=3, minutes=20))
    assert sync.coverage(START + timedelta(days=3, minutes=21)) == []


def test_a_complete_chat_is_not_read_again_after_a_window_poll(sync):
    sent = _minutes(1, 2, 3)
    sync.slack.add("G_DONE", sent=sent)
    sync.freshness(START + timedelta(minutes=5))
    sync.slack.sent["G_DONE"] = [*sent, START + timedelta(minutes=8)]
    sync.freshness(START + timedelta(minutes=10))

    assert len(sync.held("G_DONE")) == 4
    assert sync.coverage(START + timedelta(minutes=11)) == []


def test_an_active_chat_is_repaired_although_quieter_ones_were_polled_longer_ago(sync, warehouse):
    """The missing repair: coverage ordered by the last poll, which puts an active chat at the end."""
    old = START - timedelta(days=90)
    for index in range(12):
        sync.slack.add(f"G_QUIET{index:02}", created=old, sent=[old, old + timedelta(days=1)])
    sent = _minutes(1, 2, 290)
    sync.slack.add("G_ACTIVE", sent=sent)
    at = START + timedelta(hours=5)
    sync.freshness(at)
    # Cut short, as the old first read left it.
    warehouse._command("DELETE FROM @slack_messages WHERE message_datetime < %s", (START + timedelta(minutes=5),))
    _forget_history_start(warehouse)

    for _run in range(8):
        at += timedelta(minutes=50)
        sync.slack.sent["G_ACTIVE"].append(at - timedelta(minutes=1))
        sync.freshness(at)
        sync.coverage(at + timedelta(minutes=1), limit=2)

    assert set(sent) <= set(sync.held("G_ACTIVE"))


def _forget_history_start(warehouse) -> None:
    """Every chat as it was before PDW recorded which starts it had reached."""
    columns = {
        row[0] for row in warehouse._query(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'slack_sync_state'"
        )
    }
    resets = [f"{column} = '1970-01-01+00'" for column in sorted(columns) if column.startswith("history_start_")]
    warehouse._command(f"UPDATE @slack_sync_state SET {', '.join(['last_sync_type = %s', *resets])}", ("partial",))


def _health(warehouse):
    return {
        row["conversation_type"]: row
        for row in warehouse._query_dicts("SELECT * FROM @marts_ops_slack_conversation_health")
    }


@pytest.mark.parametrize(
    ("pending_days", "start_status"), [(1, "catching_up"), (4, "late"), (8, "stale")]
)
def test_health_flags_a_start_that_stays_unconfirmed_and_nothing_else(sync, warehouse, pending_days, start_status):
    now = datetime.now(tz=UTC)
    # Read by him, so the read-state half of the row's verdict stays quiet.
    sync.slack.add("G_HELD", created=now - timedelta(days=9), sent=[now - timedelta(days=9)], last_read="9999999999.0")
    # Empty for a month, and one whose listed creation time is nonsense: no alarm.
    sync.slack.add("D_EMPTY", "im", created=now - timedelta(days=30))
    sync.slack.add("D_ODD", "im", created=now - timedelta(days=9), listed_created=datetime(1970, 1, 1, tzinfo=UTC),
                   sent=[now - timedelta(days=1)])
    sync.freshness(now)
    assert _health(warehouse)["mpim"]["history_start_status"] == "ok"

    _forget_history_start(warehouse)
    sync.freshness(now - timedelta(days=pending_days))  # the pass that notices it starts the clock
    sync.freshness(now)
    sync.coverage(now, kind="im")
    health = _health(warehouse)

    group = health["mpim"]
    assert group["history_start_status"] == start_status
    assert (group["history_start_pending_count"], group["history_start_confirmed_count"]) == (1, 0)
    assert group["history_start_overdue_count"] == (0 if start_status == "catching_up" else 1)
    if start_status != "catching_up":
        assert group["status"] == start_status
    direct = health["im"]
    assert direct["history_start_status"] == "ok"
    assert (direct["history_start_confirmed_count"], direct["history_start_pending_count"]) == (1, 0)

    sync.coverage(now)
    assert _health(warehouse)["mpim"]["history_start_status"] == "ok", "confirmed, so the alarm clears itself"


def test_a_chat_slack_no_longer_serves_is_counted_as_unreadable_not_overdue(sync, warehouse):
    now = datetime.now(tz=UTC)
    sync.slack.add("G_GONE", created=now - timedelta(days=9), sent=[now - timedelta(days=9)])
    sync.freshness(now - timedelta(days=8))
    _forget_history_start(warehouse)
    sync.freshness(now - timedelta(days=8))
    warehouse._command("UPDATE @slack_sync_state SET status = 'gone' WHERE object_id = 'G_GONE'", ())
    warehouse._command("UPDATE @slack_conversations SET is_archived = 1", ())

    group = _health(warehouse)["mpim"]
    assert (group["history_start_unreadable_count"], group["history_start_overdue_count"]) == (1, 0)


def test_a_very_long_history_takes_bounded_turns(sync, monkeypatch):
    monkeypatch.setattr(slack_sync, "SLACK_HISTORY_START_PAGES_PER_READ", 2)
    sent = [START - timedelta(days=30 - day) for day in range(11)]
    sync.slack.add("G_HUGE", sent=sent)

    assert sync.freshness(START) == ["G_HUGE"] * 2
    turns = [sync.coverage(START + timedelta(minutes=hour)) for hour in range(1, 5)]

    assert [len(turn) for turn in turns] == [2, 2, 0, 0], "each turn goes on below the last; none starts over"
    assert sync.held("G_HUGE") == sent


@pytest.mark.parametrize("run_allowance", [None, 3])
def test_a_forced_full_sync_reads_past_the_page_limits_to_the_start(sync, monkeypatch, run_allowance):
    """It starts at the top every time, so a page limit would keep it from ever finishing."""
    monkeypatch.setattr(slack_sync, "SLACK_HISTORY_START_PAGES_PER_READ", 2)
    sent = [START - timedelta(days=60 - day) for day in range(11)]
    sync.slack.add("G_HUGE", sent=sent)
    sync.metadata(START)

    def forced(**kwargs):
        return slack_defs.SlackSyncRunner(
            settings=dataclasses.replace(sync.settings, slack_force_full_sync=True),
            history_page_limit=run_allowance, use_existing_conversations=True, conversation_types=("mpim",),
            sync_users=False, sync_members=False, sync_thread_replies=False, skip_known_errors=True,
            max_rate_limit_sleep_seconds=0, **{key: kwargs[key] for key in ("warehouse", "logger")},
        ).sync_all()

    def confirmed():
        return sync.warehouse._query(
            "SELECT history_start_confirmed_at > '1971-01-01' FROM @slack_sync_state"
            " WHERE object_type = 'conversation' AND object_id = 'G_HUGE'"
        )

    # Cut by the rate limit: what was read is kept, and no start is claimed.
    assert sync._run(forced, START + timedelta(minutes=1), 3) == ["G_HUGE"] * 3
    assert sync.held("G_HUGE") == sent[-3 * PAGE:]
    assert confirmed() == [(False,)]

    assert sync._run(forced, START + timedelta(minutes=2), None) == ["G_HUGE"] * 6
    assert sync.held("G_HUGE") == sent
    assert confirmed() == [(True,)]


def test_an_archived_public_channel_that_holds_nothing_is_still_read(sync):
    sent = [START - timedelta(days=60)]
    sync.slack.add("C_ARCHIVED", "channel", sent=sent, is_archived=True)
    sync.metadata(START)

    assert sync.coverage(START + timedelta(minutes=1), kind="public_channel_archived") == ["C_ARCHIVED"]
    assert sync.held("C_ARCHIVED") == sent


def test_a_coverage_run_has_a_page_allowance_and_stores_no_old_file(sync, monkeypatch):
    monkeypatch.setenv("SLACK_ASSET_COVERAGE_PAGE_LIMIT", "3")
    old = [START - timedelta(days=90 - day) for day in range(5)]
    for chat in ("G_A", "G_B"):
        sync.slack.add(chat, sent=old)
    sync.metadata(START)

    assert len(sync.coverage(START)) == 3
    assert len(sync.coverage(START + timedelta(minutes=7))) == 3
    assert sync.held("G_A") == sync.held("G_B") == old
    assert sync.coverage(START + timedelta(minutes=14)) == []
    assert sync.file_ids() == set()


def _file_id(sent):
    return f"F{sent.timestamp():.0f}"


def test_a_new_channels_file_gets_its_row_when_coverage_reads_it_first(sync):
    old, recent = START - timedelta(days=60), START - timedelta(hours=1)
    sync.slack.add("C_NEW", "channel", sent=[old, recent])
    sync.metadata(START)

    assert sync.coverage(START + timedelta(minutes=1), kind="public_channel") == ["C_NEW"]

    assert sync.held("C_NEW") == [old, recent]
    assert sync.file_ids() == {_file_id(recent)}, "sent lately: a row; old history: none"


def test_the_rest_of_a_cut_first_read_keeps_its_recent_files(sync):
    sent = _minutes(1, 2, 3, 4, 5)
    sync.slack.add("G_CUT", sent=sent)

    sync.freshness(START + timedelta(minutes=10), pages=1)
    assert sync.file_ids() == {_file_id(at) for at in sent[-PAGE:]}
    sync.coverage(START + timedelta(minutes=11))

    assert sync.file_ids() == {_file_id(at) for at in sent}


def test_a_chat_that_keeps_failing_holds_up_nothing_behind_it(sync):
    sent = [START - timedelta(days=2)]
    sync.slack.add("G_BAD", sent=sent)
    sync.slack.add("C_BEHIND", "channel", sent=sent)
    sync.slack.faults["G_BAD"] = SlackApiCallError("conversations.history failed: internal_error", code="internal_error")
    sync.metadata(START)

    runs = [sync.coverage_any(START + timedelta(minutes=7 * run)) for run in range(1, 6)]

    assert runs == [["G_BAD"], ["C_BEHIND"], [], [], []]
    assert sync.coverage_any(START + timedelta(hours=7)) == ["G_BAD"], "asked again, once per retry interval"


@pytest.mark.parametrize("transient", [False, True])
def test_an_archived_chat_whose_only_read_failed_is_read_later(sync, transient):
    sent = [START - timedelta(days=60)]
    sync.slack.add("G_ARCHIVED", sent=sent, is_archived=True)
    sync.metadata(START)
    if transient:
        sync.slack.faults["G_ARCHIVED"] = SlackTransientError("conversations.history timed out")
        with pytest.raises(RuntimeError, match="timed out"):
            sync.coverage(START + timedelta(minutes=1))
    else:
        sync.slack.faults["G_ARCHIVED"] = SlackApiCallError("conversations.history failed: internal_error", code="internal_error")
        sync.coverage(START + timedelta(minutes=1))
    sync.slack.faults.clear()

    assert sync.coverage(START + timedelta(minutes=8)) == [], "not again on the next run"
    sync.coverage(START + timedelta(hours=7))

    assert sync.held("G_ARCHIVED") == sent
    assert sync.coverage(START + timedelta(hours=14)) == [], "read and confirmed"


BAD_TEXT = "surrogates not allowed"


def _coverage_run(sync, at):
    """What one run asked for, and whether it failed as the bad chat makes it."""
    try:
        return sync.coverage_any(at), "ok"
    except RuntimeError as exc:
        assert BAD_TEXT in str(exc), "the run must report the chat's own error"
        return [chat for chat, _params in sync.slack.asked], "failed"


def test_a_chat_whose_read_raises_does_not_stop_the_repair(sync):
    """An error that is not Slack's (text the database refuses) still counts as that chat's turn."""
    sent = [START - timedelta(days=2)]
    for chat, kind in (("D_BAD1", "im"), ("D_BAD2", "im"), ("C_PRIVATE", "private"), ("C_PUBLIC", "channel")):
        sync.slack.add(chat, kind, sent=sent)
    sync.slack.faults = {chat: ValueError(BAD_TEXT) for chat in ("D_BAD1", "D_BAD2")}
    sync.metadata(START)

    runs = [_coverage_run(sync, START + timedelta(minutes=7 * run)) for run in range(1, 6)]

    # The DM stage was tried, so it no longer waits longest although every run of it fails.
    assert runs == [
        (["D_BAD1"], "failed"), (["C_PRIVATE"], "ok"), (["C_PUBLIC"], "ok"), (["D_BAD2"], "failed"), ([], "ok"),
    ]
    assert sync.held("C_PRIVATE") == sync.held("C_PUBLIC") == sent
    assert _coverage_run(sync, START + timedelta(hours=7)) == (["D_BAD1"], "failed"), "asked again, and still reported"


class Killed(BaseException):
    """Passes every ``except Exception``, as a stopped run does."""


def test_a_run_killed_in_a_read_does_not_come_back_to_the_same_chat(sync):
    sent = [START - timedelta(days=2)]
    sync.slack.add("D_KILLS", "im", sent=sent)
    sync.slack.add("C_PRIVATE", "private", sent=sent)
    sync.slack.faults["D_KILLS"] = Killed()
    sync.metadata(START)

    with pytest.raises(Killed):
        sync.coverage_any(START + timedelta(minutes=7))

    assert sync.coverage_any(START + timedelta(minutes=14)) == ["C_PRIVATE"]
    assert sync.coverage_any(START + timedelta(minutes=21)) == []
    sync.slack.faults.clear()
    assert sync.coverage_any(START + timedelta(hours=7)) == ["D_KILLS"]
    assert sync.held("D_KILLS") == sent


def test_the_reads_own_error_is_reported_when_recording_it_fails_too(sync, monkeypatch):
    def refuse(**_kwargs):
        raise OSError("connection lost")

    sync.slack.add("D_BAD", "im", sent=[START - timedelta(days=2)])
    sync.slack.faults["D_BAD"] = ValueError(BAD_TEXT)
    sync.metadata(START)
    monkeypatch.setattr(sync.warehouse, "record_slack_history_start_read", refuse)

    assert _coverage_run(sync, START + timedelta(minutes=7)) == (["D_BAD"], "failed")


def test_a_good_poll_does_not_shorten_the_wait_after_a_failed_repair_read(sync):
    sent = [START - timedelta(days=20 - day) for day in range(5)]
    sync.slack.add("G_HALF", sent=sent)
    sync.freshness(START + timedelta(minutes=5), pages=1)
    sync.slack.faults["G_HALF"] = SlackApiCallError("conversations.history failed: internal_error", code="internal_error")
    assert sync.coverage(START + timedelta(minutes=6)) == ["G_HALF"]
    sync.slack.faults.clear()

    assert sync.freshness(START + timedelta(hours=1)) == ["G_HALF"]
    assert sync.coverage(START + timedelta(minutes=61)) == []
    sync.coverage(START + timedelta(hours=7))
    assert sync.held("G_HALF") == sent


def test_a_new_chat_that_cannot_be_read_does_not_go_before_hot_chats_twice(sync):
    sync.slack.add("G_HOT", sent=_minutes(0))
    sync.freshness(START + timedelta(minutes=1))
    sync.slack.add("D_BAD", "im", created=START - timedelta(hours=5), sent=[START - timedelta(hours=5)])
    sync.slack.faults["D_BAD"] = ValueError(BAD_TEXT)
    sync.slack.sent["G_HOT"] = _minutes(0, 8)

    for minute in (10, 15):
        with pytest.raises(RuntimeError, match=BAD_TEXT):
            sync.freshness(START + timedelta(minutes=minute))

    assert sync.held("G_HOT") == _minutes(0, 8)
