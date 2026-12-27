"""The screenshot-vs-self audit: frames that show Zach acting against his `self` tier."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta

import pytest

from personal_data_warehouse.pipeline_health import PipelineHealthCollector
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.screen_self_audit import (
    AUDITED_ADAPTERS,
    RECALL_MAX_WINDOW_DAYS,
    SETTLE_HOURS,
    run_screen_self_audit,
)
from personal_data_warehouse.timeline import TIMELINE_ADAPTERS
from tests.test_pipeline_health import _provision_every_table, warehouse  # noqa: F401
from tests.test_timeline_priority_automation import (
    _CONTINUE_WRAPPER,
    _FOLLOW_UP_WRAPPER,
    _delivery,
    _follow_up,
    _footer,
    _insert_turns,
    _run_agent_adapters,
    spoofed_deliveries,
    two_emails,
)


def _frame(wh, device, captured_at, app, summary, *, state="active", window_title=""):
    wh._command(
        "INSERT INTO @screen_timelapse_screenshots (device, captured_at, display_index) VALUES (%s, %s, 0)",
        (device, captured_at),
    )
    wh._command(
        "INSERT INTO @screen_timelapse_descriptions "
        "(device, captured_at, display_index, prompt_version, status, screen_state, app, window_title, "
        "summary, created_at) VALUES (%s, %s, 0, 'v1', 'completed', %s, %s, %s, %s, %s)",
        (device, captured_at, state, app, window_title, summary, captured_at),
    )


def _event(wh, adapter, occurred_at, priority="self"):
    wh._command(
        "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, priority) "
        "VALUES (%s, %s, 'x', 'k', %s, 'x', %s::timeline.timeline_priority)".replace(
            "timeline.timeline_priority", wh.physical_schema_name("timeline") + ".timeline_priority"
        ),
        (adapter, f"{adapter}-{occurred_at.isoformat()}", occurred_at, priority),
    )


def test_audited_adapters_are_registered():
    names = {adapter.name for adapter in TIMELINE_ADAPTERS}
    assert set(AUDITED_ADAPTERS) <= names


def test_audit_records_follow_through_and_screen_coverage_per_channel(warehouse):  # noqa: F811
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t = now - timedelta(hours=SETTLE_HOURS + 24)

    # Email: a composed reply that was sent five minutes later, and a frame
    # showing a finished send that never reached the timeline.
    _frame(warehouse, "laptop", t, "Superhuman", "Zach is composing a reply about the fictional invoice.")
    _event(warehouse, "gmail_email", t + timedelta(minutes=5))
    _frame(warehouse, "laptop", t + timedelta(hours=2), "Superhuman", "Zach has just sent a reply to the fictional vendor.")
    # A draft abandoned: no send follows. A non-self event does not count.
    _frame(warehouse, "laptop", t + timedelta(hours=4), "Superhuman", "Zach is drafting an email he never sends.")
    _event(warehouse, "gmail_email", t + timedelta(hours=4, minutes=1), priority="direct")
    # Not Zach's act, and not a messaging app: both ignored.
    _frame(warehouse, "laptop", t + timedelta(hours=5), "Superhuman", "An email from a fictional sender is open.")
    _frame(warehouse, "laptop", t + timedelta(hours=6), "Google Chrome", "Zach is composing a document.")
    # A self send with no screen in use around it.
    _event(warehouse, "gmail_email", t + timedelta(hours=10))

    # Slack: every on-screen post goes nowhere -> failing.
    for minutes in (0, 60, 120):
        _frame(warehouse, "laptop", t + timedelta(hours=12, minutes=minutes), "Slack",
               "Zach posted a message in a fictional channel.")

    # Phone messages: a send from Google Messages may land on either adapter.
    _frame(warehouse, "phone", t + timedelta(hours=14), "Google Messages", "Zach sent a text to a fictional friend.")
    _event(warehouse, "apple_message", t + timedelta(hours=14, minutes=-2))
    # A locked frame is not a witness.
    _frame(warehouse, "phone", t + timedelta(hours=15), "Google Messages", "Zach sent a text.", state="locked")

    # Outside the settled window: too recent, and older than the window.
    _frame(warehouse, "laptop", now - timedelta(minutes=30), "Slack", "Zach posted a message.")
    _frame(warehouse, "laptop", now - timedelta(days=9), "Slack", "Zach posted a message.")

    rows = run_screen_self_audit(warehouse, now=now)
    assert rows is not None
    assert run_screen_self_audit(warehouse, now=now + timedelta(hours=1)) is None, "one run per day"

    view = {
        row["channel"]: row
        for row in warehouse._query_dicts("SELECT * FROM @marts_screen_self_audit WHERE is_latest")
    }
    assert set(view) == {"agent_email", "email", "slack", "phone_messages", "whatsapp"}
    email = view["email"]
    assert (email["sent_frames"], email["sent_frames_matched"]) == (1, 0)
    assert (email["draft_frames"], email["draft_frames_matched"]) == (2, 1)
    assert (email["self_events"], email["self_events_with_screen"]) == (2, 1)
    assert float(email["follow_through"]) == pytest.approx(1 / 3, abs=1e-4)
    assert float(email["screen_coverage"]) == pytest.approx(0.5)
    assert email["status"] == "attention"
    assert email["adapters"] == ["agent_session_turn", "gmail_email"]

    slack = view["slack"]
    assert (slack["sent_frames"], slack["sent_frames_matched"]) == (3, 0)
    assert slack["status"] == "failing"

    phone = view["phone_messages"]
    assert (phone["sent_frames"], phone["sent_frames_matched"]) == (1, 1)
    assert phone["status"] == "ok"
    assert phone["adapters"] == ["android_message", "apple_message"]

    assert view["whatsapp"]["status"] == "unknown", "no evidence either way is not green"
    assert view["agent_email"]["status"] == "unknown"

    # A run that stops arriving reads unknown, not yesterday's verdict.
    warehouse._command("UPDATE @screen_self_audit SET measured_at = measured_at - interval '3 days'")
    statuses = {
        row["status"]
        for row in warehouse._query_dicts("SELECT status FROM @marts_screen_self_audit WHERE is_latest")
    }
    assert statuses == {"unknown"}


def test_mail_to_his_agents_matches_the_turn_that_delivered_it(warehouse):  # noqa: F811
    """Zach writes to his agents from a mailbox PDW does not sync; the email
    reaches PDW as the agent turn that delivered it, which is `self` and
    flagged `zach_email` (timeline). A send frame matches that turn; another
    self agent turn at the same moment is not an email send."""
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t = now - timedelta(hours=SETTLE_HOURS + 24)

    def turn(occurred_at, event_id, metadata):
        warehouse._command(
            "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, "
            "priority, metadata) VALUES ('agent_session_turn', %s, 'x', 'k', %s, 'x', 'self', %s::jsonb)",
            (event_id, occurred_at, metadata),
        )

    _frame(warehouse, "phone", t, "Superhuman",
           "Superhuman shows an email thread with zrl-bot@hackclub.com. Zach has just sent a reply.")
    turn(t + timedelta(minutes=1), "delivered", '{"zach_email": true}')
    _frame(warehouse, "phone", t + timedelta(hours=2), "Superhuman",
           "Zach has just sent a reply to zrl-bot's fictional summary.")
    turn(t + timedelta(hours=2, minutes=1), "typed", '{"role": "user"}')
    # He mails his agents many times a day: a delivered email near a send to
    # a person is not that send.
    _frame(warehouse, "phone", t + timedelta(hours=4), "Superhuman",
           "Zach has just sent a reply to a fictional vendor.")
    turn(t + timedelta(hours=4, minutes=1), "nearby", '{"zach_email": true}')

    run_screen_self_audit(warehouse, now=now)
    [email] = warehouse._query_dicts(
        "SELECT * FROM @marts_screen_self_audit WHERE is_latest AND channel = 'email'"
    )
    assert (email["sent_frames"], email["sent_frames_matched"]) == (3, 1)
    assert (email["self_events"], email["self_events_with_screen"]) == (2, 2)


def test_sent_recall_widens_its_window_until_it_holds_enough_sends(warehouse):  # noqa: F811
    """Synced email sends on screen run at one or two a week, so a seven-day
    sent_recall rests on one frame. The recall window doubles up to four
    weeks until it holds RECALL_MIN_SENT_FRAMES sends, and the run records
    which window it used and its counts."""
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    now = datetime.now(tz=UTC).replace(microsecond=0)
    end = now - timedelta(hours=SETTLE_HOURS)
    # One send in the last week; four more in the week before; one more in week four.
    for n, days in enumerate((1, 8, 9, 10, 11, 25)):
        at = end - timedelta(days=days)
        _frame(warehouse, "laptop", at, "Superhuman", f"Zach has just sent reply {n} to a fictional vendor.")
        if n != 2:
            _event(warehouse, "gmail_email", at + timedelta(minutes=2))

    run_screen_self_audit(warehouse, now=now)
    rows = {
        row["channel"]: row
        for row in warehouse._query_dicts("SELECT * FROM @marts_screen_self_audit WHERE is_latest")
    }
    email = rows["email"]
    assert (email["sent_frames"], email["sent_frames_matched"]) == (1, 1)
    assert email["recall_window_days"] == 14
    assert (email["recall_sent_frames"], email["recall_sent_frames_matched"]) == (5, 4)
    assert float(email["sent_recall"]) == pytest.approx(0.8)
    # A channel that never reaches the floor reports the widest window it read.
    assert rows["slack"]["recall_window_days"] == RECALL_MAX_WINDOW_DAYS
    assert rows["slack"]["recall_sent_frames"] == 0
    assert rows["slack"]["sent_recall"] is None


def test_a_run_from_before_the_recall_window_reads_its_own_window(warehouse):  # noqa: F811
    """A run written before the recall window existed has recall_window_days
    = 0 (the column default the ensure path adds); the mart reads its
    sent_recall over its own seven-day window and counts."""
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    end = datetime.now(tz=UTC).replace(microsecond=0) - timedelta(hours=SETTLE_HOURS)
    warehouse._command(
        "INSERT INTO @screen_self_audit (measured_at, channel, adapters, window_start_at, window_end_at, "
        "sent_frames, sent_frames_matched) VALUES (%s, 'email', 'gmail_email', %s, %s, 4, 3)",
        (end, end - timedelta(days=7), end),
    )
    [email] = warehouse._query_dicts("SELECT * FROM @marts_screen_self_audit WHERE channel = 'email'")
    assert email["recall_window_days"] == 7
    assert (email["recall_sent_frames"], email["recall_sent_frames_matched"]) == (4, 3)
    assert float(email["sent_recall"]) == pytest.approx(0.75)


def test_a_frame_showing_an_earlier_reply_matches_its_thread(warehouse):  # noqa: F811
    """A frame can show a reply Zach sent an hour before, as he reads the
    thread again; the window title is the subject. A self event of the same
    channel carrying that subject in the day before is the send it shows.
    A subject he did not send to, or a send a day too old, is not."""
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t = now - timedelta(hours=SETTLE_HOURS + 30)

    def sent(adapter, occurred_at, title, event_id):
        warehouse._command(
            "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, "
            "priority, title) VALUES (%s, %s, 'x', 'k', %s, 'x', 'self', %s)",
            (adapter, event_id, occurred_at, title),
        )

    sent("gmail_email", t - timedelta(hours=1), "Re: Fictional Students", "e-1")
    _frame(warehouse, "phone", t, "Superhuman", "Zach's reply suggests a fictional fee.",
           window_title="Fictional Students")
    sent("gmail_email", t - timedelta(hours=30), "Re: Old fictional thread", "e-2")
    _frame(warehouse, "phone", t + timedelta(hours=1), "Superhuman", "Zach's reply says it was mailed.",
           window_title="Old fictional thread")
    _frame(warehouse, "phone", t + timedelta(hours=2), "Superhuman", "Zach's reply says thanks.",
           window_title="Unsent fictional thread")

    run_screen_self_audit(warehouse, now=now)
    [email] = warehouse._query_dicts(
        "SELECT * FROM @marts_screen_self_audit WHERE is_latest AND channel = 'email'"
    )
    assert (email["sent_frames"], email["sent_frames_matched"]) == (3, 1)


def test_the_collector_records_a_run(warehouse):  # noqa: F811
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    PipelineHealthCollector(warehouse).run()
    rows = warehouse._query_dicts("SELECT channel FROM @screen_self_audit ORDER BY channel")
    assert [row["channel"] for row in rows] == ["agent_email", "email", "phone_messages", "slack", "whatsapp"]


def _agent_email_audit(wh, now):
    run_screen_self_audit(wh, now=now, force=True)
    [row] = wh._query_dicts(
        "SELECT status, delivered_emails, delivered_emails_missing, delivered_emails_duplicated, "
        "self_emails_unverified, sent_frames FROM @marts_screen_self_audit "
        "WHERE is_latest AND channel = 'agent_email'"
    )
    return row


def _audited_deliveries(wh):
    """Three emails from Zach, one of them delivered again, through the real adapters."""
    now = datetime.now(tz=UTC).replace(microsecond=0)
    start = now - timedelta(days=2)
    rows = [
        ("one", 1, _delivery("a1")),
        ("two", 2, _delivery("a2", opener=_FOLLOW_UP_WRAPPER)),
        ("three", 3, _delivery("a3", opener=_CONTINUE_WRAPPER)),
        ("three-again", 4, _delivery("a3")),
        # Not his: another sender, and a mailbox PDW syncs.
        ("someone", 5, _delivery("a4", sender="Alex Example <alex@example.test>", workflow="Example Email Task")),
        ("synced", 6, _delivery("a5", sender="Zach Latta <zach@hackclub.com>")),
    ]
    _insert_turns(wh, "claude_code_events", "claude_code", [
        (session, seq, text, {"occurred_at": start + timedelta(minutes=seq), "ingested_at": now})
        for session, seq, text in rows
    ])
    _run_agent_adapters(wh)
    return now, start


def _set_tier(wh, event_id, tier, flag, ids=()):
    wh._command(
        "UPDATE @timeline_events SET priority = %s::{0}.timeline_priority, "
        "metadata = metadata || jsonb_build_object('zach_email', %s::boolean, 'zach_email_ids', %s::jsonb) "
        "WHERE event_id = %s".format(wh.physical_schema_name("timeline")), (tier, flag, json.dumps(ids), event_id),
    )


def test_the_audit_flags_an_omitted_email_and_recovers_when_it_is_restored(warehouse):  # noqa: F811
    """No screenshot is involved: the deliveries themselves say what is missing."""
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    now, _ = _audited_deliveries(warehouse)
    healthy = {"status": "ok", "delivered_emails": 3, "delivered_emails_missing": 0,
               "delivered_emails_duplicated": 0, "self_emails_unverified": 0, "sent_frames": 0}
    assert _agent_email_audit(warehouse, now) == healthy

    _set_tier(warehouse, "claude_code|two|2", "background", False)
    assert _agent_email_audit(warehouse, now + timedelta(seconds=1)) == {
        **healthy, "status": "failing", "delivered_emails_missing": 1}

    # A row gone altogether is an omission too.
    warehouse._command("DELETE FROM @timeline_events WHERE event_id = 'claude_code|one|1'")
    assert _agent_email_audit(warehouse, now + timedelta(seconds=2)) == {
        **healthy, "status": "failing", "delivered_emails_missing": 2}

    # The adapter puts both back, and the next run is clean.
    warehouse._command("DELETE FROM @timeline_sync_state WHERE adapter = 'agent_session_turn'")
    _run_agent_adapters(warehouse)
    assert _agent_email_audit(warehouse, now + timedelta(seconds=3)) == healthy


def test_the_audit_flags_an_email_counted_twice_and_a_self_turn_nobody_delivered(warehouse):  # noqa: F811
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    now, _ = _audited_deliveries(warehouse)
    _set_tier(warehouse, "claude_code|three-again|4", "self", True, ["a3"])
    doubled = _agent_email_audit(warehouse, now)
    assert (doubled["status"], doubled["delivered_emails_missing"], doubled["delivered_emails_duplicated"]) == (
        "failing", 0, 1)

    _set_tier(warehouse, "claude_code|three-again|4", "background", False)
    _set_tier(warehouse, "claude_code|someone|5", "self", True, ["a4"])
    unverified = _agent_email_audit(warehouse, now + timedelta(seconds=1))
    assert (unverified["status"], unverified["self_emails_unverified"]) == ("attention", 1)


def test_the_audit_sees_an_email_in_a_wrapper_the_timeline_rule_does_not_know(warehouse):  # noqa: F811
    """The audit must not share the rule's blind spot: his address is vouched for
    by earlier deliveries, so a new wording is a miss, not silence."""
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    now, start = _audited_deliveries(warehouse)
    _insert_turns(warehouse, "claude_code_events", "claude_code", [
        ("reworded", 9, _delivery("a9", label="Here is a message for you:"),
         {"occurred_at": start + timedelta(hours=1), "ingested_at": now}),
    ])
    _run_agent_adapters(warehouse)
    row = _agent_email_audit(warehouse, now)
    assert (row["status"], row["delivered_emails"], row["delivered_emails_missing"]) == ("failing", 4, 1)


def _audit_of(warehouse, texts):
    """The verdict on these turns after the real adapters ran, two days into the window."""
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    now = datetime.now(tz=UTC).replace(microsecond=0)
    _insert_turns(warehouse, "claude_code_events", "claude_code", [
        (name, seq, text, {"occurred_at": now - timedelta(days=2) + timedelta(minutes=seq), "ingested_at": now})
        for seq, (name, text) in enumerate(texts.items(), 1)
    ])
    _run_agent_adapters(warehouse)
    return now, _agent_email_audit(warehouse, now)


@pytest.mark.parametrize("name", list(spoofed_deliveries()))
def test_the_audit_never_takes_someone_elses_email_for_his(warehouse, name):  # noqa: F811
    """Nothing in a stranger's email makes it Zach's, and a reply inside a run
    of his does not make the replier's later emails his."""
    spoofs = spoofed_deliveries()
    _, row = _audit_of(warehouse, {
        "his": _delivery("a1"), name: spoofs[name], "replier-again": spoofs["replier-again"]})
    assert row == {"status": "ok", "delivered_emails": 1, "delivered_emails_missing": 0,
                   "delivered_emails_duplicated": 0, "self_emails_unverified": 0, "sent_frames": 0}


@pytest.mark.parametrize("name", list(spoofed_deliveries()))
def test_the_audit_says_a_stranger_counted_as_him_is_unverified(warehouse, name):  # noqa: F811
    now, _ = _audit_of(warehouse, {"his": _delivery("a1"), **spoofed_deliveries()})
    seq = 2 + list(spoofed_deliveries()).index(name)
    _set_tier(warehouse, f"claude_code|{name}|{seq}", "self", True, ["f0ff"])
    row = _agent_email_audit(warehouse, now + timedelta(seconds=1))
    assert (row["status"], row["delivered_emails"], row["self_emails_unverified"]) == ("attention", 1, 1)


def test_the_audit_sees_a_buried_email_that_quotes_an_older_footer(warehouse):  # noqa: F811
    texts = {
        "older": _delivery("a1"),
        "mentions": _delivery("a2", body="See Gmail message a1 in thread 1d2e3f please."),
        "pastes": _follow_up("a3", body="You wrote:\n" + _footer("a1") + "\n\nWhy?"),
    }
    now, row = _audit_of(warehouse, texts)
    assert (row["status"], row["delivered_emails"], row["delivered_emails_missing"]) == ("ok", 3, 0)
    _set_tier(warehouse, "claude_code|mentions|2", "background", False)
    row = _agent_email_audit(warehouse, now + timedelta(seconds=1))
    assert (row["status"], row["delivered_emails_missing"]) == ("failing", 1)


def test_the_audit_checks_both_emails_of_one_turn(warehouse):  # noqa: F811
    now, row = _audit_of(warehouse, {"both": two_emails("a1", "a2")})
    assert (row["status"], row["delivered_emails"], row["delivered_emails_missing"]) == ("ok", 2, 0)
    _set_tier(warehouse, "claude_code|both|1", "self", True, ["a1"])
    row = _agent_email_audit(warehouse, now + timedelta(seconds=1))
    assert (row["status"], row["delivered_emails_missing"]) == ("failing", 1)
    _set_tier(warehouse, "claude_code|both|1", "background", False)
    row = _agent_email_audit(warehouse, now + timedelta(seconds=2))
    assert (row["status"], row["delivered_emails_missing"]) == ("failing", 2)


def test_slack_cannot_read_ok_while_a_chats_start_is_overdue(warehouse):  # noqa: F811
    _provision_every_table(warehouse)
    warehouse.ensure_timeline_tables()
    warehouse.ensure_pipeline_health_tables()
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t = now - timedelta(hours=SETTLE_HOURS + 24)
    _frame(warehouse, "laptop", t, "Slack", "Zach posted a message in a fictional channel.")
    _event(warehouse, "slack_message", t + timedelta(minutes=1))
    run_screen_self_audit(warehouse, now=now)

    def slack():
        return warehouse._query(
            "SELECT status, slack_history_starts_overdue FROM @marts_screen_self_audit"
            " WHERE is_latest AND channel = 'slack'"
        )[0]

    assert slack() == ("ok", 0)

    warehouse._command(
        "INSERT INTO @slack_conversations (account, team_id, conversation_id, conversation_type)"
        " VALUES ('zrl', 'T1', 'G_CUT', 'mpim')", ()
    )
    warehouse._command(
        "INSERT INTO @slack_conversation_stats (account, team_id, conversation_id, message_count)"
        " VALUES ('zrl', 'T1', 'G_CUT', 3)", ()
    )
    warehouse.mark_slack_history_start_pending(account="zrl", team_id="T1", at=now - timedelta(days=2))
    assert slack() == ("ok", 0), "not overdue yet"
    warehouse._command("UPDATE @slack_sync_state SET history_start_pending_at = now() - interval '4 days'", ())
    assert slack() == ("attention", 1)


def test_the_audit_view_is_built_before_slack_state_has_the_new_columns(warehouse):  # noqa: F811
    """Right after a deploy the health collector may run before the first Slack run."""
    _provision_every_table(warehouse)
    warehouse._command("DROP VIEW @marts_screen_self_audit, @marts_ops_slack_conversation_health", ())
    warehouse._command("ALTER TABLE @slack_sync_state DROP COLUMN history_start_pending_at", ())

    fresh = PostgresWarehouse(os.environ["POSTGRES_DATABASE_URL"], schema=warehouse._schema, initialize=False)
    try:
        fresh.ensure_pipeline_health_tables()
        assert fresh._query("SELECT count(*) FROM @marts_screen_self_audit") == [(0,)]
    finally:
        fresh.close()
