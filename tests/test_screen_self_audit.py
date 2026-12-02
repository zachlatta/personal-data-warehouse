"""The screenshot-vs-self audit: frames that show Zach acting against his `self` tier."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from personal_data_warehouse.pipeline_health import PipelineHealthCollector
from personal_data_warehouse.screen_self_audit import (
    AUDITED_ADAPTERS,
    RECALL_MAX_WINDOW_DAYS,
    SETTLE_HOURS,
    run_screen_self_audit,
)
from personal_data_warehouse.timeline import TIMELINE_ADAPTERS
from tests.test_pipeline_health import _provision_every_table, warehouse  # noqa: F401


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
    assert set(view) == {"email", "slack", "phone_messages", "whatsapp"}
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
    assert [row["channel"] for row in rows] == ["email", "phone_messages", "slack", "whatsapp"]
