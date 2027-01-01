"""C11: a source's own SLA, detected by asking the source.

``marts_ops.pipeline_health`` says whether a pipeline RAN and WROTE. That is
not the same claim as "PDW holds what the source holds": a history cursor that
silently skips a change, a Drive changes feed capped behind a backlog, a
WhatsApp batch stuck between the linked device and the Drive inbox all leave
the pipeline green. The detector here compares the two ends directly.

Each collector that talks to a provider records what the provider says is its
newest item -- Gmail's newest message, a calendar's last modification, Drive's
newest modified file, the WhatsApp linked device's newest live message, the
Mac's own chat.db -- in ``ops.source_upstream_observations`` before it writes
what it fetched. ``marts_ops.source_upstream_health`` then asks, per
(pipeline, scope): has that item landed in ``base_*``? If not, how long has it
existed upstream? A newest item missing past the source's tolerance is
``late`` (``failing`` past six times it); a look that could not read all of the
source (``read_error``) is ``failing`` until one can; an observation older than the
collector's own cadence allows is ``unknown``, because a detector that stopped
looking is not evidence of health. On a laptop that shows no sign of being
awake it is ``away`` instead (``LAPTOP_DEVICES``), and on a dev box Intelligence
says it wiped, once everything it had is known to be here, ``ended``.

Comparing the newest item rather than a count keeps every check one indexed
lookup: the view runs live, on the ten-minute ``pipeline_health`` collection
and on every ``/pipelines`` load. What it cannot see is a hole behind a newest
item that landed, so a source with a second witness of the same days also
compares day by day over a bounded window (``UpstreamCheck.missing_days_sql``).
For container runs, Intelligence supplies a file inventory. Each finished
run's copies are also checked against the indexed session roll-up.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)

#: The logical id of the view every check below feeds.
SOURCE_UPSTREAM_HEALTH_VIEW = "marts_ops_source_upstream_health"

#: Past this multiple of the tolerance a missing newest item reads ``failing``.
FAILING_MULTIPLIER = 6

#: Timestamps are compared with this much slack: Gmail reports internalDate in
#: milliseconds and the base table keeps what the message row carried, so an
#: exact equality would read a landed message as missing.
LANDED_SLACK_SECONDS = 1

#: How far a calendar's top-level ``updated`` may run ahead of its newest
#: event's own ``updated`` and still be that event: Google stamps the calendar
#: after the event (1.01 s on 2026-11-12). The calendar sync uses the same
#: slack to decide when to ask Google which events are newer than PDW's.
CALENDAR_STAMP_SLACK = timedelta(seconds=10)


#: Hosts that sleep. A device uploader observes only while its host is awake,
#: so on a laptop a quiet hour is the lid closed, not a detector that stopped
#: looking: 2026-11-29, crobat's claude_code scope read ``unknown`` after 1.6 h
#: asleep against the one-hour window a server gets. Servers (mew-dev,
#: porygon) keep their own window, so their silence stays loud.
LAPTOP_DEVICES: tuple[str, ...] = ("crobat",)

#: How long a laptop scope may go unobserved: six hours, as argon has always had.
LAPTOP_OBSERVATION_INTERVAL = 6 * HOUR

#: Past its interval a laptop's scope reads ``away``: nothing is observed from
#: it, and the pipeline is judged on its other hosts. This is how long that may
#: last before the scope reads ``unknown`` again and colours the pipeline. It
#: sits above the longest real stretch in which every kind of evidence from the
#: laptop (screenshots, agent sessions, browsing) was quiet at once, measured
#: over seven months before it was set, and it is the same four days
#: screen_timelapse gives a silent device. Measure again before moving it.
LAPTOP_MAX_AWAY = timedelta(days=4)

#: ``away`` is only for a laptop that is not awake. Every uploader heartbeat and
#: screenshot after a scope's last look is a sign of life, and from the first
#: one the scope's own uploader has one run of its own schedule plus this long,
#: by the clock, to look again (``UpstreamCheck.laptop_grace``: 15 minutes for
#: agent sessions). Still silent after that, it is a fault and reads ``unknown``.
LAPTOP_WAKE_MARGIN = 10 * MINUTE

#: The one exception: most long sleeps contain a wake of a few minutes with the
#: lid closed, in which some uploader may run and another not. A wake that ended
#: inside the grace, and has been quiet for this long since, was one of those,
#: and the laptop is asleep again. Signs closer together than this are one wake.
#: An awake laptop cannot hide behind it: its uploaders run every 5 to 15
#: minutes and its screenshots every minute.
LAPTOP_WAKE_GAP = HOUR

#: How long an agent uploader has to send its first report once the host holds a
#: file to read: one scheduled run plus the same margin a woken laptop gets.
FIRST_REPORT_GRACE = 5 * MINUTE + LAPTOP_WAKE_MARGIN

#: How long a computer's first container copy may take, from its first container
#: output. A run copies its sessions out when a step ends and when it is removed,
#: so the first copy waits for the first step: minutes as a rule, a few hours for
#: a long one. This is over twice the longest wait measured before it was set.
#: Only the first copy: a later session of a long run may wait for days.
FIRST_CONTAINER_COPY_LIMIT = 6 * HOUR

#: How long after its run finished a container session may still have no copy. The
#: last copy is made as the container is removed, within a minute of the finish in
#: every run measured before this was set. The rest is for a slow removal, and a
#: host list read that failed.
CONTAINER_COPY_SETTLE = 15 * MINUTE

#: A burst dev box lives for hours and is then wiped, so its scope goes silent for
#: good. Silence alone never says so: the box is ``ended`` only on Intelligence's
#: own record (``@intelligence_devboxes``) that its disk was wiped, and only when
#: its last look came after its agents could still write. An idle box is wiped
#: after an hour without activity, so any look later than its last activity plus
#: this margin (Intelligence stamps activity every 30 s) saw everything. A box
#: stopped for any other reason was working until its teardown.
DEVBOX_ACTIVITY_MARGIN = MINUTE

#: How long Muse may go unobserved. Its uploader runs only while Muse's own VM
#: is awake, and it can sleep for a whole day: this allows one day and a margin.
#: Muse Code shares the name, not the VM: it is a CLI on Zach's own hosts and
#: keeps their interval.
MUSE_VM_OBSERVATION_INTERVAL = 26 * HOUR


def _seconds(value: timedelta) -> int:
    return int(value.total_seconds())


@dataclass(frozen=True)
class UpstreamCheck:
    """How one source's newest upstream item is matched against ``base_*``."""

    pipeline: str
    #: What one observation row's ``scope`` is (an account, a calendar).
    scope: str
    #: Where the observation comes from: the provider call that produced it.
    evidence: str
    #: SQL for the newest landed timestamp for observation ``o``. Must be an
    #: indexed or tiny lookup: the view is read live.
    pdw_newest_sql: str
    #: How long the source's newest item may exist upstream without having
    #: landed before it reads ``late``.
    tolerance: timedelta
    #: How old an observation may be before the detector itself is ``unknown``.
    observation_interval: timedelta
    #: How far PDW's newest may trail the source's newest stamp and still count
    #: as the same item: a source whose newest stamp is not an item's own
    #: field (a calendar's last modification) can stamp it a little later.
    landed_slack: timedelta = timedelta(seconds=LANDED_SLACK_SECONDS)
    #: Per-device observation intervals for an ``account/device`` scope, which
    #: override ``observation_interval`` for that device's scope.
    device_observation_intervals: tuple[tuple[str, timedelta], ...] = ()
    #: The collector watches one scope at a time (one signed-in account), so
    #: only the scope it observed last is checked. When the account changes, the
    #: old scope's row stays in ops but is no longer a detector gone blind; if
    #: the collector stops, the last scope is still the last, and ages out.
    single_scope: bool = False
    #: How often a device's uploader for this source runs. Read only for a
    #: scope on a laptop, to say how soon after waking it must have looked.
    uploader_interval: timedelta = 5 * MINUTE
    #: SQL for the days inside a bounded recent window that another witness of
    #: observation ``o``'s scope has and PDW does not, as the words to report,
    #: or NULL when there are none. Any such day reads ``failing``.
    missing_days_sql: str = "NULL::text"
    #: SQL for the missing days that are explained, as words, or NULL. They are
    #: named in ``status_reason`` and do not colour the status.
    explained_days_sql: str = "NULL::text"

    @property
    def laptop_grace(self) -> timedelta:
        return self.uploader_interval + LAPTOP_WAKE_MARGIN


def _agent_session_check(pipeline: str, *, observation_interval: timedelta = HOUR) -> UpstreamCheck:
    """A device's transcripts: the newest event time and its session, read by
    ``pdw ingest agent-sessions`` (or ``muse``) from the files themselves, and
    the newest event PDW holds for that session (``(session_id, seq)`` index)."""
    return UpstreamCheck(
        pipeline=pipeline,
        scope="account/device",
        evidence=(
            "the device's own transcripts: the newest event time (the field the ingest"
            " reads as occurred_at) and its session, every uploader run"
        ),
        pdw_newest_sql=f"""(SELECT max(e.occurred_at) FROM @{pipeline}_events e
            WHERE e.session_id = o.upstream_newest_id
              AND e.account = split_part(o.scope, '/', 1)
              AND e.device = substr(o.scope, length(split_part(o.scope, '/', 1)) + 2))""",
        # Uploaded every five minutes, then the agent-sessions Drive reader.
        tolerance=HOUR,
        observation_interval=observation_interval,
        device_observation_intervals=tuple(
            (device, max(observation_interval, LAPTOP_OBSERVATION_INTERVAL)) for device in LAPTOP_DEVICES
        ),
    )


#: How far back the private WHOOP feed is compared with the public one, day by
#: day. The same sixty days a database without a mark is searched for a hole.
WHOOP_DAYS_WINDOW = timedelta(days=60)

#: A day is compared once its cycle is this old: the feeds land minutes apart,
#: and the strap may hand over its heart rate hours late.
WHOOP_DAYS_SETTLE = timedelta(days=1)


def _whoop_private_missing_days_sql(*, unserved: bool) -> str:
    """Days the public WHOOP feed has and the private one does not, in words.

    A day (the UTC date a cycle or night starts on) counts only when the public
    feed has a scored cycle or night for it, so a day with the strap off is
    absent from both and is no gap. Naps are left out: the private feed never
    carried them all. ``unserved`` picks the missing days WHOOP was asked for
    again and had nothing for, or the rest.
    """
    window = (
        f"BETWEEN now() - make_interval(secs => {_seconds(WHOOP_DAYS_WINDOW)})"
        f" AND now() - make_interval(secs => {_seconds(WHOOP_DAYS_SETTLE)})"
    )
    day_start = "(expected.day::timestamp AT TIME ZONE 'UTC')"
    next_day = "((expected.day + 1)::timestamp AT TIME ZONE 'UTC')"
    return f"""(SELECT string_agg(kinds.kind || ' ' || kinds.days, '; ' ORDER BY kinds.kind) FROM (
            SELECT spans.kind, string_agg(
                       CASE WHEN spans.first_day = spans.last_day THEN spans.first_day::text
                            ELSE spans.first_day || ' to ' || spans.last_day END,
                       ', ' ORDER BY spans.first_day) AS days
            FROM (
                SELECT gap.kind, min(gap.day) AS first_day, max(gap.day) AS last_day
                FROM (
                    SELECT expected.kind, expected.day,
                           expected.day - (row_number() OVER (
                               PARTITION BY expected.kind ORDER BY expected.day))::int AS span
                    FROM (
                        SELECT k.kind, (c.start_at AT TIME ZONE 'UTC')::date AS day
                        FROM @whoop_cycles c CROSS JOIN (VALUES ('cycles'), ('heart_rate')) AS k(kind)
                        WHERE c.account = o.scope AND c.score_state = 'SCORED' AND c.start_at {window}
                        UNION
                        SELECT 'sleeps', (s.start_at AT TIME ZONE 'UTC')::date
                        FROM @whoop_sleeps s
                        WHERE s.account = o.scope AND s.score_state = 'SCORED' AND s.nap = 0
                          AND s.start_at {window}
                    ) expected
                    WHERE NOT CASE expected.kind
                        WHEN 'cycles' THEN EXISTS (
                            SELECT 1 FROM @whoop_private_cycles p WHERE p.account = o.scope
                              AND p.start_at >= {day_start} AND p.start_at < {next_day})
                        WHEN 'sleeps' THEN EXISTS (
                            SELECT 1 FROM @whoop_private_sleeps p WHERE p.account = o.scope AND p.is_nap = 0
                              AND p.start_at >= {day_start} AND p.start_at < {next_day})
                        ELSE EXISTS (
                            SELECT 1 FROM @whoop_private_heart_rate_samples p WHERE p.account = o.scope
                              AND p.sample_at >= {day_start} AND p.sample_at < {next_day})
                        END
                      AND {"" if unserved else "NOT "}EXISTS (
                        SELECT 1 FROM @whoop_private_unserved_days u
                        WHERE u.account = o.scope AND u.kind = expected.kind AND u.day = expected.day)
                ) gap
                GROUP BY gap.kind, gap.span
            ) spans
            GROUP BY spans.kind
        ) kinds)"""


SOURCE_UPSTREAM_CHECKS: tuple[UpstreamCheck, ...] = (
    UpstreamCheck(
        pipeline="gmail",
        scope="mailbox address",
        evidence=(
            "users.messages.list(maxResults=1) + messages.get(format=minimal): the id and"
            " internalDate of the newest message Gmail lists, every reconcile pass (10 min)"
        ),
        pdw_newest_sql="""GREATEST(
            (SELECT max(m.internal_date) FROM @gmail_messages m WHERE m.account = o.scope),
            (SELECT m.internal_date FROM @gmail_messages m
             WHERE m.account = o.scope AND m.message_id = o.upstream_newest_id))""",
        # The loop polls history every 15 s and reconciles every 10 min.
        tolerance=15 * MINUTE,
        observation_interval=HOUR,
    ),
    UpstreamCheck(
        pipeline="google_calendar",
        scope="account/calendar_id",
        evidence=(
            "events.list(showDeleted=true) top-level `updated`: the calendar's own"
            " last-modification time, every run (5 min); when it is ahead of PDW,"
            " the newest event events.list(updatedMin=PDW's newest) lists, asked"
            " without the sync token"
        ),
        pdw_newest_sql="""(SELECT max(e.updated_at) FROM @calendar_events e
            WHERE e.account = split_part(o.scope, '/', 1)
              AND e.calendar_id = substr(o.scope, length(split_part(o.scope, '/', 1)) + 2))""",
        tolerance=30 * MINUTE,
        observation_interval=HOUR,
        # Google stamps the calendar's `updated` after the event's own: on
        # 2026-11-12 the calendar read 1.01 s past its newest event, so the
        # shared one-second slack read a fully landed calendar as missing it.
        # The stamp also moves with no event changing at all (2026-11-27..29),
        # so when it runs ahead the sync asks events.list(updatedMin=...) and
        # records the newest event that listing shows instead
        # (CalendarSyncRunner._observe_newest).
        landed_slack=CALENDAR_STAMP_SLACK,
    ),
    UpstreamCheck(
        pipeline="google_drive",
        scope="account",
        evidence=(
            "files.list(orderBy='modifiedTime desc', pageSize=1) over the files the sync"
            " crawls: the newest modified file Drive has, every run (30 min)"
        ),
        # The partial index covers live, unexcluded files; the newest upstream
        # file may be one the sync keeps as excluded, so it is also looked up
        # by its primary key.
        pdw_newest_sql="""GREATEST(
            (SELECT max(f.modified_time) FROM @google_drive_files f
             WHERE f.account = o.scope AND f.trashed = 0 AND f.is_excluded = 0),
            (SELECT f.modified_time FROM @google_drive_files f
             WHERE f.account = o.scope AND f.file_id = o.upstream_newest_id))""",
        # Each run takes a capped slice of the changes feed, so a burst can
        # legitimately need a few half-hourly runs.
        tolerance=2 * HOUR,
        observation_interval=4 * HOUR,
    ),
    UpstreamCheck(
        pipeline="whatsapp",
        scope="account",
        evidence=(
            "the linked-device client's newest live message (MessageEv timestamp), recorded"
            " while connected; it lands via the Drive inbox and the Dagster reader"
        ),
        pdw_newest_sql="""(SELECT max(w.message_at) FROM @whatsapp_messages w
            WHERE w.account = o.scope)""",
        tolerance=HOUR,
        # The client runs in three-hour windows with a relaunch between them.
        observation_interval=4 * HOUR,
    ),
    UpstreamCheck(
        pipeline="google_contacts",
        scope="account",
        evidence=(
            "connections.list(personFields=metadata), every page: the newest CONTACT-source"
            " updateTime, every run (hourly)"
        ),
        pdw_newest_sql="""(SELECT max(c.source_updated_at) FROM @contact_cards c
            WHERE c.source = 'google_people' AND c.account = o.scope)""",
        tolerance=3 * HOUR,
        observation_interval=4 * HOUR,
    ),
    UpstreamCheck(
        pipeline="comma",
        scope="account/dongle_id",
        evidence="routes_segments over the retained window: the newest route's start, every poll (15 min)",
        pdw_newest_sql="""(SELECT max(r.start_at) FROM @comma_routes r
            WHERE r.account = split_part(o.scope, '/', 1)
              AND r.dongle_id = substr(o.scope, length(split_part(o.scope, '/', 1)) + 2))""",
        tolerance=HOUR,
        observation_interval=HOUR,
    ),
    UpstreamCheck(
        pipeline="whoop",
        scope="account",
        evidence="GET /v2/cycle?limit=1 with no window: the newest cycle's start, every run (5 min)",
        pdw_newest_sql="""(SELECT max(c.start_at) FROM @whoop_cycles c WHERE c.account = o.scope)""",
        tolerance=HOUR,
        observation_interval=HOUR,
    ),
    UpstreamCheck(
        pipeline="whoop_private",
        scope="account",
        evidence="cycles/details over the last three days: the newest cycle's start, every run (15 min)",
        pdw_newest_sql="""(SELECT max(c.start_at) FROM @whoop_private_cycles c WHERE c.account = o.scope)""",
        tolerance=2 * HOUR,
        observation_interval=2 * HOUR,
        missing_days_sql=(
            "'days the public WHOOP feed has and base_whoop_private does not: ' || "
            + _whoop_private_missing_days_sql(unserved=False)
        ),
        explained_days_sql=(
            "'WHOOP served nothing for these when asked again (ops.whoop_private_unserved_days): ' || "
            + _whoop_private_missing_days_sql(unserved=True)
        ),
    ),
    UpstreamCheck(
        pipeline="github",
        scope="account/credential",
        evidence="/users/<login>/events page 1 (newest first): the newest event, every run (15 min)",
        pdw_newest_sql="""(SELECT max(e.created_at) FROM @github_events e
            WHERE e.account = split_part(o.scope, '/', 1))""",
        tolerance=HOUR,
        observation_interval=HOUR,
    ),
    UpstreamCheck(
        pipeline="intelligence",
        scope="account",
        evidence=(
            "newest bot_turns.created_at from Intelligence /api/sql, recorded every sync run (5 min)"
        ),
        pdw_newest_sql="""(SELECT max(t.created_at) FROM @intelligence_bot_turns t
            WHERE t.account = o.scope)""",
        tolerance=30 * MINUTE,
        observation_interval=HOUR,
    ),
    UpstreamCheck(
        pipeline="chatgpt",
        scope="account",
        evidence=(
            "/backend-api/conversations?order=updated: the first conversation's update_time,"
            " every poll (5 min)"
        ),
        # The poller stores each conversation's listed update_time only after
        # its events are written, so this is what has landed.
        pdw_newest_sql="""(SELECT to_timestamp(max(c.update_time)) FROM @chatgpt_conversation_sync c
            WHERE c.account = o.scope)""",
        # A rate-limited poll stops and resumes on the next tick.
        tolerance=2 * HOUR,
        observation_interval=HOUR,
    ),
    UpstreamCheck(
        pipeline="claude_duet", scope="organization",
        evidence="Newest Duet channel, task, linked work or standalone session activity every five minutes",
        pdw_newest_sql="""(SELECT max(activity) FROM (
            SELECT last_event_at AS activity FROM @claude_duet_channels
            WHERE org_id = o.scope AND channel_id = o.upstream_newest_id
            UNION ALL
            SELECT last_event_at FROM @claude_duet_sessions
            WHERE org_id = o.scope AND session_id = o.upstream_newest_id
            UNION ALL
            SELECT updated_at FROM @claude_duet_tasks
            WHERE org_id = o.scope AND channel_id = split_part(o.upstream_newest_id, '/', 1)
              AND task_id = split_part(o.upstream_newest_id, '/', 2)
        ) landed)""",
        tolerance=HOUR, observation_interval=HOUR,
    ),
    UpstreamCheck(
        pipeline="claude_desktop",
        scope="account",
        evidence=(
            "claude.ai chat_conversations (newest-updated first): the first conversation's"
            " updated_at, every poll (5 min)"
        ),
        # The conversation header row (seq 0) carries the updated_at of the
        # version that landed; one indexed lookup by the newest conversation.
        pdw_newest_sql="""(SELECT max(NULLIF(e.raw_json::jsonb ->> 'updated_at', '')::timestamptz)
            FROM @claude_desktop_events e
            WHERE e.session_id = o.upstream_newest_id AND e.seq = 0
              AND e.event_type = 'conversation' AND e.account = o.scope)""",
        # Uploaded to the Drive inbox, then the agent-sessions reader.
        tolerance=2 * HOUR,
        observation_interval=HOUR,
        # The poller reads the newest pushed session and asks claude.ai whose it
        # is; the credential row's own label can name a different account.
        single_scope=True,
    ),
    UpstreamCheck(
        pipeline="alice_voice_recordings",
        scope="account",
        evidence="/api/v2/recordings, whole listing: the newest created_at, every daily poll",
        pdw_newest_sql="""(SELECT max(r.recorded_at) FROM @alice_voice_recordings r
            WHERE r.account = o.scope)""",
        # A daily poll, then the Drive ingest.
        tolerance=48 * HOUR,
        observation_interval=36 * HOUR,
    ),
    _agent_session_check("claude_code"),
    _agent_session_check("codex"),
    _agent_session_check("openclaw"),
    # pi and argon run on Macs that can sleep; the observation still comes
    # from every uploader run, idle tool or not.
    _agent_session_check("pi", observation_interval=6 * HOUR),
    _agent_session_check("muse_code", observation_interval=6 * HOUR),
    _agent_session_check("argon", observation_interval=6 * HOUR),
    _agent_session_check("muse", observation_interval=MUSE_VM_OBSERVATION_INTERVAL),
    UpstreamCheck(
        pipeline="apple_contacts",
        scope="account",
        evidence="the Mac's AddressBook: the newest card modification, every uploader run",
        pdw_newest_sql="""(SELECT max(c.source_updated_at) FROM @apple_contact_cards c
            WHERE c.source = 'apple_contacts' AND c.account = o.scope)""",
        tolerance=HOUR,
        observation_interval=2 * HOUR,
    ),
    UpstreamCheck(
        pipeline="apple_notes",
        scope="account",
        evidence=(
            "the Mac's NoteStore: the newest note modification, every uploader run (what"
            " iCloud delivered to the Mac; iCloud's own delivery is beyond any device)"
        ),
        pdw_newest_sql="""(SELECT max(n.modified_at) FROM @apple_notes n WHERE n.account = o.scope)""",
        tolerance=HOUR,
        observation_interval=2 * HOUR,
    ),
    UpstreamCheck(
        pipeline="browser_history",
        scope="account/device",
        evidence="the Mac's History databases: the newest visit across profiles, every uploader run",
        pdw_newest_sql="""(SELECT max(v.visited_at) FROM @browser_history_visits v
            WHERE v.account = split_part(o.scope, '/', 1)
              AND v.device = substr(o.scope, length(split_part(o.scope, '/', 1)) + 2))""",
        tolerance=HOUR,
        observation_interval=2 * HOUR,
        uploader_interval=15 * MINUTE,
    ),
    UpstreamCheck(
        pipeline="x",
        scope="account",
        evidence=(
            "x.com's own UserTweetsAndReplies timeline: the newest post Zach wrote on its"
            " first page, read with the browser's session every uploader run"
        ),
        # The exact post by its id: present means it landed, and then the
        # observation's own time stands in for PDW's.
        pdw_newest_sql="""(SELECT o.upstream_newest_at FROM @x_posts p
            WHERE p.account = o.scope AND p.post_id = o.upstream_newest_id LIMIT 1)""",
        # Uploaded every 30 minutes, then the Drive reader.
        tolerance=2 * HOUR,
        observation_interval=4 * HOUR,
        uploader_interval=30 * MINUTE,
    ),
    UpstreamCheck(
        pipeline="android_photos",
        scope="account",
        evidence=(
            "MediaStore on the phone: the newest gallery file by date_added and its relative"
            " path, every uploader run on Wi-Fi"
        ),
        # The exact file by its native id: present means it landed, and then the
        # observation's own time stands in for PDW's.
        pdw_newest_sql="""(SELECT o.upstream_newest_at FROM @android_photos_files f
            WHERE f.source = 'android_photos' AND f.account = o.scope
              AND f.source_native_id = o.upstream_newest_id LIMIT 1)""",
        # Uploads are Wi-Fi only and MediaStore is not read off Wi-Fi, so a day
        # away from Wi-Fi is not a fault.
        tolerance=24 * HOUR,
        observation_interval=3 * 24 * HOUR,
    ),
    UpstreamCheck(
        pipeline="mac_screenshots",
        scope="account/device",
        evidence=(
            "the screenshot folders on each Mac: the newest file the app has not refused,"
            " and its path, every uploader run"
        ),
        # The exact file by its native id (device and path): present means it
        # landed, and then the observation's own time stands in for PDW's.
        pdw_newest_sql="""(SELECT o.upstream_newest_at FROM @mac_screenshots_files f
            WHERE f.source = 'mac_screenshots' AND f.account = split_part(o.scope, '/', 1)
              AND f.source_native_id = o.upstream_newest_id LIMIT 1)""",
        tolerance=HOUR,
        observation_interval=2 * HOUR,
    ),
    UpstreamCheck(
        pipeline="android_messages",
        scope="account/device",
        evidence="bugle_db on the phone: the newest received_timestamp, every uploader run",
        pdw_newest_sql="""(SELECT max(m.message_at) FROM @android_messages m
            WHERE m.account = split_part(o.scope, '/', 1)
              AND m.device = substr(o.scope, length(split_part(o.scope, '/', 1)) + 2))""",
        tolerance=HOUR,
        observation_interval=2 * HOUR,
    ),
    UpstreamCheck(
        pipeline="android_screen_time",
        scope="account/device",
        evidence="UsageStatsManager on the phone: the newest usage event, every uploader run",
        pdw_newest_sql="""(SELECT max(e.event_at) FROM @android_screen_time_events e
            WHERE e.device = substr(o.scope, length(split_part(o.scope, '/', 1)) + 2)
              AND e.account = split_part(o.scope, '/', 1))""",
        tolerance=HOUR,
        observation_interval=2 * HOUR,
    ),
    UpstreamCheck(
        pipeline="openwhoop",
        scope="account/device",
        evidence=(
            "open_whoop.db on the phone: the newest hr_samples timestampMs, every uploader"
            " run (5 min). The app writes samples only while the strap is connected, so a"
            " newest sample PDW lacks is the strap recording and PDW not receiving it"
        ),
        pdw_newest_sql="""(SELECT max(s.sample_at) FROM @openwhoop_hr_samples s
            WHERE s.account = split_part(o.scope, '/', 1)
              AND s.device = substr(o.scope, length(split_part(o.scope, '/', 1)) + 2))""",
        # Uploaded every five minutes, then the Drive reader (60 s sensor).
        # Late at 20 min; failing at 6x, two hours without the strap's samples
        # landing.
        tolerance=20 * MINUTE,
        observation_interval=2 * HOUR,
    ),
    UpstreamCheck(
        pipeline="apple_messages",
        scope="account",
        evidence=(
            "the Mac uploader's own chat.db: the newest message date in the snapshot it just"
            " read, posted to /ingest/source-observation every run (5 min)"
        ),
        pdw_newest_sql="""(SELECT max(a.message_at) FROM @apple_messages a
            WHERE a.account = o.scope AND a.is_deleted = 0)""",
        # Upload, Drive inbox, then the Dagster reader.
        tolerance=HOUR,
        observation_interval=2 * HOUR,
    ),
)

#: The base tables the view reads; it is created only once all of them exist.
SOURCE_UPSTREAM_INPUT_TABLES: tuple[str, ...] = (
    "source_upstream_observations",
    "gmail_messages",
    "calendar_events",
    "google_drive_files",
    "whatsapp_messages",
    "apple_messages",
    "contact_cards",
    "comma_routes",
    "whoop_cycles",
    "whoop_sleeps",
    "whoop_private_cycles",
    "whoop_private_sleeps",
    "whoop_private_heart_rate_samples",
    "whoop_private_unserved_days",
    "github_events",
    "intelligence_bot_turns",
    "intelligence_run_agent_transcripts",
    "ai_conversation_session_rollups",
    "chatgpt_conversation_sync",
    "claude_desktop_events",
    "claude_duet_channels",
    "claude_duet_sessions",
    "claude_duet_tasks",
    "alice_voice_recordings",
    "claude_code_events",
    "codex_events",
    "openclaw_events",
    "pi_events",
    "muse_code_events",
    "argon_events",
    "muse_events",
    "apple_contact_cards",
    "apple_notes",
    "browser_history_visits",
    "x_posts",
    "android_photos_files",
    "mac_screenshots_files",
    "android_messages",
    "android_screen_time_events",
    "openwhoop_hr_samples",
    # Not compared with anything: signs that a laptop is awake, and which host
    # looks at a source whose scope names no device.
    "uploader_heartbeats",
    "uploader_heartbeat_history",
    "screen_timelapse_screenshots",
    # Not compared either: which device is a burst dev box, which hosts ran which
    # agent, whether each ended, and whether that host list is current.
    "intelligence_devboxes",
    "intelligence_hosts",
    "intelligence_sync_state",
)


def upstream_check(pipeline: str) -> UpstreamCheck:
    for check in SOURCE_UPSTREAM_CHECKS:
        if check.pipeline == pipeline:
            return check
    raise KeyError(pipeline)


def landed_slack_seconds_sql(pipeline_column: str) -> str:
    """Each check's landed slack, in seconds, for the pipeline in ``pipeline_column``."""
    arms = " ".join(
        f"WHEN '{check.pipeline}' THEN {_seconds(check.landed_slack)}"
        for check in SOURCE_UPSTREAM_CHECKS
        if check.landed_slack != timedelta(seconds=LANDED_SLACK_SECONDS)
    )
    if not arms:
        return str(LANDED_SLACK_SECONDS)
    return f"(CASE {pipeline_column} {arms} ELSE {LANDED_SLACK_SECONDS} END)"


def _observation_seconds_sql(check: UpstreamCheck) -> str:
    """The check's observation interval in seconds for observation ``o``."""
    default = _seconds(check.observation_interval)
    if not check.device_observation_intervals:
        return str(default)
    arms = " ".join(
        f"WHEN '{name}' THEN {_seconds(interval)}" for name, interval in check.device_observation_intervals
    )
    return f"(CASE {_SCOPE_DEVICE_SQL} {arms} ELSE {default} END)"


#: The device of an ``account/device`` scope, for observation ``o``.
_SCOPE_DEVICE_SQL = "substr(o.scope, length(split_part(o.scope, '/', 1)) + 2)"

_LAPTOPS_SQL = ", ".join(f"'{device}'" for device in LAPTOP_DEVICES)


def _laptop_sql(check: UpstreamCheck) -> str:
    """The laptop observation ``o`` is made on, or NULL when a host that never sleeps can make it.

    A scope that names no device (X, watched per account) belongs to the host
    whose uploader posts the pipeline's heartbeats, and to a laptop only if
    every host that did so lately is one.
    """
    if check.scope == "account/device":
        return f"(CASE WHEN {_SCOPE_DEVICE_SQL} IN ({_LAPTOPS_SQL}) THEN {_SCOPE_DEVICE_SQL} END)"
    return f"""(SELECT max(b.device) FROM @uploader_heartbeats b
            WHERE b.pipeline = '{check.pipeline}' AND b.ran_at > now() - interval '30 days'
            HAVING bool_and(b.device IN ({_LAPTOPS_SQL})))"""


def _utc_sql(at: str) -> str:
    return f"to_char({at} AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI \"UTC\"')"


def _expected_scopes_sql(epoch: str) -> str:
    """Independent witnesses: hosts that have never reported a tool, and container
    sessions that never reached their host, whether it reported or not."""
    copy_limit = _seconds(FIRST_CONTAINER_COPY_LIMIT)
    grace = f"make_interval(secs => {_seconds(FIRST_REPORT_GRACE)})"
    max_away = f"make_interval(secs => {_seconds(LAPTOP_MAX_AWAY)})"
    return f"""
        tools AS (
            SELECT h.account || '/' || h.host_name AS scope, h.host_name, h.intermittent,
                   NULLIF(h.last_seen_at, {epoch}) AS last_seen_at,
                   h.offline_observed_at > h.last_seen_at AND h.offline_observed_at < h.removed_at
                       AS offline_before_removal,
                   coalesce(NULLIF(h.archived_at, {epoch}), NULLIF(h.retired_at, {epoch}),
                            NULLIF(h.removed_at, {epoch})) AS closed_at,
                   CASE WHEN h.archived_at > {epoch} THEN 'archived'
                        WHEN h.retired_at > {epoch} THEN 'retired'
                        WHEN h.removed_at > {epoch} THEN 'removed' END AS closure,
                   pipeline, first_at, copy_state,
                   CASE WHEN uncopied.lost > 0 THEN
                            uncopied.lost || ' container session' || CASE WHEN uncopied.lost = 1 THEN '' ELSE 's' END
                            || ' finished without a recorded copy, the first at ' || {_utc_sql("uncopied.lost_since")}
                        WHEN copy_state = 'pending' AND now() - first_at > make_interval(secs => {copy_limit}) THEN
                            'no container copy arrived within {copy_limit // 3600} hours'
                        WHEN copy_state = 'unverified' THEN 'the container run and copy cannot be verified'
                        WHEN greatest(h.archived_at, h.retired_at, h.removed_at) > {epoch} THEN uncopied.at_the_end
                   END AS copy_problem,
                   uncopied.at_the_end,
                   coalesce(uncopied.lost_since, uncopied.open_since, first_at) AS uncopied_since,
                   coalesce(NULLIF(available, {epoch}), first_at) AS available_at,
                   coalesce(NULLIF(wake, {epoch}), NULLIF(available, {epoch}), first_at) AS grace_at
            FROM @intelligence_hosts h
            CROSS JOIN LATERAL (VALUES
                ('claude_code', 'claude', h.first_claude_at, h.claude_available_at, h.claude_grace_at, h.claude_copy_state),
                ('codex', 'codex', h.first_codex_at, h.codex_available_at, h.codex_grace_at, h.codex_copy_state),
                ('argon', 'antigravity', h.first_antigravity_at, h.antigravity_available_at,
                 h.antigravity_grace_at, h.antigravity_copy_state)
            ) used(pipeline, provider, first_at, available, wake, copy_state)
            CROSS JOIN LATERAL (
                SELECT count(*) FILTER (WHERE state = 'lost') AS lost,
                       min(finished_at) FILTER (WHERE state = 'lost') AS lost_since,
                       min(started_at) FILTER (WHERE state <> 'lost') AS open_since,
                       -- No fault while the host lives. Once it is gone, nothing vouches for them.
                       CASE WHEN bool_or(state = 'waiting') THEN
                           'a container session had no recorded copy when the host went' END AS at_the_end
                FROM jsonb_to_recordset(h.uncopied_sessions)
                    AS session(provider text, state text, started_at timestamptz, finished_at timestamptz)
                WHERE session.provider = used.provider
            ) uncopied
            WHERE used.first_at > {epoch}
        ),
        inventory AS (
            SELECT accounts.account, CASE
                WHEN s.hosts_error <> '' THEN 'Intelligence ' || s.hosts_error
                WHEN s.hosts_synced_at IS NULL OR s.hosts_synced_at = {epoch}
                  OR NOT EXISTS (SELECT 1 FROM @intelligence_hosts h WHERE h.account = accounts.account)
                    THEN 'Intelligence host list has never been read'
                WHEN now() - s.hosts_synced_at > interval '30 minutes'
                    THEN 'Intelligence host list was last read at ' || {_utc_sql("s.hosts_synced_at")}
                        || ', over 30 minutes ago'
            END AS reason
            FROM (
                SELECT account FROM @intelligence_sync_state
                UNION SELECT account FROM @intelligence_hosts
                UNION SELECT scope FROM @source_upstream_observations WHERE pipeline = 'intelligence'
            ) accounts
            LEFT JOIN @intelligence_sync_state s USING (account)
        ),
        unreported AS (
            SELECT t.*,
                   CASE WHEN closed_at IS NOT NULL OR copy_problem IS NOT NULL THEN 'unknown'
                        WHEN copy_state = 'pending' THEN 'ok'
                        WHEN now() - available_at BETWEEN interval '0' AND {grace} THEN 'ok'
                        WHEN intermittent = 1 AND now() - available_at BETWEEN {grace} AND {max_away}
                             AND last_seen_at <= grace_at + {grace}
                            THEN 'away'
                        ELSE 'unknown' END AS status
            FROM tools t
            WHERE NOT EXISTS (SELECT 1 FROM @source_upstream_observations o
                              WHERE o.pipeline = t.pipeline AND o.scope = t.scope)
        ),
        missing AS (
            SELECT pipeline, scope, status,
                   CASE WHEN status = 'away' THEN last_seen_at END AS away_since,
                   CASE WHEN copy_problem IS NOT NULL THEN uncopied_since END AS uncopied_since,
                   'host ' || host_name || ' first ran '
                   || CASE pipeline WHEN 'claude_code' THEN 'Claude Code' WHEN 'codex' THEN 'Codex'
                                    ELSE 'Antigravity' END || ' at ' || {_utc_sql("first_at")}
                   || CASE WHEN available_at > first_at THEN ' and the first local or copied file was available at '
                                || {_utc_sql("available_at")} ELSE '' END
                   || CASE WHEN copy_problem IS NOT NULL THEN ' but ' || copy_problem
                           WHEN copy_state = 'pending' THEN ' and is waiting for the first container copy,'
                                || ' for up to {copy_limit // 3600} hours from then'
                           WHEN status = 'ok' THEN ' and has 15 minutes from then to report'
                           WHEN status = 'away' AND now() <= grace_at + {grace} THEN ' and woke at '
                                || {_utc_sql("grace_at")} || ' with 15 minutes to report'
                           WHEN status = 'away' THEN ' and appears asleep since ' || {_utc_sql("last_seen_at")}
                                || ' before its first report was due'
                           WHEN intermittent = 1 AND now() - available_at > {max_away}
                                THEN ' and has gone over {LAPTOP_MAX_AWAY.days} days without a report'
                           ELSE ' but has never reported for this tool' END
                   || CASE WHEN closure IS NOT NULL THEN ' (' || closure || ', sessions unverified)'
                           ELSE '' END AS reason
            FROM unreported
            UNION ALL
            SELECT p.pipeline, i.account, 'unknown', NULL, NULL, i.reason
            FROM inventory i CROSS JOIN (VALUES ('claude_code'), ('codex'), ('argon')) p(pipeline)
            WHERE i.reason IS NOT NULL
            UNION ALL
            SELECT 'mac_screenshots', b.scope, 'unknown', NULL, NULL,
                   'Mac ' || split_part(b.scope, '/', 2) || ' has a browser uploader but has never reported screenshots'
            FROM @source_upstream_observations b
            WHERE b.pipeline = 'browser_history' AND split_part(b.scope, '/', 2) <> ''
              AND NOT EXISTS (SELECT 1 FROM @source_upstream_observations o
                              WHERE o.pipeline = 'mac_screenshots' AND o.scope = b.scope)
        )"""


def missing_run_transcripts_sql() -> str:
    """Each overdue file with no session on the copying host, including former hosts.

    The roll-up's primary key is (source, session_id). Do not scan event
    streams or let a bot transcript from a different source stand in for it.
    """
    return """
        SELECT pipeline, account || '/' || host AS scope, run_id, expected_id
        FROM (
            SELECT account, host, run_id,
                   CASE provider WHEN 'claude' THEN 'claude_code'
                                 WHEN 'antigravity' THEN 'argon' ELSE provider END AS pipeline,
                   CASE provider WHEN 'antigravity' THEN 'intelligence-run-' || run_id || '-' || session_id
                                 WHEN 'codex' THEN coalesce(nullif(client_session, ''), session_id)
                                 ELSE session_id END AS expected_id
            FROM @intelligence_run_agent_transcripts
            WHERE size_bytes > 0 AND finished_at > to_timestamp(0)
              AND greatest(finished_at, copied_at) < now() - interval '1 hour'
        ) c
        WHERE NOT EXISTS (
            SELECT 1 FROM @ai_conversation_session_rollups s
            WHERE s.source = c.pipeline AND s.session_id = c.expected_id
              AND s.account = c.account AND s.device = c.host AND s.event_count > 0
        )
    """


def source_upstream_health_view_sql() -> str:
    """Combine uploader freshness with independent evidence of missing sessions."""
    return f"""
        CREATE OR REPLACE VIEW @marts_ops_source_upstream_health AS
        WITH freshness AS ({_source_freshness_sql()}),
        gaps AS (
            SELECT pipeline, scope, count(*) AS missing_run_transcripts, min(run_id) AS example_run
            FROM ({missing_run_transcripts_sql()}) absent
            GROUP BY pipeline, scope
        )
        SELECT pipeline, scope,
               CASE WHEN g.missing_run_transcripts > 0 THEN 'failing' ELSE f.status END AS status,
               coalesce(f.landed, 0) AS landed,
               upstream_newest_at, upstream_newest_id, pdw_newest_at, pending_since, missing_seconds,
               tolerance_seconds, observed_at, observation_age_seconds, expected_observation_seconds, detail,
               CASE WHEN g.missing_run_transcripts IS NULL THEN away_since END AS away_since,
               nullif(concat_ws('; ', f.status_reason,
                   g.missing_run_transcripts || ' copied run transcript'
                   || CASE WHEN g.missing_run_transcripts = 1 THEN '' ELSE 's' END
                   || ' missing from PDW, including run ' || g.example_run), '') AS status_reason,
               CASE WHEN g.missing_run_transcripts IS NULL THEN ended_at END AS ended_at,
               uncopied_since, coalesce(g.missing_run_transcripts, 0) AS missing_run_transcripts
        FROM freshness f FULL JOIN gaps g USING (pipeline, scope)
    """


def _source_freshness_sql() -> str:
    """Compare observations with base_* and include missing first reports."""
    epoch = "'1970-01-01 00:00:00+00'::timestamptz"
    branches = []
    for check in SOURCE_UPSTREAM_CHECKS:
        only_latest = (
            """
              AND NOT EXISTS (
                  SELECT 1 FROM @source_upstream_observations later
                  WHERE later.pipeline = o.pipeline AND later.observed_at > o.observed_at)"""
            if check.single_scope
            else ""
        )
        branches.append(
            f"""
            SELECT o.pipeline, o.scope, o.upstream_newest_at, o.upstream_newest_id,
                   o.detail, o.read_error, o.observed_at, o.pending_since,
                   {check.pdw_newest_sql} AS pdw_newest_at,
                   {_seconds(check.tolerance)}::bigint AS tolerance_seconds,
                   {_observation_seconds_sql(check)}::bigint AS expected_observation_seconds,
                   {_seconds(check.landed_slack)}::bigint AS landed_slack_seconds,
                   {_laptop_sql(check)} AS laptop,
                   {_seconds(check.laptop_grace)}::bigint AS grace_seconds,
                   {check.missing_days_sql} AS missing_days,
                   {check.explained_days_sql} AS explained_days,
                   {_SCOPE_DEVICE_SQL if check.scope == "account/device" else "NULL::text"} AS device
            FROM @source_upstream_observations o
            WHERE o.pipeline = '{check.pipeline}'{only_latest}"""
        )
    union = "\n            UNION ALL".join(branches)
    gap = f"make_interval(secs => {_seconds(LAPTOP_WAKE_GAP)})"
    max_away = f"make_interval(secs => {_seconds(LAPTOP_MAX_AWAY)})"
    max_away_words = f"{LAPTOP_MAX_AWAY.days} days"
    return f"""
        WITH {_expected_scopes_sql(epoch)},
        observed AS ({union}
        ),
        judged AS (
            -- Absence is the epoch in ops (AGENTS.md); translated here, once,
            -- for every exposed timestamp.
            SELECT
                pipeline, scope,
                NULLIF(upstream_newest_at, {epoch}) AS upstream_newest_at,
                NULLIF(upstream_newest_id, '') AS upstream_newest_id,
                NULLIF(pdw_newest_at, {epoch}) AS pdw_newest_at,
                NULLIF(observed_at, {epoch}) AS observed_at,
                NULLIF(pending_since, {epoch}) AS carried_pending_since,
                NULLIF(detail, '') AS detail,
                NULLIF(read_error, '') AS read_error,
                tolerance_seconds, CASE WHEN t.intermittent = 1 THEN {_seconds(LAPTOP_OBSERVATION_INTERVAL)}
                    ELSE expected_observation_seconds END AS expected_observation_seconds,
                landed_slack_seconds, CASE WHEN t.intermittent = 1 THEN device ELSE laptop END AS laptop,
                grace_seconds, missing_days, explained_days, box.*,
                CASE WHEN box.box IS NULL THEN t.closed_at END AS closed_at,
                -- Removal deletes the host row. Its cached ping cannot bound
                -- writes unless the last live snapshot already saw it offline.
                greatest(CASE WHEN t.closure = 'removed' AND NOT t.offline_before_removal THEN t.closed_at
                              ELSE least(t.closed_at, t.last_seen_at) END, t.available_at) AS written_until,
                t.closure, t.copy_state, t.uncopied_since,
                coalesce(t.copy_problem, CASE WHEN box.box_ended_at IS NOT NULL THEN t.at_the_end END) AS copy_problem,
                t.host_name, t.first_at
            FROM observed
            LEFT JOIN tools t USING (pipeline, scope)
            LEFT JOIN LATERAL (
                -- Only for a device Intelligence made as a burst dev box: is it
                -- gone, and until when could its agents still write?
                SELECT
                    d.host_name AS box,
                    d.state AS box_state,
                    d.ingested_at AS box_seen_at,
                    -- An item newer than the wipe says the box is not gone.
                    CASE WHEN d.state = 'deleted' AND d.wipe_verified_at > {epoch} AND d.deleted_at > {epoch}
                          AND observed.upstream_newest_at <= d.deleted_at THEN d.deleted_at END AS box_ended_at,
                    CASE
                        WHEN d.delete_reason = 'idle' AND d.last_active_at > {epoch}
                            THEN d.last_active_at + make_interval(secs => {_seconds(DEVBOX_ACTIVITY_MARGIN)})
                        WHEN d.final_upload_started_at > {epoch} THEN d.final_upload_started_at
                        WHEN d.wiping_started_at > {epoch} THEN d.wiping_started_at
                        ELSE d.deleted_at
                    END AS box_written_until
                FROM @intelligence_devboxes d
                WHERE d.account = split_part(observed.scope, '/', 1) AND d.host_name = observed.device
                  AND observed.laptop IS NULL
            ) box ON true
        ),
        measured AS (
            SELECT
                judged.*,
                -- Landed: PDW's newest is at least the source's newest. A
                -- source with nothing at all has nothing to land; one that
                -- could not be read has not said that.
                ((upstream_newest_at IS NULL AND read_error IS NULL)
                 OR COALESCE(pdw_newest_at >= upstream_newest_at
                        - make_interval(secs => landed_slack_seconds), false)) AS landed
            FROM judged
        ),
        pending AS (
            -- How long has the OLDEST unlanded item been missing? The newest
            -- item's own age cannot say: on a busy source every look names a
            -- fresher one, so a stall of days read ok. The collector carries
            -- the first item PDW did not catch up with (pending_since) until
            -- PDW passes it; until it has, the stall is measured from there.
            SELECT
                measured.*,
                CASE
                    WHEN landed THEN NULL
                    WHEN carried_pending_since IS NOT NULL
                     AND (pdw_newest_at IS NULL
                          OR pdw_newest_at < carried_pending_since
                                - make_interval(secs => landed_slack_seconds))
                        THEN LEAST(carried_pending_since, upstream_newest_at)
                    ELSE upstream_newest_at
                END AS pending_since
            FROM measured
        ),
        looked AS (
            SELECT
                pending.*,
                observed_at IS NULL
                  OR now() - observed_at > make_interval(secs => expected_observation_seconds)
                    AS blind,
                -- An item that was already late at the last look is not
                -- explained by the lid closing after it.
                NOT landed AND observed_at - pending_since
                    > make_interval(secs => tolerance_seconds) AS late_when_last_seen,
                GREATEST(observed_at + make_interval(secs => grace_seconds), now() - {max_away}) AS signs_after
            FROM pending
        ),
        woken AS (
            -- Only for a laptop past its interval: has it been awake since this
            -- scope's last look, for longer than the uploader needs to look
            -- again? Signs of life at most {_seconds(LAPTOP_WAKE_GAP)} s apart are one wake. A wake counts
            -- by the clock from its first sign, until now unless it is over.
            -- Signs within the grace of the last look belong to that look: the
            -- laptop stayed up for a moment before the lid closed.
            SELECT
                looked.*,
                GREATEST(wakes.seen_at, others.seen_at) AS seen_at,
                COALESCE(wakes.awake_since, others.seen_at) AS awake_since,
                wakes.woke_at,
                wakes.awake_since IS NOT NULL
                  -- Another uploader was seen, and no run history says when that
                  -- wake began: evidence enough, with nothing to measure from.
                  OR COALESCE(others.seen_at > wakes.seen_at + {gap}, others.seen_at IS NOT NULL) AS awake
            FROM looked
            LEFT JOIN LATERAL (
                SELECT max(wake.ended_at) AS seen_at,
                       max(wake.started_at) FILTER (WHERE now() - wake.ended_at <= {gap}) AS woke_at,
                       min(wake.started_at) FILTER (
                           WHERE CASE WHEN now() - wake.ended_at <= {gap} THEN now() ELSE wake.ended_at END
                                 - wake.started_at > make_interval(secs => looked.grace_seconds)
                       ) AS awake_since
                FROM (
                    SELECT min(numbered.at) AS started_at, max(numbered.at) AS ended_at
                    FROM (
                        SELECT opened.at, count(*) FILTER (WHERE opened.opens) OVER (ORDER BY opened.at) AS wake
                        FROM (
                            SELECT moments.at,
                                   COALESCE(moments.at - lag(moments.at) OVER (ORDER BY moments.at) > {gap}, true)
                                       AS opens
                            FROM (
                                SELECT h.ran_at AS at FROM @uploader_heartbeat_history h
                                WHERE h.device = looked.laptop AND h.ran_at <= now()
                                  AND h.ran_at > looked.signs_after
                                  -- Stored after it ran: the indexed way into a month of runs.
                                  AND h.recorded_at > looked.signs_after
                                UNION
                                SELECT s.captured_at FROM @screen_timelapse_screenshots s
                                WHERE s.device = looked.laptop AND s.captured_at <= now()
                                  AND s.captured_at > looked.signs_after
                            ) moments
                        ) opened
                    ) numbered
                    GROUP BY numbered.wake
                ) wake
            ) wakes ON looked.blind AND looked.laptop IS NOT NULL
            LEFT JOIN LATERAL (
                SELECT max(other.at) AS seen_at
                FROM (
                    SELECT o.observed_at AS at FROM @source_upstream_observations o
                    WHERE {_SCOPE_DEVICE_SQL} = looked.laptop
                    UNION ALL
                    SELECT b.ran_at FROM @uploader_heartbeats b WHERE b.device = looked.laptop
                ) other
                WHERE other.at > looked.signs_after AND other.at <= now()
            ) others ON looked.blind AND looked.laptop IS NOT NULL
        ),
        classified AS (
            SELECT
                woken.*,
                CASE
                    -- Both ends are in PDW, so this needs no recent look at
                    -- the source and outranks a newest item that landed.
                    WHEN missing_days IS NOT NULL THEN 'failing'
                    -- The newest item of the part that could be read says
                    -- nothing about the rest, and the lid closing after a
                    -- refusal does not lift it: only a look that reads all does.
                    WHEN read_error IS NOT NULL THEN 'failing'
                    WHEN box_ended_at IS NOT NULL AND landed THEN
                        CASE WHEN observed_at >= box_written_until THEN 'ended' ELSE 'unknown' END
                    WHEN closed_at IS NOT NULL AND landed THEN
                        CASE WHEN copy_state = '' AND observed_at >= written_until
                                  AND upstream_newest_at BETWEEN first_at AND least(observed_at, closed_at)
                            THEN 'ended' ELSE 'unknown' END
                    WHEN blind AND box_ended_at IS NULL AND closed_at IS NULL
                     AND NOT (COALESCE(laptop, box) IS NOT NULL AND COALESCE(late_when_last_seen, false)) THEN
                        CASE WHEN laptop IS NOT NULL AND NOT awake
                              AND now() - observed_at <= {max_away} THEN 'away'
                             ELSE 'unknown' END
                    WHEN landed THEN 'ok'
                    WHEN now() - pending_since > make_interval(
                            secs => tolerance_seconds * {FAILING_MULTIPLIER}) THEN 'failing'
                    WHEN now() - pending_since > make_interval(secs => tolerance_seconds)
                        THEN 'late'
                    ELSE 'ok'
                END AS observed_status
            FROM woken
        ),
        rated AS (
            -- What the host reports cannot vouch for a session that never reached
            -- it. A fault the comparison itself found is worse, and stays.
            SELECT classified.*,
                   CASE WHEN copy_problem IS NOT NULL AND observed_status IN ('ok', 'away', 'ended')
                        THEN 'unknown' ELSE observed_status END AS status
            FROM classified
        )
        SELECT
            pipeline,
            scope,
            status,
            landed::int AS landed,
            upstream_newest_at,
            upstream_newest_id,
            pdw_newest_at,
            pending_since,
            -- How long the oldest unlanded item has been missing; NULL once
            -- PDW holds the source's newest.
            (EXTRACT(EPOCH FROM now() - pending_since))::bigint AS missing_seconds,
            tolerance_seconds,
            observed_at,
            (EXTRACT(EPOCH FROM now() - observed_at))::bigint AS observation_age_seconds,
            expected_observation_seconds,
            detail,
            -- Appended, so CREATE OR REPLACE keeps the columns above.
            CASE WHEN status = 'away' THEN observed_at END AS away_since,
            NULLIF(concat_ws('; ', missing_days, 'could not be read: ' || read_error, CASE
                WHEN closed_at IS NOT NULL THEN
                    'host ' || host_name || ' was ' || closure || ' by ' || {_utc_sql("closed_at")}
                    || CASE WHEN observed_status = 'ended' THEN ' and its last known session is in PDW'
                            WHEN NOT landed THEN ' and its last known session is missing'
                            ELSE ' without a confirmed final session upload' END
                WHEN observed_status = 'ended' THEN
                    'dev box ' || box || ' was wiped at ' || {_utc_sql("box_ended_at")}
                    || ' and no longer exists; its last known item is in PDW'
                WHEN box_ended_at IS NOT NULL THEN
                    'dev box ' || box || ' was wiped at ' || {_utc_sql("box_ended_at")}
                    || CASE WHEN landed THEN '' ELSE ' and its last known item is not in PDW' END
                    || CASE WHEN observed_at >= box_written_until THEN '' ELSE
                        '; last observed at ' || {_utc_sql("observed_at")} || ' but it could write until '
                        || {_utc_sql("box_written_until")} || ', so sessions may be missing' END
                WHEN NOT blind THEN NULL
                WHEN observed_at IS NULL THEN 'never observed'
                WHEN observed_status = 'away' THEN
                    'laptop ' || laptop || ' away since ' || {_utc_sql("observed_at")}
                    || CASE
                        WHEN now() - woke_at <= make_interval(secs => grace_seconds) THEN
                            '; it woke at ' || {_utc_sql("woke_at")} || ' and this uploader has '
                            || grace_seconds / 60 || ' minutes from then to report'
                        WHEN seen_at IS NOT NULL THEN
                            '; it woke only briefly since, last at ' || {_utc_sql("seen_at")}
                        ELSE '' END
                    || '; flagged after {max_away_words}'
                WHEN laptop IS NOT NULL AND awake THEN
                    'laptop ' || laptop || ' was awake at ' || {_utc_sql("awake_since")}
                    || ' (last sign of life ' || {_utc_sql("seen_at")}
                    || ') but this uploader has been silent since ' || {_utc_sql("observed_at")}
                WHEN laptop IS NOT NULL AND observed_status = 'unknown' THEN
                    'laptop ' || laptop || ' has not reported since ' || {_utc_sql("observed_at")}
                    || ', longer than the {max_away_words} a laptop may be away'
                WHEN box IS NOT NULL THEN
                    'dev box ' || box || ' has been silent since ' || {_utc_sql("observed_at")}
                    || CASE WHEN box_state = 'deleted'
                        THEN '; Intelligence deleted it, but without a verified wipe or before its newest item'
                        ELSE ' and is not recorded as wiped: Intelligence had it ' || box_state || ' at ' || {_utc_sql("box_seen_at")}
                        END
                WHEN laptop IS NOT NULL THEN
                    'the oldest missing item was already late when laptop ' || laptop
                    || ' was last observed at ' || {_utc_sql("observed_at")}
                ELSE 'not observed since ' || {_utc_sql("observed_at")}
                    || ', past the ' || round(expected_observation_seconds / 3600.0, 1)::float8
                    || ' hours allowed'
            END, 'host ' || host_name || ': ' || copy_problem, explained_days), '') AS status_reason,
            CASE WHEN status = 'ended' THEN coalesce(box_ended_at, closed_at) END AS ended_at,
            -- Since when a container session of this host and tool has had no copy.
            CASE WHEN copy_problem IS NOT NULL THEN uncopied_since END AS uncopied_since
        FROM rated
        UNION ALL
        -- No uploader clock, item or gap to invent. These rows never enter the observation ledger.
        SELECT pipeline, scope, status, 0,
               NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, away_since, reason, NULL, uncopied_since
        FROM missing
    """


def record_upstream_observation(
    warehouse,
    logger,
    *,
    pipeline: str,
    scope: str,
    upstream_newest_at: datetime | None,
    upstream_newest_id: str = "",
    detail: str = "",
) -> None:
    """Record what the source says is its newest item; never break the sync.

    The observation is evidence for a detector, so a failure to store it is a
    warning: the sync's own data must still land, and a missing observation
    already reads ``unknown`` once it ages past the source's interval. A source
    that names a newest item without a usable time was not read: storing that
    would say it holds nothing.
    """
    if upstream_newest_id and (upstream_newest_at is None or upstream_newest_at.timestamp() <= 0):
        logger.warning("%s named a newest item for %s without its time; not observing it", pipeline, scope)
        return
    try:
        warehouse.record_source_upstream_observation(
            pipeline=pipeline,
            scope=scope,
            upstream_newest_at=upstream_newest_at,
            upstream_newest_id=upstream_newest_id,
            detail=detail,
        )
    except Exception as exc:  # noqa: BLE001 - evidence must not stop the sync
        logger.warning("Could not record %s upstream observation for %s: %s", pipeline, scope, exc)
