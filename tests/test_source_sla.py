"""C11: every source states its own SLA and detects it against the source itself.

The registry half is pure: every ``kind="source"`` pipeline states where its
interval came from and names either a detector view or a justified exemption.
The detector half seeds ``ops.source_upstream_observations`` beside base rows
and reads ``marts_ops.source_upstream_health`` back.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from dotenv import load_dotenv

from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.test_schema_reorg_contract import _provision_everything

from personal_data_warehouse.pipeline_health import (
    DETECTOR_HEALTHY_STATUSES,
    PIPELINES,
    PipelineHealthCollector,
    blind_detector_status,
    worst_detector_status,
)
from personal_data_warehouse.postgres import POSTGRES_TABLES, _default_sql, _postgres_type
from personal_data_warehouse.relations import CATALOG, relation
from personal_data_warehouse.source_sla import (
    DEVBOX_ACTIVITY_MARGIN,
    FIRST_CONTAINER_COPY_LIMIT,
    LAPTOP_DEVICES,
    LAPTOP_MAX_AWAY,
    LAPTOP_OBSERVATION_INTERVAL,
    LAPTOP_WAKE_GAP,
    SOURCE_UPSTREAM_CHECKS,
    SOURCE_UPSTREAM_HEALTH_VIEW,
    record_upstream_observation,
    source_upstream_health_view_sql,
    upstream_check,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCES = [entry for entry in PIPELINES if entry.kind == "source"]
PIPELINES_BY_ID = {entry.id: entry for entry in PIPELINES}


def _postgres_url() -> str:
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    return url


@pytest.fixture()
def warehouse():
    wh = open_test_warehouse(_postgres_url())
    try:
        yield wh
    finally:
        cleanup_test_warehouse(wh)


# --- the registry (pure) ------------------------------------------------------


@pytest.mark.parametrize("entry", SOURCES, ids=[entry.id for entry in SOURCES])
def test_every_source_states_its_sla_and_names_a_detector_or_an_exemption(entry):
    assert entry.data_basis.strip(), f"{entry.id}: state where its data interval came from (basis=)"
    assert bool(entry.detector) != bool(entry.sla_exemption), (
        f"{entry.id}: name exactly one of detector= (a marts_ops view comparing PDW with the"
        " source itself) or exemption= (why none is possible yet, and what it would need)"
    )


@pytest.mark.parametrize(
    "entry",
    [entry for entry in SOURCES if entry.sla_exemption],
    ids=[entry.id for entry in SOURCES if entry.sla_exemption],
)
def test_an_exemption_is_a_reason_not_a_placeholder(entry):
    # "n/a" or "todo" is how a gap hides inside a filled-in field.
    assert len(entry.sla_exemption) >= 80, entry.id
    assert not any(word in entry.sla_exemption.lower() for word in ("todo", "tbd", "n/a")), entry.id


#: The only sources that may hold an exemption: PDW is the source, nothing
#: upstream keeps history, the source is retired, or every run already is the
#: whole comparison. Every other source, server poller or device uploader,
#: compares itself with the source.
STRUCTURAL_EXEMPTIONS = {
    "feed", "scans", "screen_timelapse", "android_location", "manual_finance",
    "gmail_settings", "hacker_news", "resideo", "apple_photos", "android_notifications",
}


def test_only_a_source_no_comparison_can_exist_for_is_exempt():
    assert {entry.id for entry in SOURCES if not entry.detector} == STRUCTURAL_EXEMPTIONS


def test_pollers_and_device_uploaders_compare_with_the_source_not_their_own_heartbeat():
    """A collector that already reads the provider, or the device's own store, has no
    excuse for an exemption."""
    for pipeline in (
        "google_contacts", "whoop", "whoop_private", "github", "chatgpt",
        "claude_desktop", "comma", "alice_voice_recordings",
        "claude_code", "codex", "openclaw", "pi", "muse_code", "argon", "muse",
        "apple_contacts", "apple_notes", "browser_history", "x",
        "android_photos", "android_messages", "android_screen_time", "openwhoop", "mac_screenshots",
    ):
        assert PIPELINES_BY_ID[pipeline].detector == SOURCE_UPSTREAM_HEALTH_VIEW, pipeline


def test_a_detector_is_a_cataloged_marts_ops_view():
    views = {obj.id for obj in CATALOG.objects if obj.kind == "view" and obj.schema == "marts_ops"}
    for entry in SOURCES:
        if entry.detector:
            assert entry.detector in views, f"{entry.id}: {entry.detector} is not a marts_ops view"


def test_the_upstream_checks_and_the_pipelines_that_read_them_agree():
    readers = {entry.id for entry in PIPELINES if entry.detector == SOURCE_UPSTREAM_HEALTH_VIEW}
    assert readers == {check.pipeline for check in SOURCE_UPSTREAM_CHECKS}
    # The five sources the C11 run named first.
    assert {"gmail", "google_calendar", "google_drive", "apple_messages", "whatsapp"} <= readers


def test_every_upstream_check_is_one_cheap_lookup_per_observation():
    for check in SOURCE_UPSTREAM_CHECKS:
        assert check.tolerance < check.observation_interval * 6, check.pipeline
        assert "o.scope" in check.pdw_newest_sql, check.pipeline
        assert check.evidence, check.pipeline
    assert "CREATE OR REPLACE VIEW @marts_ops_source_upstream_health" in source_upstream_health_view_sql()


def test_detector_statuses_fold_to_the_worst_word():
    assert worst_detector_status(["ok", "late", "ok"]) == "late"
    assert worst_detector_status(["ok", "failing", "late"]) == "failing"
    assert worst_detector_status(["quiet", "ok"]) in ("ok", "quiet")
    assert worst_detector_status(["attention", "ok"]) == "attention"
    # A word no detector used before still outranks ok.
    assert worst_detector_status(["ok", "brand_new_word"]) == "brand_new_word"
    # Silence is not health.
    assert worst_detector_status([]) == "unknown"


# --- the detector view --------------------------------------------------------


def _observe(wh, pipeline, scope, *, newest_at, newest_id="", observed_at):
    wh.record_source_upstream_observation(
        pipeline=pipeline,
        scope=scope,
        upstream_newest_at=newest_at,
        upstream_newest_id=newest_id,
        observed_at=observed_at,
    )


def _health(wh) -> dict[tuple[str, str], dict]:
    return {
        (row["pipeline"], row["scope"]): row
        for row in wh._query_dicts("SELECT * FROM @marts_ops_source_upstream_health")
    }


def test_upstream_health_compares_each_sources_newest_item_with_what_landed(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    gmail_tolerance = upstream_check("gmail").tolerance

    # Gmail: the newest message the API lists has landed.
    warehouse._command(
        "INSERT INTO @gmail_messages (account, message_id, internal_date, synced_at)"
        " VALUES ('a@x.test', 'm-new', %s, %s)",
        (now - timedelta(minutes=5), now),
    )
    _observe(warehouse, "gmail", "a@x.test", newest_at=now - timedelta(minutes=5, milliseconds=400),
             newest_id="m-new", observed_at=now)
    # Gmail, a second mailbox: the API's newest has been missing past tolerance.
    warehouse._command(
        "INSERT INTO @gmail_messages (account, message_id, internal_date, synced_at)"
        " VALUES ('b@x.test', 'm-old', %s, %s)",
        (now - timedelta(days=2), now),
    )
    _observe(warehouse, "gmail", "b@x.test", newest_at=now - 2 * gmail_tolerance,
             newest_id="m-missing", observed_at=now)
    # Calendar: the calendar's own `updated` is far ahead of every event PDW has.
    warehouse._command(
        "INSERT INTO @calendar_events (account, calendar_id, event_id, updated_at, synced_at)"
        " VALUES ('a@x.test', 'primary', 'e1', %s, %s)",
        (now - timedelta(days=3), now),
    )
    _observe(warehouse, "google_calendar", "a@x.test/primary", newest_at=now - timedelta(hours=10),
             observed_at=now)
    # Drive: the newest upstream file is one the sync keeps as excluded.
    warehouse._command(
        "INSERT INTO @google_drive_files (account, file_id, modified_time, is_excluded, trashed)"
        " VALUES ('a@x.test', 'f1', %s, 1, 0)",
        (now - timedelta(hours=5),),
    )
    _observe(warehouse, "google_drive", "a@x.test", newest_at=now - timedelta(hours=5),
             newest_id="f1", observed_at=now)
    # WhatsApp: nothing new arrived, but the client has not looked in a day.
    _observe(warehouse, "whatsapp", "a@x.test", newest_at=None, observed_at=now - timedelta(days=1))
    # Apple Messages: a quiet chat wakes up. PDW's newest is three days old and
    # the Mac's newest arrived two minutes ago: missing, but only for two
    # minutes, which is landing time, not an outage.
    warehouse._command(
        "INSERT INTO @apple_messages (account, message_id, message_at, is_deleted)"
        " VALUES ('a@x.test', 'old', %s, 0)",
        (now - timedelta(days=3),),
    )
    _observe(warehouse, "apple_messages", "a@x.test", newest_at=now - timedelta(minutes=2),
             observed_at=now)
    warehouse.advance_source_upstream_pending()

    rows = _health(warehouse)
    assert rows[("gmail", "a@x.test")]["status"] == "ok"
    assert rows[("gmail", "a@x.test")]["landed"] == 1
    assert rows[("gmail", "a@x.test")]["missing_seconds"] is None

    missing = rows[("gmail", "b@x.test")]
    assert missing["status"] == "late"
    assert missing["landed"] == 0
    assert missing["missing_seconds"] >= 2 * gmail_tolerance.total_seconds() - 60
    assert missing["upstream_newest_id"] == "m-missing"

    assert rows[("google_calendar", "a@x.test/primary")]["status"] == "failing"
    assert rows[("google_drive", "a@x.test")]["status"] == "ok"
    assert rows[("whatsapp", "a@x.test")]["status"] == "unknown"
    # Absence is the epoch in ops and NULL in marts.
    assert rows[("whatsapp", "a@x.test")]["upstream_newest_at"] is None
    woke = rows[("apple_messages", "a@x.test")]
    assert woke["status"] == "ok"
    assert woke["landed"] == 0
    assert 60 <= woke["missing_seconds"] <= 300, "missing since the item appeared, not since PDW's last row"


def test_a_busy_source_whose_pdw_side_stalled_for_days_reads_failing(warehouse):
    """Each observation names a fresher newest item; the stall must still accumulate.

    Judging only the newest item's age reads a busy source ok forever: Gmail's
    newest is always minutes old even while nothing has landed for days. The
    pending item is carried from the first observation PDW did not catch up
    with until PDW passes it, by the collector, so its age is the stall.
    """
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    warehouse._command(
        "INSERT INTO @gmail_messages (account, message_id, internal_date, synced_at)"
        " VALUES ('a@x.test', 'last-landed', %s, %s)",
        (now - timedelta(days=3), now - timedelta(days=3)),
    )
    # Two days ago the API listed a message PDW never wrote; the collector ran.
    _observe(warehouse, "gmail", "a@x.test", newest_at=now - timedelta(days=2), newest_id="m1",
             observed_at=now - timedelta(days=2))
    warehouse.advance_source_upstream_pending()
    # Mail kept arriving: every later look names a message minutes old.
    for minutes in (600, 120, 2):
        _observe(warehouse, "gmail", "a@x.test", newest_at=now - timedelta(minutes=minutes),
                 newest_id=f"m-{minutes}", observed_at=now - timedelta(minutes=minutes) + timedelta(seconds=30))
        warehouse.advance_source_upstream_pending()

    stalled = _health(warehouse)[("gmail", "a@x.test")]
    assert stalled["status"] == "failing"
    assert stalled["missing_seconds"] >= timedelta(days=2).total_seconds() - 60
    assert stalled["pending_since"] is not None

    # PDW catches up past the pending item but not the newest: a new, short
    # pending period, not the old one.
    warehouse._command(
        "INSERT INTO @gmail_messages (account, message_id, internal_date, synced_at)"
        " VALUES ('a@x.test', 'm-600', %s, %s)",
        (now - timedelta(minutes=600), now),
    )
    caught_up = _health(warehouse)[("gmail", "a@x.test")]
    assert caught_up["status"] == "ok"
    assert caught_up["missing_seconds"] < upstream_check("gmail").tolerance.total_seconds()
    warehouse.advance_source_upstream_pending()
    assert _health(warehouse)[("gmail", "a@x.test")]["status"] == "ok"


def test_a_calendar_whose_stamp_trails_its_newest_event_by_a_second_has_landed(warehouse):
    """Google stamps the calendar's top-level `updated` after the event's own.

    Measured in production on 2026-11-12: the calendar read 02:33:58.004 while
    its newest event's `updated` was 02:33:56.994. Under the shared one-second
    slack that fully landed calendar carried a pending item forever and read
    late, then failing.
    """
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    event_updated = now - timedelta(hours=2)
    warehouse._command(
        "INSERT INTO @calendar_events (account, calendar_id, event_id, updated_at, synced_at)"
        " VALUES ('a@x.test', 'primary', 'e1', %s, %s)",
        (event_updated, now),
    )
    _observe(warehouse, "google_calendar", "a@x.test/primary",
             newest_at=event_updated + timedelta(milliseconds=1010), observed_at=now - timedelta(hours=2))
    warehouse.advance_source_upstream_pending()
    _observe(warehouse, "google_calendar", "a@x.test/primary",
             newest_at=event_updated + timedelta(milliseconds=1010), observed_at=now)
    warehouse.advance_source_upstream_pending()

    row = _health(warehouse)[("google_calendar", "a@x.test/primary")]
    assert (row["status"], row["landed"], row["pending_since"]) == ("ok", 1, None)
    # The slack is the calendar's alone: Gmail still reads a one-second gap as missing.
    assert upstream_check("gmail").landed_slack == timedelta(seconds=1)


def _unread(wh, pipeline, scope, *, newest_at, read_error, observed_at) -> None:
    """What the app stores when a device uploader posts what it could not read."""
    _observe(wh, pipeline, scope, newest_at=newest_at, observed_at=observed_at)
    wh._command(
        "UPDATE @source_upstream_observations SET read_error = %s WHERE pipeline = %s AND scope = %s",
        (read_error, pipeline, scope),
    )


REFUSED = "chrome: Could not open /home/example/Chrome. Grant Full Disk Access to the launching executable chain"


@pytest.mark.parametrize("device", ["test-host", LAPTOP_DEVICES[0]])
def test_a_source_that_could_not_be_read_is_never_ok(warehouse, device):
    """An uploader macOS refused posted no newest visit, and nothing upstream read as
    nothing to land: ``ok`` for weeks over a browser nobody could see."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    scope = f"a@x.test/{device}"
    seen_at = now - timedelta(hours=1)
    warehouse._command(
        "INSERT INTO @browser_history_visits (account, device, browser, profile, visit_id, visited_at)"
        " VALUES ('a@x.test', %s, 'safari', 'Default', '1', %s)",
        (device, seen_at),
    )

    def verdict() -> tuple[str, str]:
        warehouse.advance_source_upstream_pending()
        row = _health(warehouse)[("browser_history", scope)]
        return row["status"], row["status_reason"] or ""

    # A good look, and then a refusal: the good one does not outlive it.
    _observe(warehouse, "browser_history", scope, newest_at=seen_at, observed_at=now - timedelta(minutes=30))
    assert verdict() == ("ok", "")
    for newest_at in (seen_at, None):  # another browser was readable and landed; none was
        _unread(warehouse, "browser_history", scope, newest_at=newest_at, read_error=REFUSED, observed_at=now)
        status, reason = verdict()
        assert status == "failing"
        assert "chrome" in reason and "Full Disk Access" in reason
    assert _health(warehouse)[("browser_history", scope)]["landed"] == 0
    _collect_pipelines(warehouse)
    [row] = warehouse._query_dicts(
        "SELECT sla_detector_status, sla_detector_reason FROM @marts_pipeline_health WHERE pipeline = 'browser_history'"
    )
    assert row["sla_detector_status"] == "failing"
    assert "chrome" in row["sla_detector_reason"]

    # Silence after a refusal, asleep or not, does not lift it.
    warehouse._command("UPDATE @source_upstream_observations SET observed_at = %s", (now - timedelta(hours=12),))
    assert verdict()[0] == "failing"

    # Access granted: the app's next observation carries no read error.
    _unread(warehouse, "browser_history", scope, newest_at=seen_at, read_error="", observed_at=now)
    assert verdict() == ("ok", "")


def test_a_newest_item_without_a_time_is_not_recorded_as_an_empty_source():
    class Recorder:
        def __init__(self):
            self.rows, self.warnings = [], []

        def record_source_upstream_observation(self, **row):
            self.rows.append(row)

        def warning(self, message, *args):
            self.warnings.append(message % args)

    recorder = Recorder()
    for newest_at in (None, datetime.fromtimestamp(0, tz=UTC)):
        record_upstream_observation(
            recorder, recorder, pipeline="chatgpt", scope="a@x.test", upstream_newest_at=newest_at, upstream_newest_id="c1"
        )
    assert recorder.rows == []
    assert len(recorder.warnings) == 2
    record_upstream_observation(recorder, recorder, pipeline="chatgpt", scope="a@x.test", upstream_newest_at=None)
    assert len(recorder.rows) == 1


def test_a_writer_never_clobbers_the_pending_item(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    _observe(warehouse, "gmail", "a@x.test", newest_at=now - timedelta(days=1), observed_at=now - timedelta(days=1))
    warehouse.advance_source_upstream_pending()
    _observe(warehouse, "gmail", "a@x.test", newest_at=now, observed_at=now)
    assert _health(warehouse)[("gmail", "a@x.test")]["pending_since"] is not None


def test_the_server_side_pollers_lookups_read_what_landed(warehouse):
    """Each new check's PDW-side lookup, against a real row: landed reads ok."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    at = now - timedelta(hours=1)
    warehouse._command(
        "INSERT INTO @claude_desktop_events (source, session_id, event_uuid, account, seq, event_type, raw_json)"
        " VALUES ('claude_desktop', 'c1', 'c1', 'a@x.test', 0, 'conversation', %s)",
        ('{"updated_at": "' + at.isoformat() + '"}',),
    )
    warehouse.record_chatgpt_conversation_synced(
        account="a@x.test", session_id="g1", update_time=at.timestamp(), event_count=1
    )
    warehouse._command(
        "INSERT INTO @contact_cards (source, account, source_kind, address_book_id, card_id, source_updated_at)"
        " VALUES ('google_people', 'a@x.test', 'google_contacts', 'people/me', 'people/c1', %s)",
        (at,),
    )
    warehouse._command(
        "INSERT INTO @comma_routes (account, dongle_id, route_name, start_at) VALUES ('u1', 'd1', 'r1', %s)", (at,)
    )
    for pipeline, scope, newest_id in (
        ("claude_desktop", "a@x.test", "c1"),
        ("chatgpt", "a@x.test", "g1"),
        ("google_contacts", "a@x.test", "people/c1"),
        ("comma", "u1/d1", "r1"),
    ):
        _observe(warehouse, pipeline, scope, newest_at=at, newest_id=newest_id, observed_at=now)
    # Upstream is ahead of what landed: a missing item for each.
    _observe(warehouse, "whoop", "a@x.test", newest_at=now - timedelta(hours=2), observed_at=now)
    warehouse.advance_source_upstream_pending()

    rows = _health(warehouse)
    for key in (("claude_desktop", "a@x.test"), ("chatgpt", "a@x.test"), ("google_contacts", "a@x.test"), ("comma", "u1/d1")):
        assert (rows[key]["status"], rows[key]["landed"]) == ("ok", 1), key
    assert rows[("whoop", "a@x.test")]["status"] == "late"


def test_the_device_uploaders_lookups_read_what_landed(warehouse):
    """Each device check's PDW-side lookup, against a real row: landed reads ok."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    at = now - timedelta(hours=1)
    warehouse._command(
        "INSERT INTO @claude_code_events (source, session_id, event_uuid, account, device, seq, occurred_at)"
        " VALUES ('claude_code', 's1', 'u1', 'a@x.test', 'mew-dev', 0, %s)",
        (at,),
    )
    warehouse._command(
        "INSERT INTO @android_photos_files (source, account, source_native_id, content_sha256)"
        " VALUES ('android_photos', 'a@x.test', 'DCIM/Camera/PXL_1.jpg', 'sha')"
    )
    warehouse._command(
        "INSERT INTO @mac_screenshots_files (source, account, source_native_id, content_sha256)"
        " VALUES ('mac_screenshots', 'a@x.test', 'laptop/Desktop/Screenshot 1.png', 'sha')"
    )
    warehouse._command(
        "INSERT INTO @apple_contact_cards (source, account, source_kind, address_book_id, card_id, source_updated_at)"
        " VALUES ('apple_contacts', 'a@x.test', 'apple_contacts', 'local', 'c1', %s)",
        (at,),
    )
    warehouse._command(
        "INSERT INTO @android_screen_time_events (account, device, event_key, event_at)"
        " VALUES ('a@x.test', 'pichu', 'k1', %s)",
        (at,),
    )
    for pipeline, scope, newest_id in (
        ("claude_code", "a@x.test/mew-dev", "s1"),
        ("android_photos", "a@x.test", "DCIM/Camera/PXL_1.jpg"),
        ("mac_screenshots", "a@x.test/laptop", "laptop/Desktop/Screenshot 1.png"),
        ("apple_contacts", "a@x.test", "c1"),
        ("android_screen_time", "a@x.test/pichu", "k1"),
    ):
        _observe(warehouse, pipeline, scope, newest_at=at, newest_id=newest_id, observed_at=now)
    # The device holds a session PDW has none of, two hours old: late.
    _observe(warehouse, "codex", "a@x.test/mew-dev", newest_at=now - timedelta(hours=2), newest_id="s9",
             observed_at=now)
    # Each Mac is its own row: the other one's newest screenshot did not land.
    _observe(warehouse, "mac_screenshots", "a@x.test/desktop", newest_at=now - timedelta(hours=2),
             newest_id="desktop/Desktop/Screenshot 1.png", observed_at=now)
    rows = _health(warehouse)
    for key in (("claude_code", "a@x.test/mew-dev"), ("android_photos", "a@x.test"),
                ("mac_screenshots", "a@x.test/laptop"),
                ("apple_contacts", "a@x.test"), ("android_screen_time", "a@x.test/pichu")):
        assert (rows[key]["status"], rows[key]["landed"]) == ("ok", 1), key
    assert rows[("codex", "a@x.test/mew-dev")]["status"] == "late"
    assert rows[("mac_screenshots", "a@x.test/desktop")]["status"] == "late"


def test_openwhoop_fails_when_the_phones_samples_have_not_landed_for_two_hours(warehouse):
    """A sample in the phone's database that PDW lacks is the strap recording and
    PDW not receiving it: late after 20 min, failing after 2 h. A strap that is
    off writes nothing, so a newest sample PDW holds reads ok however old."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    landed_at = now - timedelta(hours=9)
    warehouse.insert_openwhoop_hr_samples(
        [{"account": "a@x.test", "device": "pichu", "sample_at": landed_at, "bpm": 61,
          "rr_intervals_ms": [981.0], "source": "ble", "exported_at": now, "synced_at": now,
          "sync_version": 1}]
    )
    assert upstream_check("openwhoop").tolerance * 6 == timedelta(hours=2)
    cases = (
        ("a@x.test/pichu", landed_at, "ok"),  # strap off since; nothing pending
        ("a@x.test/phone-late", now - timedelta(minutes=30), "late"),
        ("a@x.test/phone-failing", now - timedelta(hours=2, minutes=5), "failing"),
    )
    for scope, newest_at, _ in cases:
        _observe(warehouse, "openwhoop", scope, newest_at=newest_at,
                 newest_id=str(int(newest_at.timestamp() * 1000)), observed_at=now)
    rows = _health(warehouse)
    for scope, _, status in cases:
        assert rows[("openwhoop", scope)]["status"] == status, scope


def test_an_older_observation_never_overwrites_a_newer_one(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    _observe(warehouse, "gmail", "a@x.test", newest_at=now, newest_id="new", observed_at=now)
    _observe(warehouse, "gmail", "a@x.test", newest_at=now - timedelta(days=1), newest_id="old",
             observed_at=now - timedelta(minutes=1))
    assert _health(warehouse)[("gmail", "a@x.test")]["upstream_newest_id"] == "new"


def _seed_whoop_days(wh, *, now, public=range(1, 41), private=None, heart_rate=None, sleeps=None, state="SCORED"):
    """One cycle, night and heart-rate reading a day in both WHOOP feeds; ages in days before ``now``."""
    private = public if private is None else private
    start = {age: now - timedelta(days=age, minutes=5) for age in (0, *public)}
    for age in (0, *public):
        wh._command(
            "INSERT INTO @whoop_cycles (account, cycle_id, start_at, score_state) VALUES ('w@x.test', %s, %s, %s)",
            (str(age), start[age], state),
        )
        wh._command(
            "INSERT INTO @whoop_sleeps (account, sleep_id, start_at, score_state) VALUES ('w@x.test', %s, %s, %s)",
            (str(age), start[age], state),
        )
    for table, id_column, time_column, ages in (
        ("whoop_private_cycles", "cycle_id", "start_at", private),
        ("whoop_private_sleeps", "activity_id", "start_at", private if sleeps is None else sleeps),
        ("whoop_private_heart_rate_samples", None, "sample_at", private if heart_rate is None else heart_rate),
    ):
        for age in (0, *ages):
            columns = f"account, {id_column}, {time_column}" if id_column else f"account, {time_column}"
            values = ("w@x.test", str(age), start[age]) if id_column else ("w@x.test", start[age])
            marks = ", ".join(["%s"] * len(values))
            wh._command(f"INSERT INTO @{table} ({columns}) VALUES ({marks})", values)
    _observe(wh, "whoop_private", "w@x.test", newest_at=start[0], observed_at=now)

    def day(age: int) -> str:
        return start[age].date().isoformat()

    return day


def _whoop_private(wh) -> dict:
    return _health(wh)[("whoop_private", "w@x.test")]


def test_a_hole_behind_a_fresh_newest_row_is_reported_by_day(warehouse):
    """The newest cycle landed, so newest-against-newest reads ok over a hole of any length."""
    _provision_everything(warehouse)
    present = [age for age in range(1, 41) if not 10 <= age <= 15]
    day = _seed_whoop_days(
        warehouse,
        now=datetime.now(tz=UTC),
        private=present,
        heart_rate=[age for age in present if age != 20],
        sleeps=[age for age in present if age != 9],
    )

    row = _whoop_private(warehouse)
    assert (row["status"], row["landed"]) == ("failing", 1)
    assert row["status_reason"] == (
        "days the public WHOOP feed has and base_whoop_private does not:"
        f" cycles {day(15)} to {day(10)};"
        f" heart_rate {day(20)}, {day(15)} to {day(10)};"
        f" sleeps {day(15)} to {day(9)}"
    )

    # The pipeline's own row on /pipelines carries the verdict and the days.
    _collect_pipelines(warehouse)
    [health] = warehouse._query_dicts(
        "SELECT sla_detector_status, sla_detector_reason FROM @marts_pipeline_health"
        " WHERE pipeline = 'whoop_private'"
    )
    assert health["sla_detector_status"] == "failing"
    assert f"cycles {day(15)} to {day(10)}" in health["sla_detector_reason"]


def test_a_full_window_of_whoop_days_is_ok(warehouse):
    _provision_everything(warehouse)
    _seed_whoop_days(warehouse, now=datetime.now(tz=UTC))
    row = _whoop_private(warehouse)
    assert (row["status"], row["status_reason"]) == ("ok", None)


def test_a_day_without_strap_data_in_either_feed_is_not_a_gap(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    worn = [age for age in range(1, 41) if not 10 <= age <= 15]
    _seed_whoop_days(warehouse, now=now, public=worn)
    # A day WHOOP opened a cycle for and could not score had no strap data either.
    warehouse._command(
        "INSERT INTO @whoop_cycles (account, cycle_id, start_at, score_state)"
        " VALUES ('w@x.test', 'unscored', %s, 'UNSCORABLE')",
        (now - timedelta(days=12),),
    )
    # The private feed never carried every nap, and a nap is not a night.
    warehouse._command(
        "INSERT INTO @whoop_sleeps (account, sleep_id, start_at, nap, score_state)"
        " VALUES ('w@x.test', 'nap', %s, 1, 'SCORED')",
        (now - timedelta(days=13),),
    )
    row = _whoop_private(warehouse)
    assert (row["status"], row["status_reason"]) == ("ok", None)


def test_whoop_days_still_landing_or_older_than_the_window_are_not_gaps(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    _seed_whoop_days(warehouse, now=now, public=range(1, 71), private=range(1, 60))
    # A cycle that opened hours ago on a day the private feed has not reached.
    warehouse._command("DELETE FROM @whoop_private_sleeps WHERE activity_id = '0'")
    warehouse._command("DELETE FROM @whoop_private_heart_rate_samples WHERE sample_at > %s", (now - timedelta(hours=1),))
    row = _whoop_private(warehouse)
    assert (row["status"], row["status_reason"]) == ("ok", None)


def test_a_day_whoop_no_longer_serves_is_recorded_and_does_not_alarm(warehouse):
    """The catch-up asked WHOOP for the day again and got nothing: said, not alarmed."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    present = [age for age in range(1, 41) if age not in (10, 11)]
    day = _seed_whoop_days(warehouse, now=now, heart_rate=present)
    warehouse.record_whoop_private_unserved_days(
        account="w@x.test", kind="heart_rate", days=[(now - timedelta(days=11, minutes=5)).date()], asked_at=now
    )

    # One of the two days is still unexplained.
    row = _whoop_private(warehouse)
    assert row["status"] == "failing"
    assert row["status_reason"] == (
        f"days the public WHOOP feed has and base_whoop_private does not: heart_rate {day(10)};"
        f" WHOOP served nothing for these when asked again (ops.whoop_private_unserved_days): heart_rate {day(11)}"
    )

    warehouse.record_whoop_private_unserved_days(
        account="w@x.test", kind="heart_rate", days=[(now - timedelta(days=10, minutes=5)).date()], asked_at=now
    )
    row = _whoop_private(warehouse)
    assert row["status"] == "ok"
    assert row["status_reason"] == (
        "WHOOP served nothing for these when asked again (ops.whoop_private_unserved_days):"
        f" heart_rate {day(11)} to {day(10)}"
    )


def test_the_collector_writes_each_sources_detector_verdict_or_exemption(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    _observe(warehouse, "google_calendar", "a@x.test/primary", newest_at=now - timedelta(hours=10),
             observed_at=now)
    _collect_pipelines(warehouse)
    rows = {
        row["pipeline"]: row
        for row in warehouse._query_dicts(
            "SELECT pipeline, kind, data_basis, sla_detector, sla_detector_status, sla_exemption"
            " FROM @marts_pipeline_health"
        )
    }
    calendar = rows["google_calendar"]
    assert calendar["sla_detector"] == "marts_ops.source_upstream_health"
    assert calendar["sla_detector_status"] == "failing"
    # A detector with no row for this pipeline has said nothing, which is not ok.
    assert rows["gmail"]["sla_detector_status"] == "unknown"
    assert rows["slack"]["sla_detector"] == "marts_ops.slack_conversation_health"
    assert rows["hacker_news"]["sla_detector"] is None
    assert rows["hacker_news"]["sla_detector_status"] is None
    assert "re-lists" in rows["hacker_news"]["sla_exemption"]
    assert rows["codex"]["sla_detector"] == "marts_ops.source_upstream_health"
    for row in rows.values():
        if row["kind"] == "source":
            assert row["data_basis"], row["pipeline"]
            assert bool(row["sla_detector"]) != bool(row["sla_exemption"]), row["pipeline"]
        else:
            assert row["sla_detector"] is None and row["sla_exemption"] is None, row["pipeline"]


def test_a_laptop_scope_may_sleep_without_its_detector_going_blind(warehouse):
    """A laptop's transcripts are observed only while it is awake.

    2026-11-29: crobat's claude_code scope read ``unknown`` after the laptop
    slept 1.6 h against the one-hour window servers get. A laptop scope gets
    the six hours argon already had; a server's silence stays loud.
    """
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    asleep = now - timedelta(hours=2)
    for pipeline in ("claude_code", "codex"):
        for device in (*LAPTOP_DEVICES, "mew-dev"):
            _observe(warehouse, pipeline, f"a@x.test/{device}", newest_at=None, observed_at=asleep)
    rows = _health(warehouse)
    for pipeline in ("claude_code", "codex"):
        for device in LAPTOP_DEVICES:
            laptop = rows[(pipeline, f"a@x.test/{device}")]
            assert laptop["status"] == "ok", (pipeline, device)
            assert laptop["expected_observation_seconds"] == 21_600
        server = rows[(pipeline, "a@x.test/mew-dev")]
        assert server["status"] == "unknown", pipeline
        assert server["expected_observation_seconds"] == 3_600
    assert "crobat" in LAPTOP_DEVICES


# --- a sleeping laptop is away, not unknown -----------------------------------------
#
# One laptop past its six hours used to turn every pipeline it shares with
# servers `unknown`, while the servers went on reporting. Now its own row
# reads `away`, since when, and the pipeline is judged on its other hosts. The
# tests below move the evidence into the past instead of waiting.

LAPTOP = LAPTOP_DEVICES[0]
SERVER = "server-a"


def _signs(wh, pipeline: str, device: str, *moments: datetime, status: str = "ok") -> None:
    """The heartbeats one uploader posted at each moment, as the app stores them."""
    for moment in moments:
        wh._command(
            """
            INSERT INTO @uploader_heartbeat_history
                (pipeline, device, ran_at, status, error, exit_code, duration_seconds, recorded_at, sync_version)
            VALUES (%s, %s, %s, %s, '', 0, 1, %s, 1)
            """,
            (pipeline, device, moment, status, moment),
        )
    wh._command(
        """
        INSERT INTO @uploader_heartbeats
            (pipeline, device, ran_at, status, error, exit_code, duration_seconds, updated_at, sync_version)
        VALUES (%s, %s, %s, %s, '', 0, 1, %s, 1)
        ON CONFLICT (pipeline, device) DO UPDATE SET ran_at = EXCLUDED.ran_at, status = EXCLUDED.status
        """,
        (pipeline, device, max(moments), status, max(moments)),
    )


def _every(minutes: int, *, start: datetime, end: datetime) -> list[datetime]:
    count = int((end - start).total_seconds() // (minutes * 60))
    return [start + timedelta(minutes=minutes * step) for step in range(count + 1)]


def _collect_pipelines(wh) -> None:
    collector = PipelineHealthCollector(wh)
    pipelines, tables = collector.collect()
    wh.write_pipeline_health(pipelines, tables, collected_at=collector._now())


def _verdict(wh, pipeline: str) -> tuple[str, str]:
    """The pipeline's own detector word and reason, after a collection."""
    _collect_pipelines(wh)
    row = wh._query_dicts(
        "SELECT sla_detector_status, sla_detector_reason FROM @marts_pipeline_health WHERE pipeline = %s",
        (pipeline,),
    )[0]
    return row["sla_detector_status"], row["sla_detector_reason"]


def _inventory(wh, now, **fields):
    wh.save_intelligence_sync_state({"account": "a@x.test", "hosts_synced_at": now})
    row = {"account": "a@x.test", "host_name": "host-alpha", "last_seen_at": now,
           "lifecycle": "ready", "ingested_at": now, **fields}
    wh._command(
        f"INSERT INTO @intelligence_hosts ({', '.join(row)}) VALUES ({', '.join(['%s'] * len(row))})",
        tuple(row.values()),
    )


def test_each_used_tool_expects_its_own_report_after_grace(warehouse):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    first = now - timedelta(minutes=16)
    _inventory(warehouse, now, first_claude_at=first, first_codex_at=now - timedelta(minutes=14))
    _inventory(warehouse, now, host_name="host-beta", first_antigravity_at=first)
    _observe(warehouse, "claude_code", "a@x.test/other", newest_at=None, observed_at=now)
    _observe(warehouse, "claude_code", "b@x.test/host-alpha", newest_at=None, observed_at=now)
    rows = _health(warehouse)
    scope = "a@x.test/host-alpha"
    row = rows[("claude_code", scope)]
    assert (row["status"], row["observed_at"], row["landed"]) == ("unknown", None, 0)
    assert "host-alpha" in row["status_reason"] and f"{first:%Y-%m-%d %H:%M} UTC" in row["status_reason"]
    assert _verdict(warehouse, "claude_code") == ("unknown", f"{scope}: {row['status_reason']}")
    assert rows[("codex", scope)]["status"] == "ok"
    assert "15 minutes" in rows[("codex", scope)]["status_reason"]
    assert ("argon", scope) not in rows and ("pi", scope) not in rows
    assert rows[("argon", "a@x.test/host-beta")]["status"] == "unknown"
    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=now)
    assert _verdict(warehouse, "claude_code")[0] == "ok"


def test_inventory_failure_and_expiry_are_visible_beside_healthy_uploads(warehouse):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    _inventory(warehouse, now, first_codex_at=now - timedelta(hours=1))
    _observe(warehouse, "codex", "a@x.test/host-alpha", newest_at=None, observed_at=now)
    for at, error in ((now, "unreadable"), (now - timedelta(minutes=31), "")):
        warehouse.save_intelligence_sync_state({"account": "a@x.test", "hosts_synced_at": at, "hosts_error": error})
        rows = _health(warehouse)
        for pipeline in ("claude_code", "codex", "argon"):
            row = rows[(pipeline, "a@x.test")]
            assert row["status"] == "unknown" and "Intelligence" in row["status_reason"]
        assert _verdict(warehouse, "codex")[0] == "unknown"
        assert ("pi", "a@x.test") not in rows


def test_retiring_a_host_requires_a_last_report_and_its_session(warehouse):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    archived = now - timedelta(hours=8)
    first = archived - timedelta(hours=1)
    _inventory(warehouse, now, first_codex_at=first, archived_at=archived, last_seen_at=archived)
    scope = "a@x.test/host-alpha"

    def row():
        return _health(warehouse)[("codex", scope)]

    assert row()["status"] == "unknown" and "archived" in row()["status_reason"]
    _observe(warehouse, "codex", scope, newest_at=None, observed_at=first)
    assert row()["status"] == "unknown"
    _observe(warehouse, "codex", scope, newest_at=first, newest_id="session", observed_at=now)
    assert row()["status"] == "failing"
    _landed(warehouse, "codex", "session", first, device="host-alpha")
    assert (row()["status"], row()["ended_at"]) == ("ended", archived)
    assert "archived" in row()["status_reason"]
    status, reason = _verdict(warehouse, "codex")
    assert status == "ended" and "archived" in reason and "wiped" not in reason
    warehouse._command("UPDATE @intelligence_hosts SET archived_at = to_timestamp(0), lifecycle = 'retired',"
                       " retired_at = %s", (archived,))
    assert row()["status"] == "ended" and "retired" in row()["status_reason"]
    warehouse._command("UPDATE @intelligence_hosts SET retired_at = to_timestamp(0), lifecycle = 'lost'")
    warehouse._command("UPDATE @source_upstream_observations SET observed_at = %s", (archived,))
    assert row()["status"] == "unknown"


@pytest.mark.parametrize("closure", ["archived_at", "removed_at"])
def test_final_look_must_cover_the_last_possible_write(warehouse, closure):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    closed = now - timedelta(hours=9)
    session = closed - timedelta(hours=1)
    scope = "a@x.test/host-alpha"
    look = closed - timedelta(minutes=2)
    _inventory(warehouse, now, first_codex_at=session, last_seen_at=look,
               offline_observed_at=look + timedelta(minutes=1), **{closure: closed})

    def row():
        return _health(warehouse)[("codex", scope)]

    assert row()["status"] == "unknown" and closure[:-3] in row()["status_reason"]
    _observe(warehouse, "codex", scope, newest_at=session, newest_id="one", observed_at=look)
    assert row()["status"] == "failing"
    _landed(warehouse, "codex", "one", session, device="host-alpha")
    assert (row()["status"], row()["ended_at"]) == ("ended", closed)
    assert closure[:-3] in row()["status_reason"]
    warehouse._command("UPDATE @intelligence_hosts SET last_seen_at = %s", (closed + timedelta(minutes=1),))
    assert row()["status"] == "unknown"
    _observe(warehouse, "codex", scope, newest_at=session, newest_id="one", observed_at=now)
    assert row()["status"] == "ended"


def test_first_laptop_report_can_wait_for_a_wake_but_only_for_four_days(warehouse):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    first = now - timedelta(hours=7)
    asleep = first + timedelta(minutes=4)
    _inventory(warehouse, now, first_claude_at=first, intermittent=1, last_seen_at=asleep)

    def row():
        return _health(warehouse)[("claude_code", "a@x.test/host-alpha")]

    assert (row()["status"], row()["away_since"], row()["observed_at"]) == ("away", asleep, None)
    assert "asleep" in row()["status_reason"] and "host-alpha" in row()["status_reason"]
    assert _verdict(warehouse, "claude_code")[0] == "away"
    warehouse._command("UPDATE @intelligence_hosts SET last_seen_at = %s", (now,))
    assert row()["status"] == "unknown"
    warehouse._command("UPDATE @intelligence_hosts SET claude_grace_at = %s", (now - timedelta(minutes=3),))
    assert row()["status"] == "away" and "woke" in row()["status_reason"]
    warehouse._command("UPDATE @intelligence_hosts SET claude_grace_at = %s", (now - timedelta(minutes=17),))
    assert row()["status"] == "unknown"
    old = now - timedelta(days=5)
    warehouse._command("UPDATE @intelligence_hosts SET first_claude_at = %s, last_seen_at = %s,"
                       " claude_grace_at = to_timestamp(0)", (old, old))
    assert row()["status"] == "unknown" and "4 days" in row()["status_reason"]


def _lost_copy(finished_at, provider="codex", session="one") -> dict:
    return {"provider": provider, "run_id": "run", "session_id": session, "state": "lost",
            "started_at": (finished_at - timedelta(minutes=30)).isoformat(), "finished_at": finished_at.isoformat()}


def _set_lost_copies(wh, *copies) -> None:
    wh._command("UPDATE @intelligence_hosts SET uncopied_sessions = %s::jsonb", (json.dumps(copies),))


def test_container_grace_begins_only_when_the_host_has_the_file(warehouse):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    first = now - timedelta(hours=2)
    _inventory(warehouse, now, first_codex_at=first, codex_copy_state="pending")

    def row():
        return _health(warehouse)[("codex", "a@x.test/host-alpha")]

    assert row()["status"] == "ok" and "waiting" in row()["status_reason"]
    assert row()["uncopied_since"] is None
    warehouse._command("UPDATE @intelligence_hosts SET codex_copy_state = ''")
    _set_lost_copies(warehouse, _lost_copy(now - timedelta(minutes=20)))
    assert row()["status"] == "unknown" and "finished without" in row()["status_reason"]
    _set_lost_copies(warehouse)
    warehouse._command("UPDATE @intelligence_hosts SET codex_available_at = %s", (now - timedelta(minutes=10),))
    assert row()["status"] == "ok" and "copied" in row()["status_reason"] and "15 minutes" in row()["status_reason"]
    # The first copy is inside its grace; another session's lost copy is not.
    _set_lost_copies(warehouse, _lost_copy(now - timedelta(minutes=20)))
    assert row()["status"] == "unknown" and "finished without" in row()["status_reason"]
    _set_lost_copies(warehouse)
    warehouse._command("UPDATE @intelligence_hosts SET codex_available_at = %s", (now - timedelta(minutes=20),))
    assert row()["status"] == "unknown" and "never reported" in row()["status_reason"]


@pytest.mark.parametrize("reported", [False, True])
@pytest.mark.parametrize(("pipeline", "tool"), [("claude_code", "claude"), ("codex", "codex"), ("argon", "antigravity")])
def test_the_wait_for_a_first_container_copy_has_a_limit(warehouse, pipeline, tool, reported):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    scope = "a@x.test/host-alpha"
    _inventory(warehouse, now, **{f"{tool}_copy_state": "pending"})
    if reported:
        _observe(warehouse, pipeline, scope, newest_at=None, observed_at=now)

    def row(first):
        warehouse._command(f"UPDATE @intelligence_hosts SET first_{tool}_at = %s", (first,))
        return _health(warehouse)[(pipeline, scope)]

    assert row(now - FIRST_CONTAINER_COPY_LIMIT + timedelta(minutes=2))["status"] == "ok"
    late = now - FIRST_CONTAINER_COPY_LIMIT - timedelta(minutes=1)
    past = row(late)
    assert (past["status"], past["uncopied_since"]) == ("unknown", late)
    assert "host host-alpha" in past["status_reason"] and "within 6 hours" in past["status_reason"]


def test_a_lost_container_copy_shows_on_a_host_that_reports(warehouse):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    scope = "a@x.test/host-alpha"
    long_ago, finished = now - timedelta(days=3), now - timedelta(hours=1)
    _inventory(warehouse, now, first_codex_at=long_ago, codex_available_at=long_ago,
               first_claude_at=long_ago, claude_available_at=long_ago)
    for pipeline in ("claude_code", "codex"):
        _observe(warehouse, pipeline, scope, newest_at=None, observed_at=now)
    before = _health(warehouse)
    assert before[("codex", scope)]["status"] == "ok" and before[("codex", scope)]["status_reason"] is None

    _set_lost_copies(warehouse, _lost_copy(now, session="two"), _lost_copy(finished))
    rows = _health(warehouse)
    row = rows[("codex", scope)]
    assert (row["status"], row["uncopied_since"]) == ("unknown", finished)
    assert "host host-alpha: 2 container sessions finished without" in row["status_reason"]
    assert f"{finished:%Y-%m-%d %H:%M} UTC" in row["status_reason"]
    assert _verdict(warehouse, "codex") == ("unknown", f"{scope}: {row['status_reason']}")
    # The other tool on the same host is judged on its own.
    assert rows[("claude_code", scope)]["status"] == "ok"

    # A fault the comparison finds is worse, and both are named.
    _observe(warehouse, "codex", scope, newest_at=long_ago, newest_id="session", observed_at=now)
    row = _health(warehouse)[("codex", scope)]
    assert row["status"] == "failing" and "finished without" in row["status_reason"]
    _landed(warehouse, "codex", "session", long_ago, device="host-alpha")
    assert _health(warehouse)[("codex", scope)]["status"] == "unknown"
    _set_lost_copies(warehouse)
    row = _health(warehouse)[("codex", scope)]
    assert (row["status"], row["status_reason"], row["uncopied_since"]) == ("ok", None, None)


def test_a_lost_container_copy_is_not_excused_by_sleep_or_by_the_host_being_gone(warehouse):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    scope = "a@x.test/host-alpha"
    asleep = now - timedelta(hours=8)
    first = asleep - timedelta(hours=1)
    _inventory(warehouse, now, first_codex_at=first, codex_available_at=first, intermittent=1, last_seen_at=asleep)
    _landed(warehouse, "codex", "session", first, device="host-alpha")
    _observe(warehouse, "codex", scope, newest_at=first, newest_id="session", observed_at=asleep)

    def row():
        return _health(warehouse)[("codex", scope)]

    for closure, quiet in ((None, "away"), ("archived_at", "ended"), ("removed_at", "ended")):
        if closure:
            warehouse._command(
                "UPDATE @intelligence_hosts SET intermittent = 0, offline_observed_at = %s,"
                " archived_at = to_timestamp(0), removed_at = to_timestamp(0)", (asleep + timedelta(minutes=1),))
            warehouse._command(
                f"UPDATE @intelligence_hosts SET {closure} = %s", (now - timedelta(hours=7),))
        _set_lost_copies(warehouse)
        assert row()["status"] == quiet
        _set_lost_copies(warehouse, _lost_copy(first))
        lost = row()
        assert (lost["status"], lost["away_since"], lost["ended_at"]) == ("unknown", None, None)
        assert "finished without" in lost["status_reason"]


def test_the_agent_sources_state_the_container_copy_limits():
    for pipeline in ("claude_code", "codex", "argon"):
        basis = PIPELINES_BY_ID[pipeline].data_basis
        assert "may take 6 hours from the first container output" in basis
        assert "15 minutes after its run finished" in basis


def test_the_detector_view_builds_on_a_host_table_from_before_container_sessions(warehouse):
    _provision_everything(warehouse)
    warehouse._command("DROP VIEW @marts_ops_source_upstream_health")
    warehouse._command("ALTER TABLE @intelligence_hosts DROP COLUMN uncopied_sessions")
    warehouse.ensure_source_upstream_health_view_if_possible()
    assert warehouse._relation_exists("marts_ops_source_upstream_health")


def test_intermittent_host_with_a_previous_report_can_sleep(warehouse):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    asleep = now - timedelta(hours=8)
    _inventory(warehouse, now, first_codex_at=asleep, intermittent=1, last_seen_at=asleep)
    scope = "a@x.test/host-alpha"
    _observe(warehouse, "codex", scope, newest_at=None, observed_at=asleep)
    assert _health(warehouse)[("codex", scope)]["status"] == "away"


def test_mac_screenshot_coverage_is_independent_of_screenshot_arrivals(warehouse):
    _provision_everything(warehouse)
    now = warehouse._query("SELECT now()")[0][0]
    scope = "a@x.test/mac-laptop"
    _observe(warehouse, "browser_history", scope, newest_at=None, observed_at=now - timedelta(days=2))
    _observe(warehouse, "mac_screenshots", "a@x.test/mac-desktop", newest_at=None, observed_at=now)
    _observe(warehouse, "mac_screenshots", "b@x.test/mac-laptop", newest_at=None, observed_at=now)
    row = _health(warehouse)[("mac_screenshots", scope)]
    assert (row["status"], row["observed_at"], row["landed"]) == ("unknown", None, 0)
    assert "mac-laptop" in row["status_reason"] and "never" in row["status_reason"]
    assert _verdict(warehouse, "mac_screenshots") == ("unknown", f"{scope}: {row['status_reason']}")
    _observe(warehouse, "mac_screenshots", scope, newest_at=None, observed_at=now)
    assert _verdict(warehouse, "mac_screenshots")[0] == "ok"


def test_a_sleeping_laptop_is_away_and_the_pipeline_is_judged_on_its_other_hosts(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    asleep_at = now - timedelta(hours=30)
    for pipeline in ("claude_code", "codex", "pi", "argon"):
        _observe(warehouse, pipeline, f"a@x.test/{LAPTOP}", newest_at=None, observed_at=asleep_at)
        _observe(warehouse, pipeline, f"a@x.test/{SERVER}", newest_at=None, observed_at=now)
    # The laptop's last minutes awake are not a sign that it is awake now.
    _signs(warehouse, "screen_timelapse", LAPTOP, asleep_at - timedelta(minutes=20), asleep_at + timedelta(minutes=10))
    rows = _health(warehouse)
    since = f"{asleep_at:%Y-%m-%d %H:%M} UTC"
    for pipeline in ("claude_code", "codex", "pi", "argon"):
        laptop = rows[(pipeline, f"a@x.test/{LAPTOP}")]
        assert (laptop["status"], laptop["away_since"]) == ("away", asleep_at), pipeline
        assert LAPTOP in laptop["status_reason"] and since in laptop["status_reason"]
        assert "4 days" in laptop["status_reason"]
        server = rows[(pipeline, f"a@x.test/{SERVER}")]
        assert (server["status"], server["away_since"], server["status_reason"]) == ("ok", None, None)
    status, reason = _verdict(warehouse, "claude_code")
    assert status == "ok"
    # Judged without the laptop, and saying so.
    assert LAPTOP in reason and since in reason and "other hosts" in reason

    # A server that has a real problem is not covered by the laptop's absence.
    _observe(warehouse, "codex", f"a@x.test/{SERVER}", newest_at=now - timedelta(hours=3),
             newest_id="s1", observed_at=now + timedelta(seconds=1))
    assert _verdict(warehouse, "codex")[0] == "late"


def test_a_laptop_that_is_back_is_judged_like_any_host(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    scope = f"a@x.test/{LAPTOP}"
    asleep_at = now - timedelta(hours=10)
    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=asleep_at)
    assert _health(warehouse)[("claude_code", scope)]["status"] == "away"

    # Awake for a minute: another uploader ran first, and this one, which runs
    # every five minutes, has not had its turn.
    woke_at = now - timedelta(minutes=1)
    _signs(warehouse, "screen_timelapse", LAPTOP, woke_at)
    row = _health(warehouse)[("claude_code", scope)]
    assert row["status"] == "away"
    assert f"woke at {woke_at:%Y-%m-%d %H:%M} UTC" in row["status_reason"]
    assert "15 minutes" in row["status_reason"]

    # Back: its own look returns, and nothing about the absence is left behind.
    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=now)
    row = _health(warehouse)[("claude_code", scope)]
    assert (row["status"], row["away_since"], row["status_reason"]) == ("ok", None, None)
    assert _verdict(warehouse, "claude_code") == ("ok", None)

    # Back, but what it now says it holds never arrives.
    _observe(warehouse, "claude_code", scope, newest_at=now - timedelta(hours=2), newest_id="s1",
             observed_at=now + timedelta(seconds=1))
    assert _health(warehouse)[("claude_code", scope)]["status"] == "late"


def test_a_laptop_that_never_comes_back_is_flagged_past_the_longest_absence_allowed(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    scope = f"a@x.test/{LAPTOP}"
    _observe(warehouse, "claude_code", f"a@x.test/{SERVER}", newest_at=None, observed_at=now)
    _observe(warehouse, "claude_code", scope, newest_at=None,
             observed_at=now - LAPTOP_MAX_AWAY + timedelta(minutes=5))
    assert _health(warehouse)[("claude_code", scope)]["status"] == "away"

    gone_at = now - LAPTOP_MAX_AWAY - timedelta(minutes=5)
    warehouse._command("UPDATE @source_upstream_observations SET observed_at = %s WHERE scope = %s", (gone_at, scope))
    row = _health(warehouse)[("claude_code", scope)]
    assert (row["status"], row["away_since"]) == ("unknown", None)
    since = f"{gone_at:%Y-%m-%d %H:%M} UTC"
    assert LAPTOP in row["status_reason"] and since in row["status_reason"]
    assert "longer than the 4 days" in row["status_reason"]
    # The healthy server no longer covers for it.
    status, reason = _verdict(warehouse, "claude_code")
    assert status == "unknown"
    assert since in reason and "longer than the 4 days" in reason


@pytest.mark.parametrize("evidence", ["another uploader", "one sparse uploader", "screenshots", "another observation", "one heartbeat"])
def test_an_awake_laptop_with_a_silent_uploader_is_not_away(warehouse, evidence):
    """Any other sign of life says the lid is open, so the silence is a fault."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    scope = f"a@x.test/{LAPTOP}"
    _observe(warehouse, "claude_code", f"a@x.test/{SERVER}", newest_at=None, observed_at=now)
    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=now - timedelta(hours=24))
    if evidence == "another uploader":
        _signs(warehouse, "codex", LAPTOP, *_every(5, start=now - timedelta(minutes=20), end=now))
    elif evidence == "one sparse uploader":
        # Two signs, further apart than any schedule on the laptop.
        _signs(warehouse, "screen_timelapse", LAPTOP, now - timedelta(minutes=45), now)
    elif evidence == "screenshots":
        for moment in _every(1, start=now - timedelta(minutes=20), end=now):
            warehouse._command(
                "INSERT INTO @screen_timelapse_screenshots (device, captured_at, display_index)"
                " VALUES (%s, %s, 1)", (LAPTOP, moment))
    elif evidence == "another observation":
        _observe(warehouse, "codex", scope, newest_at=None, observed_at=now)
    else:
        warehouse._command(
            "INSERT INTO @uploader_heartbeats (pipeline, device, ran_at, status, updated_at, sync_version)"
            " VALUES ('screen_timelapse', %s, %s, 'ok', %s, 1)", (LAPTOP, now, now))
    row = _health(warehouse)[("claude_code", scope)]
    assert (row["status"], row["away_since"]) == ("unknown", None)
    assert "awake" in row["status_reason"] and f"{now:%Y-%m-%d %H:%M} UTC" in row["status_reason"]
    status, reason = _verdict(warehouse, "claude_code")
    assert status == "unknown"
    assert "awake" in reason


def _signs_only(wh, pipeline: str, *moments: datetime) -> None:
    """Replace every sign of life the laptop has shown with these."""
    wh._command("DELETE FROM @uploader_heartbeat_history WHERE device = %s", (LAPTOP,))
    wh._command("DELETE FROM @uploader_heartbeats WHERE device = %s", (LAPTOP,))
    _signs(wh, pipeline, LAPTOP, *moments)


@pytest.mark.parametrize(
    ("pipeline", "grace_minutes"), [("claude_code", 15), ("argon", 15), ("browser_history", 25)]
)
def test_a_silent_uploader_is_flagged_by_the_clock_once_its_own_turn_has_passed(warehouse, pipeline, grace_minutes):
    """The grace runs from the first sign of life, however few follow it."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    scope = f"a@x.test/{LAPTOP}"
    _observe(warehouse, pipeline, scope, newest_at=None, observed_at=now - timedelta(hours=26))
    inside, past = timedelta(minutes=grace_minutes - 1), timedelta(minutes=grace_minutes + 1)
    for woke_at, later, expected in (
        (now - inside, (), "away"),
        (now - inside, (now,), "away"),
        (now - past, (), "unknown"),
        (now - past, (now,), "unknown"),
    ):
        _signs_only(warehouse, "screen_timelapse", woke_at, *later)
        row = _health(warehouse)[(pipeline, scope)]
        assert row["status"] == expected, (woke_at, later)
        assert f"{woke_at:%Y-%m-%d %H:%M} UTC" in row["status_reason"]


@pytest.mark.parametrize("gap_minutes", [21, 30, 45, 59])
def test_sparse_signs_flag_a_silent_uploader_as_fast_as_dense_ones(warehouse, gap_minutes):
    """Signs further apart than twenty minutes once counted for two minutes
    each, which hid a silent uploader for hours."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    scope = f"a@x.test/{LAPTOP}"
    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=now - timedelta(hours=26))
    woke_at = now - timedelta(hours=5)
    signs = _every(gap_minutes, start=woke_at, end=now)
    # The state as it was at each moment: every sign and the look moved back.
    for minutes, expected in ((14, "away"), (16, "unknown"), (gap_minutes + 1, "unknown"), (150, "unknown"), (290, "unknown")):
        ago = now - (woke_at + timedelta(minutes=minutes))
        _signs_only(warehouse, "screen_timelapse", *(at + ago for at in signs if at + ago <= now))
        row = _health(warehouse)[("claude_code", scope)]
        assert row["status"] == expected, minutes


def test_only_a_wake_that_was_brief_and_is_over_leaves_the_laptop_away(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    scope = f"a@x.test/{LAPTOP}"
    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=now - timedelta(hours=26))

    def status() -> str:
        return _health(warehouse)[("claude_code", scope)]["status"]

    # Two wakes of a few minutes in the night, hours ago.
    night = [now - timedelta(hours=h, minutes=m) for h in (20, 15) for m in (4, 0)]
    _signs_only(warehouse, "screen_timelapse", *night)
    row = _health(warehouse)[("claude_code", scope)]
    assert row["status"] == "away"
    assert "briefly" in row["status_reason"]
    # The same wake while it may still be going on is given no such benefit.
    _signs_only(warehouse, "screen_timelapse", *night, now - timedelta(minutes=50))
    assert status() == "unknown"
    _signs_only(warehouse, "screen_timelapse", *night, now - LAPTOP_WAKE_GAP - timedelta(minutes=1))
    assert status() == "away"
    # Nor does an old brief wake explain another uploader that looked just now.
    _observe(warehouse, "codex", scope, newest_at=None, observed_at=now)
    assert status() == "unknown"
    warehouse._command("DELETE FROM @source_upstream_observations WHERE pipeline = 'codex'")
    # A wake that outlasted the grace stays a fault after the lid closes again,
    # until this uploader looks.
    long_wake = _every(5, start=now - timedelta(hours=9), end=now - timedelta(hours=8, minutes=40))
    _signs_only(warehouse, "screen_timelapse", *night, *long_wake)
    assert status() == "unknown"
    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=now - timedelta(hours=8, minutes=39))
    assert status() == "away"


def test_signs_of_life_from_another_device_do_not_wake_the_laptop(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    scope = f"a@x.test/{LAPTOP}"
    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=now - timedelta(hours=24))
    _observe(warehouse, "claude_code", f"a@x.test/{SERVER}", newest_at=None, observed_at=now)
    _signs(warehouse, "claude_code", SERVER, *_every(5, start=now - timedelta(hours=3), end=now))
    # Nor does a clock running ahead.
    _signs(warehouse, "screen_timelapse", LAPTOP, *_every(5, start=now + timedelta(hours=1), end=now + timedelta(hours=3)))
    assert _health(warehouse)[("claude_code", scope)]["status"] == "away"


def test_a_server_is_never_away(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    silent_at = now - timedelta(hours=2)
    _observe(warehouse, "claude_code", f"a@x.test/{SERVER}", newest_at=None, observed_at=silent_at)
    _observe(warehouse, "claude_code", f"a@x.test/{LAPTOP}", newest_at=None, observed_at=now)
    _observe(warehouse, "gmail", "a@x.test", newest_at=None, observed_at=silent_at)
    rows = _health(warehouse)
    for key in (("claude_code", f"a@x.test/{SERVER}"), ("gmail", "a@x.test")):
        assert (rows[key]["status"], rows[key]["away_since"]) == ("unknown", None)
        assert f"{silent_at:%Y-%m-%d %H:%M} UTC" in rows[key]["status_reason"]
    status, reason = _verdict(warehouse, "claude_code")
    assert status == "unknown"
    assert SERVER in reason


def test_an_item_the_laptop_was_already_failing_to_land_stays_late_while_it_sleeps(warehouse):
    """The laptop looked, for hours, at an item that never arrived. Closing the
    lid does not explain that."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    scope = f"a@x.test/{LAPTOP}"
    _observe(warehouse, "claude_code", scope, newest_at=now - timedelta(hours=15), newest_id="s1",
             observed_at=now - timedelta(hours=10))
    # Written minutes before the lid closed: the sleep explains this one.
    _observe(warehouse, "codex", scope, newest_at=now - timedelta(hours=10, minutes=5), newest_id="s2",
             observed_at=now - timedelta(hours=10))
    rows = _health(warehouse)
    assert rows[("claude_code", scope)]["status"] == "failing"
    assert "already" in rows[("claude_code", scope)]["status_reason"]
    assert rows[("codex", scope)]["status"] == "away"


def test_a_pipeline_only_the_laptop_feeds_says_nothing_is_being_observed(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    asleep_at = now - timedelta(hours=30)
    _observe(warehouse, "argon", f"a@x.test/{LAPTOP}", newest_at=None, observed_at=asleep_at)
    status, reason = _verdict(warehouse, "argon")
    assert status == "away"
    assert status not in DETECTOR_HEALTHY_STATUSES
    assert "nothing is being observed" in reason.lower()
    assert f"{asleep_at:%Y-%m-%d %H:%M} UTC" in reason

    # An uploader that was failing when the lid closed is a known fault.
    _signs(warehouse, "argon", LAPTOP, asleep_at, status="error")
    assert _verdict(warehouse, "argon")[0] == "failing"


def test_a_scope_without_a_device_belongs_to_the_laptop_only_if_no_other_host_feeds_it(warehouse):
    """X is observed per account; the heartbeats name the host that looks, which
    may be a laptop or not."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    asleep_at = now - timedelta(hours=12)
    for pipeline in ("x", "apple_notes"):
        _observe(warehouse, pipeline, "a@x.test", newest_at=None, observed_at=asleep_at)
    # Nobody said who looks: silence stays loud.
    assert _health(warehouse)[("x", "a@x.test")]["status"] == "unknown"
    _signs(warehouse, "x", LAPTOP, asleep_at)
    _signs(warehouse, "apple_notes", SERVER, asleep_at)
    rows = _health(warehouse)
    assert rows[("x", "a@x.test")]["status"] == "away"
    assert rows[("apple_notes", "a@x.test")]["status"] == "unknown"
    assert "nothing is being observed" in _verdict(warehouse, "x")[1].lower()
    _signs(warehouse, "x", SERVER, asleep_at)
    assert _health(warehouse)[("x", "a@x.test")]["status"] == "unknown"


def test_away_is_left_out_of_the_fold_but_never_reads_as_health():
    assert worst_detector_status(["away", "ok"]) == "ok"
    assert worst_detector_status(["away", "quiet"]) == "quiet"
    assert worst_detector_status(["ok", "away", "late"]) == "late"
    assert worst_detector_status(["unknown", "away"]) == "unknown"
    assert worst_detector_status(["away", "away"]) == "away"
    assert "away" not in DETECTOR_HEALTHY_STATUSES
    assert blind_detector_status("away", state_error_rows=1, state_attention_rows=0) == "failing"
    assert blind_detector_status("away", state_error_rows=0, state_attention_rows=0) == "away"


# --- a wiped dev box is ended, not unknown --------------------------------------------
#
# Intelligence's burst dev boxes upload agent sessions under their own names and
# are wiped within a day. The evidence that one ended is Intelligence's own
# record of it, never its name or its silence.

BOX = "example-devbox-20260101-abcdef"


def _box(wh, name: str = BOX, *, account: str = "a@x.test", state: str = "deleted", **moments) -> None:
    """Intelligence's record of a box; a deleted one was wiped unless told otherwise."""
    columns = {"account": account, "host_name": name, "devbox_id": name, "state": state,
               "delete_reason": "hard_lifetime" if state == "deleted" else "",
               "ingested_at": datetime.now(tz=UTC), "sync_version": 1, **moments}
    names = ", ".join(columns)
    wh._command(
        f"INSERT INTO @intelligence_devboxes ({names}) VALUES ({', '.join(['%s'] * len(columns))})"
        f" ON CONFLICT (account, host_name) DO UPDATE SET {', '.join(f'{c} = EXCLUDED.{c}' for c in columns)}",
        tuple(columns.values()),
    )


def _wiped(at: datetime) -> dict[str, datetime]:
    """A teardown that ended at ``at``: last upload, wipe, proof, deletion."""
    return {
        "last_active_at": at - timedelta(minutes=24),
        "final_upload_started_at": at - timedelta(minutes=22),
        "wiping_started_at": at - timedelta(minutes=20),
        "wipe_verified_at": at - timedelta(minutes=1),
        "deleted_at": at,
    }


def _landed(wh, pipeline: str, session: str, at: datetime, *, device: str = BOX) -> None:
    wh._command(
        f"INSERT INTO @{pipeline}_events (source, account, device, session_id, event_uuid, seq, occurred_at)"
        " VALUES (%s, 'a@x.test', %s, %s, %s, 1, %s)",
        (pipeline, device, session, f"{session}-1", at),
    )


def test_a_live_dev_box_is_judged_like_a_server(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    scope = f"a@x.test/{BOX}"
    _box(warehouse, state="ready", last_active_at=now)
    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=now)
    row = _health(warehouse)[("claude_code", scope)]
    assert (row["status"], row["status_reason"], row["ended_at"]) == ("ok", None, None)
    # What it says it holds never arrives.
    _observe(warehouse, "claude_code", scope, newest_at=now - timedelta(hours=2), newest_id="s1",
             observed_at=now + timedelta(seconds=1))
    assert _health(warehouse)[("claude_code", scope)]["status"] == "late"


@pytest.mark.parametrize("state", ["ready", "draining", "wiping", "deleting", "failed", None])
def test_a_silent_dev_box_that_was_not_wiped_is_flagged(warehouse, state):
    """Alive, on its way out, or unknown to Intelligence: silence is a fault."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    scope, silent_at = f"a@x.test/{BOX}", now - timedelta(hours=9)
    if state:
        _box(warehouse, state=state, last_active_at=now)
    for pipeline in ("claude_code", "argon"):
        _observe(warehouse, pipeline, f"a@x.test/{SERVER}", newest_at=None, observed_at=now)
        _observe(warehouse, pipeline, scope, newest_at=None, observed_at=silent_at)
        row = _health(warehouse)[(pipeline, scope)]
        assert (row["status"], row["ended_at"]) == ("unknown", None)
        assert f"{silent_at:%Y-%m-%d %H:%M} UTC" in row["status_reason"]
        if state:
            assert f"not recorded as wiped: Intelligence had it {state}" in row["status_reason"]
        assert _verdict(warehouse, pipeline)[0] == "unknown"


def test_an_item_a_live_box_was_failing_to_land_stays_late_when_it_goes_silent(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    scope = f"a@x.test/{BOX}"
    _box(warehouse, state="ready", last_active_at=now)
    _observe(warehouse, "claude_code", scope, newest_at=now - timedelta(hours=15), newest_id="s1",
             observed_at=now - timedelta(hours=10))
    row = _health(warehouse)[("claude_code", scope)]
    assert row["status"] == "failing"
    assert "silent since" in row["status_reason"]


def test_a_wiped_box_with_everything_landed_is_ended_and_its_pipeline_is_judged_without_it(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    ended_at = now - timedelta(days=40)
    newest = ended_at - timedelta(minutes=25)
    for pipeline in ("claude_code", "argon"):
        _observe(warehouse, pipeline, f"a@x.test/{SERVER}", newest_at=None, observed_at=now)
        for box in (BOX, "example-devbox-20260102-fedcba"):
            _box(warehouse, box, **_wiped(ended_at))
            _landed(warehouse, pipeline, f"{pipeline}-{box}", newest, device=box)
            _observe(warehouse, pipeline, f"a@x.test/{box}", newest_at=newest, newest_id=f"{pipeline}-{box}",
                     observed_at=ended_at - timedelta(minutes=21))
        row = _health(warehouse)[(pipeline, f"a@x.test/{BOX}")]
        assert (row["status"], row["landed"], row["ended_at"], row["away_since"]) == ("ended", 1, ended_at, None)
        assert f"dev box {BOX} was wiped at {ended_at:%Y-%m-%d %H:%M} UTC" in row["status_reason"]
        assert _verdict(warehouse, pipeline) == ("ok", "2 wiped dev boxes left out")
    # Another host's silence is no longer lost behind the boxes.
    warehouse._command("UPDATE @source_upstream_observations SET observed_at = %s WHERE scope = %s",
                       (now - timedelta(hours=9), f"a@x.test/{SERVER}"))
    status, reason = _verdict(warehouse, "claude_code")
    assert status == "unknown"
    assert SERVER in reason and BOX not in reason
    # Nothing was deleted to get here.
    assert warehouse._query("SELECT count(*) FROM @source_upstream_observations")[0][0] == 6


@pytest.mark.parametrize(("missing_hours", "expected"), [(2, "late"), (30, "failing")])
def test_a_wiped_box_whose_last_item_never_landed_stays_late_then_failing(warehouse, missing_hours, expected):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    ended_at = now - timedelta(hours=missing_hours) + timedelta(minutes=30)
    scope = f"a@x.test/{BOX}"
    _box(warehouse, **_wiped(ended_at))
    _observe(warehouse, "claude_code", f"a@x.test/{SERVER}", newest_at=None, observed_at=now)
    _observe(warehouse, "claude_code", scope, newest_at=now - timedelta(hours=missing_hours), newest_id="s1",
             observed_at=ended_at - timedelta(minutes=21))
    row = _health(warehouse)[("claude_code", scope)]
    assert (row["status"], row["ended_at"]) == (expected, None)
    assert "wiped" in row["status_reason"] and "not in PDW" in row["status_reason"]
    status, reason = _verdict(warehouse, "claude_code")
    assert status == expected
    assert BOX in reason


def test_a_box_last_seen_before_it_stopped_writing_is_flagged_until_its_rescued_copy_arrives(warehouse):
    """Its newest KNOWN item landed, but nobody looked at what it wrote after."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    ended_at = now - timedelta(hours=8)
    scope = f"a@x.test/{BOX}"
    known, rescued = ended_at - timedelta(hours=2), ended_at - timedelta(minutes=25)
    _box(warehouse, **_wiped(ended_at))
    _landed(warehouse, "claude_code", "s1", known)
    _observe(warehouse, "claude_code", scope, newest_at=known, newest_id="s1", observed_at=known)
    row = _health(warehouse)[("claude_code", scope)]
    assert (row["status"], row["landed"], row["ended_at"]) == ("unknown", 1, None)
    assert "sessions may be missing" in row["status_reason"]
    assert _verdict(warehouse, "claude_code")[0] == "unknown"

    # The copy of its disk is uploaded under its name, hours after the end. Its
    # newest session is on its way, then late, then here.
    _observe(warehouse, "claude_code", scope, newest_at=rescued, newest_id="s2", observed_at=now - timedelta(minutes=1))
    row = _health(warehouse)[("claude_code", scope)]
    assert row["status"] == "failing"
    assert "sessions may be missing" not in row["status_reason"]
    _landed(warehouse, "claude_code", "s2", rescued)
    row = _health(warehouse)[("claude_code", scope)]
    assert (row["status"], row["ended_at"]) == ("ended", ended_at)


def test_when_a_box_could_last_write_depends_on_why_it_was_wiped(warehouse):
    """An idle box had stopped working an hour before. Any other was working
    until its teardown, so an earlier look proves nothing about its end."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    ended_at = now - timedelta(hours=8)
    active_at = ended_at - timedelta(minutes=80)
    scope = f"a@x.test/{BOX}"
    teardown = {**_wiped(ended_at), "last_active_at": active_at}
    epoch = datetime(1970, 1, 1, tzinfo=UTC)

    def status(looked_at: datetime, **box) -> str:
        warehouse._command("DELETE FROM @source_upstream_observations")
        _box(warehouse, **{**teardown, **box})
        _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=looked_at)
        return _health(warehouse)[("claude_code", scope)]["status"]

    assert status(active_at + DEVBOX_ACTIVITY_MARGIN, delete_reason="idle") == "ended"
    assert status(active_at, delete_reason="idle") == "unknown"
    looked_at = active_at + timedelta(minutes=10)
    assert status(looked_at) == "unknown"
    assert status(teardown["final_upload_started_at"]) == "ended"
    # A box wiped with no final upload asked for: only a look after its wipe began.
    assert status(teardown["final_upload_started_at"], final_upload_started_at=epoch) == "unknown"
    assert status(teardown["wiping_started_at"], final_upload_started_at=epoch) == "ended"
    assert status(looked_at, final_upload_started_at=epoch, wiping_started_at=epoch) == "unknown"


def test_a_box_record_that_does_not_prove_the_end_never_reads_ended(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    ended_at = now - timedelta(hours=20)
    scope, looked_at = f"a@x.test/{BOX}", now - timedelta(hours=9)
    epoch = datetime(1970, 1, 1, tzinfo=UTC)

    def row() -> dict:
        return _health(warehouse)[("claude_code", scope)]

    _observe(warehouse, "claude_code", scope, newest_at=None, observed_at=looked_at)
    _box(warehouse, **{**_wiped(ended_at), "wipe_verified_at": epoch})
    assert row()["status"] == "unknown"
    # Another account's box of that name says nothing about this one.
    warehouse._command("DELETE FROM @intelligence_devboxes")
    _box(warehouse, account="b@x.test", **_wiped(ended_at))
    assert row()["status"] == "unknown"
    # It wrote something after the wipe Intelligence recorded, so it is not gone.
    _box(warehouse, **_wiped(ended_at))
    assert row()["status"] == "ended"
    _landed(warehouse, "claude_code", "s1", ended_at + timedelta(hours=1))
    _observe(warehouse, "claude_code", scope, newest_at=ended_at + timedelta(hours=1), newest_id="s1",
             observed_at=looked_at + timedelta(seconds=1))
    assert row()["status"] == "unknown"
    assert "before its newest item" in row()["status_reason"]


def test_a_box_record_never_changes_how_a_server_or_the_laptop_is_judged(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    _box(warehouse, **_wiped(now - timedelta(hours=20)))
    _box(warehouse, LAPTOP, **_wiped(now - timedelta(hours=20)))
    _observe(warehouse, "claude_code", f"a@x.test/{SERVER}", newest_at=now - timedelta(hours=15), newest_id="s1",
             observed_at=now - timedelta(hours=9))
    _observe(warehouse, "claude_code", f"a@x.test/{LAPTOP}", newest_at=None, observed_at=now - timedelta(hours=9))
    rows = _health(warehouse)
    server, laptop = (rows[("claude_code", f"a@x.test/{device}")] for device in (SERVER, LAPTOP))
    assert (server["status"], laptop["status"]) == ("unknown", "away")
    assert server["status_reason"].startswith("not observed since")
    assert laptop["ended_at"] is None


def test_a_pipeline_only_wiped_boxes_fed_says_nothing_is_being_observed(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    ended_at = now - timedelta(hours=8)
    _box(warehouse, **_wiped(ended_at))
    _observe(warehouse, "argon", f"a@x.test/{BOX}", newest_at=None, observed_at=ended_at)
    status, reason = _verdict(warehouse, "argon")
    assert status == "ended"
    assert status not in DETECTOR_HEALTHY_STATUSES
    assert reason.startswith("nothing is being observed, every host is a wiped dev box")
    assert BOX in reason
    # Beside a sleeping laptop there is still nobody looking.
    _observe(warehouse, "argon", f"a@x.test/{LAPTOP}", newest_at=None, observed_at=now - timedelta(hours=9))
    status, reason = _verdict(warehouse, "argon")
    assert status == "away"
    assert reason.startswith("nothing is being observed, every host is away or a wiped dev box")


def test_ended_is_left_out_of_the_fold_but_never_reads_as_health():
    assert worst_detector_status(["ended", "ok"]) == "ok"
    assert worst_detector_status(["ended", "unknown", "ok"]) == "unknown"
    assert worst_detector_status(["ended", "away"]) == "away"
    assert worst_detector_status(["ended", "ended"]) == "ended"
    assert "ended" not in DETECTOR_HEALTHY_STATUSES
    assert blind_detector_status("ended", state_error_rows=1, state_attention_rows=0) == "failing"
    assert blind_detector_status("ended", state_error_rows=0, state_attention_rows=0) == "ended"


def test_a_laptop_may_be_away_longer_than_it_may_go_unobserved():
    assert LAPTOP_MAX_AWAY > LAPTOP_OBSERVATION_INTERVAL
    # A laptop that wakes is given one run of the silent uploader's own schedule.
    assert upstream_check("claude_code").laptop_grace == timedelta(minutes=15)
    assert upstream_check("browser_history").laptop_grace == timedelta(minutes=25)
    for check in SOURCE_UPSTREAM_CHECKS:
        assert check.laptop_grace < LAPTOP_WAKE_GAP, check.pipeline
    for check in SOURCE_UPSTREAM_CHECKS:
        for device, interval in check.device_observation_intervals:
            assert device in LAPTOP_DEVICES and interval < LAPTOP_MAX_AWAY, check.pipeline


def test_muse_is_judged_at_its_vms_wake_rate_and_still_goes_blind_when_it_stops(warehouse):
    """Muse's uploader runs only while its VM is awake, so a day's sleep is not
    a detector that stopped looking; longer than a day and a margin is."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    for device, asleep in (("napping", 24), ("stopped", 27)):
        _observe(warehouse, "muse", f"a@x.test/{device}", newest_at=None, observed_at=now - timedelta(hours=asleep))
    # Awake and looking, but the newest line it named never landed.
    _observe(warehouse, "muse", "a@x.test/stuck", newest_at=now - timedelta(hours=2), newest_id="s1", observed_at=now)
    # Muse Code is a CLI on Zach's own hosts, not on Muse's VM.
    _observe(warehouse, "muse_code", "a@x.test/host-a", newest_at=None, observed_at=now - timedelta(hours=7))
    rows = _health(warehouse)
    assert rows[("muse", "a@x.test/napping")]["status"] == "ok"
    assert rows[("muse", "a@x.test/stopped")]["status"] == "unknown"
    assert rows[("muse", "a@x.test/stuck")]["status"] == "late"
    assert rows[("muse_code", "a@x.test/host-a")]["status"] == "unknown"


def test_only_the_claude_desktop_account_being_polled_is_checked(warehouse):
    """The poller watches whichever account's session was pushed last. The
    account it left kept an observation nobody would ever refresh, which read
    ``unknown`` for good and coloured the whole pipeline."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    _observe(warehouse, "claude_desktop", "old@x.test", newest_at=None, observed_at=now - timedelta(days=30))
    _observe(warehouse, "claude_desktop", "new@x.test", newest_at=None, observed_at=now - timedelta(minutes=5))
    # Every other source watches all its scopes: a silent one stays loud.
    _observe(warehouse, "gmail", "old@x.test", newest_at=None, observed_at=now - timedelta(days=30))
    _observe(warehouse, "gmail", "new@x.test", newest_at=None, observed_at=now)

    def statuses(pipeline: str) -> dict[str, str]:
        return {scope: row["status"] for (name, scope), row in _health(warehouse).items() if name == pipeline}

    assert statuses("claude_desktop") == {"new@x.test": "ok"}
    assert statuses("gmail") == {"old@x.test": "unknown", "new@x.test": "ok"}
    # Not checked is not deleted.
    assert warehouse._query(
        "SELECT count(*) FROM @source_upstream_observations WHERE pipeline = 'claude_desktop'"
    )[0][0] == 2

    # The poller stops: the account it polled last goes blind, and the retired
    # one does not come back in its place.
    warehouse._command(
        "UPDATE @source_upstream_observations SET observed_at = %s WHERE pipeline = 'claude_desktop' AND scope = %s",
        (now - timedelta(hours=2), "new@x.test"),
    )
    assert statuses("claude_desktop") == {"new@x.test": "unknown"}


def test_the_polled_claude_desktop_account_is_late_when_its_newest_chat_has_not_landed(warehouse):
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    _observe(warehouse, "claude_desktop", "old@x.test", newest_at=None, observed_at=now - timedelta(days=30))
    _observe(warehouse, "claude_desktop", "new@x.test", newest_at=now - timedelta(hours=3), newest_id="c1", observed_at=now)
    rows = {scope: row["status"] for (name, scope), row in _health(warehouse).items() if name == "claude_desktop"}
    assert rows == {"new@x.test": "late"}


def test_a_blind_detector_behind_a_failing_credential_reads_failing(warehouse):
    """An expired session or a denied permission stops the observations, and
    then the detector has nothing to say: until 2026-11-29 that read
    ``unknown``, the same word as a laptop asleep, and hid a 6-week browser
    history gap (macOS refused the Chrome folder) and a 10-day ChatGPT gap
    (the session expired). When the pipeline's own state names the failure,
    the reason the detector went blind is known, and the verdict is
    ``failing``."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    # Browser history: the uploader fails every run and never observes.
    warehouse._command(
        """
        INSERT INTO @uploader_heartbeats
            (pipeline, device, ran_at, status, error, exit_code, duration_seconds, updated_at, sync_version)
        VALUES ('browser_history', 'example-mac', %s, 'error', 'open Chrome: operation not permitted', 1, 1, %s, 2)
        """,
        (now, now),
    )
    # ChatGPT: the token was rejected, so the poller stopped observing a day ago.
    warehouse.ensure_chatgpt_session_table()
    warehouse._command(
        "INSERT INTO @chatgpt_sessions (account, session_key, status, error, updated_at)"
        " VALUES ('a@x.test', 'default', 'action_required', 'ChatGPT session expired', %s)",
        (now,),
    )
    _observe(warehouse, "chatgpt", "a@x.test", newest_at=now - timedelta(days=10),
             observed_at=now - timedelta(days=1))
    # Claude Desktop: as blind, but nothing in its own state says why.
    _observe(warehouse, "claude_desktop", "a@x.test", newest_at=now - timedelta(days=20),
             observed_at=now - timedelta(days=2))
    _collect_pipelines(warehouse)
    rows = {
        row["pipeline"]: row["sla_detector_status"]
        for row in warehouse._query_dicts("SELECT pipeline, sla_detector_status FROM @marts_pipeline_health")
    }
    assert rows["browser_history"] == "failing"
    assert rows["chatgpt"] == "failing"
    assert rows["claude_desktop"] == "unknown"
    assert rows["gmail"] == "unknown"


def test_a_failing_credential_does_not_override_a_detector_that_still_sees(warehouse):
    """An imminent ChatGPT expiry is action_required while the poller still
    polls: the detector's own verdict stands."""
    _provision_everything(warehouse)
    now = datetime.now(tz=UTC)
    warehouse.ensure_chatgpt_session_table()
    warehouse._command(
        "INSERT INTO @chatgpt_sessions (account, session_key, status, error, updated_at)"
        " VALUES ('a@x.test', 'default', 'action_required', 'ChatGPT session expires in 1 day', %s)",
        (now,),
    )
    _observe(warehouse, "chatgpt", "a@x.test", newest_at=None, observed_at=now)
    _collect_pipelines(warehouse)
    status = warehouse._query_dicts(
        "SELECT sla_detector_status FROM @marts_pipeline_health WHERE pipeline = 'chatgpt'"
    )[0]["sla_detector_status"]
    assert status == "ok"


def test_the_query_role_can_read_the_detector(warehouse, query_login):
    _provision_everything(warehouse)
    _observe(warehouse, "gmail", "a@x.test", newest_at=None, observed_at=datetime.now(tz=UTC))
    query_login(warehouse)
    connection = warehouse.read_only_connection()
    try:
        with connection.cursor() as cursor:
            rel = relation(SOURCE_UPSTREAM_HEALTH_VIEW).with_namespace(warehouse.schema_namespace)
            cursor.execute(f'SELECT status FROM "{rel.schema}"."{rel.name}"')
            assert cursor.fetchall() == [("ok",)]
    finally:
        connection.close()


# --- a quiet address book is not a broken sync -------------------------------------
#
# On 2026-12-19 apple_contacts read `late` (last edit 2026-10-26, late at 42d)
# while its uploader posted a clean heartbeat minutes old, the Mac's own
# AddressBook said its newest card was the one PDW held, and the timeline
# adapter lag was zero; clean_contacts, clean_contact_points and
# clean_apple_messages read `late` behind it. Nobody had edited a contact. A
# contact book's own detector can tell the two apart, so data age past the
# interval reads `quiet` only while that detector agrees and the run is
# current; every broken shape still escalates.

CONTACT_SOURCES = ("apple_contacts", "google_contacts")
CONTACT_VIEWS = ("clean_contacts", "clean_contact_points", "clean_apple_messages")
CONTACT_SCOPE = "a@x.test"


def test_exactly_the_contact_books_go_quiet_only_when_their_detector_agrees():
    gated = {entry.id for entry in PIPELINES if entry.quiet_when_upstream_agrees}
    assert gated == set(CONTACT_SOURCES)
    for pipeline_id in gated:
        entry = PIPELINES_BY_ID[pipeline_id]
        # The detector decides quiet; the heartbeat must still say the sync runs.
        assert entry.detector == SOURCE_UPSTREAM_HEALTH_VIEW, pipeline_id
        assert entry.state is not None and entry.expected_run_interval is not None, pipeline_id
        # Data age stays escalating whenever the detector does not agree.
        assert entry.freshness_escalates, pipeline_id
        assert entry.expected_data_interval is not None, pipeline_id


def _seed_contact_book(
    wh,
    pipeline_id: str,
    *,
    edited_ago: timedelta,
    upstream_ahead_by: timedelta | None,
    observed_ago: timedelta,
    run_ago: timedelta,
    run_ok: bool,
) -> datetime:
    """One card edited ``edited_ago``, the source's own newest, and the run state."""
    now = datetime.now(tz=UTC)
    edited_at = now - edited_ago
    if pipeline_id == "apple_contacts":
        wh._command(
            "INSERT INTO @apple_contact_cards"
            " (source, account, source_kind, address_book_id, card_id, source_updated_at, synced_at)"
            " VALUES ('apple_contacts', %s, 'apple_contacts', 'local', 'c1', %s, %s)",
            (CONTACT_SCOPE, edited_at, edited_at),
        )
        wh._command(
            """
            INSERT INTO @uploader_heartbeats
                (pipeline, device, ran_at, status, error, exit_code, duration_seconds, updated_at, sync_version)
            VALUES ('apple_contacts', 'example-mac', %s, %s, %s, %s, 2, %s, 2)
            """,
            (
                now - run_ago,
                "ok" if run_ok else "error",
                "" if run_ok else "AddressBook: operation not permitted",
                0 if run_ok else 1,
                now - run_ago,
            ),
        )
    else:
        wh._command(
            "INSERT INTO @contact_cards"
            " (source, account, source_kind, address_book_id, card_id, source_updated_at, synced_at)"
            " VALUES ('google_people', %s, 'google_contacts', 'people/me', 'people/c1', %s, %s)",
            (CONTACT_SCOPE, edited_at, edited_at),
        )
        wh._command(
            "INSERT INTO @contact_sync_state"
            " (source, account, source_kind, address_book_id, status, error, updated_at)"
            " VALUES ('google_people', %s, 'google_contacts', 'people/me', %s, %s, %s)",
            (
                CONTACT_SCOPE,
                "ok" if run_ok else "error",
                "" if run_ok else "People API: 401 invalid_grant",
                now - run_ago,
            ),
        )
    upstream_newest = edited_at if upstream_ahead_by is None else edited_at + upstream_ahead_by
    _observe(wh, pipeline_id, CONTACT_SCOPE, newest_at=upstream_newest,
             newest_id="c-upstream" if upstream_ahead_by else "c1", observed_at=now - observed_ago)
    return edited_at


def _contact_health(wh, pipeline_id: str) -> tuple[dict, dict[str, dict]]:
    (row,) = wh._query_dicts(
        "SELECT status, data_status, event_status, run_status, sla_detector_status, last_write_at,"
        " newest_event_at FROM @marts_pipeline_health WHERE pipeline = %s",
        (pipeline_id,),
    )
    views = {
        view["view_id"]: view
        for view in wh._query_dicts(
            "SELECT view_id, input_status, cause_pipelines FROM @marts_mart_view_health"
            " WHERE view_id = ANY(%s)",
            (list(CONTACT_VIEWS),),
        )
    }
    return row, views


def _run_interval(pipeline_id: str) -> timedelta:
    return PIPELINES_BY_ID[pipeline_id].expected_run_interval


@pytest.mark.parametrize("pipeline_id", CONTACT_SOURCES)
def test_a_quiet_contact_book_reads_quiet_and_keeps_its_last_edit_visible(warehouse, pipeline_id):
    _provision_everything(warehouse)
    # Far past the data interval: 150 days is stale for Apple, late for Google.
    edited_at = _seed_contact_book(
        warehouse, pipeline_id, edited_ago=timedelta(days=150), upstream_ahead_by=None,
        observed_ago=timedelta(minutes=5), run_ago=timedelta(minutes=5), run_ok=True,
    )
    PipelineHealthCollector(warehouse).run()

    row, views = _contact_health(warehouse, pipeline_id)
    assert {k: row[k] for k in ("status", "data_status", "event_status", "run_status", "sla_detector_status")} == {
        "status": "ok", "data_status": "quiet", "event_status": "quiet", "run_status": "ok",
        "sla_detector_status": "ok",
    }
    # Quiet is a verdict, not a hidden timestamp: the last edit is still shown.
    assert abs(row["last_write_at"] - edited_at) < timedelta(seconds=1)
    assert abs(row["newest_event_at"] - edited_at) < timedelta(seconds=1)
    assert set(views) == set(CONTACT_VIEWS)
    for view_id, view in views.items():
        assert pipeline_id not in view["cause_pipelines"], (view_id, view)
        assert view["input_status"] not in ("late", "stale", "failing", "attention"), (view_id, view)


def _broken_cases():
    # (case, seed overrides, expected status, whether data age still escalates)
    return [
        # A card the source holds and PDW lacks, two days missing, while the book
        # is otherwise old: the detector disagrees, so data age is not quiet.
        ("missed_change_old_book",
         {"edited_ago": timedelta(days=150), "upstream_ahead_by": timedelta(days=148)},
         "failing", True),
        # The same missed change on a book edited yesterday: data age is within
        # its SLA, and the detector alone must still colour the row.
        ("missed_change_fresh_book",
         {"edited_ago": timedelta(days=2), "upstream_ahead_by": timedelta(days=1)},
         "failing", False),
        # The detector has not heard from the source in a day: blind, not agreeing.
        ("detector_blind",
         {"edited_ago": timedelta(days=150), "observed_ago": timedelta(days=1)},
         None, True),
        # The run itself fails: red, whatever the book looks like.
        ("failing_run", {"edited_ago": timedelta(days=150), "run_ok": False}, "failing", False),
    ]


@pytest.mark.parametrize("pipeline_id", CONTACT_SOURCES)
@pytest.mark.parametrize(("case", "overrides", "expected_status", "data_escalates"),
                         _broken_cases(), ids=[case[0] for case in _broken_cases()])
def test_a_broken_contact_sync_stays_actionable(
    warehouse, pipeline_id, case, overrides, expected_status, data_escalates
):
    _provision_everything(warehouse)
    seed = {
        "upstream_ahead_by": None, "observed_ago": timedelta(minutes=5),
        "run_ago": timedelta(minutes=5), "run_ok": True, **overrides,
    }
    _seed_contact_book(warehouse, pipeline_id, **seed)
    PipelineHealthCollector(warehouse).run()

    row, views = _contact_health(warehouse, pipeline_id)
    assert row["status"] not in ("ok", "no_data", "manual"), (case, row)
    if expected_status is not None:
        assert row["status"] == expected_status, (case, row)
    if data_escalates:
        assert row["data_status"] in ("late", "stale"), (case, row)
    assert row["last_write_at"] is not None
    for view_id, view in views.items():
        assert pipeline_id in view["cause_pipelines"], (case, view_id, view)


@pytest.mark.parametrize("pipeline_id", CONTACT_SOURCES)
def test_a_contact_sync_that_stopped_running_reads_stale_not_quiet(warehouse, pipeline_id):
    _provision_everything(warehouse)
    # The detector last agreed, but the heartbeat is far past its stale point.
    _seed_contact_book(
        warehouse, pipeline_id, edited_ago=timedelta(days=150), upstream_ahead_by=None,
        observed_ago=timedelta(minutes=5), run_ago=_run_interval(pipeline_id) * 7, run_ok=True,
    )
    PipelineHealthCollector(warehouse).run()

    row, views = _contact_health(warehouse, pipeline_id)
    assert row["run_status"] == "stale"
    assert row["status"] == "stale"
    assert row["data_status"] in ("late", "stale")
    for view_id, view in views.items():
        assert pipeline_id in view["cause_pipelines"], (view_id, view)


# --- the app's copy of the table -------------------------------------------------

SOURCE_OBSERVATION_DDL_GOLDEN = (
    REPO_ROOT / "app" / "internal" / "server" / "testdata" / "source_upstream_observations.ddl"
)


def _tablespec_ddl_lines() -> list[str]:
    table = "source_upstream_observations"
    spec = POSTGRES_TABLES[table]
    lines = [
        f"{column} {_postgres_type(column, table=table)} NOT NULL DEFAULT {_default_sql(column, table=table)}"
        for column in spec.columns
    ]
    lines.append(f"PRIMARY KEY ({', '.join(spec.primary_key)})")
    return lines


def test_the_apps_source_observation_ddl_golden_is_the_python_tablespec():
    """The app creates this table too (it deploys first). Go's
    TestSourceObservationDDLMatchesThePythonTableSpec compares its DDL with this
    golden file line by line; this test keeps the golden file equal to the
    TableSpec, so the two definitions cannot drift apart. Regenerate with
    PDW_UPDATE_GOLDEN=1 uv run pytest tests/test_source_sla.py -k golden."""
    expected = "\n".join(_tablespec_ddl_lines()) + "\n"
    if os.environ.get("PDW_UPDATE_GOLDEN") == "1":
        SOURCE_OBSERVATION_DDL_GOLDEN.write_text(expected, encoding="utf-8")
    assert SOURCE_OBSERVATION_DDL_GOLDEN.read_text(encoding="utf-8") == expected
