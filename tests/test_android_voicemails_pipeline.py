"""The sixth voice source: a voicemail reaches the mart, the timeline as a
caller reaching Zach, the shared transcription and enrichment passes, and its
own inventory detector."""

import json
from datetime import UTC, datetime, timedelta

from personal_data_warehouse.apple_voice_memos_enrichment import load_enrichment_candidates
from personal_data_warehouse.schema import (
    ANDROID_VOICEMAILS_COLUMNS,
    UPLOADER_HEARTBEAT_COLUMNS,
    VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
)
from personal_data_warehouse.timeline import BACKFILL_CURSOR_START, TIMELINE_NORMALIZED_COLUMNS, adapter_by_name
from tests.test_marts_layering import _row, warehouse  # noqa: F401  (fixture)


def _voicemail(now, **overrides):
    fields = {
        "kind": "voicemail",
        "direction": "in",
        "contact_names": ["Example Caller"],
        "phone_numbers": ["+15550100100"],
        "caller_names": [],
    }
    values = dict(
        account="owner@example.com",
        recording_id="1704164645000-900",
        device="example-phone",
        call_log_id=900,
        presentation=1,
        is_read=0,
        is_new=1,
        transcription_state=0,
        phone_number="+15550100100",
        contact_name="Example Caller",
        title="Voicemail from Example Caller",
        recorded_at=now - timedelta(minutes=10),
        duration_seconds=40,
        storage_key="android-voicemails/library/example.amr",
        size_bytes=42,
        content_sha256="b" * 64,
        raw_metadata_json={"recording": fields},
        ingested_at=now,
        sync_version=1,
    )
    values.update(overrides)
    return fields, _row(ANDROID_VOICEMAILS_COLUMNS, **values)


def _events(warehouse):
    rows = warehouse._query(
        adapter_by_name("voice_memo").backfill_sql,
        {"cursor_ts": BACKFILL_CURSOR_START, "cursor_id": "", "limit": 5},
    )
    return [dict(zip(TIMELINE_NORMALIZED_COLUMNS, row, strict=True)) for row in rows]


def test_voicemail_reaches_mart_timeline_and_enrichment_as_the_caller_reaching_zach(warehouse):  # noqa: F811
    warehouse.ensure_android_voicemails_tables()
    now = datetime.now(UTC)
    fields, row = _voicemail(now)
    warehouse.insert_android_voicemails_voicemails([row])
    [mart] = warehouse._query(
        "SELECT source, title, call_metadata_json, is_deleted, duration_seconds "
        "FROM @marts_voice_memos_recordings WHERE source = 'android_voicemails'"
    )
    assert mart[0] == "android_voicemails" and mart[1] == "Voicemail from Example Caller"
    assert json.loads(mart[2]) == fields and mart[3] == 0 and mart[4] == 40

    [event] = _events(warehouse)
    assert event["priority"] == "direct", "a voicemail is someone reaching Zach, not something he did"
    assert event["actor"] == "Example Caller"
    assert event["event_id"].startswith("android_voicemails|")

    warehouse.insert_apple_voice_memos_transcription_runs([_row(
        VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS, source="android_voicemails",
        account="owner@example.com", recording_id="1704164645000-900", provider="assemblyai",
        content_sha256="b" * 64, provider_transcript_id="example-transcript", status="completed",
        transcript_text="Hi Zach, call me back about the invoice", completed_at=now, requested_at=now,
    )])
    [candidate] = load_enrichment_candidates(
        warehouse, provider="agent", prompt_version="example", limit=5, max_error_attempts=0
    )
    assert candidate["source"] == "android_voicemails"
    assert json.loads(candidate["call_metadata_json"]) == fields
    assert candidate["transcript_text"].startswith("Hi Zach")


def test_a_caller_with_no_contact_name_is_the_number_and_a_withheld_one_is_unknown(warehouse):  # noqa: F811
    warehouse.ensure_android_voicemails_tables()
    now = datetime.now(UTC)
    _, numbered = _voicemail(now, recording_id="1-1", content_sha256="c" * 64,
                             raw_metadata_json={"recording": {"contact_names": [], "phone_numbers": ["+15550100101"]}})
    _, withheld = _voicemail(now, recording_id="2-2", content_sha256="d" * 64,
                             raw_metadata_json={"recording": {"contact_names": [], "phone_numbers": []}})
    warehouse.insert_android_voicemails_voicemails([numbered, withheld])
    actors = sorted(event["actor"] for event in _events(warehouse))
    assert actors == ["+15550100101", "unknown caller"]


def test_the_same_voicemail_saved_elsewhere_first_is_not_a_second_recording(warehouse):  # noqa: F811
    warehouse.ensure_android_voicemails_tables()
    now = datetime.now(UTC)
    _, first = _voicemail(now, recording_id="1-1", ingested_at=now - timedelta(hours=1))
    # The dialer re-downloaded the same message under a new call log id.
    _, again = _voicemail(now, recording_id="2-9")
    warehouse.insert_android_voicemails_voicemails([first, again])
    assert warehouse._query(
        "SELECT recording_id FROM @marts_voice_memos_recordings WHERE source = 'android_voicemails'"
    ) == [("1-1",)]


def test_inventory_detector_fails_when_the_phones_newest_voicemail_has_not_landed(warehouse):  # noqa: F811
    warehouse.ensure_android_voicemails_tables()
    warehouse.ensure_pipeline_health_tables()
    now = datetime.now(UTC)
    _, row = _voicemail(now)
    warehouse.insert_android_voicemails_voicemails([row])
    warehouse._insert_rows("uploader_heartbeats", [_row(
        UPLOADER_HEARTBEAT_COLUMNS, pipeline="android_voicemails", device="example-phone",
        ran_at=now, newest_finished_at=now - timedelta(minutes=6), status="ok", updated_at=now,
    )], UPLOADER_HEARTBEAT_COLUMNS)
    assert warehouse._query("SELECT status FROM @marts_ops_android_voicemails_health") == [("failing",)]
    warehouse._command(
        "UPDATE @uploader_heartbeats SET newest_finished_at = "
        "(SELECT max(recorded_at + make_interval(secs => duration_seconds::float8)) FROM @android_voicemails_voicemails)"
    )
    assert warehouse._query("SELECT status FROM @marts_ops_android_voicemails_health") == [("ok",)]
    # A phone with no voicemail downloaded reports an empty inventory: healthy.
    warehouse._command("UPDATE @uploader_heartbeats SET newest_finished_at = TIMESTAMPTZ '1970-01-01', ran_at = now()")
    assert warehouse._query("SELECT newest_finished_at, status FROM @marts_ops_android_voicemails_health") == [(None, "ok")]
    # A heartbeat that stopped while a voicemail was pending is a failure.
    warehouse._command(
        "UPDATE @uploader_heartbeats SET newest_finished_at = now() - interval '10 minutes', ran_at = now() - interval '1 hour'"
    )
    assert warehouse._query("SELECT status FROM @marts_ops_android_voicemails_health") == [("failing",)]
    # The call recordings detector is not fooled by the voicemail heartbeat.
    assert warehouse._query("SELECT count(*) FROM @marts_ops_android_call_recordings_health") == [(0,)]
