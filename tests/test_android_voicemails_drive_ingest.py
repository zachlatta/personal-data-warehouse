"""The phone uploader's voicemail sidecar maps to the voicemail source."""

import json
from datetime import UTC, datetime
from pathlib import Path

from personal_data_warehouse.android_voicemails_drive_ingest import metadata_to_row
from personal_data_warehouse.postgres import POSTGRES_TABLES, _postgres_type
from personal_data_warehouse.relations import VOICE_EVENT_SOURCE_RELATIONS, relation
from personal_data_warehouse.schema import ANDROID_VOICEMAILS_COLUMNS

# Written by the Go uploader's own reader and BuildMetadata
# (TestVoicemailMetadataFixture), so the two sides cannot drift apart.
FIXTURE = Path(__file__).parent / "fixtures/android_voicemails_metadata.json"


def _payload():
    payload = json.loads(FIXTURE.read_text())
    payload["audio_file"] = {
        "storage_key": "android-voicemails/library/2024/01/2024-01-02-example.amr",
        "storage_file_id": "example-audio",
    }
    payload["metadata_file"] = {
        "storage_key": "android-voicemails/library/2024/01/2024-01-02-example.json",
        "storage_file_id": "example-sidecar",
    }
    return payload


def test_uploader_sidecar_maps_caller_fields_and_keeps_the_call_log_row_verbatim():
    payload = _payload()
    row = metadata_to_row(payload, ingested_at=datetime(2024, 1, 2, tzinfo=UTC))
    assert set(row) == set(ANDROID_VOICEMAILS_COLUMNS)
    assert row["recording_id"] == "1704164645000-900" and row["call_log_id"] == 900
    assert row["recorded_at"] == datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert row["duration_seconds"] == 40
    assert row["extension"] == ".amr" and row["content_type"] == "audio/amr"
    assert row["phone_number"] == "+15550100100" and row["contact_name"] == "Example Caller"
    assert row["presentation"] == 1 and row["is_read"] == 1 and row["is_new"] == 0
    assert row["provider_transcription"].startswith("Hi it is Example Caller")
    assert row["source_package"] == "com.google.android.dialer"
    assert row["title"] == "Voicemail from Example Caller"
    assert row["raw_metadata_json"]["calllog_raw_json"] == payload["calllog_raw_json"]
    assert json.loads(row["raw_metadata_json"]["calllog_raw_json"])["type"] == 4
    assert row["is_deleted"] == 0 and row["content_sha256"] == "a" * 64
    assert row["storage_key"].startswith("android-voicemails/library/")


def test_a_withheld_caller_maps_to_empty_caller_columns():
    payload = _payload()
    payload["recording"] = {**payload["recording"], "phone_numbers": [], "contact_names": [], "presentation": 2}
    row = metadata_to_row(payload, ingested_at=datetime(2024, 1, 2, tzinfo=UTC))
    assert row["phone_number"] == "" and row["contact_name"] == "" and row["presentation"] == 2


def test_table_is_a_cataloged_voice_source_with_typed_integers():
    assert POSTGRES_TABLES["android_voicemails_voicemails"].primary_key == ("account", "recording_id")
    assert relation("android_voicemails_voicemails").schema == "base_android_voicemails"
    assert VOICE_EVENT_SOURCE_RELATIONS["android_voicemails"] == "android_voicemails_voicemails"
    table = "android_voicemails_voicemails"
    for column in ("call_log_id", "presentation", "is_read", "is_new", "transcription_state"):
        assert _postgres_type(column, table=table) == "bigint", column
    assert _postgres_type("duration_seconds", table=table) == "numeric"
    assert _postgres_type("raw_metadata_json", table=table) == "jsonb"
