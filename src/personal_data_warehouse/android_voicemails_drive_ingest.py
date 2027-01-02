"""Android voicemails row mapping and paired-inbox configuration."""

import json

from personal_data_warehouse.export_batches import nested_mapping
from personal_data_warehouse.paired_audio_inbox import (
    PairedAudioInbox,
    recording_metadata_row,
)


def _first(values) -> str:
    return str(values[0]) if isinstance(values, list) and values else ""


def metadata_to_row(metadata, *, ingested_at):
    """One base row per sidecar. The caller columns are copies of the
    uploader's parsed call log fields; the provider's row stays verbatim in
    raw_metadata_json (``calllog_raw_json``)."""
    row = recording_metadata_row(metadata, ingested_at=ingested_at)
    recording = nested_mapping(metadata, "recording")
    row["call_log_id"] = int(recording.get("call_log_id") or 0)
    row["phone_number"] = _first(recording.get("phone_numbers"))
    row["contact_name"] = _first(recording.get("contact_names"))
    row["presentation"] = int(recording.get("presentation") or 0)
    row["geocoded_location"] = str(recording.get("geocoded_location") or "")
    row["is_read"] = 1 if recording.get("is_read") else 0
    row["is_new"] = 1 if recording.get("is_new") else 0
    row["provider_transcription"] = str(recording.get("provider_transcription") or "")
    row["transcription_state"] = int(recording.get("transcription_state") or 0)
    row["source_package"] = str(recording.get("source_package") or "")
    # The sidecar's own JSON is kept whole; a raw row that is not an object
    # would be a different uploader, so fail rather than store it.
    json.loads(str(metadata.get("calllog_raw_json") or "{}"))
    return row


INBOX = PairedAudioInbox(
    "android_voicemails",
    "Android voicemails",
    "android-voicemails",
    "ensure_android_voicemails_tables",
    "insert_android_voicemails_voicemails",
    metadata_to_row,
)
