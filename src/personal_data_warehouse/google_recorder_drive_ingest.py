"""Google Recorder row mapping and paired-inbox configuration."""

import json

from personal_data_warehouse.export_batches import nested_mapping
from personal_data_warehouse.paired_audio_inbox import (
    PairedAudioInbox,
    recording_metadata_row,
)


def metadata_to_row(metadata, *, ingested_at):
    row = recording_metadata_row(metadata, ingested_at=ingested_at)
    recording = nested_mapping(metadata, "recording")
    row["location_name"] = str(nested_mapping(recording, "location").get("name", ""))
    row["raw_metadata_json"] = json.dumps(row["raw_metadata_json"], sort_keys=True, separators=(",", ":"))
    return row


INBOX = PairedAudioInbox(
    "google_recorder",
    "Google Recorder",
    "google-recorder",
    "ensure_google_recorder_tables",
    "insert_google_recorder_recordings",
    metadata_to_row,
)
