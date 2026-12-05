"""Dagster registration for android_voicemails paired audio uploads."""

from dagster import Definitions, definitions

from personal_data_warehouse.android_voicemails_drive_ingest import INBOX
from personal_data_warehouse.paired_audio_defs import build_paired_audio_defs

runtime = build_paired_audio_defs(INBOX, 7403111857)
android_voicemails_object_store = runtime.store
ingest_android_voicemails_inbox = runtime.ingest
android_voicemails_inbox_has_metadata = runtime.has_metadata
android_voicemails_drive_ingest = runtime.asset
android_voicemails_drive_ingest_job = runtime.job
android_voicemails_drive_inbox_sensor = runtime.sensor


@definitions
def defs():
    return Definitions(assets=[runtime.asset], jobs=[runtime.job], sensors=[runtime.sensor])
