"""Promote Android screen time batches from the Drive inbox into the warehouse.

Each Android device's uploader (``pdw ingest android-screen-time``, run as
root on the device) posts gzipped JSONL batches of Android's usage events and
daily usage totals, read through the PDW usage exporter app, to the app's
/ingest/android-screen-time/batch endpoint, which writes them into the Drive
inbox. Each batch is written and promoted to the library on its own. Events
upsert by (account, device, event_key) and daily buckets by (account, device,
usage_key), so the uploader's overlapping re-reads and today's growing
bucket land once, latest value winning.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from personal_data_warehouse.export_batches import (
    ExportBatchRunner,
    ExportInbox,
    epoch_ms,
    int_value,
    keyed_rows,
    nested_mapping,
    parse_datetime,
    records_of,
    sync_version,
)


INBOX = ExportInbox("android_screen_time", "android-screen-time", "android_screen_time_export_batch", "android_screen_time_blob")
DAILY_RECORD_TYPES = {"daily_app_usage": "app", "daily_device_usage": "device"}


@dataclass(frozen=True)
class AndroidScreenTimeDriveIngestSummary:
    batches_seen: int
    events_written: int
    daily_written: int
    files_promoted: int


class AndroidScreenTimeDriveIngestRunner(ExportBatchRunner):
    inbox = INBOX
    summary = AndroidScreenTimeDriveIngestSummary
    ensure_tables = "ensure_android_screen_time_tables"

    def write(self, records: list[Mapping[str, Any]]) -> dict[str, int]:
        read_events = map(record_to_event_row, records_of(records, "usage_event"))
        events = keyed_rows((row for row in read_events if row["event_key"]), "account", "device", "event_key")
        read_daily = map(record_to_daily_row, records_of(records, *DAILY_RECORD_TYPES))
        daily = keyed_rows((row for row in read_daily if row["usage_key"]), "account", "device", "usage_key")
        self._warehouse.insert_android_screen_time_events(events)
        self._warehouse.insert_android_screen_time_daily_usage(daily)
        return {"events_written": len(events), "daily_written": len(daily)}


def _common(envelope: Mapping[str, Any]) -> tuple[Mapping[str, Any], dict[str, Any]]:
    record = nested_mapping(envelope, "record")
    exported_at = parse_datetime(envelope.get("exported_at"))
    return record, {
        "account": str(envelope.get("account", "")),
        "device": str(envelope.get("device", "")),
        "raw_json": dict(record),
        "exported_at": exported_at,
        "synced_at": exported_at,
        "sync_version": sync_version(exported_at),
    }


def record_to_event_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """Map one usage event to a row; the whole record is kept as raw_json."""
    record, row = _common(envelope)
    row.update(
        {
            "event_key": str(record.get("event_key", "") or ""),
            "event_at": epoch_ms(record.get("event_at_ms")),
            "usage_event_type": int_value(record.get("event_type")),
            "usage_event_type_name": str(record.get("event_type_name", "") or ""),
            "package_name": str(record.get("package_name", "") or ""),
            "class_name": str(record.get("class_name", "") or ""),
            "shortcut_id": str(record.get("shortcut_id", "") or ""),
            "standby_bucket": int_value(record.get("standby_bucket")),
            "configuration": str(record.get("configuration", "") or ""),
        }
    )
    return row


def record_to_daily_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """Map one daily bucket (an app's totals or a device-level event type's)."""
    record, row = _common(envelope)
    row.update(
        {
            "usage_key": str(record.get("usage_key", "") or ""),
            "usage_kind": DAILY_RECORD_TYPES.get(str(envelope.get("record_type", "")), ""),
            "bucket_start_at": epoch_ms(record.get("bucket_start_ms")),
            "bucket_end_at": epoch_ms(record.get("bucket_end_ms")),
            "package_name": str(record.get("package_name", "") or ""),
            "app_label": str(record.get("app_label", "") or ""),
            "total_time_in_foreground_ms": int_value(record.get("total_time_in_foreground_ms")),
            "total_time_visible_ms": int_value(record.get("total_time_visible_ms")),
            "total_time_foreground_service_ms": int_value(record.get("total_time_foreground_service_ms")),
            "last_time_used_at": epoch_ms(record.get("last_time_used_ms")),
            "last_time_visible_at": epoch_ms(record.get("last_time_visible_ms")),
            "usage_event_type": int_value(record.get("event_type")),
            "usage_event_type_name": str(record.get("event_type_name", "") or ""),
            "event_count": int_value(record.get("count")),
            "total_time_ms": int_value(record.get("total_time_ms")),
            "last_event_at": epoch_ms(record.get("last_event_ms")),
            "time_zone": str(record.get("time_zone", "") or ""),
        }
    )
    return row
