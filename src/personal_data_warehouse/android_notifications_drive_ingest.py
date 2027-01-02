"""Promote Android notification batches from the Drive inbox into the warehouse.

The phone's uploader (``pdw ingest android-notifications``, run as root on
the Pixel) posts gzipped JSONL batches of the PDW notification listener's
events to the app's /ingest/android-notifications/batch endpoint, which
writes them into the Drive inbox. Each batch is written and promoted to the
library on its own. Rows upsert by the listener's event uuid, so a batch the
phone re-sent after a crash lands once.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
import time
from typing import Any

from personal_data_warehouse.android_system_log import reread_system_log_record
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

INBOX = ExportInbox("android_notifications", "android-notifications", "android_notification_export_batch", "android_notification_blob")

_STRING_FIELDS = (
    "event_type",
    "notification_key",
    "package_name",
    "app_label",
    "channel_id",
    "channel_name",
    "category",
    "group_key",
    "sort_key",
    "title",
    "text",
    "sub_text",
    "big_text",
    "info_text",
    "summary_text",
    "conversation_title",
    "removal_reason_name",
    "content_sha256",
)
_FLAG_FIELDS = (
    "is_group_summary",
    "is_ongoing",
    "is_clearable",
    "is_conversation",
    "is_group_conversation",
)
_INT_FIELDS = (
    "notification_id",
    "importance",
    "flags",
    "visibility",
    "removal_reason",
    "lifespan_ms",
    "freshness_ms",
    "exposure_ms",
    "action_index",
)
#: The run heartbeat's row beside the phone's own, so /pipelines names a line
#: shape nobody has taught the readers.
READER_HEARTBEAT_DEVICE = "system-log-reader"
_LIST_FIELDS = ("text_lines", "messages", "people", "actions")


@dataclass(frozen=True)
class AndroidNotificationsDriveIngestSummary:
    batches_seen: int
    events_written: int
    files_promoted: int
    #: System-log rows of this run kept as their line only (``unknown_shape``).
    unknown_shapes: int = 0


class AndroidNotificationsDriveIngestRunner(ExportBatchRunner):
    inbox = INBOX
    summary = AndroidNotificationsDriveIngestSummary
    ensure_tables = "ensure_android_notifications_tables"

    def write(self, records: list[Mapping[str, Any]]) -> dict[str, int]:
        read = map(record_to_event_row, records_of(records, "notification_event"))
        rows = keyed_rows((row for row in read if row["event_id"]), "account", "device", "event_id")
        self._warehouse.insert_android_notification_events(rows)
        unknown = Counter(str(row["raw_json"].get("log_tag", "")) for row in rows if row["raw_json"].get("unknown_shape"))
        if unknown:
            self._logger.warning(
                "System-log lines of a shape the reader does not know, kept as log_line only: %s",
                ", ".join(f"{tag} x{count}" for tag, count in sorted(unknown.items())),
            )
        return {"events_written": len(rows), "unknown_shapes": unknown.total()}

    def sync(self) -> AndroidNotificationsDriveIngestSummary:
        started = time.monotonic()
        summary = super().sync()
        if summary.batches_seen:
            self._record_reader_heartbeat(time.monotonic() - started)
        return summary

    def _record_reader_heartbeat(self, seconds: float) -> None:
        """Read red on /pipelines for a day after a line of an unknown shape."""
        tags = self._warehouse.android_system_log_unknown_shapes(since_hours=24)
        self._warehouse.record_run_heartbeat(
            pipeline=INBOX.source,
            device=READER_HEARTBEAT_DEVICE,
            ran_at=datetime.now(tz=UTC),
            ok=not tags,
            error=(
                "Android logged a shape the reader does not know, so these rows hold only log_line "
                "(teach systemlog.go and android_system_log.py): "
                + ", ".join(f"{tag} x{count}" for tag, count in tags)
                if tags
                else ""
            ),
            duration_seconds=seconds,
        )


def record_to_event_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """Map one listener event to a row. The listener's names are the columns,
    except for its epoch-millisecond times and the few renamed below; the
    whole event is kept as raw_json. The system log's alert and adjusted lines
    are read here again (android_system_log.py), whatever the phone made of them."""
    record = reread_system_log_record(nested_mapping(envelope, "record"))
    exported_at = parse_datetime(envelope.get("exported_at"))
    row: dict[str, Any] = {
        "account": str(envelope.get("account", "")),
        "device": str(envelope.get("device", "")),
        "event_id": str(record.get("event_id", "")),
        "event_at": epoch_ms(record.get("event_at_ms")),
        "posted_at": epoch_ms(record.get("post_time_ms")),
        "notification_when_at": epoch_ms(record.get("when_ms")),
        "notification_tag": str(record.get("tag", "") or ""),
        "user_id": "" if record.get("user_id") is None else str(int_value(record.get("user_id"))),
        "raw_json": dict(record),
        "exported_at": exported_at,
        "synced_at": exported_at,
        "sync_version": sync_version(exported_at),
    }
    for field in _STRING_FIELDS:
        value = record.get(field)
        row[field] = "" if value is None else str(value)
    for field in _FLAG_FIELDS:
        row[field] = int(bool(record.get(field)))
    for field in _INT_FIELDS:
        row[field] = int_value(record.get(field))
    # The listener's events predate the field: they are the listener's.
    row["event_source"] = str(record.get("event_source") or "listener")
    row["notification_rank"] = int_value(record.get("rank"))
    for field in _LIST_FIELDS:
        value = record.get(field)
        row[field] = list(value) if isinstance(value, list) else []
    # An event the listener saw before Android stamped a post time (or an
    # app that set none) still sorts by when it happened.
    if row["posted_at"].timestamp() <= 0:
        row["posted_at"] = row["event_at"]
    return row
