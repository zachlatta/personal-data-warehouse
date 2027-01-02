"""Promote browser-history batches from the Drive inbox into base_browser_history.

The Mac uploader (``pdw ingest browser-history``) posts gzipped JSONL batches
of visits to the app's /ingest/browser-history/batch endpoint, which writes
them into the Drive inbox. Each batch is written and promoted to the library
on its own, so a first backfill of a few hundred thousand visits never sits
in memory at once.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from personal_data_warehouse.export_batches import (
    ExportBatchRunner,
    ExportInbox,
    int_value,
    keyed_rows,
    nested_mapping,
    parse_datetime,
    records_of,
    sync_version,
)


INBOX = ExportInbox("browser_history", "browser-history", "browser_history_export_batch", "browser_history_blob")


@dataclass(frozen=True)
class BrowserHistoryDriveIngestSummary:
    batches_seen: int
    visits_written: int
    files_promoted: int


class BrowserHistoryDriveIngestRunner(ExportBatchRunner):
    inbox = INBOX
    summary = BrowserHistoryDriveIngestSummary
    ensure_tables = "ensure_browser_history_tables"

    def write(self, records: list[Mapping[str, Any]]) -> dict[str, int]:
        key = ("account", "device", "browser", "profile", "visit_id", "visited_at")
        rows = keyed_rows(map(record_to_visit_row, records_of(records, "visit")), *key)
        self._warehouse.insert_browser_history_visits(rows)
        return {"visits_written": len(rows)}


def record_to_visit_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    record = nested_mapping(envelope, "record")
    exported_at = parse_datetime(envelope.get("exported_at"))
    raw = record.get("raw")
    return {
        "account": str(envelope.get("account", "")),
        "device": str(record.get("device", "")),
        "browser": str(record.get("browser", "")),
        "profile": str(record.get("profile", "")),
        "visit_id": str(record.get("visit_id", "")),
        "profile_name": str(record.get("profile_name", "")),
        "url_id": str(record.get("url_id", "")),
        "url": str(record.get("url", "")),
        "host": str(record.get("host", "")),
        "title": str(record.get("title", "")),
        "visited_at": parse_datetime(record.get("visited_at")),
        "transition": str(record.get("transition", "")),
        "transition_raw": int_value(record.get("transition_raw")),
        "is_redirect": int(bool(record.get("is_redirect"))),
        "is_synced": int(bool(record.get("is_synced"))),
        "from_visit_id": str(record.get("from_visit_id", "")),
        "visit_duration_ms": int_value(record.get("visit_duration_ms")),
        "search_term": str(record.get("search_term", "")),
        "raw_json": dict(raw) if isinstance(raw, Mapping) else {},
        "exported_at": exported_at,
        "synced_at": exported_at,
        "sync_version": sync_version(exported_at),
    }
