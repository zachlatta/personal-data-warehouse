"""Promote scan records from the Drive inbox into base_scans.documents.

``pdw ingest scanner`` runs beside a network scanner. When Start is pressed
on one of its PDW panel names it pulls the pages, wraps them in one PDF,
sends the PDF through /ingest/scans/document/resumable (straight to the
library) and then a gzipped JSONL batch naming it to /ingest/scans/batch,
which lands in the Drive inbox. Each batch is promoted to the library once
its rows are written. Scans upsert by (account, scan_id), so a re-sent
record lands once.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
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


INBOX = ExportInbox("scans", "scans", "scan_export_batch", "scan_document")


@dataclass(frozen=True)
class ScansDriveIngestSummary:
    batches_seen: int
    scans_written: int
    files_promoted: int


class ScansDriveIngestRunner(ExportBatchRunner):
    inbox = INBOX
    summary = ScansDriveIngestSummary
    ensure_tables = "ensure_scans_tables"

    def write(self, records: list[Mapping[str, Any]]) -> dict[str, int]:
        read = map(record_to_row, records_of(records, "scan"))
        rows = keyed_rows((row for row in read if row["scan_id"]), "account", "scan_id")
        self._warehouse.insert_scan_documents(rows)
        return {"scans_written": len(rows)}


def _text(record: Mapping[str, Any], key: str) -> str:
    value = record.get(key)
    return "" if value is None else str(value)


def record_to_row(envelope: Mapping[str, Any], *, synced_at: datetime | None = None) -> dict[str, Any]:
    """Map one scan record to a row; the whole record is kept as raw_json.

    synced_at is when the row is written, not when the uploader exported it:
    the timeline reads new scans by it, and a scan spooled through an outage
    is exported hours before it lands.
    """
    record = nested_mapping(envelope, "record")
    exported_at = parse_datetime(envelope.get("exported_at"))
    return {
        "account": str(envelope.get("account", "")),
        "device": str(envelope.get("device", "")),
        "scan_id": _text(record, "scan_id"),
        "scanned_at": parse_datetime(record.get("scanned_at")),
        "completed_at": parse_datetime(record.get("completed_at")),
        "scan_profile": _text(record, "profile"),
        "color_mode": _text(record, "color_mode"),
        "resolution_dpi": int_value(record.get("resolution_dpi")),
        "page_size": _text(record, "page_size"),
        "input_source": _text(record, "input_source"),
        "is_duplex": 1 if record.get("is_duplex") is True else 0,
        "duplex_status": _text(record, "duplex_status"),
        "page_count": int_value(record.get("page_count")),
        "front_page_count": int_value(record.get("front_page_count")),
        "back_page_count": int_value(record.get("back_page_count")),
        "scanner_name": _text(record, "scanner_name"),
        "filename": _text(record, "filename"),
        "mime_type": _text(record, "content_type"),
        "size_bytes": int_value(record.get("size_bytes")),
        "content_sha256": _text(record, "content_sha256"),
        "storage_backend": _text(record, "storage_backend"),
        "storage_key": _text(record, "storage_key"),
        "storage_file_id": _text(record, "storage_file_id"),
        "storage_url": _text(record, "storage_url"),
        "time_zone": _text(record, "time_zone"),
        "raw_json": dict(record),
        "exported_at": exported_at,
        "synced_at": synced_at or datetime.now(UTC),
        "sync_version": sync_version(exported_at),
    }
