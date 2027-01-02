"""Drive-inbox ingest for manually uploaded finance documents.

Clone of the photos transport with one fixed destination table
(``base_manual_finance.documents``): the inbox (``manual-finance/inbox/``) receives
document blobs + metadata envelopes, rows upsert by provenance, and objects
promote inbox -> library keeping their account-keyed folder segment.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from personal_data_warehouse.export_batches import nested_mapping, parse_datetime
from personal_data_warehouse.objectstore import ObjectStore
from personal_data_warehouse.paired_file_inbox import PairedFileInbox

INBOX = PairedFileInbox("manual finance document", "manual-finance", "manual_finance_metadata", "manual_finance_document")


@dataclass(frozen=True)
class ManualFinanceDriveIngestSummary:
    metadata_seen: int
    rows_written: int
    objects_promoted: int


class ManualFinanceDriveIngestRunner:
    summary = ManualFinanceDriveIngestSummary

    def __init__(
        self,
        *,
        warehouse,
        metadata_source: Callable[[], Iterable[Mapping[str, Any]]],
        object_store: ObjectStore | None = None,
        logger,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self._warehouse = warehouse
        self._metadata_source = metadata_source
        self._object_store = object_store
        self._logger = logger
        self._now = now or (lambda: datetime.now(tz=UTC))

    def sync(self) -> ManualFinanceDriveIngestSummary:
        self._warehouse.ensure_manual_finance_tables()
        ingested_at = self._now()
        payloads = list(self._metadata_source())
        rows = [metadata_to_row(payload, ingested_at=ingested_at) for payload in payloads]
        self._warehouse.insert_manual_finance_documents(rows)
        promoted = 0
        if self._object_store is not None:
            for payload in payloads:
                promoted += INBOX.promote_payload(self._object_store, payload)
        self._logger.info("Ingested %s manual finance document envelope(s)", len(rows))
        return ManualFinanceDriveIngestSummary(
            metadata_seen=len(payloads),
            rows_written=len(rows),
            objects_promoted=promoted,
        )


def metadata_to_row(metadata: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    file_block = nested_mapping(metadata, "file")
    return INBOX.row(metadata, ingested_at=ingested_at) | {
        "original_path": str(file_block.get("original_path", "")),
        "file_modified_at": parse_datetime(file_block.get("file_modified_at", "")),
    }
