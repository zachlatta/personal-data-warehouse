"""Drive-inbox ingest for the shared photos transport.

One inbox (``photos/inbox/``) receives every photo source's blobs + metadata
envelopes; each envelope's ``source`` routes its row into that source's raw
table via ``PHOTO_SOURCE_RELATIONS`` — the agent-sessions pattern. Unknown
sources fail loud (a typo'd slug must never silently drop photos).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import islice
from typing import Any

from personal_data_warehouse.export_batches import nested_mapping, parse_datetime
from personal_data_warehouse.objectstore import ObjectStore
from personal_data_warehouse.paired_file_inbox import PairedFileInbox
from personal_data_warehouse.relations import PHOTO_SOURCE_RELATIONS

INBOX = PairedFileInbox("photo", "photos", "photo_metadata", "photo_file")
# A full historical inbox walk can exceed Dagster's four-hour run cap. Keep
# each pass comfortably bounded, and persist/move smaller groups throughout
# the pass so a canceled run still shrinks the inbox instead of starting over.
PHOTOS_DRIVE_INGEST_MAX_PAYLOADS_PER_RUN = 500
PHOTOS_DRIVE_INGEST_WRITE_BATCH_SIZE = 25


@dataclass(frozen=True)
class PhotosDriveIngestSummary:
    metadata_seen: int
    rows_written: int
    objects_promoted: int


class PhotosDriveIngestRunner:
    summary = PhotosDriveIngestSummary

    def __init__(
        self,
        *,
        warehouse,
        metadata_source: Callable[[], Iterable[Mapping[str, Any]]],
        object_store: ObjectStore | None = None,
        logger,
        now: Callable[[], datetime] | None = None,
        max_payloads: int | None = None,
        write_batch_size: int = PHOTOS_DRIVE_INGEST_WRITE_BATCH_SIZE,
    ) -> None:
        if max_payloads is not None and max_payloads < 1:
            raise ValueError("max_payloads must be at least 1")
        if write_batch_size < 1:
            raise ValueError("write_batch_size must be at least 1")
        self._warehouse = warehouse
        self._metadata_source = metadata_source
        self._object_store = object_store
        self._logger = logger
        self._now = now or (lambda: datetime.now(tz=UTC))
        self._max_payloads = max_payloads
        self._write_batch_size = write_batch_size

    def sync(self) -> PhotosDriveIngestSummary:
        self._warehouse.ensure_photos_tables()
        ingested_at = self._now()
        payloads = iter(self._metadata_source())
        if self._max_payloads is not None:
            payloads = islice(payloads, self._max_payloads)

        metadata_seen = 0
        rows_written = 0
        promoted = 0
        tables_seen: set[str] = set()
        batch: list[Mapping[str, Any]] = []
        for payload in payloads:
            batch.append(payload)
            if len(batch) < self._write_batch_size:
                continue
            batch_rows, batch_promoted, batch_tables = self._sync_batch(
                batch,
                ingested_at=ingested_at,
            )
            metadata_seen += len(batch)
            rows_written += batch_rows
            promoted += batch_promoted
            tables_seen.update(batch_tables)
            batch = []
        if batch:
            batch_rows, batch_promoted, batch_tables = self._sync_batch(
                batch,
                ingested_at=ingested_at,
            )
            metadata_seen += len(batch)
            rows_written += batch_rows
            promoted += batch_promoted
            tables_seen.update(batch_tables)

        self._logger.info(
            "Ingested %s photo metadata envelope(s) into %s table(s); promoted %s object(s)",
            rows_written,
            len(tables_seen),
            promoted,
        )
        return PhotosDriveIngestSummary(
            metadata_seen=metadata_seen,
            rows_written=rows_written,
            objects_promoted=promoted,
        )

    def _sync_batch(
        self,
        payloads: list[Mapping[str, Any]],
        *,
        ingested_at: datetime,
    ) -> tuple[int, int, set[str]]:
        rows_by_table: dict[str, list[dict[str, Any]]] = {}
        for payload in payloads:
            table = photo_source_table(payload)
            rows_by_table.setdefault(table, []).append(
                metadata_to_row(payload, ingested_at=ingested_at)
            )
        for table, rows in rows_by_table.items():
            self._warehouse.insert_photo_source_files(table, rows)
        promoted = 0
        if self._object_store is not None:
            for payload in payloads:
                promoted += INBOX.promote_payload(self._object_store, payload)
        rows_written = sum(len(rows) for rows in rows_by_table.values())
        return rows_written, promoted, set(rows_by_table)


def photo_source_table(payload: Mapping[str, Any]) -> str:
    source = str(payload.get("source", ""))
    table = PHOTO_SOURCE_RELATIONS.get(source)
    if table is None:
        raise ValueError(
            f"Unknown photo source {source!r} in metadata envelope; register it in "
            "PHOTO_SOURCE_RELATIONS (relations.py) with its raw table before ingesting"
        )
    return table


def metadata_to_row(metadata: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    file_block = nested_mapping(metadata, "file")
    wall_clock = str(file_block.get("captured_at", ""))
    tz_offset = str(file_block.get("capture_tz_offset", ""))
    return INBOX.row(metadata, ingested_at=ingested_at) | {
        "role": str(file_block.get("role", "")),
        "width": int(file_block.get("width", 0) or 0),
        "height": int(file_block.get("height", 0) or 0),
        # The phone's wall clock, with its offset when it sent one.
        "captured_at": parse_datetime(wall_clock and wall_clock + tz_offset),
        "capture_tz_offset": tz_offset,
        "camera_make": str(file_block.get("camera_make", "")),
        "camera_model": str(file_block.get("camera_model", "")),
    }
