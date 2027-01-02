"""The gzipped JSONL batches device uploaders leave in the Drive inbox, and what reads them.

An uploader posts records to the app, which stores them as one object under
``<slug>/inbox/batches/``. A source's ingest writes each batch's rows, then
moves the object to ``<slug>/library/``, so a batch is in the inbox exactly
until its rows are stored.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
import gzip
from itertools import islice
import json
import threading
from typing import Any

from personal_data_warehouse.objectstore import ObjectStore

EPOCH = datetime.fromtimestamp(0, tz=UTC)


def read_datetime(value: str) -> datetime:
    """A timestamp in UTC; the epoch when it is empty. Raises on text that is not one."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00")) if value else EPOCH
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC)


def parse_datetime(value: object) -> datetime:
    """A timestamp in UTC; the epoch when it is missing or unreadable."""
    try:
        return read_datetime(str(value or ""))
    except ValueError:
        return EPOCH


def epoch_ms(value: object) -> datetime:
    millis = int_value(value)
    return EPOCH if millis <= 0 else datetime.fromtimestamp(millis / 1000, tz=UTC)


def int_value(value: object) -> int:
    # JSON numbers from the Go uploader may arrive as integral floats.
    try:
        return int(value) if isinstance(value, int) else int(float(str(value)))
    except (TypeError, ValueError, OverflowError):
        return 0


def sync_version(at: datetime) -> int:
    return int(at.astimezone(UTC).timestamp() * 1_000_000)


def raw_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)


def columns(
    payload: Mapping[str, Any],
    *,
    text: Iterable[str] = (),
    flags: Iterable[str] = (),
    ints: Iterable[str] = (),
    times: Iterable[str] = (),
) -> dict[str, Any]:
    """The columns an uploader's payload names as the table does, by type."""
    return {
        **{name: str(payload.get(name, "")) for name in text},
        **{name: int(bool(payload.get(name, False))) for name in flags},
        **{name: int(payload.get(name, 0) or 0) for name in ints},
        **{name: read_datetime(str(payload.get(name, ""))) for name in times},
    }


def nested_mapping(value: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    nested = value.get(key)
    return nested if isinstance(nested, Mapping) else {}


def batch_records(batch: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    records = batch.get("records")
    return [record for record in records if isinstance(record, Mapping)] if isinstance(records, list) else []


def load_json_object(object_store: ObjectStore, ref: Mapping[str, Any]) -> Mapping[str, Any]:
    payload = json.loads(object_store.get_object(ref).decode("utf-8"))
    if not isinstance(payload, Mapping):
        raise ValueError("Stored object did not contain a JSON object")
    return payload


def load_jsonl_gz_object(object_store: ObjectStore, ref: Mapping[str, Any]) -> Iterable[Mapping[str, Any]]:
    for line in gzip.decompress(object_store.get_object(ref)).decode("utf-8").splitlines():
        value = json.loads(line) if line.strip() else None
        if isinstance(value, Mapping):
            yield value


@dataclass(frozen=True)
class ExportInbox:
    """Where one source's batches wait, and the tags that find them."""

    source: str
    slug: str
    batch_kind: str
    blob_kind: str

    def iter_batch_payloads(self, *, object_store: ObjectStore, stage: str = "inbox") -> Iterable[Mapping[str, Any]]:
        """Yield batches oldest export first, loading one at a time."""
        dated = [
            (parse_datetime(listing.app_properties.get("exported_at")), listing.filename, listing)
            for listing in object_store.list_objects(kind=self.batch_kind, stage=stage)
        ]
        for exported_at, filename, listing in sorted(dated, key=lambda item: item[:2]):
            month = f"{exported_at:%Y/%m}/" if exported_at > EPOCH else ""
            yield {
                "schema_version": 1,
                "source": self.source,
                "batch_file": {
                    **listing.ref,
                    "storage_key": f"{self.slug}/{stage}/batches/{month}{filename}",
                    "content_sha256": str(listing.app_properties.get("content_sha256", "")),
                },
                "records": list(load_jsonl_gz_object(object_store, listing.ref)),
            }

    def has_batch_payloads(self, *, object_store: ObjectStore, stage: str = "inbox") -> bool:
        return object_store.find_object(kind=self.batch_kind, stage=stage) is not None

    def library_key(self, storage_key: str) -> str:
        inbox = f"{self.slug}/inbox/"
        return f"{self.slug}/library/{storage_key[len(inbox):]}" if storage_key.startswith(inbox) else storage_key

    def promote(self, object_store: ObjectStore, file: Mapping[str, Any]) -> int:
        """Move a stored file whose rows are written to the library; 1 if it moved."""
        key = str(file.get("storage_key", ""))
        if not file.get("storage_file_id") or self.library_key(key) == key:
            return 0
        object_store.move_object(file, new_object_key=self.library_key(key))
        return 1

    def library_record(self, record: Mapping[str, Any]) -> Mapping[str, Any]:
        """The record as its row is stored: its file's key is the one promotion gives it."""
        file = record_file(record)
        if not file:
            return record
        file = {**file, "storage_key": self.library_key(str(file.get("storage_key", "")))}
        return {**record, "record": {**record["record"], "file": file}}


def record_file(record: Mapping[str, Any]) -> Mapping[str, Any]:
    return nested_mapping(nested_mapping(record, "record"), "file")


class ExportBatchRunner:
    """Write and promote one batch at a time, so a first backfill never sits in memory.

    A source names its inbox, its summary (the counts ``write`` returns, which
    the asset reports) and the warehouse method that creates its tables.
    """

    inbox: ExportInbox
    summary: type
    ensure_tables: str

    def __init__(
        self,
        *,
        warehouse,
        batch_source: Callable[[], Iterable[Mapping[str, Any]]],
        object_store: ObjectStore | None = None,
        logger,
        max_batches: int = 0,
    ) -> None:
        self._warehouse = warehouse
        self._batch_source = batch_source
        self._object_store = object_store
        self._logger = logger
        self._max_batches = max_batches

    def write(self, records: list[Mapping[str, Any]]) -> dict[str, int]:
        raise NotImplementedError

    def sync(self):
        getattr(self._warehouse, self.ensure_tables)()
        batches = promoted = 0
        written: Counter[str] = Counter()
        # islice stops before it pulls the next batch, so the cap never
        # downloads a batch this run will not write.
        for batch in islice(self._batch_source(), self._max_batches or None):
            batches += 1
            written.update(self.write(batch_records(batch)))
            if self._object_store is not None:
                promoted += self.inbox.promote(self._object_store, nested_mapping(batch, "batch_file"))
        counts = ", ".join(f"{name}={count}" for name, count in written.items())
        self._logger.info("Ingested %s %s batches: %s", batches, self.inbox.source, counts)
        return self.summary(batches_seen=batches, files_promoted=promoted, **written)


@dataclass(frozen=True)
class MergedTable:
    """One table a merged export fills: the summary's count, which records, and how."""

    count: str
    insert: str
    to_row: Callable[..., dict[str, Any]]
    key: tuple[str, ...]
    record_types: tuple[str, ...]
    # Columns a newer record may leave out without clearing what an older one said.
    keep: tuple[str, ...] = ()


class MergedExportRunner:
    """Write every waiting batch as one, so records split over batches merge, then promote.

    Its records may each carry a stored file, promoted with its batch.
    """

    inbox: ExportInbox
    summary: type
    ensure_tables: str
    tables: tuple[MergedTable, ...] = ()

    def __init__(
        self,
        *,
        warehouse,
        batch_source: Callable[[], Iterable[Mapping[str, Any]]],
        object_store: ObjectStore | None = None,
        object_store_factory: Callable[[], ObjectStore] | None = None,
        promotion_workers: int = 1,
        logger,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        if object_store is not None and object_store_factory is not None:
            raise ValueError("pass only one of object_store or object_store_factory")
        self._warehouse = warehouse
        self._batch_source = batch_source
        self._store_factory = object_store_factory or ((lambda: object_store) if object_store is not None else None)
        self._promotion_workers = max(1, promotion_workers)
        self._thread_local = threading.local()
        self._logger = logger
        self._now = now or (lambda: datetime.now(tz=UTC))

    def write(self, records: list[Mapping[str, Any]], ingested_at: datetime) -> dict[str, int]:
        rows = [
            keyed_rows(
                (table.to_row(record, ingested_at=ingested_at) for record in records_of(records, *table.record_types)),
                *table.key, keep=table.keep,
            )
            for table in self.tables
        ]
        for table, table_rows in zip(self.tables, rows, strict=True):
            getattr(self._warehouse, table.insert)(table_rows)
        return {table.count: len(table_rows) for table, table_rows in zip(self.tables, rows, strict=True)}

    def sync(self):
        getattr(self._warehouse, self.ensure_tables)()
        batches = list(self._batch_source())
        records = [record for batch in batches for record in batch_records(batch)]
        files = [nested_mapping(batch, "batch_file") for batch in batches] + [record_file(record) for record in records]
        if self._store_factory is not None:
            records = [self.inbox.library_record(record) for record in records]
        written = self.write(sorted(records, key=lambda record: read_datetime(str(record.get("exported_at", "")))), self._now())
        promoted = 0
        if self._store_factory is not None:
            with ThreadPoolExecutor(self._promotion_workers, thread_name_prefix=f"{self.inbox.slug}-promote") as pool:
                moves = [pool.submit(self._promote, file) for file in files]
            # Read after the pool is done: one failed move must not cancel the rest.
            promoted = sum(move.result() for move in moves)
        counts = ", ".join(f"{name}={count}" for name, count in written.items())
        self._logger.info("Ingested %s %s batches: %s", len(batches), self.inbox.source, counts)
        return self.summary(batches_seen=len(batches), files_promoted=promoted, **written)

    def _promote(self, file: Mapping[str, Any]) -> int:
        # A Drive client is not safe to share between threads.
        if not hasattr(self._thread_local, "store"):
            self._thread_local.store = self._store_factory()
        return self.inbox.promote(self._thread_local.store, file)


def keyed_rows(rows: Iterable[dict[str, Any]], *key: str, keep: tuple[str, ...] = ()) -> list[dict[str, Any]]:
    """The last row for each key, as one record may come twice.

    A newer record can omit what an older one carried (a re-sent attachment
    manifest has no storage details, the record of its upload does), so a
    column in ``keep`` holds the older value when the newer is empty, as the
    upsert does for what the warehouse already has.
    """
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        identity = tuple(row[column] for column in key)
        previous = by_key.get(identity, {})
        by_key[identity] = {**row, **{name: previous[name] for name in keep if not row[name] and previous.get(name)}}
    return list(by_key.values())


def records_of(records: Iterable[Mapping[str, Any]], *record_types: str) -> list[Mapping[str, Any]]:
    return [record for record in records if str(record.get("record_type", "")) in record_types]
