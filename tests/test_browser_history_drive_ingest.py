from __future__ import annotations

from datetime import UTC, datetime, timedelta
import gzip
import json
import os

from dagster import DagsterInstance, SkipReason, build_sensor_context

from personal_data_warehouse.browser_history_drive_ingest import (
    BrowserHistoryDriveIngestRunner,
    iter_batch_payloads,
    record_to_visit_row,
)
from personal_data_warehouse.defs import browser_history_drive_ingest as defs_module
from personal_data_warehouse.objectstore import ObjectListing
from personal_data_warehouse.postgres import PostgresWarehouse
from dotenv import load_dotenv
import psycopg2
import pytest

from personal_data_warehouse.search_index import SearchChunkBuilder
from personal_data_warehouse.timeline import TimelineSyncEngine, adapter_by_name
from tests.conftest import cleanup_test_warehouse, make_test_schema


@pytest.fixture()
def warehouse():
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    wh = PostgresWarehouse(url, schema=make_test_schema())
    try:
        yield wh
    finally:
        cleanup_test_warehouse(wh)


class FakeLogger:
    def info(self, *_args, **_kwargs) -> None:
        pass


class FakeWarehouse:
    def __init__(self) -> None:
        self.ensure_called = False
        self.visits: list[dict[str, object]] = []

    def ensure_browser_history_tables(self) -> None:
        self.ensure_called = True

    def insert_browser_history_visits(self, rows) -> None:
        self.visits.extend(rows)


class FakeObjectStore:
    backend = "google_drive"

    def __init__(self, *, listings=None, payloads=None) -> None:
        self.listings = list(listings or [])
        self.payloads = dict(payloads or {})
        self.moved: list[tuple[str, str]] = []
        self.fetched: list[str] = []

    def list_objects(self, *, kind, stage=None, properties=None):
        return list(self.listings) if kind == "browser_history_export_batch" else []

    def find_object(self, *, kind, stage=None, properties=None):
        if kind == "browser_history_export_batch" and self.listings:
            return self.listings[0]
        return None

    def get_object(self, ref):
        self.fetched.append(str(ref["storage_file_id"]))
        return self.payloads[str(ref["storage_file_id"])]

    def move_object(self, ref, *, new_object_key, app_properties=None):
        self.moved.append((str(ref["storage_file_id"]), new_object_key))
        return {**ref, "storage_key": new_object_key}


def envelope(
    visit_id: str = "7",
    *,
    title: str = "Example page",
    exported_at: str = "2026-10-14T12:00:00+00:00",
    visited_at: str = "2026-10-14T11:59:00+00:00",
    url: str = "https://example.test/page",
    search_term: str = "",
):
    return {
        "schema_version": 1,
        "source": "browser_history",
        "account": "owner@example.test",
        "exported_at": exported_at,
        "record_type": "visit",
        "record": {
            "device": "testmac",
            "browser": "chrome",
            "profile": "Default",
            "profile_name": "Personal",
            "visit_id": visit_id,
            "url_id": "3",
            "url": url,
            "host": "example.test",
            "title": title,
            "visited_at": visited_at,
            "transition": "typed",
            # The Go uploader's JSON numbers arrive as floats in Python only
            # when they are large; accept both.
            "transition_raw": 805306369.0,
            "is_redirect": False,
            "is_synced": True,
            "from_visit_id": "0",
            "visit_duration_ms": 2500,
            "search_term": search_term,
            "raw": {"visit_source": None},
        },
    }


def listing(file_id: str, exported_at: str) -> ObjectListing:
    return ObjectListing(
        ref={"storage_backend": "google_drive", "storage_key": "", "storage_file_id": file_id, "storage_url": ""},
        app_properties={"content_sha256": file_id, "exported_at": exported_at},
        filename=f"{file_id}.jsonl.gz",
    )


def gz(*records) -> bytes:
    return gzip.compress("\n".join(json.dumps(record) for record in records).encode())


def test_record_to_visit_row_maps_every_column() -> None:
    row = record_to_visit_row(envelope())
    assert row["account"] == "owner@example.test"
    assert (row["device"], row["browser"], row["profile"], row["visit_id"]) == ("testmac", "chrome", "Default", "7")
    assert row["visited_at"] == datetime(2026, 10, 14, 11, 59, tzinfo=UTC)
    assert row["transition_raw"] == 805306369
    assert row["is_redirect"] == 0
    assert row["is_synced"] == 1
    assert row["visit_duration_ms"] == 2500
    assert row["sync_version"] == int(datetime(2026, 10, 14, 12, tzinfo=UTC).timestamp() * 1_000_000)


def test_drive_ingest_writes_and_promotes_each_batch_oldest_first_up_to_the_cap() -> None:
    store = FakeObjectStore(
        listings=[
            listing("newer", "2026-10-14T13:00:00+00:00"),
            listing("older", "2026-10-14T12:00:00+00:00"),
            listing("newest", "2026-10-14T14:00:00+00:00"),
        ],
        payloads={
            "older": gz(envelope("1"), envelope("1", title="later read of the same visit")),
            "newer": gz(envelope("2")),
            "newest": gz(envelope("3")),
        },
    )
    warehouse = FakeWarehouse()
    summary = BrowserHistoryDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: iter_batch_payloads(object_store=store),
        object_store=store,
        logger=FakeLogger(),
        max_batches=2,
    ).sync()

    assert warehouse.ensure_called
    assert summary.batches_seen == 2
    assert summary.visits_written == 2
    assert [v["visit_id"] for v in warehouse.visits] == ["1", "2"]
    assert warehouse.visits[0]["title"] == "later read of the same visit"
    assert store.moved == [
        ("older", "browser-history/library/batches/2026/10/older.jsonl.gz"),
        ("newer", "browser-history/library/batches/2026/10/newer.jsonl.gz"),
    ]
    # The cap never downloads a batch it will not write.
    assert store.fetched == ["older", "newer"]


def test_visits_round_trip_through_the_warehouse_and_upsert(warehouse) -> None:
    runner = BrowserHistoryDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [{"records": [envelope()]}],
        logger=FakeLogger(),
    )
    runner.sync()
    BrowserHistoryDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [
            {"records": [envelope(title="Renamed page", exported_at="2026-10-14T12:15:00+00:00")]}
        ],
        logger=FakeLogger(),
    ).sync()
    rows = warehouse._query_dicts(
        "SELECT title, visited_at, is_synced, transition_raw, raw_json FROM @browser_history_visits"
    )
    assert len(rows) == 1
    assert rows[0]["title"] == "Renamed page"
    assert rows[0]["visited_at"] == datetime(2026, 10, 14, 11, 59, tzinfo=UTC)
    assert rows[0]["is_synced"] == 1
    assert rows[0]["transition_raw"] == 805306369


BROWSER_ADAPTERS = ("browser_visit", "browser_search")


def ingest(warehouse, *envelopes) -> None:
    BrowserHistoryDriveIngestRunner(
        warehouse=warehouse, batch_source=lambda: [{"records": list(envelopes)}], logger=FakeLogger()
    ).sync()


def sync_timeline(warehouse) -> None:
    engine = TimelineSyncEngine(
        source_url=warehouse._database_url,
        source_schema=warehouse._schema,
        dest_schema=warehouse._schema,
        adapters=tuple(adapter_by_name(name) for name in BROWSER_ADAPTERS),
    )
    try:
        engine.run()
    finally:
        engine.close()


def browser_events(warehouse) -> list[dict[str, object]]:
    return warehouse._query_dicts(
        "SELECT adapter, event_id, occurred_at, title, source_pk, seq, first_seen_at "
        "FROM @timeline_events ORDER BY adapter, occurred_at, event_id"
    )


def visits_behind(warehouse, event) -> list[dict[str, object]]:
    keys = sorted(event["source_pk"])
    return warehouse._query_dicts(
        f"SELECT title, visited_at FROM @browser_history_visits WHERE {' AND '.join(f'{key} = %s' for key in keys)}",
        tuple(event["source_pk"][key] for key in keys),
    )


def test_a_visit_id_used_again_after_a_clear_is_a_second_visit(warehouse) -> None:
    """Clearing all history restarts Chromium's ids: the archived visit stays."""
    before = envelope("1", title="Before the clear", visited_at="2026-10-01T09:00:00.250000+00:00")
    after = envelope(
        "1", title="After the clear", visited_at="2026-10-14T11:00:00+00:00", exported_at="2026-10-14T13:00:00+00:00"
    )
    ingest(warehouse, before)
    sync_timeline(warehouse)
    ingest(warehouse, after)
    sync_timeline(warehouse)

    assert warehouse._query("SELECT title FROM @browser_history_visits ORDER BY visited_at") == [
        ("Before the clear",),
        ("After the clear",),
    ]
    events = browser_events(warehouse)
    assert [event["title"] for event in events] == ["Before the clear", "After the clear"]
    # Each event leads to its own visit and no other.
    assert [[row["title"] for row in visits_behind(warehouse, event)] for event in events] == [
        ["Before the clear"],
        ["After the clear"],
    ]

    # One batch may hold both, and the same batches again add and change nothing.
    ingest(warehouse, before, after)
    ingest(warehouse, before, after)
    sync_timeline(warehouse)
    assert warehouse._query("SELECT count(*) FROM @browser_history_visits") == [(2,)]
    assert browser_events(warehouse) == events


def test_a_new_page_under_a_reused_url_id_is_not_a_revisit(warehouse) -> None:
    """Page ids restart too, so 30 minutes after a clear one may name another page."""
    ingest(warehouse, envelope("9", title="Old page", visited_at="2026-10-14T11:00:00+00:00"))
    ingest(
        warehouse,
        envelope("1", title="New page", url="https://example.test/new", visited_at="2026-10-14T11:10:00+00:00"),
        envelope("2", title="Revisit", url="https://example.test/new", visited_at="2026-10-14T11:20:00+00:00"),
    )
    sync_timeline(warehouse)
    assert [event["title"] for event in browser_events(warehouse)] == ["Old page", "New page"]


OLD_KEY = "account, device, browser, profile, visit_id"


def rewind_to_the_old_key(warehouse) -> None:
    """Give the table and its stored events the shape they had before visited_at."""
    visits = warehouse.sql_relation("browser_history_visits")
    warehouse._command(f"ALTER TABLE {visits} DROP CONSTRAINT visits_pkey, ADD PRIMARY KEY ({OLD_KEY})")
    old_id = "regexp_replace({column}, '[|][^|]*$', '')"
    warehouse._command(
        f"UPDATE @timeline_events SET event_id = {old_id.format(column='event_id')}, source_pk = source_pk - 'visited_at'"
    )
    warehouse._command("DELETE FROM @search_chunks")
    warehouse._command("UPDATE @timeline_sync_state SET adapter_signature = 'before visited_at'")


def test_stored_visits_and_events_move_to_the_new_key_in_place(warehouse) -> None:
    warehouse.ensure_search_index_tables()
    ingest(
        warehouse,
        envelope("1", title="One page", visited_at="2026-10-01T09:00:00.250000+00:00"),
        envelope("2", title="A search", search_term="synthetic query", visited_at="2026-10-02T09:00:00+00:00"),
        envelope("3", title="Another page", visited_at="2026-10-03T09:00:00+00:00"),
    )
    sync_timeline(warehouse)
    present = browser_events(warehouse)
    rewind_to_the_old_key(warehouse)
    SearchChunkBuilder(warehouse).run()
    old_refs = [f"{event['adapter']}:{event['event_id']}" for event in browser_events(warehouse)]
    assert old_refs[0] == "browser_search:owner@example.test|testmac|chrome|Default|2"
    chunks = warehouse._query("SELECT count(*) FROM @search_chunks")

    ingest(warehouse)
    assert warehouse._primary_key_columns("browser_history_visits") == (*OLD_KEY.split(", "), "visited_at")
    assert warehouse._query("SELECT count(*) FROM @browser_history_visits") == [(3,)]

    sync_timeline(warehouse)
    moved = browser_events(warehouse)
    # The same rows under the ids the adapters give: none added, none written
    # again by the re-walk that follows (its seq is the rename's own).
    assert [{**event, "seq": 0} for event in moved] == [{**event, "seq": 0} for event in present]
    assert all(len(visits_behind(warehouse, event)) == 1 for event in moved)
    sync_timeline(warehouse)
    assert browser_events(warehouse) == moved

    # Search holds each event once, under its present id.
    SearchChunkBuilder(warehouse).run()
    assert warehouse._query("SELECT count(*) FROM @search_chunks") == chunks
    assert warehouse._query(
        "SELECT count(*) FROM @search_chunks c JOIN @timeline_events e USING (adapter, event_id)"
    ) == chunks

    # A ref saved before still opens its event, also once the id is used again.
    ingest(warehouse, envelope("1", title="After a clear", visited_at="2026-10-14T09:00:00+00:00"))
    sync_timeline(warehouse)
    titles = [
        warehouse._query("SELECT title FROM @timeline_context(%s, 0, 0)", (ref,)) for ref in old_refs
    ]
    assert titles == [[("Searched: synthetic query",)], [("One page",)], [("Another page",)]]
    for ref in ("browser_visit:owner@example.test", "browser_visit:owner@example.test|testmac|chrome|Default|99"):
        with pytest.raises(psycopg2.errors.RaiseException, match="no timeline event for ref"):
            warehouse._query("SELECT * FROM @timeline_context(%s, 0, 0)", (ref,))


def test_events_an_older_release_wrote_again_do_not_stay_twice(warehouse) -> None:
    """After a rollback the old code re-walks and adds each old id beside the new."""
    ingest(warehouse, envelope("1"), envelope("2", visited_at="2026-10-14T09:00:00+00:00"))
    sync_timeline(warehouse)
    present = browser_events(warehouse)
    warehouse._command(
        "INSERT INTO @timeline_events (adapter, event_id, source, kind, priority, occurred_at, source_table, source_pk) "
        "SELECT adapter, regexp_replace(event_id, '[|][^|]*$', ''), source, kind, priority, occurred_at, source_table, "
        "source_pk - 'visited_at' FROM @timeline_events"
    )
    warehouse._command("UPDATE @timeline_sync_state SET adapter_signature = 'before visited_at'")
    sync_timeline(warehouse)
    assert browser_events(warehouse) == present


def test_the_key_swap_gives_up_behind_a_held_lock_and_keeps_the_old_key(warehouse, monkeypatch) -> None:
    from personal_data_warehouse import postgres

    monkeypatch.setattr(postgres, "PRIMARY_KEY_SWAP_LOCK_TIMEOUT", "100ms")
    warehouse.ensure_browser_history_tables()
    visits = warehouse.sql_relation("browser_history_visits")
    warehouse._command(f"ALTER TABLE {visits} DROP CONSTRAINT visits_pkey, ADD PRIMARY KEY ({OLD_KEY})")
    with psycopg2.connect(warehouse._database_url) as reader, reader.cursor() as cursor:
        cursor.execute(f"SELECT count(*) FROM {visits}")
        with pytest.raises(psycopg2.errors.LockNotAvailable):
            warehouse.ensure_browser_history_tables()
    reader.close()
    assert warehouse._primary_key_columns("browser_history_visits") == tuple(OLD_KEY.split(", "))
    warehouse.ensure_browser_history_tables()
    assert warehouse._primary_key_columns("browser_history_visits")[-1] == "visited_at"


class FakeSettings:
    browser_history = type(
        "BrowserHistory", (), {"google_drive_folder_id": "folder", "google_drive_account": "owner@example.test"}
    )()


def test_sensor_skips_an_empty_inbox(monkeypatch) -> None:
    assert defs_module.browser_history_drive_inbox_sensor.minimum_interval_seconds == 60
    monkeypatch.setattr(defs_module, "load_settings", lambda **_kwargs: FakeSettings())
    monkeypatch.setattr(defs_module, "_browser_history_object_store", lambda _settings: object())
    monkeypatch.setattr(defs_module, "has_batch_payloads", lambda **_kwargs: False)
    with DagsterInstance.ephemeral() as instance:
        result = defs_module.browser_history_drive_inbox_sensor(build_sensor_context(instance=instance))
    assert isinstance(result, SkipReason)
