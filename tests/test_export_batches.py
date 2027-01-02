"""The JSONL batches every device posts: how they are listed, read, merged and promoted."""

from __future__ import annotations

from dataclasses import make_dataclass
from datetime import UTC, datetime
import gzip
import json
import logging
import threading
from types import SimpleNamespace

import pytest

from personal_data_warehouse import agent_sessions_drive_ingest
from personal_data_warehouse.defs.drive_inboxes import DRIVE_INBOXES
from personal_data_warehouse.export_batches import (
    EPOCH,
    ExportBatchRunner,
    ExportInbox,
    MergedExportRunner,
    MergedTable,
    columns,
    epoch_ms,
    int_value,
    keyed_rows,
    load_json_object,
    parse_datetime,
    read_datetime,
)
from personal_data_warehouse.objectstore import ObjectListing

INBOXES = {name: row.reader for name, row in DRIVE_INBOXES.items() if isinstance(row.reader, ExportInbox)}
INBOXES["agent_sessions"] = agent_sessions_drive_ingest.INBOX
# The app writes these keys and kinds (app/internal/server), so they are fixed.
WRITTEN_BY_THE_APP = {
    "agent_sessions": ("agent-sessions", "agent_sessions_export_batch"),
    "android_location": ("android-location", "android_location_export_batch"),
    "android_messages": ("android-messages", "android_message_export_batch"),
    "android_notifications": ("android-notifications", "android_notification_export_batch"),
    "android_screen_time": ("android-screen-time", "android_screen_time_export_batch"),
    "apple_contacts": ("apple-contacts", "apple_contact_export_batch"),
    "apple_messages": ("apple-messages", "apple_message_export_batch"),
    "browser_history": ("browser-history", "browser_history_export_batch"),
    "openwhoop": ("openwhoop", "openwhoop_export_batch"),
    "scans": ("scans", "scan_export_batch"),
    "whatsapp": ("whatsapp", "whatsapp_export_batch"),
    "x": ("x", "x_export_batch"),
}
INBOX = ExportInbox("toy", "toy-app", "toy_batch", "toy_blob")
Summary = make_dataclass("Summary", ["batches_seen", "files_promoted", "rows_written"])


class Store:
    """An object store of batches: filename to (exported_at, records)."""

    def __init__(self, batches=None) -> None:
        self.batches, self.read, self.moved = batches or {}, [], []

    def list_objects(self, *, kind, stage):
        return [
            ObjectListing(
                ref={"storage_file_id": name}, filename=name,
                app_properties={"exported_at": at, "content_sha256": f"sha-{name}"},
            )
            for name, (at, _) in self.batches.items()
            if kind == INBOX.batch_kind and stage == "inbox"
        ]

    def find_object(self, *, kind, stage):
        return next(iter(self.list_objects(kind=kind, stage=stage)), None)

    def get_object(self, ref):
        self.read.append(ref["storage_file_id"])
        lines = [json.dumps(record) for record in self.batches[ref["storage_file_id"]][1]]
        return gzip.compress("\n".join([*lines, "", "[1]"]).encode())

    def move_object(self, ref, *, new_object_key):
        self.moved.append((ref["storage_file_id"], new_object_key))


def record(key, value="", exported_at="2026-05-01T00:00:00Z", **file):
    payload = {"key": key, "value": value, **({"file": file} if file else {})}
    return {"record_type": "toy", "exported_at": exported_at, "record": payload}


def to_row(envelope, **_):
    payload = envelope["record"]
    return {"key": payload["key"], "value": payload["value"], "file": payload.get("file", {}).get("storage_key", "")}


class Warehouse:
    def __init__(self) -> None:
        self.calls = []

    def ensure_toy_tables(self):
        self.calls.append("ensure")

    def insert_toys(self, rows):
        self.calls.append(rows)


class OneByOne(ExportBatchRunner):
    inbox, summary, ensure_tables = INBOX, Summary, "ensure_toy_tables"

    def write(self, records):
        self._warehouse.insert_toys([to_row(item) for item in records])
        return {"rows_written": len(records)}


class Merged(MergedExportRunner):
    inbox, summary, ensure_tables = INBOX, Summary, "ensure_toy_tables"
    tables = (MergedTable("rows_written", "insert_toys", to_row, ("key",), ("toy",), keep=("value",)),)


def run(runner, store, **options):
    warehouse = Warehouse()
    summary = runner(
        warehouse=warehouse, batch_source=lambda: INBOX.iter_batch_payloads(object_store=store),
        logger=logging.getLogger(__name__), **options,
    ).sync()
    return warehouse.calls, summary


def test_each_source_reads_the_keys_and_kinds_the_app_writes() -> None:
    assert {name: (inbox.slug, inbox.batch_kind) for name, inbox in INBOXES.items()} == WRITTEN_BY_THE_APP
    assert all(inbox.source == name for name, inbox in INBOXES.items())


def test_batches_are_read_oldest_export_first_and_one_at_a_time() -> None:
    store = Store({
        "b": ("2026-05-02T00:00:00Z", [record("later")]),
        "a": ("2026-04-30T23:00:00-02:00", [record("first")]),
        "undated": ("", []),
    })
    assert INBOX.has_batch_payloads(object_store=store)
    assert not INBOX.has_batch_payloads(object_store=store, stage="library")
    batches = INBOX.iter_batch_payloads(object_store=store)
    assert next(batches)["batch_file"]["storage_key"] == "toy-app/inbox/batches/undated"
    assert store.read == ["undated"]
    first, later = batches
    assert first["batch_file"] == {
        "storage_file_id": "a", "storage_key": "toy-app/inbox/batches/2026/05/a", "content_sha256": "sha-a",
    }
    assert [item["record"]["key"] for item in (*first["records"], *later["records"])] == ["first", "later"]


def test_a_capped_run_never_downloads_a_batch_it_will_not_write() -> None:
    store = Store({name: ("2026-05-01T00:00:00Z", [record(name)]) for name in "abc"})
    calls, summary = run(OneByOne, store, object_store=store, max_batches=2)
    assert store.read == ["a", "b"]
    assert len(calls) == 3
    assert (summary.batches_seen, summary.rows_written, summary.files_promoted) == (2, 2, 2)
    assert store.moved == [(name, f"toy-app/library/batches/2026/05/{name}") for name in "ab"]


def test_a_batch_whose_rows_were_not_written_stays_in_the_inbox() -> None:
    store = Store({"a": ("2026-05-01T00:00:00Z", [{"record": {}, "record_type": "toy"}])})
    for runner in (OneByOne, Merged):
        with pytest.raises(KeyError):
            run(runner, store, object_store=store)
    assert store.moved == []


def test_merged_batches_keep_the_newest_record_and_what_only_an_older_one_said() -> None:
    stored = {"storage_file_id": "file", "storage_key": "toy-app/inbox/files/1"}
    done = {"storage_file_id": "done", "storage_key": "toy-app/library/files/2"}
    store = Store({
        "a": ("2026-05-01T00:00:00Z", [record("k", "old"), record("other", "x", **done)]),
        "b": ("2026-05-02T00:00:00Z", [record("k", "", "2026-05-02T00:00:00Z", **stored), {"record_type": "unknown"}]),
    })
    calls, summary = run(Merged, store, object_store=store)
    assert calls[1] == [
        {"key": "k", "value": "old", "file": "toy-app/library/files/1"},
        {"key": "other", "value": "x", "file": "toy-app/library/files/2"},
    ]
    # Both batches and the one file still in the inbox; the other is there already.
    assert summary.files_promoted == 3
    assert ("file", "toy-app/library/files/1") in store.moved
    assert "done" not in dict(store.moved)
    calls, summary = run(Merged, store)
    assert (summary.files_promoted, calls[1][0]["file"]) == (0, "toy-app/inbox/files/1")


def test_one_file_that_cannot_move_fails_the_run_after_every_other_moved() -> None:
    store = Store({name: ("2026-05-01T00:00:00Z", []) for name in "abcdef"})
    move = store.move_object

    def move_object(ref, *, new_object_key):
        if ref["storage_file_id"] == "a":
            raise RuntimeError("gone from Drive")
        move(ref, new_object_key=new_object_key)

    store.move_object = move_object
    with pytest.raises(RuntimeError, match="gone from Drive"):
        run(Merged, store, object_store=store)
    assert [name for name, _ in store.moved] == list("bcdef")


def test_each_promotion_thread_has_a_store_of_its_own() -> None:
    inbox = Store({str(n): ("2026-05-01T00:00:00Z", []) for n in range(8)})
    together, stores, used = threading.Barrier(4, timeout=10), [], set()

    def factory():
        owner = threading.get_ident()

        def move_object(_ref, *, new_object_key):
            assert threading.get_ident() == owner
            if owner not in used:
                used.add(owner)
                together.wait()

        stores.append(SimpleNamespace(move_object=move_object))
        return stores[-1]

    _, summary = run(Merged, inbox, object_store_factory=factory, promotion_workers=4)
    assert (summary.files_promoted, len(stores)) == (8, 4)
    with pytest.raises(ValueError, match="only one"):
        run(Merged, inbox, object_store=inbox, object_store_factory=factory)


def test_a_sidecar_that_is_not_an_object_is_refused() -> None:
    with pytest.raises(ValueError, match="JSON object"):
        load_json_object(SimpleNamespace(get_object=lambda _ref: b"[]"), {})


def test_rows_are_keyed_without_mixing_zero_and_absent() -> None:
    rows = [{"id": 0, "n": 1}, {"id": 0, "n": 2}, {"id": 1, "n": 3}]
    assert keyed_rows(rows, "id") == [{"id": 0, "n": 2}, {"id": 1, "n": 3}]


def test_values_are_read_as_the_uploaders_send_them() -> None:
    noon = datetime(2026, 5, 1, 12, tzinfo=UTC)
    assert parse_datetime("2026-05-01T12:00:00") == read_datetime("2026-05-01T14:00:00+02:00") == noon
    assert parse_datetime(noon) == noon
    assert parse_datetime(None) == parse_datetime("soon") == read_datetime("") == EPOCH
    with pytest.raises(ValueError):
        read_datetime("soon")
    assert epoch_ms(1_500) == datetime(1970, 1, 1, 0, 0, 1, 500_000, tzinfo=UTC)
    assert epoch_ms(-1) == epoch_ms(None) == EPOCH
    assert [int_value(value) for value in (7.0, "7", True, None, "x", float("nan"), 2**60 + 1)] == [
        7, 7, 1, 0, 0, 0, 2**60 + 1,
    ]
    assert columns({"n": None, "t": 5, "f": 1}, text=("t", "missing"), flags=("f", "g"), ints=("n",), times=("at",)) == {
        "t": "5", "missing": "", "f": 1, "g": 0, "n": 0, "at": EPOCH,
    }
