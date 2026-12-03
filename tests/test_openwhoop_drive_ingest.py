"""The OpenWhoop Drive reader: phone batches into base_openwhoop.

Synthetic heart rate only: no real data from any phone.
"""

from __future__ import annotations

from datetime import UTC, datetime
import gzip
import json
import os

from dagster import DagsterInstance, SkipReason, build_sensor_context
from dotenv import load_dotenv
import pytest

from personal_data_warehouse.defs import openwhoop_drive_ingest as defs_module
from personal_data_warehouse.objectstore import ObjectListing
from personal_data_warehouse.openwhoop_drive_ingest import (
    OpenWhoopDriveIngestRunner,
    iter_batch_payloads,
    record_to_activity_row,
    record_to_cycle_row,
    record_to_raw_frame_row,
    record_to_sample_row,
    record_to_strap_event_row,
)
from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import cleanup_test_warehouse, make_test_schema

EPOCH = datetime.fromtimestamp(0, tz=UTC)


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
        self.samples: list[dict[str, object]] = []
        self.cycles: list[dict[str, object]] = []
        self.activities: list[dict[str, object]] = []
        self.frames: list[dict[str, object]] = []
        self.events: list[dict[str, object]] = []

    def ensure_openwhoop_tables(self) -> None:
        self.ensure_called = True

    def insert_openwhoop_hr_samples(self, rows) -> None:
        self.samples.extend(rows)

    def insert_openwhoop_daily_cycles(self, rows) -> None:
        self.cycles.extend(rows)

    def insert_openwhoop_activities(self, rows) -> None:
        self.activities.extend(rows)

    def insert_openwhoop_raw_ble_frames(self, rows) -> None:
        self.frames.extend(rows)

    def insert_openwhoop_strap_events(self, rows) -> None:
        self.events.extend(rows)


class FakeObjectStore:
    backend = "google_drive"

    def __init__(self, *, listings=None, payloads=None) -> None:
        self.listings = list(listings or [])
        self.payloads = dict(payloads or {})
        self.moved: list[tuple[str, str]] = []

    def list_objects(self, *, kind, stage=None, properties=None):
        return list(self.listings) if kind == "openwhoop_export_batch" else []

    def find_object(self, *, kind, stage=None, properties=None):
        if kind == "openwhoop_export_batch" and self.listings:
            return self.listings[0]
        return None

    def get_object(self, ref):
        return self.payloads[str(ref["storage_file_id"])]

    def move_object(self, ref, *, new_object_key, app_properties=None):
        self.moved.append((str(ref["storage_file_id"]), new_object_key))
        return {**ref, "storage_key": new_object_key}


SAMPLE_MS = 1796000000123


def sample(ms: int = SAMPLE_MS, bpm: int = 62, rr=(968.25, 975.5), **raw):
    """An hr_samples record as the uploader sends it."""
    return {"timestampMs": ms, "bpm": bpm, "source": "ble", "rr_intervals_ms": list(rr), "raw_json": raw}


def cycle(cycle_id: str = "2026-11-29", strain: float = 7.25, **overrides):
    record = {
        "cycleId": cycle_id,
        "startMs": 1795960800000,
        "endMs": None,
        "sleepStartMs": 1795930000000,
        "sleepEndMs": 1795957000000,
        "dayLabel": "Sun",
        "strain": strain,
        "recoveryScore": None,
        "rhrBpm": 52.5,
        "hrvMs": 71.25,
        "sleepPerformancePct": 88.0,
        "sleepEfficiencyPct": 93.5,
        "sleepConsistencyPct": 80.0,
        "sleepNeedMinutes": 470.0,
        "asleepMinutes": 431.0,
        "lightMinutes": 210.0,
        "swsMinutes": 95.0,
        "remMinutes": 126.0,
        "awakeMinutes": 24.0,
        "respiratoryRate": 14.5,
        "spo2Pct": 96.0,
        "skinTempC": 33.75,
        "kilojoules": 9100.0,
        "avgHr": 64,
        "maxHr": 151,
        "source": "local",
        "raw_json": {},
    }
    record.update(overrides)
    return record


def activity(activity_id: str = "auto-1795990000000", sport: str = "Activity", auto: int = 1):
    return {
        "id": activity_id,
        "startMs": 1795990000000,
        "endMs": 1795992400000,
        "sportName": sport,
        "strain": 9.5,
        "avgHr": 128,
        "maxHr": 166,
        "kilojoules": 1250.5,
        "z0Min": 1.0,
        "z1Min": 4.0,
        "z2Min": 12.0,
        "z3Min": 15.0,
        "z4Min": 6.0,
        "z5Min": 2.0,
        "isAutoDetected": auto,
        "source": "local",
        "raw_json": {},
    }


FRAME_MS = 1796000500250


def frame(row_id: int = 7, received_ms: int = FRAME_MS, strap_ms: int | None = FRAME_MS - 3_600_000, payload="0aFF10", **raw):
    """A raw_ble_frames record as the uploader sends it (synthetic bytes)."""
    return {
        "id": row_id,
        "receivedAtMs": received_ms,
        "strapTimeMs": strap_ms,
        "characteristic": "fd4b0005",
        "packetType": 47,
        "commandOrEvent": 128,
        "parsedAs": "historical" if strap_ms is not None else "unknown",
        "payloadHex": payload,
        "raw_json": raw,
    }


def strap_event(row_id: int = 3, at_ms: int = FRAME_MS, kind: str = "battery", value: int | None = 81, detail=None):
    return {"id": row_id, "timestampMs": at_ms, "type": kind, "value": value, "detail": detail, "raw_json": {}}


def envelope(record_type, record, *, device: str = "testphone", exported_at: str = "2026-11-29T23:10:00+00:00"):
    return {
        "schema_version": 1,
        "source": "openwhoop",
        "account": "owner@example.test",
        "device": device,
        "exported_at": exported_at,
        "record_type": record_type,
        "record": record,
    }


def listing(file_id: str, exported_at: str) -> ObjectListing:
    return ObjectListing(
        ref={"storage_backend": "google_drive", "storage_key": "", "storage_file_id": file_id, "storage_url": ""},
        app_properties={"content_sha256": file_id, "exported_at": exported_at},
        filename=f"{file_id}.jsonl.gz",
    )


def gz(*records) -> bytes:
    return gzip.compress("\n".join(json.dumps(record) for record in records).encode())


def test_record_to_sample_row_maps_time_bpm_rr_and_unknown_columns() -> None:
    row = record_to_sample_row(envelope("hr_sample", sample(skinContact=1)))
    assert (row["account"], row["device"]) == ("owner@example.test", "testphone")
    assert row["sample_at"] == datetime.fromtimestamp(SAMPLE_MS / 1000, tz=UTC)
    assert (row["bpm"], row["rr_intervals_ms"], row["source"]) == (62, [968.25, 975.5], "ble")
    assert row["raw_json"] == {"skinContact": 1}
    assert row["synced_at"] == datetime(2026, 11, 29, 23, 10, tzinfo=UTC)
    # No RR from the strap: an empty list, never a made-up interval.
    assert record_to_sample_row(envelope("hr_sample", sample(rr=())))["rr_intervals_ms"] == []
    garbage = record_to_sample_row(envelope("hr_sample", {**sample(), "rr_intervals_ms": "805,812"}))
    assert garbage["rr_intervals_ms"] == []


def test_record_to_cycle_row_keeps_the_apps_estimates_and_absence_as_the_epoch() -> None:
    row = record_to_cycle_row(envelope("daily_cycle", cycle()))
    assert row["cycle_id"] == "2026-11-29"
    assert row["start_at"] == datetime.fromtimestamp(1795960800, tz=UTC)
    assert row["end_at"] == EPOCH  # the day still running
    assert row["recovery_score"] == 0  # not scored yet
    assert (row["strain"], row["resting_heart_rate_bpm"], row["hrv_ms"]) == (7.25, 52.5, 71.25)
    assert (row["sws_minutes"], row["spo2_percentage"], row["skin_temp_celsius"]) == (95.0, 96.0, 33.75)
    assert (row["kilojoule"], row["average_heart_rate"], row["max_heart_rate"]) == (9100.0, 64, 151)
    assert row["source"] == "local"


def test_record_to_activity_row_maps_zones() -> None:
    row = record_to_activity_row(envelope("activity", activity()))
    assert (row["activity_id"], row["sport_name"], row["is_auto_detected"]) == ("auto-1795990000000", "Activity", 1)
    assert [row[f"zone{i}_minutes"] for i in range(6)] == [1.0, 4.0, 12.0, 15.0, 6.0, 2.0]
    assert row["end_at"] == datetime.fromtimestamp(1795992400, tz=UTC)


def test_record_to_raw_frame_row_decodes_the_hex_payload_and_keeps_a_null_strap_time() -> None:
    row = record_to_raw_frame_row(envelope("raw_ble_frame", frame(rssi=-61)))
    assert row["received_at"] == datetime.fromtimestamp(FRAME_MS / 1000, tz=UTC)
    assert row["strap_time"] == datetime.fromtimestamp((FRAME_MS - 3_600_000) / 1000, tz=UTC)
    assert (row["phone_row_id"], row["characteristic"], row["packet_type"], row["command_or_event"]) == (
        7,
        "fd4b0005",
        47,
        128,
    )
    assert (row["parsed_as"], row["payload"], row["payload_bytes"]) == ("historical", b"\x0a\xff\x10", 3)
    assert row["raw_json"] == {"rssi": -61}
    # Not a historical record: no strap time, and NULL says so (not the epoch).
    assert record_to_raw_frame_row(envelope("raw_ble_frame", frame(strap_ms=None)))["strap_time"] is None
    # Hex that does not decode is kept, not dropped: the bytes stay empty and
    # the text rides in raw_json for whoever decodes later.
    bad = record_to_raw_frame_row(envelope("raw_ble_frame", frame(payload="0g")))
    assert (bad["payload"], bad["payload_bytes"], bad["raw_json"]) == (b"", 0, {"payloadHex": "0g"})


def test_record_to_strap_event_row_keeps_a_null_value_and_detail() -> None:
    row = record_to_strap_event_row(envelope("strap_event", strap_event()))
    assert (row["phone_row_id"], row["type"], row["value"], row["detail"]) == (3, "battery", 81, "")
    assert row["event_at"] == datetime.fromtimestamp(FRAME_MS / 1000, tz=UTC)
    wrist = record_to_strap_event_row(envelope("strap_event", strap_event(kind="wrist_off", value=None, detail="x")))
    assert (wrist["value"], wrist["detail"]) == (None, "x")


def test_drive_ingest_splits_records_dedupes_and_promotes() -> None:
    store = FakeObjectStore(
        listings=[listing("b", "2026-11-29T23:15:00+00:00"), listing("a", "2026-11-29T23:10:00+00:00")],
        payloads={
            # The uploader's overlap re-sends a sample: one row.
            "a": gz(
                envelope("hr_sample", sample()),
                envelope("hr_sample", sample()),
                envelope("daily_cycle", cycle()),
                envelope("activity", activity()),
            ),
            # A second device with the same sample time is its own row.
            # A record with no time is dropped, not filed at the epoch.
            "b": gz(
                envelope("hr_sample", sample(), device="tablet"),
                {"record_type": "strap_event"},
                envelope("raw_ble_frame", frame()),
                envelope("raw_ble_frame", frame()),
                envelope("strap_event", strap_event()),
            ),
        },
    )
    warehouse = FakeWarehouse()
    summary = OpenWhoopDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: iter_batch_payloads(object_store=store),
        object_store=store,
        logger=FakeLogger(),
    ).sync()
    assert warehouse.ensure_called
    assert (
        summary.batches_seen,
        summary.samples_written,
        summary.cycles_written,
        summary.activities_written,
        summary.files_promoted,
        summary.frames_written,
        summary.strap_events_written,
    ) == (2, 2, 1, 1, 2, 1, 1)
    assert [s["device"] for s in warehouse.samples] == ["testphone", "tablet"]
    assert store.moved[0] == ("a", "openwhoop/library/batches/2026/11/a.jsonl.gz")


def _run(warehouse, *envelopes) -> None:
    OpenWhoopDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [{"records": list(envelopes)}],
        logger=FakeLogger(),
    ).sync()


def test_re_promoting_a_batch_lands_each_sample_once(warehouse) -> None:
    batch = [envelope("hr_sample", sample(SAMPLE_MS + i * 1000, bpm=60 + i)) for i in range(5)]
    _run(warehouse, *batch)
    _run(warehouse, *batch)
    # The next run's overlap re-sends the last two with a later export.
    _run(warehouse, *[{**e, "exported_at": "2026-11-29T23:15:00+00:00"} for e in batch[3:]])
    rows = warehouse._query_dicts(
        "SELECT sample_at, bpm, rr_intervals_ms, raw_json FROM @openwhoop_hr_samples ORDER BY sample_at"
    )
    assert [r["bpm"] for r in rows] == [60, 61, 62, 63, 64]
    assert rows[0]["rr_intervals_ms"] == [968.25, 975.5]
    assert rows[0]["raw_json"] == {}
    columns = {
        r["column_name"]: r["data_type"]
        for r in warehouse._query_dicts(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = 'hr_samples'",
            (warehouse._object_schema("openwhoop_hr_samples"),),
        )
    }
    assert columns["rr_intervals_ms"] == "ARRAY"
    assert columns["bpm"] == "bigint" and columns["sample_at"] == "timestamp with time zone"


def test_raw_frames_and_strap_events_round_trip_and_re_sends_land_once(warehouse) -> None:
    payload = bytes(range(112)).hex()
    batch = [
        envelope("raw_ble_frame", frame(1, payload=payload)),
        envelope("raw_ble_frame", frame(2, received_ms=FRAME_MS + 10, strap_ms=None, payload="aa")),
        envelope("strap_event", strap_event(1)),
        envelope("strap_event", strap_event(2, at_ms=FRAME_MS + 5, kind="wrist_on", value=None)),
    ]
    _run(warehouse, *batch)
    # The uploader's ten-minute overlap re-sends the batch with a later export.
    _run(warehouse, *[{**e, "exported_at": "2026-11-29T23:15:00+00:00"} for e in batch])
    # The app's database was recreated: its row ids start again at 1, at a
    # later time. A row of its own, not an overwrite of the first frame.
    _run(warehouse, envelope("raw_ble_frame", frame(1, received_ms=FRAME_MS + 86_400_000, payload="bb")))
    frames = warehouse._query_dicts(
        "SELECT phone_row_id, strap_time, payload, payload_bytes, parsed_as FROM @openwhoop_raw_ble_frames "
        "ORDER BY received_at"
    )
    assert [(f["phone_row_id"], bytes(f["payload"]), f["payload_bytes"]) for f in frames] == [
        (1, bytes(range(112)), 112),
        (2, b"\xaa", 1),
        (1, b"\xbb", 1),
    ]
    assert frames[0]["strap_time"] == datetime.fromtimestamp((FRAME_MS - 3_600_000) / 1000, tz=UTC)
    assert frames[1]["strap_time"] is None
    events = warehouse._query_dicts("SELECT type, value FROM @openwhoop_strap_events ORDER BY event_at")
    assert events == [{"type": "battery", "value": 81}, {"type": "wrist_on", "value": None}]
    columns = {
        (r["table_name"], r["column_name"]): (r["data_type"], r["is_nullable"])
        for r in warehouse._query_dicts(
            "SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name IN ('raw_ble_frames', 'strap_events')",
            (warehouse._object_schema("openwhoop_raw_ble_frames"),),
        )
    }
    assert columns[("raw_ble_frames", "payload")] == ("bytea", "NO")
    assert columns[("raw_ble_frames", "strap_time")] == ("timestamp with time zone", "YES")
    assert columns[("strap_events", "value")] == ("bigint", "YES")
    # Only the two documented exceptions are nullable.
    assert sorted(k for k, (_, nullable) in columns.items() if nullable == "YES") == [
        ("raw_ble_frames", "strap_time"),
        ("strap_events", "value"),
    ]


def test_a_recomputed_day_and_a_relabelled_activity_replace_the_old_row(warehouse) -> None:
    _run(warehouse, envelope("daily_cycle", cycle(strain=4.0)), envelope("activity", activity()))
    later = "2026-11-30T02:00:00+00:00"
    _run(
        warehouse,
        envelope("daily_cycle", cycle(strain=11.5, endMs=1796047200000, recoveryScore=66), exported_at=later),
        envelope("activity", activity(sport="Running", auto=0), exported_at=later),
    )
    # A batch exported earlier but promoted late does not undo the update.
    _run(warehouse, envelope("daily_cycle", cycle(strain=4.0), exported_at="2026-11-29T20:00:00+00:00"))
    cycles = warehouse._query_dicts("SELECT cycle_id, strain, recovery_score, end_at FROM @openwhoop_daily_cycles")
    assert [(c["cycle_id"], c["strain"], c["recovery_score"]) for c in cycles] == [("2026-11-29", 11.5, 66)]
    assert cycles[0]["end_at"] == datetime.fromtimestamp(1796047200, tz=UTC)
    activities = warehouse._query_dicts("SELECT sport_name, is_auto_detected FROM @openwhoop_activities")
    assert activities == [{"sport_name": "Running", "is_auto_detected": 0}]


def test_sensor_skips_when_nothing_is_waiting(monkeypatch) -> None:
    monkeypatch.setattr(defs_module, "_settings", lambda: object())
    monkeypatch.setattr(defs_module, "_openwhoop_object_store", lambda _settings: FakeObjectStore())
    with DagsterInstance.ephemeral() as instance:
        result = defs_module.openwhoop_drive_inbox_sensor(build_sensor_context(instance=instance))
    assert isinstance(result, SkipReason)
