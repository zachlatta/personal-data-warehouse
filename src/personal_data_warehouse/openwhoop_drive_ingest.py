"""Promote OpenWhoop batches from the Drive inbox into the warehouse.

The phone's uploader (``pdw ingest openwhoop``, run as root on the Pixel)
reads the OpenWhoop app's own Room database and posts gzipped JSONL batches of
its heart rate samples, daily cycles and activities to the app's
/ingest/openwhoop/batch endpoint, which writes them into the Drive inbox.
Each batch is written and promoted to the library on its own.

Samples upsert by (account, device, sample_at), so the uploader's overlapping
re-reads land once. Cycles and activities upsert by (account, device,
cycle_id / activity_id) and change in place as the app recomputes a day or
relabels an activity; the latest upload wins (``sync_version`` is the
batch's export time).

Raw strap frames and strap events (Room schema 4) are append-only on the
phone and upsert by (account, device, time, phone row id): the time leads
because the phone's row id starts again if the app's database is recreated. A
frame's payload arrives as hex and is stored as the bytes, undecoded.

The uploader sends each row's columns under the app's own names plus
``raw_json`` (the columns it does not know); a sample also carries its RR
intervals already read into ``rr_intervals_ms``.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import islice
from typing import Any

from personal_data_warehouse.browser_history_drive_ingest import (
    batch_records,
    load_jsonl_gz_object,
    nested_mapping,
    parse_datetime,
)
from personal_data_warehouse.objectstore import ObjectStore

OBJECT_PREFIX = "openwhoop"
INBOX_PREFIX = f"{OBJECT_PREFIX}/inbox/"
LIBRARY_PREFIX = f"{OBJECT_PREFIX}/library/"
BATCH_KIND = "openwhoop_export_batch"
SOURCE = "openwhoop"
BLOB_KIND = "openwhoop_blob"
HR_SAMPLE_RECORD_TYPE = "hr_sample"
DAILY_CYCLE_RECORD_TYPE = "daily_cycle"
ACTIVITY_RECORD_TYPE = "activity"
RAW_BLE_FRAME_RECORD_TYPE = "raw_ble_frame"
STRAP_EVENT_RECORD_TYPE = "strap_event"

EPOCH = datetime.fromtimestamp(0, tz=UTC)


@dataclass(frozen=True)
class OpenWhoopDriveIngestSummary:
    batches_seen: int
    samples_written: int
    cycles_written: int
    activities_written: int
    files_promoted: int
    frames_written: int = 0
    strap_events_written: int = 0


class OpenWhoopDriveIngestRunner:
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

    def sync(self) -> OpenWhoopDriveIngestSummary:
        self._warehouse.ensure_openwhoop_tables()
        batches = 0
        samples_written = 0
        cycles_written = 0
        activities_written = 0
        frames_written = 0
        events_written = 0
        promoted = 0
        source = iter(self._batch_source())
        if self._max_batches:
            source = islice(source, self._max_batches)
        for batch in source:
            batches += 1
            samples: dict[tuple[str, str, datetime], dict[str, Any]] = {}
            cycles: dict[tuple[str, str, str], dict[str, Any]] = {}
            activities: dict[tuple[str, str, str], dict[str, Any]] = {}
            frames: dict[tuple[str, str, datetime, int], dict[str, Any]] = {}
            events: dict[tuple[str, str, datetime, int], dict[str, Any]] = {}
            for envelope in batch_records(batch):
                record_type = str(envelope.get("record_type", ""))
                if record_type == HR_SAMPLE_RECORD_TYPE:
                    row = record_to_sample_row(envelope)
                    if row["sample_at"] != EPOCH:
                        samples[(row["account"], row["device"], row["sample_at"])] = row
                elif record_type == DAILY_CYCLE_RECORD_TYPE:
                    row = record_to_cycle_row(envelope)
                    if row["cycle_id"]:
                        cycles[(row["account"], row["device"], row["cycle_id"])] = row
                elif record_type == ACTIVITY_RECORD_TYPE:
                    row = record_to_activity_row(envelope)
                    if row["activity_id"]:
                        activities[(row["account"], row["device"], row["activity_id"])] = row
                elif record_type == RAW_BLE_FRAME_RECORD_TYPE:
                    row = record_to_raw_frame_row(envelope)
                    if row["received_at"] != EPOCH:
                        frames[(row["account"], row["device"], row["received_at"], row["phone_row_id"])] = row
                elif record_type == STRAP_EVENT_RECORD_TYPE:
                    row = record_to_strap_event_row(envelope)
                    if row["event_at"] != EPOCH:
                        events[(row["account"], row["device"], row["event_at"], row["phone_row_id"])] = row
            self._warehouse.insert_openwhoop_hr_samples(list(samples.values()))
            self._warehouse.insert_openwhoop_daily_cycles(list(cycles.values()))
            self._warehouse.insert_openwhoop_activities(list(activities.values()))
            self._warehouse.insert_openwhoop_strap_events(list(events.values()))
            self._warehouse.insert_openwhoop_raw_ble_frames(list(frames.values()))
            samples_written += len(samples)
            cycles_written += len(cycles)
            activities_written += len(activities)
            frames_written += len(frames)
            events_written += len(events)
            if self._object_store is not None:
                batch_file = nested_mapping(batch, "batch_file")
                target_key = library_storage_key(str(batch_file.get("storage_key", "")))
                if batch_file.get("storage_file_id") and target_key:
                    self._object_store.move_object(batch_file, new_object_key=target_key)
                    promoted += 1
        self._logger.info(
            "Ingested %s OpenWhoop batches: %s samples, %s daily cycles, %s activities, "
            "%s strap events, %s raw frames",
            batches,
            samples_written,
            cycles_written,
            activities_written,
            events_written,
            frames_written,
        )
        return OpenWhoopDriveIngestSummary(
            batches_seen=batches,
            samples_written=samples_written,
            cycles_written=cycles_written,
            activities_written=activities_written,
            files_promoted=promoted,
            frames_written=frames_written,
            strap_events_written=events_written,
        )


def iter_batch_payloads(
    *, object_store: ObjectStore, stage: str = "inbox"
) -> Iterable[Mapping[str, Any]]:
    """Yield inbox batches oldest export first, loading one at a time."""
    listings = sorted(
        object_store.list_objects(kind=BATCH_KIND, stage=stage),
        key=lambda listing: (
            parse_datetime(listing.app_properties.get("exported_at")),
            listing.filename,
        ),
    )
    for listing in listings:
        exported_at = parse_datetime(listing.app_properties.get("exported_at"))
        storage_key = f"{OBJECT_PREFIX}/{stage}/batches/{exported_at:%Y/%m}/{listing.filename}"
        yield {
            "schema_version": 1,
            "source": SOURCE,
            "batch_file": {
                **listing.ref,
                "storage_key": storage_key,
                "content_sha256": str(listing.app_properties.get("content_sha256", "")),
            },
            "records": list(load_jsonl_gz_object(object_store, listing.ref)),
        }


def has_batch_payloads(*, object_store: ObjectStore, stage: str = "inbox") -> bool:
    return object_store.find_object(kind=BATCH_KIND, stage=stage) is not None


def _common(envelope: Mapping[str, Any]) -> tuple[Mapping[str, Any], dict[str, Any]]:
    record = nested_mapping(envelope, "record")
    exported_at = parse_datetime(envelope.get("exported_at"))
    raw = record.get("raw_json")
    return record, {
        "account": str(envelope.get("account", "")),
        "device": str(envelope.get("device", "")),
        "source": _text(record.get("source")),
        "raw_json": dict(raw) if isinstance(raw, Mapping) else {},
        "exported_at": exported_at,
        "synced_at": exported_at,
        "sync_version": int(exported_at.timestamp() * 1_000_000),
    }


def record_to_sample_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """One hr_samples row: its time, bpm and RR intervals in milliseconds."""
    record, row = _common(envelope)
    row.update(
        {
            "sample_at": epoch_ms(record.get("timestampMs")),
            "bpm": _int(record.get("bpm")),
            "rr_intervals_ms": rr_intervals(record.get("rr_intervals_ms")),
        }
    )
    return row


def record_to_cycle_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """One of the app's daily estimates."""
    record, row = _common(envelope)
    row.update(
        {
            "cycle_id": _text(record.get("cycleId")),
            "start_at": epoch_ms(record.get("startMs")),
            "end_at": epoch_ms(record.get("endMs")),
            "sleep_start_at": epoch_ms(record.get("sleepStartMs")),
            "sleep_end_at": epoch_ms(record.get("sleepEndMs")),
            "day_label": _text(record.get("dayLabel")),
            "strain": _float(record.get("strain")),
            "recovery_score": _int(record.get("recoveryScore")),
            "resting_heart_rate_bpm": _float(record.get("rhrBpm")),
            "hrv_ms": _float(record.get("hrvMs")),
            "sleep_performance_percentage": _float(record.get("sleepPerformancePct")),
            "sleep_efficiency_percentage": _float(record.get("sleepEfficiencyPct")),
            "sleep_consistency_percentage": _float(record.get("sleepConsistencyPct")),
            "sleep_need_minutes": _float(record.get("sleepNeedMinutes")),
            "asleep_minutes": _float(record.get("asleepMinutes")),
            "light_minutes": _float(record.get("lightMinutes")),
            "sws_minutes": _float(record.get("swsMinutes")),
            "rem_minutes": _float(record.get("remMinutes")),
            "awake_minutes": _float(record.get("awakeMinutes")),
            "respiratory_rate": _float(record.get("respiratoryRate")),
            "spo2_percentage": _float(record.get("spo2Pct")),
            "skin_temp_celsius": _float(record.get("skinTempC")),
            "kilojoule": _float(record.get("kilojoules")),
            "average_heart_rate": _int(record.get("avgHr")),
            "max_heart_rate": _int(record.get("maxHr")),
        }
    )
    return row


def record_to_activity_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """One activity the app detected or Zach logged in it."""
    record, row = _common(envelope)
    row.update(
        {
            "activity_id": _text(record.get("id")),
            "start_at": epoch_ms(record.get("startMs")),
            "end_at": epoch_ms(record.get("endMs")),
            "sport_name": _text(record.get("sportName")),
            "strain": _float(record.get("strain")),
            "average_heart_rate": _int(record.get("avgHr")),
            "max_heart_rate": _int(record.get("maxHr")),
            "kilojoule": _float(record.get("kilojoules")),
            "zone0_minutes": _float(record.get("z0Min")),
            "zone1_minutes": _float(record.get("z1Min")),
            "zone2_minutes": _float(record.get("z2Min")),
            "zone3_minutes": _float(record.get("z3Min")),
            "zone4_minutes": _float(record.get("z4Min")),
            "zone5_minutes": _float(record.get("z5Min")),
            "is_auto_detected": _int(record.get("isAutoDetected")),
        }
    )
    return row


def record_to_raw_frame_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """One raw strap frame: its routing and its payload bytes, undecoded.

    ``strap_time`` stays None (NULL) for a frame with no strap clock: only a
    historical record carries one. Hex that does not decode keeps the frame
    with no bytes and the text in raw_json, so nothing the phone sent is lost.
    """
    record, row = _common(envelope)
    del row["source"]
    hex_text = _text(record.get("payloadHex"))
    try:
        payload = bytes.fromhex(hex_text)
    except ValueError:
        payload = b""
        row["raw_json"]["payloadHex"] = hex_text
    strap_ms = _int(record.get("strapTimeMs"))
    row.update(
        {
            "received_at": epoch_ms(record.get("receivedAtMs")),
            "phone_row_id": _int(record.get("id")),
            "strap_time": epoch_ms(strap_ms) if strap_ms > 0 else None,
            "characteristic": _text(record.get("characteristic")),
            "packet_type": _int(record.get("packetType")),
            "command_or_event": _int(record.get("commandOrEvent")),
            "parsed_as": _text(record.get("parsedAs")),
            "payload": payload,
            "payload_bytes": len(payload),
        }
    )
    return row


def record_to_strap_event_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """One strap or link event; ``value`` stays None (NULL) when it has no number."""
    record, row = _common(envelope)
    del row["source"]
    value = record.get("value")
    row.update(
        {
            "event_at": epoch_ms(record.get("timestampMs")),
            "phone_row_id": _int(record.get("id")),
            "type": _text(record.get("type")),
            "value": None if value is None else _int(value),
            "detail": _text(record.get("detail")),
        }
    )
    return row


def rr_intervals(value: object) -> list[float]:
    """The uploader's list of RR intervals in milliseconds; anything else is none."""
    if not isinstance(value, list):
        return []
    out: list[float] = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            continue
        number = float(item)
        if math.isfinite(number):
            out.append(number)
    return out


def epoch_ms(value: object) -> datetime:
    millis = _int(value)
    if millis <= 0:
        return EPOCH
    return datetime.fromtimestamp(millis / 1000, tz=UTC)


def _int(value: object) -> int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)) and math.isfinite(value):
        return int(value)
    return 0


def _float(value: object) -> float:
    if isinstance(value, bool):
        return float(value)
    if isinstance(value, (int, float)) and math.isfinite(value):
        return float(value)
    return 0.0


def _text(value: object) -> str:
    return "" if value is None else str(value)


def library_storage_key(storage_key: str) -> str:
    if storage_key.startswith(INBOX_PREFIX):
        return LIBRARY_PREFIX + storage_key[len(INBOX_PREFIX) :]
    return storage_key
