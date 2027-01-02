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
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from personal_data_warehouse.export_batches import (
    EPOCH,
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


INBOX = ExportInbox("openwhoop", "openwhoop", "openwhoop_export_batch", "openwhoop_blob")


@dataclass(frozen=True)
class OpenWhoopDriveIngestSummary:
    batches_seen: int
    samples_written: int
    cycles_written: int
    activities_written: int
    files_promoted: int
    frames_written: int = 0
    strap_events_written: int = 0


class OpenWhoopDriveIngestRunner(ExportBatchRunner):
    inbox = INBOX
    summary = OpenWhoopDriveIngestSummary
    ensure_tables = "ensure_openwhoop_tables"

    def write(self, records: list[Mapping[str, Any]]) -> dict[str, int]:
        def rows(record_type: str, to_row: Callable[..., dict[str, Any]], *key: str) -> list[dict[str, Any]]:
            # A row whose first own key column is missing (no id, or the epoch) is dropped.
            read = (to_row(record) for record in records_of(records, record_type))
            return keyed_rows((row for row in read if row[key[0]] not in ("", EPOCH)), "account", "device", *key)

        samples = rows("hr_sample", record_to_sample_row, "sample_at")
        cycles = rows("daily_cycle", record_to_cycle_row, "cycle_id")
        activities = rows("activity", record_to_activity_row, "activity_id")
        events = rows("strap_event", record_to_strap_event_row, "event_at", "phone_row_id")
        frames = rows("raw_ble_frame", record_to_raw_frame_row, "received_at", "phone_row_id")
        self._warehouse.insert_openwhoop_hr_samples(samples)
        self._warehouse.insert_openwhoop_daily_cycles(cycles)
        self._warehouse.insert_openwhoop_activities(activities)
        self._warehouse.insert_openwhoop_strap_events(events)
        self._warehouse.insert_openwhoop_raw_ble_frames(frames)
        return {
            "samples_written": len(samples),
            "cycles_written": len(cycles),
            "activities_written": len(activities),
            "strap_events_written": len(events),
            "frames_written": len(frames),
        }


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
        "sync_version": sync_version(exported_at),
    }


def record_to_sample_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """One hr_samples row: its time, bpm and RR intervals in milliseconds."""
    record, row = _common(envelope)
    row.update(
        {
            "sample_at": epoch_ms(record.get("timestampMs")),
            "bpm": int_value(record.get("bpm")),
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
            "recovery_score": int_value(record.get("recoveryScore")),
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
            "average_heart_rate": int_value(record.get("avgHr")),
            "max_heart_rate": int_value(record.get("maxHr")),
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
            "average_heart_rate": int_value(record.get("avgHr")),
            "max_heart_rate": int_value(record.get("maxHr")),
            "kilojoule": _float(record.get("kilojoules")),
            "zone0_minutes": _float(record.get("z0Min")),
            "zone1_minutes": _float(record.get("z1Min")),
            "zone2_minutes": _float(record.get("z2Min")),
            "zone3_minutes": _float(record.get("z3Min")),
            "zone4_minutes": _float(record.get("z4Min")),
            "zone5_minutes": _float(record.get("z5Min")),
            "is_auto_detected": int_value(record.get("isAutoDetected")),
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
    strap_ms = int_value(record.get("strapTimeMs"))
    row.update(
        {
            "received_at": epoch_ms(record.get("receivedAtMs")),
            "phone_row_id": int_value(record.get("id")),
            "strap_time": epoch_ms(strap_ms) if strap_ms > 0 else None,
            "characteristic": _text(record.get("characteristic")),
            "packet_type": int_value(record.get("packetType")),
            "command_or_event": int_value(record.get("commandOrEvent")),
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
            "phone_row_id": int_value(record.get("id")),
            "type": _text(record.get("type")),
            "value": None if value is None else int_value(value),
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


def _float(value: object) -> float:
    if isinstance(value, bool):
        return float(value)
    if isinstance(value, (int, float)) and math.isfinite(value):
        return float(value)
    return 0.0


def _text(value: object) -> str:
    return "" if value is None else str(value)
