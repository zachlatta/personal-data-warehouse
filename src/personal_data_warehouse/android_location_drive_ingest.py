"""Promote authenticated Android location batches into raw source samples."""

from __future__ import annotations
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
import math
from typing import Any

from personal_data_warehouse.export_batches import (
    ExportBatchRunner,
    ExportInbox,
    nested_mapping,
    parse_datetime,
    sync_version,
)

INBOX = ExportInbox("android_location", "android-location", "android_location_export_batch", "android_location_blob")


@dataclass(frozen=True)
class AndroidLocationDriveIngestSummary:
    batches_seen: int
    events_written: int
    files_promoted: int


class AndroidLocationDriveIngestRunner(ExportBatchRunner):
    inbox = INBOX
    summary = AndroidLocationDriveIngestSummary
    ensure_tables = "ensure_android_location_tables"

    def write(self, records: list[Mapping[str, Any]]) -> dict[str, int]:
        keyed: dict[tuple[str, str, str], dict[str, Any]] = {}
        for envelope in records:
            row = record_to_row(envelope)
            key = (row["account"], row["device"], row["sample_id"])
            if key in keyed:
                row["received_at"] = min(row["received_at"], keyed[key]["received_at"])
            keyed[key] = row
        self._warehouse.insert_android_location_samples(list(keyed.values()))
        return {"events_written": len(keyed)}


def record_to_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    if envelope.get("schema_version") != 1:
        raise ValueError("Unsupported location schema version")
    if envelope.get("source") != INBOX.source or envelope.get("record_type") != "location":
        raise ValueError("Not an Android location sample")
    record = nested_mapping(envelope, "record")
    sample_id = str(record.get("sample_id", ""))
    account, device = str(envelope.get("account", "")), str(envelope.get("device", ""))
    if not all((sample_id, account, device)):
        raise ValueError("Location sample identity is required")
    latitude, longitude, accuracy = (float(record[k]) for k in ("latitude", "longitude", "accuracy_m"))
    if (
        not all(math.isfinite(v) for v in (latitude, longitude, accuracy))
        or not -90 <= latitude <= 90 or not -180 <= longitude <= 180 or accuracy <= 0
    ):
        raise ValueError("Invalid location coordinates or accuracy")
    if record.get("provider") != "network":
        raise ValueError("Only the low-power network provider is accepted")
    measured = datetime.fromtimestamp(int(record["measured_at_ms"]) / 1000, tz=UTC)
    received = parse_datetime(envelope.get("received_at"))
    exported = parse_datetime(envelope.get("exported_at"))
    if min(measured.timestamp(), received.timestamp(), exported.timestamp()) <= 0:
        raise ValueError("Measurement, server receipt and export times are required")
    ingested = datetime.now(UTC)
    return dict(account=account, device=device, sample_id=sample_id, latitude=latitude, longitude=longitude,
                accuracy_m=accuracy, measured_at=measured, received_at=received, exported_at=exported,
                provider=str(record.get("provider", "")), raw_json=dict(record), synced_at=ingested,
                sync_version=sync_version(ingested))
