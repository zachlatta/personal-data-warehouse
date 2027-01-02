from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from personal_data_warehouse.export_batches import (
    ExportInbox,
    MergedExportRunner,
    MergedTable,
    nested_mapping,
    parse_datetime,
    sync_version,
)

INBOX = ExportInbox("apple_contacts", "apple-contacts", "apple_contact_export_batch", "apple_contact_blob")


@dataclass(frozen=True)
class AppleContactsDriveIngestSummary:
    batches_seen: int
    contacts_written: int
    files_promoted: int


def record_to_contact_row(
    envelope: Mapping[str, Any],
    *,
    ingested_at: datetime,
) -> dict[str, Any]:
    record = nested_mapping(envelope, "record")
    exported_at = parse_datetime(envelope.get("exported_at"))
    source_updated_at = parse_datetime(record.get("source_updated_at"))
    source_id = str(record.get("source_id", ""))
    contact_id = str(record.get("contact_id", ""))
    return {
        "source": "apple_contacts",
        "account": str(envelope.get("account", "")),
        "source_kind": "apple_contacts",
        "address_book_id": source_id,
        "card_id": contact_id,
        "etag": "",
        "source_uid": str(record.get("source_uid", "")) or contact_id,
        "display_name": str(record.get("display_name", "")),
        "given_name": str(record.get("given_name", "")),
        "family_name": str(record.get("family_name", "")),
        "organization": str(record.get("organization", "")),
        "job_title": str(record.get("job_title", "")),
        "primary_email": str(record.get("primary_email", "")),
        "primary_phone": str(record.get("primary_phone", "")),
        "emails": mapping_list(record.get("emails")),
        "phones": mapping_list(record.get("phones")),
        "addresses": mapping_list(record.get("addresses")),
        "organizations": mapping_list(record.get("organizations")),
        "urls": mapping_list(record.get("urls")),
        "nicknames": mapping_list(record.get("nicknames")),
        "groups": mapping_list(record.get("groups")),
        "dates": mapping_value(record.get("dates")),
        "photos": mapping_list(record.get("photos")),
        "notes": str(record.get("notes", "")),
        "is_deleted": int(bool(record.get("is_deleted"))),
        "source_updated_at": source_updated_at,
        "synced_at": exported_at,
        "sync_version": sync_version(exported_at),
        "raw_json": mapping_value(record.get("raw")),
    }


def mapping_list(value: object) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    return [dict(item) for item in value if isinstance(item, Mapping)]


def mapping_value(value: object) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


class AppleContactsDriveIngestRunner(MergedExportRunner):
    inbox = INBOX
    summary = AppleContactsDriveIngestSummary
    ensure_tables = "ensure_apple_contacts_tables"
    tables = (
        MergedTable(
            "contacts_written", "insert_apple_contact_cards", record_to_contact_row,
            ("account", "address_book_id", "card_id"), ("contact",),
        ),
    )
