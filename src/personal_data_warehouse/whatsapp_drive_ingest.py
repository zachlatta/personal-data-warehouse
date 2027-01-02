from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from personal_data_warehouse.export_batches import (
    ExportInbox,
    MergedExportRunner,
    MergedTable,
    columns,
    nested_mapping,
    raw_json,
    sync_version,
)

INBOX = ExportInbox("whatsapp", "whatsapp", "whatsapp_export_batch", "whatsapp_media_item")
STORAGE_COLUMNS = ("storage_backend", "storage_key", "storage_file_id", "storage_url")
CONTACT_NAME_COLUMNS = ("push_name", "first_name", "full_name", "business_name")


@dataclass(frozen=True)
class WhatsAppDriveIngestSummary:
    batches_seen: int
    chats_written: int
    chat_participants_written: int
    chats_backfilled: int
    contacts_written: int
    messages_written: int
    media_items_written: int
    files_promoted: int


def _row(record: Mapping[str, Any], payload: Mapping[str, Any], ingested_at: datetime, **typed: Any) -> dict[str, Any]:
    return {
        "account": str(record.get("account", "")),
        **columns(payload, **typed),
        "raw_metadata_json": raw_json(payload),
        "ingested_at": ingested_at,
        "sync_version": sync_version(ingested_at),
    }


def record_to_chat_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    return _row(
        record, nested_mapping(record, "record"), ingested_at,
        text=("chat_id", "name", "chat_type"), flags=("is_archived",), times=("last_message_at",),
    )


def record_to_chat_participant_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    return _row(
        record, nested_mapping(record, "record"), ingested_at,
        text=("chat_id", "participant_jid", "phone_jid", "lid_jid", "display_name"),
        flags=("is_admin", "is_super_admin"),
    )


def record_to_contact_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    return _row(record, nested_mapping(record, "record"), ingested_at, text=("jid", *CONTACT_NAME_COLUMNS))


def record_to_message_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    return _row(
        record, nested_mapping(record, "record"), ingested_at,
        text=(
            "chat_id", "message_id", "sender_jid", "push_name", "body_text", "message_kind", "media_type",
            "quoted_message_id",
        ),
        flags=("is_from_me", "is_deleted"),
        times=("message_at", "edited_at"),
    )


def record_to_media_item_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    payload = nested_mapping(record, "record")
    row = _row(
        record, payload, ingested_at,
        text=(
            "chat_id", "message_id", "media_type", "filename", "mime_type", "file_sha256", "content_sha256", "error",
        ),
        ints=("total_bytes", "size_bytes"),
        flags=("is_missing",),
        times=("message_at",),
    )
    about = {name: value for name, value in payload.items() if name != "file"}
    return row | columns(nested_mapping(payload, "file"), text=STORAGE_COLUMNS) | {"raw_metadata_json": raw_json(about)}


class WhatsAppDriveIngestRunner(MergedExportRunner):
    inbox = INBOX
    summary = WhatsAppDriveIngestSummary
    ensure_tables = "ensure_whatsapp_tables"
    tables = (
        MergedTable(
            "chats_written", "insert_whatsapp_chats", record_to_chat_row, ("account", "chat_id"), ("chat",), keep=("name",)
        ),
        MergedTable(
            "chat_participants_written", "insert_whatsapp_chat_participants", record_to_chat_participant_row,
            ("account", "chat_id", "participant_jid"), ("chat_participant",), keep=("display_name",),
        ),
        # A record with only a push name (history sync) must not wipe the
        # fuller names a contact-store dump carried.
        MergedTable(
            "contacts_written", "insert_whatsapp_contacts", record_to_contact_row,
            ("account", "jid"), ("contact",), keep=CONTACT_NAME_COLUMNS,
        ),
        MergedTable(
            "messages_written", "insert_whatsapp_messages", record_to_message_row,
            ("account", "chat_id", "message_id"), ("message",),
        ),
        MergedTable(
            "media_items_written", "insert_whatsapp_media_items", record_to_media_item_row,
            ("account", "chat_id", "message_id"), ("media_item",), keep=("content_sha256", *STORAGE_COLUMNS),
        ),
    )

    def write(self, records: list[Mapping[str, Any]], ingested_at: datetime) -> dict[str, int]:
        written = super().write(records, ingested_at)
        # Some chat_ids (notably status@broadcast) never get a chat row from
        # history/group sync; synthesize the gaps so chat_type is reliable and a
        # status post can't masquerade as a DM in a message->chat join.
        return {**written, "chats_backfilled": self._warehouse.backfill_whatsapp_chats_from_messages()}
