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

INBOX = ExportInbox("apple_messages", "apple-messages", "apple_message_export_batch", "apple_message_attachment")
STORAGE_COLUMNS = ("storage_backend", "storage_key", "storage_file_id", "storage_url")


@dataclass(frozen=True)
class AppleMessagesDriveIngestSummary:
    batches_seen: int
    handles_written: int
    chats_written: int
    chat_handles_written: int
    messages_written: int
    chat_messages_written: int
    attachments_written: int
    files_promoted: int


def _row(record: Mapping[str, Any], payload: Mapping[str, Any], ingested_at: datetime, **typed: Any) -> dict[str, Any]:
    return {
        "account": str(record.get("account", "")),
        **columns(payload, **typed),
        "raw_metadata_json": raw_json(payload),
        "ingested_at": ingested_at,
        "sync_version": sync_version(ingested_at),
    }


def record_to_handle_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    return _row(
        record, nested_mapping(record, "record"), ingested_at,
        text=("handle_id", "address", "country", "service", "uncanonicalized_id", "person_centric_id"),
        ints=("handle_rowid",),
    )


def record_to_chat_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    return _row(
        record, nested_mapping(record, "record"), ingested_at,
        text=("chat_id", "guid", "chat_identifier", "service_name", "display_name", "room_name", "account_login"),
        ints=("chat_rowid", "style", "state"),
        flags=("is_archived", "is_filtered", "is_recovered", "is_pending_review"),
        times=("last_read_message_at",),
    )


def record_to_chat_handle_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    return _row(record, nested_mapping(record, "record"), ingested_at, text=("chat_id", "handle_id"))


def record_to_message_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    payload = nested_mapping(record, "record")
    deleted = record.get("record_type") == "deleted_message"
    # A deletion names only the message, so every other column is empty.
    message = {"message_id": payload.get("message_id", ""), "message_at": payload.get("deleted_at", "")}
    row = _row(
        record, message if deleted else payload, ingested_at,
        text=(
            "message_id", "handle_id", "service", "message_account", "body_text", "body_source", "body_decode_status",
            "body_decode_error", "attributed_body_sha256", "subject", "country", "reply_to_guid",
            "associated_message_guid", "associated_message_emoji", "balloon_bundle_id", "group_title",
            "expressive_send_style_id",
        ),
        ints=(
            "message_rowid", "message_type", "associated_message_type", "group_action_type", "message_action_type",
            "message_source", "date_ns",
        ),
        flags=(
            "is_from_me", "is_read", "is_sent", "is_delivered", "is_finished", "is_system_message",
            "is_service_message", "is_forward", "is_empty", "is_audio_message", "is_played", "cache_has_attachments",
            "has_unseen_mention", "is_spam", "is_deleted",
        ),
        times=(
            "message_at", "date_read", "date_delivered", "date_played", "date_edited", "date_retracted",
            "date_recovered",
        ),
    )
    row["message_item_type"] = 0 if deleted else int(payload.get("message_item_type", payload.get("item_type", 0)) or 0)
    if deleted:
        row |= {"is_deleted": 1, "raw_metadata_json": raw_json(payload)}
    return row


def record_to_chat_message_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    return _row(
        record, nested_mapping(record, "record"), ingested_at,
        text=("chat_id", "message_id"), ints=("message_date_ns",), times=("message_date",),
    )


def record_to_attachment_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    payload = nested_mapping(record, "record")
    row = _row(
        record, payload, ingested_at,
        text=(
            "attachment_id", "message_id", "guid", "original_guid", "filename", "transfer_name", "content_type", "uti",
            "mime_type", "content_sha256", "error",
        ),
        ints=("attachment_rowid", "total_bytes", "size_bytes", "transfer_state"),
        flags=("is_missing", "is_outgoing", "is_sticker", "hide_attachment"),
        times=("created_at", "start_at"),
    )
    about = {name: value for name, value in payload.items() if name != "file"}
    return row | columns(nested_mapping(payload, "file"), text=STORAGE_COLUMNS) | {"raw_metadata_json": raw_json(about)}


class AppleMessagesDriveIngestRunner(MergedExportRunner):
    inbox = INBOX
    summary = AppleMessagesDriveIngestSummary
    ensure_tables = "ensure_apple_messages_tables"
    tables = (
        MergedTable(
            "handles_written", "insert_apple_message_handles", record_to_handle_row, ("account", "handle_id"), ("handle",)
        ),
        MergedTable("chats_written", "insert_apple_message_chats", record_to_chat_row, ("account", "chat_id"), ("chat",)),
        MergedTable(
            "chat_handles_written", "insert_apple_message_chat_handles", record_to_chat_handle_row,
            ("account", "chat_id", "handle_id"), ("chat_handle",),
        ),
        MergedTable(
            "messages_written", "insert_apple_messages", record_to_message_row,
            ("account", "message_id"), ("message", "deleted_message"),
        ),
        MergedTable(
            "chat_messages_written", "insert_apple_message_chat_messages", record_to_chat_message_row,
            ("account", "chat_id", "message_id"), ("chat_message",),
        ),
        MergedTable(
            "attachments_written", "insert_apple_message_attachments", record_to_attachment_row,
            ("account", "attachment_id", "message_id"), ("attachment",), keep=("content_sha256", *STORAGE_COLUMNS),
        ),
    )
