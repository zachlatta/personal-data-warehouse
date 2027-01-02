"""Promote Android message batches from the Drive inbox into the warehouse.

The phone's uploader (``pdw ingest android-messages``, run as root on the
Pixel) reads Google Messages' database and posts gzipped JSONL batches of
every SMS, MMS and RCS message since the switch from the iPhone to the app's
/ingest/android-messages/batch endpoint, which writes them into the Drive
inbox. Each batch is written and promoted to the library on its own. Rows
upsert by message key, so a message re-sent with a new status, a reaction,
an edit or a newly uploaded file replaces its row. Each file part becomes a
row of base_android_messages.attachments carrying the stored file's pointer.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from personal_data_warehouse.export_batches import (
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


INBOX = ExportInbox("android_messages", "android-messages", "android_message_export_batch", "android_message_attachment")
# Each attachment's file, uploaded once by the phone to the library; the
# message record's part carries its pointer.

# Google Messages' message_protocol values.
PROTOCOL_NAMES = {0: "sms", 1: "mms", 3: "rcs"}
# message_status: below 100 an outgoing message, 100-199 an incoming one, 200
# and up a conversation event (encryption turned on, someone joined) that
# carries no text.
_INCOMING_STATUS = 100
_EVENT_STATUS = 200


@dataclass(frozen=True)
class AndroidMessagesDriveIngestSummary:
    batches_seen: int
    messages_written: int
    files_promoted: int
    attachments_written: int = 0


class AndroidMessagesDriveIngestRunner(ExportBatchRunner):
    inbox = INBOX
    summary = AndroidMessagesDriveIngestSummary
    ensure_tables = "ensure_android_messages_tables"

    def write(self, records: list[Mapping[str, Any]]) -> dict[str, int]:
        read = [row for row in map(record_to_message_row, records_of(records, "message")) if row["message_key"]]
        messages = keyed_rows(read, "account", "device", "message_key")
        # Every version's files, as a later one may no longer list a part.
        parts = (part for message in read for part in message_attachment_rows(message))
        attachments = keyed_rows(parts, "account", "device", "part_key")
        self._warehouse.insert_android_messages(messages)
        self._warehouse.insert_android_message_attachments(attachments)
        return {"messages_written": len(messages), "attachments_written": len(attachments)}


def record_to_message_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    """Map one uploader record (a row of Messages' database with its parts
    and participants) to a row; the whole record is kept as raw_json."""
    record = nested_mapping(envelope, "record")
    exported_at = parse_datetime(envelope.get("exported_at"))
    protocol = int_value(record.get("message_protocol"))
    status = int_value(record.get("message_status"))
    parts = [p for p in record.get("parts") or [] if isinstance(p, Mapping)]
    participants = [p for p in record.get("participants") or [] if isinstance(p, Mapping)]
    texts = [
        str(p.get("text") or "")
        for p in parts
        if str(p.get("content_type") or "").startswith("text/plain") and p.get("text")
    ]
    attachments = [p for p in parts if not str(p.get("content_type") or "").startswith("text/")]
    is_from_me = int(0 <= status < _INCOMING_STATUS)
    reaction = nested_mapping(record, "reaction")
    reply = nested_mapping(record, "reply")
    edit = nested_mapping(record, "edit")
    edit_of = nested_mapping(record, "edit_of")
    link_preview = nested_mapping(record, "link_preview")
    receipts = [r for r in record.get("read_reports") or [] if isinstance(r, Mapping)]
    reply_to = str(reply.get("replied_to_message_key") or "")
    if not reply_to and reply.get("replied_to_rcs_message_id"):
        reply_to = f"rcs:{reply.get('replied_to_rcs_message_id')}"
    if status >= _EVENT_STATUS:
        kind = "system"
    elif reaction:
        kind = "reaction"
    elif attachments:
        kind = "attachment"
    elif texts:
        kind = "text"
    else:
        kind = "other"
    participant_count = int_value(record.get("participant_count")) or len(participants)
    return {
        "account": str(envelope.get("account", "")),
        "device": str(envelope.get("device", "")),
        "message_key": str(record.get("message_key", "") or ""),
        "bugle_id": int_value(record.get("bugle_id")),
        "chat_key": str(record.get("chat_key", "") or ""),
        "chat_name": str(record.get("conversation_name", "") or ""),
        "participants": [dict(p) for p in participants],
        "participant_count": participant_count,
        "is_group": int(participant_count > 1),
        "protocol": protocol,
        "protocol_name": PROTOCOL_NAMES.get(protocol, f"protocol_{protocol}"),
        "bugle_status": status,
        "is_from_me": is_from_me,
        "message_kind": kind,
        "sender_address": str(record.get("sender_address", "") or ""),
        "sender_name": str(record.get("sender_name", "") or ""),
        "self_address": str(record.get("self_address", "") or ""),
        "sim_name": str(record.get("sim_name", "") or ""),
        "message_at": epoch_ms(record.get("received_timestamp_ms")),
        "sent_at": epoch_ms(record.get("sent_timestamp_ms")),
        "subject": str(record.get("subject", "") or ""),
        "body_text": "\n".join(texts),
        "parts": [dict(p) for p in parts],
        "attachment_count": len(attachments),
        "is_read": int(bool(int_value(record.get("read")))),
        "is_seen": int(bool(int_value(record.get("seen")))),
        "is_hidden": int(bool(int_value(record.get("is_hidden")))),
        "telephony_uri": str(record.get("telephony_uri", "") or ""),
        "rcs_message_id": str(record.get("rcs_message_id", "") or ""),
        "is_reaction": int(bool(reaction)),
        "reaction_emoji": str(reaction.get("emoji") or ""),
        "reacted_message_key": str(reaction.get("reacted_message_key") or ""),
        "reply_to_message_key": reply_to,
        "edited_at": epoch_ms(edit.get("edited_at_ms") or edit.get("received_at_ms")),
        "edited_to_message_key": str(edit.get("latest_message_key") or "")
        if str(edit.get("latest_message_key") or "") != str(record.get("message_key") or "")
        else "",
        "edit_of_message_key": str(edit_of.get("original_message_key") or ""),
        "caption": str(record.get("caption") or ""),
        "is_starred": int(bool(int_value(record.get("is_starred")))),
        "link_url": str(link_preview.get("url") or ""),
        "receipt_delivered_at": epoch_ms(
            max((int_value(r.get("delivered_at_ms")) for r in receipts), default=0)
        ),
        "receipt_read_at": epoch_ms(max((int_value(r.get("read_at_ms")) for r in receipts), default=0)),
        "raw_json": dict(record),
        "exported_at": exported_at,
        "synced_at": exported_at,
        "sync_version": sync_version(exported_at),
    }


def message_attachment_rows(message: Mapping[str, Any]) -> list[dict[str, Any]]:
    """One row per file part of a message row (parts the uploader gave a
    part_key: everything but its text and rich-card JSON)."""
    rows = []
    for part in message.get("parts") or []:
        if not isinstance(part, Mapping) or not part.get("part_key"):
            continue
        status = str(part.get("file_status") or "")
        sha = str(part.get("content_sha256") or "")
        rows.append(
            {
                "account": message["account"],
                "device": message["device"],
                "part_key": str(part["part_key"]),
                "message_key": message["message_key"],
                "chat_key": message["chat_key"],
                "is_from_me": message["is_from_me"],
                "message_at": message["message_at"],
                "bugle_part_id": int_value(part.get("part_id")),
                "content_type": str(part.get("content_type") or ""),
                "filename": str(part.get("file_name") or ""),
                "size_bytes": int_value(part.get("file_size_bytes")),
                "stored_size_bytes": int_value(part.get("stored_size_bytes")),
                "width": int_value(part.get("width")),
                "height": int_value(part.get("height")),
                "duration_ms": int_value(part.get("duration_ms")),
                "file_status": status,
                "is_missing": int(not (status == "stored" and sha)),
                "content_sha256": sha,
                "storage_backend": str(part.get("storage_backend") or ""),
                "storage_key": str(part.get("storage_key") or ""),
                "storage_file_id": str(part.get("storage_file_id") or ""),
                "storage_url": str(part.get("storage_url") or ""),
                "raw_json": dict(part),
                "exported_at": message["exported_at"],
                "ingested_at": message["synced_at"],
                "sync_version": message["sync_version"],
            }
        )
    return rows
