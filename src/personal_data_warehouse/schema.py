from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

MESSAGE_COLUMNS = (
    "account",
    "message_id",
    "thread_id",
    "history_id",
    "internal_date",
    "label_ids",
    "is_deleted",
    "snippet",
    "subject",
    "from_address",
    "to_addresses",
    "cc_addresses",
    "bcc_addresses",
    "delivered_to",
    "rfc822_message_id",
    "date_header",
    "size_estimate",
    "body_text",
    "body_html",
    "body_markdown",
    "body_markdown_full",
    "body_markdown_clean",
    "payload_json",
    "synced_at",
    "sync_version",
)

ATTACHMENT_COLUMNS = (
    "account",
    "message_id",
    "thread_id",
    "history_id",
    "internal_date",
    "part_id",
    "attachment_id",
    "filename",
    "mime_type",
    "content_id",
    "content_disposition",
    "size",
    "content_sha256",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "storage_status",
    "is_deleted",
    "part_json",
    "synced_at",
    "sync_version",
)

SYNC_STATE_COLUMNS = (
    "account",
    "last_history_id",
    "last_sync_type",
    "status",
    "error",
    "updated_at",
)

# Gmail labels and filters (users.labels.list / users.settings.filters.list),
# one full snapshot per account per sync. They are what a reviewed
# gmail.*_label / gmail.*_filter mutation is checked against, and what turns
# messages.label_ids into names. A label or filter Gmail no longer returns is
# kept with is_deleted = 1 rather than dropped.
GMAIL_LABEL_COLUMNS = (
    "account",
    "label_id",
    "name",
    "label_type",
    "label_list_visibility",
    "message_list_visibility",
    "background_color",
    "text_color",
    "is_deleted",
    "raw_json",
    "synced_at",
    "sync_version",
)

GMAIL_FILTER_COLUMNS = (
    "account",
    "filter_id",
    "criteria_json",
    "action_json",
    "add_label_ids",
    "remove_label_ids",
    "forward_to",
    "is_deleted",
    "raw_json",
    "synced_at",
    "sync_version",
)

GMAIL_SETTINGS_SYNC_STATE_COLUMNS = (
    "account",
    "status",
    "error",
    "label_count",
    "filter_count",
    "last_synced_at",
    "updated_at",
)

ATTACHMENT_BACKFILL_STATE_COLUMNS = (
    "account",
    "message_id",
    "status",
    "attachment_rows_written",
    "error",
    "ai_provider",
    "ai_model",
    "ai_prompt_version",
    "updated_at",
    "sync_version",
)

ATTACHMENT_ENRICHMENT_COLUMNS = (
    "content_sha256",
    "ai_provider",
    "ai_model",
    "ai_prompt_version",
    "text",
    "text_extraction_status",
    "text_extraction_error",
    "ai_base_url",
    "ai_prompt_sha256",
    "ai_prompt",
    "ai_source_status",
    "ai_elapsed_ms",
    "ai_processed_at",
    "updated_at",
    "sync_version",
    # The speech model that produced the transcript an audio enrichment
    # cleaned up (AssemblyAI's speech_model_used); '' for every non-audio
    # enrichment. Recorded, never part of the key.
    "transcription_model",
    # 1 when the row is a copy of a reading another run paid for (the same
    # bytes, or the same original seen as a photo and as an attachment).
    "is_reused",
)

CALENDAR_EVENT_COLUMNS = (
    "account",
    "calendar_id",
    "event_id",
    "recurring_event_id",
    "i_cal_uid",
    "status",
    "is_deleted",
    "summary",
    "description",
    "location",
    "creator_email",
    "organizer_email",
    "start_at",
    "end_at",
    "start_date",
    "end_date",
    "is_all_day",
    "html_link",
    "attendees_json",
    "reminders_json",
    "recurrence",
    "event_type",
    "raw_json",
    "updated_at",
    "synced_at",
    "sync_version",
)

CALENDAR_SYNC_STATE_COLUMNS = (
    "account",
    "calendar_id",
    "sync_token",
    "last_sync_type",
    "status",
    "error",
    "expanded_synced_at",
    "expanded_window_start",
    "expanded_window_end",
    "updated_at",
    "sync_version",
    "resynced_at",
)

CONTACT_CARD_COLUMNS = (
    "source",
    "account",
    "source_kind",
    "address_book_id",
    "card_id",
    "etag",
    "source_uid",
    "display_name",
    "given_name",
    "family_name",
    "organization",
    "job_title",
    "primary_email",
    "primary_phone",
    "emails",
    "phones",
    "addresses",
    "organizations",
    "urls",
    "nicknames",
    "groups",
    "dates",
    "photos",
    "notes",
    "is_deleted",
    "source_updated_at",
    "synced_at",
    "sync_version",
    "raw_json",
)

CONTACT_SYNC_STATE_COLUMNS = (
    "source",
    "account",
    "source_kind",
    "address_book_id",
    "sync_token",
    "last_sync_type",
    "status",
    "error",
    "full_synced_at",
    "updated_at",
    "sync_version",
)

VOICE_MEMO_FILE_COLUMNS = (
    "account",
    "recording_id",
    "title",
    "original_path",
    "filename",
    "extension",
    "content_type",
    "size_bytes",
    "content_sha256",
    "file_created_at",
    "file_modified_at",
    "recorded_at",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "metadata_storage_key",
    "metadata_storage_file_id",
    "metadata_storage_url",
    "metadata_content_sha256",
    "is_deleted",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)


# Alice recordings are archived independently from Apple Voice Memos. Keep
# their source identity and recovery artifacts intact instead of folding them
# into apple_voice_memos.files, whose primary key has no source component.
ALICE_VOICE_RECORDING_COLUMNS = (
    "account",
    "recording_id",
    "title",
    "filename",
    "content_type",
    "size_bytes",
    "content_sha256",
    "recorded_at",
    "duration_seconds",
    "recording_page_url",
    "recovery_source",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "metadata_storage_key",
    "metadata_storage_file_id",
    "metadata_storage_url",
    "metadata_content_sha256",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)


# Google Recorder, the Pixel's voice recorder. The phone's own uploader reads
# Recorder's recording_database (as root) and sends each finished recording
# with a sidecar; recording_id is Recorder's uuid, account is the Google
# account Recorder files the recording under, device the phone it came from.
# recorded_at is Recorder's created_time, epoch milliseconds in UTC, so there
# is no zone to guess. duration_seconds keeps Recorder's milliseconds as a
# fraction. The coordinates and every other Recorder field ride in
# raw_metadata_json; location_name is '' when Recorder knew no place.
GOOGLE_RECORDER_RECORDING_COLUMNS = (
    "account",
    "recording_id",
    "device",
    "title",
    "recorded_at",
    "duration_seconds",
    "location_name",
    "filename",
    "extension",
    "content_type",
    "size_bytes",
    "content_sha256",
    "file_modified_at",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "metadata_storage_key",
    "metadata_storage_file_id",
    "metadata_storage_url",
    "metadata_content_sha256",
    "is_deleted",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)


ALICE_VOICE_RECORDING_ARTIFACT_COLUMNS = (
    "account",
    "recording_id",
    "artifact_id",
    "kind",
    "filename",
    "content_type",
    "size_bytes",
    "content_sha256",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

#: The Alice poller's run heartbeat. Alice is a DAILY Dagster poll against a
#: third-party API, not an uploader, so it has no ops.uploader_heartbeats row
#: and, until 2026-08-27, no run state of any kind -- data freshness was the
#: only signal it had. That cannot work for a source recorded a few times a
#: year: measured over 17 months, Zach used the device on 34 days with a
#: longest gap of 223 days, so any SLA tight enough to catch the poller dying
#: fires constantly on him simply not recording. One row per account.
ALICE_VOICE_RECORDINGS_SYNC_STATE_COLUMNS = (
    "account",
    "last_sync_type",
    "status",
    "error",
    "recordings_seen",
    "last_success_at",
    "updated_at",
    "sync_version",
)

# The three derived voice tables are keyed by ``source`` first, because voice
# is a MULTI-SOURCE domain and a recording_id is only unique inside its own
# source. Without it, base_alice_voice_recordings could not be transcribed at
# all: a second source's run would collide with an Apple run on
# (account, recording_id, provider) and silently overwrite it. That collision,
# plus transcription reading base_apple_voice_memos.files directly, is why
# Alice sat at 53 recordings with 0 transcripts for weeks.
VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS = (
    "source",
    "account",
    "recording_id",
    "content_sha256",
    "provider",
    "provider_transcript_id",
    "model",
    "status",
    "error",
    "transcript_text",
    "raw_result_json",
    "requested_at",
    "completed_at",
    "sync_version",
)

# A transcription attempt ends in one of three states, and the third one is the
# reason this distinction exists at all.
#
# ``error`` means the PROVIDER failed us and a retry may work -- a negative
# balance, a rate limit, a 5xx. ``rejected`` means the provider looked at the
# INPUT and will refuse it identically forever: a memo containing no speech, a
# recording too short to transcribe, a file that is not really audio. Both used
# to be written as ``error``, which made the pipeline's own health surface
# unable to tell an outage from a silent voice memo -- and since
# ``voice_memo_transcription`` counts error rows over the whole table with no
# time bound, ONE such recording pinned the pipeline to ``failing`` forever.
# Measured 2026-08-27: eleven rows, the oldest from 2026-05-01, every one of
# them a permanently unacceptable input, so the row was already red when the
# AssemblyAI billing outage arrived and the outage changed nothing.
#
# ``rejected`` is deliberately outside ``StateSource.error_statuses``, the same
# way slack's terminal ``gone`` is, so it stays terminal for the candidate query
# while never colouring the pipeline. This mirrors ``STATUS_UNREADABLE`` in
# file_attachment_enrichment.py, which solved the identical problem for
# attachments.
VOICE_MEMO_TRANSCRIPTION_STATUS_COMPLETED = "completed"
VOICE_MEMO_TRANSCRIPTION_STATUS_ERROR = "error"
VOICE_MEMO_TRANSCRIPTION_STATUS_REJECTED = "rejected"
VOICE_MEMO_TRANSCRIPTION_TERMINAL_STATUSES = (
    VOICE_MEMO_TRANSCRIPTION_STATUS_COMPLETED,
    VOICE_MEMO_TRANSCRIPTION_STATUS_REJECTED,
)

RETRYABLE_VOICE_MEMO_TRANSCRIPTION_ERROR_PATTERNS = (
    "current account balance is negative",
    "please top up",
    "upload failed, please try again",
    "too many requests",
    "rate limit",
    "rate limited",
    "timeout",
    "timed out",
    "temporarily",
    "temporary",
    "500 server error",
    "502 server error",
    "503 server error",
    "504 server error",
)


# The provider looked at the INPUT and will refuse it identically forever.
# This list is deliberately an ALLOW-LIST of recognised rejections rather than
# "anything the retryable list does not match", because the two mistakes are
# not symmetric: calling a permanent rejection retryable costs one wasted API
# call and a red row a human can act on, while calling a TRANSIENT failure
# permanent silently stops retrying that recording forever AND hides the
# failure from /pipelines. An unrecognised error therefore stays ``error`` --
# red, and someone classifies it.
PERMANENT_VOICE_MEMO_TRANSCRIPTION_REJECTION_PATTERNS = (
    "no spoken audio",
    "audio duration is too short",
    "does not appear to contain audio",
    "file does not appear to be",
    "audio file is too short",
    "transcoding failed",
)


def is_retryable_voice_memo_transcription_error(error: str) -> bool:
    """True when a transcription failure is worth attempting again.

    The pattern list is the single authority on this question, shared with the
    SQL candidate query, so the Python writer and the re-attempt filter can
    never drift into disagreeing about whether a given recording is finished.
    """
    haystack = str(error or "").lower()
    return any(
        pattern in haystack for pattern in RETRYABLE_VOICE_MEMO_TRANSCRIPTION_ERROR_PATTERNS
    )


def is_permanent_voice_memo_transcription_rejection(error: str) -> bool:
    """True only for a rejection of the AUDIO ITSELF, which no retry can fix.

    A retryable pattern always wins: a provider that names a transient reason
    is transient even if the sentence happens to contain a rejection word.
    """
    if is_retryable_voice_memo_transcription_error(error):
        return False
    haystack = str(error or "").lower()
    return any(
        pattern in haystack
        for pattern in PERMANENT_VOICE_MEMO_TRANSCRIPTION_REJECTION_PATTERNS
    )


def voice_memo_transcription_failure_status(error: str) -> str:
    """``rejected`` for a recognised impossible input, otherwise ``error``."""
    if is_permanent_voice_memo_transcription_rejection(error):
        return VOICE_MEMO_TRANSCRIPTION_STATUS_REJECTED
    return VOICE_MEMO_TRANSCRIPTION_STATUS_ERROR

VOICE_MEMO_TRANSCRIPT_SEGMENT_COLUMNS = (
    "source",
    "account",
    "recording_id",
    "provider",
    "provider_transcript_id",
    "segment_index",
    "speaker_label",
    "start_ms",
    "end_ms",
    "confidence",
    "text",
    "words_json",
    "created_at",
    "sync_version",
)

VOICE_MEMO_ENRICHMENT_COLUMNS = (
    "source",
    "account",
    "recording_id",
    "content_sha256",
    "provider",
    "model",
    "prompt_version",
    "status",
    "error",
    "calendar_event_id",
    "calendar_confidence",
    "title",
    "start_at",
    "end_at",
    "participants_json",
    "transcript",
    "summary",
    "action_items_json",
    "evidence_json",
    "raw_result_json",
    "created_at",
    "sync_version",
)

# A same_event judgment below this confidence does not join two recordings.
VOICE_MEMO_CONTINUITY_MIN_CONFIDENCE = 0.7

# One judgment per pair of back-to-back recordings of one source: did the later
# recording carry on the same event as the earlier one? Keyed by the pair, so a
# retry or a re-judgment after re-transcription overwrites the row.
VOICE_MEMO_CONTINUITY_JUDGMENT_COLUMNS = (
    "source",
    "account",
    "previous_recording_id",
    "recording_id",
    "previous_provider_transcript_id",
    "provider_transcript_id",
    "gap_seconds",
    "provider",
    "model",
    "prompt_version",
    "status",
    "error",
    "attempts",
    "verdict",
    "confidence",
    "reason",
    "raw_result_json",
    "created_at",
    "sync_version",
)

# One enrichment per multi-recording session: the title, summary, participants
# and action items of the whole event, written over every member recording.
VOICE_MEMO_SESSION_ENRICHMENT_COLUMNS = (
    "source",
    "account",
    "session_id",
    "member_recording_ids",
    "provider",
    "model",
    "prompt_version",
    "status",
    "error",
    "attempts",
    "title",
    "summary",
    "participants_json",
    "action_items_json",
    "evidence_json",
    "raw_result_json",
    "created_at",
    "sync_version",
)

APPLE_NOTE_COLUMNS = (
    "account",
    "note_id",
    "latest_revision_id",
    "title",
    "folder_id",
    "folder_path",
    "apple_account_id",
    "apple_account_name",
    "created_at",
    "modified_at",
    "body_text",
    "body_html",
    "body_markdown",
    "content_sha256",
    "attachments_json",
    "storage_backend",
    "metadata_storage_key",
    "metadata_storage_file_id",
    "metadata_storage_url",
    "metadata_content_sha256",
    "html_storage_key",
    "html_storage_file_id",
    "html_storage_url",
    "html_content_sha256",
    "is_deleted",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

APPLE_NOTE_REVISION_COLUMNS = (
    "account",
    "note_id",
    "revision_id",
    "title",
    "folder_id",
    "folder_path",
    "apple_account_id",
    "apple_account_name",
    "created_at",
    "modified_at",
    "exported_at",
    "body_text",
    "body_html",
    "body_markdown",
    "content_sha256",
    "attachments_json",
    "storage_backend",
    "metadata_storage_key",
    "metadata_storage_file_id",
    "metadata_storage_url",
    "metadata_content_sha256",
    "html_storage_key",
    "html_storage_file_id",
    "html_storage_url",
    "html_content_sha256",
    "is_deleted",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

APPLE_NOTE_ATTACHMENT_COLUMNS = (
    "account",
    "note_id",
    "revision_id",
    "attachment_id",
    "filename",
    "content_type",
    "size_bytes",
    "content_sha256",
    "is_missing",
    "error",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

APPLE_MESSAGE_HANDLE_COLUMNS = (
    "account",
    "handle_id",
    "handle_rowid",
    "address",
    "country",
    "service",
    "uncanonicalized_id",
    "person_centric_id",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

APPLE_MESSAGE_CHAT_COLUMNS = (
    "account",
    "chat_id",
    "chat_rowid",
    "guid",
    "chat_identifier",
    "service_name",
    "display_name",
    "room_name",
    "account_login",
    "style",
    "state",
    "is_archived",
    "is_filtered",
    "is_recovered",
    "is_pending_review",
    "last_read_message_at",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

APPLE_MESSAGE_CHAT_HANDLE_COLUMNS = (
    "account",
    "chat_id",
    "handle_id",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

APPLE_MESSAGE_COLUMNS = (
    "account",
    "message_id",
    "message_rowid",
    "handle_id",
    "service",
    "message_account",
    "body_text",
    "body_source",
    "body_decode_status",
    "body_decode_error",
    "attributed_body_sha256",
    "subject",
    "country",
    "message_type",
    "message_item_type",
    "is_from_me",
    "is_read",
    "is_sent",
    "is_delivered",
    "is_finished",
    "is_system_message",
    "is_service_message",
    "is_forward",
    "is_empty",
    "is_audio_message",
    "is_played",
    "cache_has_attachments",
    "has_unseen_mention",
    "is_spam",
    "reply_to_guid",
    "associated_message_guid",
    "associated_message_type",
    "associated_message_emoji",
    "balloon_bundle_id",
    "group_title",
    "group_action_type",
    "message_action_type",
    "message_source",
    "expressive_send_style_id",
    "message_at",
    "date_ns",
    "date_read",
    "date_delivered",
    "date_played",
    "date_edited",
    "date_retracted",
    "date_recovered",
    "is_deleted",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

APPLE_MESSAGE_CHAT_MESSAGE_COLUMNS = (
    "account",
    "chat_id",
    "message_id",
    "message_date",
    "message_date_ns",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

APPLE_MESSAGE_ATTACHMENT_COLUMNS = (
    "account",
    "attachment_id",
    "attachment_rowid",
    "message_id",
    "guid",
    "original_guid",
    "filename",
    "transfer_name",
    "content_type",
    "uti",
    "mime_type",
    "total_bytes",
    "size_bytes",
    "content_sha256",
    "is_missing",
    "error",
    "is_outgoing",
    "is_sticker",
    "hide_attachment",
    "transfer_state",
    "created_at",
    "start_at",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

WHATSAPP_CHAT_COLUMNS = (
    "account",
    "chat_id",
    "name",
    "chat_type",
    "is_archived",
    "last_message_at",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

WHATSAPP_CHAT_PARTICIPANT_COLUMNS = (
    "account",
    "chat_id",
    "participant_jid",
    "phone_jid",
    "lid_jid",
    "display_name",
    "is_admin",
    "is_super_admin",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

WHATSAPP_CONTACT_COLUMNS = (
    "account",
    "jid",
    "push_name",
    "first_name",
    "full_name",
    "business_name",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

WHATSAPP_MESSAGE_COLUMNS = (
    "account",
    "chat_id",
    "message_id",
    "sender_jid",
    "push_name",
    "is_from_me",
    "body_text",
    "message_kind",
    "media_type",
    "quoted_message_id",
    "message_at",
    "edited_at",
    "is_deleted",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

WHATSAPP_MEDIA_ITEM_COLUMNS = (
    "account",
    "chat_id",
    "message_id",
    "media_type",
    "filename",
    "mime_type",
    "total_bytes",
    "size_bytes",
    "file_sha256",
    "content_sha256",
    "is_missing",
    "error",
    "message_at",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

PLAID_ITEM_COLUMNS = (
    "account",
    "item_id",
    "institution_id",
    "institution_name",
    "available_products",
    "billed_products",
    "webhook",
    "consent_expiration_time",
    "error_json",
    "raw_json",
    "linked_at",
    "synced_at",
    "sync_version",
)

PLAID_ITEM_TOKEN_COLUMNS = (
    "account",
    "item_id",
    "access_token",
    "institution_id",
    "institution_name",
    "linked_at",
    "updated_at",
    "sync_version",
)

PLAID_ACCOUNT_COLUMNS = (
    "account",
    "item_id",
    "account_id",
    "name",
    "official_name",
    "mask",
    "type",
    "subtype",
    "available_balance",
    "current_balance",
    "limit_balance",
    "iso_currency_code",
    "unofficial_currency_code",
    "is_removed",
    "raw_json",
    "synced_at",
    "sync_version",
)

PLAID_TRANSACTION_COLUMNS = (
    "account",
    "item_id",
    "account_id",
    "transaction_id",
    "posted_at",
    "authorized_at",
    "name",
    "merchant_name",
    "amount",
    "iso_currency_code",
    "unofficial_currency_code",
    "category_json",
    "payment_channel",
    "pending",
    "pending_transaction_id",
    "is_removed",
    "raw_json",
    "synced_at",
    "sync_version",
)

PLAID_INVESTMENT_SECURITY_COLUMNS = (
    "account",
    "security_id",
    "name",
    "ticker_symbol",
    "type",
    "close_price",
    "close_price_as_of",
    "iso_currency_code",
    "unofficial_currency_code",
    "raw_json",
    "synced_at",
    "sync_version",
)

PLAID_INVESTMENT_HOLDING_COLUMNS = (
    "account",
    "item_id",
    "account_id",
    "security_id",
    "quantity",
    "institution_value",
    "institution_price",
    "institution_price_as_of",
    "cost_basis",
    "iso_currency_code",
    "unofficial_currency_code",
    "raw_json",
    "synced_at",
    "sync_version",
)

PLAID_INVESTMENT_TRANSACTION_COLUMNS = (
    "account",
    "item_id",
    "account_id",
    "investment_transaction_id",
    "security_id",
    "transaction_at",
    "name",
    "quantity",
    "amount",
    "price",
    "fees",
    "type",
    "subtype",
    "iso_currency_code",
    "unofficial_currency_code",
    "raw_json",
    "synced_at",
    "sync_version",
)

PLAID_LIABILITY_COLUMNS = (
    "account",
    "item_id",
    "account_id",
    "liability_type",
    "last_payment_amount",
    "last_statement_balance",
    "minimum_payment_amount",
    "next_payment_due_at",
    "origination_principal_amount",
    "outstanding_interest_amount",
    "is_overdue",
    "iso_currency_code",
    "unofficial_currency_code",
    "raw_json",
    "synced_at",
    "sync_version",
)

PLAID_SYNC_STATE_COLUMNS = (
    "account",
    "item_id",
    "product",
    "cursor",
    "status",
    "error",
    "last_synced_at",
    "updated_at",
    "sync_version",
)

# SimpleFIN (https://www.simplefin.org/protocol.html): a second finance
# provider beside Plaid. One access URL covers every institution connected in
# the SimpleFIN Bridge, and every response carries all of them at once, so
# there is no per-Item scoping; rows are keyed by the bridge's own account id.
# Balances are numeric strings signed from the customer's side (a credit card
# owing money reads negative), transaction amounts are positive when money
# enters the account, and `posted` / `balance-date` are UNIX epochs.
SIMPLEFIN_ACCOUNT_COLUMNS = (
    "account",
    "account_id",
    "org_id",
    "org_name",
    "org_domain",
    "org_url",
    "name",
    "currency",
    "balance",
    "available_balance",
    "balance_at",
    "is_removed",
    "extra_json",
    "raw_json",
    "synced_at",
    "sync_version",
)

SIMPLEFIN_TRANSACTION_COLUMNS = (
    "account",
    "account_id",
    "transaction_id",
    "posted_at",
    "transacted_at",
    "amount",
    "description",
    "payee",
    "memo",
    "mcc",
    "pending",
    "is_removed",
    "extra_json",
    "raw_json",
    "synced_at",
    "sync_version",
)

SIMPLEFIN_HOLDING_COLUMNS = (
    "account",
    "account_id",
    "holding_id",
    "symbol",
    "description",
    "currency",
    "shares",
    "cost_basis",
    "market_value",
    "purchase_price",
    "acquired_at",
    "raw_json",
    "synced_at",
    "sync_version",
)

# One row per SimpleFIN account (`account_id`), plus one connection row with
# `account_id = ''` carrying the access URL's own verdict (auth, bridge errors).
SIMPLEFIN_SYNC_STATE_COLUMNS = (
    "account",
    "account_id",
    "cursor",
    "status",
    "error",
    "last_synced_at",
    "updated_at",
    "sync_version",
)


@dataclass(frozen=True)
class PlaidLinkedItem:
    account: str
    item_id: str
    access_token: str
    institution_id: str = ""
    institution_name: str = ""


# Finance ledger (derived `finance` schema): the cross-source stocks-and-flows
# layer. Every finance source (plaid now; manual_finance documents next) is a
# witness to one of two fact types — a flow (money moved) or a stock (something
# was worth X at time T). Raw source rows never learn about ledger identity
# (photos pattern): the finance_ledger asset resolves them into logical
# accounts via finance.account_links and appends observations. Facts only:
# categories and other opinions live in future enrichment tables, never here.
FINANCE_ACCOUNT_COLUMNS = (
    "account_id",
    "account",
    "name",
    "kind",
    "side",
    "currency",
    "institution",
    "mask",
    "created_at",
    "updated_at",
    "sync_version",
)

# Source-account → ledger-account resolution audit (finance.account_links):
# one row per source account, recording which logical account it resolved
# into and why. Deleting links and re-running the ledger asset replays every
# decision.
FINANCE_ACCOUNT_LINK_COLUMNS = (
    "source",
    "account",
    "source_account_key",
    "account_id",
    "match_method",
    "match_score",
    "created_at",
    "sync_version",
)

# Append-only point-in-time values (finance.observations): one row per
# account per day per kind per source. `balance` (bank/credit/brokerage),
# `valuation` (property/vehicle/private funds), `principal` (loans). Net
# worth is the latest observation per account summed by account side.
FINANCE_OBSERVATION_COLUMNS = (
    "account_id",
    "as_of",
    "kind",
    "value",
    "currency",
    "source",
    "observed_at",
    "sync_version",
)

# Unified deduped flow ledger (finance.transactions): one row per real-world
# money movement, resolved across sources (a Plaid transaction and the same
# transaction on an uploaded statement merge into one row; every source row
# gets a finance.transaction_links audit row). Amounts are signed NUMERIC,
# positive = inflow to the account (Plaid's positive-out amounts are negated
# at ingest). Facts only — categorization is a future enrichment layer. The
# ledger build reconciles this table to the current source rows each run and
# is fully replayable (deterministic ft_<sha> ids from the founding row).
FINANCE_TRANSACTION_COLUMNS = (
    "transaction_id",
    "account_id",
    "posted_at",
    "amount",
    "currency",
    "description",
    "merchant",
    "pending",
    "source",
    "created_at",
    "sync_version",
)

# Source-row → ledger-transaction resolution audit (finance.transaction_links):
# one row per source transaction row, recording which ledger row it resolved
# into and why (source_id / pending_id / fuzzy_amount_date / new).
FINANCE_TRANSACTION_LINK_COLUMNS = (
    "source",
    "source_row_key",
    "transaction_id",
    "match_method",
    "match_score",
    "created_at",
    "sync_version",
)

# One agent review per Capital One purchase alert that exact matching left
# unresolved (derived_finance.alert_reviews): which posted ledger row settles
# it, or that it never posted as its own charge. The finance ledger applies a
# trusted decision after checking it is possible; the reasoning is the audit.
FINANCE_ALERT_REVIEW_COLUMNS = (
    "source_row_key",
    "alert_transaction_id",
    "account_id",
    "decision",
    "transaction_id",
    "decision_confidence",
    "reasoning",
    "attempt_count",
    "last_attempt_at",
    "raw_result_json",
    "ai_provider",
    "ai_model",
    "ai_prompt_version",
    "ai_elapsed_ms",
    "agent_run_id",
    "created_at",
    "updated_at",
    "sync_version",
)

# Unified deduped SECURITY trade ledger (finance.security_transactions): one
# row per real-world share movement, resolved across sources. The cash ledger
# above records that money left the account; this records which security, how
# many shares, and at what price — the facts a purchase lot is made of, and
# the ones a v1 statement extraction threw away. Plaid only reaches back 730
# days, so the manual statement corpus is the sole source before that; the
# overlap is deduped (same account/security/side/quantity within a
# few days, Plaid winning precedence) via finance.security_transaction_links.
# `price_is_derived` marks a price computed from amount/quantity because the
# document did not print one.
FINANCE_SECURITY_TRANSACTION_COLUMNS = (
    "transaction_id",
    "account_id",
    "security_key",
    "ticker",
    "cusip",
    "security_name",
    # spot | option. An option contract prints under the underlying's
    # ticker but is 100 shares, so it gets its own security_key and must stay
    # distinguishable from the stock in every read surface.
    "asset_class",
    "trade_date",
    "side",
    "quantity",
    # Price per quantity unit: per share for equities, per contract for options.
    "price",
    "amount",
    "fees",
    "currency",
    "price_is_derived",
    "source",
    "created_at",
    "sync_version",
)

# Source-row → security-trade resolution audit
# (finance.security_transaction_links): one row per source trade row recording
# which unified trade it resolved into and why (source_id when it founded the
# row, security_quantity_date when it merged into a Plaid twin).
FINANCE_SECURITY_TRANSACTION_LINK_COLUMNS = (
    "source",
    "source_row_key",
    "transaction_id",
    "match_method",
    "match_score",
    "created_at",
    "sync_version",
)

# Holding lots (finance.tax_lots): the FIFO reduction of the security trade
# ledger, one row per acquisition lot plus one per sale that had no
# acquisition to draw from. Derived and fully replayable — never hand-edited.
# `basis_known` is false when a lot was opened by a share transfer (its real
# basis lives at the origin account) or when no price was recorded, so a
# reader can tell a known cost from an absent one instead of seeing a
# confident zero. `method` records the lot-matching election used, because
# FIFO is a choice and the broker's own election governs at tax time.
FINANCE_TAX_LOT_COLUMNS = (
    "lot_id",
    "account_id",
    "security_key",
    "acquired_on",
    "acquired_source",
    "opening_transaction_id",
    "method",
    "quantity",
    "quantity_remaining",
    # Per share for equities, per contract for options.
    "cost_per_unit",
    "cost_basis",
    "cost_basis_remaining",
    "basis_known",
    "proceeds",
    "realized_gain",
    "disposed_on",
    "status",
    "term",
    "created_at",
    "sync_version",
)

# manual_finance: manually uploaded finance documents (bank/mortgage
# statements, Zillow screenshots, fund position docs, CSV/OFX exports). One
# row per uploaded document; `source` is 'manual', the native id is the
# content sha (a document IS its bytes), and `original_path` preserves the
# uploader's folder organization as an account-resolution hint (the folder
# name carries institution + account name + mask).
MANUAL_FINANCE_DOCUMENT_COLUMNS = (
    "source",
    "account",
    "source_native_id",
    "filename",
    "original_path",
    "mime_type",
    "size_bytes",
    "content_sha256",
    "file_modified_at",
    "raw_metadata_json",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "metadata_storage_key",
    "metadata_storage_file_id",
    "metadata_storage_url",
    "metadata_content_sha256",
    "is_deleted",
    "ingested_at",
    "sync_version",
)

# Agent-first structured extraction per document (voice-memos structured
# pattern): typed columns for the ledger-relevant facts plus the full agent
# payload in raw_result_json. Keyed by content sha + model/prompt version so
# a prompt bump re-extracts without clobbering prior results. The ledger
# consumes the explicit dated entries in transactions/balances/valuations
# arrays; the scalar closing_balance is a query convenience mirroring the
# period_end balance entry.
MANUAL_FINANCE_EXTRACTION_COLUMNS = (
    "content_sha256",
    "ai_provider",
    "ai_model",
    "ai_prompt_version",
    "status",
    "error",
    "document_type",
    "institution",
    "account_name_hint",
    "account_mask",
    # Whose money the document reports, and on what basis. A fund's own
    # unaudited financial statements and its investor's capital account
    # statement are the same shape in every other column, so without these a
    # partnership's total members' equity is indistinguishable from the
    # owner's holding, and a fund's whole balance sheet could become the
    # largest asset in a personal net worth.
    "reporting_scope",
    "account_holder",
    "value_basis",
    "period_start",
    "period_end",
    "currency",
    "closing_balance",
    "transactions_json",
    "balances_json",
    "valuations_json",
    "positions_json",
    # Capital commitments: the committed/called/unfunded triple a private
    # fund prints. Unfunded capital is a real future cash obligation and is
    # a fact of its own, not a balance.
    "commitments_json",
    "summary",
    "uncertainties_json",
    "raw_result_json",
    "ai_elapsed_ms",
    "ai_processed_at",
    "created_at",
    "sync_version",
)


# Photos: every photo source (apple_photos now; google_photos / photo_imports
# later) lands raw file rows with this exact shared shape in its own
# source-named schema (<source>.files). Cross-source identity lives in the
# derived photos.* tables below; raw rows never learn about identity.
PHOTO_SOURCE_FILE_COLUMNS = (
    "source",
    "account",
    "source_native_id",
    "role",
    "filename",
    "mime_type",
    "size_bytes",
    "width",
    "height",
    "content_sha256",
    "captured_at",
    "capture_tz_offset",
    "camera_make",
    "camera_model",
    "raw_metadata_json",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "metadata_storage_key",
    "metadata_storage_file_id",
    "metadata_storage_url",
    "metadata_content_sha256",
    "is_deleted",
    "ingested_at",
    "sync_version",
)

# One row per logical photo (photos.assets): the deduplicated identity that
# renditions from every source resolve into. Canonical fields are re-resolved
# by the identity runner whenever a new rendition links in.
PHOTO_ASSET_COLUMNS = (
    "photo_id",
    "account",
    "kind",
    "capture_ts",
    "capture_tz_offset",
    "latitude",
    "longitude",
    "camera_make",
    "camera_model",
    "width",
    "height",
    "best_file_sha256",
    "best_file_mime_type",
    "best_file_filename",
    "best_file_size_bytes",
    "thumbnail_content_sha256",
    "thumbnail_content_type",
    "thumbnail_size_bytes",
    "thumbnail_storage_backend",
    "thumbnail_storage_key",
    "thumbnail_storage_file_id",
    "thumbnail_storage_url",
    # The exact file the thumbnail was rendered from. best_file_sha256 is not
    # it: a better file can join later while the first thumbnail stays.
    "thumbnail_source_sha256",
    "created_at",
    "updated_at",
    "sync_version",
)

# Identity link + dedup audit (photos.asset_files): one row per raw file row,
# recording which asset it resolved into and why (match_method/match_score).
# Merges never mutate raw rows; deleting these links and re-running the
# identity asset replays every decision.
PHOTO_ASSET_FILE_COLUMNS = (
    "source",
    "account",
    "source_native_id",
    "role",
    "content_sha256",
    "photo_id",
    "match_method",
    "match_score",
    "created_at",
    "sync_version",
)

# Perceptual-hash cache (enrichment.media_fingerprints), keyed by content sha
# so any blob in the warehouse can be fingerprinted once. Deliberately not
# photo-named: a future linker may fingerprint message/mail attachments into
# the same table.
MEDIA_FINGERPRINT_COLUMNS = (
    "content_sha256",
    "hash_version",
    "dhash",
    "width",
    "height",
    "created_at",
    "sync_version",
)

# A transcription provider's full result for a piece of audio
# (derived_enrichment.audio_transcripts), keyed by the audio's bytes so every
# pass that transcribes -- voice recordings, chat voice messages -- pays for
# one sha once, under any filename, source or prompt version.
AUDIO_TRANSCRIPT_COLUMNS = (
    "content_sha256",
    "provider",
    "provider_transcript_id",
    "model",
    "transcript_text",
    "raw_result_json",
    "created_at",
    "sync_version",
)

# Slack file -> content sha link (derived_slack.file_fingerprints).
#
# base_slack.files cannot carry a content sha: a sha is only knowable after
# downloading the bytes, and the bytes live behind an authenticated
# files.slack.com URL. This table records the download's outcome so the
# ~905k-image / ~552 GB corpus can be walked in bounded, resumable slices --
# it IS the backfill cursor. The perceptual hash itself goes in the shared
# derived_enrichment.media_fingerprints table, keyed by that sha.
#
# The bytes are deliberately never stored: caching them would cost ~3000x what
# the "who sent this image?" answer needs, and the bytes stay one on-demand
# fetch away via url_private.
SLACK_FILE_FINGERPRINT_COLUMNS = (
    "account",
    "team_id",
    "file_id",
    "content_sha256",
    "hash_version",
    "status",
    "attempts",
    "fetched_bytes",
    "last_error",
    "last_attempt_at",
    "next_attempt_at",
    "created_at",
    "updated_at",
    "sync_version",
)

AGENT_RUN_COLUMNS = (
    "run_id",
    "provider",
    "model",
    "task_type",
    "subject_id",
    "prompt_version",
    "status",
    "input_sha256",
    "final_output_json",
    "error",
    "exit_code",
    "started_at",
    "completed_at",
    "sync_version",
)

AGENT_RUN_EVENT_COLUMNS = (
    "run_id",
    "event_index",
    "stream",
    "event_type",
    "event_json",
    "text",
    "created_at",
    "sync_version",
)

AGENT_RUN_TOOL_CALL_COLUMNS = (
    "run_id",
    "event_index",
    "tool_name",
    "arguments_json",
    "result_json",
    "error",
    "started_at",
    "completed_at",
    "sync_version",
)

AGENT_CLAIM_COLUMNS = (
    "content_sha256",
    "task_type",
    "prompt_version",
    "status",
    "run_id",
    "subject_id",
    "claimed_at",
    "expires_at",
    "completed_at",
    "error",
    "sync_version",
)

# AI conversation logs (Claude Code, Codex, OpenClaw, Claude Desktop, ChatGPT).
# One row per raw transcript/conversation event; source-owned physical tables
# share this row shape. derived_ai_conversations.sessions (below) is the stored
# session-level roll-up, recomputed per touched session so cross-batch counts
# and token sums stay correct; marts_ai_conversations.sessions reads it.
# One row per file in the Muse agent's persistent workspace (base_muse.files):
# the workspace as it currently stands, keyed by (account, path). Text files
# carry their content inline; binaries carry the object-store pointer for their
# bytes. A path the uploader no longer finds is kept as a tombstone.
MUSE_FILE_COLUMNS = (
    "account",
    "path",
    "directory",
    "filename",
    "device",
    "content_sha256",
    "size_bytes",
    "modified_at",
    "mime_type",
    "is_text",
    "content_text",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "is_deleted",
    "deleted_at",
    "exported_at",
    "ingested_at",
    "sync_version",
)

AGENT_SESSION_EVENT_COLUMNS = (
    "source",
    "session_id",
    "event_uuid",
    "account",
    "device",
    "seq",
    "occurred_at",
    "role",
    "event_type",
    "subtype",
    "parent_uuid",
    "turn_id",
    "model",
    "cwd",
    "git_branch",
    "git_commit",
    "repo_url",
    "cli_version",
    "entrypoint",
    "session_title",
    "text",
    "tool_name",
    "tool_input_json",
    "tool_result_json",
    "input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_creation_tokens",
    "is_sidechain",
    "raw_json",
    "ingested_at",
    "sync_version",
)

#: derived_ai_conversations.sessions: one stored row per (source, session_id)
#: across every AI conversation source, recomputed from that session's base_*
#: rows whenever any of them is written (see
#: PostgresWarehouse._ensure_ai_conversation_session_rollups). Absent values
#: are '' / 0 / the epoch, as everywhere else; marts_ai_conversations.sessions
#: translates them back to NULL.
#:
#: The header fields match the mart: ``title``, ``cwd``, ``repo_url``,
#: ``entrypoint`` and ``first_prompt`` are the first non-empty value by seq,
#: ``git_branch``, ``git_commit``, ``model`` and ``cli_version`` the last.
#: ``min_entrypoint``, ``non_sidechain_event_count`` and the ``opening_prompt_*``
#: columns are what the agent_session timeline adapter classifies a session
#: by: the lexicographically smallest entrypoint, and the first user row with
#: text that is not a harness's environment preamble.
#: ``opening_prompt_raw_json`` keeps only the provenance flags of that row's
#: raw_json (``isMeta``, ``isCompactSummary``), the only keys any rule reads.
AI_CONVERSATION_SESSION_ROLLUP_COLUMNS = (
    "source",
    "session_id",
    "account",
    "device",
    "title",
    "cwd",
    "git_branch",
    "git_commit",
    "repo_url",
    "model",
    "cli_version",
    "entrypoint",
    "min_entrypoint",
    "first_prompt",
    "started_at",
    "ended_at",
    "event_count",
    "user_event_count",
    "assistant_event_count",
    "non_sidechain_event_count",
    "input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_creation_tokens",
    "last_ingested_at",
    "opening_prompt_text",
    "opening_prompt_seq",
    "opening_prompt_occurred_at",
    "opening_prompt_cwd",
    "opening_prompt_is_sidechain",
    "opening_prompt_entrypoint",
    "opening_prompt_git_branch",
    "opening_prompt_raw_json",
    "rollup_version",
    "refreshed_at",
)

#: ops.ai_conversation_session_rollup_state: one row per full build of a
#: trigger-kept roll-up (today only derived_ai_conversations.sessions), naming
#: the computation version it ran. The ensure path builds when it is absent or
#: older, so the first build runs exactly once however many trigger writes
#: land before it.
AI_CONVERSATION_SESSION_ROLLUP_STATE_COLUMNS = (
    "rollup",
    "built_version",
    "built_sessions",
    "built_at",
)

#: Codex ``response_item`` types that the normalizer before 2026-10-02 stored
#: as ``role = 'meta'`` with no ``tool_name``/``tool_input_json``/
#: ``tool_result_json``: the custom ``exec``/``apply_patch`` tool Codex runs
#: nearly every tool through, and the hosted web/tool-search and image calls.
#: The normalizer now writes every one of them as ``tool_use``/``tool_result``,
#: so a row still carrying one of these subtypes is legacy by construction; the
#: agent-sessions ingest rewrites them from their own ``raw_json``, newest
#: first, and a partial index over exactly these subtypes keeps that probe free
#: once the history has converged.
LEGACY_CODEX_TOOL_SUBTYPES = (
    "custom_tool_call",
    "custom_tool_call_output",
    "web_search_call",
    "tool_search_call",
    "tool_search_output",
    "image_generation_call",
)

SLACK_TEAM_COLUMNS = (
    "account",
    "team_id",
    "team_name",
    "domain",
    "enterprise_id",
    "raw_json",
    "synced_at",
    "sync_version",
)

SLACK_ACCOUNT_IDENTITY_COLUMNS = (
    "account",
    "team_id",
    "user_id",
    "team_name",
    "url",
    "raw_json",
    "synced_at",
    "sync_version",
)

SLACK_USER_COLUMNS = (
    "account",
    "team_id",
    "user_id",
    "team_user_id",
    "name",
    "real_name",
    "display_name",
    "email",
    "is_bot",
    "is_app_user",
    "is_deleted",
    "tz",
    "raw_json",
    "synced_at",
    "sync_version",
)

SLACK_CONVERSATION_COLUMNS = (
    "account",
    "team_id",
    "conversation_id",
    "conversation_type",
    "name",
    "is_channel",
    "is_group",
    "is_im",
    "is_mpim",
    "is_private",
    "is_archived",
    "is_member",
    "creator",
    "created_at",
    "topic",
    "purpose",
    "num_members",
    "raw_json",
    "synced_at",
    "sync_version",
)
SLACK_CONVERSATION_READ_STATE_FIELDS = (
    "last_read",
    "unread_count",
    "unread_count_display",
    "is_open",
)

SLACK_CONVERSATION_MEMBER_COLUMNS = (
    "account",
    "team_id",
    "conversation_id",
    "user_id",
    "is_deleted",
    "synced_at",
    "sync_version",
)

SLACK_MESSAGE_COLUMNS = (
    "account",
    "team_id",
    "conversation_id",
    "message_ts",
    "message_datetime",
    "thread_ts",
    "parent_message_ts",
    "user_id",
    "bot_id",
    "username",
    "type",
    "subtype",
    "text",
    "blocks_json",
    "attachments_json",
    "is_thread_parent",
    "is_thread_reply",
    "reply_count",
    "reply_users_count",
    "latest_reply_ts",
    "edited_ts",
    "client_msg_id",
    "is_deleted",
    "raw_json",
    "synced_at",
    "sync_version",
)

SLACK_REACTION_COLUMNS = (
    "account",
    "team_id",
    "conversation_id",
    "message_ts",
    "reaction_name",
    "user_id",
    "reaction_count",
    "is_deleted",
    "raw_json",
    "synced_at",
    "sync_version",
)

SLACK_FILE_COLUMNS = (
    "account",
    "team_id",
    "file_id",
    "conversation_id",
    "message_ts",
    "user_id",
    "created_at",
    "name",
    "title",
    "mimetype",
    "filetype",
    "url_private",
    "size",
    "is_deleted",
    "raw_json",
    "synced_at",
    "sync_version",
)

SLACK_SYNC_STATE_COLUMNS = (
    "account",
    "team_id",
    "object_type",
    "object_id",
    "cursor_ts",
    "last_sync_type",
    "status",
    "error",
    "updated_at",
    "sync_version",
)

#: The parent's (reply_count, latest_reply) as of a thread's last read to its
#: end. A thread that is still short of a count it was already read in full for
#: has nothing more to give (deleted replies, a stale count) and is not asked
#: again until either value moves. Thread rows only; '' / 0 everywhere else.
SLACK_THREAD_SETTLED_COLUMNS = ("settled_reply_count", "settled_latest_reply_ts")

#: What PDW knows about the START of a conversation's history (conversation rows
#: only; the epoch means never). ``confirmed``: Slack returned the last page of a
#: read below everything held, so nothing older exists. ``attempted``: the last
#: read that tried. ``failed``: that read did not end, by an error or a killed
#: run; only such a read that answers clears it, never a poll for new messages.
#: ``pending``: when the conversation was first seen to hold messages without that
#: proof, which is what its health is judged from.
SLACK_HISTORY_START_COLUMNS = (
    "history_start_confirmed_at",
    "history_start_attempted_at",
    "history_start_failed_at",
    "history_start_pending_at",
)

SLACK_ACCOUNT_STATE_ITEM_ROW_COLUMNS = (
    "source",
    "account",
    "scope_id",
    "item_id",
    "item_type",
    "item_state",
    "priority_rank",
    "latest_activity_at",
    "container_id",
    "container_name",
    "thread_id",
    "message_id",
    "actor_id",
    "actor_name",
    "title",
    "preview",
    "unread_count",
    "reason",
    "source_table",
    "drilldown_hint",
    "is_deleted",
    "synced_at",
    "sync_version",
)

WHOOP_PROFILE_COLUMNS = (
    "account",
    "whoop_user_id",
    "email",
    "first_name",
    "last_name",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_BODY_MEASUREMENT_COLUMNS = (
    "account",
    "height_meter",
    "weight_kilogram",
    "max_heart_rate",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_CYCLE_COLUMNS = (
    "account",
    "cycle_id",
    "whoop_user_id",
    "created_at",
    "updated_at",
    "start_at",
    "end_at",
    "timezone_offset",
    "score_state",
    "strain",
    "kilojoule",
    "average_heart_rate",
    "max_heart_rate",
    "score_json",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_RECOVERY_COLUMNS = (
    "account",
    "cycle_id",
    "sleep_id",
    "whoop_user_id",
    "created_at",
    "updated_at",
    "score_state",
    "user_calibrating",
    "recovery_score",
    "resting_heart_rate",
    "hrv_rmssd_milli",
    "spo2_percentage",
    "skin_temp_celsius",
    "score_json",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_SLEEP_COLUMNS = (
    "account",
    "sleep_id",
    "cycle_id",
    "v1_id",
    "whoop_user_id",
    "created_at",
    "updated_at",
    "start_at",
    "end_at",
    "timezone_offset",
    "nap",
    "score_state",
    "respiratory_rate",
    "sleep_performance_percentage",
    "sleep_consistency_percentage",
    "sleep_efficiency_percentage",
    "total_in_bed_time_milli",
    "total_awake_time_milli",
    "total_no_data_time_milli",
    "total_light_sleep_time_milli",
    "total_slow_wave_sleep_time_milli",
    "total_rem_sleep_time_milli",
    "sleep_cycle_count",
    "disturbance_count",
    "stage_summary_json",
    "sleep_needed_json",
    "score_json",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_WORKOUT_COLUMNS = (
    "account",
    "workout_id",
    "v1_id",
    "whoop_user_id",
    "created_at",
    "updated_at",
    "start_at",
    "end_at",
    "timezone_offset",
    "sport_name",
    "sport_id",
    "score_state",
    "strain",
    "average_heart_rate",
    "max_heart_rate",
    "kilojoule",
    "percent_recorded",
    "distance_meter",
    "altitude_gain_meter",
    "altitude_change_meter",
    "zone_durations_json",
    "score_json",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_SYNC_STATE_COLUMNS = (
    "account",
    "collection",
    "watermark_updated_at",
    "last_sync_type",
    "status",
    "error",
    "updated_at",
    "sync_version",
    # Hash of the exact OAuth token rejected with a permanent auth error.
    # Schedules skip only while this still matches the configured/private
    # credential, then resume immediately after re-authorization rotates it.
    "credential_sha256",
)

WHOOP_OAUTH_TOKEN_COLUMNS = (
    "account",
    "token_json",
    "updated_at",
)

# --------------------------------------------------------------------------
# WHOOP private (app) API -- source `whoop_private`.
#
# The public developer API (WHOOP_* above) is summary grain. This source adds
# the time series app.whoop.com itself renders: per-6-second heart rate, the
# sleep hypnogram, journal entries, and the BFF "documents" that have no public
# endpoint at all. See docs/whoop-private-api.md.
#
# Two unit traps are baked into these names on purpose:
#   * the private API's HRV is in SECONDS, the public API's is milliseconds --
#     hence hrv_rmssd_seconds AND hrv_rmssd_milli side by side, never one bare
#     `hrv_rmssd` that a cross-source join can be wrong about by 1000x;
#   * `during`, `days` and `optimal_sleep_times` arrive as PostgreSQL range
#     literals and are split into explicit start/end columns here, because a
#     range stored as text is not orderable and not indexable.
# --------------------------------------------------------------------------

#: The private API reports ``hrv_rmssd`` in seconds; every other HRV number in
#: the warehouse (base_whoop.recoveries.hrv_rmssd_milli, and anything derived
#: from it) is milliseconds. Both are stored, and this is the only conversion.
WHOOP_PRIVATE_HRV_MILLI_PER_SECOND = 1000.0


def whoop_private_hrv_rmssd_milli(hrv_rmssd_seconds: float) -> float:
    """Convert the private API's seconds-grain HRV to the warehouse's millis.

    Kept as a named function rather than an inline ``* 1000`` so that the one
    place the two units meet is greppable and test-covered: a recovery whose
    ``hrv_rmssd_seconds`` is 0.0500 is 50.0 ms, and reading the seconds column
    as if it were the public API's milliseconds understates HRV by 1000x.
    """
    return float(hrv_rmssd_seconds) * WHOOP_PRIVATE_HRV_MILLI_PER_SECOND


WHOOP_PRIVATE_CYCLE_COLUMNS = (
    "account",
    "cycle_id",
    "whoop_user_id",
    # `during` split: the cycle runs sleep-onset to next sleep-onset, so
    # start_at is NOT midnight and end_at carries the epoch sentinel while the
    # cycle is still running (data_state/predicted_end are the cleaner signal).
    "start_at",
    "end_at",
    # `days` split: the user-local calendar day(s) the cycle is awake for.
    "day_start",
    "day_end",
    "day_strain",
    "scaled_strain",
    "day_kilojoules",
    "day_avg_heart_rate",
    "day_max_heart_rate",
    "intensity_score",
    "sleep_need",
    "predicted_end",
    "data_state",
    "timezone_offset",
    "created_at",
    "updated_at",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_SLEEP_COLUMNS = (
    "account",
    "activity_id",
    "cycle_id",
    "whoop_user_id",
    "start_at",
    "end_at",
    "is_nap",
    "score",
    "state",
    "latency",
    "arousal_time",
    "total_wake_events",
    "in_sleep_efficiency",
    "debt_pre",
    "debt_post",
    "habitual_sleep_need",
    "credit_from_naps",
    "need_from_strain",
    "quality_duration",
    "light_sleep_duration",
    "slow_wave_sleep_duration",
    "rem_sleep_duration",
    "wake_duration",
    "no_data_duration",
    "time_in_bed",
    "disturbances",
    "cycles_count",
    "respiratory_rate",
    "sleep_consistency",
    "projected_score",
    "projected_sleep",
    # `optimal_sleep_times` split, same reason as `during` above.
    "optimal_sleep_start",
    "optimal_sleep_end",
    "algo_version",
    "survey_response_id",
    "timezone_offset",
    "created_at",
    "updated_at",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_RECOVERY_COLUMNS = (
    "account",
    "activity_id",
    "recovery_score",
    "resting_heart_rate",
    # The private API's own unit. See whoop_private_hrv_rmssd_milli.
    "hrv_rmssd_seconds",
    # The same measurement in the unit every other WHOOP relation uses, so a
    # cross-source query cannot silently be off by 1000x.
    "hrv_rmssd_milli",
    "skin_temp_celsius",
    "spo2",
    "calibrating",
    "prob_covid",
    "hr_baseline",
    "hrv_component",
    "rhr_component",
    "recovery_rate",
    "state",
    "algo_version",
    "history_size",
    "survey_response_id",
    "created_at",
    "updated_at",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_WORKOUT_COLUMNS = (
    "account",
    "activity_id",
    "sport_id",
    "start_at",
    "end_at",
    "score",
    "intensity_score",
    "raw_intensity_score",
    "cumulative_workout_intensity",
    "kilojoules",
    "average_heart_rate",
    "max_heart_rate",
    "percent_recorded",
    "total_steps",
    "msk_score",
    "zone_durations_json",
    "zone_durations_v2_json",
    "gps_data_json",
    "source",
    "survey_response_id",
    "timezone_offset",
    "created_at",
    "updated_at",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_SLEEP_EVENT_COLUMNS = (
    "account",
    "activity_id",
    # Position in the hypnogram, so the stages stay ordered without depending
    # on a float timestamp comparison.
    "event_index",
    # LIGHT / REM / SWS / DISTURBANCES, WHOOP's `type`.
    "stage",
    "started_at",
    "ended_at",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_HEART_RATE_SAMPLE_COLUMNS = (
    "account",
    "sample_at",
    "heart_rate",
    # 6, 60 or 600 -- the metrics-service `step` the sample was fetched at.
    # Kept per row because a backfill may coarsen old windows.
    "step_seconds",
    "raw_json",
    "synced_at",
    "sync_version",
)

# One row per second, so it carries nothing but the reading: a raw_json copy and
# two more indexes made the six-second table 246 bytes a row, this shape ~120.
# When it was fetched is the hour's, in WHOOP_PRIVATE_HEART_RATE_SECOND_HOUR_COLUMNS.
WHOOP_PRIVATE_HEART_RATE_SECOND_COLUMNS = (
    "sample_at",
    "heart_rate",
    "account",
)

# One row per hour decided on, which is what tells a second WHOOP never had
# (hour here, second absent) from one nobody asked for (hour absent).
WHOOP_PRIVATE_HEART_RATE_SECOND_HOUR_COLUMNS = (
    "account",
    "hour_at",
    # Seconds stored from WHOOP for the hour.
    "seconds",
    # Seconds the strap's own series held when the hour was judged. When that was
    # the whole hour, WHOOP was not asked: requests is 0.
    "strap_seconds",
    "requests",
    # 1 when every hole left in the hour is proven to be WHOOP's own.
    "complete",
    "fetched_at",
    "sync_version",
)

WHOOP_PRIVATE_JOURNAL_ENTRY_COLUMNS = (
    "account",
    # User-local calendar day the entry was logged for, not an instant.
    "day",
    "question_id",
    "question_text",
    "answer",
    "behavior_id",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_SPORT_COLUMNS = (
    "account",
    "sport_id",
    "name",
    "category",
    "has_gps",
    "has_survey",
    "activity_type_internal_name",
    "is_current",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_DOCUMENT_COLUMNS = (
    "account",
    # trend / stress / cardio_details / sleep_deep_dive / health_tab ...
    "kind",
    # metric name, date, or activity id -- whatever identifies this document
    # within its kind.
    "doc_key",
    "collected_at",
    # Tier-2 BFF payloads are UI documents: faithful raw only, never typed
    # columns, because WHOOP restyles them without notice.
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_STRESS_SAMPLE_COLUMNS = (
    "account",
    # The source stress document's doc_key (local day YYYY-MM-DD).
    "doc_key",
    # Reconstructed UTC timestamp, truncated to the minute.
    "sample_at",
    # 0-based order within (account, sample_at) for repeated minute labels.
    "point_index",
    # WHOOP Stress Monitor value (0.0-3.0).
    "stress",
    # WHOOP band label: LOW / MEDIUM / HIGH.
    "level",
    # Per-document UTC offset in minutes inferred from the last point vs anchor.
    "utc_offset_minutes",
    "synced_at",
    "sync_version",
)

# Healthspan, Advanced Labs and the WHOOP Coach. Typed from UI payloads on
# purpose (see whoop_private_healthspan.py): the parsers fail loudly on a
# restyle rather than writing a week with no contributors.
WHOOP_PRIVATE_HEALTHSPAN_WEEK_COLUMNS = (
    "account",
    # The Healthspan week (Sunday-start, user-local) this snapshot is for.
    "week_start",
    "week_end",
    "whoop_age",
    # WHOOP's own sign: NEGATIVE when WHOOP Age is younger than chronological
    # age ("0.1 years younger" is -0.1).
    "years_difference",
    "chronological_age",
    "pace_of_aging",
    "is_calibrating",
    "previous_whoop_age",
    "previous_pace_of_aging",
    "age_subtitle",
    "next_update_display",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_HEALTHSPAN_CONTRIBUTOR_COLUMNS = (
    "account",
    "week_start",
    # WHOOP's trend key (SLEEP_CONSISTENCY, HR_ZONES_1_3, STRENGTH_TRAINING_TIME, ...).
    "contributor_key",
    "pillar",
    "title",
    "sort_order",
    # percent / hours / steps / ml_kg_min / bpm; '7:30' h is stored as 7.5 hours.
    "unit",
    "has_value",
    "six_month_value",
    "six_month_display",
    "thirty_day_value",
    "thirty_day_display",
    # Years this contributor adds to (+) or takes off (-) WHOOP Age.
    "impact_years",
    "impact_display",
    "impact_direction",
    "range_min",
    "range_max",
    "range_min_display",
    "range_max_display",
    # 'higher' when more lowers WHOOP Age (steps), 'lower' when less does (RHR).
    "younger_direction",
    # Where on the contributor's own scale it starts LOWERING WHOOP Age.
    "younger_threshold",
    "six_month_range_fraction",
    "thirty_day_range_fraction",
    "range_divisions",
    "guidance_title",
    "guidance_text",
    "is_enabled",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_LAB_RESULT_COLUMNS = (
    "account",
    "test_id",
    "biomarker_id",
    "biomarker_name",
    "test_name",
    "tested_at",
    "test_source",
    "upload_source",
    "has_value",
    "result_value",
    "value_display",
    "unit",
    # OPTIMAL / SUFFICIENT / OUT_OF_RANGE, WHOOP's own grading.
    "status",
    "has_optimal_range",
    "optimal_low",
    "optimal_high",
    # [{low, high, status}] in the biomarker's own unit, from the detail chart.
    "range_bands",
    "range_meter_fraction",
    "categories",
    "coach_summary",
    "description",
    "why_it_matters",
    "relationship_to_whoop_metrics",
    "relationship_to_other_biomarkers",
    "how_to_improve",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_COACH_MESSAGE_COLUMNS = (
    "account",
    "conversation_id",
    "message_id",
    # Order within the conversation. Messages carry no timestamp of their own.
    "message_index",
    "turn_id",
    # user / assistant / tool
    "role",
    "agent",
    "content",
    "visible_to_user",
    "message_status",
    "conversation_title",
    # The conversation's user-local day, from the chat-history day header.
    "started_on",
    "conversation_started_at",
    # 'second' when the list title carried a clock time, 'day' otherwise.
    "started_at_precision",
    "raw_json",
    "synced_at",
    "sync_version",
)

WHOOP_PRIVATE_SYNC_STATE_COLUMNS = (
    "account",
    "collection",
    "watermark_updated_at",
    "last_sync_type",
    "status",
    "error",
    "updated_at",
    "sync_version",
    # Hash of the exact session rejected with a permanent auth error, so the
    # schedule skips only while that same dead credential is still installed.
    "credential_sha256",
    # What this collection's stored rows depend on beyond the window they cover
    # -- today, the heart-rate grain. A run that reads a different signature
    # restarts that collection's backfill instead of resuming a cursor that has
    # already reached its floor, which is the only way a grain change reaches
    # rows the walk is finished with. Same contract as timeline adapter_signature.
    # Appended, never inserted: the writer below positions its values by index.
    "collection_signature",
    # Everything up to here has been read. watermark_updated_at is the other end:
    # how far BACK the history walk has come. Only a run that read its whole
    # window moves this one, so after an outage it still names the last good run.
    # The epoch for a collection that has no window (snapshots, table cursors).
    "covered_until",
)

# Days a catch-up asked WHOOP for again and got nothing for: one row per kind
# (cycles, sleeps, heart_rate) and UTC day. It tells a day that is lost from one
# nobody asked for, which marts_ops.source_upstream_health reports as a gap.
WHOOP_PRIVATE_UNSERVED_DAY_COLUMNS = (
    "account",
    "kind",
    "day",
    "asked_at",
    "sync_version",
)

#: The captured browser session. This tuple is the Python half of a table the
#: app also writes: ``app/internal/whoopsession/store.go`` creates the
#: idempotent twin so the very first ``pdw whoop publish-session`` succeeds
#: before any poll has run. The two definitions must agree column for column --
#: the app's upsert names ``ON CONFLICT (account, session_key)``, so even the
#: primary key is part of the contract.
# The Slack *client* session: an xoxc token plus the `d` cookie, which are
# useless apart. Only reviewed Slack writes (sending as Zach, marking read)
# spend it; see slack_session.py.
SLACK_SESSION_COLUMNS = (
    "account",
    "session_key",
    "session_token",
    "session_cookie",
    # Non-secret fingerprint of the token, so sync state can record which
    # credential was rejected without storing the secret a second time.
    "token_sha256",
    # Hack Club is Enterprise Grid, so the session authenticates against the ORG
    # and auth.test returns an E-id. Every warehouse row is keyed by the
    # workspace T-id, so the two are stored apart on purpose; conflating them
    # would silently fork the dataset. See slack_session.py.
    "team_id",
    "enterprise_id",
    "user_id",
    "team_url",
    "source_app",
    # The browser the session was pasted from; every request spends it with
    # this User-Agent (slack_session._slack_post).
    "user_agent",
    "cookie_expires_at",
    "published_at",
    "updated_at",
    "sync_version",
    "status",
    "error",
)

WHOOP_PRIVATE_SESSION_COLUMNS = (
    "account",
    "session_key",
    "access_token",
    # Rotates on EVERY refresh. Mutating this row outside
    # PostgresWarehouse.rotate_whoop_private_session / .replace_... is how a
    # rotating credential gets lost; see docs/whoop-oauth-operations.md.
    "refresh_token",
    "access_expires_at",
    "refresh_expires_at",
    # Fingerprint of the live refresh token: lets sync state record *which*
    # credential was rejected without ever storing the secret twice.
    "refresh_token_sha256",
    "source_browser",
    # When a browser capture last published this session (a human logged in).
    "published_at",
    "updated_at",
    "sync_version",
    "status",
    "error",
)

GOOGLE_DRIVE_FILE_COLUMNS = (
    "account",
    "file_id",
    "drive_id",
    "name",
    "mime_type",
    "is_google_native",
    "parents_json",
    "folder_path",
    "parent_folder_id",
    "size_bytes",
    "md5_checksum",
    "content_sha256",
    "web_view_link",
    "icon_link",
    "owners_json",
    "last_modifying_user",
    "created_time",
    "modified_time",
    "viewed_by_me_time",
    "starred",
    "shared",
    "trashed",
    "is_excluded",
    "exclude_reason",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "storage_status",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

GOOGLE_DRIVE_FILE_TEXT_COLUMNS = (
    "account",
    "file_id",
    "content_sha256",
    "extractor",
    "extractor_version",
    "text",
    "text_extraction_status",
    "text_extraction_error",
    "char_count",
    "truncated",
    "source_modified_time",
    "extracted_at",
    "sync_version",
)

# Unified timeline: one normalized row per unit of activity anywhere in the
# warehouse (see personal_data_warehouse/timeline.py). `seq` is assigned from
# the timeline_events_seq sequence and bumped on every content change, giving
# consumers a durable "what's new since I last looked" arrival order.
# The time column was `event_ts` until 2026-10-25;
# PostgresWarehouse._migrate_event_ts_to_occurred_at moves a live table over.
TIMELINE_EVENT_COLUMNS = (
    "adapter",
    "event_id",
    "source",
    "kind",
    "priority",
    "occurred_at",
    "end_ts",
    "actor",
    "title",
    "snippet",
    "context",
    "source_table",
    "source_pk",
    "metadata",
    "search_text",
    "ingest_ts",
    "seq",
    "first_seen_at",
    "updated_at",
)

# Derived search-retrieval layer (personal_data_warehouse/search_index.py):
# chunked documents behind timeline.search_hybrid(). One row per chunk; the
# anchor ties a chunk back to the timeline rows it was built from so a changed
# event replaces exactly its own chunks.
SEARCH_CHUNK_COLUMNS = (
    "chunk_id",
    "anchor",
    "adapter",
    "event_id",
    "source",
    "context",
    "occurred_at",
    "chunk_index",
    "text",
    "text_sha256",
    "char_count",
    "built_at",
)

# One embedding per distinct chunk text per model — identical text (repeated
# messages, re-chunked docs) is embedded and paid for once. The vector column
# itself (halfvec) is added conditionally when the pgvector extension is
# available, so this spec stays creatable on hosts that predate the install.
SEARCH_CHUNK_EMBEDDING_COLUMNS = (
    "text_sha256",
    "model",
    "token_count",
    "embedded_at",
)

# One row per search-index stage. The chunk builder's row ("timeline") is a
# cursor over timeline.events.seq. The embedding drain's row ("embeddings")
# carries its two persisted keysets: the (built_at, chunk_id) watermark behind
# which every chunk has been offered to the embedder, and the newest-first
# (occurred_at, chunk_id) keyset of the one-time historical backfill. Without persistence
# the drain restarted at the newest chunk on every run and re-scanned the
# whole 7 GB chunk heap each time, which evicted the search indexes from the
# page cache ten minutes after every search warmed them.
SEARCH_CHUNK_SYNC_STATE_COLUMNS = (
    "id",
    "last_seq",
    "updated_at",
    "embed_fresh_built_at",
    "embed_fresh_chunk_id",
    "embed_cursor_ts",
    "embed_cursor_id",
    "embed_backfill_status",
    # Periodic index-only anti-join proof. Cursor convergence alone cannot see
    # a row skipped by a formerly incomplete keyset.
    "embed_orphan_checked_at",
    "embed_orphan_status",
    # Weekly full proof that search_chunk_vectors is exactly chunks JOIN
    # embeddings (the triggers keep it so; this catches anything they missed).
    "embed_vectors_checked_at",
)

# One row per search stage.  Unlike generic table freshness this records the
# convergence facts that determine whether hybrid retrieval is complete.
SEARCH_HEALTH_COLUMNS = (
    "component",
    "model",
    "configured",
    "pgvector_available",
    "timeline_max_seq",
    "chunk_cursor_seq",
    "caught_up",
    "processed_rows",
    # Exact when caught_up=1 (zero); -1 means the bounded worker proved a
    # backlog exists but deliberately did not scan millions of rows to count it.
    "pending_count",
    # Shared-buffer residency of the HNSW + BM25 search indexes, sampled by
    # the benchmark asset. This intentionally does not claim to measure the
    # kernel's separate filesystem page cache.
    "resident_bytes",
    "total_bytes",
    "resident_fraction",
    "oldest_pending_at",
    "last_success_at",
    "last_run_at",
    "last_error",
    "updated_at",
)

TIMELINE_SYNC_STATE_COLUMNS = (
    "adapter",
    "backfill_cursor_event_ts",
    "backfill_cursor_event_id",
    "backfill_done",
    "backfill_rows",
    "incremental_rows",
    "watermark_ingest_ts",
    "source_newest_ingest_at",
    "source_measured_at",
    "watermark_event_id",
    "last_run_at",
    "last_error",
    "updated_at",
    # sha256 of the adapter's normalization SQL at the last sync. A changed
    # definition resets the backfill cursor so historical rows converge to the
    # new shape (the content-guarded upsert makes an unchanged row a no-op).
    "adapter_signature",
    # When the coverage reconcile last ran for this adapter. The pass is an
    # anti-join over an ingest window, so its cost is the window's size and NOT
    # the number of gaps it finds: measured 2026-08-26, slack_message took 24s
    # to sweep 48h whether it repaired 62,891 rows or none. Gating it on this
    # column keeps a sweep that must be wide from running every few minutes.
    "last_reconcile_at",
)

# Pipeline freshness snapshot (see personal_data_warehouse/pipeline_health.py).
# Facts only: measured timestamps plus the registry metadata that gives them
# meaning. Status is derived live in the marts_ops views, because "ok" computed
# at collection time would still read "ok" days after the collector died.
PIPELINE_HEALTH_COLUMNS = (
    "pipeline",
    "label",
    "kind",
    "cadence",
    "transport",
    "note",
    # Where expected_data_interval_seconds came from. A long SLA that nobody can
    # re-derive is a number that rots; this is the audit trail for it.
    "data_basis",
    "expected_data_interval_seconds",
    "expected_run_interval_seconds",
    # How far behind the newest REAL-WORLD event may fall. Usually the same as
    # the data interval, but the finance ledger dates observations by day, so
    # its event time trails its writes while working perfectly. Zero means no
    # data table declares an event column at all — unmonitored, not late.
    "expected_event_interval_seconds",
    # 1 when data and event freshness are informational only: a usage-driven
    # source (pi, an occasional coding CLI) reads data_status 'quiet' past its
    # interval and its run heartbeat alone colours status. Stored inverted
    # (0 = escalates) so the integer default 0 is the alarming one.
    "freshness_informational",
    # Newest payload write, newest real-world event, and newest run heartbeat.
    "last_write_at",
    "newest_event_at",
    "last_run_at",
    # Data tables that actually yielded an event timestamp. Zero alongside a
    # nonzero expectation means the columns exist but were too expensive to
    # probe: unmeasured, which is not the same claim as "nothing ever arrived".
    "event_tables_probed",
    "row_estimate",
    "byte_size",
    "table_count",
    "tables_probed",
    "tables_skipped",
    # Rolled up from the pipeline's declared sync-state table, when it has one.
    "state_table",
    "state_rows",
    "state_error_rows",
    "state_attention_rows",
    "last_error",
    "last_error_at",
    "collected_at",
    # C11: the catalog id of the marts_ops view that compares this source with
    # the source itself, its worst status at collection, or (for a source with
    # no such comparison can exist) the stated reason why.
    "sla_detector",
    "sla_detector_status",
    "sla_detector_reason",
    "sla_exemption",
    # 1 when data and event age past the interval read 'quiet' only while the
    # source's own detector (sla_detector_status) agrees and the run is current:
    # a contact book nobody edited, as opposed to one whose sync broke.
    "freshness_quiet_when_upstream_agrees",
)

PIPELINE_TABLE_FRESHNESS_COLUMNS = (
    "table_id",
    "pipeline",
    "role",
    "layer",
    "table_schema",
    "table_name",
    "written_at_column",
    "event_at_column",
    "last_write_at",
    "newest_event_at",
    "row_estimate",
    "byte_size",
    # Why a timestamp is missing is as important as the timestamp: an unprobed
    # 50 GB heap and a genuinely empty table look identical otherwise.
    "probe_status",
    "probe_detail",
    "probe_ms",
    "note",
    "collected_at",
)

# Mart (view) health — level 2 of the health contract. A view has no stamped
# column to take a max() of and no relpages to bound a probe with, so it is
# measured on the three things that ARE cheap and true about it: how fresh the
# stalest relation it reads is, whether it currently returns a row, and whether
# its definition changed. See personal_data_warehouse/pipeline_health.py.
MART_VIEW_HEALTH_COLUMNS = (
    "view_id",
    "domain",
    "view_schema",
    "view_name",
    # Base tables this view reads, resolved transitively from pg_depend at
    # collection time rather than from a hand-written map, and the pipelines
    # they belong to — which is what actually gets judged.
    "input_tables",
    "input_pipelines",
    "input_count",
    # The input PIPELINE furthest past its own SLA, with the interval it was
    # judged against so the verdict can be re-derived live. Per pipeline rather
    # than per table on purpose: a pipeline's freshness is already a max() over
    # its data tables, so judging one quiet table against the whole pipeline's
    # interval invents staleness (measured: four marts read 'stale' off a
    # perfectly healthy finance ledger).
    "stalest_pipeline",
    "stalest_pipeline_at",
    "stalest_pipeline_expected_seconds",
    "inputs_unmeasured",
    "has_rows",
    "definition_sha256",
    # When THIS definition hash was first observed: a silent redefinition that
    # drops a source table changes nothing measurable about the rows.
    "first_seen_at",
    "probe_status",
    "probe_detail",
    "probe_ms",
    "note",
    "collected_at",
)

# Collation drift and index integrity (personal_data_warehouse/collation_health.py).
# One row per checked object across three scopes: the database's own collation,
# the named collations an index actually depends on, and the unique indexes the
# corroborating divergence probe could afford.
#: One row per pgBackRest stanza, written by the backup loop INSIDE the Postgres
#: container -- the only process that can see both pgBackRest and the warehouse.
#: The Dagster collector runs elsewhere and cannot shell out to pgbackrest, which
#: is precisely why backups appeared in no health surface at all: on 2026-08-26
#: production reported `status: error (no valid backups)` and had for a day,
#: while WAL archiving kept working, every pipeline read green, and the loop
#: logged "backup failed" to stdout every six hours where nothing escalated it.
# The weekly search benchmark, one row per retrieval mode: serial latency
# over fixed probe queries and labeled quality (MRR, hit@k) through the app's
# own search tool. mrr is stored x1000 as a bigint; the marts view divides.
#
# The four host columns are the C6 half of the row: whether the machine was
# saturated WHILE the latency probes ran. Measured 2026-08-28 during three
# concurrent hybrid searches on mew-coolify: CPU 42% idle / 38% iowait, PSI
# io full avg10 20%, the semantic ANN leg ~100% shared-buffer-read wait --
# I/O-bound, not CPU-bound -- and nothing recorded that beside the latency
# number. Sampled from /proc/pressure/{io,cpu}, /proc/loadavg and
# os.cpu_count() at the start and end of the probes; the worse sample is
# stored. -1 means the file was unreadable (no PSI on this kernel, or not
# Linux) and the note says so; the view reads it as `unmeasured`.
SEARCH_BENCHMARK_RUN_COLUMNS = (
    "mode",
    "probe_queries",
    "latency_p50_ms",
    "latency_p90_ms",
    "latency_max_ms",
    "labeled_cases",
    "found",
    "hit_at_1",
    "hit_at_5",
    "hit_at_10",
    "mrr_milli",
    "errors",
    "note",
    "attention_priorities_json",
    "attention_probe_queries",
    "attention_latency_p50_ms",
    "attention_latency_p90_ms",
    "attention_latency_max_ms",
    "attention_labeled_cases",
    "attention_comparable_cases",
    "attention_found",
    "attention_hit_at_1",
    "attention_hit_at_5",
    "attention_hit_at_10",
    "attention_mrr_milli",
    "attention_errors",
    "attention_recall_lost",
    "attention_recall_gained",
    "attention_recall_retained",
    "all_relevant_lower_tier",
    "io_pressure_full_avg10",
    "cpu_pressure_some_avg10",
    "load_1m",
    "cpu_count",
    "collected_at",
)

# Append-only copy of every weekly measurement. ``search_benchmark_runs`` is
# the current health snapshot keyed by mode; the history table uses the same
# row contract but keys by (mode, collected_at), so regressions remain
# inspectable instead of disappearing on the next run.
SEARCH_BENCHMARK_HISTORY_COLUMNS = SEARCH_BENCHMARK_RUN_COLUMNS

# The benchmark's labels, kept in the warehouse (private: they are Zach's own
# queries and timeline refs) so losing a gitignored directory can no longer
# make retrieval quality unmeasurable. Loaded with `search_benchmark
# publish-labels`, exported with `pull-labels`.
SEARCH_BENCHMARK_LABEL_COLUMNS = (
    "query",
    "stratum",
    "verdict",
    "truth_refs_json",
    "truth_predicate_json",
    "sources_json",
    "since",
    "note",
    "updated_at",
    "sync_version",
)

# Contract C2: private label manifest and the latest aggregate measurement.
PRIORITY_BENCHMARK_LABEL_COLUMNS = (
    "label_set",
    "payload_json",
    "label_sha256",
    "updated_at",
    "sync_version",
)
PRIORITY_BENCHMARK_RESULT_COLUMNS = (
    "label_set",
    "results_json",
    "label_sha256",
    "collected_at",
    "sync_version",
)

# The answer benchmark (answer_benchmark.py), a measurement. The questions and
# the agent's answers are Zach's private data and live in private.*; the ops
# row is one run's counts and percentiles, with no question text, and is
# append-only (keyed by run_id) so marts_ops.answer_benchmark can show a trend.
# Published with `answer_benchmark publish`, exported with `pull`.
ANSWER_BENCHMARK_QUESTION_COLUMNS = (
    "question_id",
    "question",
    "original_question",
    "gold_answer",
    "key_facts_json",
    "gold_refs_json",
    "gold_predicate_json",
    "gold_source",
    "category",
    "as_of",
    "origin_source",
    "origin_session",
    "origin_asked_at",
    "checked_evidence",
    "leak_markers_json",
    "exclude_refs_json",
    "verification_note",
    "is_active",
    "updated_at",
    "sync_version",
)

ANSWER_BENCHMARK_RESULT_COLUMNS = (
    "run_id",
    "question_id",
    "agent_run_id",
    "provider",
    "model",
    "prompt_version",
    "status",
    "error",
    "answer_text",
    "cited_refs_json",
    "facts_matched",
    "facts_total",
    "correct",
    "source_correct",
    "contaminated",
    "contamination_reason",
    "pdw_calls",
    "invented_calls",
    "sql_errors",
    "proxy_drops",
    "exclusion_counts_json",
    "elapsed_ms",
    "tool_trace_json",
    "started_at",
    "completed_at",
    "sync_version",
)

ANSWER_BENCHMARK_RUN_COLUMNS = (
    "run_id",
    "provider",
    "model",
    "prompt_version",
    "questions",
    "answered",
    "correct",
    "source_correct",
    "contaminated",
    "errors",
    "invented_calls",
    "sql_errors",
    "proxy_drops",
    "runs_with_proxy_drops",
    "elapsed_p50_ms",
    "elapsed_p90_ms",
    "pdw_calls_p50",
    "under_call_target",
    "note",
    "started_at",
    "collected_at",
)

# One row per agent source (plus 'all') measuring how agents use PDW over a
# trailing window, from their own transcripts: what their first PDW call was,
# how often searches completed with an effective priority scope, which scope
# they chose, and how much SQL bypassed the timeline. Contract C3, as a number
# that is re-taken daily.
AGENT_USAGE_COLUMNS = (
    "source",
    "window_days",
    "sessions",
    "pdw_sessions",
    # PDW sessions a schedule started; left out of the first_* counts.
    "scheduled_sessions",
    # Graded sessions whose first question (after any schema/columns read) was
    # aggregate SQL off the timeline: start-here sends a count or a GROUP BY to
    # SQL first, so they leave search_first_rate's denominator.
    "aggregate_first",
    "first_search",
    "first_schema",
    "first_sql",
    "first_invented",
    # Why a graded session outside aggregate_first did not search first.
    "no_search_schema_then_timeline",
    "no_search_schema_only",
    "no_search_pdw_state",
    "no_search_other_sql",
    "no_search_other_read",
    "no_search_invented",
    "search_calls",
    "search_with_priority",
    "search_attention_only",
    "search_including_lower_tiers",
    "search_noop_priority",
    "search_invalid_or_failed_priority",
    "bulk_hints_shown",
    "bulk_hint_scoped_retries",
    "bulk_hint_improved_retries",
    "sql_calls",
    "sql_base_only",
    "sql_error_sessions",
    # Sessions given rows for a statement the server corrected, and told so.
    "sql_corrected_sessions",
    "sql_timeouts",
    "invented_calls",
    "admin_calls",
    # Questions to other systems through PDW's MCP proxy; excluded from the
    # C3 rates like admin_calls, because they are not questions to PDW.
    "connection_calls",
    "newest_session_at",
    "collected_at",
)

# The same grading by the UTC day each session first read PDW, kept past the
# window so a change can be read day by day.
AGENT_USAGE_DAILY_COLUMNS = (
    "day",
    "source",
    "pdw_sessions",
    "scheduled_sessions",
    "aggregate_first",
    "first_search",
    "first_schema",
    "first_sql",
    "first_invented",
    # Why a graded session outside aggregate_first did not search first.
    "no_search_schema_then_timeline",
    "no_search_schema_only",
    "no_search_pdw_state",
    "no_search_other_sql",
    "no_search_other_read",
    "no_search_invented",
    "sql_calls",
    "sql_error_sessions",
    "sql_corrected_sessions",
    "sql_timeouts",
    "invented_calls",
    "collected_at",
)

# One row per (ISO week, failure shape): the failed PDW calls agents made that
# week, grouped by what went wrong -- a SQLSTATE plus its normalized message
# (and the relations read, for a missing column or a timeout), or a pdw
# subcommand the CLI does not have. A measurement: the aim is that each week's
# top three are fixed in the guide or the CLI before the next week.
AGENT_FAILURE_SHAPE_COLUMNS = (
    "week_start",
    "shape",
    "kind",
    "sqlstate",
    "sessions",
    "failed_calls",
    "sources",
    "example",
    "first_failed_at",
    "last_failed_at",
    "collected_at",
)

# One screenshot-vs-self audit run, per channel (screen_self_audit.py). Facts
# only: marts_ops.screen_self_audit derives the rates and the verdict.
SCREEN_SELF_AUDIT_COLUMNS = (
    "measured_at",
    "channel",
    "adapters",
    "window_start_at",
    "window_end_at",
    "sent_frames",
    "sent_frames_matched",
    "draft_frames",
    "draft_frames_matched",
    "self_events",
    "self_events_with_screen",
    "recall_window_days",
    "recall_sent_frames",
    "recall_sent_frames_matched",
    # The agent_email channel (agent_email_audit.py): zero on the others.
    "delivered_emails",
    "delivered_emails_in_self",
    "delivered_emails_duplicated",
    "self_emails_unverified",
    "collected_at",
)

# One row per (source, priority tier) over the last seven days of
# timeline.events, taken by the pipeline_health collector. Contract C2 says
# every row is classified into one of five tiers; this is the surface that
# shows the classification actually happening, per source, so a tier that
# silently swallows a source (or an `unclassified` row) is a red row rather
# than a search that comes back full of newsletters.
TIMELINE_PRIORITY_MIX_COLUMNS = (
    "source",
    "priority",
    "events_7d",
    "events_1d",
    "newest_event_at",
    "collected_at",
)

# What a source itself says is its newest item, recorded by the collector that
# talks to it (C11): Gmail's newest message, a calendar's last modification,
# Drive's newest modified file, the WhatsApp linked device's newest message,
# the Mac's own chat.db. One row per (pipeline, scope), upserted on every look.
# marts_ops.source_upstream_health compares it with what landed in base_*.
SOURCE_UPSTREAM_OBSERVATION_COLUMNS = (
    "pipeline",
    "scope",
    "upstream_newest_at",
    "upstream_newest_id",
    "detail",
    # What part of the source could not be read at that look and what it needs
    # (a browser folder macOS refuses). Empty when all of it was read.
    "read_error",
    "observed_at",
    # The oldest upstream item PDW has not caught up with, carried by the
    # pipeline_health collector until PDW passes it (epoch when none). Writers
    # never set it: without it a busy source reads ok through a days-long
    # stall, because every look names a fresher newest item.
    "pending_since",
    "updated_at",
    "sync_version",
)

# The weekly comparison of base_gmail, base_google_calendar and base_google_drive
# with everything Google lists (google_reconciliation.py): counts and dates, no
# ids. One row per (run, source, account, calendar). The counts, gaps and dates
# are NULL when the listing was not complete, so they cannot read as a total.
GOOGLE_RECONCILIATION_COLUMNS = (
    "run_started_at",
    "source",
    "account",
    # Empty for mail and Drive, and for a calendar list that could not be read.
    "calendar_id",
    "started_at",
    "finished_at",
    "listing_complete",
    "incomplete_reason",
    "pages_read",
    "google_items_read",
    "google_count",
    "pdw_count",
    "missing_in_pdw",
    "missing_at_google",
    "missing_at_google_unchecked",
    "added_in_flight",
    "removed_in_flight",
    "google_cancelled",
    "pdw_cancelled",
    "pdw_expanded_left_out",
    "pdw_cancelled_series_copies",
    "google_oldest_at",
    "pdw_oldest_at",
    # JSON objects of counts by a fixed list of words: why each item of
    # missing_at_google is a gap, and the differences proven harmless.
    "gap_reasons_json",
    "explained_json",
)

# One row per (pipeline, device) from the machines that push data through the
# app's /ingest/* endpoints: the run's own verdict, posted by the upload
# wrapper after the uploader exits. It is the only in-warehouse heartbeat a
# laptop uploader has; without it a run that fires every five minutes and
# fails every time is indistinguishable from a quiet source.
UPLOADER_HEARTBEAT_COLUMNS = (
    "newest_finished_at",
    "pipeline",
    "device",
    "ran_at",
    "status",
    "error",
    "exit_code",
    "duration_seconds",
    # The (pipeline, device) failure streak the app computes on every post:
    # consecutive non-zero exits and when the streak began (epoch when ok).
    # Six in a row sends one push (app/internal/server/heartbeat_ingest.go).
    "consecutive_failures",
    "failing_since",
    "updated_at",
    "sync_version",
)

# 30-day check-in history for uploader heartbeats, appended by the app on every
# heartbeat post (app/internal/server/heartbeat_ingest.go) and pruned past 30d.
UPLOADER_HEARTBEAT_HISTORY_COLUMNS = (
    "pipeline",
    "device",
    "ran_at",
    "status",
    "error",
    "exit_code",
    "duration_seconds",
    "recorded_at",
    "sync_version",
)

# One row per search the app answered (app/internal/server/search_timings.go),
# written in the background after the response: how long it took, which
# phase was slowest, and host pressure: as the search ended when it took over
# two seconds, otherwise as the writer took the row. C6's
# per-request evidence. Never the query text, the priority or source values, or
# the error text -- only whether a scope was given. `client` is the
# authenticated client label (pdw, web, search-benchmark), never a token.
# Keyword and exact searches time one leg each and store -1 for the rest.
# Unreadable pressure gauges are -1 because 0 reads as an idle host.
# Pruned after 30 days.
SEARCH_REQUEST_TIMING_COLUMNS = (
    "occurred_at",
    "request_id",
    "surface",
    "client",
    "mode",
    "status",
    "has_priorities",
    "has_sources",
    "result_rows",
    "duration_ms",
    "embed_ms",
    "lexical_ms",
    "exact_ms",
    "semantic_ms",
    "fuse_ms",
    "slowest_leg",
    "io_pressure_full_avg10",
    "cpu_pressure_some_avg10",
    "load_1m",
    "cpu_count",
    # The legs the fused answer went without: "exact" when the literal leg was
    # cut after the others answered, or a leg that hit the statement timeout.
    "degraded_legs",
    # Postgres SQLSTATE when status = 'error' (for example '53300' for
    # too_many_connections or '57014' for query_canceled); '' on ok or non-PG errors.
    "error_sqlstate",
    # On a hybrid search over two seconds, what its ranked (lexical) leg read
    # from outside Postgres's cache, in 8 kB blocks, and its processes' summed
    # wait for it, which can exceed lexical_ms. The wait is rounded down to whole
    # milliseconds: 0 beside blocks is a measured wait under 1 ms, not proof the
    # OS had them cached. Unmeasured or ambiguous values are -1, including both
    # fields for every script search (pdw run).
    # See app/internal/query/search_ranked_reads.go.
    "lexical_blocks_read",
    "lexical_read_wait_ms",
)

# The search-timing writer's own heartbeat: ONE upserted row, refreshed every
# ten minutes whether or not anyone searched, so a writer that cannot write
# (status 'error') or has stopped (ticked_at goes stale) is visible on
# /pipelines instead of reading like a quiet night. 'dropped' means the queue
# overflowed and some timings were lost. One row, not one per container: a
# container replaced by a deploy would otherwise leave its last verdict behind
# forever.
SEARCH_REQUEST_TIMING_STATE_COLUMNS = (
    "writer",
    "ticked_at",
    "last_write_at",
    "status",
    "error",
    "written_since_tick",
    "dropped_since_tick",
    "updated_at",
)

PGBACKREST_HEALTH_COLUMNS = (
    "stanza",
    # pgBackRest's own words, from `info --output=json`: "ok", "error", or the
    # message it prints when the repository holds no valid backup.
    "repo_status",
    "repo_message",
    # Newest backup of each type. Absent is the epoch sentinel, per the
    # warehouse-wide convention, and the marts view translates it back to NULL.
    "last_full_at",
    "last_diff_at",
    "last_incr_at",
    "last_backup_label",
    "last_backup_type",
    "backup_count",
    "repo_bytes",
    # WAL continuity: archiving can be healthy while no base backup exists, and
    # reporting only one of them is how this stayed invisible.
    "wal_min",
    "wal_max",
    # The archive backlog: unarchived .ready segments. pg_stat_archiver cannot
    # express this -- archived_count and failed_count both climbed normally
    # through the 2026-08-26 incident while the queue reached 5,910 segments,
    # because WAL was shipping, just slower than it was produced.
    "wal_ready_count",
    "archived_count",
    "failed_count",
    "last_archived_at",
    # The loop's own attempt, which is NOT the same question as whether a valid
    # backup exists: a failing loop with an old good backup and a succeeding
    # loop with none are different emergencies.
    "last_attempt_at",
    "last_attempt_type",
    "last_attempt_ok",
    "last_error",
    "collected_at",
    # The restore drill. A backup nobody has restored is a hypothesis, and
    # until 2026-08-28 the only evidence a restore had ever worked was a
    # commit message. Written by `personal_data_warehouse.pgbackrest_restore_drill`
    # after a restore into a throwaway cluster has been counted, never by the
    # backup loop (which must not overwrite it).
    "last_restore_verified_at",
    "last_restore_label",
    "last_restore_rows",
    "last_restore_note",
    # Retention, apart from the backup. The loop runs `expire` as its own
    # command since 2026-10-01: a failed expire leaves every backup valid but
    # stops the repository shrinking, and on the SFTP Recycle Bin it failed on
    # every run for a month while this row read ok (2.3 TiB, ~8 days of history
    # behind a 4-full policy). The epoch means no expire has been recorded.
    "last_expire_at",
    "last_expire_ok",
    "last_expire_error",
    # Page integrity of the backups themselves. pgBackRest verifies checksums
    # as it copies and marks a backup that met a corrupt page `"error": true`
    # -- and still exits 0. From 2026-10-01 every backup carried the flag
    # while this row read ok. The clean label/time name the newest retained
    # backup WITHOUT the flag: the restore point that does not restore the
    # corruption. '' / the epoch mean "not reported" (a loop that predates
    # these columns) or, beside last_backup_error = 1, "none is clean".
    "last_backup_error",
    "error_backup_count",
    "last_clean_backup_label",
    "last_clean_backup_at",
)


COLLATION_HEALTH_COLUMNS = (
    "object_id",
    "scope",
    "object_name",
    "provider",
    # '' when pg_database.datcollversion / pg_collation.collversion is NULL —
    # which IS the finding here, not a neutral state.
    "recorded_version",
    "actual_version",
    "dependent_indexes",
    "finding",
    "detail",
    # Index-scope columns.
    "table_name",
    "is_unique",
    "is_partial",
    # The partial predicate. Ignoring it made a clean index report 53,035
    # phantom excess rows, so it is stored as evidence of what was counted.
    "predicate",
    "key_columns",
    "heap_rows",
    "distinct_keys",
    "excess_rows",
    "probe_ms",
    # Rigorous, bounded-rotation btree structural verification. This is separate from the
    # duplicate-key corroboration above: amcheck sees mis-ordering even when it
    # has not produced duplicates, including indexes whose heaps are too large
    # for the count(DISTINCT) probe.
    "amcheck_status",
    "amcheck_detail",
    "amcheck_ms",
    "amcheck_at",
    "collected_at",
)

GOOGLE_DRIVE_SYNC_STATE_COLUMNS = (
    "account",
    "start_page_token",
    "last_page_token",
    "drive_id",
    "last_sync_type",
    "status",
    "error",
    "full_crawled_at",
    "files_seen",
    "updated_at",
    "sync_version",
)


@dataclass(frozen=True)
class SyncState:
    account: str
    last_history_id: int
    last_sync_type: str
    status: str
    error: str
    updated_at: datetime


@dataclass(frozen=True)
class GoogleDriveSyncState:
    account: str
    start_page_token: str
    last_page_token: str
    drive_id: str
    last_sync_type: str
    status: str
    error: str
    full_crawled_at: datetime
    files_seen: int


# receipts: one agent research result per recent ledger transaction.
#
# Search, source validation, extraction, and matching happen in one operation.
# Negative results are durable and retryable; trusted positive results carry
# the consolidated receipt facts in the same row. There is deliberately no
# archive-wide artifact triage or separate receipt-to-transaction link table.
RECEIPT_TRANSACTION_RECEIPT_COLUMNS = (
    "transaction_id",
    "record_id",
    "decision",
    "reasoning",
    "sources_searched_json",
    "primary_source",
    "primary_native_id",
    "evidence_json",
    "occurred_at",
    "purchased_at",
    "merchant_name",
    "merchant_location",
    "currency",
    "total",
    "subtotal",
    "tax",
    "tip",
    "amount_charged",
    "card_last4",
    "order_id",
    "line_items_json",
    "summary",
    "record_confidence",
    "match_confidence",
    "match_reason",
    "attempt_count",
    "last_attempt_at",
    "settled",
    "raw_result_json",
    "ai_provider",
    "ai_model",
    "ai_prompt_version",
    "ai_elapsed_ms",
    "ai_processed_at",
    "agent_run_id",
    "created_at",
    "updated_at",
    "sync_version",
)


# --- Hacker News ----------------------------------------------------------
#
# `account` is the HN username (not an email): every relation here is
# about what THAT user did, and the timeline's self/direct tiers are decided
# by comparing an item's author to it.
# --------------------------------------------------------------------------
# Resideo thermostat. `has_outdoor_reading` exists because 0 is a real outdoor
# temperature here, so the warehouse's absent-is-zero default cannot say "none".
# `indoor_humidity` = 0 means not reported: a T5 has no humidity sensor.
_RESIDEO_STATE_COLUMNS = (
    "is_online",
    "indoor_temperature",
    "outdoor_temperature",
    "has_outdoor_reading",
    "indoor_humidity",
    "heat_setpoint",
    "cool_setpoint",
    "system_mode",
    "operation_mode",
    "fan_mode",
    "setpoint_status",
    "temperature_units",
)

RESIDEO_THERMOSTAT_COLUMNS = (
    "account",
    "device_id",
    "name",
    "location_name",
    "device_type",
    *_RESIDEO_STATE_COLUMNS,
    "min_heat_setpoint",
    "max_heat_setpoint",
    "min_cool_setpoint",
    "max_cool_setpoint",
    "schedule_enabled",
    "last_polled_at",
    "raw_json",
    "synced_at",
)

#: One row per change, not per poll (resideo_sync.py).
RESIDEO_THERMOSTAT_READING_COLUMNS = (
    "account",
    "device_id",
    "observed_at",
    "name",
    *_RESIDEO_STATE_COLUMNS,
    "state_sha256",
    "raw_json",
    "synced_at",
)

RESIDEO_SYNC_STATE_COLUMNS = (
    "account",
    "status",
    "error",
    "last_success_at",
    "devices_seen",
    "readings_written",
    "updated_at",
)

RESIDEO_OAUTH_TOKEN_COLUMNS = (
    "account",
    "token_json",
    "updated_at",
)

# --------------------------------------------------------------------------
# comma.ai (comma_sync.py). `account` is the comma user id the token names.
# `has_gps` / `has_location` exist because 0,0 is a real coordinate: the
# warehouse's absent-is-zero default cannot say "no fix".
COMMA_DEVICE_COLUMNS = (
    "account",
    "dongle_id",
    "alias",
    "device_type",
    "serial",
    "openpilot_version",
    "is_owner",
    "is_paired",
    "prime",
    "last_athena_ping_at",
    "has_location",
    "location_lat",
    "location_lng",
    "location_at",
    # comma's own lifetime and trailing-week totals, which outlive the routes it keeps.
    "total_distance_miles",
    "total_minutes",
    "total_routes",
    "week_distance_miles",
    "week_minutes",
    "week_routes",
    "last_polled_at",
    "raw_json",
    "synced_at",
)

#: Without a device's location, the upsert leaves the last known one in place.
COMMA_DEVICE_COLUMNS_WITHOUT_LOCATION = tuple(
    column
    for column in COMMA_DEVICE_COLUMNS
    if column not in ("has_location", "location_lat", "location_lng", "location_at")
)

#: One row per drive (comma's "route"), kept after comma ages it out.
COMMA_ROUTE_COLUMNS = (
    "account",
    "dongle_id",
    "route_name",
    "start_at",
    "end_at",
    "distance_miles",
    "has_gps",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "car_make",
    "car_platform",
    "vin",
    "openpilot_version",
    "git_remote",
    "git_branch",
    "git_commit",
    "segment_count",
    "is_preserved",
    "is_public",
    "raw_json",
    "synced_at",
)

#: One row per segment (a minute of driving) whose GPS track has been read,
#: even an empty one, so a segment without a fix is not fetched on every poll.
COMMA_ROUTE_SEGMENT_COLUMNS = (
    "account",
    "dongle_id",
    "route_name",
    "segment_number",
    "point_count",
    # Miles driven within the segment, from comma's coords.json.
    "distance_miles",
    "synced_at",
)

#: The drive's GPS track at 1 Hz, from comma's per-segment coords.json.
COMMA_ROUTE_POINT_COLUMNS = (
    "account",
    "dongle_id",
    "route_name",
    "segment_number",
    # Seconds since the drive started (comma's `t`).
    "offset_seconds",
    "recorded_at",
    "latitude",
    "longitude",
    "speed_mps",
    # Miles so far within this segment; it restarts at 0 every segment.
    "segment_distance_miles",
    "synced_at",
)

COMMA_SYNC_STATE_COLUMNS = (
    "account",
    "status",
    "error",
    "last_success_at",
    "token_expires_at",
    "devices_seen",
    "routes_seen",
    "routes_written",
    "updated_at",
)

HACKER_NEWS_ITEM_COLUMNS = (
    "account",
    # HN's numeric id, stored as text like every other provider id here.
    "item_id",
    # story / comment / job / poll / pollopt, as the API reports it.
    "item_type",
    "author",
    "posted_at",
    "title",
    "url",
    # The body exactly as the API returns it (HTML fragments and entities).
    "text",
    # The same body decoded to plain text at ingest, for search and snippets.
    "body_text",
    "parent_id",
    # The story this item ultimately hangs from (itself for a story). Keys the
    # timeline's context stream, so the whole discussion is one conversation.
    "root_story_id",
    "score",
    "descendants",
    "is_dead",
    "is_deleted",
    # The API's `kids` list, kept so the walk can find children it has not
    # fetched yet without a second request for the parent.
    "kids_json",
    "raw_json",
    # When this row's fields were last read from the API (a refresh re-stamps
    # it); first_seen_at is the first time.
    "fetched_at",
    "first_seen_at",
    "synced_at",
    "sync_version",
)

#: Why an item is in the archive. One row per (item, relation); `removed_at`
#: is the epoch while the relation is live (an upvote can be taken back, a
#: favorite removed) and the full list walk stamps it when the item is gone.
HACKER_NEWS_USER_ITEM_COLUMNS = (
    "account",
    "item_id",
    # submitted / favorited / upvoted / hidden
    "relation",
    "discovered_at",
    "removed_at",
    "synced_at",
    "sync_version",
)

HACKER_NEWS_PROFILE_COLUMNS = (
    "account",
    "user_id",
    "karma",
    "about",
    "submitted_count",
    "created_at",
    "raw_json",
    "synced_at",
    "sync_version",
)

#: Per-list run state: one row per (account, list_name). `list_name` is one
#: of the HTML lists (submitted is read from the API instead), the item
#: walk, or the refresh pass, so a dead cookie on the private lists reads
#: `action_required` on its own rows while the public work keeps its `ok`.
HACKER_NEWS_SYNC_STATE_COLUMNS = (
    "account",
    "list_name",
    "status",
    "error",
    "last_success_at",
    # When the list was last walked to its end (removals are only detectable
    # by a full walk, so this is what bounds how stale a removal can be).
    "full_walk_completed_at",
    "pages_seen",
    "items_seen",
    # Fingerprint of the exact session rejected with a login page, so the
    # sensor sits out only while that same dead credential is installed.
    "credential_sha256",
    "updated_at",
    "sync_version",
)

#: The news.ycombinator.com `user` cookie, published by
#: ``pdw hn publish-session``. PK (account, session_key) is load-bearing:
#: the app upserts this same table (app/internal/hackernewssession/store.go).
HACKER_NEWS_SESSION_COLUMNS = (
    "account",
    "session_key",
    "session_token",
    "source_browser",
    "token_sha256",
    "published_at",
    "updated_at",
    "sync_version",
    "expired_at",
    "expired_token_sha256",
    "status",
    "error",
)


# --- GitHub ------------------------------------------------------------------
# `account` is the GitHub LOGIN the source follows (it keys every row and is
# what the timeline compares an author to). Every id is GitHub's own, stored
# as text like every other provider id here.

#: One row per commit the account authored, as GitHub's commit search reports
#: it. The same commit can live in a fork under another repo, so the key is
#: (repo, sha).
GITHUB_COMMIT_COLUMNS = (
    "account",
    "repo",
    "sha",
    "author_login",
    "author_name",
    "author_email",
    "committer_login",
    "authored_at",
    "committed_at",
    "message",
    "html_url",
    "is_private",
    "raw_json",
    "synced_at",
    "sync_version",
)

#: Issues AND pull requests (GitHub models a PR as an issue) the account is
#: involved in: opened, commented on, was mentioned in, assigned or reviewed.
#: The thread_* columns are the comment walk's own state: a thread is re-read
#: when the issue's updated_at moves past thread_updated_at.
GITHUB_ISSUE_COLUMNS = (
    "account",
    "issue_id",
    "repo",
    "issue_number",
    "is_pull_request",
    "title",
    "body",
    # open / closed, as the API reports it; merged_at says a PR was merged.
    "issue_state",
    "state_reason",
    "author_login",
    # User / Bot / Organization, from the API's user.type.
    "author_type",
    "assignee_logins",
    "label_names",
    "comments_count",
    "created_at",
    "updated_at",
    "closed_at",
    "merged_at",
    "html_url",
    "raw_json",
    "thread_synced_at",
    "thread_updated_at",
    # ok / not_found / error from the last comment walk.
    "thread_status",
    "synced_at",
    "sync_version",
)

#: Every comment in an archived thread, whoever wrote it: issue/PR
#: conversation comments, PR reviews and PR review (inline) comments. The
#: three are separate id spaces on GitHub, so the kind is part of the key.
GITHUB_COMMENT_COLUMNS = (
    "account",
    # issue_comment / review / review_comment
    "comment_kind",
    "comment_id",
    "repo",
    "issue_number",
    "issue_id",
    "author_login",
    "author_type",
    "body",
    # A review's APPROVED / CHANGES_REQUESTED / COMMENTED / DISMISSED.
    "review_state",
    # A review comment's file path and the comment it answers.
    "path",
    "in_reply_to_id",
    "created_at",
    "updated_at",
    "html_url",
    "raw_json",
    "synced_at",
    "sync_version",
)

#: The account's public (and, with its own token, private) activity feed from
#: /users/<login>/events. GitHub keeps only 90 days / 300 events there, so this
#: is the fast path for acts that have no search API: stars, forks, releases,
#: repositories created.
GITHUB_EVENT_COLUMNS = (
    "account",
    "event_id",
    "event_type",
    "repo",
    "actor_login",
    "created_at",
    "is_public",
    "payload_json",
    "synced_at",
    "sync_version",
)

#: One row per (account, stream). A stream is one search (or the events feed,
#: or the thread walk) under one credential scope, so adding a token that can
#: see private repositories starts that scope's backfill from scratch while
#: the public one keeps its place.
GITHUB_SYNC_STATE_COLUMNS = (
    "account",
    "stream",
    "credential_scope",
    "status",
    "error",
    "last_success_at",
    # Backfill walks newest to oldest: everything before the cursor is still
    # to walk. completed_at is when the last walk passed the floor; a repeat
    # walk leaves it alone until it has done the same. started_at is when the
    # walk the cursor belongs to began.
    "backfill_cursor_at",
    "backfill_span_seconds",
    "backfill_started_at",
    "backfill_completed_at",
    # Reads already spent on the window under the cursor: a run may end first.
    "backfill_window_reads",
    # Which SearchStream.walk_version this walk is; an older one starts again.
    "backfill_version",
    # Windows the last finished walk left holding fewer rows than GitHub
    # counted (or whose search kept timing out), and how many rows short they
    # were; then the same for the walk under way, which replaces them at its end.
    "backfill_short_windows",
    "backfill_missing_items",
    "backfill_walk_short_windows",
    "backfill_walk_missing_items",
    # One-second windows over GitHub's search cap, compared by the rows PDW
    # holds instead of the rows one search returned: last finished walk, then
    # the walk under way.
    "backfill_held_windows",
    "backfill_walk_held_windows",
    "incremental_watermark_at",
    # Runs in a row whose search for new items came back short, holding the
    # watermark, and how many rows short the last one was.
    "incremental_short_reads",
    "incremental_missing_items",
    "items_seen",
    "updated_at",
    "sync_version",
)


# --- Intelligence bots ------------------------------------------------------
#
# Metadata, execution turns, chat messages and fallback/container transcripts
# synced incrementally from Intelligence's read-only /api/sql endpoint.
INTELLIGENCE_BOT_COLUMNS = (
    "account",
    "bot_id",
    "slug",
    "name",
    "role",
    "is_primary",
    "template",
    "status",
    "runtime",
    "host",
    "repo",
    "repo_url",
    "provider",
    "model",
    "thinking",
    "bg_provider",
    "bg_model",
    "bg_thinking",
    "notify_policy",
    # 1 when a Channels topic may wake it (0/1).
    "comms_wakes_enabled",
    "created_by",
    "created_at",
    "updated_at",
    "deleted_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

#: Each burst dev box's lifecycle, as Intelligence records it: the evidence
#: marts_ops.source_upstream_health needs to tell a wiped box from a silent one.
INTELLIGENCE_DEVBOX_COLUMNS = (
    "account",
    "host_name",
    "devbox_id",
    "state",
    "delete_reason",
    "wipe_method",
    "created_at",
    "ready_at",
    "last_active_at",
    "final_upload_started_at",
    "wiping_started_at",
    "wipe_verified_at",
    "deleted_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

#: Each host's lifecycle and first use of each agent, as Intelligence records it:
#: the evidence marts_ops.source_upstream_health needs to expect a first report.
INTELLIGENCE_HOST_COLUMNS = (
    "account", "host_name", "lifecycle", "intermittent", "last_seen_at", "archived_at", "retired_at",
    "removed_at", "offline_observed_at",
    "first_claude_at", "claude_available_at", "claude_grace_at", "claude_copy_state",
    "first_codex_at", "codex_available_at", "codex_grace_at", "codex_copy_state",
    "first_antigravity_at", "antigravity_available_at", "antigravity_grace_at", "antigravity_copy_state",
    # Container sessions with no copy: {provider, run_id, session_id, started_at, finished_at, state},
    # where state is waiting, lost or unverified.
    "uncopied_sessions",
    "ingested_at", "sync_version",
)

# File identity and copy metadata only. The uploader supplies the events.
INTELLIGENCE_RUN_TRANSCRIPT_COLUMNS = (
    "account", "run_id", "host", "file_id", "provider", "session_id", "client_session",
    "size_bytes", "first_copied_at", "copied_at", "finished_at", "ingested_at", "sync_version",
)

INTELLIGENCE_BOT_TURN_COLUMNS = (
    "account",
    "turn_id",
    "bot_id",
    "thread_id",
    # The Channels topic a `comms` turn answers in; '' for any other turn.
    "topic_id",
    "kind",
    "model_class",
    "trigger_message_id",
    "routine_id",
    "status",
    "outcome",
    "replied",
    "notify_count",
    "host",
    "agent_id",
    "workspace_id",
    "runtime",
    "provider",
    "model",
    "thinking",
    "isolated_session",
    "reused_agent",
    "transcript_seq",
    "container_id",
    "summary",
    "error",
    "gate_summary",
    "created_by",
    "created_at",
    "started_at",
    "running_at",
    "finished_at",
    "settled_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

INTELLIGENCE_BOT_MESSAGE_COLUMNS = (
    "account",
    "message_id",
    "bot_id",
    "thread_id",
    "turn_id",
    "role",
    "origin_class",
    "author",
    "body",
    "created_at",
    "steered_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

# Intelligence Channels: the talk between the owner and the bots, by topic. The
# column meanings are the comments of Intelligence's `bot_comms.sql` migration.
INTELLIGENCE_COMMS_CHANNEL_COLUMNS = (
    "account",
    "channel_id",
    "slug",
    "name",
    "description",
    "created_by",
    "created_at",
    "archived_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

INTELLIGENCE_COMMS_TOPIC_COLUMNS = (
    "account",
    "topic_id",
    "channel_id",
    "title",
    # open / waiting_owner / resolved
    "status",
    "owner_bot_id",
    "decision_summary",
    "bot_turns_used",
    "max_bot_turns",
    "created_by",
    "created_at",
    "last_message_at",
    "waiting_since",
    "resolved_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

INTELLIGENCE_COMMS_MESSAGE_COLUMNS = (
    "account",
    "message_id",
    "topic_id",
    # owner / bot / system
    "sender_type",
    "sender_bot_id",
    "turn_id",
    "body",
    # bot ids asked to answer (@slug), and only told (@_slug)
    "mentions",
    "silent_mentions",
    # what it points at, as its sender gave it and so unproven
    "refs",
    "created_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

INTELLIGENCE_COMMS_REACTION_COLUMNS = (
    "account",
    "message_id",
    "actor_type",
    "actor_bot_id",
    "emoji",
    "created_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

INTELLIGENCE_COMMS_READ_COLUMNS = (
    "account",
    "topic_id",
    "reader_type",
    "reader_bot_id",
    "last_read_message_id",
    "updated_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

INTELLIGENCE_BOT_COMMS_SETTINGS_COLUMNS = (
    "account",
    "bot_comms_paused",
    "updated_by",
    "updated_at",
    "raw_json",
    "ingested_at",
    "sync_version",
)

INTELLIGENCE_SYNC_STATE_COLUMNS = (
    "account",
    "bots_updated_at",
    "turns_updated_at",
    "messages_last_id",
    "messages_repaired_at",
    "transcripts_synced_at",
    # The last run that read every Channels table. A run that could not says
    # which in `error`, with `status = 'partial'`.
    "comms_synced_at",
    "hosts_synced_at",
    "hosts_error",
    "last_sync_type",
    "status",
    "error",
    "bots_seen",
    "turns_seen",
    "messages_seen",
    "events_seen",
    "last_success_at",
    "updated_at",
    "sync_version",
)


# --- Browser history --------------------------------------------------------
#
# One row per visit from a Mac's Chrome, Brave and Safari history databases
# (every profile), shipped by `pdw ingest browser-history`. `visit_id` and
# `url_id` are the browser's own local ids. Chromium restarts them at 1
# when all history is cleared, so `visited_at` is part of the key.
BROWSER_HISTORY_VISIT_COLUMNS = (
    "account",
    "device",
    # chrome / brave / safari
    "browser",
    # Chromium's profile directory ("Default", "Profile 1"); "Default" or a
    # profile uuid for Safari.
    "profile",
    "visit_id",
    # The name the person gave the profile, where the browser records one.
    "profile_name",
    "url_id",
    # Truncated at 4,096 characters by the uploader.
    "url",
    # Lowercased host of an http(s) URL, '' otherwise.
    "host",
    "title",
    "visited_at",
    # Chromium's core page transition (link, typed, auto_bookmark,
    # auto_subframe, manual_subframe, generated, auto_toplevel, form_submit,
    # reload, keyword, keyword_generated); '' for Safari, which records none.
    "transition",
    "transition_raw",
    # 1 when this visit was a redirect hop: the browser went on to another URL.
    "is_redirect",
    # 1 when another device recorded the visit and the browser's sync
    # delivered it (Chrome sync, Safari via iCloud).
    "is_synced",
    "from_visit_id",
    "visit_duration_ms",
    # The query of a web search: Chromium's omnibox search term, else the
    # query of a known search engine's results URL.
    "search_term",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)


# --- X (Twitter) ------------------------------------------------------------
#
# Zach's own X account, read by `pdw ingest x` on the Mac whose Chrome is
# signed in to x.com (the web client's GraphQL API, with that browser's
# session) and promoted from the Drive inbox. `account` is his handle,
# lowercased; every row is keyed by it so the timeline's self/direct decision
# is a column comparison. A post is archived because he wrote it, liked it,
# bookmarked it or was mentioned in it (x_user_posts says which), or because
# it rode along as the context of one of those (the post he replied to, quoted
# or reposted), which carries no relation.
X_POST_COLUMNS = (
    "account",
    # X's numeric id (a snowflake), stored as text like every provider id here.
    "post_id",
    "author_user_id",
    # The author's handle and display name when the post was read.
    "author_screen_name",
    "author_name",
    "created_at",
    # The full text: a long post's note text when it has one, else full_text.
    # A repost carries "RT @handle: " and the reposted post's whole text.
    "text",
    "lang",
    # The thread's root post id; keys the timeline's context stream.
    "conversation_id",
    "in_reply_to_post_id",
    "in_reply_to_user_id",
    "in_reply_to_screen_name",
    "quoted_post_id",
    "retweeted_post_id",
    # 1 for a repost (retweet) and for a quote post.
    "is_retweet",
    "is_quote",
    # 1 when the post @-mentions the account.
    "mentions_account",
    # Engagement counts as X reported them when the post was last read.
    "reply_count",
    "retweet_count",
    "like_count",
    "quote_count",
    "bookmark_count",
    "view_count",
    "url",
    # The tweet result exactly as the GraphQL API returned it.
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)

#: Engagement counts of Zach's own posts (his posts, quotes and replies, not
#: his reposts) over time. base_x.posts keeps only the newest counts; this keeps
#: one row per read in which they moved: `observed_at` is the batch's
#: `exported_at`, and a read whose counts equal the post's previous snapshot
#: writes nothing, so each row is a change. Insert only. A reading is a
#: top-level post record of his or a copy of his post embedded in another
#: record's raw JSON (a quote's quoted_status_result, a notification's tweet).
#: The posts the uploader re-reads are the tracking window: an older post
#: stops gaining rows once it falls out of it.
X_POST_METRIC_SNAPSHOT_COLUMNS = (
    "account",
    "post_id",
    "observed_at",
    "reply_count",
    "retweet_count",
    "like_count",
    "quote_count",
    "bookmark_count",
    "view_count",
    "synced_at",
)

#: The counts a snapshot compares with the post's previous one.
X_POST_METRIC_COUNT_COLUMNS = (
    "reply_count",
    "retweet_count",
    "like_count",
    "quote_count",
    "bookmark_count",
    "view_count",
)

#: Why a post is in the archive. One row per (post, relation): authored /
#: liked / bookmarked / mentioned. X stamps no time on a like or a bookmark,
#: so `discovered_at` is when the uploader first saw the relation and
#: `sort_index` is X's own ordering of the list (newest first, larger is
#: newer). A like or bookmark taken back is not detected: the row stays.
X_USER_POST_COLUMNS = (
    "account",
    "post_id",
    "relation",
    "discovered_at",
    "sort_index",
    "exported_at",
    "synced_at",
    "sync_version",
)

#: Current and past followers of the account, one row per (account, follower_user_id).
#: `is_following` is 1 while the user follows the account and 0 once a completed
#: follower sweep notices they no longer do (`unfollowed_at` holds when it was
#: noticed, or the epoch 1970-01-01 while active).
X_FOLLOWER_COLUMNS = (
    "account",
    "follower_user_id",
    "screen_name",
    "name",
    "bio",
    "location",
    "profile_image_url",
    "is_blue_verified",
    "is_verified",
    "is_protected",
    "followers_count",
    "following_count",
    "tweets_count",
    "account_created_at",
    "is_following_back",
    "is_following",
    "first_seen_at",
    "last_seen_at",
    "unfollowed_at",
    "follow_count",
    "last_sweep_id",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)

#: Follow and unfollow transitions noticed over time. `event_type` is
#: 'followed' or 'unfollowed'. `is_initial_snapshot` is 1 for followers first
#: seen during the initial baseline sweep (kept out of timeline.events so the
#: first backfill does not flood the stream) and 0 for subsequent follows and
#: all unfollows.
X_FOLLOWER_EVENT_COLUMNS = (
    "account",
    "event_id",
    "follower_user_id",
    "screen_name",
    "name",
    "event_type",
    "is_initial_snapshot",
    "occurred_at",
    "sweep_id",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)

#: Interactions with Zach's X account from NotificationsTimeline (All):
#: likes, reposts, replies, quotes, mentions, follows, and other notices.
#: `is_tweet_entry` is 1 when the notification came from a TimelineTweet entry
#: (whose tweet is already in base_x.posts and emitted by x_post) and 0 when it
#: came from a TimelineNotification entry.
X_NOTIFICATION_COLUMNS = (
    "account",
    "notification_id",
    "interaction_type",
    "notification_icon",
    "message",
    "primary_actor_user_id",
    "primary_actor_screen_name",
    "primary_actor_name",
    "actor_count",
    "actors_json",
    "target_post_id",
    "target_post_ids_json",
    "is_tweet_entry",
    "occurred_at",
    "sort_index",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)

#: Per-person engagements on Zach's X posts: one row per
#: (account, post_id, actor_user_id, engagement_type). Captures every reposter,
#: quoter, replier, and liker individually — expanding grouped notifications and
#: reading Retweeters / quote search / TweetDetail directly so grouped
#: notifications never drop anyone.
X_POST_ENGAGEMENT_COLUMNS = (
    "account",
    "post_id",
    "actor_user_id",
    "engagement_type",
    "actor_screen_name",
    "actor_name",
    "engagement_post_id",
    "is_initial_snapshot",
    "occurred_at",
    "first_seen_at",
    "last_seen_at",
    "source_method",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)


# --- Android notifications -------------------------------------------------
#
# One row per notification event on an Android phone, written by the PDW
# notification listener (ops/android/pdw-notification-listener) and shipped
# by `pdw ingest android-notifications`. `event_id` is the listener's uuid
# for the event. A notification is one `notification_key` (Android's own
# key: user, package, id, tag); its events are `posted` (new, or an update
# whose visible content changed), `removed`, and `active` (already showing
# when the listener connected). Android's own events log adds what happened to
# it on screen (`pdw ingest android-notifications tail-system-log`, ids
# `syslog-*`): `visibility`, `expansion`, `clicked`, `action_clicked`,
# `alert`, `canceled`, `heads_up`, `autogrouped`, `unautogrouped`,
# `adjusted`, `cancel_prevented`, `summary_converted`, and the phone around
# them: `shade_opened`, `shade_closed`, `screen`, `status_bar`. The listener
# adds `interruption_filter` (Do Not Disturb changed). Each event's own fields
# (visible, expanded, user_action, buzz, beep, mute_reason, items, ...) are in
# raw_json.
ANDROID_NOTIFICATION_EVENT_COLUMNS = (
    "account",
    "device",
    "event_id",
    # posted / removed / active from the listener; the system-log and
    # interruption_filter types above.
    "event_type",
    # listener or system_log.
    "event_source",
    # When the listener saw the event.
    "event_at",
    "notification_key",
    "package_name",
    # The app's name on the phone ("Messages"), '' when it has none.
    "app_label",
    "notification_id",
    "notification_tag",
    # Android user (0 is the owner).
    "user_id",
    # StatusBarNotification.getPostTime: when Android posted this version.
    "posted_at",
    # Notification.when: the time the app put on it (a message's time).
    "notification_when_at",
    "channel_id",
    "channel_name",
    # Android's category (msg, email, call, alarm, event, transport, ...).
    "category",
    "group_key",
    "sort_key",
    # The channel's importance when it arrived (0 none ... 4 high).
    "importance",
    "is_group_summary",
    # 1 for an ongoing notification (media, VPN, a foreground service).
    "is_ongoing",
    "is_clearable",
    "is_conversation",
    "is_group_conversation",
    "flags",
    "visibility",
    "title",
    "text",
    "sub_text",
    "big_text",
    "info_text",
    "summary_text",
    "conversation_title",
    # Inbox-style lines, a messaging-style thread ({sender, text, time_ms}),
    # the people named, and the action button labels.
    "text_lines",
    "messages",
    "people",
    "actions",
    # For a `removed` event: Android's reason code and its name (click,
    # cancel, cancel_all, app_cancel, ...); 0 and '' otherwise.
    "removal_reason",
    "removal_reason_name",
    # System-log events: how long the notification had existed (lifespan),
    # since its last update (freshness) and been on screen (exposure), in
    # milliseconds; its position in the shade (0 is the top); for
    # `action_clicked`, the index into `actions` of the button pressed. 0
    # otherwise (-1 when Android logged none).
    "lifespan_ms",
    "freshness_ms",
    "exposure_ms",
    "notification_rank",
    "action_index",
    # The listener's sha of the visible content; equal shas are the same text.
    "content_sha256",
    # The listener's whole event, including every string extra.
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)


# --- Android messages --------------------------------------------------------
#
# One row per SMS, MMS or RCS message on an Android phone since it took over
# Zach's line, read from Google Messages' own database (bugle_db) by
# `pdw ingest android-messages`. Messages from before the switch (the iPhone
# history imported into Messages) are never sent: PDW has them from the Mac
# in base_apple_messages. `message_key` survives a Messages data reset: the
# RCS message id, else the message's row in Android's telephony store
# (content://sms/N, content://mms/N), else Messages' own row id.
ANDROID_MESSAGE_COLUMNS = (
    "account",
    "device",
    "message_key",
    # Google Messages' row id (restarts if its data is cleared).
    "bugle_id",
    # The conversation: an RCS group's id, else the other participants'
    # addresses, sorted and comma-joined.
    "chat_key",
    "chat_name",
    # The other people in the conversation ([{address, name}]).
    "participants",
    "participant_count",
    "is_group",
    # 0 SMS, 1 MMS, 3 RCS (Messages' message_protocol); its name in protocol_name.
    "protocol",
    "protocol_name",
    # Messages' message_status: below 100 Zach sent it (1 sent, 2 delivered,
    # 8 failed, ...), 100-199 received, 200 and up a conversation event with
    # no text (encryption on, a participant joined).
    "bugle_status",
    "is_from_me",
    # text / attachment / system
    "message_kind",
    "sender_address",
    "sender_name",
    "self_address",
    # The SIM it came in on (the carrier's name).
    "sim_name",
    "message_at",
    # When the sender sent it; the epoch when Messages does not know.
    "sent_at",
    "subject",
    # The text parts, joined.
    "body_text",
    # Every part: [{part_id, content_type, text, file_name, width, height,
    # duration_ms, file_size_bytes, ...}]. A file part also carries part_key,
    # file_status and, once its file is uploaded, content_sha256 and the
    # storage_* pointer (one row each in base_android_messages.attachments).
    "parts",
    "attachment_count",
    "is_read",
    "is_seen",
    "is_hidden",
    "telephony_uri",
    "rcs_message_id",
    # A reaction is its own message: its emoji and the message_key it reacts
    # to (which can be a text from before the switch, not in this table).
    "is_reaction",
    "reaction_emoji",
    "reacted_message_key",
    # The message this one answers (an RCS reply), by message_key.
    "reply_to_message_key",
    # An edit: edited_at and the message_key of the version that replaced
    # this one; on the replacement, edit_of_message_key names the original.
    "edited_at",
    "edited_to_message_key",
    "edit_of_message_key",
    "caption",
    "is_starred",
    # The first link's preview URL (the whole preview is raw_json.link_preview).
    "link_url",
    # From the recipients' delivery and read receipts on what Zach sent: the
    # latest delivery and read time across recipients (the epoch when none).
    "receipt_delivered_at",
    "receipt_read_at",
    # The uploader's whole record (reactions_data, annotations, read_reports
    # and the rest of Messages' side tables included).
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)


# One row per file a text carried (photo, video, voice message, contact card,
# sticker), from the parts of base_android_messages.messages. The bytes are
# in the object store once the phone has uploaded them (file_status
# 'stored'); 'missing' is a file Messages has not downloaded or no longer
# has, 'pending' one the phone will send on a later run.
ANDROID_MESSAGE_ATTACHMENT_COLUMNS = (
    "account",
    "device",
    # The message's key and the part's place in it ("<message_key>#<n>").
    "part_key",
    "message_key",
    "chat_key",
    "is_from_me",
    "message_at",
    "bugle_part_id",
    "content_type",
    "filename",
    # Messages' own size for the file (-1 when it does not know); the stored
    # object's size is stored_size_bytes.
    "size_bytes",
    "stored_size_bytes",
    "width",
    "height",
    "duration_ms",
    "file_status",
    "is_missing",
    "content_sha256",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    # The part as the uploader sent it.
    "raw_json",
    "exported_at",
    "ingested_at",
    "sync_version",
)


# --- Android screen time -----------------------------------------------------
#
# What Android's usage stats service records about how a device is used, read
# on the device through the PDW usage exporter app by
# `pdw ingest android-screen-time`. Every row is keyed by (account, device),
# so any number of Android phones and tablets share the tables. Android keeps
# events and daily totals for about ten days, so a device's history starts ten
# days before its first upload.
#
# One row per usage event: an app's activity resumed (came to the foreground),
# paused or stopped, the screen interactive or not, the keyguard shown
# (locked) or hidden (unlocked), a notification interrupting or seen, a
# foreground service started or stopped, shutdown and startup. Events carry no
# id, so `event_key` hashes the time, type, package, class and position among
# identical events in the same millisecond.
ANDROID_SCREEN_TIME_EVENT_COLUMNS = (
    "account",
    "device",
    "event_key",
    "event_at",
    # Android's UsageEvents.Event type number and constant name
    # (ACTIVITY_RESUMED, SCREEN_INTERACTIVE, KEYGUARD_HIDDEN, ...).
    "usage_event_type",
    "usage_event_type_name",
    "package_name",
    "class_name",
    "shortcut_id",
    "standby_bucket",
    "configuration",
    # The exporter's whole record.
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)

# One row per Android daily usage bucket: `usage_kind` 'app' is one app's
# totals for the bucket, 'device' one device-level event type's
# (usage_event_type_name SCREEN_INTERACTIVE: total_time_ms is screen-on time;
# KEYGUARD_HIDDEN: total_time_ms is unlocked time, event_count the unlocks). Android's day
# buckets run from bucket_start_at to bucket_end_at (they roll over about
# every 24 hours, not at midnight); today's bucket is re-sent as it grows.
ANDROID_SCREEN_TIME_DAILY_USAGE_COLUMNS = (
    "account",
    "device",
    "usage_key",
    "usage_kind",
    "bucket_start_at",
    "bucket_end_at",
    "package_name",
    "app_label",
    "total_time_in_foreground_ms",
    "total_time_visible_ms",
    "total_time_foreground_service_ms",
    "last_time_used_at",
    "last_time_visible_at",
    "usage_event_type",
    "usage_event_type_name",
    "event_count",
    "total_time_ms",
    "last_event_at",
    # The device's time zone when the bucket was read.
    "time_zone",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)


# --- OpenWhoop -----------------------------------------------------------------
#
# The OpenWhoop app (com.zachlatta.whoop) on the Pixel reads Zach's WHOOP
# strap over Bluetooth itself; `pdw ingest openwhoop` reads the app's own Room
# database on the phone. A third WHOOP source beside base_whoop and
# base_whoop_private (both WHOOP's cloud), and the only one with heart rate at
# about one sample a second and the beat-to-beat (RR) intervals the strap
# sends, which WHOOP's cloud never exposes. Every row is keyed by
# (account, device). raw_json holds any column of the app's table the
# warehouse does not type (normally {}); a column the app left NULL is stored
# as 0 or the epoch, like every warehouse column.
#
# One row per sample the app recorded, at its own timestamp. The strap's
# stored history ("Pull History" in the app) lands with its original times.
OPENWHOOP_HR_SAMPLE_COLUMNS = (
    "account",
    "device",
    "sample_at",
    "bpm",
    # Beat-to-beat intervals in milliseconds, in the order the strap sent
    # them: the app's rrIntervalsCsv, else its single rrMs, else empty.
    "rr_intervals_ms",
    # How the app got the sample ('ble').
    "source",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)

# One row per day the app scored: OpenWhoop's OWN estimates from the strap's
# heart rate, not WHOOP's scores (those are base_whoop.cycles / .recoveries /
# .sleeps). Rows change in place as the app recomputes the day; the latest
# upload wins. source 'pdw' marks a day the app copied from PDW's WHOOP cloud
# data rather than computed.
OPENWHOOP_DAILY_CYCLE_COLUMNS = (
    "account",
    "device",
    "cycle_id",
    "start_at",
    "end_at",
    "sleep_start_at",
    "sleep_end_at",
    "day_label",
    "strain",
    "recovery_score",
    "resting_heart_rate_bpm",
    "hrv_ms",
    "sleep_performance_percentage",
    "sleep_efficiency_percentage",
    "sleep_consistency_percentage",
    "sleep_need_minutes",
    "asleep_minutes",
    "light_minutes",
    "sws_minutes",
    "rem_minutes",
    "awake_minutes",
    "respiratory_rate",
    "spo2_percentage",
    "skin_temp_celsius",
    "kilojoule",
    "average_heart_rate",
    "max_heart_rate",
    "source",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)

# One row per activity the app detected or Zach logged in it (source 'local'
# auto-detected, 'manual', or 'pdw' copied from WHOOP's workouts), with time
# per heart-rate zone. Relabelling one changes the row in place.
OPENWHOOP_ACTIVITY_COLUMNS = (
    "account",
    "device",
    "activity_id",
    "start_at",
    "end_at",
    "sport_name",
    "strain",
    "average_heart_rate",
    "max_heart_rate",
    "kilojoule",
    "zone0_minutes",
    "zone1_minutes",
    "zone2_minutes",
    "zone3_minutes",
    "zone4_minutes",
    "zone5_minutes",
    "is_auto_detected",
    "source",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)

# Room schema 4 (2026-12-02) adds two append-only tables. Both keep the phone's
# own row id, keyed after the time because Room's autoincrement starts again
# if the app's database is ever recreated. Two columns here are the warehouse's
# only exceptions to "absence is the epoch, not NULL": a NULL strap_time means
# the frame is not a historical record (it carries no strap clock), and a NULL
# value means the event has no number (only battery has one). Either as 0 or
# the epoch would read as a real reading.
#
# One row per strap frame the app did not turn into heart rate, as raw bytes
# (marts_health.strap_sensor_samples decodes the sensor records): payload is
# the frame's inner payload bytes as the strap sent them (the app's
# payloadHex). The phone prunes these after 14 days; PDW is the long-term copy.
OPENWHOOP_RAW_BLE_FRAME_COLUMNS = (
    "account",
    "device",
    # When the phone received the frame (the app's receivedAtMs).
    "received_at",
    "phone_row_id",
    # The strap's own clock for a historical record (strapTimeMs); NULL for
    # every other frame. Can be hours older than received_at after a pull.
    "strap_time",
    # First 8 hex digits of the GATT characteristic UUID ('fd4b0005').
    "characteristic",
    "packet_type",
    "command_or_event",
    # The app's routing of the frame: 'historical', 'unknown' or 'event'.
    "parsed_as",
    "payload",
    "payload_bytes",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)

# One row per strap or link event: wrist_on, wrist_off, battery (value is the
# percent, detail where it came from), connected / disconnected (detail is the
# strap address or the reason), gatt_op_timeout, bt_off, bt_on.
OPENWHOOP_STRAP_EVENT_COLUMNS = (
    "account",
    "device",
    "event_at",
    "phone_row_id",
    "type",
    "value",
    "detail",
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)


# --- Scans -------------------------------------------------------------------
#
# Documents scanned from a network scanner's own panel. `pdw ingest scanner`
# runs on a computer on the scanner's LAN, puts four names on the panel's Scan
# to PC button (color, black and white, and a two-pass duplex of each), pulls
# the pages when Start is pressed, wraps them in one PDF and sends the PDF and
# this record. One row per scan, keyed by the uploader's scan id.
SCAN_DOCUMENT_COLUMNS = (
    "account",
    "scan_id",
    # The computer that received the scan.
    "device",
    # When the (first) pass started, and when the scan was filed.
    "scanned_at",
    "completed_at",
    # The panel name pressed: pdw-color, pdw-bw, pdw-duplex-color, pdw-duplex-bw.
    "scan_profile",
    # color or grayscale (the PDW-BW profiles scan 8-bit grayscale).
    "color_mode",
    "resolution_dpi",
    "page_size",
    # ADF (the feeder) or Platen (the glass), comma-separated per pass.
    "input_source",
    # 1 for a duplex profile. duplex_status: '' (single-sided), paired (the
    # second pass had as many pages as the first), mismatched (it did not;
    # the pages that pair are interleaved and the rest follow), fronts_only
    # (no second pass came within the window).
    "is_duplex",
    "duplex_status",
    "page_count",
    "front_page_count",
    "back_page_count",
    "scanner_name",
    "filename",
    "mime_type",
    "size_bytes",
    "content_sha256",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    # The scanning computer's time zone.
    "time_zone",
    # The uploader's whole record.
    "raw_json",
    "exported_at",
    "synced_at",
    "sync_version",
)


# --- Screen timelapse ---------------------------------------------------------
#
# A periodic image of a device's whole screen and, when the capture loop could
# read one, the accessibility tree of the same moment, shipped file by file by
# `pdw ingest screen-timelapse` and stored raw: the bytes are in the object
# store, a row is the file's place and time. Neither table depends on the
# other: a tree and the screenshots of its moment share (device, captured_at),
# because the capture loop stamps both files with the same instant, and that
# equality is the whole link -- a moment can have either without the other.
SCREEN_TIMELAPSE_SCREENSHOT_COLUMNS = (
    # The device whose screen this is (crobat, joltik), not the host that ran
    # the capture: the iPhone is imaged by whichever Mac shares its network.
    "device",
    "captured_at",
    # 1-based; a Mac with two displays writes two screenshots per moment.
    "display_index",
    "source_filename",
    "content_sha256",
    "mime_type",
    "size_bytes",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "ingested_at",
)

SCREEN_TIMELAPSE_ACCESSIBILITY_TREE_COLUMNS = (
    "device",
    "captured_at",
    "source_filename",
    "content_sha256",
    # application/gzip for the Mac's tree, application/json for the phone's:
    # each is stored exactly as its capture loop wrote it.
    "mime_type",
    "size_bytes",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "ingested_at",
    # The tree itself as text (decompressed), so it reads with SQL beside the
    # stored object. Written by the app at ingest; trees stored before
    # 2026-10-24 are filled from the object store by the enrichment asset.
    "content_text",
)

# One agent reading of one screenshot per prompt version: was the device in
# use, and what was on the screen. Keyed by the screenshot plus the prompt
# version, so a new prompt writes beside the old answer instead of over it.
SCREEN_TIMELAPSE_DESCRIPTION_COLUMNS = (
    "device",
    "captured_at",
    "display_index",
    "prompt_version",
    # What the agent read: the frame's bytes, and the tree of its moment (''
    # when there was none). A frame whose tree lands later is read again.
    "content_sha256",
    "accessibility_tree_sha256",
    "provider",
    "model",
    "status",
    "error",
    "attempts",
    # active (in use), locked (lock screen, login window, screensaver) or off
    # (a black or blank frame).
    "screen_state",
    # accessibility_tree, screenshot or both: what the description came from.
    "evidence",
    "app",
    "window_title",
    "summary",
    "screen_text",
    "uncertainties_json",
    # 1 when the answer was copied from a byte-identical frame without a tree
    # (an asleep iPhone writes the same black frame every minute).
    "is_reused",
    "agent_run_id",
    "raw_result_json",
    # <= 1568 px JPEG preview for MCP inline viewing (HEIC/AVIF frames cannot
    # be decoded in Go; active frames write one content-addressed
    # JPEG so Claude/MCP renders them directly).
    "preview_storage_backend",
    "preview_storage_key",
    "preview_storage_file_id",
    "created_at",
    "sync_version",
)

ANDROID_LOCATION_SAMPLE_COLUMNS = ("account", "device", "sample_id", "latitude", "longitude", "accuracy_m", "provider", "measured_at", "received_at", "exported_at", "raw_json", "synced_at", "sync_version")

ANDROID_CALL_RECORDINGS_RECORDING_COLUMNS = (
    "account",
    "recording_id",
    "device",
    "direction",
    "sim_slot",
    "phone_numbers",
    "contact_names",
    "caller_names",
    "call_log_name",
    "title",
    "recorded_at",
    "duration_seconds",
    "filename",
    "extension",
    "content_type",
    "size_bytes",
    "content_sha256",
    "file_modified_at",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "metadata_storage_key",
    "metadata_storage_file_id",
    "metadata_storage_url",
    "metadata_content_sha256",
    "is_deleted",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)

# One row per visual voicemail the phone's dialer downloaded: the call log
# provider's voicemail row (calllog.db `calls`, type 4) plus the stored audio.
# The parsed caller columns are copies; raw_metadata_json keeps the provider's
# row verbatim under calllog_raw_json.
ANDROID_VOICEMAILS_COLUMNS = (
    "account",
    "recording_id",
    "device",
    "call_log_id",
    "phone_number",
    "contact_name",
    "presentation",
    "geocoded_location",
    "is_read",
    "is_new",
    "provider_transcription",
    "transcription_state",
    "source_package",
    "title",
    "recorded_at",
    "duration_seconds",
    "filename",
    "extension",
    "content_type",
    "size_bytes",
    "content_sha256",
    "file_modified_at",
    "storage_backend",
    "storage_key",
    "storage_file_id",
    "storage_url",
    "metadata_storage_key",
    "metadata_storage_file_id",
    "metadata_storage_url",
    "metadata_content_sha256",
    "is_deleted",
    "raw_metadata_json",
    "ingested_at",
    "sync_version",
)
