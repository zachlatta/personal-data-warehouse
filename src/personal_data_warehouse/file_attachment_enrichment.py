"""Vision enrichment for stored attachments and photo thumbnails.

The runner scans the attachment and photo marts, reuses a finished reading
of the same original when possible and otherwise runs the sandboxed agent.
By default a completed reading for the same bytes and provider satisfies any
prompt version. Timeline adapters fold the text in ``file_attachment_enrichments``
into the parent event's search document.

Each source (Gmail attachments, WhatsApp media, …) is described by a
:class:`FileEnrichmentSource` that names its candidate table and the columns the
generic candidate query reads. The runner, image preparation, agent prompt,
validation, and text composition are entirely shared.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
import hashlib
import json
from io import BytesIO
from pathlib import Path
import shutil
import subprocess
import tempfile
from typing import Any, Callable
from uuid import uuid4

import pillow_heif
from PIL import Image, ImageFile, ImageOps, UnidentifiedImageError

from personal_data_warehouse.agent_runner import (
    DEFAULT_AGENT_INPUTS_DIR_NAME,
    AgentRunRequest,
    AgentRunResult,
    agent_run_event_rows,
    agent_run_row,
    agent_run_tool_call_rows,
    logged_output_is_masked,
)

# Many real email/WhatsApp images arrive slightly truncated (a few trailing
# bytes lost in transit or storage). Without this, PIL raises "image file is
# truncated" and the attachment can never be enriched even though the bulk of
# the picture is intact and readable. Allowing truncated loads lets PIL decode
# the available scanlines (gray-filling any missing tail) so the agent can still
# extract whatever text/content is present.
ImageFile.LOAD_TRUNCATED_IMAGES = True

# Registers a PIL plugin so Image.open() can decode HEIC/HEIF, the default
# iPhone camera format. Without this, iMessage's large HEIC majority is
# structurally excluded from the vision pipeline (PIL raises
# UnidentifiedImageError on the raw bytes).
pillow_heif.register_heif_opener()

ENRICHMENT_TABLE = "file_attachment_enrichments"

DEFAULT_ATTACHMENT_ENRICHMENT_MAX_ERROR_ATTEMPTS = 3
# Only errors within this rolling window count toward the per-attachment retry
# cap. Without it, errors accumulate forever, so attachments that exhausted
# their attempts on a since-fixed bug (e.g. a harness "unable to locate image"
# failure) would stay permanently excluded even after the bug is gone. The
# window lets those attachments re-enter the candidate pool once the stale
# failures age out. Set the window to 0 to count every historical error.
DEFAULT_ATTACHMENT_ENRICHMENT_ERROR_WINDOW_DAYS = 14
# How long one worker holds a paid run's claim before another may take it over:
# the default agent timeout (1800 s) plus five minutes to store the answer.
DEFAULT_AI_CLAIM_LEASE_SECONDS = 2100
# The claim every source takes on the ORIGINAL file while it reads one form of
# it. Each source's own claim is keyed by its task type (and a photo's by its
# thumbnail's checksum), so those never meet. This one is only a lock: it is
# deleted when the reader finishes, and the stored reading is what says "done".
ORIGINAL_CLAIM_TASK_TYPE = "original_file_reading"
ORIGINAL_CLAIM_PROMPT_VERSION = "any"

STATUS_OK = "agent_ok"
STATUS_NOT_USEFUL = "agent_not_useful"
STATUS_ERROR = "agent_error"
# A deterministic preparation failure: the stored bytes could not be turned into
# an image at all (undecodable/corrupt image, unrenderable PDF). Distinct from
# STATUS_ERROR (a transient agent-run failure) because the failure is permanent
# for a content-addressed blob — the same bytes always fail the same way — so it
# must not be retried on every run the way the recycling agent_error rows were.
STATUS_UNREADABLE = "agent_unreadable"
# The bytes decoded fine and were positively identified, but the format is
# deliberately outside the vision pass (video, archives, plist payloads).
# Distinct from STATUS_UNREADABLE so coverage reporting can say "unsupported by
# design" rather than "corrupt", which are different follow-ups.
STATUS_UNSUPPORTED = "agent_unsupported"
COMPLETED_STATUSES = (STATUS_OK, STATUS_NOT_USEFUL)
# Statuses that permanently retire an attachment from the candidate pool. Both
# are properties of the bytes, and attachments are content-addressed by sha256,
# so re-running can only reproduce the identical failure. The escape hatch after
# a preparation-pipeline fix is an explicit retry_terminal run, never elapsed time.
TERMINAL_STATUSES = (STATUS_UNREADABLE, STATUS_UNSUPPORTED)


class AttachmentPreparationError(RuntimeError):
    """The stored attachment bytes could not be turned into an image to view.

    Raised when image decoding or PDF rendering fails on the source bytes
    themselves (as opposed to a transient agent/container failure). Because
    attachments are content-addressed by sha256 the bytes never change, so this
    failure is permanent for the current preparation pipeline. The runner records
    it as STATUS_UNREADABLE and the candidate query excludes such attachments
    permanently.
    """


class AttachmentUnsupportedError(AttachmentPreparationError):
    """The bytes were identified, but the format is not enrichable by design.

    A subclass of AttachmentPreparationError because it is equally permanent, so
    call sites that only care about "this blob will never produce text" keep
    working unchanged. ``sync`` catches it first purely to record the more
    precise STATUS_UNSUPPORTED.
    """

IMAGE_MIME_TYPES = (
    "image/png",
    "image/jpeg",
    "image/jpg",
    "image/webp",
    "image/gif",
    "image/bmp",
    "image/tiff",
    "image/heic",
    "image/heif",
)
IMAGE_EXTENSIONS = (".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp", ".tiff", ".tif", ".heic", ".heif")
# Source-status values (from a source's deterministic text-extraction row) that
# mark a PDF as worth a vision pass. Only consulted for sources that run a
# deterministic extraction first (see FileEnrichmentSource.pdf_requires_prior_extraction).
PDF_VISION_SOURCE_STATUSES = ("empty", "invalid_pdf")
# MIME values that assert nothing. Paired with a filename that carries no
# extension either, they describe an attachment whose format is simply unknown
# from metadata — e.g. iMessage's extension-less "GroupPhotoImage" and
# "BrandLogoImage" blobs, which are real images that the exact-MIME and
# extension gates both miss. Such rows are admitted and identified from their
# bytes (see sniff_content_type): genuine images enrich, and anything else is
# retired as agent_unsupported on first sight rather than looping.
#
# The extension requirement is what keeps this narrow. It admits ~12 iMessage
# blobs while excluding the 4,722 ".pluginPayloadAttachment" link-preview
# payloads (1.1 GB) that the deterministic pass classifies without any download.
AMBIGUOUS_MIME_TYPES = ("", "application/octet-stream", "application/unknown")
MIN_IMAGE_BYTES = 256
MODEL_IMAGE_MAX_EDGE = 1280
MODEL_IMAGE_JPEG_QUALITY = 85
PDF_RENDER_MAX_PAGES = 1
PDF_RENDER_TIMEOUT_SECONDS = 60

AGENT_ATTACHMENT_INPUT_BASENAME = "attachment"

# Minimum bytes needed before any signature below can match.
_SNIFF_MIN_BYTES = 12
# ISO base-media (`....ftyp<brand>`) covers HEIC stills and MP4/QuickTime video
# with the same box header, so the brand decides which it is.
_HEIF_BRANDS = frozenset({b"heic", b"heix", b"heim", b"heis", b"hevc", b"hevx", b"mif1", b"msf1"})
# AVIF shares the box header too. The Pixel's screen timelapse frames are AVIF,
# and read as video/mp4 they were refused as unsupported.
_AVIF_BRANDS = frozenset({b"avif", b"avis"})
_QUICKTIME_BRANDS = frozenset({b"qt  "})


def sniff_content_type(content: bytes) -> str:
    """Identify attachment bytes by magic number, or "" when unrecognized.

    The declared MIME on iMessage/WhatsApp attachments is frequently absent,
    ``application/octet-stream``, or simply wrong, and the filename extension is
    no better. Trusting either one meant a perfectly good PNG delivered as
    octet-stream was recorded as "not a decodable image" and written off, while a
    video named ``.png`` burned retries. The bytes are the only honest authority.

    Returns "" rather than guessing when nothing matches, so the caller can fall
    back to the declared metadata instead of acting on a wrong identification.
    """
    if len(content) < _SNIFF_MIN_BYTES:
        return ""
    if content.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if content.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if content.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if content.startswith(b"RIFF") and content[8:12] == b"WEBP":
        return "image/webp"
    if content.startswith((b"II*\x00", b"MM\x00*")):
        return "image/tiff"
    if content.startswith(b"%PDF-"):
        return "application/pdf"
    if content[4:8] == b"ftyp":
        brand = content[8:12]
        if brand in _HEIF_BRANDS:
            return "image/heic"
        if brand in _AVIF_BRANDS:
            return "image/avif"
        if brand in _QUICKTIME_BRANDS:
            return "video/quicktime"
        return "video/mp4"
    if content.startswith(b"bplist00"):
        return "application/x-plist"
    if content.startswith(b"PK\x03\x04"):
        return "application/zip"
    if content.startswith(b"BM"):
        return "image/bmp"
    return ""


def _is_enrichable_image_type(content_type: str) -> bool:
    return content_type.startswith("image/")


@dataclass(frozen=True)
class FileEnrichmentSource:
    """Describes one attachment source the shared enrichment runner can scan.

    ``table`` is the source's attachment table as a catalog id (expanded through
    the ``@`` marker when the query runs); the column names map the generic
    candidate query onto it. ``stored_predicate`` is a SQL fragment (using table
    alias ``a``) that selects only rows whose blob is in the object store. Every
    source's storage columns are assumed to be the standard
    ``storage_backend``/``storage_key``/``storage_file_id``/``storage_url``.
    """

    name: str
    label: str
    task_type: str
    prompt_version: str
    table: str
    stored_predicate: str
    sha_column: str = "content_sha256"
    filename_column: str = "filename"
    mime_column: str = "mime_type"
    size_column: str = "size"
    order_column: str = "internal_date"
    # When True, a PDF is only a vision candidate once the source's own
    # deterministic extraction produced no useful text (status in
    # PDF_VISION_SOURCE_STATUSES). When False, any PDF is eligible directly —
    # used by sources that have no deterministic extraction step.
    pdf_requires_prior_extraction: bool = True
    # Optional source-tuned instructions block; empty means the generic
    # document-oriented attachment_vision_instructions(label).
    vision_instructions: str = ""
    # Extra columns selected onto each candidate row (as a.<col>), for sources
    # whose runner needs more than the standard blob fields — e.g. photos
    # select photo_id so the context builder can look up capture time/GPS and
    # nearby calendar events.
    extra_columns: tuple[str, ...] = ()
    # Mask payment cards and credentials (card_redaction.redact) in the stored
    # enrichment text: set for sources whose images can be screenshots, which
    # can show a key, token or card on screen.
    redact_sensitive_text: bool = False


_ATTACHMENT_CONTEXT_COLUMNS = ("source", "parent_id", "attachment_id", "occurred_at")

# Per-source timeline.events parent-event mapping (source_table, source_pk JSONB
# key matching marts_files.attachments.parent_id, and ±days window around
# occurred_at so queries ride the (source, occurred_at DESC, seq DESC) index).
ATTACHMENT_TIMELINE_PARENT_LOOKUP: Mapping[str, tuple[str, str, int]] = {
    "gmail": ("gmail_messages", "message_id", 2),
    "whatsapp": ("whatsapp_messages", "message_id", 2),
    "apple_messages": ("apple_messages", "message_id", 2),
    "apple_notes": ("apple_note_revisions", "note_id", 7),
    "scans": ("scan_documents", "scan_id", 2),
    # A file's parent is its channel message. An artifact page or project file has none.
    "claude_duet": ("ai_conversation_events", "event_uuid", 2),
}


GMAIL_SOURCE = FileEnrichmentSource(
    name="gmail",
    label="Gmail attachment",
    # Kept stable so this source's historical agent_runs still count toward the
    # per-attachment error budget after the generalization rename.
    task_type="gmail_attachment_enrichment",
    # v2: adds attachment_context + read-only pdw CLI lookups for new items
    # (force_prompt_version defaults False so historical items are never rerun).
    prompt_version="gmail-attachment-agent-v2",
    # Candidates come from the conformed mart, never the raw table (C5): the
    # descriptor only says WHICH source's rows this prompt/task_type covers.
    table="marts_files_attachments",
    stored_predicate="a.source = 'gmail' AND a.is_stored = 1",
    size_column="size_bytes",
    order_column="occurred_at",
    pdf_requires_prior_extraction=True,
    extra_columns=_ATTACHMENT_CONTEXT_COLUMNS,
)

WHATSAPP_SOURCE = FileEnrichmentSource(
    name="whatsapp",
    label="WhatsApp media attachment",
    task_type="whatsapp_media_enrichment",
    prompt_version="whatsapp-media-agent-v2",
    table="marts_files_attachments",
    # is_stored is the mart's conformed "bytes are in the object store" flag;
    # metadata-only history rows (WhatsApp is_missing=1) carry no bytes to enrich.
    stored_predicate="a.source = 'whatsapp' AND a.is_stored = 1",
    size_column="size_bytes",
    order_column="occurred_at",
    pdf_requires_prior_extraction=False,
    extra_columns=_ATTACHMENT_CONTEXT_COLUMNS,
)

APPLE_MESSAGES_SOURCE = FileEnrichmentSource(
    name="apple_messages",
    label="iMessage attachment",
    task_type="apple_messages_attachment_enrichment",
    prompt_version="apple-messages-attachment-agent-v2",
    table="marts_files_attachments",
    stored_predicate="a.source = 'apple_messages' AND a.is_stored = 1",
    size_column="size_bytes",
    order_column="occurred_at",
    # No deterministic PDF text-extraction stage exists for iMessage, same as
    # WhatsApp, so any PDF is directly eligible.
    pdf_requires_prior_extraction=False,
    extra_columns=_ATTACHMENT_CONTEXT_COLUMNS,
)

APPLE_NOTES_SOURCE = FileEnrichmentSource(
    name="apple_notes",
    label="Apple Notes attachment",
    task_type="apple_notes_attachment_enrichment",
    prompt_version="apple-notes-attachment-agent-v2",
    table="marts_files_attachments",
    stored_predicate="a.source = 'apple_notes' AND a.is_stored = 1",
    size_column="size_bytes",
    order_column="occurred_at",
    # Apple Notes has no separate deterministic PDF extractor. Text-bearing
    # formats are handled by AttachmentTextExtractionRunner; PDFs go directly
    # through the vision/document path just like iMessage attachments.
    pdf_requires_prior_extraction=False,
    extra_columns=_ATTACHMENT_CONTEXT_COLUMNS,
)

# Documents scanned from the scanner's panel. The scan is its own event, so
# the enrichment is the only text it ever has: it is what search finds and
# what the timeline row shows. Like every PDF here, only the first page is
# read.
SCANS_SOURCE = FileEnrichmentSource(
    name="scans",
    label="scanned paper document",
    task_type="scan_enrichment",
    prompt_version="scan-agent-v2",
    table="marts_files_attachments",
    stored_predicate="a.source = 'scans' AND a.is_stored = 1",
    size_column="size_bytes",
    order_column="occurred_at",
    # A scan is an image-only PDF: there is no text layer to extract first.
    pdf_requires_prior_extraction=False,
    extra_columns=_ATTACHMENT_CONTEXT_COLUMNS,
)

# Files attached to a Duet message, files its agents made, and artifact pages.
CLAUDE_DUET_SOURCE = FileEnrichmentSource(
    name="claude_duet",
    label="Claude Duet file",
    task_type="claude_duet_file_enrichment",
    prompt_version="claude-duet-file-agent-v1",
    table="marts_files_attachments",
    stored_predicate="a.source = 'claude_duet' AND a.is_stored = 1",
    size_column="size_bytes",
    order_column="occurred_at",
    pdf_requires_prior_extraction=False,
    extra_columns=_ATTACHMENT_CONTEXT_COLUMNS,
    # An agent's output is often a screenshot.
    redact_sensitive_text=True,
)


def photo_vision_instructions() -> str:
    """Personal-photo emphasis: the goal is finding the photo again later
    ("the whiteboard in Exampleville", "dinner with the red bicycle"), not document
    extraction."""
    pdw_block = (
        "\n\nThe `pdw` CLI is on PATH and authenticated to a read-only personal data warehouse. "
        "Your prompt already includes `capture_context` (time, GPS, nearby calendar events). "
        "Only when `capture_context` has no clear event match AND the image shows a specific place, "
        "venue, whiteboard, slide, sign, document, or screenshot where checking PDW would clarify "
        "an event, location, organization, or exact spelling of a visible name, run 1-2 quick "
        "`pdw search --priority self,direct,cc '<term>'` or bounded `timeline.events` lookups around "
        "`captured_at_utc`. Skip `pdw` for self-explanatory scenes or when `capture_context` already "
        "grounds the photo. Never guess people's identities from attendee lists or weak clues."
    )
    return (
        """Describe this personal photo so its owner can find it again by search.

Look at the image first. Lead with a specific one-sentence summary of the scene: who/what is pictured, doing what, where (e.g. "Two people cooking pasta in a small home kitchen at night"). Then capture: the setting and location cues (indoor/outdoor, urban/nature, storefront names, street signs, landmarks, skylines, license-plate regions), the number of people and coarse descriptions (adult/child, clothing colors — do NOT guess identities), the main objects, animals, food, vehicles, or products, and the activity or occasion if evident (birthday, hike, concert, whiteboard session, screenshot).

Extract ALL readable text anywhere in the image into visible_text exactly as printed: signs, menus, labels, whiteboards, slides, book covers, screenshots. Put place names, business names, brands, and event names in entities. Fill search_keywords with the concrete nouns and scene words someone would type to find this photo (e.g. beach, sunset, golden retriever, whiteboard, ramen).

Set document_type to a short scene category: "photo: <category>" (e.g. "photo: outdoor landscape", "photo: group at dinner", "photo: whiteboard", "photo: screenshot", "photo: document"). Nearly every real photo is_useful=true; use false only for fully black/blank/corrupted frames. Do not infer anything from the filename. Do not invent details. Keep at most 12 visible_text chunks, 10 entities, 12 search_keywords, and 5 uncertainties.

When the prompt includes capture_context, use it to GROUND the description, never to override what you see. It may carry the local capture time and weekday (say "evening"/"Saturday afternoon" style language when the light and scene agree), GPS coordinates (if you recognize the region from coordinates, you may name the city/area at the confidence the coordinates support — put it in entities and search_keywords, e.g. "Vermont", "Lake Champlain area"), and calendar_events_near_capture — the owner's calendar entries around the moment the photo was taken. If exactly one calendar event plausibly matches the scene (time overlaps and the visuals are consistent with the event's title/location), treat the photo as taken AT that event: name the event in the summary and add its title and location to entities and search_keywords. If several events could match, pick none and mention the ambiguity in uncertainties. If the visuals contradict the calendar (an indoor meeting on the calendar but a beach in the photo), ignore the event and note the mismatch in uncertainties. Never invent an event, and never name people from attendee lists or context — describe only who is visible."""
        + pdw_block
    )


# One enrichable still per LOGICAL photo (the identity layer's 1280px JPEG
# thumbnail, via marts_photos.canonical_renditions) — never per rendition, so a
# photo arriving from three sources is enriched once.
PHOTOS_SOURCE = FileEnrichmentSource(
    name="photos",
    label="personal photo",
    task_type="photo_enrichment",
    # v3: keeps capture_context (local time, GPS, nearby calendar events) and
    # adds read-only pdw CLI lookups for new items only (force_prompt_version
    # defaults False so historical v2 rows are not reprocessed).
    prompt_version="photo-agent-v3",
    table="photo_canonical_renditions",
    stored_predicate="a.content_sha256 <> '' AND a.storage_file_id <> ''",
    size_column="size_bytes",
    order_column="capture_ts",
    # No deterministic PDF stage; the canonical rendition is always a JPEG.
    pdf_requires_prior_extraction=False,
    vision_instructions=photo_vision_instructions(),
    # photo_id lets the context builder join back to photos.assets;
    # original_content_sha256 is the exact file the thumbnail was made from.
    extra_columns=("photo_id", "original_content_sha256"),
    # The Pixel's screenshots (and any photo) can show a key, token or card on screen.
    redact_sensitive_text=True,
)

FILE_ENRICHMENT_SOURCES = (
    GMAIL_SOURCE,
    WHATSAPP_SOURCE,
    APPLE_MESSAGES_SOURCE,
    APPLE_NOTES_SOURCE,
    SCANS_SOURCE,
    CLAUDE_DUET_SOURCE,
    PHOTOS_SOURCE,
)

# Backwards-friendly aliases retained for the Gmail-specific call sites/tests
# that predate the generalization.
AGENT_ATTACHMENT_PROMPT_VERSION = GMAIL_SOURCE.prompt_version
AGENT_ATTACHMENT_TASK_TYPE = GMAIL_SOURCE.task_type


@dataclass(frozen=True)
class FileAttachmentEnrichmentSummary:
    attachments_seen: int
    attachments_enriched: int
    attachments_not_useful: int
    attachments_failed: int


class FileAttachmentEnrichmentRunner:
    def __init__(
        self,
        *,
        source: FileEnrichmentSource,
        warehouse,
        agent,
        object_store_factory: Callable[[str], Any],
        logger,
        provider: str,
        model: str = "",
        text_max_chars: int = 20_000,
        max_error_attempts: int = DEFAULT_ATTACHMENT_ENRICHMENT_MAX_ERROR_ATTEMPTS,
        error_window_days: int = DEFAULT_ATTACHMENT_ENRICHMENT_ERROR_WINDOW_DAYS,
        claim_lease_seconds: int = DEFAULT_AI_CLAIM_LEASE_SECONDS,
        now: Callable[[], datetime] | None = None,
        context_builder: Callable[[Any, Mapping[str, Any]], Mapping[str, Any] | None] | None = None,
        retry_terminal: bool = False,
        force_prompt_version: bool = False,
    ) -> None:
        self._source = source
        self._warehouse = warehouse
        self._agent = agent
        self._object_store_factory = object_store_factory
        self._logger = logger
        self._provider = provider
        self._model = model
        self._prompt_version = source.prompt_version
        self._text_max_chars = text_max_chars
        self._max_error_attempts = max_error_attempts
        self._error_window_days = error_window_days
        self._claim_lease_seconds = claim_lease_seconds
        # One-run escape hatch: re-drive blobs previously retired as
        # unreadable/unsupported, for use right after the preparation pipeline
        # learns a new format. Off by default so terminal really means terminal.
        self._retry_terminal = retry_terminal
        # Off by default so bumping prompt_version only applies to new items
        # and never triggers a corpus-wide backfill.
        self._force_prompt_version = force_prompt_version
        self._now = now or (lambda: datetime.now(tz=UTC))
        # Optional (warehouse, candidate) -> mapping hook: sources that know
        # more than the blob (photos: capture time, GPS, nearby calendar
        # events) surface it to the vision agent as capture_context. Context
        # failures never block the vision pass — the enrichment degrades to
        # context-free rather than erroring.
        self._context_builder = context_builder
        self._object_stores: dict[str, Any] = {}

    @property
    def enrichment_provider(self) -> str:
        return f"agent_{self._provider}"

    def sync(self, *, limit: int | None) -> FileAttachmentEnrichmentSummary:
        self._warehouse.ensure_file_attachment_enrichment_tables()
        self._warehouse.ensure_agent_tables()
        candidates = load_file_enrichment_candidates(
            self._warehouse,
            source=self._source,
            provider=self.enrichment_provider,
            prompt_version=self._prompt_version,
            limit=limit,
            max_error_attempts=self._max_error_attempts,
            error_window_days=self._error_window_days,
            retry_terminal=self._retry_terminal,
            force_prompt_version=self._force_prompt_version,
        )
        enriched = 0
        not_useful = 0
        failed = 0
        for index, candidate in enumerate(candidates, start=1):
            content_sha256 = str(candidate.get("content_sha256", ""))
            label = f"{candidate.get('filename') or '<unnamed>'} ({content_sha256[:12]})"
            try:
                self._logger.info(
                    "[%s/%s] enriching %s %s", index, len(candidates), self._source.label, label
                )
                status = self._sync_original(candidate)
            except AttachmentUnsupportedError as exc:
                # Positively identified as a format the vision pass does not
                # handle. Terminal and distinct from "corrupt", so coverage
                # reporting can separate "unsupported by design" from "broken".
                # Checked before AttachmentPreparationError because it subclasses it.
                failed += 1
                self._record_failure(candidate, error=str(exc), status=STATUS_UNSUPPORTED)
                self._logger.info(
                    "[%s/%s] unsupported %s: %s", index, len(candidates), label, exc
                )
                continue
            except AttachmentPreparationError as exc:
                # Permanent: the bytes can't be decoded/rendered at all. Recorded
                # as unreadable so the candidate query retires it for good; a
                # later preparation fix re-drives it via an explicit
                # retry_terminal run.
                failed += 1
                self._record_failure(candidate, error=str(exc), status=STATUS_UNREADABLE)
                self._logger.warning(
                    "[%s/%s] unreadable %s: %s", index, len(candidates), label, exc
                )
                continue
            except Exception as exc:
                failed += 1
                self._record_failure(candidate, error=str(exc), status=STATUS_ERROR)
                self._logger.warning("[%s/%s] failed %s: %s", index, len(candidates), label, exc)
                continue
            if status is None:
                continue
            if status == STATUS_OK:
                enriched += 1
            else:
                not_useful += 1
        self._logger.info(
            "%s enrichment: saw %s attachments, enriched %s, not useful %s, failed %s",
            self._source.label,
            len(candidates),
            enriched,
            not_useful,
            failed,
        )
        return FileAttachmentEnrichmentSummary(
            attachments_seen=len(candidates),
            attachments_enriched=enriched,
            attachments_not_useful=not_useful,
            attachments_failed=failed,
        )

    def _candidate_context(self, candidate: Mapping[str, Any]) -> Mapping[str, Any] | None:
        if self._context_builder is None:
            return None
        try:
            return self._context_builder(self._warehouse, candidate)
        except Exception as exc:  # noqa: BLE001 - context is additive, never blocking
            self._logger.warning(
                "capture-context lookup failed for %s: %s",
                candidate.get("content_sha256", ""),
                exc,
            )
            return None

    def _enrich_candidate(self, candidate: Mapping[str, Any]) -> str:
        content = self._object_store(str(candidate.get("account", ""))).get_object(
            attachment_storage_ref(candidate)
        )
        image, image_name = prepare_attachment_image(
            content=content,
            mime_type=str(candidate.get("mime_type", "")),
            filename=str(candidate.get("filename", "")),
        )
        prompt = attachment_vision_prompt(
            image_name=image_name,
            candidate=candidate,
            source_label=self._source.label,
            instructions=self._source.vision_instructions or None,
            context=self._candidate_context(candidate),
        )
        request = AgentRunRequest(
            prompt=prompt,
            schema=attachment_vision_schema(),
            task_type=self._source.task_type,
            subject_id=str(candidate.get("content_sha256", "")),
            prompt_version=self._prompt_version,
            provider=self._provider,
            model=self._model,
            input_files={image_name: image},
        )
        # The agent gets the read-only `pdw` CLI through the per-run proxy, to
        # ground names, events and the parent message against the warehouse.
        result = self._agent.run_with_pdw(request)
        self._record_agent_result(result)
        if result.status != "completed":
            raise RuntimeError(result.error or f"agent run {result.run_id} failed")
        output = dict(result.final_output_json)
        issues = validate_attachment_vision_result(output)
        if issues:
            raise RuntimeError("agent output failed validation: " + "; ".join(issues[:5]))
        return self._store_output(candidate, output=output, prompt=prompt, result=result)

    def _store_output(
        self,
        candidate: Mapping[str, Any],
        *,
        output: Mapping[str, Any],
        prompt: str,
        result: AgentRunResult,
        is_reused: bool = False,
    ) -> str:
        """Store one valid answer, whether just paid for, recovered or another task's."""
        text = self._storable_text(attachment_enrichment_text(output))
        status = STATUS_OK if text else STATUS_NOT_USEFUL
        self._warehouse.insert_attachment_enrichments(
            [
                self._enrichment_row(
                    candidate,
                    text=text,
                    status=status,
                    error="",
                    prompt=prompt,
                    result=result,
                    is_reused=is_reused,
                )
            ]
        )
        return status

    def _storable_text(self, text: str) -> str:
        """Redact as this source requires, then cap."""
        if text and self._source.redact_sensitive_text:
            from personal_data_warehouse.card_redaction import redact

            text = redact(text, conversation=False)
        return text[: self._text_max_chars]

    def _record_failure(
        self, candidate: Mapping[str, Any], *, error: str, status: str = STATUS_ERROR
    ) -> None:
        try:
            self._warehouse.insert_attachment_enrichments(
                [
                    self._enrichment_row(
                        candidate,
                        text="",
                        status=status,
                        error=error[:2000],
                        prompt="",
                        result=None,
                    )
                ]
            )
        except Exception as exc:
            self._logger.warning(
                "Could not record %s enrichment failure for %s: %s",
                self._source.label,
                candidate.get("content_sha256", ""),
                exc,
            )

    def _enrichment_row(
        self,
        candidate: Mapping[str, Any],
        *,
        text: str,
        status: str,
        error: str,
        prompt: str,
        result: AgentRunResult | None,
        is_reused: bool = False,
    ) -> dict[str, Any]:
        updated_at = self._now()
        elapsed_ms = 0
        processed_at = updated_at
        if result is not None:
            elapsed_ms = int((result.completed_at - result.started_at).total_seconds() * 1000)
            processed_at = result.completed_at
        return {
            "content_sha256": str(candidate.get("content_sha256", "")),
            "ai_provider": self.enrichment_provider,
            "ai_model": self._model,
            "ai_prompt_version": self._prompt_version,
            "text": text,
            "text_extraction_status": status,
            "text_extraction_error": error,
            "ai_base_url": "",
            "ai_prompt_sha256": hashlib.sha256(prompt.encode("utf-8")).hexdigest() if prompt else "",
            "ai_prompt": prompt,
            "ai_source_status": str(candidate.get("source_status", "")),
            "ai_elapsed_ms": elapsed_ms,
            "ai_processed_at": processed_at,
            "updated_at": updated_at,
            "sync_version": int(updated_at.timestamp() * 1000),
            "is_reused": int(is_reused),
        }

    def _record_agent_result(self, result: AgentRunResult) -> None:
        self._warehouse.insert_agent_runs([agent_run_row(result)])
        event_rows = agent_run_event_rows(result)
        if event_rows:
            self._warehouse.insert_agent_run_events(event_rows)
        tool_call_rows = agent_run_tool_call_rows(result)
        if tool_call_rows:
            self._warehouse.insert_agent_run_tool_calls(tool_call_rows)

    def _object_store(self, account: str):
        store = self._object_stores.get(account)
        if store is None:
            store = self._object_store_factory(account)
            self._object_stores[account] = store
        return store

    def _find_completed_attachment_run(
        self,
        *,
        content_sha256: str,
        run_id: str = "",
    ) -> dict[str, Any] | None:
        if run_id:
            found = self._warehouse.load_completed_agent_run(run_id)
            if found is not None:
                return found
        return self._warehouse.load_completed_agent_run_for_subject(
            task_type=self._source.task_type,
            subject_id=content_sha256,
            prompt_version=self._prompt_version,
        )

    @staticmethod
    def _parse_valid_attachment_output(
        completed_run: Mapping[str, Any] | None,
    ) -> dict[str, Any] | None:
        if not completed_run:
            return None
        raw_output = completed_run.get("final_output_json") or ""
        if logged_output_is_masked(raw_output):
            return None
        try:
            output = json.loads(raw_output) if isinstance(raw_output, str) else dict(raw_output)
        except Exception:  # noqa: BLE001
            return None
        if not isinstance(output, dict) or validate_attachment_vision_result(output):
            return None
        return output

    def _copy_stored_reading(self, candidate: Mapping[str, Any]) -> str | None:
        """Store another provider's or model's full reading of the same bytes as this one's.

        For a run whose log is masked. Claims are shared by every provider and
        model but readings are not, so the full answer can be stored beside it.
        """
        rows = self._warehouse._query_dicts(
            f"""
            SELECT *
            FROM {ENRICHMENT_TABLE}
            WHERE content_sha256 = %s
              AND ai_provider <> ''
              AND ai_prompt_version = %s
              AND text_extraction_status = ANY(%s)
            ORDER BY updated_at DESC
            LIMIT 1
            """,
            (str(candidate.get("content_sha256", "")), self._prompt_version, [STATUS_OK, STATUS_NOT_USEFUL]),
        )
        return self._store_copy(candidate, rows[0]) if rows else None

    def _store_copy(self, candidate: Mapping[str, Any], reading: Mapping[str, Any]) -> str:
        """Store a finished reading as this candidate's own, marked as reused."""
        status = str(reading["text_extraction_status"])
        row = self._enrichment_row(
            candidate,
            text=self._storable_text(str(reading["text"])),
            status=status,
            error="",
            prompt="",
            result=None,
            is_reused=True,
        )
        # When the file was really read; updated_at says when it was copied.
        self._warehouse.insert_attachment_enrichments([{**row, "ai_processed_at": reading["ai_processed_at"]}])
        return status

    def _recover_completed_attachment_run(
        self,
        candidate: Mapping[str, Any],
        *,
        completed_run: Mapping[str, Any] | None,
        is_reused: bool = False,
    ) -> str | None:
        if completed_run and logged_output_is_masked(completed_run.get("final_output_json") or ""):
            return self._copy_stored_reading(candidate)
        output = self._parse_valid_attachment_output(completed_run)
        if output is None:
            return None
        recovered_result = AgentRunResult(
            run_id=str(completed_run["run_id"]),
            provider=str(completed_run.get("provider") or self._provider),
            model=str(completed_run.get("model") or self._model),
            task_type=str(completed_run.get("task_type") or self._source.task_type),
            subject_id=str(completed_run.get("subject_id") or candidate.get("content_sha256", "")),
            prompt_version=str(completed_run.get("prompt_version") or self._prompt_version),
            input_sha256=str(completed_run.get("input_sha256") or ""),
            status="completed",
            final_output_json=output,
            error="",
            exit_code=0,
            started_at=completed_run.get("started_at") or self._now(),
            completed_at=completed_run.get("completed_at") or self._now(),
            events=[],
        )
        return self._store_output(
            candidate, output=output, prompt="", result=recovered_result, is_reused=is_reused
        )

    def _sync_original(self, candidate: Mapping[str, Any]) -> str | None:
        """Read one candidate unless its original file was read, or is being read, elsewhere.

        The original can reach PDW as a photo and as an attachment, or through
        two attachment sources. The claim on it is taken first and never waited
        for, so there is no lock order to get wrong. Finished work is looked for
        only while holding it: whoever held it before has stored its reading by
        the time it lets go. A dead holder's claim expires with its lease.
        """
        content_sha256 = str(candidate.get("content_sha256", ""))
        original = str(candidate.get("original_content_sha256") or "") or content_sha256
        key = {
            "content_sha256": original,
            "task_type": ORIGINAL_CLAIM_TASK_TYPE,
            "prompt_version": ORIGINAL_CLAIM_PROMPT_VERSION,
            "run_id": f"claim-{uuid4().hex[:24]}",
        }
        claimed = self._warehouse.claim_ai_processing(
            **key, subject_id=original, claimed_at=self._now(), lease_seconds=self._claim_lease_seconds
        )
        if not claimed["acquired"]:
            self._logger.info(
                "skipping %s %s: its original is being read by another worker",
                self._source.label,
                content_sha256[:12],
            )
            return None
        try:
            status = self._sync_claimed_original(candidate, original=original)
        except Exception:
            self._warehouse.release_ai_processing_claim(**key)
            raise
        self._warehouse.release_ai_processing_claim(**key)
        return status

    def _sync_claimed_original(self, candidate: Mapping[str, Any], *, original: str) -> str | None:
        # A forced pass skips cross-task reuse but still checks its own claim.
        if not self._force_prompt_version:
            content_sha256 = str(candidate.get("content_sha256", ""))
            photo_forms = self._photo_forms(original)
            # A thumbnail that is not provably this original's alone stands only for its own bytes.
            linked = content_sha256 == original or content_sha256 in photo_forms
            forms = sorted({content_sha256, original, *photo_forms}) if linked else [content_sha256]
            reading = self._finished_reading(content_sha256=content_sha256, forms=forms)
            if reading is not None:
                if (reading["content_sha256"], reading["ai_provider"]) == (content_sha256, self.enrichment_provider):
                    return None  # stored since the candidates were listed
                status = self._store_copy(candidate, reading)
            else:
                status = self._recover_other_task_run(candidate, forms=forms)
            if status is not None:
                self._logger.info(
                    "reused a finished reading of the same original for %s %s",
                    self._source.label,
                    content_sha256[:12],
                )
                return status
        return self._sync_candidate_with_claim(candidate)

    def _photo_forms(self, original: str) -> list[str]:
        """Thumbnails rendered from this file and no other, which are what the photo task reads.

        Different files can render to the same bytes, and a reading of those
        bytes does not say which file it was about. So every photo with the
        thumbnail must be known to come from this one.
        """
        rows = self._warehouse._query_dicts(
            """
            SELECT r.content_sha256
            FROM @photo_canonical_renditions r
            WHERE r.content_sha256 IN (
                SELECT mine.content_sha256
                FROM @photo_canonical_renditions mine
                WHERE mine.photo_id IN (SELECT f.photo_id FROM @photo_files f WHERE f.content_sha256 = %s)
            )
            GROUP BY r.content_sha256
            HAVING bool_and(r.original_content_sha256 = %s)
            """,
            (original, original),
        )
        return [str(row["content_sha256"]) for row in rows]

    def _finished_reading(self, *, content_sha256: str, forms: list[str]) -> dict[str, Any] | None:
        """The best stored agent reading of any form, this candidate's own first.

        Another form's reading counts only if it was paid for there. A copy
        came from yet another form, and its row does not say which.
        """
        rows = self._warehouse._query_dicts(
            f"""
            SELECT content_sha256, ai_provider, text, text_extraction_status, ai_processed_at
            FROM @{ENRICHMENT_TABLE}
            WHERE content_sha256 = ANY(%s)
              AND starts_with(ai_provider, 'agent_')
              AND ai_prompt_version <> ''
              AND text_extraction_status = ANY(%s)
              AND (content_sha256 = %s OR is_reused = 0)
            ORDER BY (content_sha256 = %s AND ai_provider = %s) DESC,
                     (content_sha256 = %s) DESC,
                     (text_extraction_status = %s) DESC,
                     updated_at DESC
            LIMIT 1
            """,
            (
                forms,
                list(COMPLETED_STATUSES),
                content_sha256,
                content_sha256,
                self.enrichment_provider,
                content_sha256,
                STATUS_OK,
            ),
        )
        return rows[0] if rows else None

    def _recover_other_task_run(self, candidate: Mapping[str, Any], *, forms: list[str]) -> str | None:
        """Store the answer of another task's worker that was paid for and died before storing it.

        This task's own dead run is recovered under its own claim. A masked or
        emptied log is not an answer, so the file is then read again.
        """
        others = [source for source in FILE_ENRICHMENT_SOURCES if source.task_type != self._source.task_type]
        runs = self._warehouse._query_dicts(
            """
            SELECT r.*
            FROM @agent_runs r
            JOIN unnest(%s::text[], %s::text[]) AS o(task_type, prompt_version)
              ON o.task_type = r.task_type AND o.prompt_version = r.prompt_version
            WHERE r.status = 'completed' AND r.subject_id = ANY(%s)
            ORDER BY r.completed_at DESC
            """,
            ([source.task_type for source in others], [source.prompt_version for source in others], forms),
        )
        for run in runs:
            if self._parse_valid_attachment_output(run) is not None:
                return self._recover_completed_attachment_run(candidate, completed_run=run, is_reused=True)
        return None

    def _sync_candidate_with_claim(self, candidate: Mapping[str, Any]) -> str | None:
        content_sha256 = str(candidate.get("content_sha256", ""))
        claim_token = f"claim-{hashlib.sha256(f'{content_sha256}:{self._now().isoformat()}'.encode()).hexdigest()[:24]}"
        claim = partial(
            self._warehouse.claim_ai_processing,
            content_sha256=content_sha256,
            task_type=self._source.task_type,
            prompt_version=self._prompt_version,
            run_id=claim_token,
            subject_id=content_sha256,
            claimed_at=self._now(),
            lease_seconds=self._claim_lease_seconds,
        )
        claim_result = claim()
        if not claim_result["acquired"]:
            existing = claim_result.get("claim") or {}
            if existing.get("status") == "completed":
                completed_run = self._find_completed_attachment_run(
                    content_sha256=content_sha256,
                    run_id=str(existing.get("run_id") or ""),
                )
                recovered = self._recover_completed_attachment_run(
                    candidate,
                    completed_run=completed_run,
                )
                if recovered is not None:
                    self._logger.info(
                        "recovered completed %s enrichment from claim %s",
                        self._source.label,
                        content_sha256[:12],
                    )
                    return recovered
                if completed_run and logged_output_is_masked(completed_run["final_output_json"]):
                    # The only copy of that answer is masked: read the file again.
                    claim_result = claim(reopen_completed_run_id=str(existing["run_id"]))
            if not claim_result["acquired"]:
                self._logger.info(
                    "skipping %s %s: active or completed claim exists (%s)",
                    self._source.label,
                    content_sha256[:12],
                    existing.get("status") or "unknown",
                )
                return None

        prior_completed = self._find_completed_attachment_run(
            content_sha256=content_sha256,
            run_id=str(claim_result.get("prior_run_id") or ""),
        )
        if prior_completed is not None:
            recovered = self._recover_completed_attachment_run(
                candidate,
                completed_run=prior_completed,
            )
            if recovered is not None:
                self._warehouse.complete_ai_processing_claim(
                    content_sha256=content_sha256,
                    task_type=self._source.task_type,
                    prompt_version=self._prompt_version,
                    run_id=str(prior_completed["run_id"]),
                    completed_at=self._now(),
                )
                self._logger.info(
                    "recovered completed %s enrichment from prior run %s",
                    self._source.label,
                    prior_completed["run_id"],
                )
                return recovered

        try:
            status = self._enrich_candidate(candidate)
        except Exception as exc:
            completed_run = self._find_completed_attachment_run(content_sha256=content_sha256)
            if self._parse_valid_attachment_output(completed_run) is not None:
                self._warehouse.complete_ai_processing_claim(
                    content_sha256=content_sha256,
                    task_type=self._source.task_type,
                    prompt_version=self._prompt_version,
                    run_id=str(completed_run["run_id"]),
                    completed_at=completed_run.get("completed_at") or self._now(),
                )
            else:
                self._warehouse.fail_ai_processing_claim(
                    content_sha256=content_sha256,
                    task_type=self._source.task_type,
                    prompt_version=self._prompt_version,
                    run_id=claim_token,
                    error=str(exc),
                    updated_at=self._now(),
                )
            raise

        completed_run = self._find_completed_attachment_run(content_sha256=content_sha256)
        self._warehouse.complete_ai_processing_claim(
            content_sha256=content_sha256,
            task_type=self._source.task_type,
            prompt_version=self._prompt_version,
            run_id=str(completed_run["run_id"]) if completed_run else claim_token,
            completed_at=self._now(),
        )
        return status


def _error_window_clause(
    error_window_days: int, *, column: str = "started_at"
) -> tuple[str, list[Any]]:
    """SQL fragment + params that limit a failure record to a recent window.

    ``column`` is the timestamp column compared against the window (``started_at``
    on agent_runs for the agent-failure cap; ``unreadable.updated_at`` on the
    enrichment table for the unreadable-attachment exclusion). Returns an empty
    fragment (count every historical failure, i.e. exclude forever) when the
    window is zero or negative, matching the "disabled" semantics of
    ``max_error_attempts``.
    """
    if error_window_days and int(error_window_days) > 0:
        return f"AND {column} > now() - make_interval(days => %s)", [int(error_window_days)]
    return "", []


def _candidate_query(
    source: FileEnrichmentSource,
    *,
    projection: str,
    tail: str,
    force_prompt_version: bool = False,
) -> str:
    """Build a candidate-selection query for ``source``.

    ``projection`` is the SELECT list of the inner per-attachment scan and
    ``tail`` is appended after it (e.g. an ORDER BY / LIMIT wrapper, or a bare
    ``LIMIT 1`` existence probe). Image/PDF eligibility, the stored predicate,
    the attempt-budget join, and the not-yet-enriched guard are identical across
    sources; only the table, column names, and PDF rule vary.

    By default (``force_prompt_version=False``), any prior completed agent
    enrichment for the same bytes under the same provider satisfies completion
    so bumping ``prompt_version`` only applies to new items and never triggers
    a backfill over historical items.
    """
    sha = source.sha_column
    filename = source.filename_column
    mime = source.mime_column
    size = source.size_column
    pdf_is_match = f"(lower(a.{mime}) = 'application/pdf' OR lower(a.{filename}) LIKE '%%.pdf')"
    if source.pdf_requires_prior_extraction:
        pdf_clause = f"({pdf_is_match} AND COALESCE(det.text_extraction_status, '') = ANY(%s))"
    else:
        pdf_clause = pdf_is_match
    done_prompt_clause = (
        "AND done.ai_prompt_version = %s"
        if force_prompt_version
        else "AND done.ai_prompt_version <> ''"
    )
    return f"""
        WITH failed_runs AS (
            SELECT subject_id, count(*) AS error_attempts
            FROM @agent_runs
            WHERE task_type = %s
              AND status = 'error'
              {{error_window_sql}}
            GROUP BY subject_id
        )
        {projection}
        FROM @{source.table} a
        LEFT JOIN {ENRICHMENT_TABLE} det
            ON det.content_sha256 = a.{sha}
              AND det.ai_provider = '' AND det.ai_model = '' AND det.ai_prompt_version = ''
        LEFT JOIN failed_runs runs
            ON runs.subject_id = a.{sha}
        WHERE {source.stored_predicate}
          AND a.{size} >= %s
          AND COALESCE(runs.error_attempts, 0) < %s
          AND (
              lower(a.{mime}) = ANY(%s)
              OR lower(a.{filename}) LIKE ANY(%s)
              OR {pdf_clause}
              OR (
                  lower(COALESCE(a.{mime}, '')) = ANY(%s)
                  AND regexp_replace(a.{filename}, '^.*/', '') NOT LIKE '%%.%%'
              )
          )
          AND NOT EXISTS (
              SELECT 1
              FROM {ENRICHMENT_TABLE} done
              WHERE done.content_sha256 = a.{sha}
                AND done.ai_provider = %s
                {done_prompt_clause}
                AND done.text_extraction_status = ANY(%s)
          )
          {{terminal_exclusion_sql}}
        {tail}
        """


def _terminal_exclusion_clause(
    sha_column: str,
    *,
    provider: str,
    prompt_version: str,
    retry_terminal: bool,
    force_prompt_version: bool = False,
) -> tuple[str, list[Any]]:
    """SQL + params retiring attachments with a terminal classification.

    Permanent by design (no rolling window): a terminal status describes the
    bytes, and the bytes are immutable for a content-addressed blob, so a retry
    can only reproduce the identical failure. The earlier windowed version let
    every unreadable attachment back in after 14 days to fail the same way — how
    7 unreadable iMessage images became 14 in two weeks, each one costing a Drive
    download and a preparation attempt.

    ``retry_terminal`` drops the guard for one deliberate run, which is the
    supported way to re-drive blobs after the preparation pipeline learns a new
    format (mirroring the photos uploader's ``--retry-failed``).
    """
    if retry_terminal:
        return "", []
    if force_prompt_version:
        return (
            f"""AND NOT EXISTS (
                  SELECT 1
                  FROM {ENRICHMENT_TABLE} terminal
                  WHERE terminal.content_sha256 = a.{sha_column}
                    AND terminal.ai_provider = %s
                    AND terminal.ai_prompt_version = %s
                    AND terminal.text_extraction_status = ANY(%s)
              )""",
            [provider, prompt_version, list(TERMINAL_STATUSES)],
        )
    return (
        f"""AND NOT EXISTS (
              SELECT 1
              FROM {ENRICHMENT_TABLE} terminal
              WHERE terminal.content_sha256 = a.{sha_column}
                AND terminal.ai_provider = %s
                AND terminal.ai_prompt_version <> ''
                AND terminal.text_extraction_status = ANY(%s)
          )""",
        [provider, list(TERMINAL_STATUSES)],
    )


def _candidate_params(
    source: FileEnrichmentSource,
    *,
    provider: str,
    prompt_version: str,
    max_error_attempts: int,
    error_window_params: list[Any],
    terminal_params: list[Any],
    force_prompt_version: bool = False,
) -> list[Any]:
    params: list[Any] = [
        source.task_type,
        *error_window_params,
        MIN_IMAGE_BYTES,
        int(max_error_attempts),
        list(IMAGE_MIME_TYPES),
        [f"%{extension}" for extension in IMAGE_EXTENSIONS],
    ]
    if source.pdf_requires_prior_extraction:
        params.append(list(PDF_VISION_SOURCE_STATUSES))
    params.append(list(AMBIGUOUS_MIME_TYPES))
    if force_prompt_version:
        params.extend([provider, prompt_version, list(COMPLETED_STATUSES)])
    else:
        params.extend([provider, list(COMPLETED_STATUSES)])
    params.extend(terminal_params)
    return params


def load_file_enrichment_candidates(
    warehouse,
    *,
    source: FileEnrichmentSource,
    provider: str,
    prompt_version: str,
    limit: int | None,
    max_error_attempts: int = DEFAULT_ATTACHMENT_ENRICHMENT_MAX_ERROR_ATTEMPTS,
    error_window_days: int = DEFAULT_ATTACHMENT_ENRICHMENT_ERROR_WINDOW_DAYS,
    retry_terminal: bool = False,
    force_prompt_version: bool = False,
) -> list[dict[str, Any]]:
    """Stored images and PDFs still due for a reading or a copy for this provider."""
    error_window_sql, error_window_params = _error_window_clause(error_window_days)
    terminal_exclusion_sql, terminal_params = _terminal_exclusion_clause(
        source.sha_column,
        provider=provider,
        prompt_version=prompt_version,
        retry_terminal=retry_terminal,
        force_prompt_version=force_prompt_version,
    )
    columns = (
        "account",
        "content_sha256",
        "filename",
        "mime_type",
        "size",
        "storage_backend",
        "storage_key",
        "storage_file_id",
        "storage_url",
        "source_status",
        *source.extra_columns,
    )
    limit_sql = "LIMIT %s" if limit is not None and limit > 0 else ""
    projection = (
        f"SELECT DISTINCT ON (a.{source.sha_column}) "
        f"a.account, "
        f"a.{source.sha_column} AS content_sha256, "
        f"a.{source.filename_column} AS filename, "
        f"a.{source.mime_column} AS mime_type, "
        f"a.{source.size_column} AS size, "
        f"a.storage_backend, a.storage_key, a.storage_file_id, a.storage_url, "
        f"COALESCE(det.text_extraction_status, '') AS source_status, "
        + "".join(f"a.{column}, " for column in source.extra_columns)
        + f"a.{source.order_column} AS order_at"
    )
    inner = _candidate_query(
        source,
        projection=projection,
        tail=f"ORDER BY a.{source.sha_column}, a.{source.order_column} DESC",
        force_prompt_version=force_prompt_version,
    ).format(error_window_sql=error_window_sql, terminal_exclusion_sql=terminal_exclusion_sql)
    params = _candidate_params(
        source,
        provider=provider,
        prompt_version=prompt_version,
        max_error_attempts=max_error_attempts,
        error_window_params=error_window_params,
        terminal_params=terminal_params,
        force_prompt_version=force_prompt_version,
    )
    if limit_sql:
        params.append(int(limit))
    extra_select = "".join(f", {column}" for column in source.extra_columns)
    rows = warehouse._query(
        f"""
        SELECT account, content_sha256, filename, mime_type, size,
               storage_backend, storage_key, storage_file_id, storage_url, source_status{extra_select}
        FROM ( {inner} ) AS candidates
        ORDER BY order_at DESC
        {limit_sql}
        """,
        tuple(params),
    )
    return [dict(zip(columns, row, strict=True)) for row in rows]


def has_file_enrichment_candidate(
    warehouse,
    *,
    source: FileEnrichmentSource,
    provider: str,
    prompt_version: str,
    max_error_attempts: int = DEFAULT_ATTACHMENT_ENRICHMENT_MAX_ERROR_ATTEMPTS,
    error_window_days: int = DEFAULT_ATTACHMENT_ENRICHMENT_ERROR_WINDOW_DAYS,
    retry_terminal: bool = False,
    force_prompt_version: bool = False,
) -> bool:
    """Return whether any stored image or PDF is due for a reading or a copy."""
    error_window_sql, error_window_params = _error_window_clause(error_window_days)
    terminal_exclusion_sql, terminal_params = _terminal_exclusion_clause(
        source.sha_column,
        provider=provider,
        prompt_version=prompt_version,
        retry_terminal=retry_terminal,
        force_prompt_version=force_prompt_version,
    )
    query = _candidate_query(
        source,
        projection="SELECT 1",
        tail="LIMIT 1",
        force_prompt_version=force_prompt_version,
    ).format(error_window_sql=error_window_sql, terminal_exclusion_sql=terminal_exclusion_sql)
    params = _candidate_params(
        source,
        provider=provider,
        prompt_version=prompt_version,
        max_error_attempts=max_error_attempts,
        error_window_params=error_window_params,
        terminal_params=terminal_params,
        force_prompt_version=force_prompt_version,
    )
    rows = warehouse._query(query, tuple(params))
    return bool(rows)


def attachment_storage_ref(candidate: Mapping[str, Any]) -> dict[str, str]:
    return {
        "storage_backend": str(candidate.get("storage_backend", "")),
        "storage_key": str(candidate.get("storage_key", "")),
        "storage_file_id": str(candidate.get("storage_file_id", "")),
        "storage_url": str(candidate.get("storage_url", "")),
    }


def prepare_attachment_image(*, content: bytes, mime_type: str, filename: str) -> tuple[bytes, str]:
    """Normalize attachment bytes into one image file the agent can view.

    Routing is decided by the BYTES first (see :func:`sniff_content_type`) and
    only falls back to the declared MIME/extension when the bytes are
    unrecognized. That ordering is what lets a real image arrive as
    ``application/octet-stream`` and still be enriched, and what lets a video
    named ``.png`` be retired as unsupported instead of failing as a decode
    error on every retry.

    PDFs are rendered to a PNG of the first page; images go through PIL for EXIF
    transposition, downscaling, and JPEG re-encoding so the agent never sees
    oversized or exotic formats. A positively-identified non-image, non-PDF
    format raises :class:`AttachmentUnsupportedError`.
    """
    sniffed = sniff_content_type(content)
    extension = Path(filename.lower()).suffix
    declared_pdf = mime_type.lower() == "application/pdf" or extension == ".pdf"

    if sniffed == "application/pdf" or (declared_pdf and not sniffed):
        pages = render_pdf_pages(content=content, max_pages=PDF_RENDER_MAX_PAGES)
        if not pages:
            raise AttachmentPreparationError("PDF rendered no pages")
        return pages[0], f"{AGENT_ATTACHMENT_INPUT_BASENAME}.png"

    if sniffed and not _is_enrichable_image_type(sniffed):
        raise AttachmentUnsupportedError(
            f"unsupported attachment format: {sniffed} (declared {mime_type or 'nothing'})"
        )

    return normalized_model_image(content), f"{AGENT_ATTACHMENT_INPUT_BASENAME}.jpg"


def normalized_model_image(content: bytes, *, max_edge: int = MODEL_IMAGE_MAX_EDGE) -> bytes:
    try:
        with Image.open(BytesIO(content)) as original:
            rendered = ImageOps.exif_transpose(original)
            width, height = rendered.size
            scale = min(max_edge / max(width, height), 1)
            if scale < 1:
                rendered = rendered.resize(
                    (max(1, int(width * scale)), max(1, int(height * scale))),
                    Image.Resampling.LANCZOS,
                )
            if rendered.mode not in {"RGB", "L"}:
                rendered = rendered.convert("RGB")
            output = BytesIO()
            rendered.save(output, format="JPEG", quality=MODEL_IMAGE_JPEG_QUALITY, optimize=True)
            return output.getvalue()
    except (OSError, UnidentifiedImageError) as exc:
        raise AttachmentPreparationError(f"attachment is not a decodable image: {exc}") from exc


def render_pdf_pages(
    *,
    content: bytes,
    max_pages: int,
    timeout_seconds: int = PDF_RENDER_TIMEOUT_SECONDS,
) -> list[bytes]:
    pdftoppm = shutil.which("pdftoppm")
    if not pdftoppm:
        raise RuntimeError("pdftoppm is not installed; cannot render image-only PDF for agent enrichment")

    with tempfile.TemporaryDirectory() as directory:
        tempdir = Path(directory)
        input_path = tempdir / "attachment.pdf"
        output_prefix = tempdir / "page"
        input_path.write_bytes(content)
        command = [
            pdftoppm,
            "-png",
            "-r",
            "160",
            "-f",
            "1",
            "-l",
            str(max_pages),
            str(input_path),
            str(output_prefix),
        ]
        result = subprocess.run(
            command,
            capture_output=True,
            check=False,
            timeout=timeout_seconds,
        )
        if result.returncode != 0:
            stderr = result.stderr.decode("utf-8", errors="replace").strip()
            # A non-zero pdftoppm exit means the PDF bytes themselves can't be
            # rendered (corrupt/encrypted/not-really-a-PDF). That is permanent for
            # this content-addressed blob, unlike the "pdftoppm is not installed"
            # environment error above which is transient and stays a RuntimeError.
            raise AttachmentPreparationError(f"pdftoppm failed: {stderr or result.returncode}")
        return [path.read_bytes() for path in sorted(tempdir.glob("page-*.png"))]


def attachment_vision_schema() -> dict[str, Any]:
    # Codex enforces OpenAI strict structured outputs: every property must be
    # listed in `required`, so uncertainties is required too (an empty array is fine).
    return {
        "type": "object",
        "additionalProperties": False,
        "required": [
            "is_useful",
            "document_type",
            "summary",
            "visible_text",
            "entities",
            "search_keywords",
            "uncertainties",
        ],
        "properties": {
            "is_useful": {"type": "boolean"},
            "document_type": {"type": "string"},
            "summary": {"type": "string"},
            "visible_text": {"type": "array", "items": {"type": "string"}},
            "entities": {"type": "array", "items": {"type": "string"}},
            "search_keywords": {"type": "array", "items": {"type": "string"}},
            "uncertainties": {"type": "array", "items": {"type": "string"}},
        },
    }


def _parse_utc_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        ts = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    elif isinstance(value, str) and value.strip():
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            ts = datetime.fromisoformat(raw)
        except ValueError:
            return None
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=UTC)
    else:
        return None
    if ts <= datetime(1970, 1, 2, tzinfo=UTC):
        return None
    return ts.astimezone(UTC)


def attachment_parent_timeline_lookup_sql(candidate: Mapping[str, Any]) -> str:
    """Build a valid, time-bounded `timeline.events` JSONB lookup for one attachment's parent.

    `timeline.events.source_pk` is `jsonb`, not text, so each source uses its
    exact `source_table` and JSONB key (`source_pk->>'message_id'`, `note_id`,
    or `scan_id`) plus a time bound around `occurred_at` when available so the
    query rides the `(source, occurred_at DESC, seq DESC)` index.
    """
    source = str(candidate.get("source") or "").strip()
    parent_id = str(candidate.get("parent_id") or "").strip()
    spec = ATTACHMENT_TIMELINE_PARENT_LOOKUP.get(source)
    if spec is None or not parent_id:
        return ""
    source_table, pk_key, window_days = spec
    escaped_parent_id = parent_id.replace("'", "''")
    clauses = [
        f"source = '{source}'",
        f"source_table = '{source_table}'",
        f"source_pk->>'{pk_key}' = '{escaped_parent_id}'",
    ]
    occurred = _parse_utc_timestamp(candidate.get("occurred_at"))
    if occurred is not None:
        start = (occurred - timedelta(days=window_days)).isoformat()
        end = (occurred + timedelta(days=window_days)).isoformat()
        clauses.append(f"occurred_at BETWEEN TIMESTAMPTZ '{start}' AND TIMESTAMPTZ '{end}'")
    where_sql = " AND ".join(clauses)
    return (
        "SELECT adapter, event_id, occurred_at, actor, title, snippet, context, source_table, source_pk "
        f"FROM timeline.events WHERE {where_sql} ORDER BY occurred_at DESC LIMIT 5"
    )


def attachment_vision_instructions(source_label: str) -> str:
    pdw_block = (
        "\n\nThe `pdw` CLI is on PATH and authenticated to a read-only personal data warehouse. "
        "After viewing the image, if this is a real document, screenshot, letter, flyer, chart, or photo "
        "(not a decorative icon, tracking pixel, or simple brand logo) AND either `attachment_context` "
        "identifies a parent email/message/note or the image contains names, organizations, places, or "
        "events whose spelling or context would benefit from grounding, run 1-2 quick read-only `pdw` "
        "lookups: run `attachment_context.parent_lookup_sql` with `pdw sql` to read the parent event "
        "(note that `timeline.events.source_pk` is `jsonb`, queried via `source_pk->>'<key>'` with a "
        "time bound on `occurred_at`, never `source_pk = '<id>'`), or run "
        "`pdw search --priority self,direct,cc '<term>'` for visible names, projects, or events. "
        "Skip `pdw` for blank/decorative images or simple logos. Use PDW only to ground context and "
        "verify spellings — never invent details or override what is visibly printed in the image."
    )
    return (
        f"""Extract searchable metadata from this real {source_label} image.

Look at the image first: extract titles, headings, bullets, labels, legends, names, dates, orgs, brands, numbers, and calls to action before writing a caption. For charts, include axis labels, legends, and visible values. For logos and wordmarks, inspect every text region, including small text at the bottom or edges, and include the full visible phrase rather than only the largest words. For photos, briefly describe people, setting, activity, and objects, and extract readable signs/posters/slides.

If any readable text exists anywhere in the image, is_useful must be true. Logos and wordmarks are useful: set document_type to "logo", put all exact brand text in visible_text, and put the normalized brand/org name in entities. Ads, banners, posters, screenshots, charts, and slides are useful when they contain readable text or meaningful visual context.

Never claim the image is a placeholder or app interface unless a literal placeholder or app UI is actually visible. Do not infer visible text from the filename or from these instructions. Preserve acronyms and capitalization exactly as they appear. Only include text that is visibly printed in the image. If no text is visible, visible_text must be [] rather than ["unknown"], ["none"], or prose. If text is partially uncertain, include your best reading and add "(uncertain)" or an uncertainties note. Avoid generic keywords such as image, attachment, and photo unless they are literally visible or specifically useful.

Keep the output concise: prefer at most 12 visible_text chunks, 10 entities, 10 search_keywords, and 5 uncertainties, while still preserving all important names, titles, dates, numbers, and readable sign/poster text.

Use false for is_useful only for blank/decorative/tracking images or literal placeholders with no useful visible text. Do not invent details."""
        + pdw_block
    )


def _attachment_context_payload(candidate: Mapping[str, Any]) -> dict[str, Any] | None:
    source = str(candidate.get("source") or "").strip()
    parent_id = str(candidate.get("parent_id") or "").strip()
    attachment_id = str(candidate.get("attachment_id") or "").strip()
    occurred_at = candidate.get("occurred_at")
    occurred_at_utc = (
        occurred_at.astimezone(UTC).isoformat()
        if isinstance(occurred_at, datetime)
        else str(occurred_at or "").strip()
    )
    if not any((source, parent_id, attachment_id, occurred_at_utc)):
        return None
    payload: dict[str, Any] = {
        "source": source,
        "parent_id": parent_id,
        "attachment_id": attachment_id,
        "occurred_at_utc": occurred_at_utc,
    }
    lookup_sql = attachment_parent_timeline_lookup_sql(candidate)
    if lookup_sql:
        payload["parent_lookup_sql"] = lookup_sql
    return payload


def attachment_vision_prompt(
    *,
    image_name: str,
    candidate: Mapping[str, Any],
    source_label: str = "attachment",
    instructions: str | None = None,
    context: Mapping[str, Any] | None = None,
) -> str:
    # The image path is given relative to the agent's working directory (the run
    # dir), which is exactly where the inputs/ subdir lives. Image-viewing tools
    # such as codex's view_image receive this string verbatim and do NOT perform
    # shell/env expansion, so advertising "$AGENT_INPUT_DIR/..." led the model to
    # guess the expansion and drop the "inputs/" segment, opening a nonexistent
    # "<workdir>/attachment.jpg". A concrete relative path needs no expansion.
    relative_image_path = f"{DEFAULT_AGENT_INPUTS_DIR_NAME}/{image_name}"
    attachment_context = _attachment_context_payload(candidate)
    has_parent_lookup = "parent_lookup_sql" in (attachment_context or {})
    runtime_notes = [
        "You are running as a one-off CLI agent inside an isolated Docker container.",
        "You MUST actually view the image before producing output; never answer from the filename alone.",
        "The final answer must be valid JSON matching final_output_contract.schema.",
        "The read-only `pdw` CLI is available on PATH for targeted warehouse context lookups "
        + ("(e.g. `pdw sql` with `attachment_context.parent_lookup_sql` or " if has_parent_lookup else "(e.g. ")
        + "`pdw search --priority self,direct,cc '<term>'`).",
    ]
    payload = {
        "task": f"Extract searchable metadata from one {source_label} image.",
        "image": {
            "path": relative_image_path,
            "how_to_view": (
                "Open this exact image path with your image-viewing capability "
                "(codex: the view_image tool; claude: the Read tool) before answering. "
                "The path is relative to your current working directory: pass it "
                "verbatim and do not shorten it to the bare filename or drop the "
                "leading directory."
            ),
            "original_filename": str(candidate.get("filename", "")),
            "original_mime_type": str(candidate.get("mime_type", "")),
        },
        "instructions": instructions or attachment_vision_instructions(source_label),
        "final_output_contract": {
            "format": "Return one JSON object and no prose.",
            "schema": attachment_vision_schema(),
        },
        **({"capture_context": dict(context)} if context else {}),
        **({"attachment_context": attachment_context} if attachment_context else {}),
        "agent_runtime_notes": runtime_notes,
    }
    return json.dumps(payload, sort_keys=True)


def validate_attachment_vision_result(result: Mapping[str, Any]) -> list[str]:
    issues: list[str] = []
    if not isinstance(result.get("is_useful"), bool):
        issues.append("is_useful must be a boolean")
    for key in ("document_type", "summary"):
        if not isinstance(result.get(key), str):
            issues.append(f"{key} must be a string")
    for key in ("visible_text", "entities", "search_keywords", "uncertainties"):
        value = result.get(key)
        if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
            issues.append(f"{key} must be an array of strings")
    if result.get("is_useful") is True and not str(result.get("summary", "")).strip():
        issues.append("summary must not be empty when is_useful is true")
    return issues


def attachment_enrichment_text(result: Mapping[str, Any]) -> str:
    """Compose the searchable text block stored in file_attachment_enrichments.

    Mirrors the previous enrichment layout so timeline search documents stay
    consistent across old and new rows.
    """
    if result.get("is_useful") is not True:
        return ""
    document_type = _clean_str(result.get("document_type"))
    summary = _clean_str(result.get("summary"))
    visible_text = _indexable_lines(result.get("visible_text"), separator="\n")
    entities = _indexable_lines(result.get("entities"), separator=", ")
    search_keywords = _indexable_lines(result.get("search_keywords"), separator=", ")
    uncertainties = _indexable_lines(result.get("uncertainties"), separator="\n")
    return "\n\n".join(
        part
        for part in (
            "AI attachment extraction",
            f"Document type: {document_type}".strip(),
            f"Summary: {summary}".strip(),
            f"Visible text:\n{visible_text}".strip(),
            f"Entities: {entities}".strip(),
            f"Search keywords: {search_keywords}".strip(),
            f"Uncertainties:\n{uncertainties}".strip(),
        )
        if part and not part.endswith(":")
    )


_NON_INDEXABLE_VALUES = {
    "",
    "n a",
    "no readable text",
    "no text",
    "none",
    "not applicable",
    "unknown",
}


def _clean_str(value: Any) -> str:
    return str(value or "").strip()


def _indexable_lines(value: Any, *, separator: str) -> str:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        return ""
    cleaned = []
    for item in value:
        text = str(item).strip()
        normalized = " ".join("".join(c if c.isalnum() else " " for c in text.lower()).split())
        if text and normalized not in _NON_INDEXABLE_VALUES:
            cleaned.append(text)
    return separator.join(cleaned)
