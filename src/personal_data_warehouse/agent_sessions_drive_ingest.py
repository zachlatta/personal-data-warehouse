"""Ingest AI agent session logs into source-owned AI event tables.

Three transports feed the same row schema:

* The CLI tools (Claude Code, Codex, OpenClaw, pi, Muse, Argon) write
  append-only JSONL transcripts that a per-device uploader tails and batches
  into ``agent-sessions/inbox/batches/`` as gzipped JSONL envelopes. This
  module consumes those batches and normalizes each raw line into
  source-owned rows (``base_claude_code.events``, ``base_codex.events``,
  ``base_openclaw.events``, ``base_pi.events``, ``base_muse_code.events``, or
  ``base_argon.events``; lossless ``raw_json`` plus queryable columns),
  then promotes processed batch files into ``agent-sessions/library/``.
  Muse is Meta's Muse coding CLI -- a different tool from Muse,
  Meta's hosted agent below, despite the shared name. Argon is Google's
  Antigravity CLI (``agy``) running Gemini 4 Argon.
* Claude Desktop is polled server-side from claude.ai using a credential pushed
  from the local desktop app. It ships ``claude_desktop_event`` envelopes through
  the same Drive inbox, and ``claude_desktop_event_row`` normalizes them into
  ``base_claude_desktop.events`` rows.
* Muse (Meta's hosted personal agent) runs on its own VM; ``pdw ingest muse``
  runs there, tails ``~/agents/*/sessions/*.jsonl`` into ``muse_event``
  envelopes (``base_muse.events``) and snapshots the agent's persistent
  workspace (memory, goals, feed, generated files) into ``muse_file``
  envelopes (``base_muse.files``) through this same inbox. The chat copies in
  that workspace (``hidden_files/<run>/conversation.md``) become
  ``base_muse.events`` rows for the messages no transcript has.
* ChatGPT (the consumer product) is polled server-side from its backend API,
  which returns each conversation as a node-tree. ``chatgpt_conversation_to_event_rows``
  linearizes that tree into ``base_chatgpt.events`` rows; see
  ``defs/chatgpt_backend_ingest.py``.

The unified raw event surface is ``marts_ai_conversations.events``. The
session-level roll-up (counts, token sums, header) is
``marts_ai_conversations.sessions``, over the stored
``derived_ai_conversations.sessions``: triggers on the event tables recompute
each session this ingest touches, so it stays correct no matter how a
session's lines are split across batches over time, and treats every ``source``
uniformly.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import gzip
import json
import os
import re
import threading
from typing import Any

from personal_data_warehouse.apple_voice_memos_drive_ingest import parse_datetime
from personal_data_warehouse.muse_conversation import (
    MUSE_COPY_ENTRYPOINT,
    TRANSCRIPT_LAG,
    conversation_copy_problem,
    is_conversation_copy,
    messages_not_held,
    parse_conversation_copy,
)
from personal_data_warehouse.objectstore import ObjectListing, ObjectStore
from personal_data_warehouse.schema import LEGACY_CODEX_TOOL_SUBTYPES

OBJECT_PREFIX = "agent-sessions"
INBOX_PREFIX = f"{OBJECT_PREFIX}/inbox/"
LIBRARY_PREFIX = f"{OBJECT_PREFIX}/library/"
BATCH_KIND = "agent_sessions_export_batch"

# Roles that carry conversational content worth surfacing in search_text().
_TEXT_SEARCH_ROLES = ("user", "assistant")


@dataclass(frozen=True)
class AgentSessionsDriveIngestSummary:
    batches_seen: int
    events_written: int
    files_promoted: int
    files_written: int = 0
    codex_rows_renormalized: int = 0
    session_titles_set: int = 0


#: Rows of legacy Codex tool shapes rewritten per ingest run, and per
#: statement. A rewrite re-toasts raw_json and adds the tool output to
#: text/tool_result_json (~16 KB a row for an exec output), so the per-run cap
#: keeps the one-time convergence of ~150k rows to a few hundred MB of WAL an
#: hour rather than one multi-GB burst against the WAL archiver.
CODEX_RENORMALIZE_MAX_ROWS_PER_RUN = int(os.getenv("AGENT_SESSIONS_CODEX_RENORMALIZE_ROWS_PER_RUN", "5000"))
CODEX_RENORMALIZE_BATCH_ROWS = 1000


class AgentSessionsDriveIngestRunner:
    def __init__(
        self,
        *,
        warehouse,
        batch_source: Callable[[], Iterable[Mapping[str, Any]]],
        object_store: ObjectStore | None = None,
        object_store_factory: Callable[[], ObjectStore] | None = None,
        promotion_workers: int = 1,
        logger,
        now: Callable[[], datetime] | None = None,
        codex_renormalize_max_rows: int = CODEX_RENORMALIZE_MAX_ROWS_PER_RUN,
        codex_renormalize_batch_rows: int = CODEX_RENORMALIZE_BATCH_ROWS,
    ) -> None:
        if object_store is not None and object_store_factory is not None:
            raise ValueError("pass only one of object_store or object_store_factory")
        self._warehouse = warehouse
        self._batch_source = batch_source
        self._object_store = object_store
        self._object_store_factory = object_store_factory
        self._promotion_workers = max(1, promotion_workers)
        self._thread_local = threading.local()
        self._logger = logger
        self._now = now or (lambda: datetime.now(tz=UTC))
        self._codex_renormalize_max_rows = max(0, codex_renormalize_max_rows)
        self._codex_renormalize_batch_rows = max(1, codex_renormalize_batch_rows)

    def sync(self) -> AgentSessionsDriveIngestSummary:
        self._warehouse.ensure_agent_sessions_tables()
        ingested_at = self._now()
        batches = list(self._batch_source())
        records = sorted(
            [record for batch in batches for record in batch_records(batch)],
            key=record_exported_at,
        )
        file_records = [record for record in records if record.get("record_type") == MUSE_FILE_RECORD_TYPE]
        title_records = [record for record in records if _is_session_title_record(record)]
        event_records = [
            record
            for record in records
            if record.get("record_type") != MUSE_FILE_RECORD_TYPE and not _is_session_title_record(record)
        ]
        normalized = [record_to_event_row(record, ingested_at=ingested_at) for record in event_records]
        rejected = sum(row is None for row in normalized)
        if rejected:
            self._logger.warning("Dropped %s malformed agent-session records", rejected)
        event_rows = dedupe_rows(
            [row for row in normalized if row is not None],
            ("source", "session_id", "event_uuid"),
        )
        if event_rows:
            self._warehouse.insert_agent_session_events(event_rows)
        file_rows = dedupe_rows(
            [muse_file_row(record, ingested_at=ingested_at) for record in file_records],
            ("account", "path"),
        )
        if file_rows:
            self._warehouse.insert_muse_files(file_rows)
        # After the events, so a transcript that lands in the same run wins. From
        # every record, not file_rows: Muse can write and delete a copy between runs.
        copied_rows = muse_copied_event_rows(
            self._warehouse, file_records, ingested_at=ingested_at, logger=self._logger
        )
        if copied_rows:
            self._warehouse.insert_agent_session_events(copied_rows)
        # After the events: a title names every row of its session, including
        # rows this same run just wrote.
        titles = session_title_updates(title_records)
        titles_set = self._warehouse.set_agent_session_titles(titles, ingested_at=ingested_at) if titles else 0

        promoted = 0
        promote = self._object_store is not None or self._object_store_factory is not None
        if promote:
            if self._promotion_workers == 1 or len(batches) <= 1:
                promoted = sum(self._promote_batch(batch) for batch in batches)
            else:
                with ThreadPoolExecutor(max_workers=self._promotion_workers, thread_name_prefix="agent-sessions-promote") as executor:
                    futures = [executor.submit(self._promote_batch, batch) for batch in batches]
                    promoted = sum(future.result() for future in as_completed(futures))

        renormalized = self._renormalize_legacy_codex_tool_rows(ingested_at)

        self._logger.info(
            "Ingested %s agent-session batches, %s events, %s Muse workspace files, "
            "%s session titles; renormalized %s legacy Codex tool rows",
            len(batches),
            len(event_rows) + len(copied_rows),
            len(file_rows),
            titles_set,
            renormalized,
        )
        return AgentSessionsDriveIngestSummary(
            batches_seen=len(batches),
            events_written=len(event_rows) + len(copied_rows),
            files_promoted=promoted,
            files_written=len(file_rows),
            codex_rows_renormalized=renormalized,
            session_titles_set=titles_set,
        )

    def _renormalize_legacy_codex_tool_rows(self, ingested_at: datetime) -> int:
        """Rewrite stored Codex tool rows the old normalizer left as 'meta'.

        Every row keeps its own line in raw_json and codex_event_row is a pure
        function of (line, session, seq), so history is fixed by re-running
        the current normalizer over what is stored and upserting through the
        normal write path, newest first. The table is the cursor: a rewritten
        row no longer carries a legacy subtype, so the next run resumes where
        this one stopped and the probe is an empty partial-index scan once the
        history has converged. Rewritten rows carry this run's ingested_at,
        which is what makes the timeline re-read the sessions they belong to.
        """
        rewritten = 0
        remaining = self._codex_renormalize_max_rows
        while remaining > 0:
            limit = min(self._codex_renormalize_batch_rows, remaining)
            stored = self._warehouse.legacy_codex_tool_rows(limit=limit)
            if not stored:
                break
            rows = [
                row
                for row in (_renormalize_codex_row(item, ingested_at=ingested_at) for item in stored)
                if row is not None
            ]
            if not rows:
                # Nothing in this batch could be rewritten (an unparseable
                # raw_json): stop rather than fetch the same rows forever.
                self._logger.warning(
                    "Could not renormalize %s legacy Codex tool rows; leaving them for inspection",
                    len(stored),
                )
                break
            self._warehouse.insert_agent_session_events(rows)
            rewritten += len(rows)
            remaining -= len(stored)
            if len(stored) < limit:
                break
        return rewritten

    def _promote_batch(self, batch: Mapping[str, Any]) -> int:
        return promote_batch(self._object_store_for_thread(), batch)

    def _object_store_for_thread(self) -> ObjectStore:
        if self._object_store is not None:
            return self._object_store
        store = getattr(self._thread_local, "object_store", None)
        if store is None:
            if self._object_store_factory is None:
                raise RuntimeError("object_store_factory is not configured")
            store = self._object_store_factory()
            self._thread_local.object_store = store
        return store


# --- batch plumbing ---------------------------------------------------------


def iter_batch_payloads(*, object_store: ObjectStore, stage: str = "inbox") -> Iterable[Mapping[str, Any]]:
    for listing in object_store.list_objects(kind=BATCH_KIND, stage=stage):
        records = list(load_jsonl_gz_object(object_store, listing.ref))
        yield {
            "schema_version": 1,
            "source": "agent_sessions",
            "batch_file": stored_file_context(
                storage_key=batch_storage_key(listing=listing, stage=stage),
                listing=listing,
                extra={"content_sha256": str(listing.app_properties.get("content_sha256", ""))},
            ),
            "records": records,
        }


def has_batch_payloads(*, object_store: ObjectStore, stage: str = "inbox") -> bool:
    return object_store.find_object(kind=BATCH_KIND, stage=stage) is not None


def load_jsonl_gz_object(object_store: ObjectStore, ref: Mapping[str, Any]) -> Iterable[Mapping[str, Any]]:
    content = gzip.decompress(object_store.get_object(ref)).decode("utf-8")
    for line in content.splitlines():
        if not line.strip():
            continue
        payload = json.loads(line)
        if isinstance(payload, Mapping):
            yield payload


def batch_records(batch: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    records = batch.get("records", [])
    return [record for record in records if isinstance(record, Mapping)]


def promote_batch(object_store: ObjectStore, batch: Mapping[str, Any]) -> int:
    batch_file = nested_mapping(batch, "batch_file")
    file_id = str(batch_file.get("storage_file_id", ""))
    source_key = str(batch_file.get("storage_key", ""))
    target_key = library_storage_key(source_key)
    if not file_id or not target_key or target_key == source_key:
        return 0
    object_store.move_object(batch_file, new_object_key=target_key)
    return 1


def dedupe_rows(rows: list[dict[str, Any]], key_columns: tuple[str, ...]) -> list[dict[str, Any]]:
    """Collapse rows sharing key_columns, keeping the newest (last) row per key.

    Records arrive sorted oldest-first, so a later batch re-uploading the same
    immutable transcript line simply overwrites the earlier copy.
    """
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        by_key[tuple(row.get(column) for column in key_columns)] = row
    return list(by_key.values())


def record_exported_at(record: Mapping[str, Any]) -> datetime:
    return parse_datetime(str(record.get("exported_at", "")))


# --- normalization ----------------------------------------------------------


def record_to_event_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any] | None:
    """One stored event row for an uploaded line, or None for a record a
    source's builder rejects (an Argon run export that is not one)."""
    payload = record.get("record")
    payload = payload if isinstance(payload, Mapping) else {}
    tool = str(payload.get("tool") or _tool_from_record_type(record))
    session_id = str(payload.get("session_id", ""))
    seq = int(payload.get("seq", 0) or 0)
    line = payload.get("line")
    line = line if isinstance(line, Mapping) else {}
    account = str(record.get("account", ""))
    device = str(record.get("device", ""))
    session = payload.get("session")
    session = session if isinstance(session, Mapping) else {}
    if tool in _SESSION_AWARE_ROW_BUILDERS:
        return _SESSION_AWARE_ROW_BUILDERS[tool](
            line,
            session_id=session_id,
            account=account,
            device=device,
            seq=seq,
            ingested_at=ingested_at,
            session=session,
        )
    builder = _EVENT_ROW_BUILDERS.get(tool, claude_code_event_row)
    return builder(
        line,
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        ingested_at=ingested_at,
    )


def _renormalize_codex_row(stored: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any] | None:
    """Re-run codex_event_row over a stored row's own line; None if unusable."""
    try:
        line = json.loads(str(stored.get("raw_json") or ""))
    except ValueError:
        return None
    if not isinstance(line, Mapping):
        return None
    session_id = str(stored.get("session_id", ""))
    row = codex_event_row(
        line,
        session_id=session_id,
        account=str(stored.get("account", "")),
        device=str(stored.get("device", "")),
        seq=int(stored.get("seq", 0) or 0),
        ingested_at=ingested_at,
        session={"title": str(stored.get("session_title") or "")},
    )
    # Same primary key or nothing: a rewrite must land on the row it came from.
    if row["event_uuid"] != str(stored.get("event_uuid", "")) or row["subtype"] in LEGACY_CODEX_TOOL_SUBTYPES:
        return None
    return row


#: A record that names a stored session rather than adding a line to it:
#: ``<tool>_session_title`` with ``record: {tool, session_id, title}``. The
#: Codex uploader ships one whenever a thread's name in Codex's
#: ``session_index.jsonl`` differs from the one it last shipped.
SESSION_TITLE_RECORD_SUFFIX = "_session_title"


def _is_session_title_record(record: Mapping[str, Any]) -> bool:
    return str(record.get("record_type", "")).endswith(SESSION_TITLE_RECORD_SUFFIX)


def session_title_updates(records: Iterable[Mapping[str, Any]]) -> dict[tuple[str, str], str]:
    """``{(source, session_id): title}`` from title records, the last one per
    session winning (records arrive sorted by ``exported_at``). A record with
    no session id or an empty title names nothing."""
    titles: dict[tuple[str, str], str] = {}
    for record in records:
        payload = record.get("record")
        payload = payload if isinstance(payload, Mapping) else {}
        record_type = str(record.get("record_type", ""))
        source = str(payload.get("tool") or record_type[: -len(SESSION_TITLE_RECORD_SUFFIX)])
        session_id = str(payload.get("session_id", "") or "")
        title = str(payload.get("title", "") or "").strip()
        if source in (ARGON_SOURCE, "antigravity") and argon_run_session_ids(session_id) is not None:
            # A run export's only metadata is its name (argon_record_row).
            continue
        if source and session_id and title:
            titles[(source, session_id)] = title
    return titles


def _tool_from_record_type(record: Mapping[str, Any]) -> str:
    record_type = str(record.get("record_type", ""))
    return record_type[: -len("_event")] if record_type.endswith("_event") else record_type


def _base_row(
    *,
    source: str,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    line: Mapping[str, Any],
    event_uuid: str,
    occurred_at: datetime,
    ingested_at: datetime,
) -> dict[str, Any]:
    return {
        "source": source,
        "session_id": session_id,
        "event_uuid": event_uuid,
        "account": account,
        "device": device,
        "seq": seq,
        "occurred_at": occurred_at,
        "role": "meta",
        "event_type": str(line.get("type", "")),
        "subtype": "",
        "parent_uuid": "",
        "turn_id": "",
        "model": "",
        "cwd": "",
        "git_branch": "",
        "git_commit": "",
        "repo_url": "",
        "cli_version": "",
        "entrypoint": "",
        "session_title": "",
        "text": "",
        "tool_name": "",
        "tool_input_json": "",
        "tool_result_json": "",
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_tokens": 0,
        "cache_creation_tokens": 0,
        "is_sidechain": 0,
        "raw_json": raw_json(line),
        "ingested_at": ingested_at,
        "sync_version": sync_version(ingested_at),
    }


def claude_code_event_row(
    line: Mapping[str, Any],
    *,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
) -> dict[str, Any]:
    event_type = str(line.get("type", ""))
    uuid = str(line.get("uuid") or f"{session_id}#{seq}")
    row = _base_row(
        source="claude_code",
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        line=line,
        event_uuid=uuid,
        occurred_at=parse_datetime(str(line.get("timestamp", ""))),
        ingested_at=ingested_at,
    )
    row["parent_uuid"] = str(line.get("parentUuid") or "")
    row["cwd"] = str(line.get("cwd", ""))
    row["git_branch"] = str(line.get("gitBranch", ""))
    row["cli_version"] = str(line.get("version", ""))
    row["entrypoint"] = str(line.get("entrypoint", ""))
    row["is_sidechain"] = int(bool(line.get("isSidechain", False)))

    message = line.get("message") if isinstance(line.get("message"), Mapping) else {}

    if event_type == "user":
        row["role"] = "user"
        content = message.get("content")
        if isinstance(content, str):
            row["subtype"] = "message"
            row["text"] = content
        elif isinstance(content, list):
            if any(isinstance(block, Mapping) and block.get("type") == "tool_result" for block in content):
                row["role"] = "tool"
                row["subtype"] = "tool_result"
                row["text"] = _join_text_blocks(content, text_types=("tool_result",))
                row["tool_result_json"] = raw_json({"content": content})
                # The tool_use id the result answers, so a consumer can pair
                # call and result by id rather than by adjacency: Claude Code
                # issues parallel tool calls, and measured on 2026-09-22 a
                # lead()-by-seq pairing missed the result of 26% of pdw
                # search calls and nearly every proxied MCP call.
                row["turn_id"] = next(
                    (
                        str(block.get("tool_use_id") or "")
                        for block in content
                        if isinstance(block, Mapping) and block.get("type") == "tool_result"
                    ),
                    "",
                )
            else:
                row["subtype"] = "message"
                row["text"] = _join_text_blocks(content)
    elif event_type == "assistant":
        row["role"] = "assistant"
        row["model"] = str(message.get("model", ""))
        content = message.get("content") if isinstance(message.get("content"), list) else []
        row["text"] = _join_text_blocks(content)
        tool_block = next(
            (block for block in content if isinstance(block, Mapping) and block.get("type") == "tool_use"),
            None,
        )
        if tool_block is not None:
            row["subtype"] = "tool_use"
            row["tool_name"] = str(tool_block.get("name", ""))
            row["tool_input_json"] = raw_json(tool_block.get("input", {}))
            # The id its tool_result row carries as turn_id: the pair key.
            row["turn_id"] = str(tool_block.get("id", ""))
        elif row["text"]:
            row["subtype"] = "message"
        else:
            row["subtype"] = "thinking"
        _apply_token_usage(row, message.get("usage"))
    elif event_type == "system":
        row["role"] = "system"
        row["subtype"] = str(line.get("subtype", ""))
    elif event_type in ("ai-title", "summary"):
        row["session_title"] = str(line.get("aiTitle") or line.get("summary") or "")

    return row


def claude_desktop_event_row(
    line: Mapping[str, Any],
    *,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
) -> dict[str, Any]:
    """Normalize one Claude Desktop (claude.ai) conversation line.

    The uploader emits a synthetic ``conversation`` header line per conversation
    followed by one ``message`` line per turn (the raw claude.ai message tagged
    with ``type="message"``). A message's ``content`` is a list of typed blocks
    (``text``/``thinking``/``tool_use``/``tool_result``); the human-or-assistant
    ``sender`` maps to the row role. claude.ai returns the model at the
    conversation level only, so the uploader copies it onto assistant messages.
    """
    event_type = str(line.get("type", ""))

    if event_type == "conversation":
        row = _base_row(
            source="claude_desktop",
            session_id=session_id,
            account=account,
            device=device,
            seq=seq,
            line=line,
            event_uuid=str(line.get("uuid") or f"{session_id}#{seq}"),
            occurred_at=parse_datetime(str(line.get("created_at", ""))),
            ingested_at=ingested_at,
        )
        row["event_type"] = "conversation"
        row["session_title"] = str(line.get("name") or "")
        row["model"] = str(line.get("model") or "")
        return row

    row = _base_row(
        source="claude_desktop",
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        line=line,
        event_uuid=str(line.get("uuid") or f"{session_id}#{seq}"),
        occurred_at=parse_datetime(str(line.get("created_at", ""))),
        ingested_at=ingested_at,
    )
    if event_type != "message":
        return row

    row["parent_uuid"] = str(line.get("parent_message_uuid") or "")
    sender = str(line.get("sender", ""))
    content = line.get("content")

    if sender == "human":
        row["role"] = "user"
        row["subtype"] = "message"
        row["text"] = _claude_desktop_text(line)
    elif sender == "assistant":
        row["role"] = "assistant"
        row["model"] = str(line.get("model") or "")
        row["text"] = _claude_desktop_text(line)
        tool_block = _claude_desktop_block(content, "tool_use")
        if tool_block is not None:
            row["subtype"] = "tool_use"
            row["tool_name"] = str(tool_block.get("name", ""))
            row["tool_input_json"] = _as_json_text(tool_block.get("input"))
            row["turn_id"] = str(tool_block.get("id", ""))
        elif row["text"]:
            row["subtype"] = "message"
        else:
            row["subtype"] = "thinking"
    else:
        row["role"] = "meta"
        row["subtype"] = sender

    return row


def _claude_desktop_text(line: Mapping[str, Any]) -> str:
    """Conversational text of a claude.ai message: its ``text`` content blocks,
    falling back to the flattened top-level ``text`` the API also returns, then
    any attachment-extracted text so uploaded docs stay searchable."""
    content = line.get("content")
    text = _join_text_blocks(content, text_types=("text",))
    if not text:
        text = str(line.get("text") or "")
    extracted = _claude_desktop_attachment_text(line.get("attachments"))
    if extracted:
        text = f"{text}\n{extracted}" if text else extracted
    return text


def _claude_desktop_attachment_text(attachments: Any) -> str:
    if not isinstance(attachments, list):
        return ""
    parts: list[str] = []
    for attachment in attachments:
        if not isinstance(attachment, Mapping):
            continue
        extracted = attachment.get("extracted_content")
        if isinstance(extracted, str) and extracted.strip():
            parts.append(extracted)
    return "\n".join(parts)


def _claude_desktop_block(content: Any, block_type: str) -> Mapping[str, Any] | None:
    if not isinstance(content, list):
        return None
    return next(
        (block for block in content if isinstance(block, Mapping) and block.get("type") == block_type),
        None,
    )


def codex_event_row(
    line: Mapping[str, Any],
    *,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
    session: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    payload = line.get("payload") if isinstance(line.get("payload"), Mapping) else {}
    row = _base_row(
        source="codex",
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        line=line,
        event_uuid=f"{session_id}#{seq}",
        occurred_at=parse_datetime(str(line.get("timestamp", ""))),
        ingested_at=ingested_at,
    )
    # No rollout line names the thread; the uploader reads the name Codex
    # keeps in session_index.jsonl and ships it as session.title.
    row["session_title"] = str((session or {}).get("title", "") or "")
    line_type = str(line.get("type", ""))

    if line_type == "session_meta":
        git = payload.get("git") if isinstance(payload.get("git"), Mapping) else {}
        row["cwd"] = str(payload.get("cwd", ""))
        row["git_branch"] = str(git.get("branch", ""))
        row["git_commit"] = str(git.get("commit_hash", ""))
        row["repo_url"] = str(git.get("repository_url", ""))
        row["cli_version"] = str(payload.get("cli_version", ""))
        row["entrypoint"] = str(payload.get("originator", ""))
        row["model"] = str(payload.get("model_provider", ""))
    elif line_type == "turn_context":
        row["model"] = str(payload.get("model", ""))
        row["cwd"] = str(payload.get("cwd", ""))
        row["turn_id"] = str(payload.get("turn_id", ""))
    elif line_type == "response_item":
        _apply_codex_response_item(row, payload)
    elif line_type == "event_msg":
        row["subtype"] = str(payload.get("type", ""))
        row["turn_id"] = str(payload.get("turn_id", ""))
        if payload.get("type") == "token_count":
            # Codex reports per-turn usage under info.last_token_usage; summing
            # the "last" values across events yields the session total (summing
            # "total" would double-count the running cumulative).
            info = payload.get("info") if isinstance(payload.get("info"), Mapping) else {}
            _apply_token_usage(row, info.get("last_token_usage"))
        else:
            _apply_token_usage(row, payload.get("usage"))

    return row


def _apply_codex_response_item(row: dict[str, Any], payload: Mapping[str, Any]) -> None:
    item_type = str(payload.get("type", ""))
    row["subtype"] = item_type
    if item_type == "message":
        row["role"] = _codex_role(str(payload.get("role", "")))
        row["subtype"] = "message"
        row["text"] = _join_text_blocks(payload.get("content"))
    elif item_type == "function_call":
        row["role"] = "assistant"
        row["subtype"] = "tool_use"
        row["tool_name"] = str(payload.get("name", ""))
        row["tool_input_json"] = _as_json_text(payload.get("arguments"))
        row["turn_id"] = str(payload.get("call_id", ""))
    elif item_type == "function_call_output":
        row["role"] = "tool"
        row["subtype"] = "tool_result"
        row["text"] = _stringify(payload.get("output"))
        row["tool_result_json"] = _as_json_text(payload.get("output"))
        row["turn_id"] = str(payload.get("call_id", ""))
    elif item_type == "custom_tool_call":
        # Codex's custom (free-form input) tools. Since mid-2026 nearly every
        # tool runs through one of them: `exec`, whose input is a small JS
        # program that may call several inner tools (tools.exec_command,
        # tools.mcp__skills__skill_read, ...), and `apply_patch`. The call row
        # names the custom tool, as a function_call row names its function;
        # the inner calls are listed inside tool_input_json.
        name = str(payload.get("name", ""))
        row["role"] = "assistant"
        row["subtype"] = "tool_use"
        row["tool_name"] = name
        row["tool_input_json"] = raw_json(_codex_custom_tool_input(name, payload.get("input")))
        row["turn_id"] = str(payload.get("call_id", ""))
    elif item_type == "custom_tool_call_output":
        output = payload.get("output")
        text = _codex_output_text(output)
        row["role"] = "tool"
        row["subtype"] = "tool_result"
        row["text"] = text
        row["tool_result_json"] = raw_json(
            {
                "output": output,
                "exit_codes": _codex_exit_codes(text),
                "truncated": "Warning: truncated output" in text,
            }
        )
        row["turn_id"] = str(payload.get("call_id", ""))
    elif item_type == "web_search_call":
        # Hosted tool: the call carries what it did and no output row follows.
        row["role"] = "assistant"
        row["subtype"] = "tool_use"
        row["tool_name"] = "web_search"
        row["tool_input_json"] = _as_json_text(payload.get("action"))
    elif item_type == "tool_search_call":
        row["role"] = "assistant"
        row["subtype"] = "tool_use"
        row["tool_name"] = "tool_search"
        row["tool_input_json"] = _as_json_text(payload.get("arguments"))
        row["turn_id"] = str(payload.get("call_id", ""))
    elif item_type == "tool_search_output":
        tools = payload.get("tools") if isinstance(payload.get("tools"), list) else []
        row["role"] = "tool"
        row["subtype"] = "tool_result"
        row["text"] = "\n".join(
            str(tool.get("name", "")) for tool in tools if isinstance(tool, Mapping) and tool.get("name")
        )
        row["tool_result_json"] = raw_json({"tools": tools})
        row["turn_id"] = str(payload.get("call_id", ""))
    elif item_type == "image_generation_call":
        # The generated image is base64 in `result`; it stays in raw_json only.
        row["role"] = "assistant"
        row["subtype"] = "tool_use"
        row["tool_name"] = "image_generation"
        row["tool_input_json"] = raw_json(
            {"revised_prompt": payload["revised_prompt"]} if payload.get("revised_prompt") else {}
        )
    elif item_type == "reasoning":
        row["role"] = "assistant"
        row["subtype"] = "thinking"


# An inner tool call inside a Codex `exec` script: `tools.<name>(`.
_CODEX_INNER_TOOL_RE = re.compile(r"\btools\.([A-Za-z_$][\w$]*)\s*\(")
# The start of a `cmd` argument, as a bare or quoted object key.
_CODEX_CMD_KEY_RE = re.compile(r"""(?:\bcmd|"cmd"|'cmd')\s*:\s*(?=["'`])""")
_CODEX_PATCH_FILE_RE = re.compile(r"^\*\*\* (?:Add|Update|Delete) File: (.+?)\s*$", re.MULTILINE)
# exit_code in an exec_command result chunk's header, i.e. before its
# "output" field, so an exit_code inside some command's own output (which is
# JSON-escaped within the chunk) never counts.
_CODEX_EXIT_CODE_RE = re.compile(
    r'\{"chunk_id"\s*:\s*"[^"]*"(?:\s*,\s*"(?!output")[a-z_]+"\s*:\s*[^,"{}\[\]]*)*'
    r'\s*,\s*"exit_code"\s*:\s*(-?\d+)'
)
_JS_SIMPLE_ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f", "v": "\v", "0": "\0"}


def _codex_custom_tool_input(name: str, tool_input: Any) -> dict[str, Any]:
    """tool_input_json for a Codex custom tool call.

    ``input`` is the call's free-form text verbatim. An ``exec`` script also
    gets ``tools`` (the distinct inner tools it calls, in first-call order) and
    ``commands`` (every ``cmd`` string literal it passes, decoded), so "which
    sessions ran X" is an array lookup instead of a regex over JavaScript. An
    ``apply_patch`` call gets the ``files`` it adds, updates or deletes.
    Extraction is best-effort over literals: a command built at runtime from
    a variable is only in ``input``.
    """
    text = tool_input if isinstance(tool_input, str) else _stringify(tool_input)
    result: dict[str, Any] = {"input": text}
    if name == "exec":
        result["tools"] = list(dict.fromkeys(_CODEX_INNER_TOOL_RE.findall(text)))
        result["commands"] = _js_cmd_literals(text)
    elif name == "apply_patch":
        result["files"] = _CODEX_PATCH_FILE_RE.findall(text)
    return result


def _js_cmd_literals(script: str) -> list[str]:
    commands: list[str] = []
    for match in _CODEX_CMD_KEY_RE.finditer(script):
        literal = _js_string_literal(script, match.end())
        if literal is not None:
            commands.append(literal)
    return commands


def _js_string_literal(source: str, start: int) -> str | None:
    """Decode the JS string literal opening at ``source[start]``.

    Handles '...', "..." and `...` with the common escapes. A template
    literal's ``${...}`` placeholders are kept verbatim. Returns None for an
    unterminated literal.
    """
    quote = source[start]
    out: list[str] = []
    index = start + 1
    while index < len(source):
        char = source[index]
        if char == quote:
            return "".join(out)
        if char == "\\" and index + 1 < len(source):
            nxt = source[index + 1]
            if nxt == "u" and source[index + 2 : index + 3] == "{":
                end = source.find("}", index + 3)
                if end != -1:
                    try:
                        out.append(chr(int(source[index + 3 : end], 16)))
                        index = end + 1
                        continue
                    except ValueError:
                        pass
            if nxt == "u":
                digits = source[index + 2 : index + 6]
                try:
                    out.append(chr(int(digits, 16)))
                    index += 6
                    continue
                except ValueError:
                    pass
            if nxt == "x":
                digits = source[index + 2 : index + 4]
                try:
                    out.append(chr(int(digits, 16)))
                    index += 4
                    continue
                except ValueError:
                    pass
            if nxt == "\n":
                # A line continuation contributes nothing.
                index += 2
                continue
            out.append(_JS_SIMPLE_ESCAPES.get(nxt, nxt))
            index += 2
            continue
        out.append(char)
        index += 1
    return None


def _codex_output_text(output: Any) -> str:
    """A custom tool output is a string or a list of ``{type, text}`` items."""
    if isinstance(output, list):
        return "".join(
            str(item.get("text", "")) if isinstance(item, Mapping) else _stringify(item) for item in output
        )
    return _stringify(output)


def _codex_exit_codes(text: str) -> list[int]:
    """Exit codes of the inner exec_command calls, in order.

    An exec_command result is a JSON chunk (``{"chunk_id":..,"exit_code":..,
    "output":..}``) inside the output text; a script can make several.
    """
    return [int(code) for code in _CODEX_EXIT_CODE_RE.findall(text)]


def _codex_role(role: str) -> str:
    if role in ("user", "assistant"):
        return role
    if role in ("developer", "system", "tool"):
        return "system" if role != "tool" else "tool"
    return "meta"


def openclaw_event_row(
    line: Mapping[str, Any],
    *,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
) -> dict[str, Any]:
    """Normalize one line of an OpenClaw "<sessionId>.jsonl" transcript.

    OpenClaw writes one JSON object per line: a ``session`` header, then a
    ``message`` per turn whose nested ``message`` carries ``role``
    (``user``/``assistant``/``toolResult``), string-or-block ``content``, and —
    on assistant turns — ``model``, ``provider`` and a ``usage`` token block.
    """
    event_type = str(line.get("type", ""))
    uuid = str(line.get("id") or f"{session_id}#{seq}")
    row = _base_row(
        source="openclaw",
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        line=line,
        event_uuid=uuid,
        occurred_at=parse_datetime(str(line.get("timestamp", ""))),
        ingested_at=ingested_at,
    )
    row["parent_uuid"] = str(line.get("parentId") or "")

    if event_type == "session":
        row["cwd"] = str(line.get("cwd", ""))
        row["cli_version"] = str(line.get("version", ""))
        return row

    if event_type != "message":
        return row

    message = line.get("message") if isinstance(line.get("message"), Mapping) else {}
    role = str(message.get("role", ""))
    content = message.get("content")

    if role == "user":
        row["role"] = "user"
        row["subtype"] = "message"
        row["text"] = _openclaw_text(content)
    elif role == "assistant":
        row["role"] = "assistant"
        row["model"] = str(message.get("model", ""))
        row["entrypoint"] = str(message.get("provider", ""))
        row["text"] = _openclaw_text(content)
        tool_block = _openclaw_block(content, "toolCall")
        if tool_block is not None:
            row["subtype"] = "tool_use"
            row["tool_name"] = str(tool_block.get("name", ""))
            row["tool_input_json"] = _as_json_text(
                tool_block.get("arguments") if tool_block.get("arguments") is not None else tool_block.get("input")
            )
            row["turn_id"] = str(tool_block.get("id", ""))
        elif row["text"]:
            row["subtype"] = "message"
        else:
            row["subtype"] = "thinking"
        _apply_openclaw_usage(row, message.get("usage"))
    elif role == "toolResult":
        row["role"] = "tool"
        row["subtype"] = "tool_result"
        row["tool_name"] = str(message.get("toolName", ""))
        row["turn_id"] = str(message.get("toolCallId", ""))
        row["text"] = _openclaw_tool_result_text(content)
        row["tool_result_json"] = raw_json({"content": content}) if content is not None else ""
    else:
        row["role"] = "meta"
        row["subtype"] = role

    return row


# --- Muse (Meta's hosted personal agent) -------------------------------------

MUSE_FILE_RECORD_TYPE = "muse_file"

# The one item source that carries words Zach typed into a Muse chat. Muse
# writes its own background loops -- self-improvement runs, the hourly feed,
# cron workers, verification workers, onboarding scripts -- on the SAME user
# channel, each tagged with its own ``source``; counting those as user turns
# would file hundreds of machine prompts a day as 'self' on the timeline.
_MUSE_TYPED_SOURCE = "runtime"


def muse_event_row(
    line: Mapping[str, Any],
    *,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
    session: Mapping[str, Any],
) -> dict[str, Any]:
    """Normalize one line of a Muse ``~/agents/<agent>/sessions/<id>.jsonl``.

    A transcript is a ``session_header``, then ``item`` lines -- each an
    OpenAI-Responses-shaped ``item`` (``message``/``message_parts`` with a
    role, ``thinking``, ``commentary_text``, ``function_call``,
    ``function_call_output``) tagged with the Muse ``source`` that produced it
    -- plus ``compaction_checkpoint`` lines carrying a written summary of the
    conversation so far. ``session`` is what the uploader read from the file's
    opening item and ``sessions.json``: whether this is a subagent (and whose),
    which loop opened it, and the model serving it; no single line says so.
    """
    line_type = str(line.get("type", ""))
    kind = str(session.get("kind", ""))
    subagent = kind == "subagent"
    if line_type == "item":
        uuid = f"{session_id}#{_int(line.get('seq'))}"
    elif line_type == "compaction_checkpoint":
        uuid = f"{session_id}#compaction-{_int(line.get('compaction_id'))}"
    elif line_type == "session_header":
        uuid = f"{session_id}#header"
    else:
        uuid = f"{session_id}#line-{seq}"
    row = _base_row(
        source="muse",
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        line=line,
        event_uuid=uuid,
        occurred_at=_muse_time(line.get("created_at")),
        ingested_at=ingested_at,
    )
    row["entrypoint"] = str(session.get("opening_source", ""))
    row["is_sidechain"] = 1 if subagent else 0
    row["parent_uuid"] = str(session.get("requester_agent_id", "")) if subagent else ""
    model = str(session.get("model", ""))

    if line_type == "session_header":
        row["subtype"] = "session_header"
        return row
    if line_type == "compaction_checkpoint":
        row["subtype"] = "compaction"
        row["text"] = str(line.get("summary", ""))
        return row
    if line_type != "item":
        return row

    item_source = str(line.get("source", ""))
    body = line.get("item") if isinstance(line.get("item"), Mapping) else {}
    item_type = str(body.get("type", ""))
    row["event_type"] = item_type
    if item_type in ("message", "message_parts"):
        role = str(body.get("role", ""))
        text = str(body.get("text", "")) if item_type == "message" else _muse_parts_text(body.get("parts"))
        row["text"] = text
        row["subtype"] = "message"
        if role == "assistant":
            row["role"] = "assistant"
            row["model"] = model
        elif role == "user":
            typed = (
                item_source == _MUSE_TYPED_SOURCE
                and not subagent
                and not text.lstrip().startswith("[Subagent Context]")
            )
            if typed:
                row["role"] = "user"
            else:
                row["role"] = "system"
                row["subtype"] = item_source or "injected"
        else:
            row["role"] = "system"
            row["subtype"] = role or "message"
    elif item_type == "commentary_text":
        row["role"] = "assistant"
        row["subtype"] = "commentary"
        row["text"] = str(body.get("text", ""))
        row["model"] = model
    elif item_type == "thinking":
        # Reasoning stays in raw_json only, as for every other agent source:
        # it is not what the agent said, so it is not search text.
        row["role"] = "assistant"
        row["subtype"] = "thinking"
        row["model"] = model
    elif item_type == "function_call":
        row["role"] = "assistant"
        row["subtype"] = "tool_use"
        row["tool_name"] = str(body.get("name", ""))
        row["tool_input_json"] = _as_json_text(body.get("arguments"))
        row["turn_id"] = str(body.get("call_id", ""))
        row["model"] = model
    elif item_type == "function_call_output":
        row["role"] = "tool"
        row["subtype"] = "tool_result"
        row["text"] = _stringify(body.get("output"))
        row["tool_result_json"] = raw_json(
            {key: body.get(key) for key in ("output", "success", "metadata") if key in body}
        )
        row["turn_id"] = str(body.get("call_id", ""))
    else:
        row["subtype"] = item_type
    return row


def _muse_time(value: Any) -> datetime:
    """A Muse timestamp, which is ISO text on most lines and epoch seconds on some.

    Never raises: this runs inside the one ingest pass every agent-session
    provider shares, and on 2026-09-29 a single ``"1790624108.0"`` failed that
    pass -- stalling Claude Code, Codex and OpenClaw along with Muse. An
    unreadable value is the epoch, the warehouse's "absent".
    """
    if isinstance(value, bool):
        return parse_datetime("")
    if isinstance(value, (int, float)):
        seconds = float(value)
    elif isinstance(value, str) and value.strip():
        text = value.strip()
        try:
            seconds = float(text)
        except ValueError:
            try:
                return parse_datetime(text)
            except ValueError:
                return parse_datetime("")
    else:
        return parse_datetime("")
    if seconds > 1e11:  # milliseconds
        seconds /= 1000.0
    try:
        return datetime.fromtimestamp(seconds, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return parse_datetime("")


def _muse_parts_text(parts: Any) -> str:
    if not isinstance(parts, list):
        return ""
    chunks: list[str] = []
    for part in parts:
        if not isinstance(part, Mapping):
            continue
        if part.get("type") == "text":
            chunks.append(str(part.get("text", "")))
        elif part.get("type") == "file_ref":
            name = part.get("path") or part.get("name") or part.get("file_id") or ""
            chunks.append(f"[file: {name}]")
    return "\n".join(chunk for chunk in chunks if chunk)


def muse_file_row(record: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
    """One Muse workspace file's current state (``base_muse.files``).

    Keyed by (account, path): the table is the workspace as it stands, a path
    the uploader no longer finds is a tombstone (``is_deleted = 1``) rather
    than a missing row. Text files carry their content inline; everything else
    carries the object-store pointer the uploader got back for its bytes.
    """
    payload = nested_mapping(record, "record")
    path = str(payload.get("path", ""))
    directory, _, filename = path.rpartition("/")
    deleted = bool(payload.get("deleted"))
    return {
        "account": str(record.get("account", "")),
        "path": path,
        "directory": directory,
        "filename": filename,
        "device": str(record.get("device", "")),
        "content_sha256": str(payload.get("content_sha256", "")),
        "size_bytes": _int(payload.get("size_bytes")),
        "modified_at": _muse_time(payload.get("modified_at")),
        "mime_type": str(payload.get("mime_type", "")),
        "is_text": 1 if payload.get("is_text") else 0,
        "content_text": str(payload.get("content_text", "")) if not deleted else "",
        "storage_backend": str(payload.get("storage_backend", "")),
        "storage_key": str(payload.get("storage_key", "")),
        "storage_file_id": str(payload.get("storage_file_id", "")),
        "storage_url": str(payload.get("storage_url", "")),
        "is_deleted": 1 if deleted else 0,
        "deleted_at": ingested_at if deleted else parse_datetime(""),
        "exported_at": record_exported_at(record),
        "ingested_at": ingested_at,
        "sync_version": sync_version(ingested_at),
    }


def muse_copied_event_rows(
    warehouse, file_records: Iterable[Mapping[str, Any]], *, ingested_at: datetime, logger
) -> list[dict[str, Any]]:
    """``base_muse.events`` rows for the chat messages only a copy has.

    ``file_records`` are ``muse_file`` envelopes, oldest first. A message keeps
    its key in every copy, so tomorrow's copy rewrites today's row; one a stored
    transcript already has is left out, and so is a cut text whose whole text
    is known. See ``muse_conversation``.
    """
    by_uuid: dict[str, dict[str, Any]] = {}
    for record in file_records:
        payload = nested_mapping(record, "record")
        path = str(payload.get("path", ""))
        if payload.get("deleted") or not is_conversation_copy(path):
            continue
        content = str(payload.get("content_text", ""))
        messages = parse_conversation_copy(content)
        problem = conversation_copy_problem(content, messages)
        if problem:
            logger.warning("Muse chat copy %s: %s", path, problem)
        if not messages:
            continue
        account = str(record.get("account", ""))
        held = warehouse.muse_transcript_rows_between(
            account=account,
            start=min(message.at for message in messages),
            end=max(message.at for message in messages) + TRANSCRIPT_LAG,
        )
        for message in messages_not_held(messages, held):
            line = {
                "type": MUSE_COPY_ENTRYPOINT,
                "chat_id": message.chat_id,
                "message_id": message.message_id,
                "label": message.label,
                "truncated": message.truncated,
                "path": path,
                "copied_at": str(payload.get("modified_at", "")),
                "copy_problem": problem,
            }
            row = _base_row(
                source="muse",
                session_id=message.chat_id,
                account=account,
                device=str(record.get("device", "")),
                seq=message.seq,
                line=line,
                event_uuid=f"{message.chat_id}#copy-{message.message_id}",
                occurred_at=message.at,
                ingested_at=ingested_at,
            )
            row["role"] = message.label if message.label in ("user", "assistant") else "system"
            row["event_type"] = "message"
            row["subtype"] = "message_truncated" if message.truncated else "message"
            row["entrypoint"] = MUSE_COPY_ENTRYPOINT
            row["session_title"] = f"Muse {message.chat_title} (partial copy)"
            row["text"] = message.text
            if message.truncated and by_uuid.get(row["event_uuid"], row)["subtype"] == "message":
                continue
            by_uuid[row["event_uuid"]] = row
    cut = [uuid for uuid, row in by_uuid.items() if row["subtype"] == "message_truncated"]
    if cut:
        for uuid in warehouse.muse_whole_copied_messages(cut):
            del by_uuid[uuid]
    return list(by_uuid.values())


def pi_event_row(
    line: Mapping[str, Any],
    *,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
) -> dict[str, Any]:
    """Normalize one pi coding-agent session JSONL line."""
    event_type = str(line.get("type", ""))
    row = _base_row(
        source="pi",
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        line=line,
        event_uuid=str(line.get("id") or f"{session_id}#{seq}"),
        occurred_at=parse_datetime(str(line.get("timestamp", ""))),
        ingested_at=ingested_at,
    )
    row["parent_uuid"] = str(line.get("parentId") or "")

    if event_type == "session":
        row["cwd"] = str(line.get("cwd", ""))
        row["cli_version"] = str(line.get("version", ""))
        return row
    if event_type == "session_info":
        row["session_title"] = str(line.get("name", ""))
        return row
    if event_type == "model_change":
        row["entrypoint"] = str(line.get("provider", ""))
        row["model"] = str(line.get("modelId", ""))
        return row
    if event_type != "message":
        return row

    message = line.get("message") if isinstance(line.get("message"), Mapping) else {}
    role = str(message.get("role", ""))
    content = message.get("content")
    if role == "user":
        row["role"] = "user"
        row["subtype"] = "message"
        row["text"] = _openclaw_text(content)
    elif role == "assistant":
        row["role"] = "assistant"
        row["model"] = str(message.get("model", ""))
        row["entrypoint"] = str(message.get("provider", ""))
        row["text"] = _openclaw_text(content)
        tool_block = _openclaw_block(content, "toolCall")
        if tool_block is not None:
            row["subtype"] = "tool_use"
            row["tool_name"] = str(tool_block.get("name", ""))
            row["tool_input_json"] = _as_json_text(tool_block.get("arguments"))
            row["turn_id"] = str(tool_block.get("id", ""))
        elif row["text"]:
            row["subtype"] = "message"
        else:
            row["subtype"] = "thinking"
        _apply_openclaw_usage(row, message.get("usage"))
    elif role == "toolResult":
        row["role"] = "tool"
        row["subtype"] = "tool_result"
        row["tool_name"] = str(message.get("toolName", ""))
        row["turn_id"] = str(message.get("toolCallId", ""))
        row["text"] = _openclaw_tool_result_text(content)
        row["tool_result_json"] = raw_json({"content": content}) if content is not None else ""
    else:
        row["subtype"] = role
    return row


# --- Muse Code (the Muse models' coding CLI) ---------------------------------
#
# Not Muse, Meta's hosted agent above: a separate local CLI (`muse`) whose
# sessions live at <data>/muse/sessions/YYYY/MM/DD/<id>/session.jsonl. Each line
# is a runtime record ``{id, sequence, recorded_at, payload_type, payload}``;
# ``recorded_at`` is epoch MICROseconds. Two more line shapes carry no record of
# their own: a ``retained_frame`` (a transaction wrapping child records as JSON
# text) and a ``retained_marker`` standing in for an ephemeral record the log
# chose not to keep. Shapes verified against Muse Code 1.4.7 on 2026-10-13.

MUSE_CODE_SOURCE = "muse_code"
_MUSE_CODE_RUN_PAYLOAD = "runtime.session"
_MUSE_CODE_USER_INTENT = "runtime.user_intent.accepted"
_MUSE_CODE_THINKING_KINDS = ("reasoning_committed", "reasoning_summary_committed")


def muse_code_event_row(
    line: Mapping[str, Any],
    *,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
    session: Mapping[str, Any],
) -> dict[str, Any]:
    """Normalize one line of a Muse Code ``session.jsonl``.

    Conversation rides two payloads: ``runtime.user_intent.accepted`` holds what
    Zach typed (``refill_blocks``; ``model_messages`` is the same turn with the
    harness's instructions prepended), and ``runtime.session`` run events hold
    the model's messages, tool-call batches, tool-result batches and per-call
    usage. Every other record (tasks, approvals, reminders, metadata) is kept
    as a ``meta`` row so ``raw_json`` stays lossless.

    ``session`` is what the uploader read from the file's path: a subagent's
    ``parent_session_id``. A subagent has no user intent -- its brief from the
    parent arrives as the run's ``started`` prompt -- and every row of it is a
    sidechain of that parent.

    Never raises on an unexpected shape: this runs inside the one ingest pass
    every agent-session provider shares.
    """
    parent = str(session.get("parent_session_id", "") or "")
    payload = line.get("payload") if isinstance(line.get("payload"), Mapping) else {}
    payload_type = str(line.get("payload_type", "") or "")
    row = _base_row(
        source=MUSE_CODE_SOURCE,
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        line=line,
        event_uuid=_muse_code_event_uuid(line, session_id=session_id, seq=seq),
        occurred_at=_muse_code_time(line),
        ingested_at=ingested_at,
    )
    row["event_type"] = payload_type or str(line.get("retained_frame") or line.get("retained_marker") or "")
    if parent:
        row["is_sidechain"] = 1
        row["parent_uuid"] = parent
        row["entrypoint"] = "subagent"

    if payload_type == "runtime.session.metadata":
        record = nested_mapping(payload, "record")
        row["cwd"] = str(record.get("workspace_root", "") or "")
        row["model"] = str(record.get("model_id", "") or "")
        row["cli_version"] = str(nested_mapping(record, "build").get("semver", "") or "")
    elif payload_type == "session.workspace_branch.observed":
        record = nested_mapping(payload, "record")
        row["cwd"] = str(record.get("workspace_root", "") or "")
        row["git_branch"] = str(nested_mapping(record, "reference").get("name", "") or "")
        row["git_commit"] = str(record.get("commit", "") or "")
    elif payload_type == "session.name.changed":
        # Muse names every session automatically ("round-conjunction"); only a
        # name someone chose is a better title than the first prompt.
        if str(payload.get("source", "")) != "automatic":
            row["session_title"] = str(payload.get("new_name", "") or "")
    elif payload_type == _MUSE_CODE_USER_INTENT:
        text = _muse_code_blocks_text(payload.get("refill_blocks"))
        if text:
            row["role"] = "user"
            row["subtype"] = "message"
            row["text"] = text
            row["turn_id"] = str(payload.get("intent_id", "") or "")
    elif payload_type == _MUSE_CODE_RUN_PAYLOAD and isinstance(payload.get("event"), Mapping):
        _apply_muse_code_run_event(row, payload["event"], subagent=bool(parent))
    return row


def _apply_muse_code_run_event(row: dict[str, Any], event: Mapping[str, Any], *, subagent: bool) -> None:
    kind = str(event.get("kind", "") or "")
    row["event_type"] = kind
    if kind == "started":
        # In a main session the run prompt repeats the user intent (with the
        # harness's instructions prepended); keeping it would double every turn.
        if subagent:
            row["role"] = "user"
            row["subtype"] = "message"
            row["text"] = _stringify(event.get("prompt"))
    elif kind == "assistant_message_committed":
        row["role"] = "assistant"
        row["subtype"] = "message"
        row["text"] = _stringify(event.get("text"))
        row["turn_id"] = str(event.get("message_id", "") or "")
    elif kind in _MUSE_CODE_THINKING_KINDS:
        # Reasoning stays in raw_json only, as for every other agent source.
        row["role"] = "assistant"
        row["subtype"] = "thinking"
    elif kind == "assistant_tool_calls_committed":
        calls = [call for call in event.get("tool_calls") or [] if isinstance(call, Mapping)] if isinstance(
            event.get("tool_calls"), list
        ) else []
        row["role"] = "assistant"
        row["subtype"] = "tool_use"
        row["tool_name"] = str(calls[0].get("name", "") or "") if calls else ""
        row["tool_input_json"] = raw_json({"tool_calls": calls})
        # A batch's calls and results share the batch id, as Codex pairs by turn_id.
        row["turn_id"] = str(event.get("message_id", "") or "")
    elif kind == "tool_result_batch_committed":
        results = [result for result in event.get("results") or [] if isinstance(result, Mapping)] if isinstance(
            event.get("results"), list
        ) else []
        row["role"] = "tool"
        row["subtype"] = "tool_result"
        row["text"] = "\n".join(text for text in (_stringify(result.get("text")) for result in results) if text)
        row["tool_result_json"] = raw_json({"results": results})
        row["turn_id"] = str(event.get("batch_id", "") or "")
    elif kind == "model_completed":
        row["model"] = str(event.get("model", "") or "")
        usage = event.get("usage")
        if isinstance(usage, Mapping):
            row["input_tokens"] = _int(usage.get("input_tokens"))
            row["output_tokens"] = _int(usage.get("output_tokens"))
            row["cache_read_tokens"] = _int(usage.get("cache_read_tokens") or usage.get("cached_tokens"))
            row["cache_creation_tokens"] = _int(usage.get("cache_write_tokens"))


def _muse_code_event_uuid(line: Mapping[str, Any], *, session_id: str, seq: int) -> str:
    if "retained_frame" in line:
        key = line.get("transaction_id")
    elif "retained_marker" in line:
        key = nested_mapping(line, "position").get("id")
    else:
        key = line.get("id")
    return str(key) if isinstance(key, str) and key else f"{session_id}#{seq}"


def _muse_code_time(line: Mapping[str, Any]) -> datetime:
    """``recorded_at`` (epoch microseconds); a frame takes its first child's.

    A marker carries no time and an unreadable value is the epoch, the
    warehouse's "absent".
    """
    value = line.get("recorded_at")
    if "retained_frame" in line:
        children = line.get("children")
        first = children[0] if isinstance(children, list) and children else {}
        try:
            child = json.loads(str(first.get("record_json", ""))) if isinstance(first, Mapping) else {}
        except ValueError:
            child = {}
        value = child.get("recorded_at") if isinstance(child, Mapping) else None
    # The Go uploader decodes lines into map[string]any, so an integer arrives
    # here as a float (1791941196347462.0); float64 is exact to 2**53.
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return parse_datetime("")
    try:
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=value)
    except OverflowError:
        return parse_datetime("")


def _muse_code_blocks_text(blocks: Any) -> str:
    if not isinstance(blocks, list):
        return ""
    texts = (str(block.get("text", "") or "") for block in blocks if isinstance(block, Mapping) and block.get("kind") == "text")
    return "\n".join(text for text in texts if text)


# --- Argon (Google's Antigravity CLI, `agy`, running Gemini 4 Argon) ---------
#
# Antigravity CLI keeps one untruncated append-only transcript per session at
# ~/.gemini/antigravity-cli/brain/<id>/.system_generated/logs/transcript_full.jsonl.
# Each line is a step record ``{step_index, source, type, status, created_at,
# ...}``. Per-session metadata (cwd, title, parent_session_id for subagents) is
# read by the uploader from conversation_summaries.db and annotations/<id>.pbtxt
# and shipped on ``session``. Shapes verified against agy 1.3.4 on 2026-10-13.

ARGON_SOURCE = "argon"
_ARGON_USER_REQUEST_RE = re.compile(r"<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>", re.DOTALL)
_ARGON_MODEL_SELECTION_RE = re.compile(
    r"The user changed setting `Model Selection` from [^\n]+? to ([^.\n]+)"
)
_ARGON_HARNESS_PREAMBLE_RE = re.compile(
    r"^(?:<system_instructions>.*?</system_instructions>\s*|\s*Start by reading the start-here skill:[^\n]*\n+)+",
    re.DOTALL,
)
_ARGON_METADATA_TAG_RE = re.compile(
    r"<(?:ADDITIONAL_METADATA|USER_SETTINGS_CHANGE|CONTEXT_SUMMARY)>.*?</(?:ADDITIONAL_METADATA|USER_SETTINGS_CHANGE|CONTEXT_SUMMARY)>",
    re.DOTALL,
)


# Intelligence's V2 runner copies each run's agy transcript to
# <transcripts>/.intelligence/antigravity-sessions/intelligence-run-<run>-<uuid>/
# and the uploader ships that whole directory name as the session id, with
# ``session = {origin, intelligence_run_id, native_session_id}``. The
# transcript is the guest agent's own account: it proves neither who wrote its
# prompts nor which agent ran, so its rows are filed as a guest run
# (``entrypoint = 'intelligence_run'``, ``is_sidechain = 1``: no line in it is
# the owner's own conversation) and take no title, cwd or parent from
# ``session``. A record that claims that origin under any other name, or
# whose evidence disagrees with its name, is dropped.
ARGON_RUN_ORIGIN = "intelligence_run"
ARGON_RUN_ENTRYPOINT = "intelligence_run"
_LOWER_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
_ARGON_RUN_SESSION_RE = re.compile(rf"intelligence-run-({_LOWER_UUID})-({_LOWER_UUID})")


def argon_run_session_ids(session_id: str) -> tuple[str, str] | None:
    """``(run_id, native_session_id)`` of a run export's session id, else None."""
    match = _ARGON_RUN_SESSION_RE.fullmatch(session_id)
    return (match.group(1), match.group(2)) if match else None


def _argon_run_export_is_malformed(session_id: str, session: Mapping[str, Any]) -> bool:
    ids = argon_run_session_ids(session_id)
    claimed = "origin" in session or "intelligence_run_id" in session or "native_session_id" in session
    if not claimed:
        return False
    if ids is None or session.get("origin") != ARGON_RUN_ORIGIN:
        return True
    return (session.get("intelligence_run_id"), session.get("native_session_id")) != ids


def argon_record_row(
    line: Mapping[str, Any],
    *,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
    session: Mapping[str, Any],
) -> dict[str, Any] | None:
    """An Argon line as a row: native, a guest run export, or None when malformed."""
    if _argon_run_export_is_malformed(session_id, session):
        return None
    if argon_run_session_ids(session_id) is None:
        return argon_event_row(
            line,
            session_id=session_id,
            account=account,
            device=device,
            seq=seq,
            ingested_at=ingested_at,
            session=session,
        )
    row = argon_event_row(
        line,
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        ingested_at=ingested_at,
        session={},
    )
    row["entrypoint"] = ARGON_RUN_ENTRYPOINT
    row["is_sidechain"] = 1
    return row


def argon_event_row(
    line: Mapping[str, Any],
    *,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
    session: Mapping[str, Any],
) -> dict[str, Any]:
    """Normalize one line of an Antigravity CLI ``transcript_full.jsonl``.

    Steps have ``type`` in ``USER_INPUT`` (user prompt wrapped in
    ``<USER_REQUEST>`` plus ``<ADDITIONAL_METADATA>`` and
    ``<USER_SETTINGS_CHANGE>``), ``PLANNER_RESPONSE`` (assistant message,
    tool-call batch, or thinking-only turn with token usage), ``GENERIC``
    (tool execution output), ``CHECKPOINT`` (compaction summary), and
    ``SYSTEM_MESSAGE`` (async task/subagent wakeup).

    Never raises on an unexpected shape: this runs inside the one ingest pass
    every agent-session provider shares.
    """
    parent = str(session.get("parent_session_id", "") or "")
    step_type = str(line.get("type", "") or "")
    row = _base_row(
        source=ARGON_SOURCE,
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        line=line,
        event_uuid=_argon_event_uuid(line, session_id=session_id, seq=seq),
        occurred_at=_muse_time(line.get("created_at")),
        ingested_at=ingested_at,
    )
    row["event_type"] = step_type
    row["cwd"] = str(session.get("cwd", "") or "")
    row["git_branch"] = str(session.get("git_branch", "") or "")
    row["repo_url"] = str(session.get("repo_url", "") or "")
    row["session_title"] = str(session.get("title", "") or "")
    row["model"] = str(session.get("model", "") or "")
    if parent:
        row["is_sidechain"] = 1
        row["parent_uuid"] = parent
        row["entrypoint"] = "subagent"

    row["input_tokens"] = _int(line.get("input_tokens"))
    row["output_tokens"] = _int(line.get("output_tokens"))
    row["cache_read_tokens"] = _int(line.get("cache_read_tokens"))
    row["cache_creation_tokens"] = _int(line.get("cache_creation_tokens"))

    raw_content = _stringify(line.get("content"))
    if step_type == "USER_INPUT":
        if not row["model"]:
            model_match = _ARGON_MODEL_SELECTION_RE.search(raw_content)
            if model_match:
                row["model"] = model_match.group(1).strip()
        text = _argon_user_text(raw_content)
        if text:
            row["role"] = "user"
            row["subtype"] = "message"
            row["text"] = text
    elif step_type == "PLANNER_RESPONSE":
        row["role"] = "assistant"
        calls = (
            [call for call in line.get("tool_calls") or [] if isinstance(call, Mapping)]
            if isinstance(line.get("tool_calls"), list)
            else []
        )
        content = raw_content.strip()
        if calls:
            row["subtype"] = "tool_use"
            row["tool_name"] = str(calls[0].get("name", "") or "")
            if len(calls) == 1:
                args = calls[0].get("args")
                row["tool_input_json"] = raw_json(args if isinstance(args, Mapping) else {})
            else:
                row["tool_input_json"] = raw_json({"tool_calls": calls})
            if not row["cwd"]:
                for call in calls:
                    args = call.get("args")
                    if isinstance(args, Mapping) and args.get("Cwd"):
                        row["cwd"] = str(args.get("Cwd") or "")
                        break
            if content:
                row["text"] = content
        elif content:
            row["subtype"] = "message"
            row["text"] = content
        else:
            # Reasoning stays in raw_json only, as for every other agent source.
            row["subtype"] = "thinking"
    elif step_type == "GENERIC":
        row["role"] = "tool"
        row["subtype"] = "tool_result"
        row["text"] = raw_content
        status = str(line.get("status", "") or "")
        if raw_content or status:
            row["tool_result_json"] = raw_json({"content": raw_content, "status": status})
    elif step_type == "CHECKPOINT":
        row["role"] = "meta"
        row["subtype"] = "compaction"
        row["text"] = raw_content
    elif step_type == "SYSTEM_MESSAGE":
        row["role"] = "system"
        row["subtype"] = "system_message"
        row["text"] = raw_content
    return row


def _argon_event_uuid(line: Mapping[str, Any], *, session_id: str, seq: int) -> str:
    step_index = line.get("step_index")
    if isinstance(step_index, float) and step_index.is_integer():
        step_index = int(step_index)
    if not isinstance(step_index, bool) and isinstance(step_index, int) and step_index >= 0:
        return f"{session_id}#{step_index}"
    return f"{session_id}#{seq}"


def _argon_user_text(raw: str) -> str:
    if not raw:
        return ""
    match = _ARGON_USER_REQUEST_RE.search(raw)
    body = match.group(1) if match else _ARGON_METADATA_TAG_RE.sub("", raw)
    cleaned = _ARGON_HARNESS_PREAMBLE_RE.sub("", body).strip()
    return cleaned if cleaned else body.strip()


def _openclaw_text(content: Any) -> str:
    return _join_text_blocks(content, text_types=("text",))


def _openclaw_tool_result_text(content: Any) -> str:
    # OpenClaw tool results are blocks of type "toolResult" (camelCase) carrying
    # a "text"/"content" payload, so the generic text-block joiner skips them.
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    parts: list[str] = []
    for block in content:
        if not isinstance(block, Mapping):
            continue
        value = block.get("text")
        if value is None:
            value = block.get("content")
        parts.append(_stringify(value))
    return "\n".join(part for part in parts if part)


def _openclaw_block(content: Any, block_type: str) -> Mapping[str, Any] | None:
    if not isinstance(content, list):
        return None
    return next(
        (block for block in content if isinstance(block, Mapping) and block.get("type") == block_type),
        None,
    )


def _apply_openclaw_usage(row: dict[str, Any], usage: Any) -> None:
    if not isinstance(usage, Mapping):
        return
    row["input_tokens"] = _int(usage.get("input"))
    row["output_tokens"] = _int(usage.get("output"))
    row["cache_read_tokens"] = _int(usage.get("cacheRead"))
    row["cache_creation_tokens"] = _int(usage.get("cacheWrite"))


def _join_text_blocks(content: Any, *, text_types: tuple[str, ...] = ("text", "input_text", "output_text")) -> str:
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    parts: list[str] = []
    for block in content:
        if not isinstance(block, Mapping):
            continue
        if block.get("type") not in text_types:
            continue
        value = block.get("text")
        if value is None and block.get("type") == "tool_result":
            value = block.get("content")
        parts.append(_stringify(value))
    return "\n".join(part for part in parts if part)


def _apply_token_usage(row: dict[str, Any], usage: Any) -> None:
    if not isinstance(usage, Mapping):
        return
    row["input_tokens"] = _int(usage.get("input_tokens"))
    row["output_tokens"] = _int(usage.get("output_tokens"))
    row["cache_read_tokens"] = _int(usage.get("cache_read_input_tokens") or usage.get("cached_input_tokens"))
    row["cache_creation_tokens"] = _int(usage.get("cache_creation_input_tokens"))


def _stringify(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return _join_text_blocks(value)
    if isinstance(value, Mapping):
        text = value.get("text") or value.get("content")
        return _stringify(text) if text is not None else raw_json(value)
    return str(value)


def _as_json_text(value: Any) -> str:
    if value is None or value == "":
        return ""
    if isinstance(value, str):
        return value
    return raw_json(value)


def _int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


_EVENT_ROW_BUILDERS: dict[str, Callable[..., dict[str, Any]]] = {
    "claude_code": claude_code_event_row,
    "codex": codex_event_row,
    "openclaw": openclaw_event_row,
    "pi": pi_event_row,
    "claude_desktop": claude_desktop_event_row,
}

# Builders that also take the per-transcript ``session`` metadata the uploader
# read from outside the line itself (Muse: the session kind; Muse Code and
# Argon: a subagent's parent, workspace cwd, and title).
_SESSION_AWARE_ROW_BUILDERS: dict[str, Callable[..., dict[str, Any] | None]] = {
    "codex": codex_event_row,
    "muse": muse_event_row,
    MUSE_CODE_SOURCE: muse_code_event_row,
    ARGON_SOURCE: argon_record_row,
    "antigravity": argon_record_row,
}


# --- ChatGPT conversation-tree normalization --------------------------------
#
# The ChatGPT backend (``backend-api/conversation/<id>``) and the official data
# export (``conversations.json``) share one shape: a ``mapping`` of node-id ->
# ``{id, message, parent, children}`` forming a tree (branches appear when a
# turn is edited or regenerated). We linearize the tree depth-first from its
# root(s), following each node's ``children`` in order, and emit one source-owned
# AI event row per message-bearing node. ``seq`` is the depth-first position, so
# it is deterministic across idempotent re-pulls and never depends on the
# (sometimes-null) ``create_time``.

_CHATGPT_EPOCH = datetime.fromtimestamp(0, tz=UTC)


def chatgpt_conversation_to_event_rows(
    conversation: Mapping[str, Any],
    *,
    account: str,
    device: str,
    ingested_at: datetime,
) -> list[dict[str, Any]]:
    """Normalize one ChatGPT conversation tree into ``base_chatgpt.events`` rows."""
    mapping = conversation.get("mapping")
    mapping = mapping if isinstance(mapping, Mapping) else {}
    session_id = str(conversation.get("conversation_id") or conversation.get("id") or "")
    title = str(conversation.get("title") or "")
    gizmo = str(conversation.get("gizmo_id") or "")

    rows: list[dict[str, Any]] = []
    seq = 0
    for node_id, node in _chatgpt_linear_nodes(mapping):
        message = node.get("message") if isinstance(node.get("message"), Mapping) else None
        if not message:
            continue
        rows.append(
            _chatgpt_event_row(
                message,
                node=node,
                node_id=node_id,
                session_id=session_id,
                account=account,
                device=device,
                seq=seq,
                ingested_at=ingested_at,
                title=title,
                gizmo=gizmo,
            )
        )
        seq += 1
    return rows


def _chatgpt_linear_nodes(mapping: Mapping[str, Any]) -> list[tuple[str, Mapping[str, Any]]]:
    """Return ``(node_id, node)`` pairs in depth-first, children-order traversal."""
    nodes = {nid: node for nid, node in mapping.items() if isinstance(node, Mapping)}
    roots = [
        nid
        for nid, node in nodes.items()
        if not node.get("parent") or node.get("parent") not in nodes
    ]
    roots.sort(key=lambda nid: _chatgpt_root_sort_key(nodes[nid], nid))

    ordered: list[tuple[str, Mapping[str, Any]]] = []
    visited: set[str] = set()
    stack = list(reversed(roots))
    while stack:
        nid = stack.pop()
        if nid in visited or nid not in nodes:
            continue
        visited.add(nid)
        node = nodes[nid]
        ordered.append((nid, node))
        children = node.get("children")
        children = children if isinstance(children, list) else []
        for child in reversed([c for c in children if isinstance(c, str)]):
            if child not in visited:
                stack.append(child)
    # Any nodes unreachable from a root (malformed trees) still get emitted, in a
    # stable order, so nothing is silently dropped.
    for nid, node in nodes.items():
        if nid not in visited:
            visited.add(nid)
            ordered.append((nid, node))
    return ordered


def _chatgpt_root_sort_key(node: Mapping[str, Any], node_id: str) -> tuple[float, str]:
    message = node.get("message") if isinstance(node.get("message"), Mapping) else {}
    create_time = message.get("create_time")
    ts = float(create_time) if isinstance(create_time, (int, float)) else 0.0
    return (ts, node_id)


def _chatgpt_event_row(
    message: Mapping[str, Any],
    *,
    node: Mapping[str, Any],
    node_id: str,
    session_id: str,
    account: str,
    device: str,
    seq: int,
    ingested_at: datetime,
    title: str,
    gizmo: str,
) -> dict[str, Any]:
    author = message.get("author") if isinstance(message.get("author"), Mapping) else {}
    role_raw = str(author.get("role") or "")
    content = message.get("content") if isinstance(message.get("content"), Mapping) else {}
    content_type = str(content.get("content_type") or "")
    metadata = message.get("metadata") if isinstance(message.get("metadata"), Mapping) else {}
    recipient = str(message.get("recipient") or "all")
    event_uuid = str(message.get("id") or node_id or f"{session_id}#{seq}")

    row = _base_row(
        source="chatgpt",
        session_id=session_id,
        account=account,
        device=device,
        seq=seq,
        line=node,
        event_uuid=event_uuid,
        occurred_at=_chatgpt_time(message.get("create_time")),
        ingested_at=ingested_at,
    )
    row["event_type"] = role_raw or content_type
    row["parent_uuid"] = str(node.get("parent") or "")
    row["session_title"] = title
    row["entrypoint"] = gizmo
    row["model"] = str(metadata.get("model_slug") or metadata.get("default_model_slug") or "")

    text = _chatgpt_content_text(content)
    role = _chatgpt_role(role_raw)
    # ChatGPT injects the user-profile / custom-instructions block as a
    # visually-hidden ``user`` message (content_type ``user_editable_context``).
    # It is context, not a turn, so demote it to ``system``; otherwise it
    # becomes the session's ``first_prompt`` and inflates the user-turn count.
    # Hidden ``assistant`` messages (tool calls, model context) stay assistant:
    # they are real model actions.
    if role == "user" and bool(metadata.get("is_visually_hidden_from_conversation")):
        role = "system"
    row["role"] = role
    if role == "tool":
        row["subtype"] = "tool_result"
        row["tool_name"] = str(author.get("name") or "")
        row["text"] = text
        row["tool_result_json"] = raw_json(content) if content else ""
    elif role == "assistant" and recipient != "all":
        # Assistant turn addressed to a tool (e.g. ``python``/``browser``) is the
        # tool invocation; its content is the call payload.
        row["subtype"] = "tool_use"
        row["tool_name"] = recipient
        row["tool_input_json"] = _as_json_text(text or content)
        row["text"] = text
    elif role == "assistant" and content_type in ("thoughts", "reasoning_recap"):
        row["subtype"] = "thinking"
        row["text"] = text
    elif role == "assistant":
        row["subtype"] = "message"
        row["text"] = text
    elif role == "user":
        row["subtype"] = "message"
        row["text"] = text
    else:
        row["subtype"] = content_type or role_raw
        row["text"] = text
    return row


def _chatgpt_role(role_raw: str) -> str:
    if role_raw in ("user", "assistant", "system", "tool"):
        return role_raw
    return "meta"


def _chatgpt_time(value: Any) -> datetime:
    if value is None or value == "":
        return _CHATGPT_EPOCH
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(float(value), tz=UTC)
        except (OverflowError, OSError, ValueError):
            return _CHATGPT_EPOCH
    return parse_datetime(str(value))


def _chatgpt_content_text(content: Any) -> str:
    if not isinstance(content, Mapping):
        return ""
    content_type = str(content.get("content_type") or "")
    parts = content.get("parts")
    if isinstance(parts, list):
        text = "\n".join(part for part in parts if isinstance(part, str) and part)
        if text:
            return text
    if content_type == "thoughts":
        thoughts = content.get("thoughts")
        if isinstance(thoughts, list):
            chunks = []
            for thought in thoughts:
                if not isinstance(thought, Mapping):
                    continue
                summary = str(thought.get("summary") or "")
                body = str(thought.get("content") or "")
                chunk = "\n".join(piece for piece in (summary, body) if piece)
                if chunk:
                    chunks.append(chunk)
            return "\n\n".join(chunks)
    if content_type == "user_editable_context":
        profile = str(content.get("user_profile") or "")
        instructions = str(content.get("user_instructions") or "")
        return "\n".join(piece for piece in (profile, instructions) if piece)
    for key in ("text", "result", "content"):
        value = content.get(key)
        if isinstance(value, str) and value:
            return value
    return ""


# --- object key helpers -----------------------------------------------------


def batch_storage_key(*, listing: ObjectListing, stage: str) -> str:
    name = listing.filename
    exported = str(listing.app_properties.get("exported_at", ""))
    exported_at = parse_datetime(exported) if exported else datetime.fromtimestamp(0, tz=UTC)
    if exported_at.year > 1970:
        return f"{OBJECT_PREFIX}/{stage}/batches/{exported_at.year:04d}/{exported_at.month:02d}/{name}"
    return f"{OBJECT_PREFIX}/{stage}/batches/{name}"


def stored_file_context(
    *,
    storage_key: str,
    listing: ObjectListing,
    extra: Mapping[str, str] | None = None,
) -> dict[str, str]:
    context = dict(listing.ref)
    context["storage_key"] = storage_key
    context.update(extra or {})
    return context


def library_storage_key(storage_key: str) -> str:
    if storage_key.startswith(INBOX_PREFIX):
        return f"{LIBRARY_PREFIX}{storage_key[len(INBOX_PREFIX):]}"
    return storage_key


def nested_mapping(value: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    nested = value.get(key)
    return nested if isinstance(nested, Mapping) else {}


def raw_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)


def sync_version(ingested_at: datetime) -> int:
    return int(ingested_at.astimezone(UTC).timestamp() * 1_000_000)
