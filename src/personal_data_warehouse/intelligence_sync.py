"""Incremental sync of Intelligence bot metadata, messages and transcripts.

Reads ``bots``, ``bot_turns``, ``bot_messages`` and ``transcript_entries`` from
Intelligence's read-only ``/api/sql`` endpoint using a host key or Bearer token.

- ``bots`` -> ``base_intelligence.bots`` (entity metadata: slug, name, runtime,
  model configuration, status)
- ``bot_turns`` -> ``base_intelligence.bot_turns`` (every execution turn with
  ``bot_id``, ``thread_id``, ``routine_id``, ``kind``, ``runtime``, ``host``,
  ``agent_id``, ``container_id``, ``provider``, ``model``)
- ``bot_messages`` -> ``base_intelligence.bot_messages`` (owner prompts and bot
  replies, redacted through the shared credential/card boundary)
- ``transcript_entries`` -> ``base_intelligence.events`` (normalized into the
  shared AI-conversation event schema for V2 container bot turns and any
  finished V1 Paseo bot turn whose host-disk transcript has not landed in PDW)

All free-text and JSON fields pass through ``card_redaction.redact_row`` so
secrets become ``[REDACTED:<kind>:<hash6>]`` before hitting Postgres.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import json
import logging
from typing import Any

import requests

from personal_data_warehouse.card_redaction import redact_row
from personal_data_warehouse.source_sla import record_upstream_observation

logger = logging.getLogger(__name__)

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
DEFAULT_PAGE_SIZE = 1000
MAX_SQL_LIMIT = 10000
#: Grace window before importing Intelligence transcript_entries for a V1 Paseo
#: turn whose host-disk transcript has not landed in marts_ai_conversations.
PASEO_FALLBACK_GRACE_SECONDS = 300
#: Small overlap window when re-reading updated turns so in-flight status
#: transitions (queued -> running -> succeeded) are always captured.
TURN_SYNC_OVERLAP_SECONDS = 600
#: Bounded lookback window for re-reading recent bot_messages whose turn_id or
#: steered_at changed after initial insert (covers 24h automatic retries + margin).
MESSAGE_RESYNC_LOOKBACK_HOURS = 48
#: Maximum turn/message ids per IN (...) query when re-reading messages for changed turns.
_CHANGED_TURN_ID_CHUNK_SIZE = 200
#: Mutable columns compared when deciding whether an already-synced bot_message
#: row changed upstream and should be upserted in place.
_BOT_MESSAGE_MUTABLE_FIELDS = (
    "bot_id",
    "thread_id",
    "turn_id",
    "role",
    "origin_class",
    "author",
    "body",
    "steered_at",
)


class IntelligenceError(RuntimeError):
    """Intelligence returned an unusable response."""


class IntelligenceAuthError(IntelligenceError):
    """401/403: the Intelligence API key or host key was rejected."""


@dataclass(frozen=True)
class IntelligenceSyncSummary:
    bots_written: int = 0
    turns_written: int = 0
    messages_written: int = 0
    events_written: int = 0
    container_turns_synced: int = 0
    paseo_fallback_turns_synced: int = 0
    upstream_newest_turn_at: datetime | None = None


def _parse_ts(value: Any, *, default: datetime = EPOCH) -> datetime:
    if value is None or value == "":
        return default
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    text = str(value).strip()
    if not text:
        return default
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return default
    return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)


def _as_bool_int(value: Any) -> int:
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, (int, float)):
        return 1 if value else 0
    if isinstance(value, str):
        return 1 if value.strip().lower() in {"1", "true", "t", "yes"} else 0
    return 0


def _as_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value)


def _as_int(value: Any, *, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _json_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, default=str)


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class IntelligenceSqlClient:
    """Thin client for Intelligence's read-only ``POST /api/sql`` endpoint."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        timeout_seconds: float = 30.0,
        verify_tls: bool = True,
        session: requests.Session | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._timeout = timeout_seconds
        self._verify = verify_tls
        self._session = session or requests.Session()

    def query(self, sql: str, *, limit: int = DEFAULT_PAGE_SIZE) -> tuple[list[dict[str, Any]], bool]:
        clamped = max(1, min(int(limit), MAX_SQL_LIMIT))
        response = self._session.post(
            f"{self._base_url}/api/sql",
            headers={
                "Authorization": f"Bearer {self._api_key}",
                "Content-Type": "application/json",
            },
            json={"query": sql, "limit": clamped},
            timeout=self._timeout,
            verify=self._verify,
        )
        if response.status_code in {401, 403}:
            raise IntelligenceAuthError(f"Intelligence /api/sql returned HTTP {response.status_code}")
        if response.status_code != 200:
            detail = response.text[:300]
            raise IntelligenceError(f"Intelligence /api/sql returned HTTP {response.status_code}: {detail}")
        try:
            payload = response.json()
        except ValueError as exc:
            raise IntelligenceError(f"Intelligence /api/sql returned invalid JSON: {exc}") from exc
        if "error" in payload and payload["error"]:
            raise IntelligenceError(f"Intelligence /api/sql error: {payload['error']}")
        raw_cols = payload.get("columns") or []
        cols = [c["name"] if isinstance(c, dict) else str(c) for c in raw_cols]
        rows = [dict(zip(cols, row, strict=False)) for row in (payload.get("rows") or [])]
        return rows, bool(payload.get("truncated"))


def normalize_bot_row(
    row: Mapping[str, Any],
    *,
    account: str,
    now: datetime,
    sync_version: int,
) -> dict[str, Any]:
    out = {
        "account": account,
        "bot_id": _as_str(row.get("id")),
        "slug": _as_str(row.get("slug")),
        "name": _as_str(row.get("name")),
        "role": _as_str(row.get("role")),
        "is_primary": _as_bool_int(row.get("is_primary")),
        "template": _as_str(row.get("template")),
        "status": _as_str(row.get("status")),
        "runtime": _as_str(row.get("runtime")),
        "host": _as_str(row.get("host")),
        "repo": _as_str(row.get("repo")),
        "repo_url": _as_str(row.get("repo_url")),
        "provider": _as_str(row.get("provider")),
        "model": _as_str(row.get("model")),
        "thinking": _as_str(row.get("thinking")),
        "bg_provider": _as_str(row.get("bg_provider")),
        "bg_model": _as_str(row.get("bg_model")),
        "bg_thinking": _as_str(row.get("bg_thinking")),
        "notify_policy": _as_str(row.get("notify_policy")),
        "created_by": _as_str(row.get("created_by")),
        "created_at": _parse_ts(row.get("created_at")),
        "updated_at": _parse_ts(row.get("updated_at")),
        "deleted_at": _parse_ts(row.get("deleted_at")),
        "raw_json": _json_text(row),
        "ingested_at": now,
        "sync_version": sync_version,
    }
    return redact_row(out)


def normalize_bot_turn_row(
    row: Mapping[str, Any],
    *,
    account: str,
    now: datetime,
    sync_version: int,
) -> dict[str, Any]:
    out = {
        "account": account,
        "turn_id": _as_str(row.get("id")),
        "bot_id": _as_str(row.get("bot_id")),
        "thread_id": _as_str(row.get("thread_id")),
        "kind": _as_str(row.get("kind")),
        "model_class": _as_str(row.get("model_class")),
        "trigger_message_id": _as_int(row.get("trigger_message_id")),
        "routine_id": _as_str(row.get("routine_id")),
        "status": _as_str(row.get("status")),
        "outcome": _as_str(row.get("outcome")),
        "replied": _as_bool_int(row.get("replied")),
        "notify_count": _as_int(row.get("notify_count")),
        "host": _as_str(row.get("host")),
        "agent_id": _as_str(row.get("agent_id")),
        "workspace_id": _as_str(row.get("workspace_id")),
        "runtime": _as_str(row.get("runtime")),
        "provider": _as_str(row.get("provider")),
        "model": _as_str(row.get("model")),
        "thinking": _as_str(row.get("thinking")),
        "isolated_session": _as_bool_int(row.get("isolated_session")),
        "reused_agent": _as_bool_int(row.get("reused_agent")),
        "transcript_seq": _as_int(row.get("transcript_seq"), default=-1),
        "container_id": _as_str(row.get("container_id")),
        "summary": _as_str(row.get("summary")),
        "error": _as_str(row.get("error")),
        "gate_summary": _as_str(row.get("gate_summary")),
        "created_by": _as_str(row.get("created_by")),
        "created_at": _parse_ts(row.get("created_at")),
        "started_at": _parse_ts(row.get("started_at")),
        "running_at": _parse_ts(row.get("running_at")),
        "finished_at": _parse_ts(row.get("finished_at")),
        "settled_at": _parse_ts(row.get("settled_at")),
        "raw_json": _json_text(row),
        "ingested_at": now,
        "sync_version": sync_version,
    }
    return redact_row(out)


def normalize_bot_message_row(
    row: Mapping[str, Any],
    *,
    account: str,
    now: datetime,
    sync_version: int,
) -> dict[str, Any]:
    out = {
        "account": account,
        "message_id": _as_int(row.get("id")),
        "bot_id": _as_str(row.get("bot_id")),
        "thread_id": _as_str(row.get("thread_id")),
        "turn_id": _as_str(row.get("turn_id")),
        "role": _as_str(row.get("role")),
        "origin_class": _as_str(row.get("origin_class")),
        "author": _as_str(row.get("author")),
        "body": _as_str(row.get("body")),
        "created_at": _parse_ts(row.get("created_at")),
        "steered_at": _parse_ts(row.get("steered_at")),
        "raw_json": _json_text(row),
        "ingested_at": now,
        "sync_version": sync_version,
    }
    return redact_row(out)


def intelligence_session_id_for_turn(turn: Mapping[str, Any]) -> str:
    """Stable ``base_intelligence.events.session_id`` for a bot turn."""
    runtime = _as_str(turn.get("runtime")).lower()
    container_id = _as_str(turn.get("container_id"))
    turn_id = _as_str(turn.get("turn_id") or turn.get("id"))
    if runtime == "container" or container_id:
        return f"bot-turn-{turn_id}"
    host = _as_str(turn.get("host"))
    agent_id = _as_str(turn.get("agent_id"))
    if agent_id:
        return f"bot-agent-{host}-{agent_id}" if host else f"bot-agent-{agent_id}"
    return f"bot-turn-{turn_id}"


def normalize_transcript_entry_row(
    entry: Mapping[str, Any],
    *,
    turn: Mapping[str, Any],
    bot_slug: str,
    account: str,
    now: datetime,
    sync_version: int,
) -> dict[str, Any]:
    """Map an Intelligence ``transcript_entries`` row to ``AGENT_SESSION_EVENT_COLUMNS``.

    Every row carries ``entrypoint = 'intelligence_run'`` and
    ``is_sidechain = 1`` so the timeline adapters classify it as ``background``
    (bot/guest evidence, never Zach's own typed words). All text and JSON
    payloads pass through ``card_redaction.redact_row``.
    """
    session_id = intelligence_session_id_for_turn(turn)
    seq_start = _as_int(entry.get("seq_start"))
    seq_end = _as_int(entry.get("seq_end"), default=seq_start)
    kind = _as_str(entry.get("kind"))
    raw_item = entry.get("item")
    if isinstance(raw_item, str):
        try:
            item: dict[str, Any] = json.loads(raw_item)
        except ValueError:
            item = {}
    elif isinstance(raw_item, Mapping):
        item = dict(raw_item)
    else:
        item = {}

    if not kind:
        kind = _as_str(item.get("type"))

    role = "meta"
    subtype = kind
    text = _as_str(entry.get("text"))
    tool_name = _as_str(entry.get("tool"))
    tool_input_json = ""
    tool_result_json = ""

    if kind == "user_message":
        role = "user"
        subtype = "message"
        if not text:
            text = _as_str(item.get("text"))
    elif kind == "assistant_message":
        role = "assistant"
        subtype = "message"
        if not text:
            text = _as_str(item.get("text"))
    elif kind == "tool_call":
        role = "assistant"
        subtype = "tool_use"
        if not tool_name:
            tool_name = _as_str(item.get("name"))
        text = ""
        if "input" in item or "arguments" in item:
            tool_input_json = _json_text(item.get("input", item.get("arguments")))
        if "output" in item or "result" in item or "error" in item:
            result_payload = {
                k: item[k] for k in ("status", "output", "result", "error") if k in item and item[k] is not None
            }
            tool_result_json = _json_text(result_payload)
    elif kind == "reasoning":
        role = "assistant"
        subtype = "thinking"
        # Reasoning stays in raw_json only, matching Argon and Muse Code.
        text = ""
    elif kind == "compaction":
        role = "meta"
        subtype = "compaction"

    bot_id = _as_str(turn.get("bot_id"))
    turn_id = _as_str(turn.get("turn_id") or turn.get("id"))
    turn_kind = _as_str(turn.get("kind")) or "turn"
    title_prefix = bot_slug or bot_id
    session_title = f"{title_prefix} ({turn_kind})" if title_prefix else ""

    occurred_at = _parse_ts(
        entry.get("at") or entry.get("received_at") or turn.get("started_at") or turn.get("created_at"),
        default=now,
    )

    out = {
        "source": "intelligence",
        "session_id": session_id,
        "event_uuid": f"{session_id}#{seq_start}-{seq_end}",
        "account": account,
        "device": _as_str(entry.get("host") or turn.get("host")),
        "seq": seq_start,
        "occurred_at": occurred_at,
        "role": role,
        "event_type": kind or "meta",
        "subtype": subtype,
        "parent_uuid": "",
        "turn_id": turn_id,
        "model": _as_str(turn.get("model")),
        "cwd": f"/intelligence/bots/{bot_id}" if bot_id else "",
        "git_branch": "",
        "git_commit": "",
        "repo_url": "",
        "cli_version": "",
        "entrypoint": "intelligence_run",
        "session_title": session_title,
        "text": text,
        "tool_name": tool_name,
        "tool_input_json": tool_input_json,
        "tool_result_json": tool_result_json,
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_tokens": 0,
        "cache_creation_tokens": 0,
        "is_sidechain": 1,
        "raw_json": _json_text(entry),
        "ingested_at": now,
        "sync_version": sync_version,
    }
    return redact_row(out)


class IntelligenceSyncRunner:
    """Incremental sync from Intelligence ``/api/sql`` into ``base_intelligence.*``."""

    def __init__(
        self,
        *,
        warehouse: Any,
        client: IntelligenceSqlClient,
        account: str,
        page_size: int = DEFAULT_PAGE_SIZE,
        paseo_fallback_grace_seconds: int = PASEO_FALLBACK_GRACE_SECONDS,
        logger: Any = None,
    ) -> None:
        self._warehouse = warehouse
        self._client = client
        self._account = account
        self._page_size = max(10, min(int(page_size), MAX_SQL_LIMIT))
        self._paseo_fallback_grace_seconds = max(0, int(paseo_fallback_grace_seconds))
        self._logger = logger or logging.getLogger(__name__)

    def sync(self, *, now: datetime | None = None) -> IntelligenceSyncSummary:
        self._warehouse.ensure_intelligence_tables()
        run_now = now or datetime.now(tz=UTC)
        sync_version = int(run_now.timestamp() * 1000)
        state = self._warehouse.load_intelligence_sync_state(account=self._account)

        try:
            upstream_newest = self._record_upstream_observation(run_now)
            bots_rows = self._sync_bots(run_now, sync_version)
            bot_slugs = {r["bot_id"]: r["slug"] for r in bots_rows if r.get("bot_id")}
            if not bot_slugs:
                bot_slugs = self._warehouse.load_intelligence_bot_slugs(account=self._account)

            turns_since = _parse_ts(state.get("turns_updated_at")) if state else EPOCH
            turns_rows = self._sync_bot_turns(turns_since, run_now, sync_version)

            messages_last_id = _as_int(state.get("messages_last_id")) if state else 0
            messages_repaired_at = _parse_ts(state.get("messages_repaired_at")) if state else EPOCH
            needs_message_repair = messages_last_id > 0 and messages_repaired_at <= EPOCH
            messages_rows, max_msg_id = self._sync_bot_messages(
                messages_last_id,
                run_now,
                sync_version,
                changed_turns=turns_rows,
                run_one_time_repair=needs_message_repair,
            )

            events_written, container_synced, paseo_synced = self._sync_missing_transcripts(
                bot_slugs=bot_slugs,
                now=run_now,
                sync_version=sync_version,
            )

            max_bot_updated = max(
                (r["updated_at"] for r in bots_rows if r["updated_at"] > EPOCH),
                default=_parse_ts(state.get("bots_updated_at")) if state else EPOCH,
            )
            max_turn_ts = max(
                (
                    max(r["created_at"], r["started_at"], r["finished_at"], r["settled_at"])
                    for r in turns_rows
                ),
                default=turns_since,
            )
            if max_turn_ts < turns_since:
                max_turn_ts = turns_since
            max_msg_id = max(messages_last_id, max_msg_id)
            next_messages_repaired_at = (
                run_now if (needs_message_repair or messages_repaired_at <= EPOCH) else messages_repaired_at
            )

            self._warehouse.save_intelligence_sync_state(
                {
                    "account": self._account,
                    "bots_updated_at": max_bot_updated,
                    "turns_updated_at": max_turn_ts,
                    "messages_last_id": max_msg_id,
                    "messages_repaired_at": next_messages_repaired_at,
                    "transcripts_synced_at": run_now,
                    "last_sync_type": "incremental" if state else "full",
                    "status": "ok",
                    "error": "",
                    "bots_seen": len(bots_rows),
                    "turns_seen": len(turns_rows),
                    "messages_seen": len(messages_rows),
                    "events_seen": events_written,
                    "last_success_at": run_now,
                    "updated_at": run_now,
                    "sync_version": sync_version,
                }
            )
            return IntelligenceSyncSummary(
                bots_written=len(bots_rows),
                turns_written=len(turns_rows),
                messages_written=len(messages_rows),
                events_written=events_written,
                container_turns_synced=container_synced,
                paseo_fallback_turns_synced=paseo_synced,
                upstream_newest_turn_at=upstream_newest,
            )
        except Exception as exc:
            self._warehouse.save_intelligence_sync_state(
                {
                    "account": self._account,
                    "bots_updated_at": _parse_ts(state.get("bots_updated_at")) if state else EPOCH,
                    "turns_updated_at": _parse_ts(state.get("turns_updated_at")) if state else EPOCH,
                    "messages_last_id": _as_int(state.get("messages_last_id")) if state else 0,
                    "messages_repaired_at": _parse_ts(state.get("messages_repaired_at")) if state else EPOCH,
                    "transcripts_synced_at": _parse_ts(state.get("transcripts_synced_at")) if state else EPOCH,
                    "last_sync_type": "incremental" if state else "full",
                    "status": "error",
                    "error": f"{type(exc).__name__}: {exc}"[:1000],
                    "bots_seen": 0,
                    "turns_seen": 0,
                    "messages_seen": 0,
                    "events_seen": 0,
                    "last_success_at": _parse_ts(state.get("last_success_at")) if state else EPOCH,
                    "updated_at": run_now,
                    "sync_version": sync_version,
                }
            )
            raise

    def _record_upstream_observation(self, now: datetime) -> datetime | None:
        rows, _ = self._client.query(
            "SELECT id::text AS id, created_at FROM bot_turns ORDER BY created_at DESC LIMIT 1",
            limit=1,
        )
        if not rows:
            return None
        newest_at = _parse_ts(rows[0].get("created_at"))
        if newest_at <= EPOCH:
            return None
        record_upstream_observation(
            self._warehouse,
            self._logger,
            pipeline="intelligence",
            scope=self._account,
            upstream_newest_at=newest_at,
            upstream_newest_id=_as_str(rows[0].get("id")),
        )
        return newest_at

    def _sync_bots(self, now: datetime, sync_version: int) -> list[dict[str, Any]]:
        rows, _ = self._client.query(
            """
            SELECT id::text AS id, slug, name, role, is_primary, template, status, runtime,
                   host, repo, repo_url, provider, model, thinking, bg_provider, bg_model,
                   bg_thinking, notify_policy, created_by, created_at, updated_at, deleted_at
            FROM bots
            ORDER BY updated_at ASC, id ASC
            """,
            limit=self._page_size,
        )
        normalized = [
            normalize_bot_row(r, account=self._account, now=now, sync_version=sync_version)
            for r in rows
            if r.get("id")
        ]
        if normalized:
            self._warehouse.insert_intelligence_bots(normalized)
        return normalized

    def _sync_bot_turns(
        self, since: datetime, now: datetime, sync_version: int
    ) -> list[dict[str, Any]]:
        watermark = max(EPOCH, since - timedelta(seconds=TURN_SYNC_OVERLAP_SECONDS)) if since > EPOCH else EPOCH
        seen_by_id: dict[str, dict[str, Any]] = {}
        cursor_ts = watermark
        cursor_id = ""
        while True:
            where = ""
            if cursor_ts > EPOCH or cursor_id:
                ts_lit = _sql_quote(cursor_ts.isoformat())
                id_lit = _sql_quote(cursor_id)
                where = (
                    f"WHERE (GREATEST(created_at, COALESCE(started_at, created_at), "
                    f"COALESCE(finished_at, created_at), COALESCE(settled_at, created_at)), id::text) "
                    f"> ({ts_lit}::timestamptz, {id_lit})"
                )
            sql = f"""
                SELECT id::text AS id, bot_id::text AS bot_id, thread_id::text AS thread_id,
                       kind, model_class, trigger_message_id, routine_id::text AS routine_id,
                       status, outcome, replied, notify_count, host, agent_id, workspace_id,
                       runtime, provider, model, thinking, isolated_session, reused_agent,
                       transcript_seq, container_id, summary, error, gate_summary,
                       created_by, created_at, started_at, running_at, finished_at, settled_at,
                       GREATEST(created_at, COALESCE(started_at, created_at),
                                COALESCE(finished_at, created_at), COALESCE(settled_at, created_at)) AS sort_ts
                FROM bot_turns
                {where}
                ORDER BY sort_ts ASC, id ASC
            """
            rows, truncated = self._client.query(sql, limit=self._page_size)
            if not rows:
                break
            batch = [
                normalize_bot_turn_row(r, account=self._account, now=now, sync_version=sync_version)
                for r in rows
                if r.get("id")
            ]
            if batch:
                self._warehouse.insert_intelligence_bot_turns(batch)
                for item in batch:
                    seen_by_id[item["turn_id"]] = item
            last = rows[-1]
            cursor_ts = _parse_ts(last.get("sort_ts") or last.get("created_at"))
            cursor_id = _as_str(last.get("id"))
            if not truncated and len(rows) < self._page_size:
                break

        # Also re-read active/queued turns on incremental syncs: a failed turn
        # requeued for retry clears started_at/finished_at/settled_at, dropping
        # its sort_ts back to created_at (which can be older than turns_updated_at).
        if since > EPOCH:
            active_sql = """
                SELECT id::text AS id, bot_id::text AS bot_id, thread_id::text AS thread_id,
                       kind, model_class, trigger_message_id, routine_id::text AS routine_id,
                       status, outcome, replied, notify_count, host, agent_id, workspace_id,
                       runtime, provider, model, thinking, isolated_session, reused_agent,
                       transcript_seq, container_id, summary, error, gate_summary,
                       created_by, created_at, started_at, running_at, finished_at, settled_at
                FROM bot_turns
                WHERE status IN ('queued', 'starting', 'running')
                ORDER BY created_at ASC, id ASC
            """
            active_rows, _ = self._client.query(active_sql, limit=self._page_size)
            active_batch = [
                normalize_bot_turn_row(r, account=self._account, now=now, sync_version=sync_version)
                for r in active_rows
                if r.get("id") and _as_str(r.get("id")) not in seen_by_id
            ]
            if active_batch:
                self._warehouse.insert_intelligence_bot_turns(active_batch)
                for item in active_batch:
                    seen_by_id[item["turn_id"]] = item

        return list(seen_by_id.values())

    def _upsert_changed_bot_messages(
        self, candidates: Sequence[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Upsert only existing bot_messages whose mutable fields actually changed."""
        if not candidates:
            return []
        existing = self._warehouse.load_intelligence_bot_messages_by_ids(
            account=self._account,
            message_ids=[int(r["message_id"]) for r in candidates],
        )
        changed: list[dict[str, Any]] = []
        for row in candidates:
            stored = existing.get(int(row["message_id"]))
            if stored is None:
                changed.append(row)
                continue
            if any(stored.get(field) != row.get(field) for field in _BOT_MESSAGE_MUTABLE_FIELDS):
                changed.append(row)
        if changed:
            self._warehouse.insert_intelligence_bot_messages(changed)
        return changed

    def _sync_bot_messages(
        self,
        last_id: int,
        now: datetime,
        sync_version: int,
        *,
        changed_turns: Sequence[Mapping[str, Any]] = (),
        run_one_time_repair: bool = False,
    ) -> tuple[list[dict[str, Any]], int]:
        """Sync new bot_messages and re-read existing rows whose turn_id/steered_at may have changed.

        - Always fetches new messages with ``id > last_id``.
        - When ``last_id > 0``, also re-reads:
          1. A one-time full repair pass over ``id <= last_id`` if not yet repaired, OR
          2. A bounded recent window (``MESSAGE_RESYNC_LOOKBACK_HOURS``) plus messages
             referenced by turns that changed in the same sync (covering late manual
             retries outside the recent window).
        - Existing rows are only upserted when their stored values actually differ,
          avoiding unnecessary ``ingested_at`` churn in ``timeline.events``.
        - Returns ``(written_rows, max_seen_message_id)``; ``messages_last_id`` never
          moves backwards.
        """
        written: list[dict[str, Any]] = []
        floor_id = max(0, last_id)
        cursor_id = floor_id
        max_seen_id = floor_id

        # 1. New messages strictly after last_id.
        while True:
            sql = f"""
                SELECT id, bot_id::text AS bot_id, thread_id::text AS thread_id,
                       turn_id::text AS turn_id, role, origin_class, author, body,
                       created_at, steered_at
                FROM bot_messages
                WHERE id > {cursor_id}
                ORDER BY id ASC
            """
            rows, truncated = self._client.query(sql, limit=self._page_size)
            if not rows:
                break
            batch = [
                normalize_bot_message_row(r, account=self._account, now=now, sync_version=sync_version)
                for r in rows
                if r.get("id") is not None
            ]
            if batch:
                self._warehouse.insert_intelligence_bot_messages(batch)
                written.extend(batch)
            cursor_id = _as_int(rows[-1].get("id"), default=cursor_id)
            max_seen_id = max(max_seen_id, cursor_id)
            if not truncated and len(rows) < self._page_size:
                break

        if floor_id <= 0:
            return written, max_seen_id

        # 2. Re-read existing messages (id <= floor_id) to catch turn_id / steered_at updates.
        candidates_by_id: dict[int, dict[str, Any]] = {}
        if run_one_time_repair:
            repair_cursor = 0
            while True:
                sql = f"""
                    SELECT id, bot_id::text AS bot_id, thread_id::text AS thread_id,
                           turn_id::text AS turn_id, role, origin_class, author, body,
                           created_at, steered_at
                    FROM bot_messages
                    WHERE id > {repair_cursor} AND id <= {floor_id}
                    ORDER BY id ASC
                """
                rows, truncated = self._client.query(sql, limit=self._page_size)
                if not rows:
                    break
                for r in rows:
                    if r.get("id") is not None:
                        item = normalize_bot_message_row(
                            r, account=self._account, now=now, sync_version=sync_version
                        )
                        candidates_by_id[int(item["message_id"])] = item
                repair_cursor = _as_int(rows[-1].get("id"), default=repair_cursor)
                if not truncated and len(rows) < self._page_size:
                    break
        else:
            # 2a. Bounded recent lookback window (covers 24h automatic retries + steering).
            cutoff_lit = _sql_quote((now - timedelta(hours=MESSAGE_RESYNC_LOOKBACK_HOURS)).isoformat())
            win_cursor = 0
            while True:
                sql = f"""
                    SELECT id, bot_id::text AS bot_id, thread_id::text AS thread_id,
                           turn_id::text AS turn_id, role, origin_class, author, body,
                           created_at, steered_at
                    FROM bot_messages
                    WHERE created_at >= {cutoff_lit}::timestamptz
                      AND id > {win_cursor} AND id <= {floor_id}
                    ORDER BY id ASC
                """
                rows, truncated = self._client.query(sql, limit=self._page_size)
                if not rows:
                    break
                for r in rows:
                    if r.get("id") is not None:
                        item = normalize_bot_message_row(
                            r, account=self._account, now=now, sync_version=sync_version
                        )
                        candidates_by_id[int(item["message_id"])] = item
                win_cursor = _as_int(rows[-1].get("id"), default=win_cursor)
                if not truncated and len(rows) < self._page_size:
                    break

            # 2b. Messages linked to turns that changed in this sync (covers late manual Retry).
            changed_turn_ids = sorted(
                {_as_str(t.get("turn_id")) for t in changed_turns if _as_str(t.get("turn_id"))}
            )
            changed_trigger_ids = sorted(
                {
                    int(t["trigger_message_id"])
                    for t in changed_turns
                    if _as_int(t.get("trigger_message_id")) > 0
                    and _as_int(t.get("trigger_message_id")) <= floor_id
                }
            )
            for idx in range(0, len(changed_turn_ids), _CHANGED_TURN_ID_CHUNK_SIZE):
                chunk = changed_turn_ids[idx : idx + _CHANGED_TURN_ID_CHUNK_SIZE]
                in_list = ", ".join(_sql_quote(tid) for tid in chunk)
                sql = f"""
                    SELECT id, bot_id::text AS bot_id, thread_id::text AS thread_id,
                           turn_id::text AS turn_id, role, origin_class, author, body,
                           created_at, steered_at
                    FROM bot_messages
                    WHERE turn_id::text IN ({in_list})
                    ORDER BY id ASC
                """
                rows, _ = self._client.query(sql, limit=self._page_size)
                for r in rows:
                    if r.get("id") is not None and _as_int(r.get("id")) <= floor_id:
                        item = normalize_bot_message_row(
                            r, account=self._account, now=now, sync_version=sync_version
                        )
                        candidates_by_id[int(item["message_id"])] = item
            for idx in range(0, len(changed_trigger_ids), _CHANGED_TURN_ID_CHUNK_SIZE):
                chunk = changed_trigger_ids[idx : idx + _CHANGED_TURN_ID_CHUNK_SIZE]
                in_list = ", ".join(str(mid) for mid in chunk)
                sql = f"""
                    SELECT id, bot_id::text AS bot_id, thread_id::text AS thread_id,
                           turn_id::text AS turn_id, role, origin_class, author, body,
                           created_at, steered_at
                    FROM bot_messages
                    WHERE id IN ({in_list})
                    ORDER BY id ASC
                """
                rows, _ = self._client.query(sql, limit=self._page_size)
                for r in rows:
                    if r.get("id") is not None and _as_int(r.get("id")) <= floor_id:
                        item = normalize_bot_message_row(
                            r, account=self._account, now=now, sync_version=sync_version
                        )
                        candidates_by_id[int(item["message_id"])] = item

        if candidates_by_id:
            updated = self._upsert_changed_bot_messages(list(candidates_by_id.values()))
            written.extend(updated)

        return written, max_seen_id

    def _sync_missing_transcripts(
        self,
        *,
        bot_slugs: Mapping[str, str],
        now: datetime,
        sync_version: int,
    ) -> tuple[int, int, int]:
        """Import ``transcript_entries`` for turns without a host-disk session.

        Covers:
        1. Every V2 container bot turn (``runtime = 'container'`` or non-empty
           ``container_id``) that has an ``agent_id`` (or container transcript)
           and no host-disk session in PDW.
        2. Any finished V1 Paseo bot turn older than ``paseo_fallback_grace_seconds``
           whose host-disk transcript still hasn't landed in PDW.
        """
        candidates = self._warehouse.load_intelligence_turns_needing_transcripts(
            account=self._account,
            paseo_grace_before=now - timedelta(seconds=self._paseo_fallback_grace_seconds),
        )
        if not candidates:
            return 0, 0, 0

        events_written = 0
        container_synced = 0
        paseo_synced = 0
        seen_agent_keys: set[tuple[str, str]] = set()

        for turn in candidates:
            host = _as_str(turn.get("host"))
            agent_id = _as_str(turn.get("agent_id"))
            if not agent_id:
                continue
            key = (host, agent_id)
            if key in seen_agent_keys:
                continue
            seen_agent_keys.add(key)

            session_id = intelligence_session_id_for_turn(turn)
            last_seq = self._warehouse.max_intelligence_event_seq(session_id=session_id)
            entries = self._fetch_transcript_entries(host=host, agent_id=agent_id, after_seq=last_seq)
            if not entries:
                continue

            bot_slug = bot_slugs.get(_as_str(turn.get("bot_id")), "")
            normalized = [
                normalize_transcript_entry_row(
                    entry,
                    turn=turn,
                    bot_slug=bot_slug,
                    account=self._account,
                    now=now,
                    sync_version=sync_version,
                )
                for entry in entries
            ]
            if normalized:
                self._warehouse.insert_agent_session_events(normalized)
                events_written += len(normalized)
                if _as_str(turn.get("runtime")) == "container" or _as_str(turn.get("container_id")):
                    container_synced += 1
                else:
                    paseo_synced += 1

        return events_written, container_synced, paseo_synced

    def _fetch_transcript_entries(
        self, *, host: str, agent_id: str, after_seq: int
    ) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        cursor_seq = after_seq
        host_clause = f"host = {_sql_quote(host)} AND " if host else ""
        while True:
            sql = f"""
                SELECT host, agent_id, seq_start, seq_end, turn_id, provider,
                       at, item, kind, tool, status, text, received_at
                FROM transcript_entries
                WHERE {host_clause}agent_id = {_sql_quote(agent_id)}
                  AND seq_start > {cursor_seq}
                ORDER BY seq_start ASC, seq_end ASC
            """
            rows, truncated = self._client.query(sql, limit=self._page_size)
            if not rows:
                break
            results.extend(rows)
            cursor_seq = _as_int(rows[-1].get("seq_start"), default=cursor_seq)
            if not truncated and len(rows) < self._page_size:
                break
        return results


def public_summary(summary: IntelligenceSyncSummary) -> dict[str, Any]:
    return {
        "bots_written": summary.bots_written,
        "turns_written": summary.turns_written,
        "messages_written": summary.messages_written,
        "events_written": summary.events_written,
        "container_turns_synced": summary.container_turns_synced,
        "paseo_fallback_turns_synced": summary.paseo_fallback_turns_synced,
    }
