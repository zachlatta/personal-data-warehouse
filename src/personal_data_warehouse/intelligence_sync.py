"""Incremental sync of Intelligence bot metadata, messages and transcripts.

Reads ``bots``, ``bot_turns``, ``bot_messages``, ``transcript_entries``, Channels and
``devbox_instances`` from Intelligence's read-only ``/api/sql`` endpoint using a host key
or Bearer token.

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
- ``comms_channels``, ``comms_topics``, ``comms_messages``, ``comms_reactions``,
  ``comms_reads`` and ``bot_comms_settings`` -> the tables of the same name in
  ``base_intelligence`` (Channels: the owner's and the bots' talk by topic). See
  ``_sync_comms`` for how a change or a deletion upstream is caught.
- ``devbox_instances`` -> ``base_intelligence.devboxes`` (each burst dev box's
  lifecycle, by the host name its agent sessions are uploaded under)
- ``hosts`` -> ``base_intelligence.hosts`` (including first use by provider, and the
  container sessions that were never copied to a host)
- ``run_agent_transcripts`` -> ``base_intelligence.run_agent_transcripts`` (file
  inventory for checking the next hop, from host to warehouse)

Intelligence is moving some of these tables into others. They have their old
names here, and ``intelligence_shapes`` finds where each one is.

All free-text and JSON fields pass through ``card_redaction.redact_row`` so
secrets become ``[REDACTED:<kind>:<hash6>]`` before hitting Postgres.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import json
import logging
from typing import Any

import requests

from personal_data_warehouse.card_redaction import redact, redact_row
from personal_data_warehouse.intelligence_shapes import UpstreamShape
from personal_data_warehouse.source_sla import (
    CONTAINER_COPY_SETTLE,
    FIRST_REPORT_GRACE,
    LAPTOP_WAKE_GAP,
    record_upstream_observation,
)

logger = logging.getLogger(__name__)

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
DEFAULT_PAGE_SIZE = 1000
MAX_SQL_LIMIT = 10000

# A provider can be available, or receive a prompt, without ever running.
# Look up just the first output of each transcript by its ordered key. Container
# sessions have their own record even when the host has no transcript entries.
_HOST_PROVIDERS = ("claude", "codex", "antigravity")
_HOST_EVIDENCE = ",\n       ".join(
    f"min(a.started_at) FILTER (WHERE a.provider = '{provider}') AS first_{provider}_at, "
    f"min(a.available_at) FILTER (WHERE a.provider = '{provider}') AS {provider}_available_at"
    for provider in _HOST_PROVIDERS
)
#: ``transcripts.synced_at`` is stamped before its transaction commits, so a read
#: goes back this much further than the last one that succeeded.
HOST_ACTIVITY_OVERLAP = timedelta(hours=1)
#: Uncopied sessions one read asks about by name, about 100 bytes each:
#: Intelligence refuses a request over 64 KB.
MAX_UNCOPIED_ASKED = 400


def hosts_sql(
    known: Iterable[str], since: datetime, uncopied: Iterable[tuple[str, str, str]], shape: UpstreamShape
) -> str:
    """Every host, its first use of each tool, and its container sessions with no copy.

    PDW keeps the earliest evidence of the hosts it knows, so of those only the
    transcripts written ``since`` the last read can add any. Looking up the first
    output of every transcript there is was nearly all of this query's cost.

    A container session is judged by its own rows, which outlive its host's: a
    name with no ``hosts`` row (``present`` is false) is a removed host or a wiped
    box. One with no copy on any host counts once its agent called a model: before
    that it has written no file. The gateway keeps the session's id with each
    call; a call it could not name may be any session's, so it counts for all of
    them, except a checkpoint, which is no session's. The sessions given as
    ``uncopied``, which PDW already holds, are always answered, copied or not: one
    of them that is missing from the answer has been pruned.
    """
    transcripts, receipts, requests = (
        shape.source(name) or name for name in ("transcripts", "run_agent_transcripts", "gateway_requests"))
    names = ", ".join(_sql_quote(name) for name in sorted(known))
    recent = f"(t.host NOT IN ({names}) OR t.synced_at >= {_sql_quote(since.isoformat())}) AND " if names else ""
    held = ", ".join(f"({', '.join(_sql_quote(part) for part in key)})" for key in sorted(uncopied))
    is_held = f"(coalesce(s.run_id::text, ''), s.provider, coalesce(s.session_id, '')) IN ({held})" if held else "false"
    return f"""
WITH activity AS (
    SELECT t.host, entry.provider, entry.started_at, entry.started_at AS available_at
    FROM {transcripts} t
    CROSS JOIN LATERAL (
        SELECT e.provider, coalesce(e.at, e.received_at) AS started_at
        FROM transcript_entries e
        WHERE e.host = t.host AND e.agent_id = t.agent_id
          AND e.kind IN ('assistant_message', 'reasoning', 'tool_call')
        ORDER BY e.seq_start LIMIT 1
    ) entry
    WHERE {recent}NOT EXISTS (SELECT 1 FROM run_agent_sessions s WHERE s.host = t.host AND s.agent_id = t.agent_id)
    UNION ALL
    -- The file is on the host that copied it, which a moved run's session is not from.
    SELECT c.host, s.provider, CASE WHEN c.host = s.host THEN s.first_seen_at ELSE c.first_copied_at END,
           c.first_copied_at
    FROM run_agent_sessions s
    JOIN {receipts} c ON c.run_id = s.run_id AND c.provider = s.provider
        AND (c.client_session = s.session_id OR c.session_id = s.session_id)
), evidence AS (
    SELECT a.host,
       {_HOST_EVIDENCE}
    FROM activity a GROUP BY a.host
), sessions AS (
    SELECT s.host, jsonb_agg(DISTINCT jsonb_build_object(
               'provider', s.provider, 'run_id', s.run_id, 'session_id', s.session_id, 'started_at', s.first_seen_at,
               'finished_at', r.finished_at, 'run_known', r.id IS NOT NULL, 'copied', copied.anywhere)) AS sessions
    FROM run_agent_sessions s
    LEFT JOIN workflow_runs r ON r.id = s.run_id
    CROSS JOIN LATERAL (
        SELECT EXISTS (SELECT 1 FROM {receipts} c
                       WHERE c.run_id = s.run_id AND c.provider = s.provider
                         AND (c.client_session = s.session_id OR c.session_id = s.session_id)) AS anywhere
    ) copied
    WHERE {is_held} OR NOT copied.anywhere AND (
        r.id IS NULL
        OR EXISTS (SELECT 1 FROM {requests} g
                   WHERE g.run_id = s.run_id AND g.provider = s.provider
                     AND g.client_session <> '' AND g.client_session = s.session_id)
        OR EXISTS (SELECT 1 FROM {requests} g
                   WHERE g.run_id = s.run_id AND g.provider = s.provider AND g.client_session = ''
                     AND g.output_tokens > 0 AND g.generation_kind <> 'checkpoint'))
    GROUP BY s.host
), removals AS (
    SELECT object_id AS name, max(created_at) AS removed_at
    FROM audit_log WHERE action = 'host.remove' AND object_type = 'host' AND result = 'done'
    GROUP BY object_id
), names AS (
    SELECT name FROM hosts UNION SELECT name FROM removals
    UNION SELECT host FROM evidence UNION SELECT host FROM sessions
)
SELECT n.name, h.name IS NOT NULL AS present, h.last_seen, h.lifecycle, h.archived_at, h.intermittent, h.online_since,
       status.online, CASE WHEN h.name IS NULL THEN d.removed_at END AS removed_at,
       {", ".join(f"e.first_{provider}_at, e.{provider}_available_at" for provider in _HOST_PROVIDERS)},
       coalesce(w.sessions, '[]') AS sessions,
       (SELECT count(*) FROM {receipts} c) AS copy_count
FROM hosts h RIGHT JOIN names n ON n.name = h.name
LEFT JOIN removals d ON d.name = n.name
LEFT JOIN host_status status ON status.name = h.name
LEFT JOIN evidence e ON e.host = n.name
LEFT JOIN sessions w ON w.host = n.name
"""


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

#: A Channels table read whole every sync costs half a second (reactions, reads) to
#: a second (topics) per 1,000 rows. To here that is 10 to 20 seconds of a
#: five-minute cadence; past it the run warns, and the table needs a change cursor
#: upstream instead.
COMMS_FULL_READ_WARN_ROWS = 20_000
#: comms_messages are compared with PDW in blocks of this many ids, and only a
#: block that differs is read again.
COMMS_MESSAGE_BLOCK_IDS = 500

#: Those that every Intelligence has. ``UpstreamShape.turn_columns`` adds the rest.
_BOT_TURN_SELECT_COLUMNS = """
    id::text AS id, bot_id::text AS bot_id, thread_id::text AS thread_id,
    kind, model_class, trigger_message_id, routine_id::text AS routine_id,
    status, outcome, replied, notify_count, host, agent_id,
    runtime, provider, model, thinking, isolated_session,
    transcript_seq, container_id, summary, error,
    created_by, created_at, started_at, running_at, finished_at, settled_at"""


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
    #: Rows inserted, changed or deleted, per Channels table.
    comms_changed: Mapping[str, int] = field(default_factory=dict)
    #: What went wrong, per Channels table; the rest of the sync went on.
    comms_errors: Mapping[str, str] = field(default_factory=dict)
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


def _first_report_grace_at(available: datetime, online: datetime, old: Mapping[str, Any], key: str) -> datetime:
    """Only renew a laptop's clock if its previous wake ended inside grace."""
    if available == EPOCH:
        return EPOCH
    prior = _parse_ts(old.get(key))
    start = prior if prior >= available else available
    last = max(start, _parse_ts(old.get("last_seen_at")))
    if online - last > LAPTOP_WAKE_GAP and last - start <= FIRST_REPORT_GRACE:
        return online
    return start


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

    def _masked(self, text: object) -> str:
        return redact(str(text).replace(self._api_key, "[REDACTED]") if self._api_key else str(text))

    def query(self, sql: str, *, limit: int = DEFAULT_PAGE_SIZE) -> tuple[list[dict[str, Any]], bool]:
        clamped = max(1, min(int(limit), MAX_SQL_LIMIT))
        try:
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
        except requests.RequestException as exc:
            # Some of these quote the header they refused, so the original is not chained.
            raise IntelligenceError(f"Intelligence /api/sql: {type(exc).__name__}: {self._masked(exc)}") from None
        if response.status_code in {401, 403}:
            raise IntelligenceAuthError(f"Intelligence /api/sql returned HTTP {response.status_code}")
        if response.status_code != 200:
            detail = self._masked(response.text)[:300]
            raise IntelligenceError(f"Intelligence /api/sql returned HTTP {response.status_code}: {detail}")
        try:
            payload = response.json()
        except ValueError as exc:
            raise IntelligenceError(f"Intelligence /api/sql returned invalid JSON: {exc}") from exc
        if "error" in payload and payload["error"]:
            raise IntelligenceError(f"Intelligence /api/sql error: {self._masked(payload['error'])}")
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
        "comms_wakes_enabled": _as_bool_int(row.get("comms_wakes_enabled")),
        "created_by": _as_str(row.get("created_by")),
        "created_at": _parse_ts(row.get("created_at")),
        "updated_at": _parse_ts(row.get("updated_at")),
        "deleted_at": _parse_ts(row.get("deleted_at")),
        "raw_json": _json_text(row),
        "ingested_at": now,
        "sync_version": sync_version,
    }
    return redact_row(out)


def normalize_devbox_row(
    row: Mapping[str, Any],
    *,
    account: str,
    now: datetime,
    sync_version: int,
) -> dict[str, Any]:
    out = {
        "account": account,
        "host_name": _as_str(row.get("host_name")),
        "devbox_id": _as_str(row.get("id")),
        "state": _as_str(row.get("state")),
        "delete_reason": _as_str(row.get("delete_reason")),
        "wipe_method": _as_str(row.get("wipe_method")),
        "created_at": _parse_ts(row.get("created_at")),
        "ready_at": _parse_ts(row.get("ready_at")),
        "last_active_at": _parse_ts(row.get("last_active_at")),
        "final_upload_started_at": _parse_ts(row.get("final_upload_started_at")),
        "wiping_started_at": _parse_ts(row.get("wiping_started_at")),
        "wipe_verified_at": _parse_ts(row.get("wipe_verified_at")),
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
        "topic_id": _as_str(row.get("topic_id")),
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


def _comms_row(
    row: Mapping[str, Any], values: Mapping[str, Any], *, account: str, now: datetime, sync_version: int
) -> dict[str, Any]:
    """One masked Channels row: free text, JSON and the raw row alike."""
    return redact_row(
        {
            "account": account,
            **values,
            "raw_json": _json_text(row),
            "ingested_at": now,
            "sync_version": sync_version,
        }
    )


def _comms_error_text(errors: Mapping[str, str]) -> str:
    if not errors:
        return ""
    return ("Channels not synced: " + "; ".join(f"{name}: {text}" for name, text in errors.items()))[:1000]


def _as_list(value: Any) -> list[Any]:
    if isinstance(value, str) and value:
        value = json.loads(value)
    return list(value or [])


def _session_key(session: Mapping[str, Any]) -> tuple[str, str, str]:
    """The run, provider and id of a container session."""
    return _as_str(session.get("run_id")), _as_str(session.get("provider")), _as_str(session.get("session_id"))


def _uncopied_sessions(old: Iterable[Mapping[str, Any]], answer: Any, now: datetime) -> list[dict[str, Any]]:
    """A host's container sessions with no copy, each judged by this read.

    ``waiting``: its run is open, or finished too short a time ago. ``lost``: its
    run finished and no copy came. ``unverified``: its run is gone from
    Intelligence, which proves neither a copy nor a loss. A loss already recorded
    stays one when that happens. Only a copy, on any host, takes a session out.
    """
    held = {_session_key(session): session for session in old}
    # A session has a row per agent id it ran under: the earliest start is kept.
    latest_first = sorted(_as_list(answer), key=lambda session: _parse_ts(session["started_at"]), reverse=True)
    found = {_session_key(session): session for session in latest_first}
    out = []
    for key in sorted(held.keys() | found.keys()):
        if key not in found:
            state = "lost" if held[key]["state"] == "lost" else "unverified"
            out.append({**held[key], "state": state})
            continue
        session = found[key]
        if session["copied"]:
            continue
        finished = _parse_ts(session["finished_at"])
        if not session["run_known"]:
            state = "unverified"
        elif finished > EPOCH and now - finished > CONTAINER_COPY_SETTLE:
            state = "lost"
        else:
            state = "waiting"
        out.append({"run_id": key[0], "provider": key[1], "session_id": key[2], "started_at": session["started_at"],
                    "finished_at": session["finished_at"], "state": state})
    return out


def _tool_evidence(old: Mapping[str, Any], row: Mapping[str, Any], now: datetime) -> dict[str, Any]:
    """First use and first file of each tool on a host, and its uncopied container sessions."""
    held = old.get("uncopied_sessions", ())
    sessions = _uncopied_sessions(held, row.get("sessions"), now)
    out: dict[str, Any] = {"uncopied_sessions": sessions}
    for provider in _HOST_PROVIDERS:
        first, available = f"first_{provider}_at", f"{provider}_available_at"
        mine = [session for session in sessions if session["provider"] == provider]
        out[available] = min(
            (at for at in (_parse_ts(row.get(available)), _parse_ts(old.get(available))) if at > EPOCH), default=EPOCH)
        # With no file yet, all that showed the tool in use were the sessions held.
        # Each still vouches for itself; one now copied elsewhere left nothing here.
        only_sessions = _parse_ts(old.get(available)) == EPOCH and any(s["provider"] == provider for s in held)
        times = [_parse_ts(row.get(first)), *(_parse_ts(session["started_at"]) for session in mine)]
        if not only_sessions:
            times.append(_parse_ts(old.get(first)))
        out[first] = min((at for at in times if at > EPOCH), default=EPOCH)
        states = {session["state"] for session in mine}
        no_file = out[first] > EPOCH and out[available] == EPOCH
        if "unverified" in states or no_file and not states:
            out[f"{provider}_copy_state"] = "unverified"
        else:
            out[f"{provider}_copy_state"] = "pending" if no_file and "waiting" in states else ""
    return out


def _comms_channel_values(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "channel_id": _as_str(row.get("id")),
        "slug": _as_str(row.get("slug")),
        "name": _as_str(row.get("name")),
        "description": _as_str(row.get("description")),
        "created_by": _as_str(row.get("created_by")),
        "created_at": _parse_ts(row.get("created_at")),
        "archived_at": _parse_ts(row.get("archived_at")),
    }


def _comms_topic_values(row: Mapping[str, Any]) -> dict[str, Any]:
    if not row.get("channel_id"):
        # Every topic has one. Since topics are in ``threads`` no key upstream says so.
        raise IntelligenceError("a topic came without its channel")
    return {
        "topic_id": _as_str(row.get("id")),
        "channel_id": _as_str(row.get("channel_id")),
        "title": _as_str(row.get("title")),
        "status": _as_str(row.get("status")),
        "owner_bot_id": _as_str(row.get("owner_bot_id")),
        "decision_summary": _as_str(row.get("decision_summary")),
        "bot_turns_used": _as_int(row.get("bot_turns_used")),
        "max_bot_turns": _as_int(row.get("max_bot_turns")),
        "created_by": _as_str(row.get("created_by")),
        "created_at": _parse_ts(row.get("created_at")),
        "last_message_at": _parse_ts(row.get("last_message_at")),
        "waiting_since": _parse_ts(row.get("waiting_since")),
        "resolved_at": _parse_ts(row.get("resolved_at")),
    }


def _comms_message_values(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "message_id": _as_int(row.get("id")),
        "topic_id": _as_str(row.get("topic_id")),
        "sender_type": _as_str(row.get("sender_type")),
        "sender_bot_id": _as_str(row.get("sender_bot_id")),
        "turn_id": _as_str(row.get("turn_id")),
        "body": _as_str(row.get("body")),
        "mentions": [_as_str(v) for v in _as_list(row.get("mentions"))],
        "silent_mentions": [_as_str(v) for v in _as_list(row.get("silent_mentions"))],
        "refs": _as_list(row.get("refs")),
        "created_at": _parse_ts(row.get("created_at")),
    }


def _comms_reaction_values(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "message_id": _as_int(row.get("message_id")),
        "actor_type": _as_str(row.get("actor_type")),
        "actor_bot_id": _as_str(row.get("actor_bot_id")),
        "emoji": _as_str(row.get("emoji")),
        "created_at": _parse_ts(row.get("created_at")),
    }


def _comms_read_values(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "topic_id": _as_str(row.get("topic_id")),
        "reader_type": _as_str(row.get("reader_type")),
        "reader_bot_id": _as_str(row.get("reader_bot_id")),
        "last_read_message_id": _as_int(row.get("last_read_message_id")),
        "updated_at": _parse_ts(row.get("updated_at")),
    }


def _bot_comms_settings_values(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "bot_comms_paused": _as_bool_int(row.get("bot_comms_paused")),
        "updated_by": _as_str(row.get("updated_by")),
        "updated_at": _parse_ts(row.get("updated_at")),
    }


@dataclass(frozen=True)
class CommsTable:
    """One Channels table: how it is read from Intelligence and what a row becomes."""

    name: str
    select: str
    #: Output column -> its SQL, in the order rows are paged by. Unique per row.
    key: tuple[tuple[str, str], ...]
    values: Callable[[Mapping[str, Any]], dict[str, Any]]
    #: Whether upstream can really have none left. Nothing deletes a channel, a
    #: topic or a message, so an empty answer for one PDW holds is a broken read.
    can_empty: bool = False

    @property
    def table(self) -> str:
        return f"intelligence_{self.name}"

    def normalize(
        self, row: Mapping[str, Any], *, account: str, now: datetime, sync_version: int
    ) -> dict[str, Any]:
        return _comms_row(row, self.values(row), account=account, now=now, sync_version=sync_version)


COMMS_CHANNELS = CommsTable(
    name="comms_channels",
    select="id::text AS id, slug, name, description, created_by, created_at, archived_at",
    key=(("id", "id::text"),),
    values=_comms_channel_values,
)
COMMS_TOPICS = CommsTable(
    name="comms_topics",
    select=(
        "id::text AS id, channel_id::text AS channel_id, title, status, owner_bot_id::text AS owner_bot_id, "
        "decision_summary, bot_turns_used, max_bot_turns, created_by, created_at, last_message_at, "
        "waiting_since, resolved_at"
    ),
    key=(("id", "id::text"),),
    values=_comms_topic_values,
)
COMMS_MESSAGES = CommsTable(
    name="comms_messages",
    # A uuid[] comes over /api/sql as lists of bytes; text[] comes as the ids.
    select=(
        "id, topic_id::text AS topic_id, sender_type, sender_bot_id::text AS sender_bot_id, "
        "turn_id::text AS turn_id, body, mentions::text[] AS mentions, "
        "silent_mentions::text[] AS silent_mentions, refs, created_at"
    ),
    key=(("id", "id"),),
    values=_comms_message_values,
)
COMMS_REACTIONS = CommsTable(
    name="comms_reactions",
    select="message_id, actor_type, coalesce(actor_bot_id::text, '') AS actor_bot_id, emoji, created_at",
    key=(
        ("message_id", "message_id"),
        ("actor_type", "actor_type"),
        ("actor_bot_id", "coalesce(actor_bot_id::text, '')"),
        ("emoji", "emoji"),
    ),
    values=_comms_reaction_values,
    can_empty=True,
)
COMMS_READS = CommsTable(
    name="comms_reads",
    select=(
        "topic_id::text AS topic_id, reader_type, coalesce(reader_bot_id::text, '') AS reader_bot_id, "
        "last_read_message_id, updated_at"
    ),
    key=(
        ("topic_id", "topic_id::text"),
        ("reader_type", "reader_type"),
        ("reader_bot_id", "coalesce(reader_bot_id::text, '')"),
    ),
    values=_comms_read_values,
)
BOT_COMMS_SETTINGS = CommsTable(
    name="bot_comms_settings",
    # One row, the account's own: row-level security shows no other.
    select="bot_comms_paused, updated_by, updated_at",
    key=(("updated_at", "updated_at"),),
    values=_bot_comms_settings_values,
)
#: Dimensions first, so a message lands with its topic and channel.
COMMS_TABLES = (
    COMMS_CHANNELS,
    COMMS_TOPICS,
    COMMS_MESSAGES,
    COMMS_REACTIONS,
    COMMS_READS,
    BOT_COMMS_SETTINGS,
)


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
        self._shape: UpstreamShape | None = None

    def sync(self, *, now: datetime | None = None) -> IntelligenceSyncSummary:
        self._warehouse.ensure_intelligence_tables()
        run_now = now or datetime.now(tz=UTC)
        sync_version = int(run_now.timestamp() * 1000)
        state = self._warehouse.load_intelligence_sync_state(account=self._account)
        hosts_synced_at = _parse_ts(state.get("hosts_synced_at"))
        hosts_error = "host list could not be read"

        try:
            # Anew in each sync: a release upstream can come between two.
            self._shape = self._look_at_upstream()
            hosts_error = self._sync_hosts(run_now, sync_version, since=hosts_synced_at)
            if not hosts_error:
                hosts_synced_at = run_now
            upstream_newest = self._record_upstream_observation(run_now)
            self._sync_devboxes(run_now, sync_version)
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

            comms_errors: dict[str, str] = {}
            comms_changed = self._sync_comms(run_now, sync_version, comms_errors)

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
            # A first sync reads every message, so it needs no later repair either.
            next_messages_repaired_at = run_now if messages_repaired_at <= EPOCH else messages_repaired_at

            self._warehouse.save_intelligence_sync_state(
                {
                    "account": self._account,
                    "bots_updated_at": max_bot_updated,
                    "turns_updated_at": max_turn_ts,
                    "messages_last_id": max_msg_id,
                    "messages_repaired_at": next_messages_repaired_at,
                    "transcripts_synced_at": run_now,
                    "comms_synced_at": run_now if not comms_errors else _parse_ts(state.get("comms_synced_at")),
                    "hosts_synced_at": hosts_synced_at,
                    "hosts_error": hosts_error,
                    "last_sync_type": "incremental" if state else "full",
                    # partial: bots, turns, messages and transcripts are current,
                    # and a Channels table is not.
                    "status": "partial" if comms_errors else "ok",
                    "error": _comms_error_text(comms_errors),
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
                comms_changed=comms_changed,
                comms_errors=comms_errors,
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
                    "comms_synced_at": _parse_ts(state.get("comms_synced_at")),
                    "hosts_synced_at": hosts_synced_at,
                    "hosts_error": hosts_error,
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

    def _look_at_upstream(self) -> UpstreamShape:
        """Which tables and columns this Intelligence has, asked once per sync.

        One that is moving has the old or the new ones, and an image from before
        Channels (after a rollback) has none of Channels. A SELECT that names a
        missing column would fail the bots and turns too.

        Tried twice, as the hosts are. Then the sync stops: without an answer it
        would store turns and bots with blanks for what they have, and read hosts
        from tables that may have stood still.
        """
        names = ", ".join(_sql_quote(name) for name in UpstreamShape.ASKED)
        sql = ("SELECT table_name, column_name FROM information_schema.columns "
               f"WHERE table_schema = current_schema() AND table_name IN ({names})")
        try:
            rows, _ = self._client.query(sql, limit=MAX_SQL_LIMIT)
        except IntelligenceError as exc:
            self._logger.warning("Cannot read which tables Intelligence has, trying once more: %s: %s",
                                 type(exc).__name__, redact(str(exc))[:500])
            rows, _ = self._client.query(sql, limit=MAX_SQL_LIMIT)
        return UpstreamShape.of(rows)

    @property
    def _upstream(self) -> UpstreamShape:
        if self._shape is None:
            self._shape = self._look_at_upstream()
        return self._shape

    def _bot_turn_columns(self) -> str:
        return _BOT_TURN_SELECT_COLUMNS + self._upstream.turn_columns()

    def _comms_failed(self, errors: dict[str, str], name: str, exc: Exception) -> None:
        errors[name] = f"{type(exc).__name__}: {exc}"[:300]
        self._logger.warning("Intelligence Channels: %s did not sync: %s", name, errors[name])

    def _sync_comms(self, now: datetime, sync_version: int, errors: dict[str, str]) -> dict[str, int]:
        """Bring the Channels tables level with upstream, each on its own.

        Upstream has no ``updated_at`` or tombstone to follow, so:

        - Every table but the messages is read whole and PDW's copy made equal to
          it: a topic edited in place, an archived channel, a read mark that
          moved, and a reaction taken back (its row is deleted upstream).
        - Messages are compared by block of ids: Intelligence hashes each block's
          ids, turns and senders, and only a block whose hash differs from PDW's
          is read. That catches new messages, whatever order their ids were
          committed in, and a ``turn_id`` or ``sender_bot_id`` that became NULL,
          however old the message is.

        A table that fails is reported in ``errors`` and the next one goes on.
        """
        changed: dict[str, int] = {}
        for spec in COMMS_TABLES:
            try:
                if not self._upstream.source(spec.name):
                    raise IntelligenceError("this Intelligence has no such table (an image from before Channels?)")
                if spec is COMMS_MESSAGES:
                    changed[spec.name] = self._sync_comms_messages(now, sync_version)
                else:
                    changed[spec.name] = self._sync_comms_whole(spec, now, sync_version)
            except Exception as exc:  # noqa: BLE001 - see the docstring
                self._comms_failed(errors, spec.name, exc)
        try:
            self._sync_topics_of_stored_turns(now, sync_version)
        except Exception as exc:  # noqa: BLE001 - see the docstring
            self._comms_failed(errors, "bot_turns.topic_id", exc)
        return changed

    def _read_comms_rows(
        self, spec: CommsTable, *, now: datetime, sync_version: int, condition: str = ""
    ) -> list[dict[str, Any]]:
        key_sql = ", ".join(sql for _, sql in spec.key)
        after = ""
        out: list[dict[str, Any]] = []
        while True:
            where = " AND ".join(part for part in (condition, after) if part)
            rows, truncated = self._client.query(
                f"SELECT {spec.select} FROM {self._upstream.source(spec.name)} AS {spec.name} "
                f"{f'WHERE {where}' if where else ''} ORDER BY {key_sql}",
                limit=self._page_size,
            )
            out.extend(
                spec.normalize(row, account=self._account, now=now, sync_version=sync_version) for row in rows
            )
            if not rows or not truncated and len(rows) < self._page_size:
                return out
            literals = ", ".join(_sql_quote(_as_str(rows[-1].get(name))) for name, _ in spec.key)
            after = f"({key_sql}) > ({literals})"

    def _refuse_empty(self, spec: CommsTable) -> None:
        if not spec.can_empty and self._warehouse.has_intelligence_rows(spec.table, account=self._account):
            raise IntelligenceError("upstream answered with no rows while PDW holds some; nothing was deleted")

    def _sync_comms_whole(self, spec: CommsTable, now: datetime, sync_version: int) -> int:
        rows = self._read_comms_rows(spec, now=now, sync_version=sync_version)
        if not rows:
            self._refuse_empty(spec)
        if len(rows) > COMMS_FULL_READ_WARN_ROWS:
            self._logger.warning(
                "Intelligence %s has %s rows and is read whole every sync; it needs a change cursor",
                spec.name,
                len(rows),
            )
        return self._warehouse.reconcile_intelligence_comms_rows(spec.table, rows, account=self._account)

    def _comms_message_fingerprints(self) -> dict[int, str]:
        block = COMMS_MESSAGE_BLOCK_IDS
        found: dict[int, str] = {}
        from_id = 0
        while True:
            # The same hash as load_intelligence_comms_message_fingerprints, over
            # the only columns of a message that change after it is posted.
            rows, truncated = self._client.query(
                f"""
                SELECT id / {block} AS block,
                       md5(string_agg(concat_ws(':', id, coalesce(turn_id::text, ''),
                                                coalesce(sender_bot_id::text, '')), ',' ORDER BY id)) AS fingerprint
                FROM comms_messages
                WHERE id >= {from_id}
                GROUP BY 1
                ORDER BY 1
                """,
                limit=self._page_size,
            )
            for row in rows:
                found[_as_int(row.get("block"))] = _as_str(row.get("fingerprint"))
            if not rows or not truncated and len(rows) < self._page_size:
                return found
            from_id = (_as_int(rows[-1].get("block")) + 1) * block

    def _sync_comms_messages(self, now: datetime, sync_version: int) -> int:
        block = COMMS_MESSAGE_BLOCK_IDS
        upstream = self._comms_message_fingerprints()
        if not upstream:
            self._refuse_empty(COMMS_MESSAGES)
        stored = self._warehouse.load_intelligence_comms_message_fingerprints(account=self._account, block=block)
        changed = 0
        for number in sorted(upstream.keys() | stored.keys()):
            if upstream.get(number) == stored.get(number):
                continue
            ids = (number * block, (number + 1) * block)
            rows = self._read_comms_rows(
                COMMS_MESSAGES,
                now=now,
                sync_version=sync_version,
                condition=f"id >= {ids[0]} AND id < {ids[1]}",
            )
            if number in upstream and not rows:
                raise IntelligenceError(f"message ids {ids[0]} to {ids[1] - 1} were there and then were not")
            changed += self._warehouse.reconcile_intelligence_comms_rows(
                COMMS_MESSAGES.table, rows, account=self._account, message_id_range=ids
            )
        return changed

    def _sync_topics_of_stored_turns(self, now: datetime, sync_version: int) -> None:
        """Give a topic turn that PDW stored without its topic the topic it has.

        A finished turn is not read again, so one stored before PDW read
        ``topic_id`` would never get it.
        """
        topic = self._upstream.turn_topic()
        if not topic:
            return
        turn_ids = self._warehouse.load_intelligence_comms_turns_without_topic(account=self._account)
        for start in range(0, len(turn_ids), _CHANGED_TURN_ID_CHUNK_SIZE):
            chunk = turn_ids[start : start + _CHANGED_TURN_ID_CHUNK_SIZE]
            rows, _ = self._client.query(
                f"SELECT {self._bot_turn_columns()} FROM bot_turns "
                f"WHERE {topic} IS NOT NULL AND id::text IN ({', '.join(_sql_quote(t) for t in chunk)})",
                limit=len(chunk),
            )
            self._warehouse.insert_intelligence_bot_turns(
                [normalize_bot_turn_row(r, account=self._account, now=now, sync_version=sync_version) for r in rows]
            )

    def _read_hosts(self, sql: str, *, limit: int = MAX_SQL_LIMIT) -> tuple[list[dict[str, Any]], bool] | None:
        """One host or transcript inventory query, tried twice to allow a cold first read."""
        for attempt in (1, 2):
            try:
                return self._client.query(sql, limit=limit)
            except IntelligenceError as exc:
                self._logger.warning(
                    "Cannot read Intelligence hosts (try %s of 2): %s: %s",
                    attempt, type(exc).__name__, redact(str(exc))[:500],
                )
        return None

    def _sync_run_transcripts(self, now: datetime, sync_version: int, *, expected: int) -> str:
        """Read the file inventory independently of the agent registry.

        Revisit every key because finishing or reopening a run need not change
        copied_at. Use a path fingerprint to distinguish files without shipping
        project paths. Publish only after the last page, retaining pruned copies.
        """
        copies: list[dict[str, Any]] = []
        after = ""
        receipts = self._upstream.source("run_agent_transcripts") or "run_agent_transcripts"
        while True:
            answer = self._read_hosts(f"""
                SELECT c.run_id::text AS run_id, c.host, md5(c.path) AS file_id, c.provider,
                       c.session_id, c.client_session, c.bytes AS size_bytes,
                       c.first_copied_at, c.copied_at, r.finished_at, r.id IS NOT NULL AS run_known
                FROM {receipts} c
                LEFT JOIN workflow_runs r ON r.id = c.run_id
                {after}
                ORDER BY c.run_id, c.host, md5(c.path)
            """, limit=self._page_size)
            if answer is None:
                return "run transcript inventory could not be read"
            rows, truncated = answer
            if not rows and (truncated or after):
                return "run transcript inventory was empty or truncated"
            for row in rows:
                host = row.get("host")
                if not row.pop("run_known", False) and row.get("size_bytes"):
                    return "run transcript inventory lacked the parent run"
                if (not isinstance(host, str) or not host or host != host.strip() or "/" in host
                        or not row.get("file_id") or not row.get("run_id") or row.get("provider") not in _HOST_PROVIDERS
                        or not isinstance(row.get("size_bytes"), int) or row["size_bytes"] < 0
                        or "finished_at" not in row or not isinstance(row.get("client_session"), str)):
                    return "run transcript inventory contained an incomplete record"
                for field in ("first_copied_at", "copied_at", "finished_at"):
                    stamp = _parse_ts(row.get(field))
                    if stamp <= EPOCH and not (field == "finished_at" and row[field] is None):
                        return "run transcript inventory contained an invalid time"
                    row[field] = stamp
                row["session_id"] = _as_str(row.get("session_id"))
                if row["size_bytes"] and not row["session_id"].strip():
                    return "run transcript inventory contained an unnamed session"
                copies.append(dict(redact_row(row), account=self._account, ingested_at=now, sync_version=sync_version))
            if not truncated:
                break
            key = ", ".join(_sql_quote(rows[-1][k]) for k in ("run_id", "host", "file_id"))
            cursor = f"WHERE (c.run_id, c.host, md5(c.path)) > ({key})"
            if cursor == after:
                return "run transcript inventory did not advance"
            after = cursor
        if len(copies) < expected:
            return "run transcript inventory shrank during the read"
        if not copies and self._warehouse.has_intelligence_rows("intelligence_run_agent_transcripts", account=self._account):
            return "run transcript inventory was empty after previously listing files"
        self._warehouse.insert_intelligence_run_transcripts(copies)
        return ""

    def _sync_hosts(self, now: datetime, sync_version: int, *, since: datetime = EPOCH) -> str:
        """Preserve evidence through pruning. Silence never retires a host.

        Read a single consistent snapshot. A failed or incomplete read leaves
        the previous names in place and immediately marks the list unreliable.
        ``since`` is the last read that did not fail.
        """
        previous = self._warehouse.load_intelligence_hosts(self._account)
        # A removed host that came back is read whole, like a new one.
        known = [name for name, host in previous.items() if host["lifecycle"] != "removed"]
        held = [session for host in previous.values() for session in host["uncopied_sessions"]]
        if len(held) > MAX_UNCOPIED_ASKED:
            # The newest are the likeliest to be copied yet. One left out is still found
            # while it has no copy; if it is not, it reads lost or unverified, never ok.
            self._logger.warning("Intelligence host read asks about %s of %s container sessions with no copy",
                                 MAX_UNCOPIED_ASKED, len(held))
            held = sorted(held, key=lambda session: _parse_ts(session["started_at"]), reverse=True)[:MAX_UNCOPIED_ASKED]
        asked = [_session_key(session) for session in held]
        answer = self._read_hosts(hosts_sql(known, max(EPOCH, since - HOST_ACTIVITY_OVERLAP), asked, self._upstream))
        if answer is None:
            return "host list could not be read"
        rows, truncated = answer
        if not rows or truncated:
            return "host list was empty or truncated"

        hosts = []
        listed = False
        # A host with nothing left upstream still has the sessions PDW holds for it.
        silent = previous.keys() - {row.get("name") for row in rows}
        for row in [*rows, *({"name": name, "present": False, "sessions": []} for name in sorted(silent))]:
            name = _as_str(row.get("name")).strip()
            old = previous.get(name, {})
            if not isinstance(row.get("present"), bool):
                return "host list contained an incomplete record"
            if not isinstance(row.get("sessions"), (list, str)) or any(
                _parse_ts(row[key]) <= EPOCH if row.get(key) is not None else row["present"] and key not in row
                for provider in _HOST_PROVIDERS for key in (f"first_{provider}_at", f"{provider}_available_at")
            ):
                return "host list contained invalid tool activity"
            if not row["present"]:
                removed = _parse_ts(row.get("removed_at"))
                if not name or (row.get("removed_at") is not None and removed <= EPOCH):
                    return "host list contained an incomplete removal"
                if not old:
                    continue
                # Its sessions are still judged. Only a removal moves its last live
                # snapshot, or a removal read late would look older than that.
                gone = {**old, **_tool_evidence(old, row, now), "sync_version": sync_version}
                # Ignore removals predating the last live snapshot.
                if removed > EPOCH and (removed >= old["ingested_at"] or old["lifecycle"] == "removed"):
                    gone |= {"lifecycle": "removed", "removed_at": removed, "ingested_at": now}
                    listed = True
                if any(gone[key] != old[key] for key in gone if key != "sync_version"):
                    hosts.append(gone)
                continue
            listed = True
            last_seen = _parse_ts(row.get("last_seen"))
            archived = _parse_ts(row.get("archived_at"))
            online = _parse_ts(row.get("online_since"))
            if (not name or "/" in name or not row.get("lifecycle") or last_seen <= EPOCH
                    or "intermittent" not in row or "archived_at" not in row
                    or "removed_at" not in row or "online_since" not in row
                    or (row["online_since"] is not None and online <= EPOCH)
                    or (row["archived_at"] is not None and archived <= EPOCH)):
                return "host list contained an incomplete record"
            host = {
                "account": self._account,
                "host_name": name,
                "lifecycle": row["lifecycle"],
                "intermittent": _as_bool_int(row.get("intermittent")),
                "last_seen_at": last_seen,
                # Only the last snapshot with a hosts row can establish silence.
                # A removal refreshes ingested_at but preserves this evidence.
                "offline_observed_at": now if row.get("online") is False else EPOCH,
                "archived_at": archived,
                "removed_at": EPOCH,
                # Intelligence gives retirement as a state without a timestamp.
                "retired_at": EPOCH,
                "ingested_at": now,
                "sync_version": sync_version,
            }
            if row["lifecycle"] == "retired":
                host["retired_at"] = old["retired_at"] if old.get("lifecycle") == "retired" else now
            evidence = _tool_evidence(old, row, now)
            for provider in _HOST_PROVIDERS:
                available, grace = evidence[f"{provider}_available_at"], f"{provider}_grace_at"
                host[grace] = _first_report_grace_at(available, online, old, grace) if host["intermittent"] else EPOCH
            # Ids and times, compared with the next read: masking could only break them.
            hosts.append({**redact_row(host), **evidence})
        if not listed:
            return "host list was empty or truncated"
        expected = _as_int(rows[0].get("copy_count"), default=-1)
        if expected < 0:
            return "host list lacked a run transcript count"
        self._warehouse.insert_intelligence_hosts(hosts)
        return self._sync_run_transcripts(now, sync_version, expected=expected)

    def _sync_devboxes(self, now: datetime, sync_version: int) -> None:
        """Copy each burst dev box's lifecycle: how PDW learns that a box was wiped.

        The newest boxes only, a page of them: an ended box never changes again.
        A failure must not stop the bots, and it cannot hide a fault: a box PDW
        has no record of having ended reads ``unknown`` once it goes silent.
        """
        try:
            rows, _ = self._client.query(
                """
                SELECT id::text AS id, host_name, state, delete_reason, wipe_method, created_at, ready_at,
                       last_active_at, final_upload_started_at, wiping_started_at, wipe_verified_at, deleted_at
                FROM devbox_instances
                ORDER BY created_at DESC
                """,
                limit=self._page_size,
            )
        except IntelligenceError as exc:
            self._logger.warning("Could not read Intelligence dev boxes: %s", exc)
            return
        normalized = [
            normalize_devbox_row(r, account=self._account, now=now, sync_version=sync_version)
            for r in rows
            if r.get("host_name")
        ]
        if normalized:
            self._warehouse.insert_intelligence_devboxes(normalized)

    def _sync_bots(self, now: datetime, sync_version: int) -> list[dict[str, Any]]:
        rows, _ = self._client.query(
            f"""
            SELECT id::text AS id, slug, name, role, is_primary, template, status, runtime,
                   host, repo, repo_url, provider, model, thinking, bg_provider, bg_model,
                   bg_thinking, notify_policy, created_by, created_at, updated_at, deleted_at
                   {", comms_wakes_enabled" if self._upstream.has("bots", "comms_wakes_enabled") else ""}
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
        columns = self._bot_turn_columns()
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
                SELECT {columns},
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
            active_cursor = ""
            while True:
                sql = f"""
                    SELECT {columns}
                    FROM bot_turns
                    WHERE status IN ('queued', 'starting', 'running')
                      AND id::text > {_sql_quote(active_cursor)}
                    ORDER BY id::text ASC
                """
                rows, truncated = self._client.query(sql, limit=self._page_size)
                if not rows:
                    break
                batch = [
                    normalize_bot_turn_row(r, account=self._account, now=now, sync_version=sync_version)
                    for r in rows
                    if r.get("id") and _as_str(r.get("id")) not in seen_by_id
                ]
                if batch:
                    self._warehouse.insert_intelligence_bot_turns(batch)
                    for item in batch:
                        seen_by_id[item["turn_id"]] = item
                active_cursor = _as_str(rows[-1].get("id"))
                if not truncated and len(rows) < self._page_size:
                    break

        return list(seen_by_id.values())

    def _read_bot_messages(
        self, *, now: datetime, sync_version: int, after_id: int = 0, condition: str = ""
    ) -> Iterator[list[dict[str, Any]]]:
        """Page through upstream bot_messages in id order, yielding normalized batches."""
        extra = f" AND {condition}" if condition else ""
        cursor_id = after_id
        while True:
            sql = f"""
                SELECT id, bot_id::text AS bot_id, thread_id::text AS thread_id,
                       turn_id::text AS turn_id, role, origin_class, author, body,
                       created_at, steered_at
                FROM bot_messages
                WHERE id > {cursor_id}{extra}
                ORDER BY id ASC
            """
            rows, truncated = self._client.query(sql, limit=self._page_size)
            if not rows:
                return
            yield [
                normalize_bot_message_row(r, account=self._account, now=now, sync_version=sync_version)
                for r in rows
                if r.get("id") is not None
            ]
            cursor_id = _as_int(rows[-1].get("id"), default=cursor_id)
            if not truncated and len(rows) < self._page_size:
                return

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
        max_seen_id = floor_id

        # 1. New messages strictly after last_id.
        for batch in self._read_bot_messages(now=now, sync_version=sync_version, after_id=floor_id):
            if batch:
                self._warehouse.insert_intelligence_bot_messages(batch)
                written.extend(batch)
                max_seen_id = max(max_seen_id, batch[-1]["message_id"])

        if floor_id <= 0:
            return written, max_seen_id

        # 2. Re-read existing messages (id <= floor_id) to catch turn_id / steered_at updates.
        already_synced = f"id <= {floor_id}"
        if run_one_time_repair:
            conditions = [already_synced]
        else:
            # 2a. Bounded recent lookback window (covers 24h automatic retries + steering).
            cutoff_lit = _sql_quote((now - timedelta(hours=MESSAGE_RESYNC_LOOKBACK_HOURS)).isoformat())
            conditions = [f"{already_synced} AND created_at >= {cutoff_lit}::timestamptz"]
            # 2b. Messages linked to turns that changed in this sync (covers late manual Retry).
            turn_ids = sorted({_as_str(t.get("turn_id")) for t in changed_turns} - {""})
            trigger_ids = sorted({_as_int(t.get("trigger_message_id")) for t in changed_turns} - {0})
            for column, literals in (
                ("turn_id::text", [_sql_quote(tid) for tid in turn_ids]),
                ("id", [str(mid) for mid in trigger_ids]),
            ):
                for idx in range(0, len(literals), _CHANGED_TURN_ID_CHUNK_SIZE):
                    in_list = ", ".join(literals[idx : idx + _CHANGED_TURN_ID_CHUNK_SIZE])
                    conditions.append(f"{already_synced} AND {column} IN ({in_list})")

        candidates_by_id = {
            item["message_id"]: item
            for condition in conditions
            for batch in self._read_bot_messages(now=now, sync_version=sync_version, condition=condition)
            for item in batch
        }
        written.extend(self._upsert_changed_bot_messages(list(candidates_by_id.values())))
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
        "comms_changed": dict(summary.comms_changed),
        "comms_errors": dict(summary.comms_errors),
    }
