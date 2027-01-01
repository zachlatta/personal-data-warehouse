"""Claude Duet source tables. A channel or session row marks a finished import."""

from bisect import bisect_right
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json

from personal_data_warehouse.card_redaction import redact_row

_PROVENANCE = ("org_id", "raw_json", "ingested_at", "sync_version")
DUET_TABLES = {
    "claude_duet_channels": (
        ("channel_id", "name", "topic", "is_archived", "last_event_at", "revision") + _PROVENANCE,
        ("org_id", "channel_id"),
    ),
    "claude_duet_sessions": (
        ("session_id", "channel_id", "routine_id", "title", "last_event_at", "revision") + _PROVENANCE,
        ("org_id", "session_id"),
    ),
    "claude_duet_tasks": (
        (
            "channel_id",
            "task_id",
            "thread_root_id",
            "title",
            "status",
            "steps_json",
            "updates_json",
            "outcome_json",
            "updated_at",
        )
        + _PROVENANCE,
        ("org_id", "channel_id", "task_id"),
    ),
    "claude_duet_artifacts": (
        ("channel_id", "slug", "title", "url", "updated_at") + _PROVENANCE,
        ("org_id", "channel_id", "slug"),
    ),
    # Current state. Each earlier wording or schedule is a claude_duet_versions row.
    "claude_duet_routines": (
        (
            "routine_id",
            "channel_id",
            "session_id",
            "name",
            "prompt",
            "model",
            "cron_expression",
            "run_once_at",
            "is_enabled",
            "is_deleted",
            "created_at",
            "updated_at",
            "next_run_at",
            "last_run_at",
            "last_run_session_id",
        )
        + _PROVENANCE,
        ("org_id", "routine_id"),
    ),
    # Everything the provider lets someone overwrite: routine instructions,
    # channel instructions, artifact pages, documents and memory notes.
    "claude_duet_versions": (
        (
            "kind",
            "item_id",
            "version_id",
            "channel_id",
            "title",
            "content",
            "content_sha256",
            "settings",
            "provenance",
            "recorded_at",
        )
        + _PROVENANCE,
        ("org_id", "kind", "item_id", "version_id"),
    ),
    "claude_duet_files": (
        (
            "kind",
            "file_id",
            "version_id",
            "account",
            "channel_id",
            "parent_id",
            "filename",
            "path",
            "mime_type",
            "size_bytes",
            "content_sha256",
            "is_deleted",
            "not_stored_reason",
            "created_at",
            "storage_backend",
            "storage_key",
            "storage_file_id",
            "storage_url",
        )
        + _PROVENANCE,
        ("org_id", "kind", "file_id", "version_id"),
    ),
}
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# Postgres cannot read any field of a document that holds a NUL escape anywhere.
SAFE_JSON = r"replace({}, '\u0000', '\ufffd')::json"
# One branch of marts_files.attachments (see PostgresWarehouse._ensure_files_mart_views).
DUET_FILES_MART_BRANCH = """SELECT
                'claude_duet'::text,
                a.account,
                a.parent_id,
                concat_ws('@', a.file_id, NULLIF(a.version_id, '')),
                a.filename,
                a.mime_type,
                a.size_bytes::bigint,
                a.content_sha256,
                (CASE WHEN a.storage_file_id <> '' THEN 1 ELSE 0 END)::bigint,
                a.is_deleted::bigint,
                NULLIF(a.created_at, '1970-01-01 00:00:00+00'::timestamptz),
                a.storage_backend, a.storage_key, a.storage_file_id, a.storage_url,
                NULLIF(a.ingested_at, '1970-01-01 00:00:00+00'::timestamptz),
                ''::text,
                0::bigint,
                ''::text,
                ''::text,
                a.not_stored_reason
            FROM @claude_duet_files a"""
HINT = (
    "Sign in to claude.ai with the Duet account in a browser on the Mac that runs pdw ingest claude-duet hourly, "
    "or pipe a current login into pdw ingest claude-duet --stdin."
)


def ensure_duet(wh):
    wh._ensure_table_group(tuple(DUET_TABLES))
    wh._command("""
        CREATE TABLE IF NOT EXISTS @claude_duet_sync_state (
            org_id text NOT NULL, session_id text NOT NULL, page_cursor text NOT NULL,
            channel_id text NOT NULL DEFAULT '',
            updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (org_id, session_id)
        )
    """)
    if "channel_id" not in wh._present_columns("claude_duet_sync_state"):
        wh._command("""
            ALTER TABLE @claude_duet_sync_state ADD COLUMN IF NOT EXISTS channel_id text NOT NULL DEFAULT ''
        """)
    # The provider's last answer about one item, so a deleted session is not asked
    # for on every poll and an unchanged artifact is not read again.
    wh._command("""
        CREATE TABLE IF NOT EXISTS @claude_duet_checks (
            org_id text NOT NULL, item text NOT NULL, answer text NOT NULL,
            checked_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (org_id, item)
        )
    """)
    wh._ensure_view("marts_ai_conversations_duet_subagents", f"""
        CREATE OR REPLACE VIEW @marts_ai_conversations_duet_subagents AS
        SELECT session_id, payload->>'agent_id' AS agent_id,
               max(payload->>'subagent_type') AS subagent_type,
               max(payload->>'task_description') AS task_description,
               max(parent_uuid) AS parent_tool_use_id,
               count(*)::bigint AS event_count, min(occurred_at) AS started_at, max(occurred_at) AS last_event_at
        FROM (SELECT session_id, parent_uuid, occurred_at, {SAFE_JSON.format('raw_json')}->'payload' AS payload
              FROM @claude_duet_events WHERE is_sidechain = 1) e
        GROUP BY session_id, payload->>'agent_id'
    """)
    wh._command("""
        CREATE TABLE IF NOT EXISTS @claude_duet_credentials (
            singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
            session_key text NOT NULL DEFAULT '', status text NOT NULL DEFAULT 'action_required',
            error text NOT NULL DEFAULT '', rejected_session_sha256 text NOT NULL DEFAULT '',
            updated_at timestamptz NOT NULL DEFAULT now()
        )
    """)


def login(wh):
    rows = wh._query_dicts("SELECT * FROM @claude_duet_credentials WHERE singleton")
    return rows[0] if rows else None


def message_sequences(wh, cid):
    return dict(
        wh._query(
            """
        SELECT event_uuid, seq FROM @claude_duet_events WHERE session_id=%s
    """,
            (cid,),
        )
    )


def known_roots(wh, cid):
    return {
        root
        for (root,) in wh._query(
            "SELECT DISTINCT parent_uuid FROM @claude_duet_events WHERE session_id=%s", (cid,)
        )
    }


def verdict(wh, key, status, error="", rejected=""):
    # An in-flight poll must never clear a newer login's verdict.
    if not key:
        wh._command(
            """
            INSERT INTO @claude_duet_credentials (error) VALUES (%s) ON CONFLICT DO NOTHING
        """,
            (HINT,),
        )
    wh._command(
        """
        UPDATE @claude_duet_credentials SET updated_at=now(), status=%s, error=%s,
            rejected_session_sha256=%s WHERE singleton AND session_key=%s
    """,
        (status, error, rejected, key),
    )


def channels(wh, org):
    return dict(wh._query("SELECT channel_id, revision FROM @claude_duet_channels WHERE org_id=%s", (org,)))


def sessions(wh, org):
    return {
        sid: (version, stamp)
        for sid, version, stamp in wh._query(
            "SELECT session_id, revision, last_event_at FROM @claude_duet_sessions WHERE org_id=%s", (org,)
        )
    }


def linked_sessions(wh, org):
    # Completed imports predate the channel column on the checkpoint. An
    # empty cursor in the first branch means discovered but not yet readable.
    return dict(
        wh._query(
            """
        SELECT session_id, channel_id FROM @claude_duet_sync_state WHERE org_id=%s AND channel_id <> ''
        UNION ALL
        SELECT session_id, channel_id FROM @claude_duet_sessions WHERE org_id=%s AND channel_id <> ''
    """,
            (org, org),
        )
    )


def remember_link(wh, org, sid, cid):
    wh._command(
        """
        INSERT INTO @claude_duet_sync_state (org_id, session_id, channel_id, page_cursor)
        VALUES (%s, %s, %s, '') ON CONFLICT (org_id, session_id) DO UPDATE
        SET channel_id=excluded.channel_id
    """,
        (org, sid, cid),
    )


def tasks(wh, org, cid):
    return {
        tid: json.loads(raw)
        for tid, raw in wh._query(
            """
        SELECT task_id, raw_json FROM @claude_duet_tasks WHERE org_id=%s AND channel_id=%s
    """,
            (org, cid),
        )
    }


def write(wh, name, org, raw, /, **fields):
    from personal_data_warehouse.agent_sessions_drive_ingest import raw_json, sync_version

    table = "claude_duet_" + name
    now = datetime.now(UTC)
    row = dict(fields, org_id=org, raw_json=raw_json(raw), ingested_at=now, sync_version=sync_version(now))
    wh._insert_rows(table, [redact_row(row)], DUET_TABLES[table][0])


def cursor(wh, org, session):
    rows = wh._query(
        """
        SELECT page_cursor FROM @claude_duet_sync_state WHERE org_id=%s AND session_id=%s
    """,
        (org, session),
    )
    return rows[0][0] if rows else ""


def checkpoint(wh, org, session, token):
    # The warehouse autocommits. All event batches must succeed before this
    # statement. A crash between them just replays an idempotent page.
    wh._command(
        """
        INSERT INTO @claude_duet_sync_state AS s (org_id, session_id, page_cursor)
        VALUES (%s,%s,%s) ON CONFLICT (org_id, session_id) DO UPDATE
        SET page_cursor=excluded.page_cursor, updated_at=now()
        WHERE s.page_cursor IS DISTINCT FROM excluded.page_cursor
    """,
        (org, session, token),
    )


def answers(wh, org):
    return {
        item: (answer, checked)
        for item, answer, checked in wh._query(
            "SELECT item, answer, checked_at FROM @claude_duet_checks WHERE org_id=%s", (org,)
        )
    }


def record_answer(wh, org, item, answer):
    wh._command(
        """
        INSERT INTO @claude_duet_checks (org_id, item, answer) VALUES (%s, %s, %s)
        ON CONFLICT (org_id, item) DO UPDATE SET answer=excluded.answer, checked_at=now()
    """,
        (org, item, answer),
    )


def recent(answers, item, hours):
    return item in answers and datetime.now(UTC) - answers[item][1] < timedelta(hours=hours)


class Versions:
    """Append a version only when it differs from the one before it, and from the one after.

    The neighbours matter because an old wording can be found after a newer one
    was stored. Comparing with the newest alone would also lose A, B, A.
    """

    def __init__(self, wh, org, kind):
        self.wh, self.org, self.kind = wh, org, kind
        self.known = {}
        for item, *version in wh._query(
            """
            SELECT item_id, recorded_at, version_id, title, content_sha256, settings FROM @claude_duet_versions
            WHERE org_id=%s AND kind=%s ORDER BY item_id, recorded_at, version_id
        """,
            (org, kind),
        ):
            self.known.setdefault(item, []).append(tuple(version))

    def add(self, item, recorded_at, raw, *, version="", channel="", title="", content="", settings="", provenance="provider"):
        clean = redact_row(dict(title=title, content=content, settings=settings))
        digest = sha256(clean["content"].encode("utf-8", "surrogatepass")).hexdigest()
        state = (clean["title"], digest, clean["settings"])
        history = self.known.setdefault(item, [])
        if version:
            # The provider numbered this one: keep it even when its words repeat.
            if any(known[1] == version and known[2:] == state for known in history):
                return
        else:
            at = bisect_right(history, recorded_at, key=lambda known: known[0])
            if any(known[2:] == state for known in history[max(0, at - 1) : at + 1]):
                return
            version = recorded_at.strftime("%Y%m%dT%H%M%S.%fZ-") + sha256("\0".join(state).encode()).hexdigest()[:12]
        write(
            self.wh,
            "versions",
            self.org,
            raw,
            kind=self.kind,
            item_id=item,
            version_id=version,
            channel_id=channel,
            content_sha256=digest,
            provenance=provenance,
            recorded_at=recorded_at,
            **clean,
        )
        history[:] = sorted([k for k in history if k[1] != version] + [(recorded_at, version, *state)])


def tool_results(wh, org, pattern):
    """Each finished call of a Duet tool with its stored answer, oldest first.

    An event carries no organization. Its session does, once it has been read whole.
    """
    rows = wh._query_dicts(
        """
        SELECT c.event_uuid, c.session_id, COALESCE(s.channel_id, '') AS channel_id, c.tool_name,
               c.tool_input_json, r.tool_result_json, c.occurred_at
        FROM @claude_duet_events c
        JOIN @claude_duet_events r ON r.session_id = c.session_id AND r.turn_id = c.turn_id AND r.subtype = 'tool_result'
        LEFT JOIN @claude_duet_sessions s ON s.session_id = c.session_id
        WHERE c.subtype = 'tool_use' AND c.turn_id <> '' AND c.tool_name ~ %s
          AND COALESCE(s.org_id, %s) = %s
        ORDER BY c.occurred_at, c.session_id, c.seq
    """,
        (pattern, org, org),
    )
    for row in rows:
        try:
            blocks = json.loads(row["tool_result_json"])["content"]
            call = json.loads(row["tool_input_json"])
        except (ValueError, KeyError, TypeError):
            continue
        if not isinstance(call, dict) or not isinstance(blocks, list):
            continue
        text = []
        failed = False
        for block in blocks:
            failed |= bool(block.get("is_error"))
            inner = block.get("content")
            text += [inner] if isinstance(inner, str) else [x.get("text") or "" for x in inner or [] if isinstance(x, dict)]
        if not failed:
            yield dict(row, call=call, result="".join(text))


def leading_json(text):
    """A tool's JSON answer. The provider often adds a note for the agent after it."""
    return json.JSONDecoder().raw_decode(text)[0]


def routine_ids(wh, org):
    """Every routine seen here, with whether it is already known to be deleted."""
    return dict(
        wh._query(
            """
        SELECT routine_id, max(gone) FROM (
            SELECT routine_id, is_deleted AS gone FROM @claude_duet_routines WHERE org_id=%s
            UNION ALL
            SELECT routine_id, 0 FROM @claude_duet_sessions WHERE org_id=%s AND routine_id <> ''
        ) seen GROUP BY routine_id
    """,
            (org, org),
        )
    )


def retire_routine(wh, org, routine):
    wh._command(
        """
        UPDATE @claude_duet_routines SET is_deleted=1, ingested_at=now()
        WHERE org_id=%s AND routine_id=%s AND is_deleted=0
    """,
        (org, routine),
    )


def unread_files(wh, org):
    """Files named by stored channel messages whose bytes are not stored."""
    raw = SAFE_JSON.format("e.raw_json")
    return wh._query_dicts(
        f"""
        SELECT DISTINCT ON (kind, file_id) kind, file_id, channel_id, message_id, occurred_at, item
        FROM (
            SELECT CASE list WHEN 'attachments' THEN 'attachment' ELSE 'output' END AS kind,
                   COALESCE(item->>'file_id', item->>'id') AS file_id,
                   e.session_id AS channel_id, e.event_uuid AS message_id, e.occurred_at, item
            FROM @claude_duet_events e
            JOIN @claude_duet_channels c ON c.org_id = %s AND c.channel_id = e.session_id
            CROSS JOIN unnest(ARRAY['attachments', 'attached_outputs']) AS list
            CROSS JOIN LATERAL json_array_elements(
                CASE json_typeof({raw}->list) WHEN 'array' THEN {raw}->list ELSE '[]' END
            ) AS item
            WHERE e.event_type = 'channel_message'
              AND (e.raw_json LIKE '%%"attachments":[{{%%' OR e.raw_json LIKE '%%"attached_outputs":[{{%%')
        ) named
        WHERE file_id <> '' AND (kind = 'attachment' OR item->>'kind' = 'file')
          AND NOT EXISTS (SELECT 1 FROM @claude_duet_files f
                          WHERE f.org_id = %s AND f.kind = named.kind AND f.file_id = named.file_id
                            AND f.storage_file_id <> '')
        ORDER BY kind, file_id, occurred_at
    """,
        (org, org),
    )


def file_versions(wh, org, kind):
    return set(
        wh._query(
            "SELECT file_id, version_id FROM @claude_duet_files WHERE org_id=%s AND kind=%s", (org, kind)
        )
    )


def retire_files(wh, org, kind, channel, present):
    """A listing that no longer names a file. Its stored row stays, marked deleted."""
    wh._command(
        """
        UPDATE @claude_duet_files SET is_deleted=1, ingested_at=now()
        WHERE org_id=%s AND kind=%s AND channel_id=%s AND is_deleted=0 AND NOT file_id = ANY(%s)
    """,
        (org, kind, channel, present),
    )


def artifacts(wh, org):
    return dict(
        wh._query(
            "SELECT slug, min(channel_id) FROM @claude_duet_artifacts WHERE org_id=%s GROUP BY slug", (org,)
        )
    )


def routine_known(wh, org, routine):
    return bool(
        wh._query("SELECT 1 FROM @claude_duet_routines WHERE org_id=%s AND routine_id=%s", (org, routine))
    )


def routine_runs(wh, org):
    return dict(
        wh._query(
            """
        SELECT last_run_session_id, channel_id FROM @claude_duet_routines
        WHERE org_id=%s AND last_run_session_id <> ''
    """,
            (org,),
        )
    )


def newest_event(wh):
    return str(wh._query("SELECT max(ingested_at) FROM @claude_duet_events")[0][0])


def outputs(wh, channel):
    """The newest output address of each project file that a message in the channel names."""
    return dict(
        wh._query(
            f"""
        SELECT DISTINCT ON (item->>'path') item->>'path', item->>'id'
        FROM @claude_duet_events e
        CROSS JOIN LATERAL json_array_elements({SAFE_JSON.format('e.raw_json')}->'attached_outputs') AS item
        WHERE e.session_id=%s AND e.event_type='channel_message' AND e.raw_json LIKE '%%"attached_outputs":[{{%%'
          AND item->>'kind' = 'file' AND item->>'path' <> ''
        ORDER BY item->>'path', e.occurred_at DESC, item->>'id'
    """,
            (channel,),
        )
    )


def restore_file(wh, org, file_id):
    """A file that was deleted and is listed again unchanged."""
    wh._command(
        """
        UPDATE @claude_duet_files SET is_deleted=0, ingested_at=now()
        WHERE org_id=%s AND kind='project_file' AND file_id=%s AND is_deleted=1
    """,
        (org, file_id),
    )


def forget_listing(wh, org, file_id):
    """Drop the placeholder of a file that now has a stored version."""
    wh._command(
        """
        DELETE FROM @claude_duet_files WHERE org_id=%s AND kind='project_file' AND file_id=%s AND version_id=''
    """,
        (org, file_id),
    )
