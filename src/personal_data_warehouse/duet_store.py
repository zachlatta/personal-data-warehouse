"""Claude Duet source tables. A channel or session row marks a finished import."""

from datetime import UTC, datetime
import json

from personal_data_warehouse.card_redaction import redact_row

_PROVENANCE = ("org_id", "raw_json", "ingested_at", "sync_version")
DUET_TABLES = {
    "claude_duet_channels": (
        ("channel_id", "name", "topic", "is_archived", "last_event_at", "revision") + _PROVENANCE,
        ("org_id", "channel_id"),
    ),
    "claude_duet_sessions": (
        ("session_id", "channel_id", "title", "last_event_at", "revision") + _PROVENANCE,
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
}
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


def write(wh, kind, org, raw, **fields):
    from personal_data_warehouse.agent_sessions_drive_ingest import raw_json, sync_version

    table = "claude_duet_" + kind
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
