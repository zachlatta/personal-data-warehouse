"""Intelligence Channels (comms_*): how changes, deletions and failures upstream reach PDW.

Upstream here is real Postgres: the Channels tables as Intelligence's
``bot_comms.sql`` migration declares them, in a schema of their own beside the
test warehouse, read through a stand-in for ``POST /api/sql``. So the SQL the
sync sends is really run, and its row shapes are the ones the API answers with.

Most tests run twice. Intelligence moves these tables into fewer ones (see
``intelligence_shapes``): "new" answers the same writes from the new places, as
views over the old tables, and shows no old one. What happens while a move is
on its way is in ``test_intelligence_both_shapes.py``.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
import json
import math
import re
import secrets
import uuid

import psycopg2
from psycopg2.extras import Json
import pytest

from personal_data_warehouse import intelligence_shapes, intelligence_sync
from personal_data_warehouse.defs import intelligence_sync as intelligence_defs
from personal_data_warehouse.intelligence_shapes import UpstreamShape
from personal_data_warehouse.intelligence_sync import (
    COMMS_MESSAGE_BLOCK_IDS,
    IntelligenceError,
    IntelligenceSyncRunner,
    IntelligenceSyncSummary,
    public_summary,
)
from personal_data_warehouse.pipeline_health import PipelineHealthCollector
from personal_data_warehouse.postgres import _bot_turn_header_ids_sql
from personal_data_warehouse.timeline import TimelineSyncEngine, adapter_by_name
from tests.local_test_runtime import provisions_template
from tests.test_postgres_warehouse import warehouse  # noqa: F401 - fixture
from tests.test_source_sla import _box, _health, _landed, _observe, _provision_everything, _verdict, _wiped

ACCOUNT = "owner@example.com"
NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
REDACTED = re.compile(r"\[REDACTED:[a-z_]+:[0-9a-f]{6}\]")
UUID_ARRAY_OID = 2951
COMMS = ("comms_channels", "comms_topics", "comms_messages", "comms_reactions", "comms_reads", "bot_comms_settings")

ALPHA = "11111111-1111-4111-8111-111111111111"
BETA = "22222222-2222-4222-8222-222222222222"
THREAD = "aaaa1111-1111-4111-8111-111111111111"
CHANNEL = "cccc1111-1111-4111-8111-111111111111"
TOPIC = "dddd1111-1111-4111-8111-111111111111"
TURN = "eeee1111-1111-4111-8111-111111111111"

_BOTS_DDL = """
CREATE TABLE bots (
    id uuid PRIMARY KEY, slug text, name text, role text, is_primary boolean, template text, status text,
    runtime text, host text, repo text, repo_url text, provider text, model text, thinking text,
    bg_provider text, bg_model text, bg_thinking text, notify_policy text, created_by text,
    created_at timestamptz, updated_at timestamptz, deleted_at timestamptz
);
CREATE TABLE bot_turns (
    id uuid PRIMARY KEY, bot_id uuid, thread_id uuid, kind text, model_class text, trigger_message_id bigint,
    routine_id uuid, status text, outcome text, replied boolean, notify_count integer, host text, agent_id text,
    workspace_id text, runtime text, provider text, model text, thinking text, isolated_session boolean,
    reused_agent boolean, transcript_seq bigint, container_id text, summary text, error text, gate_summary text,
    created_by text, created_at timestamptz, started_at timestamptz, running_at timestamptz,
    finished_at timestamptz, settled_at timestamptz
);
CREATE TABLE bot_messages (
    id bigserial PRIMARY KEY, bot_id uuid, thread_id uuid, turn_id uuid, role text, origin_class text,
    author text, body text, created_at timestamptz, steered_at timestamptz
);
CREATE TABLE transcript_entries (
    host text, agent_id text, seq_start bigint, seq_end bigint, turn_id text, provider text, at timestamptz,
    item jsonb, kind text, tool text, status text, text text, received_at timestamptz
);
CREATE TABLE agents (host text, id text, workspace_id text NOT NULL);
CREATE TABLE bot_turn_agents (host text, agent_id text, workspace_id text NOT NULL);
"""
_CHANNELS_DDL = """
CREATE TABLE comms_channels (
    id uuid PRIMARY KEY, slug text NOT NULL, name text NOT NULL, description text NOT NULL DEFAULT '',
    created_by text NOT NULL DEFAULT '', created_at timestamptz NOT NULL, archived_at timestamptz
);
CREATE TABLE comms_topics (
    id uuid PRIMARY KEY, channel_id uuid NOT NULL REFERENCES comms_channels(id) ON DELETE CASCADE,
    title text NOT NULL, status text NOT NULL DEFAULT 'open', owner_bot_id uuid REFERENCES bots(id) ON DELETE SET NULL,
    decision_summary text NOT NULL DEFAULT '', bot_turns_used integer NOT NULL DEFAULT 0,
    max_bot_turns integer NOT NULL DEFAULT 12, created_by text NOT NULL DEFAULT '', created_at timestamptz NOT NULL,
    last_message_at timestamptz NOT NULL, waiting_since timestamptz, resolved_at timestamptz
);
CREATE TABLE comms_messages (
    id bigserial PRIMARY KEY, topic_id uuid NOT NULL REFERENCES comms_topics(id) ON DELETE CASCADE,
    sender_type text NOT NULL, sender_bot_id uuid REFERENCES bots(id) ON DELETE SET NULL,
    turn_id uuid REFERENCES bot_turns(id) ON DELETE SET NULL, body text NOT NULL,
    mentions uuid[] NOT NULL DEFAULT '{}', silent_mentions uuid[] NOT NULL DEFAULT '{}',
    refs jsonb NOT NULL DEFAULT '[]', created_at timestamptz NOT NULL
);
CREATE TABLE comms_reactions (
    message_id bigint NOT NULL REFERENCES comms_messages(id) ON DELETE CASCADE, actor_type text NOT NULL,
    actor_bot_id uuid REFERENCES bots(id) ON DELETE SET NULL, emoji text NOT NULL, created_at timestamptz NOT NULL
);
CREATE TABLE comms_reads (
    topic_id uuid NOT NULL REFERENCES comms_topics(id) ON DELETE CASCADE, reader_type text NOT NULL,
    reader_bot_id uuid REFERENCES bots(id) ON DELETE CASCADE, last_read_message_id bigint NOT NULL,
    updated_at timestamptz NOT NULL
);
CREATE TABLE bot_comms_settings (
    bot_comms_paused boolean NOT NULL DEFAULT true, updated_by text NOT NULL DEFAULT '', updated_at timestamptz NOT NULL
);
ALTER TABLE bots ADD COLUMN comms_wakes_enabled boolean NOT NULL DEFAULT false;
ALTER TABLE bot_turns ADD COLUMN topic_id uuid REFERENCES comms_topics(id) ON DELETE SET NULL;
"""


#: What each of Intelligence's releases leaves behind, frozen, until the one after it.
LEFT_BEHIND = {
    "settings": ("bot_comms_settings",),
    "topics": ("comms_channels", "comms_topics", "comms_reactions", "comms_reads"),
    "turns": (),
    "transcripts": ("transcripts", "bot_turn_agents"),
    "receipts": ("run_agent_transcripts",),
    "requests": (),
}
MOVES = tuple(LEFT_BEHIND)
#: Of "turns": columns, for as long.
TURN_COLUMNS_THAT_GO = {
    "workspace_id": "text NOT NULL DEFAULT ''", "reused_agent": "boolean NOT NULL DEFAULT false",
    "gate_summary": "text NOT NULL DEFAULT ''", "topic_id": "uuid",
}
#: A file that is no receipt, as ``blobs`` has them from before the receipts are in it.
OTHER_BLOBS = f"SELECT 'session_copy', '{ALPHA}'::uuid, 'host-alpha', 'claude/one', 5::bigint, now(), now(), '{{}}'::jsonb"


def new_tables(tables: dict[str, set[str]], moved: tuple[str, ...]) -> dict[str, str]:
    """The tables that ``moved`` makes or changes, each as a SELECT over those of before (``OLD.``).

    As Intelligence's migrations copy them. Each also gets a row that is nothing to the sync.
    """
    moved = tuple(move for move in moved if all(table in tables for table in LEFT_BEHIND[move]))
    new: dict[str, str] = {}
    chosen = ["SELECT NULL::bigint AS account_id, 'provider' AS scope, 'muse' AS key, '{\"id\": \"none\"}'::jsonb AS value,"
              " ''::text AS updated_by, now() AS updated_at", "SELECT 1, 'owner', 'time_zone', '{}', '', now()"]
    if "settings" in moved:
        chosen.append("SELECT 1, 'channels', 'bot_wakes', jsonb_build_object('paused', bot_comms_paused), updated_by,"
                      " updated_at FROM OLD.bot_comms_settings")
    if "topics" in moved:
        chosen.append("""SELECT 1, 'channel', slug, jsonb_strip_nulls(jsonb_build_object('id', id, 'name', name,
            'description', description, 'created_at', created_at, 'archived_at', archived_at)), created_by, created_at
            FROM OLD.comms_channels""")
        new["threads"] = f"""
            SELECT t.id, NULL::uuid AS bot_id, 'topic' AS kind, c.slug AS channel, 1::bigint AS account_id, t.title,
                   t.status, t.owner_bot_id, t.decision_summary, t.bot_turns_used, t.max_bot_turns, t.waiting_since,
                   coalesce(r.last_read_message_id, 0) AS owner_read_id, r.updated_at AS owner_read_at, t.created_by,
                   t.created_at, t.last_message_at, t.resolved_at AS closed_at
            FROM OLD.comms_topics t JOIN OLD.comms_channels c ON c.id = t.channel_id
            LEFT JOIN OLD.comms_reads r ON r.topic_id = t.id AND r.reader_type = 'owner'
            UNION ALL SELECT '{THREAD}', '{ALPHA}', 'main', NULL, 1, 'Alpha', 'open', NULL, '', 0, 0, NULL, 7, now(),
                   'owner', now(), now(), NULL"""
        new["cursors"] = """
            SELECT 1::bigint AS account_id, 'topic_reader' AS worker, topic_id || '/' || reader_bot_id AS key,
                   updated_at AS seen_at, jsonb_build_object('read', last_read_message_id) AS state
            FROM OLD.comms_reads WHERE reader_type = 'bot'
            UNION ALL SELECT 1, 'gmail', '', now(), '{"retries": 2}'"""
        new["comms_messages"] = """
            SELECT m.*, coalesce((SELECT jsonb_agg(jsonb_build_object(
                'by', CASE r.actor_type WHEN 'owner' THEN 'owner' ELSE coalesce(r.actor_bot_id::text, 'bot') END,
                'emoji', r.emoji, 'at', r.created_at) ORDER BY r.created_at)
                FROM OLD.comms_reactions r WHERE r.message_id = m.id), '[]') AS reactions
            FROM OLD.comms_messages m"""
    if len(chosen) > 2:
        new["settings"] = " UNION ALL ".join(chosen)
    if "topics" in moved or "turns" in moved:
        kept = ", ".join(sorted(tables["bot_turns"] - {"thread_id", *TURN_COLUMNS_THAT_GO}))
        topic = "topic_id" if "topic_id" in tables["bot_turns"] else "NULL::uuid"
        gone = """jsonb_strip_nulls(jsonb_build_object('gate_summary', nullif(gate_summary, ''), 'goal_round', 3,
            'reused_agent', nullif(reused_agent, false))) AS state""" if "turns" in moved else ", ".join(
            sorted(tables["bot_turns"] & TURN_COLUMNS_THAT_GO.keys()))
        new["bot_turns"] = f"SELECT {kept}, coalesce({topic}, thread_id) AS thread_id, {gone} FROM OLD.bot_turns"
    if "transcripts" in moved:
        new["agents"] = """
            SELECT coalesce(a.host, t.host) AS host, coalesce(a.id, t.agent_id) AS id,
                   coalesce(a.workspace_id, '') AS workspace_id, t.synced_at AS transcript_synced_at,
                   CASE WHEN t.host IS NULL THEN '' ELSE 'one' END AS transcript_epoch
            FROM (TABLE OLD.agents UNION TABLE OLD.bot_turn_agents) a
            FULL JOIN OLD.transcripts t ON t.host = a.host AND t.agent_id = a.id
            UNION ALL SELECT 'host-alpha', 'quiet', 'there', NULL, ''"""
    if "receipts" in moved:
        new["blobs"] = f"""
            SELECT 'session_file' AS kind, run_id, host, path AS name, bytes, first_copied_at AS created_at,
                   copied_at AS stored_at, jsonb_strip_nulls(jsonb_build_object('provider', provider,
                   'session_id', session_id, 'client_session', client_session)) AS data
            FROM OLD.run_agent_transcripts
            UNION ALL {OTHER_BLOBS}"""
    if "requests" in moved and "gateway_requests" in tables:
        new["gateway_requests"] = """
            SELECT run_id, provider, output_tokens, client_session AS session_id, CASE
                WHEN generation_kind IN ('checkpoint', 'unclassified') THEN generation_kind
                WHEN client_session = '' THEN 'absent' ELSE 'uuid' END AS session_state
            FROM OLD.gateway_requests
            UNION ALL SELECT run_id, 'tunnel', 0, '', 'unrecorded' FROM OLD.gateway_requests"""
    return new


class Upstream:
    """Intelligence: a schema of real tables, and ``query`` as ``/api/sql`` answers it.

    Of the new shape when ``new``: what a test writes to the old tables is then read from the new places alone.
    """

    def __init__(self, url: str, *, new: bool = False) -> None:
        self.connection = psycopg2.connect(url)
        self.connection.autocommit = True
        self.new = new
        self.schema = f"upstream_{uuid.uuid4().hex[:12]}"
        self.queries: list[str] = []
        #: A table whose reads fail, as a timeout or a refused permission would.
        self.broken: str = ""
        #: How many of those reads fail before they answer again, as after a dropped connection.
        self.failures: float = math.inf
        self.run(f"CREATE SCHEMA {self.schema}")
        self.run(f"SET search_path TO {self.schema}")
        self.run(_BOTS_DDL)

    def run(self, sql: str, params: tuple = ()) -> None:
        with self.connection.cursor() as cursor:
            cursor.execute(sql, params)

    def close(self) -> None:
        schema = self.schema.removesuffix("_released")
        for name in (f"{schema}_new", f"{schema}_released", schema):
            self.run(f"DROP SCHEMA IF EXISTS {name} CASCADE")
        self.connection.close()

    def _tables(self) -> dict[str, set[str]]:
        found: dict[str, set[str]] = {}
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = %s",
                           (self.schema,))
            for table, column in cursor.fetchall():
                found.setdefault(table, set()).add(column)
        return found

    def _shape(self, schema: str, what: str, moved: tuple[str, ...]) -> set[str]:
        """Make ``schema``: what ``moved`` puts in new places, and the rest as it is. Returns what it left out."""
        tables = self._tables()
        new = new_tables(tables, moved)
        left = {table for move in moved for table in LEFT_BEHIND[move] if table in tables}
        self.run(f"DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}")
        for table in (tables.keys() | new.keys()) - left:
            select = new.get(table, f"SELECT * FROM OLD.{table}").replace("OLD.", f"{self.schema}.")
            self.run(f"CREATE {what} {schema}.{table} AS {select}")
        return left

    def release(self, *moved: str) -> None:
        """Intelligence's releases: each copies its rows to their new place and leaves the old ones, frozen."""
        schema = f"{self.schema}_released"
        for table in self._shape(schema, "TABLE", moved):
            self.run(f"CREATE TABLE {schema}.{table} AS TABLE {self.schema}.{table}")
        self.schema = schema
        self.run(f"SET search_path TO {schema}")
        if "turns" in moved:
            # No new server writes them, and nothing may read them: so not even the values of before are there.
            self.run("ALTER TABLE bot_turns " + ", ".join(
                f"ADD COLUMN {name} {kind}" for name, kind in TURN_COLUMNS_THAT_GO.items()))

    def drop_what_was_left(self, *moved: str) -> None:
        for table in (table for move in moved for table in LEFT_BEHIND[move]):
            self.run(f"DROP TABLE {table}")
        if "turns" in moved:
            self.run("ALTER TABLE bot_turns " + ", ".join(f"DROP COLUMN {name}" for name in TURN_COLUMNS_THAT_GO))

    def query(self, sql: str, *, limit: int = 1000) -> tuple[list[dict], bool]:
        self.queries.append(" ".join(sql.split()))
        if self.new and "information_schema.columns" in sql:
            self._shape(f"{self.schema}_new", "VIEW", MOVES)
        if self.broken and self.failures > 0 and re.search(rf"\b(FROM|AS|JOIN) {self.broken}\b", sql):
            self.failures -= 1
            raise IntelligenceError("Intelligence /api/sql returned HTTP 400: statement timeout (SQLSTATE 57014)")
        if not self.new:
            return self._answer(sql, limit)
        self.run(f"SET search_path TO {self.schema}_new")
        try:
            return self._answer(sql, limit)
        finally:
            self.run(f"SET search_path TO {self.schema}")

    def _answer(self, sql: str, limit: int) -> tuple[list[dict], bool]:
        with self.connection.cursor() as cursor:
            try:
                cursor.execute(sql)
            except psycopg2.Error as exc:
                raise IntelligenceError(f"Intelligence /api/sql returned HTTP 400: {exc}") from exc
            # /api/sql answers a uuid[] as lists of byte values: useless as ids.
            assert UUID_ARRAY_OID not in [column.type_code for column in cursor.description], sql
            names = [column.name for column in cursor.description]
            rows = cursor.fetchmany(limit)
            truncated = cursor.fetchone() is not None
        wire = json.dumps(rows, default=lambda v: v.isoformat() if isinstance(v, (date, datetime)) else str(v))
        return [dict(zip(names, row, strict=True)) for row in json.loads(wire)], truncated

    def add(self, table: str, **values) -> None:
        values = {k: Json(v) if k in ("refs", "item") else v for k, v in values.items()}
        casts = {"mentions": "%s::uuid[]", "silent_mentions": "%s::uuid[]"}
        self.run(
            f"INSERT INTO {table} ({', '.join(values)}) VALUES ({', '.join(casts.get(k, '%s') for k in values)})",
            tuple(values.values()),
        )

    def add_bot(self, bot_id: str, slug: str) -> None:
        self.add("bots", id=bot_id, slug=slug, name=slug.title(), status="active", created_at=NOW, updated_at=NOW)

    def add_turn(self, turn_id: str, *, kind: str = "comms", at: datetime = NOW, **values) -> None:
        self.add(
            "bot_turns", id=turn_id, bot_id=ALPHA, thread_id=THREAD, kind=kind, status="succeeded",
            created_at=at, started_at=at, finished_at=at, settled_at=at, **values,
        )

    def add_channels(self) -> None:
        """Channels, with one topic: the owner asks, a bot answers, Intelligence notes."""
        self.run(_CHANNELS_DDL)
        self.add("comms_channels", id=CHANNEL, slug="general", name="General", description="Anything", created_at=NOW)
        self.add(
            "comms_topics", id=TOPIC, channel_id=CHANNEL, title="Kite schedule", created_by="owner",
            created_at=NOW, last_message_at=NOW,
        )
        self.add_turn(TURN, topic_id=TOPIC)
        self.say(1, "owner", "Which day has the best wind?", mentions=[ALPHA], silent_mentions=[BETA])
        self.say(
            2, "bot", "Thursday, by the forecast.", sender_bot_id=ALPHA, turn_id=TURN,
            refs=[{"kind": "owner_message", "id": "m1"}, {"kind": "page", "bot": "beta", "path": "pages/wind.md"}],
        )
        self.say(3, "system", "Bot wakes are paused.")
        self.add("comms_reactions", message_id=2, actor_type="owner", emoji="👍", created_at=NOW)
        self.add("comms_reads", topic_id=TOPIC, reader_type="owner", last_read_message_id=1, updated_at=NOW)
        self.add("bot_comms_settings", bot_comms_paused=True, updated_by="owner", updated_at=NOW)

    def say(self, number: int, sender_type: str, body: str, *, topic_id: str = TOPIC, **values) -> None:
        self.add(
            "comms_messages", id=number, topic_id=topic_id, sender_type=sender_type, body=body,
            created_at=NOW + timedelta(seconds=number), **values,
        )


@provisions_template
def _provision(wh) -> None:
    wh.ensure_agent_sessions_tables()
    wh.ensure_intelligence_tables()
    wh.ensure_timeline_tables()
    wh.ensure_pipeline_health_tables()


@pytest.fixture(params=["old", "new"])
def new_shape(request) -> bool:
    return request.param == "new"


@pytest.fixture()
def upstream(warehouse, new_shape):  # noqa: F811 - pytest fixture injection
    _provision(warehouse)
    stand_in = Upstream(warehouse._database_url, new=new_shape)
    stand_in.add_bot(ALPHA, "alpha")
    stand_in.add_bot(BETA, "beta")
    try:
        yield stand_in
    finally:
        stand_in.close()


def _sync(warehouse, upstream, *, minutes: int = 0, page_size: int = 1000) -> IntelligenceSyncSummary:  # noqa: F811
    return IntelligenceSyncRunner(
        warehouse=warehouse, client=upstream, account=ACCOUNT, page_size=page_size
    ).sync(now=NOW + timedelta(hours=1, minutes=minutes))


def _rows(warehouse, table: str, order: str = "1") -> list[dict]:  # noqa: F811
    return warehouse._query_dicts(f"SELECT * FROM @{table} ORDER BY {order}")


def _state(warehouse) -> dict:  # noqa: F811
    return warehouse.load_intelligence_sync_state(account=ACCOUNT)


def _seed_fleet(stand_in: Upstream) -> Upstream:
    stand_in.run("""
        CREATE TABLE hosts (name text, last_seen timestamptz, lifecycle text, archived_at timestamptz,
                            intermittent boolean, online_since timestamptz);
        CREATE TABLE host_status (name text, online boolean);
        CREATE TABLE audit_log (action text, result text, object_type text, object_id text, created_at timestamptz);
        CREATE TABLE transcripts (host text, agent_id text, synced_at timestamptz);
        CREATE TABLE gateway_requests (run_id uuid, provider text, client_session text DEFAULT '',
                                       output_tokens bigint DEFAULT 0, generation_kind text DEFAULT 'unrecorded');
        CREATE TABLE run_agent_sessions (host text, provider text, first_seen_at timestamptz,
                                         run_id uuid, session_id text, agent_id text);
        CREATE TABLE run_agent_transcripts (host text, provider text, run_id uuid, session_id text DEFAULT '',
                                            client_session text DEFAULT '', first_copied_at timestamptz,
                                            path text DEFAULT gen_random_uuid()::text, bytes bigint DEFAULT 0,
                                            copied_at timestamptz DEFAULT now());
        CREATE TABLE workflow_runs (id uuid, finished_at timestamptz);
    """)
    for name in ("host-alpha", "host-beta"):
        stand_in.add("hosts", name=name, last_seen=NOW, lifecycle="ready", intermittent=False)
        stand_in.add("host_status", name=name, online=False)
    return stand_in


@pytest.fixture()
def fleet(upstream):
    return _seed_fleet(upstream)


def test_host_inventory_requires_tool_output_or_a_real_container_session(warehouse, fleet):  # noqa: F811
    upstream = fleet
    for provider, kind in (("claude", "tool_call"), ("codex", "user_message")):
        upstream.add("transcripts", host="host-alpha", agent_id=provider)
        upstream.add("transcript_entries", host="host-alpha", agent_id=provider, kind=kind, provider=provider, at=NOW)
    upstream.add("run_agent_sessions", host="host-beta", provider="antigravity", first_seen_at=NOW)
    _sync(warehouse, upstream)
    first, second = _rows(warehouse, "intelligence_hosts", "host_name")
    assert first["first_claude_at"] == NOW and first["first_codex_at"] == EPOCH
    assert second["first_antigravity_at"] == NOW and second["first_claude_at"] == EPOCH
    assert second["antigravity_copy_state"] == "unverified"
    upstream.run("DELETE FROM transcripts")
    upstream.run("UPDATE hosts SET archived_at = %s WHERE name = 'host-alpha'", (NOW,))
    _sync(warehouse, upstream, minutes=5)
    first = _rows(warehouse, "intelligence_hosts", "host_name")[0]
    assert first["first_claude_at"] == first["archived_at"] == NOW
    upstream.broken = "hosts"
    _sync(warehouse, upstream, minutes=10)
    assert _state(warehouse)["hosts_error"]
    assert _state(warehouse)["hosts_synced_at"] == NOW + timedelta(minutes=65)
    assert len(_rows(warehouse, "intelligence_hosts")) == 2
    upstream.broken = ""
    upstream.run("DELETE FROM hosts WHERE name = 'host-alpha'")
    upstream.run("UPDATE hosts SET lifecycle = 'retired'")
    _sync(warehouse, upstream, minutes=15)
    assert not _state(warehouse)["hosts_error"]
    first, second = _rows(warehouse, "intelligence_hosts", "host_name")
    assert first["archived_at"] == NOW
    assert second["retired_at"] == NOW + timedelta(minutes=75)


def test_only_completed_removal_of_the_current_host_counts(warehouse, fleet):  # noqa: F811
    fleet.add("transcripts", host="host-alpha", agent_id="agent")
    fleet.add("transcript_entries", host="host-alpha", agent_id="agent", kind="tool_call", provider="codex", at=NOW)
    event = dict(action="host.remove", object_type="host", object_id="host-alpha")
    fleet.add("audit_log", **event, result="done", created_at=NOW - timedelta(days=1))
    _sync(warehouse, fleet)
    fleet.run("DELETE FROM hosts WHERE name = 'host-alpha'")
    fleet.run("DELETE FROM transcripts")
    removed = NOW + timedelta(minutes=62)
    fleet.add("audit_log", **event, result="failed", created_at=removed)
    _sync(warehouse, fleet, minutes=5)
    host = warehouse.load_intelligence_hosts(ACCOUNT)["host-alpha"]
    assert host["lifecycle"] == "ready" and host["removed_at"] == EPOCH
    fleet.add("audit_log", **event, result="done", created_at=removed)
    _sync(warehouse, fleet, minutes=10)
    host = warehouse.load_intelligence_hosts(ACCOUNT)["host-alpha"]
    assert not _state(warehouse)["hosts_error"]
    assert host["lifecycle"] == "removed" and host["removed_at"] == removed
    assert host["last_seen_at"] == host["first_codex_at"] == NOW
    fleet.add("hosts", name="host-alpha", last_seen=removed, lifecycle="ready", intermittent=False)
    _sync(warehouse, fleet, minutes=15)
    assert warehouse.load_intelligence_hosts(ACCOUNT)["host-alpha"]["removed_at"] == EPOCH


@pytest.mark.parametrize("online", [True, False, None])
def test_removed_host_final_look_uses_the_last_live_snapshot(warehouse, online, new_shape):  # noqa: F811
    _provision_everything(warehouse)
    fleet = Upstream(warehouse._database_url, new=new_shape)
    fleet.add_bot(ALPHA, "alpha")
    fleet.add_bot(BETA, "beta")
    _seed_fleet(fleet)
    try:
        _run_removed_host_final_look(warehouse, fleet, online)
    finally:
        fleet.close()


def _run_removed_host_final_look(warehouse, fleet, online):
    runner = IntelligenceSyncRunner(warehouse=warehouse, client=fleet, account="a@x.test")
    snapshot = NOW + timedelta(hours=1)
    removed = snapshot + timedelta(minutes=4)
    ping = snapshot - timedelta(seconds=5) if online else NOW + timedelta(minutes=20)
    scope = "a@x.test/host-alpha"
    fleet.add("transcripts", host="host-alpha", agent_id="agent")
    fleet.add("transcript_entries", host="host-alpha", agent_id="agent", kind="tool_call", provider="codex", at=NOW)
    # A prior offline reading must not survive an online or uncertain snapshot.
    assert runner._sync_hosts(snapshot - timedelta(minutes=5), 1) == ""
    fleet.run("UPDATE hosts SET last_seen = %s WHERE name = 'host-alpha'", (ping,))
    fleet.run("UPDATE host_status SET online = %s WHERE name = 'host-alpha'", (online,))
    assert runner._sync_hosts(snapshot, 2) == ""
    _landed(warehouse, "codex", "one", NOW, device="host-alpha")
    before = ping - timedelta(seconds=1) if online is False else snapshot + timedelta(minutes=1)
    _observe(warehouse, "codex", scope, newest_at=NOW, newest_id="one", observed_at=before)
    if online:
        # More work after the last look, unseen when the host row disappears.
        fleet.add("transcript_entries", host="host-alpha", agent_id="agent", kind="tool_call", provider="codex",
                  at=removed - timedelta(minutes=1))
    fleet.run("DELETE FROM hosts WHERE name = 'host-alpha'")
    fleet.run("DELETE FROM host_status WHERE name = 'host-alpha'")
    fleet.add("audit_log", action="host.remove", object_type="host", object_id="host-alpha",
              result="done", created_at=removed)
    for version in (3, 4):
        assert runner._sync_hosts(removed + timedelta(minutes=version), version) == ""
        row = _health(warehouse)[("codex", scope)]
        assert (row["status"], row["ended_at"], row["landed"]) == ("unknown", None, 1)

    final = ping + timedelta(minutes=1) if online is False else removed
    if online:
        latest = removed - timedelta(minutes=1)
        _landed(warehouse, "codex", "two", latest, device="host-alpha")
        _observe(warehouse, "codex", scope, newest_at=latest, newest_id="two", observed_at=final)
    else:
        _observe(warehouse, "codex", scope, newest_at=NOW, newest_id="one", observed_at=final)
    row = _health(warehouse)[("codex", scope)]
    assert (row["status"], row["ended_at"]) == ("ended", removed)


def _host(warehouse, name: str = "host-beta") -> dict:  # noqa: F811
    return warehouse.load_intelligence_hosts(ACCOUNT)[name]


def _uncopied(warehouse, name: str = "host-beta") -> dict[str, str]:  # noqa: F811
    """The host's container sessions with no copy, and what each reads."""
    return {session["session_id"]: session["state"] for session in _host(warehouse, name)["uncopied_sessions"]}


def _container_session(fleet, session: str = "one", *, run: str = ALPHA, provider: str = "codex",
                       asked: bool = True) -> dict:
    """A session of a run's agent on host-beta, which called a model unless not ``asked``."""
    key = dict(provider=provider, run_id=run)
    fleet.add("run_agent_sessions", **key, host="host-beta", first_seen_at=NOW, session_id=session,
              agent_id=f"agent-{session}")
    if asked:
        fleet.add("gateway_requests", **key, client_session=session)
    return key


def test_container_copy_is_matched_to_the_session_and_first_use_survives(warehouse, fleet):  # noqa: F811
    fleet.add("workflow_runs", id=ALPHA)
    session = dict(_container_session(fleet), host="host-beta")
    fleet.add("run_agent_transcripts", **session, client_session="other", first_copied_at=NOW)
    _sync(warehouse, fleet)
    host = _host(warehouse)
    assert host["codex_copy_state"] == "pending" and host["codex_available_at"] == EPOCH
    copied = NOW + timedelta(minutes=66)
    fleet.add("run_agent_transcripts", **session, session_id="file", client_session="one", first_copied_at=copied)
    _sync(warehouse, fleet, minutes=10)
    host = _host(warehouse)
    assert host["codex_copy_state"] == ""
    assert host["first_codex_at"] == NOW and host["codex_available_at"] == copied
    fleet.run("DELETE FROM run_agent_transcripts")
    _sync(warehouse, fleet, minutes=15)
    host = _host(warehouse)
    assert host["codex_available_at"] == copied and host["codex_copy_state"] == ""


def test_a_finished_container_session_without_a_copy_is_recorded_until_it_arrives(warehouse, fleet):  # noqa: F811
    fleet.add("workflow_runs", id=ALPHA)
    session = _container_session(fleet)
    _container_session(fleet, "two")
    fleet.add("run_agent_transcripts", **session, host="host-beta", client_session="two", first_copied_at=NOW)
    # An open run may keep a later session for days.
    _sync(warehouse, fleet)
    assert _uncopied(warehouse) == {"one": "waiting"}
    finished = NOW + timedelta(hours=1)
    fleet.run("UPDATE workflow_runs SET finished_at = %s", (finished,))
    _sync(warehouse, fleet, minutes=15)
    assert _uncopied(warehouse) == {"one": "waiting"}
    # A copy of another session of the same run and tool, on record, vouches for nothing.
    _sync(warehouse, fleet, minutes=16)
    (lost,) = _host(warehouse)["uncopied_sessions"]
    assert (lost["provider"], lost["run_id"], lost["session_id"]) == ("codex", ALPHA, "one")
    assert lost["state"] == "lost"
    assert datetime.fromisoformat(lost["finished_at"]) == finished
    assert _uncopied(warehouse, "host-alpha") == {}
    fleet.add("run_agent_transcripts", **session, host="host-beta", client_session="one", first_copied_at=finished)
    _sync(warehouse, fleet, minutes=20)
    assert _uncopied(warehouse) == {}


def test_the_first_copy_of_a_finished_run_is_waited_for_and_then_recorded_as_lost(warehouse, fleet):  # noqa: F811
    fleet.add("workflow_runs", id=ALPHA, finished_at=NOW + timedelta(hours=1))
    _container_session(fleet)
    _sync(warehouse, fleet, minutes=5)
    assert _host(warehouse)["codex_copy_state"] == "pending"
    _sync(warehouse, fleet, minutes=16)
    host = _host(warehouse)
    assert host["codex_copy_state"] == "" and _uncopied(warehouse) == {"one": "lost"}


def test_a_lost_copy_outlives_its_pruned_run_but_not_a_run_that_goes_on(warehouse, fleet):  # noqa: F811
    for run, session in ((ALPHA, "one"), (BETA, "two")):
        fleet.add("workflow_runs", id=run, finished_at=NOW)
        _container_session(fleet, session, run=run)
    _sync(warehouse, fleet)
    assert _uncopied(warehouse) == {"one": "lost", "two": "lost"}
    fleet.run("UPDATE workflow_runs SET finished_at = NULL WHERE id = %s", (BETA,))
    for table in ("run_agent_sessions", "gateway_requests"):
        fleet.run(f"DELETE FROM {table} WHERE run_id = %s", (ALPHA,))
    fleet.run("DELETE FROM workflow_runs WHERE id = %s", (ALPHA,))
    for minutes in (5, 10):
        _sync(warehouse, fleet, minutes=minutes)
        assert _uncopied(warehouse) == {"one": "lost", "two": "waiting"}


def test_an_unfinished_run_that_is_pruned_cannot_be_verified(warehouse, fleet):  # noqa: F811
    fleet.add("workflow_runs", id=ALPHA)
    _container_session(fleet)
    _sync(warehouse, fleet)
    for table in ("run_agent_sessions", "workflow_runs"):
        fleet.run(f"DELETE FROM {table}")
    _sync(warehouse, fleet, minutes=5)
    host = _host(warehouse)
    assert host["codex_copy_state"] == "unverified" and _uncopied(warehouse) == {"one": "unverified"}


@pytest.mark.parametrize(("request_row", "expected"), [
    (None, 0),
    # Another session's own call says nothing about this one.
    ({"client_session": "other", "output_tokens": 5}, 0),
    ({"generation_kind": "checkpoint", "output_tokens": 5}, 0),
    ({}, 0),
    # An answer the gateway could not name may be this session's.
    ({"output_tokens": 5}, 1),
])
def test_a_container_session_that_made_nothing_is_not_expected(warehouse, fleet, request_row, expected):  # noqa: F811
    fleet.add("workflow_runs", id=ALPHA, finished_at=NOW)
    session = _container_session(fleet, asked=False)
    if request_row is not None:
        fleet.add("gateway_requests", **session, **request_row)
    _sync(warehouse, fleet)
    host = _host(warehouse)
    assert len(host["uncopied_sessions"]) == expected
    assert (host["first_codex_at"] > EPOCH) == bool(expected)


def test_a_session_copied_on_the_host_its_run_moved_to_is_not_lost(warehouse, fleet):  # noqa: F811
    fleet.add("workflow_runs", id=ALPHA, finished_at=NOW)
    session = _container_session(fleet)
    fleet.add("run_agent_transcripts", **session, host="host-alpha", client_session="one", first_copied_at=NOW)
    _sync(warehouse, fleet)
    host = _host(warehouse)
    assert _uncopied(warehouse) == {} and host["first_codex_at"] == EPOCH


BOX = "example-box-20260102-0a1b2c"


@pytest.fixture()
def judged_fleet(warehouse, new_shape):  # noqa: F811
    """A fleet whose sync is judged by the detector view, under the account the reports use."""
    _provision_everything(warehouse)
    fleet = Upstream(warehouse._database_url, new=new_shape)
    fleet.add_bot(ALPHA, "alpha")
    fleet.add_bot(BETA, "beta")
    _seed_fleet(fleet)
    runner = IntelligenceSyncRunner(warehouse=warehouse, client=fleet, account="a@x.test")

    def read(minutes: int, *, fails: bool = False) -> None:
        fleet.broken = "hosts" if fails else ""
        assert bool(runner._sync_hosts(START + timedelta(minutes=minutes), 1000 + minutes)) == fails

    fleet.read = read
    try:
        yield fleet
    finally:
        fleet.close()


START = NOW + timedelta(hours=1)


def test_copied_run_transcripts_must_reach_their_own_device_and_provider(warehouse, judged_fleet):  # noqa: F811
    fleet = judged_fleet
    now = warehouse._query("SELECT now()")[0][0]
    old = now - timedelta(hours=3)
    fleet.add("workflow_runs", id=ALPHA, finished_at=old)
    scope = "a@x.test/host-beta"
    export = f"intelligence-run-{ALPHA}-{THREAD}"
    for provider, pipeline, name, client in (
        ("antigravity", "argon", THREAD, THREAD),
        ("codex", "codex", f"rollout-2025-05-01T01-02-03-{CHANNEL}", CHANNEL),
        ("claude", "claude_code", "agent-abc", ""),
    ):
        # There need not be a run_agent_sessions row for every copied file.
        fleet.add("run_agent_transcripts", host="host-beta", run_id=ALPHA, provider=provider, session_id=name,
                  client_session=client, bytes=123, first_copied_at=old, copied_at=old)
        _landed(warehouse, pipeline, "newer", now, device="host-beta")
        _observe(warehouse, pipeline, scope, newest_at=now, newest_id="newer", observed_at=now)
    _observe(warehouse, "argon", "a@x.test/host-alpha", newest_at=None, observed_at=now)
    fleet.read(1)
    warehouse.save_intelligence_sync_state({"account": "a@x.test", "hosts_synced_at": now})

    def session(source, key, device="host-beta", account="a@x.test", count=1):
        warehouse._command(
            "INSERT INTO @ai_conversation_session_rollups (source, session_id, device, account, event_count)"
            " VALUES (%s, %s, %s, %s, %s)", (source, key, device, account, count))

    session("codex", CHANNEL)
    session("claude_code", "agent-abc")
    session("argon", THREAD)
    session("argon", f"intelligence-run-{BETA}-{THREAD}")
    session("codex", export)
    session("argon", export, device="host-alpha")
    rows = _health(warehouse)
    assert rows["argon", "a@x.test/host-alpha"]["status"] == "ok"
    assert rows["codex", scope]["status"] == rows["claude_code", scope]["status"] == "ok"
    gap = rows["argon", scope]
    assert gap["status"] == "failing" and gap["landed"] == 1
    assert gap["missing_run_transcripts"] == 1 and ALPHA in gap["status_reason"]
    assert _verdict(warehouse, "argon")[0] == "failing"
    warehouse._command("UPDATE @source_upstream_observations SET upstream_newest_id='absent', upstream_newest_at=%s"
                       " WHERE scope=%s AND pipeline='argon'", (old, scope))
    both = _health(warehouse)["argon", scope]
    assert both["landed"] == 0 and both["missing_seconds"] >= 3 * 3600 and both["missing_run_transcripts"] == 1
    _landed(warehouse, "argon", "absent", old, device="host-beta")
    # Inventory pruning must not erase the gap. A delayed upload clears it without another sync.
    fleet.run("DELETE FROM run_agent_transcripts WHERE provider='antigravity'")
    fleet.read(2)
    for device, account, count, status in (
        ("host-beta", "other@example.com", 1, "failing"), ("host-beta", "a@x.test", 0, "failing"),
        ("host-beta", "a@x.test", 2, "ok"),
    ):
        warehouse._command("UPDATE @ai_conversation_session_rollups SET device=%s, account=%s, event_count=%s"
                           " WHERE source='argon' AND session_id=%s", (device, account, count, export))
        assert _health(warehouse)["argon", scope]["status"] == status
    warehouse._command("DELETE FROM @ai_conversation_session_rollups WHERE source='codex'")
    assert _health(warehouse)["codex", scope]["status"] == "failing"


def test_run_inventory_pages_grace_reopen_and_bad_reads(warehouse, judged_fleet, new_shape):  # noqa: F811
    fleet = judged_fleet
    runner = IntelligenceSyncRunner(warehouse=warehouse, client=fleet, account="a@x.test", page_size=10)
    now = warehouse._query("SELECT now()")[0][0]
    old = now - timedelta(hours=3)
    fleet.add("workflow_runs", id=ALPHA)
    for i in range(22):
        fleet.add("run_agent_transcripts", host="former", run_id=ALPHA, provider="claude", session_id=f"agent-{i}",
                  client_session="", bytes=i, first_copied_at=old, copied_at=now if i == 1 else old)

    def read(version):
        assert runner._sync_hosts(now, version) == ""
        return _health(warehouse).get(("claude_code", "a@x.test/former"))

    assert read(1) is None
    fleet.run("UPDATE workflow_runs SET finished_at = %s", (now,))
    assert read(2) is None
    fleet.run("UPDATE workflow_runs SET finished_at = %s", (old,))
    gap = read(3)
    assert (gap["status"], gap["missing_run_transcripts"]) == ("failing", 20)
    # Freeze now() at transaction start to exercise the exact deadline.
    warehouse._command("BEGIN")
    try:
        warehouse._command("UPDATE @intelligence_run_agent_transcripts SET copied_at=now()-interval '1 hour'")
        assert ("claude_code", "a@x.test/former") not in _health(warehouse)
        warehouse._command("UPDATE @intelligence_run_agent_transcripts SET copied_at=copied_at-interval '1 us'")
        assert _health(warehouse)["claude_code", "a@x.test/former"]["missing_run_transcripts"] == 21
    finally:
        warehouse._command("ROLLBACK")
    assert "shrank" in runner._sync_run_transcripts(now, 4, expected=23)
    fleet.broken = r"workflow_runs r ON r.id = c.run_id"
    assert "transcript" in runner._sync_hosts(now, 4)
    assert _health(warehouse)["claude_code", "a@x.test/former"]["missing_run_transcripts"] == 20
    fleet.broken = ""
    # An invisible run is not evidence that a previously finished run reopened.
    fleet.run("DELETE FROM workflow_runs")
    assert "transcript" in runner._sync_hosts(now, 4)
    assert _health(warehouse)["claude_code", "a@x.test/former"]["missing_run_transcripts"] == 20
    fleet.add("workflow_runs", id=ALPHA, finished_at=old)
    fleet.run("UPDATE workflow_runs SET finished_at = NULL")
    assert read(5) is None
    # A file with no client session has no such key in the new shape: there that is no broken record.
    for change in ("host = ''", "provider = 'unexpected'", "session_id = NULL", "bytes = NULL", "copied_at = NULL",
                   "host = ' former '", *(() if new_shape else ("client_session = NULL",))):
        fleet.run(f"UPDATE run_agent_transcripts SET {change} WHERE bytes = 21")
        assert "transcript" in runner._sync_hosts(now, 6)
        fleet.run("UPDATE run_agent_transcripts SET host='former', provider='claude', session_id='agent-21',"
                  " client_session='', bytes=21, copied_at=%s WHERE bytes=21 OR bytes IS NULL", (old,))


def test_a_bad_copy_page_marks_inventory_unknown_without_losing_prior_evidence(warehouse, fleet):  # noqa: F811
    fleet.add("workflow_runs", id=ALPHA, finished_at=NOW)
    fleet.add("run_agent_transcripts", run_id=ALPHA, host="host-alpha", provider="claude", session_id=THREAD,
              bytes=123, first_copied_at=NOW, copied_at=NOW)
    _sync(warehouse, fleet)
    saved = _rows(warehouse, "intelligence_run_agent_transcripts")
    assert len(saved) == 1
    fleet.run("UPDATE run_agent_transcripts SET host = NULL")
    _sync(warehouse, fleet, minutes=5)
    assert "transcript" in _state(warehouse)["hosts_error"]
    assert _state(warehouse)["hosts_synced_at"] == START
    assert _rows(warehouse, "intelligence_run_agent_transcripts") == saved
    fleet.run("UPDATE run_agent_transcripts SET host = 'host-alpha'")
    _sync(warehouse, fleet, minutes=10)
    assert not _state(warehouse)["hosts_error"]
    assert _rows(warehouse, "intelligence_run_agent_transcripts") == saved
    fleet.run("DELETE FROM run_agent_transcripts")
    _sync(warehouse, fleet, minutes=15)
    assert "empty" in _state(warehouse)["hosts_error"]
    assert _rows(warehouse, "intelligence_run_agent_transcripts") == saved


def _codex(warehouse, host: str = "host-beta") -> dict | None:  # noqa: F811
    return _health(warehouse).get(("codex", f"a@x.test/{host}"))


def _held(warehouse, host: str = "host-beta") -> dict[str, str]:  # noqa: F811
    row = warehouse.load_intelligence_hosts("a@x.test")[host]
    return {session["session_id"]: session["state"] for session in row["uncopied_sessions"]}


def _healthy_history(warehouse, fleet, host: str) -> None:  # noqa: F811
    """An earlier container session that was copied, and a last report that landed."""
    fleet.add("workflow_runs", id=BETA, finished_at=NOW)
    good = _container_session(fleet, "good", run=BETA)
    fleet.add("run_agent_transcripts", **good, host=host, client_session="good", first_copied_at=NOW)
    _landed(warehouse, "codex", "good", NOW, device=host)


@pytest.mark.parametrize("gone", ["removed", "wiped"])
@pytest.mark.parametrize("bad", ["none", "seen before the finish", "never seen", "open"])
def test_a_host_that_is_gone_is_still_judged_on_its_container_sessions(warehouse, judged_fleet, gone, bad):  # noqa: F811
    fleet, host = judged_fleet, "host-beta" if gone == "removed" else BOX
    for table in ("hosts", "host_status"):
        fleet.run(f"UPDATE {table} SET name = %s WHERE name = 'host-beta'", (host,))
    _healthy_history(warehouse, fleet, host)
    fleet.run("UPDATE hosts SET last_seen = %s", (START,))

    def lose() -> None:
        fleet.add("workflow_runs", id=ALPHA, finished_at=None if bad == "open" else START)
        _container_session(fleet, "bad")

    if bad in ("seen before the finish", "open"):
        lose()
    fleet.run("UPDATE run_agent_sessions SET host = %s", (host,))
    fleet.read(5)
    if bad == "never seen":
        lose()
        fleet.run("UPDATE run_agent_sessions SET host = %s", (host,))
    left = START + timedelta(minutes=8)
    for table in ("hosts", "host_status"):
        fleet.run(f"DELETE FROM {table} WHERE name = %s", (host,))
    if gone == "removed":
        fleet.add("audit_log", action="host.remove", object_type="host", object_id=host, result="done", created_at=left)
    else:
        _box(warehouse, host, **_wiped(left))
    _observe(warehouse, "codex", f"a@x.test/{host}", newest_at=NOW, newest_id="good", observed_at=left)
    fleet.read(10)
    if bad == "none":
        for minutes in (10, 60):
            fleet.read(minutes)
            assert _codex(warehouse, host)["status"] == "ended"
        return
    assert _held(warehouse, host) == {"bad": "waiting"}
    row = _codex(warehouse, host)
    assert row["status"] == "unknown" and "when the host went" in row["status_reason"]
    assert row["uncopied_since"] == NOW
    fleet.run("UPDATE workflow_runs SET finished_at = %s WHERE id = %s", (START, ALPHA))
    fleet.read(20, fails=True)
    for minutes in (25, 60):
        fleet.read(minutes)
        assert _held(warehouse, host) == {"bad": "lost"}
        row = _codex(warehouse, host)
        assert row["status"] == "unknown" and "finished without" in row["status_reason"]
        assert row["uncopied_since"] == START
    # A copy clears it, though the host is gone.
    fleet.add("run_agent_transcripts", provider="codex", run_id=ALPHA, host="host-alpha", client_session="bad",
              first_copied_at=START)
    fleet.read(65)
    row = _codex(warehouse, host)
    assert _held(warehouse, host) == {} and (row["status"], row["uncopied_since"]) == ("ended", None)


@pytest.mark.parametrize("reports", [False, True])
@pytest.mark.parametrize("first_seen", ["waiting", "lost"])
def test_a_session_copied_where_its_run_moved_leaves_nothing_on_the_first_host(
    warehouse, judged_fleet, first_seen, reports  # noqa: F811
):
    fleet = judged_fleet
    fleet.add("workflow_runs", id=ALPHA, finished_at=NOW if first_seen == "lost" else None)
    session = _container_session(fleet)
    if reports:
        now = warehouse._query("SELECT now()")[0][0]
        _observe(warehouse, "codex", "a@x.test/host-beta", newest_at=None, observed_at=now)
    fleet.read(0)
    assert _held(warehouse) == {"one": first_seen}
    fleet.read(5, fails=True)
    assert _held(warehouse) == {"one": first_seen}
    fleet.add("run_agent_transcripts", **session, host="host-alpha", client_session="one", first_copied_at=START)
    fleet.run("UPDATE workflow_runs SET finished_at = %s", (START,))
    for minutes in (10, 60):
        fleet.read(minutes)
        host = warehouse.load_intelligence_hosts("a@x.test")["host-beta"]
        assert (host["codex_copy_state"], host["uncopied_sessions"], host["first_codex_at"]) == ("", [], EPOCH)
        row = _codex(warehouse)
        assert row["status"] == "ok" if reports else row is None
        # The file is on the new host, which has to report it.
        assert _codex(warehouse, "host-alpha")["status"] == "unknown"
    # The same host's next session is expected as if it were the first.
    fleet.add("workflow_runs", id=BETA)
    _container_session(fleet, "two", run=BETA)
    fleet.read(65)
    assert warehouse.load_intelligence_hosts("a@x.test")["host-beta"]["codex_copy_state"] == "pending"


@pytest.mark.parametrize("earlier_copy", [False, True])
def test_a_pruned_open_run_stays_unverified_while_another_session_moves(warehouse, judged_fleet, earlier_copy):  # noqa: F811
    fleet = judged_fleet
    if earlier_copy:
        fleet.add("transcripts", host="host-beta", agent_id="local")
        fleet.add("transcript_entries", host="host-beta", agent_id="local", kind="tool_call", provider="codex", at=NOW)
    for run, name in ((ALPHA, "moves"), (BETA, "pruned")):
        fleet.add("workflow_runs", id=run)
        _container_session(fleet, name, run=run)
    now = warehouse._query("SELECT now()")[0][0]
    _observe(warehouse, "codex", "a@x.test/host-beta", newest_at=None, observed_at=now)
    fleet.read(0)
    fleet.add("run_agent_transcripts", run_id=ALPHA, provider="codex", host="host-alpha", client_session="moves",
              first_copied_at=START)
    for table, column in (("run_agent_sessions", "run_id"), ("workflow_runs", "id")):
        fleet.run(f"DELETE FROM {table} WHERE {column} = %s", (BETA,))
    for minutes in (5, 60):
        fleet.read(minutes)
        assert _held(warehouse) == {"pruned": "unverified"}
        row = _codex(warehouse)
        assert row["status"] == "unknown" and "cannot be verified" in row["status_reason"]
        assert row["uncopied_since"] == NOW


def test_a_loss_survives_a_host_that_goes_and_comes_back(warehouse, judged_fleet):  # noqa: F811
    fleet = judged_fleet
    fleet.add("workflow_runs", id=ALPHA, finished_at=START)
    session = _container_session(fleet)
    fleet.read(5)
    fleet.run("DELETE FROM hosts WHERE name = 'host-beta'")
    # Gone with no removal record yet; the record is read late.
    fleet.read(20)
    host = warehouse.load_intelligence_hosts("a@x.test")["host-beta"]
    assert _held(warehouse) == {"one": "lost"}
    assert (host["lifecycle"], host["ingested_at"]) == ("ready", START + timedelta(minutes=5))
    fleet.add("audit_log", action="host.remove", object_type="host", object_id="host-beta", result="done",
              created_at=START + timedelta(minutes=6))
    fleet.read(25)
    assert warehouse.load_intelligence_hosts("a@x.test")["host-beta"]["lifecycle"] == "removed"
    fleet.add("hosts", name="host-beta", last_seen=START, lifecycle="ready", intermittent=False)
    fleet.read(30)
    assert _held(warehouse) == {"one": "lost"} and _codex(warehouse)["status"] == "unknown"
    # Its gateway record may be pruned: a session once seen to work is still judged.
    fleet.run("DELETE FROM gateway_requests")
    fleet.read(35)
    assert _held(warehouse) == {"one": "lost"}
    fleet.add("run_agent_transcripts", **session, host="host-beta", client_session="one", first_copied_at=START)
    fleet.read(40)
    host = warehouse.load_intelligence_hosts("a@x.test")["host-beta"]
    assert _held(warehouse) == {} and host["codex_available_at"] == START and host["first_codex_at"] == NOW


@pytest.mark.parametrize("second_seen", ["at once", "later"])
def test_a_session_under_two_agents_keeps_its_first_start(warehouse, judged_fleet, second_seen):  # noqa: F811
    fleet = judged_fleet
    fleet.add("workflow_runs", id=ALPHA)
    session = _container_session(fleet)
    if second_seen == "later":
        fleet.read(0)
    fleet.add("run_agent_sessions", **session, host="host-beta", first_seen_at=NOW + timedelta(hours=5),
              session_id="one", agent_id="agent-two")
    fleet.read(5)
    host = warehouse.load_intelligence_hosts("a@x.test")["host-beta"]
    assert host["first_codex_at"] == NOW and host["codex_copy_state"] == "pending"


def test_a_long_list_of_uncopied_sessions_is_asked_about_newest_first(
    warehouse, judged_fleet, monkeypatch, caplog  # noqa: F811
):
    fleet = judged_fleet
    monkeypatch.setattr(intelligence_sync, "MAX_UNCOPIED_ASKED", 1)
    for run, name, started in ((ALPHA, "older", NOW), (BETA, "newer", NOW + timedelta(minutes=1))):
        fleet.add("workflow_runs", id=run)
        _container_session(fleet, name, run=run)
        fleet.run("UPDATE run_agent_sessions SET first_seen_at = %s WHERE session_id = %s", (started, name))
    fleet.read(0)
    fleet.read(5)
    # One with no copy is found whether PDW asks about it or not.
    assert _held(warehouse) == {"newer": "waiting", "older": "waiting"}
    assert "asks about 1 of 2 container sessions" in caplog.text
    for run, name in ((ALPHA, "older"), (BETA, "newer")):
        fleet.add("run_agent_transcripts", run_id=run, provider="codex", host="host-beta", client_session=name,
                  first_copied_at=START)
    # The copy of one not asked about is not seen yet, and that is never `ok`.
    fleet.read(10)
    assert _held(warehouse) == {"older": "unverified"} and _codex(warehouse)["status"] == "unknown"
    fleet.read(15)
    assert _held(warehouse) == {}


def test_the_longest_host_list_query_fits_the_request_limit():
    ids = [f"{number:036}" for number in range(intelligence_sync.MAX_UNCOPIED_ASKED)]
    everything = UpstreamShape(
        {"run_agent_transcripts": set()} | {move.table: {move.column} for move in intelligence_shapes.MOVES.values()})
    sql = intelligence_sync.hosts_sql(ids[:50], NOW, [(one, "antigravity", one) for one in ids], everything)
    assert "session_file" in sql and "transcript_epoch" in sql and "session_state" in sql
    assert len(json.dumps({"query": sql, "limit": 10_000})) < 60_000


def test_no_host_rows_is_a_failed_read_though_sessions_name_their_hosts(warehouse, judged_fleet):  # noqa: F811
    fleet = judged_fleet
    fleet.add("workflow_runs", id=ALPHA)
    _container_session(fleet)
    fleet.read(0)
    before = warehouse.load_intelligence_hosts("a@x.test")
    fleet.run("DELETE FROM hosts")
    runner = IntelligenceSyncRunner(warehouse=warehouse, client=fleet, account="a@x.test")
    assert runner._sync_hosts(START + timedelta(hours=1), 9) == "host list was empty or truncated"
    assert warehouse.load_intelligence_hosts("a@x.test") == before


def test_a_known_hosts_transcripts_are_read_again_only_when_they_changed(warehouse, fleet):  # noqa: F811
    def ran(host, agent, provider, synced):
        fleet.add("transcripts", host=host, agent_id=agent, synced_at=synced)
        fleet.add("transcript_entries", host=host, agent_id=agent, kind="tool_call", provider=provider, at=NOW)

    long_ago = NOW - timedelta(days=9)
    ran("host-alpha", "one", "claude", long_ago)
    fleet.run("DELETE FROM hosts WHERE name = 'host-beta'")
    _sync(warehouse, fleet)
    # The last read was at NOW + 1 h, and a read goes back an hour more.
    ran("host-alpha", "two", "codex", NOW - timedelta(minutes=1))
    ran("host-alpha", "three", "antigravity", NOW + timedelta(minutes=1))
    ran("host-beta", "four", "codex", long_ago)
    fleet.add("hosts", name="host-beta", last_seen=NOW, lifecycle="ready", intermittent=False)
    _sync(warehouse, fleet, minutes=5)
    alpha = _host(warehouse, "host-alpha")
    assert alpha["first_claude_at"] == alpha["first_antigravity_at"] == NOW
    assert alpha["first_codex_at"] == EPOCH
    # A host PDW does not know yet is read whole.
    assert _host(warehouse)["first_codex_at"] == NOW


@pytest.mark.parametrize("failures", [1, 2])
def test_a_failed_host_read_is_tried_once_more_and_says_why(warehouse, fleet, failures, caplog):  # noqa: F811
    secret = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8"
    reads = []

    class Flaky:
        def query(self, sql, *, limit=1000):
            if "FROM hosts h" in sql:
                reads.append(sql)
                if len(reads) <= failures:
                    raise IntelligenceError(f"HTTP 400: statement timeout near {secret}")
            return fleet.query(sql, limit=limit)

    with caplog.at_level("WARNING"):
        _sync(warehouse, Flaky())
    assert len(reads) == 2
    assert bool(_state(warehouse)["hosts_error"]) == (failures == 2)
    logged = [r.getMessage() for r in caplog.records if "Intelligence hosts" in r.getMessage()]
    assert len(logged) == failures
    assert all("statement timeout" in line and secret not in line for line in logged)


def test_a_reconnect_only_renews_unspent_laptop_grace(warehouse, fleet):  # noqa: F811
    fleet.run("UPDATE hosts SET intermittent = true")
    for name in ("host-alpha", "host-beta"):
        fleet.add("transcripts", host=name, agent_id="agent")
        fleet.add("transcript_entries", host=name, agent_id="agent", kind="tool_call", provider="claude", at=NOW)
    fleet.run("UPDATE hosts SET last_seen = %s WHERE name = 'host-beta'", (NOW + timedelta(minutes=20),))
    _sync(warehouse, fleet)
    wake = NOW + timedelta(hours=3)
    fleet.run("UPDATE hosts SET online_since = %s, last_seen = %s", (wake, wake))
    _sync(warehouse, fleet, minutes=125)
    hosts = warehouse.load_intelligence_hosts(ACCOUNT)
    assert hosts["host-alpha"]["claude_grace_at"] == wake
    assert hosts["host-beta"]["claude_grace_at"] == NOW


def _timeline(warehouse) -> None:  # noqa: F811
    engine = TimelineSyncEngine(
        source_url=warehouse._database_url,
        source_schema=warehouse._schema,
        dest_schema=warehouse._schema,
        adapters=(adapter_by_name("intelligence_comms_message"),),
    )
    try:
        engine.run()
    finally:
        engine.close()


def _events(warehouse) -> list[dict]:  # noqa: F811
    return warehouse._query_dicts(
        "SELECT * FROM @timeline_events WHERE adapter = 'intelligence_comms_message' ORDER BY occurred_at"
    )


def _pipeline(warehouse) -> dict:  # noqa: F811
    PipelineHealthCollector(warehouse).run()
    return warehouse._query_dicts("SELECT * FROM @marts_pipeline_health WHERE pipeline = 'intelligence'")[0]


# --- what lands ---------------------------------------------------------------


def test_every_channels_table_lands_with_its_content(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    upstream.run("UPDATE bots SET comms_wakes_enabled = true WHERE id = %s", (ALPHA,))
    summary = _sync(warehouse, upstream)

    assert summary.comms_errors == {}
    assert summary.comms_changed == {
        "comms_channels": 1, "comms_topics": 1, "comms_messages": 3,
        "comms_reactions": 1, "comms_reads": 1, "bot_comms_settings": 1,
    }
    assert public_summary(summary)["comms_changed"]["comms_messages"] == 3

    owner, bot, system = _rows(warehouse, "intelligence_comms_messages", "message_id")
    assert (owner["mentions"], owner["silent_mentions"]) == ([ALPHA], [BETA])
    assert (owner["sender_bot_id"], owner["turn_id"], owner["refs"]) == ("", "", [])
    assert bot["refs"] == [
        {"kind": "owner_message", "id": "m1"}, {"kind": "page", "bot": "beta", "path": "pages/wind.md"}
    ]
    assert (bot["sender_bot_id"], bot["turn_id"], bot["topic_id"]) == (ALPHA, TURN, TOPIC)
    assert system["sender_type"] == "system"

    [topic] = _rows(warehouse, "intelligence_comms_topics")
    assert (topic["title"], topic["status"], topic["max_bot_turns"], topic["waiting_since"]) == (
        "Kite schedule", "open", 12, EPOCH
    )
    [settings] = _rows(warehouse, "intelligence_bot_comms_settings")
    assert (settings["bot_comms_paused"], settings["updated_by"]) == (1, "owner")
    assert {r["slug"]: r["comms_wakes_enabled"] for r in _rows(warehouse, "intelligence_bots")} == {
        "alpha": 1, "beta": 0
    }
    assert [r["topic_id"] for r in _rows(warehouse, "intelligence_bot_turns")] == [TOPIC]
    assert _state(warehouse)["comms_synced_at"] == NOW + timedelta(hours=1)


def test_a_sync_with_nothing_new_writes_nothing_and_reads_no_message(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _sync(warehouse, upstream)
    upstream.queries.clear()
    summary = _sync(warehouse, upstream, minutes=5)

    assert set(summary.comms_changed.values()) == {0}
    assert not [q for q in upstream.queries if "FROM comms_messages" in q and "body" in q]
    for name in COMMS:
        assert {r["ingested_at"] for r in _rows(warehouse, f"intelligence_{name}")} == {NOW + timedelta(hours=1)}


def test_small_pages_read_every_row_once(warehouse, upstream) -> None:  # noqa: F811
    """Every table spans several pages, on keys of one to four columns."""
    upstream.add_channels()
    for n in range(25):
        topic = str(uuid.uuid4())
        upstream.add("comms_topics", id=topic, channel_id=CHANNEL, title=f"Topic {n}", created_at=NOW, last_message_at=NOW)
        upstream.add("comms_reads", topic_id=topic, reader_type="bot", reader_bot_id=BETA, last_read_message_id=n, updated_at=NOW)
        upstream.say(10 + n, "bot", f"Note {n}", topic_id=topic, sender_bot_id=BETA)
        for emoji, who in (("👀", ALPHA), ("👀", BETA), ("✅", BETA)):
            upstream.add("comms_reactions", message_id=10 + n, actor_type="bot", actor_bot_id=who, emoji=emoji, created_at=NOW)
    summary = _sync(warehouse, upstream, page_size=10)

    assert summary.comms_errors == {}
    assert {name: len(_rows(warehouse, f"intelligence_{name}")) for name in COMMS} == {
        "comms_channels": 1, "comms_topics": 26, "comms_messages": 28,
        "comms_reactions": 76, "comms_reads": 26, "bot_comms_settings": 1,
    }


# --- changes and deletions ----------------------------------------------------


def test_rows_edited_in_place_arrive(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _sync(warehouse, upstream)
    later = NOW + timedelta(minutes=30)
    upstream.run(
        "UPDATE comms_topics SET title = 'Kite day', status = 'resolved', owner_bot_id = %s, decision_summary = 'Thursday',"
        " bot_turns_used = 4, max_bot_turns = 24, waiting_since = NULL, resolved_at = %s, last_message_at = %s",
        (BETA, later, later),
    )
    upstream.run("UPDATE comms_channels SET archived_at = %s, description = 'Closed'", (later,))
    upstream.run("UPDATE comms_reads SET last_read_message_id = 3, updated_at = %s", (later,))
    upstream.run("UPDATE bot_comms_settings SET bot_comms_paused = false, updated_at = %s", (later,))
    _sync(warehouse, upstream, minutes=5)

    [topic] = _rows(warehouse, "intelligence_comms_topics")
    assert {k: topic[k] for k in ("title", "status", "owner_bot_id", "decision_summary", "bot_turns_used", "max_bot_turns")} == {
        "title": "Kite day", "status": "resolved", "owner_bot_id": BETA, "decision_summary": "Thursday",
        "bot_turns_used": 4, "max_bot_turns": 24,
    }
    assert (topic["resolved_at"], topic["last_message_at"]) == (later, later)
    [channel] = _rows(warehouse, "intelligence_comms_channels")
    assert (channel["archived_at"], channel["description"]) == (later, "Closed")
    [read] = _rows(warehouse, "intelligence_comms_reads")
    assert (read["last_read_message_id"], read["updated_at"]) == (3, later)
    [settings] = _rows(warehouse, "intelligence_bot_comms_settings")
    assert (settings["bot_comms_paused"], settings["updated_at"]) == (0, later)

    # A topic that waits, then does not: NULL upstream clears the stored time.
    upstream.run("UPDATE comms_topics SET status = 'waiting_owner', waiting_since = %s, resolved_at = NULL", (later,))
    _sync(warehouse, upstream, minutes=10)
    [topic] = _rows(warehouse, "intelligence_comms_topics")
    assert (topic["status"], topic["waiting_since"], topic["resolved_at"]) == ("waiting_owner", later, EPOCH)


def test_a_reaction_taken_back_leaves_even_when_it_was_the_last(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    upstream.add("comms_reactions", message_id=2, actor_type="bot", actor_bot_id=BETA, emoji="👍", created_at=NOW)
    _sync(warehouse, upstream)
    assert len(_rows(warehouse, "intelligence_comms_reactions")) == 2

    upstream.run("DELETE FROM comms_reactions WHERE actor_type = 'owner'")
    assert _sync(warehouse, upstream, minutes=5).comms_changed["comms_reactions"] == 1
    assert [r["actor_bot_id"] for r in _rows(warehouse, "intelligence_comms_reactions")] == [BETA]

    upstream.run("DELETE FROM comms_reactions")
    summary = _sync(warehouse, upstream, minutes=10)
    assert summary.comms_errors == {}
    assert _rows(warehouse, "intelligence_comms_reactions") == []


def test_another_accounts_rows_are_left_alone(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _sync(warehouse, upstream)
    for name in COMMS:
        warehouse._command(f"UPDATE @intelligence_{name} SET account = 'other@example.com'")
    _sync(warehouse, upstream, minutes=5)
    upstream.run("DELETE FROM comms_reactions")
    _sync(warehouse, upstream, minutes=10)
    accounts = [r["account"] for r in _rows(warehouse, "intelligence_comms_reactions")]
    assert accounts == ["other@example.com"]


def test_an_old_message_that_loses_its_turn_or_sender_is_read_again(warehouse, upstream) -> None:  # noqa: F811
    """However old: far outside the 48 hours bot_messages are re-read for."""
    upstream.add_channels()
    old = NOW - timedelta(days=200)
    gone = str(uuid.uuid4())
    upstream.add_turn(gone, topic_id=TOPIC)
    upstream.add("comms_messages", id=4, topic_id=TOPIC, sender_type="bot", sender_bot_id=BETA, turn_id=gone,
                 body="From long ago", created_at=old)
    # A second block, whose messages nothing touches.
    upstream.say(COMMS_MESSAGE_BLOCK_IDS + 1, "owner", "Unrelated")
    _sync(warehouse, upstream)

    upstream.run("DELETE FROM bot_turns WHERE id = %s", (gone,))
    upstream.queries.clear()
    assert _sync(warehouse, upstream, minutes=5).comms_changed["comms_messages"] == 1
    row = warehouse._query_dicts("SELECT * FROM @intelligence_comms_messages WHERE message_id = 4")[0]
    assert (row["turn_id"], row["sender_bot_id"]) == ("", BETA)
    reads = [q for q in upstream.queries if "FROM comms_messages" in q and "body" in q]
    assert len(reads) == 1 and f"id < {COMMS_MESSAGE_BLOCK_IDS}" in reads[0]

    upstream.run("DELETE FROM bots WHERE id = %s", (BETA,))
    _sync(warehouse, upstream, minutes=10)
    row = warehouse._query_dicts("SELECT * FROM @intelligence_comms_messages WHERE message_id = 4")[0]
    assert (row["turn_id"], row["sender_bot_id"], row["body"]) == ("", "", "From long ago")


def test_a_message_committed_after_a_later_id_is_not_missed(warehouse, upstream) -> None:  # noqa: F811
    """bigserial ids are taken before commit, so a lower id can appear later."""
    upstream.add_channels()
    upstream.say(9, "owner", "Second to be numbered, first to commit")
    _sync(warehouse, upstream)
    upstream.say(8, "bot", "First to be numbered", sender_bot_id=ALPHA)
    _sync(warehouse, upstream, minutes=5)
    assert [r["message_id"] for r in _rows(warehouse, "intelligence_comms_messages", "message_id")] == [1, 2, 3, 8, 9]


def test_a_topic_deleted_upstream_takes_its_messages(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    doomed = str(uuid.uuid4())
    upstream.add("comms_topics", id=doomed, channel_id=CHANNEL, title="Oops", created_at=NOW, last_message_at=NOW)
    upstream.say(4, "owner", "Wrong place", topic_id=doomed)
    upstream.say(COMMS_MESSAGE_BLOCK_IDS * 3, "owner", "Alone in its block", topic_id=doomed)
    _sync(warehouse, upstream)
    assert len(_rows(warehouse, "intelligence_comms_messages")) == 5
    upstream.run("DELETE FROM comms_topics WHERE id = %s", (doomed,))
    _sync(warehouse, upstream, minutes=5)
    assert [r["topic_id"] for r in _rows(warehouse, "intelligence_comms_topics")] == [TOPIC]
    assert [r["message_id"] for r in _rows(warehouse, "intelligence_comms_messages", "message_id")] == [1, 2, 3]


def test_an_empty_answer_never_wipes_what_pdw_holds(warehouse, upstream) -> None:  # noqa: F811
    """A key that lost its rows to row-level security answers with none, not an error."""
    upstream.add_channels()
    _sync(warehouse, upstream)
    upstream.run("TRUNCATE comms_channels, bot_comms_settings CASCADE")
    summary = _sync(warehouse, upstream, minutes=5)
    assert set(summary.comms_errors) == {
        "comms_channels", "comms_topics", "comms_messages", "comms_reads", "bot_comms_settings"
    }
    assert len(_rows(warehouse, "intelligence_comms_messages")) == 3
    assert len(_rows(warehouse, "intelligence_comms_channels")) == 1


def test_a_topic_turn_stored_before_topics_were_read_gets_its_topic(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _sync(warehouse, upstream)
    # As the sync before Channels stored it; finished turns are not read again.
    warehouse._command("UPDATE @intelligence_bot_turns SET topic_id = ''")
    warehouse._command("UPDATE @intelligence_sync_state SET turns_updated_at = %s", (NOW + timedelta(days=1),))
    _sync(warehouse, upstream, minutes=5)
    assert [r["topic_id"] for r in _rows(warehouse, "intelligence_bot_turns")] == [TOPIC]


# --- masking ------------------------------------------------------------------


def test_every_free_text_and_json_field_is_masked(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    secret = {name: "ghp_" + secrets.token_hex(18) for name in (
        "channel_name", "channel_description", "title", "decision", "body", "ref", "updated_by"
    )}
    upstream.run("UPDATE comms_channels SET name = %s, description = %s",
                 (f"Keys {secret['channel_name']}", f"See {secret['channel_description']}"))
    upstream.run("UPDATE comms_topics SET title = %s, decision_summary = %s",
                 (f"Rotate {secret['title']}", f"Use {secret['decision']} from now on"))
    upstream.run("UPDATE comms_messages SET body = %s, refs = %s WHERE id = 1",
                 (f"token {secret['body']} please", Json([{"kind": "run", "id": secret["ref"]}])))
    upstream.run("UPDATE bot_comms_settings SET updated_by = %s", (secret["updated_by"],))
    assert _sync(warehouse, upstream).comms_errors == {}
    _timeline(warehouse)

    [channel] = _rows(warehouse, "intelligence_comms_channels")
    [topic] = _rows(warehouse, "intelligence_comms_topics")
    message = _rows(warehouse, "intelligence_comms_messages", "message_id")[0]
    for value in (channel["name"], channel["description"], topic["title"], topic["decision_summary"],
                  message["body"], message["refs"][0]["id"], message["raw_json"]):
        assert REDACTED.search(value), value
    assert message["refs"][0]["kind"] == "run"

    stored = "".join(
        str(row) for table in (*(f"intelligence_{name}" for name in COMMS), "timeline_events",
                               "ai_conversation_bot_channel_messages", "ai_conversation_bot_channel_topics")
        for row in _rows(warehouse, table)
    )
    assert [name for name, value in secret.items() if value in stored] == []


# --- failures -----------------------------------------------------------------


@pytest.mark.parametrize("broken", COMMS)
def test_one_unreadable_table_stops_nothing_else_and_shows(warehouse, upstream, new_shape, broken: str) -> None:  # noqa: F811
    upstream.add_channels()
    upstream.add("bot_messages", id=1, bot_id=ALPHA, thread_id=THREAD, role="user", origin_class="owner",
                 author="account:owner", body="Hello", created_at=NOW)
    upstream.broken = broken
    summary = _sync(warehouse, upstream)

    # In the new shape a message has its reactions.
    unread = {broken, "comms_reactions"} if new_shape and broken == "comms_messages" else {broken}
    assert set(summary.comms_errors) == unread
    assert (summary.bots_written, summary.turns_written, summary.messages_written) == (2, 1, 1)
    for name in COMMS:
        assert bool(_rows(warehouse, f"intelligence_{name}")) == (name not in unread)
    state = _state(warehouse)
    assert state["status"] == "partial"
    assert broken in state["error"] and "57014" in state["error"]
    assert (state["comms_synced_at"], state["last_success_at"]) == (EPOCH, NOW + timedelta(hours=1))

    upstream.broken = ""
    assert _sync(warehouse, upstream, minutes=5).comms_errors == {}
    assert _rows(warehouse, f"intelligence_{broken}")
    assert (_state(warehouse)["status"], _state(warehouse)["error"]) == ("ok", "")


@pytest.mark.parametrize("new_shape", [False])
def test_an_intelligence_without_channels_reports_it_and_syncs_the_rest(warehouse, upstream) -> None:  # noqa: F811
    """An image from before Channels: no comms tables, topic_id or comms_wakes_enabled."""
    upstream.add_turn(TURN, kind="message")
    summary = _sync(warehouse, upstream)
    assert (summary.bots_written, summary.turns_written) == (2, 1)
    assert set(summary.comms_errors) == set(COMMS)
    assert _state(warehouse)["status"] == "partial"
    # Nothing asked for a column or table that is not there.
    assert not [q for q in upstream.queries if "FROM comms_" in q or "topic_id" in q or "comms_wakes_enabled" in q.split("FROM")[0]]


def test_a_failed_look_at_the_schema_is_tried_again_and_then_stops_the_sync(warehouse, upstream) -> None:  # noqa: F811
    """Not only Channels hang on its answer: a turn read without it would be stored without its topic."""
    upstream.add_channels()
    upstream.broken, upstream.failures = "information_schema.columns", 2
    with pytest.raises(IntelligenceError, match="57014"):
        _sync(warehouse, upstream)
    assert not _rows(warehouse, "intelligence_bots") and not _rows(warehouse, "intelligence_bot_turns")
    state = _state(warehouse)
    assert state["status"] == "error" and "57014" in state["error"]

    upstream.failures = 1
    assert _sync(warehouse, upstream, minutes=1).comms_errors == {}
    assert [r["topic_id"] for r in _rows(warehouse, "intelligence_bot_turns")] == [TOPIC]
    assert _state(warehouse)["status"] == "ok"


# --- health -------------------------------------------------------------------


def _fresh_run(warehouse, upstream) -> None:  # noqa: F811
    """A sync now, with bot data from now, so only Channels can be old."""
    now = datetime.now(tz=UTC)
    upstream.add_turn(str(uuid.uuid4()), kind="message", at=now)
    IntelligenceSyncRunner(warehouse=warehouse, client=upstream, account=ACCOUNT).sync(now=now)


def test_quiet_channels_never_read_stale(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _fresh_run(warehouse, upstream)
    long_ago = datetime.now(tz=UTC) - timedelta(days=400)
    for name in COMMS:
        warehouse._command(f"UPDATE @intelligence_{name} SET ingested_at = %s", (long_ago,))
    row = _pipeline(warehouse)
    assert (row["status"], row["data_status"], row["event_status"]) == ("ok", "ok", "ok")


def test_empty_channels_are_healthy_and_covered(warehouse, upstream) -> None:  # noqa: F811
    upstream.run(_CHANNELS_DDL)
    _fresh_run(warehouse, upstream)
    assert (_state(warehouse)["status"], _state(warehouse)["error"]) == ("ok", "")
    row = _pipeline(warehouse)
    assert (row["status"], row["data_status"], row["event_status"]) == ("ok", "ok", "ok")
    tables = warehouse._query_dicts(
        "SELECT table_name, role FROM @marts_pipeline_table_freshness "
        "WHERE pipeline = 'intelligence' AND table_name LIKE '%%comms%%' AND role <> 'state'"
    )
    assert {t["table_name"] for t in tables} == set(COMMS)
    assert {t["role"] for t in tables} == {"support"}


def test_an_unreadable_channels_table_reads_attention_with_its_error(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    upstream.broken = "comms_topics"
    _fresh_run(warehouse, upstream)
    row = _pipeline(warehouse)
    assert row["status"] == "attention"
    assert "comms_topics" in row["last_error"]


# --- timeline, search and reading ---------------------------------------------


def test_a_message_is_one_timeline_row_and_only_the_owners_words_are_self(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _sync(warehouse, upstream)
    _timeline(warehouse)
    owner, bot, system = _events(warehouse)
    assert [(e["priority"], e["actor"]) for e in (owner, bot, system)] == [
        ("self", "me"), ("background", "alpha"), ("background", "system")
    ]
    for event in (owner, bot, system):
        assert (event["source"], event["kind"]) == ("intelligence", "channel_message")
        assert (event["context"], event["title"]) == ("#general / Kite schedule", "Kite schedule")
        assert event["metadata"]["topic_id"] == TOPIC
        assert "Kite schedule" in event["search_text"] and "general" in event["search_text"]
    assert owner["snippet"] == "Which day has the best wind?"
    assert (bot["metadata"]["turn_id"], bot["source_table"]) == (TURN, "intelligence_comms_messages")


def test_channels_talk_is_found_by_search_and_scoped_by_priority(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _sync(warehouse, upstream)
    _timeline(warehouse)
    find = "SELECT ref FROM @search_text_exact(%s, 5, sources => ARRAY['intelligence'], priorities => %s::text[])"
    assert warehouse._query(find, ("by the forecast", ["self", "background"])) == [
        (f"intelligence_comms_message:{ACCOUNT}|2",)
    ]
    assert warehouse._query(find, ("by the forecast", ["self", "direct", "cc"])) == []
    assert warehouse._query(find, ("best wind", ["self"])) == [(f"intelligence_comms_message:{ACCOUNT}|1",)]


def test_a_topic_turns_session_is_found_by_its_own_header_not_a_quoted_one(warehouse) -> None:  # noqa: F811
    """BuildPrompt opens a topic's turn with a line of its own, which marks the real header."""
    quoted = str(uuid.uuid4())
    prompt = (
        f"Earlier, a message quoted this:\n--- Turn {quoted} (bot alpha, message) ---\nand no more.\n\n"
        f"--- Turn {TURN} (bot alpha, comms) ---\n\n"
        "You were asked to answer in a topic of Channels, where bots of this account and their owner talk:\n"
    )
    assert warehouse._query(f"SELECT {_bot_turn_header_ids_sql('%(p)s')}", {"p": prompt}) == [([TURN],)]


def test_a_topic_edit_relabels_its_rows_and_a_quiet_one_leaves_them(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _sync(warehouse, upstream)
    _timeline(warehouse)
    before = [e["seq"] for e in _events(warehouse)]

    # A turn counted is a changed topic, but its messages read the same.
    upstream.run("UPDATE comms_topics SET bot_turns_used = 5")
    _sync(warehouse, upstream, minutes=5)
    _timeline(warehouse)
    assert [e["seq"] for e in _events(warehouse)] == before

    upstream.run("UPDATE comms_topics SET title = 'Kite day'")
    _sync(warehouse, upstream, minutes=10)
    _timeline(warehouse)
    assert {e["context"] for e in _events(warehouse)} == {"#general / Kite day"}

    upstream.run("UPDATE comms_channels SET slug = 'outdoors'")
    _sync(warehouse, upstream, minutes=15)
    _timeline(warehouse)
    assert {e["context"] for e in _events(warehouse)} == {"#outdoors / Kite day"}


def test_a_message_that_landed_before_its_topic_is_labelled_when_the_topic_lands(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    upstream.broken = "comms_topics"
    _sync(warehouse, upstream)
    _timeline(warehouse)
    assert {e["context"] for e in _events(warehouse)} == {f"#channel / {TOPIC}"}
    upstream.broken = ""
    _sync(warehouse, upstream, minutes=5)
    _timeline(warehouse)
    assert {e["context"] for e in _events(warehouse)} == {"#general / Kite schedule"}


def test_a_topic_reads_as_one_conversation(warehouse, upstream) -> None:  # noqa: F811
    """By its id: another topic with the same title, talking at the same time, stays out."""
    upstream.add_channels()
    twin = str(uuid.uuid4())
    upstream.add("comms_topics", id=twin, channel_id=CHANNEL, title="Kite schedule", created_at=NOW, last_message_at=NOW)
    upstream.say(4, "owner", "Another topic", topic_id=twin)
    upstream.say(5, "owner", "Thanks")
    _sync(warehouse, upstream)
    _timeline(warehouse)
    ref = f"intelligence_comms_message:{ACCOUNT}|2"
    rows = warehouse._query_dicts("SELECT * FROM @timeline_context(%s, 10, 10)", (ref,))
    assert [r["snippet"] for r in rows] == [
        "Which day has the best wind?", "Thursday, by the forecast.", "Bot wakes are paused.", "Thanks"
    ]


def test_the_message_view_names_channel_topic_sender_and_turn(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _sync(warehouse, upstream)
    owner, bot, system = _rows(warehouse, "ai_conversation_bot_channel_messages", "message_id")
    assert {k: bot[k] for k in ("channel_slug", "channel_name", "topic_title", "topic_status", "sender_type",
                                "sender_bot_slug", "sender_name", "turn_id", "body")} == {
        "channel_slug": "general", "channel_name": "General", "topic_title": "Kite schedule", "topic_status": "open",
        "sender_type": "bot", "sender_bot_slug": "alpha", "sender_name": "Alpha", "turn_id": TURN,
        "body": "Thursday, by the forecast.",
    }
    assert bot["reactions"] == [{"by": "owner", "emoji": "👍"}]
    assert (owner["mentioned_bots"], owner["told_bots"], owner["reactions"]) == (["alpha"], ["beta"], [])
    assert (owner["sender_name"], owner["sender_bot_id"], owner["turn_id"]) == ("owner", None, None)
    assert system["sender_name"] == "system"


def test_the_topic_view_tells_state_and_decision_and_reads_absent_times_as_null(warehouse, upstream) -> None:  # noqa: F811
    upstream.add_channels()
    _sync(warehouse, upstream)
    [topic] = _rows(warehouse, "ai_conversation_bot_channel_topics")
    assert (topic["channel_slug"], topic["title"], topic["status"]) == ("general", "Kite schedule", "open")
    # Two said something; the system's note is not talk. The owner has read up to their own.
    assert (topic["message_count"], topic["owner_unread_count"]) == (2, 1)
    for column in ("waiting_since", "resolved_at", "channel_archived_at", "owner_bot_slug", "decision_summary"):
        assert topic[column] is None, column

    later = NOW + timedelta(minutes=30)
    upstream.run("UPDATE comms_topics SET status = 'resolved', decision_summary = 'Thursday', owner_bot_id = %s,"
                 " waiting_since = %s, resolved_at = %s", (BETA, later, later))
    upstream.run("UPDATE comms_channels SET archived_at = %s", (later,))
    _sync(warehouse, upstream, minutes=5)
    [topic] = _rows(warehouse, "ai_conversation_bot_channel_topics")
    assert (topic["status"], topic["decision_summary"], topic["owner_bot_slug"]) == ("resolved", "Thursday", "beta")
    assert (topic["waiting_since"], topic["resolved_at"], topic["channel_archived_at"]) == (later, later, later)

    # created_at and last_message_at are always set upstream; the sentinel still reads NULL.
    warehouse._command("UPDATE @intelligence_comms_topics SET created_at = %s, last_message_at = %s", (EPOCH, EPOCH))
    warehouse._command("UPDATE @intelligence_comms_messages SET created_at = %s", (EPOCH,))
    [topic] = _rows(warehouse, "ai_conversation_bot_channel_topics")
    assert (topic["created_at"], topic["last_message_at"]) == (None, None)
    assert {r["created_at"] for r in _rows(warehouse, "ai_conversation_bot_channel_messages")} == {None}


@pytest.mark.parametrize("name", ["comms_messages", "comms_topics", "comms_channels"])
def test_channels_talk_takes_the_fast_lane_to_the_timeline(name: str) -> None:
    """Within the sync's own run, not at the next five-minute timeline pass."""
    assert intelligence_defs.fast_lane_sources(IntelligenceSyncSummary(comms_changed={name: 1})) == ["intelligence"]
    assert intelligence_defs.fast_lane_sources(IntelligenceSyncSummary(comms_changed={name: 0, "comms_reads": 3})) == []
    assert intelligence_defs.fast_lane_sources(IntelligenceSyncSummary(messages_written=1, events_written=1)) == [
        "agent_sessions", "intelligence"
    ]
