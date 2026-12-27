"""derived_ai_conversations.sessions: the stored per-session roll-up.

marts_ai_conversations.sessions and the agent_session timeline adapter both
read it instead of grouping every agent event on each read. Triggers on the
nine event tables recompute exactly the sessions a write touched, so these
tests write the way production does (several batches per session, upserts
that rewrite a stored line, scrubs, deletes) and hold the table to the live
aggregate it replaced.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import threading

import psycopg2

from personal_data_warehouse.pipeline_health import MART_VIEW_TRIGGER_INPUTS
from personal_data_warehouse.postgres import (
    AI_CONVERSATION_SESSION_ROLLUP_VERSION,
    PostgresWarehouse,
    _AI_CONVERSATION_EVENT_TABLES,
    _AI_EVENT_TABLE_BY_SOURCE,
)
from personal_data_warehouse.schema import AGENT_SESSION_EVENT_COLUMNS
from personal_data_warehouse.timeline import (
    TimelineSyncEngine,
    adapter_by_name,
    agent_environment_preamble_sql,
)
from tests.local_test_runtime import provisions_template
from tests.lock_waits import waits_for_a_lock
from tests.test_postgres_warehouse import _default_row, _postgres_url, warehouse  # noqa: F401 - fixture

SOURCES = tuple(_AI_EVENT_TABLE_BY_SOURCE)
T0 = datetime(2026, 12, 1, 9, tzinfo=UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# The live GROUP BY marts_ai_conversations.sessions ran until 2026-12-14,
# verbatim: the roll-up must keep answering exactly what it answered.
LEGACY_MART_SQL = """
    SELECT
        source,
        session_id,
        max(account) AS account,
        max(device) AS device,
        (array_agg(session_title ORDER BY seq) FILTER (WHERE session_title != ''))[1] AS title,
        (array_agg(cwd ORDER BY seq) FILTER (WHERE cwd != ''))[1] AS cwd,
        (array_agg(git_branch ORDER BY seq DESC) FILTER (WHERE git_branch != ''))[1] AS git_branch,
        (array_agg(git_commit ORDER BY seq DESC) FILTER (WHERE git_commit != ''))[1] AS git_commit,
        (array_agg(repo_url ORDER BY seq) FILTER (WHERE repo_url != ''))[1] AS repo_url,
        (array_agg(model ORDER BY seq DESC) FILTER (WHERE model != ''))[1] AS model,
        (array_agg(cli_version ORDER BY seq DESC) FILTER (WHERE cli_version != ''))[1] AS cli_version,
        (array_agg(entrypoint ORDER BY seq) FILTER (WHERE entrypoint != ''))[1] AS entrypoint,
        (array_agg(text ORDER BY seq) FILTER (WHERE role = 'user' AND text != ''))[1] AS first_prompt,
        min(occurred_at) FILTER (WHERE occurred_at > '1970-01-01 00:00:00+00'::timestamptz) AS started_at,
        max(occurred_at) FILTER (WHERE occurred_at > '1970-01-01 00:00:00+00'::timestamptz) AS ended_at,
        count(*)::bigint AS event_count,
        count(*) FILTER (WHERE role = 'user')::bigint AS user_event_count,
        count(*) FILTER (WHERE role = 'assistant')::bigint AS assistant_event_count,
        sum(input_tokens)::bigint AS input_tokens,
        sum(output_tokens)::bigint AS output_tokens,
        sum(cache_read_tokens)::bigint AS cache_read_tokens,
        sum(cache_creation_tokens)::bigint AS cache_creation_tokens
    FROM @ai_conversation_events
    GROUP BY source, session_id
"""

# The agent_session adapter's own per-session inputs before the roll-up: its
# GROUP BY scalars and its opening-prompt LATERAL probe.
LEGACY_ADAPTER_SQL = f"""
    SELECT
        s.source, s.session_id, s.entrypoint, s.non_sidechain_count, s.ingest_ts,
        fp.text AS opening_text, fp.seq AS opening_seq, fp.cwd AS opening_cwd,
        fp.is_sidechain AS opening_is_sidechain, fp.entrypoint AS opening_entrypoint,
        fp.git_branch AS opening_git_branch
    FROM (
        SELECT e.source, e.session_id,
               COALESCE(min(NULLIF(e.entrypoint, '')), '') AS entrypoint,
               count(*) FILTER (WHERE e.is_sidechain = 0) AS non_sidechain_count,
               max(e.ingested_at) AS ingest_ts
        FROM @ai_conversation_events e
        GROUP BY e.source, e.session_id
    ) s
    LEFT JOIN LATERAL (
        SELECT e2.text, e2.cwd, e2.seq, e2.is_sidechain, e2.entrypoint, e2.git_branch
        FROM @ai_conversation_events e2
        WHERE e2.source = s.source AND e2.session_id = s.session_id
          AND e2.role = 'user' AND e2.text != ''
          AND NOT {agent_environment_preamble_sql('e2')}
        ORDER BY e2.seq LIMIT 1
    ) fp ON TRUE
"""

MART_COLUMNS = (
    "source", "session_id", "account", "device", "title", "cwd", "git_branch", "git_commit",
    "repo_url", "model", "cli_version", "entrypoint", "first_prompt", "started_at", "ended_at",
    "event_count", "user_event_count", "assistant_event_count", "input_tokens", "output_tokens",
    "cache_read_tokens", "cache_creation_tokens",
)


@provisions_template
def _provision(wh: PostgresWarehouse) -> None:
    wh.ensure_agent_sessions_tables()


def _event(source: str, session: str, seq: int, **overrides) -> dict:
    when = overrides.pop("occurred_at", T0 + timedelta(minutes=seq))
    row = _default_row(
        AGENT_SESSION_EVENT_COLUMNS,
        source=source,
        session_id=session,
        event_uuid=f"{session}-{seq}",
        account="z@example.test",
        device="",
        seq=seq,
        occurred_at=when,
        role="assistant",
        event_type="assistant",
        subtype="message",
        raw_json="{}",
        ingested_at=T0 + timedelta(hours=1),
    )
    row.update(overrides)
    return row


def _batches(source: str, session: str) -> list[list[dict]]:
    """One session's lines, the way an uploader ships them: three batches,
    the third rewriting a line the first stored (same event_uuid)."""
    first_ingest = T0 + timedelta(hours=1)
    batch_1 = [
        _event(source, session, 0, role="meta", event_type="session_meta", cwd="/work/repo",
               entrypoint="sdk-cli", cli_version="1.0", repo_url="https://example.test/repo",
               git_branch="main", git_commit="aaa", device="laptop", ingested_at=first_ingest),
        _event(source, session, 1, role="user", event_type="user",
               text="<environment_context>harness preamble</environment_context>",
               ingested_at=first_ingest),
        _event(source, session, 2, role="user", event_type="user", text=f"fix the {source} importer",
               cwd="/work/repo/sub", git_branch="topic", ingested_at=first_ingest,
               raw_json='{"isMeta": false, "message": {"content": "long"}}'),
        _event(source, session, 3, model="model-a", input_tokens=10, output_tokens=20,
               cache_read_tokens=3, cache_creation_tokens=4, ingested_at=first_ingest),
    ]
    second_ingest = T0 + timedelta(hours=2)
    batch_2 = [
        _event(source, session, 4, role="user", event_type="user", text="and add a test",
               is_sidechain=1, entrypoint="cli", ingested_at=second_ingest),
        _event(source, session, 5, model="model-b", input_tokens=1, output_tokens=2,
               session_title=f"{source} importer", git_branch="topic-2", git_commit="bbb",
               cli_version="1.1", ingested_at=second_ingest),
        _event(source, session, 6, role="tool", event_type="tool_result", tool_name="Bash",
               tool_result_json='{"output": "ok"}', occurred_at=EPOCH, ingested_at=second_ingest),
    ]
    third_ingest = T0 + timedelta(hours=3)
    batch_3 = [
        # A re-sent line with new content (the Codex renormalizer's shape).
        _event(source, session, 3, model="model-a", input_tokens=100, output_tokens=200,
               cache_read_tokens=3, cache_creation_tokens=4, text="rewritten", ingested_at=third_ingest),
    ]
    return [batch_1, batch_2, batch_3]


def _mart(warehouse) -> dict[tuple[str, str], dict]:
    rows = warehouse._query_dicts(f"SELECT {', '.join(MART_COLUMNS)} FROM @clean_agent_sessions")
    return {(row["source"], row["session_id"]): row for row in rows}


def _legacy_mart(warehouse) -> dict[tuple[str, str], dict]:
    rows = warehouse._query_dicts(LEGACY_MART_SQL)
    return {(row["source"], row["session_id"]): row for row in rows}


def _rollups(warehouse) -> dict[tuple[str, str], dict]:
    rows = warehouse._query_dicts("SELECT * FROM @ai_conversation_session_rollups")
    return {(row["source"], row["session_id"]): row for row in rows}


def _assert_matches_legacy(warehouse) -> None:
    assert _mart(warehouse) == _legacy_mart(warehouse)
    rollups = _rollups(warehouse)
    legacy = {(r["source"], r["session_id"]): r for r in warehouse._query_dicts(LEGACY_ADAPTER_SQL)}
    assert set(rollups) == set(legacy)
    for key, want in legacy.items():
        got = rollups[key]
        assert got["min_entrypoint"] == want["entrypoint"], key
        assert got["non_sidechain_event_count"] == want["non_sidechain_count"], key
        assert got["last_ingested_at"] == want["ingest_ts"], key
        assert got["opening_prompt_text"] == (want["opening_text"] or ""), key
        assert got["opening_prompt_seq"] == (want["opening_seq"] or 0), key
        assert got["opening_prompt_cwd"] == (want["opening_cwd"] or ""), key
        assert got["opening_prompt_is_sidechain"] == (want["opening_is_sidechain"] or 0), key
        assert got["opening_prompt_entrypoint"] == (want["opening_entrypoint"] or ""), key
        assert got["opening_prompt_git_branch"] == (want["opening_git_branch"] or ""), key
        assert got["rollup_version"] == AI_CONVERSATION_SESSION_ROLLUP_VERSION


def test_every_source_converges_on_the_live_aggregate_across_batches(warehouse):
    _provision(warehouse)
    batches = {source: _batches(source, f"s-{source}") for source in SOURCES}
    for index in range(3):
        warehouse.insert_agent_session_events(
            [row for source in SOURCES for row in batches[source][index]]
        )
        _assert_matches_legacy(warehouse)

    mart = _mart(warehouse)
    assert len(mart) == len(SOURCES)
    codex = mart[("codex", "s-codex")]
    # Counts and token sums cover every batch, with the rewritten line
    # counted once at its new value.
    assert codex["event_count"] == 7
    assert codex["user_event_count"] == 3
    assert codex["input_tokens"] == 101 and codex["output_tokens"] == 202
    # First-by-seq and last-by-seq headers converge across batches.
    assert codex["title"] == "codex importer"
    assert codex["model"] == "model-b" and codex["git_branch"] == "topic-2"
    assert codex["entrypoint"] == "sdk-cli"
    assert codex["first_prompt"].startswith("<environment_context>")
    assert codex["started_at"] == T0 and codex["ended_at"] == T0 + timedelta(minutes=5)
    rollup = _rollups(warehouse)[("codex", "s-codex")]
    # The adapter's inputs: the opening prompt skips the harness preamble,
    # the entrypoint is the smallest one, and the raw_json keeps only flags.
    assert rollup["opening_prompt_text"] == "fix the codex importer"
    assert rollup["opening_prompt_seq"] == 2
    assert rollup["min_entrypoint"] == "cli"
    assert rollup["non_sidechain_event_count"] == 6
    assert rollup["opening_prompt_raw_json"] == '{"isMeta": false}'
    assert rollup["last_ingested_at"] == T0 + timedelta(hours=3)


def test_a_session_with_no_header_fields_reads_null_in_the_mart(warehouse):
    _provision(warehouse)
    warehouse.insert_agent_session_events(
        [_event("muse", "bare", 0, role="system", occurred_at=EPOCH, account="")]
    )
    _assert_matches_legacy(warehouse)
    row = _mart(warehouse)[("muse", "bare")]
    for column in ("title", "cwd", "git_branch", "model", "first_prompt", "started_at", "ended_at"):
        assert row[column] is None, column
    assert row["account"] == "" and row["event_count"] == 1


def test_updates_deletes_and_truncates_recompute_the_touched_sessions(warehouse):
    _provision(warehouse)
    warehouse.insert_agent_session_events(
        [row for batch in _batches("claude_code", "a") for row in batch]
        + [row for batch in _batches("claude_code", "b") for row in batch]
        + [row for batch in _batches("pi", "p") for row in batch]
    )
    # A scrub rewrites a prompt in place.
    warehouse._command(
        "UPDATE @claude_code_events SET text = 'fix the [redacted] importer' "
        "WHERE session_id = 'a' AND seq = 2"
    )
    _assert_matches_legacy(warehouse)
    assert _rollups(warehouse)[("claude_code", "a")]["opening_prompt_text"] == "fix the [redacted] importer"

    # An update that moves no roll-up input leaves the row alone.
    before = _rollups(warehouse)[("claude_code", "b")]["refreshed_at"]
    warehouse._command(
        "UPDATE @claude_code_events SET tool_result_json = '{\"output\": \"[redacted]\"}' "
        "WHERE session_id = 'b' AND seq = 6"
    )
    assert _rollups(warehouse)[("claude_code", "b")]["refreshed_at"] == before

    # Deleting some of a session's lines recounts it; deleting all drops it.
    warehouse._command("DELETE FROM @claude_code_events WHERE session_id = 'a' AND seq >= 4")
    _assert_matches_legacy(warehouse)
    assert _rollups(warehouse)[("claude_code", "a")]["event_count"] == 4
    warehouse._command("DELETE FROM @claude_code_events WHERE session_id = 'a'")
    _assert_matches_legacy(warehouse)
    assert ("claude_code", "a") not in _rollups(warehouse)

    # Moving a line to another session recomputes both.
    warehouse._command("UPDATE @claude_code_events SET session_id = 'c' WHERE session_id = 'b' AND seq = 5")
    _assert_matches_legacy(warehouse)

    warehouse._command("TRUNCATE @claude_code_events")
    assert set(_rollups(warehouse)) == {("pi", "p")}
    _assert_matches_legacy(warehouse)


def test_ensure_builds_an_existing_database_once_and_rebuilds_a_stale_version(warehouse):
    _provision(warehouse)
    for source in SOURCES:
        for batch in _batches(source, f"s-{source}"):
            warehouse.insert_agent_session_events(batch)
    expected = _rollups(warehouse)

    # A database whose events predate the triggers: the table is empty and
    # no build has been recorded.
    for table in _AI_CONVERSATION_EVENT_TABLES:
        warehouse._command(f"ALTER TABLE @{table} DISABLE TRIGGER USER")
    warehouse._command("DELETE FROM @ai_conversation_session_rollups")
    warehouse._command("DELETE FROM @ai_conversation_session_rollup_state")
    warehouse.insert_agent_session_events([_event("argon", "late", 0, role="user", text="hi")])
    for table in _AI_CONVERSATION_EVENT_TABLES:
        warehouse._command(f"ALTER TABLE @{table} ENABLE TRIGGER USER")
    assert _rollups(warehouse) == {}

    warehouse.ensure_agent_sessions_tables()
    rebuilt = _rollups(warehouse)
    assert set(rebuilt) == set(expected) | {("argon", "late")}
    strip = ("refreshed_at",)
    for key, row in expected.items():
        assert {k: v for k, v in rebuilt[key].items() if k not in strip} == {
            k: v for k, v in row.items() if k not in strip
        }
    _assert_matches_legacy(warehouse)

    # Idempotent: a second ensure (and the timeline's) rebuilds nothing.
    warehouse.ensure_agent_sessions_tables()
    warehouse.ensure_timeline_tables()
    assert _rollups(warehouse) == rebuilt

    assert warehouse._query(
        "SELECT built_version, built_sessions FROM @ai_conversation_session_rollup_state"
    ) == [(AI_CONVERSATION_SESSION_ROLLUP_VERSION, len(rebuilt))]

    # A build recorded by an older definition is redone.
    warehouse._command("UPDATE @ai_conversation_session_rollups SET event_count = 999")
    warehouse._command("UPDATE @ai_conversation_session_rollup_state SET built_version = 0")
    warehouse.ensure_timeline_tables()
    assert {k: v["event_count"] for k, v in _rollups(warehouse).items()} == {
        k: v["event_count"] for k, v in rebuilt.items()
    }
    _assert_matches_legacy(warehouse)


def test_a_write_before_the_first_build_does_not_stand_in_for_it(warehouse):
    """Deploy order: the triggers exist before the first build runs, so an
    ingest in between leaves a current-version row. The build must still run
    and cover every older session, not see a non-empty table and stop."""
    _provision(warehouse)
    for table in _AI_CONVERSATION_EVENT_TABLES:
        warehouse._command(f"ALTER TABLE @{table} DISABLE TRIGGER USER")
    warehouse.insert_agent_session_events(
        [_event("codex", f"old-{index}", 0, role="user", text=f"old {index}") for index in range(50)]
    )
    warehouse._command("DELETE FROM @ai_conversation_session_rollups")
    warehouse._command("DELETE FROM @ai_conversation_session_rollup_state")
    for table in _AI_CONVERSATION_EVENT_TABLES:
        warehouse._command(f"ALTER TABLE @{table} ENABLE TRIGGER USER")
    # The write that lands between trigger creation and the first build.
    warehouse.insert_agent_session_events([_event("claude_code", "new", 0, role="user", text="new")])
    assert len(_rollups(warehouse)) == 1

    warehouse.ensure_agent_sessions_tables()
    warehouse.ensure_timeline_tables()
    assert len(_rollups(warehouse)) == 51
    assert len(_mart(warehouse)) == 51
    _assert_matches_legacy(warehouse)


def test_ensure_restores_one_tables_missing_triggers(warehouse):
    """All nine tables are physically `events`; one table's triggers must
    not count for another's (a first ensure that stopped partway)."""
    _provision(warehouse)
    for kind in ("insert", "update", "delete", "truncate"):
        warehouse._command(f"DROP TRIGGER ai_conversation_session_rollup_{kind} ON @codex_events")

    def codex_triggers() -> int:
        return warehouse._query(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid = %s::regclass"
            " AND tgname LIKE 'ai_conversation_session_rollup_%%'",
            (warehouse.sql_relation("codex_events"),),
        )[0][0]

    assert codex_triggers() == 0
    warehouse.ensure_agent_sessions_tables()
    assert codex_triggers() == 4
    warehouse.insert_agent_session_events([_event("codex", "after", 0, role="user", text="hi")])
    assert ("codex", "after") in _rollups(warehouse)


def test_triggers_exist_on_every_event_table_and_ensure_does_not_duplicate_them(warehouse):
    _provision(warehouse)
    warehouse.ensure_agent_sessions_tables()
    rows = warehouse._query(
        """
        SELECT t.tgrelid, count(*)
        FROM pg_trigger t
        WHERE t.tgrelid = ANY(%s::regclass[]) AND t.tgname LIKE 'ai_conversation_session_rollup_%%'
        GROUP BY t.tgrelid
        """,
        ([warehouse.sql_relation(table) for table in _AI_CONVERSATION_EVENT_TABLES],),
    )
    assert len(rows) == len(_AI_CONVERSATION_EVENT_TABLES)
    assert {count for _, count in rows} == {4}

    # A repeat ensure (the timeline runs one every five minutes) leaves the
    # function's catalog row alone rather than replacing it each time.
    def function_xmin():
        return warehouse._query(
            "SELECT xmin::text FROM pg_proc WHERE oid = to_regprocedure(%s)",
            (warehouse.sql_relation("ai_conversation_session_rollup_refresh") + "()",),
        )

    before = function_xmin()
    assert before
    warehouse.ensure_timeline_tables()
    warehouse.ensure_agent_sessions_tables()
    assert function_xmin() == before


def test_concurrent_writers_of_one_session_both_land(warehouse):
    """The second writer waits for the first and recomputes from a snapshot
    that includes the first's commit, so neither batch is lost."""
    _provision(warehouse)
    warehouse.insert_agent_session_events([_event("codex", "shared", 0, role="user", text="start")])
    table = warehouse.sql_relation("codex_events")
    columns = ("source", "session_id", "event_uuid", "seq", "occurred_at", "role", "ingested_at")

    def insert(conn, seq: int) -> None:
        with conn.cursor() as cursor:
            cursor.execute(
                f"INSERT INTO {table} ({', '.join(columns)}) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                ("codex", "shared", f"shared-{seq}", seq, T0, "assistant", T0 + timedelta(hours=seq)),
            )

    first = psycopg2.connect(_postgres_url())
    second = psycopg2.connect(_postgres_url())
    second.autocommit = True
    try:
        insert(first, 1)  # holds the session's lock until it commits
        done = threading.Event()
        failure: list[BaseException] = []

        def run() -> None:
            try:
                insert(second, 2)
            except BaseException as exc:  # pragma: no cover - surfaced below
                failure.append(exc)
            finally:
                done.set()

        worker = threading.Thread(target=run)
        worker.start()
        assert waits_for_a_lock(worker), "the second writer did not wait for the first"
        first.commit()
        assert done.wait(30)
        worker.join()
        assert not failure, failure
    finally:
        first.close()
        second.close()
    row = _rollups(warehouse)[("codex", "shared")]
    assert row["event_count"] == 3
    assert row["last_ingested_at"] == T0 + timedelta(hours=2)
    _assert_matches_legacy(warehouse)


def test_mart_health_still_judges_every_agent_source():
    assert MART_VIEW_TRIGGER_INPUTS["ai_conversation_session_rollups"] == _AI_CONVERSATION_EVENT_TABLES


# --- the agent_session timeline adapter -----------------------------------


def _sync(warehouse) -> None:
    engine = TimelineSyncEngine(
        source_url=_postgres_url(),
        source_schema=warehouse._schema,
        dest_schema=warehouse._schema,
        adapters=(adapter_by_name("agent_session"),),
    )
    try:
        engine.run()
    finally:
        engine.close()


def _session_rows(warehouse) -> dict[str, dict]:
    rows = warehouse._query_dicts(
        "SELECT event_id, occurred_at, title, snippet, context, metadata, priority::text AS priority"
        " FROM @timeline_events WHERE adapter = 'agent_session'"
    )
    return {row["event_id"]: row for row in rows}


def test_adapter_pages_the_roll_up_and_follows_later_batches(warehouse):
    _provision(warehouse)
    for source in SOURCES:
        warehouse.insert_agent_session_events(_batches(source, f"s-{source}")[0])
    _sync(warehouse)
    rows = _session_rows(warehouse)
    assert set(rows) == {f"{source}|s-{source}" for source in SOURCES}
    codex = rows["codex|s-codex"]
    assert codex["title"] == "fix the codex importer"
    assert codex["context"] == "/work/repo"
    assert codex["metadata"]["events"] == 4 and codex["metadata"]["model"] == "model-a"
    assert codex["priority"] == "self"
    assert rows["chatgpt|s-chatgpt"]["priority"] == "self"

    # Later batches reach the timeline row through the incremental watermark.
    for source in SOURCES:
        warehouse.insert_agent_session_events(_batches(source, f"s-{source}")[1])
    _sync(warehouse)
    codex = _session_rows(warehouse)["codex|s-codex"]
    assert codex["title"] == "codex importer"
    assert codex["metadata"]["events"] == 7 and codex["metadata"]["model"] == "model-b"
    assert codex["metadata"]["git_branch"] == "topic-2"
    assert codex["metadata"]["entrypoint"] == "cli"


def test_adapter_priority_reads_the_stored_opening_prompt(warehouse):
    _provision(warehouse)
    warehouse.insert_agent_session_events(
        [
            # Zach's own session.
            _event("claude_code", "mine", 0, role="user", text="what is on my calendar"),
            _event("claude_code", "mine", 1, text="here it is"),
            # A worker another agent briefed: background, by its opening.
            _event("claude_code", "worker", 0, role="user",
                   text='hello <paseo-message kind="agent-message" id="1"/>'),
            # A harness-only session (no prompt Zach typed): background.
            _event("codex", "harness", 0, role="user",
                   text="<environment_context>only the preamble</environment_context>"),
            # isMeta flags on the opening row are read from the stored flags.
            _event("claude_code", "meta", 0, role="user", text="continue the summary",
                   raw_json='{"isMeta": true, "message": {"content": "x"}}'),
            # A provider subagent entrypoint.
            _event("claude_code", "sub", 0, role="user", text="look into the logs", entrypoint="subagent"),
        ]
    )
    _sync(warehouse)
    priorities = {key: row["priority"] for key, row in _session_rows(warehouse).items()}
    assert priorities == {
        "claude_code|mine": "self",
        "claude_code|worker": "background",
        "codex|harness": "background",
        "claude_code|meta": "background",
        "claude_code|sub": "background",
    }


def test_adapter_backfill_pages_every_session_newest_first_without_gaps(warehouse):
    _provision(warehouse)
    rows = []
    for index in range(7):
        source = SOURCES[index % len(SOURCES)]
        rows.append(_event(source, f"p{index}", 0, role="user", text=f"prompt {index}",
                           occurred_at=T0 + timedelta(minutes=index // 2)))
    # A session with no real event time pages at its ingest time.
    rows.append(_event("pi", "undated", 0, role="user", text="no clock", occurred_at=EPOCH,
                       ingested_at=T0 + timedelta(days=1)))
    warehouse.insert_agent_session_events(rows)
    adapter = adapter_by_name("agent_session")
    cursor_ts, cursor_id = datetime(9999, 1, 1, tzinfo=UTC), "~"
    seen: list[tuple[datetime, str]] = []
    with warehouse._connection.cursor() as cursor:
        while True:
            cursor.execute(
                warehouse._expand_relations(adapter.backfill_sql),
                dict(cursor_ts=cursor_ts, cursor_id=cursor_id, limit=2),
            )
            page = cursor.fetchall()
            if not page:
                break
            seen.extend((row[3], row[0]) for row in page)
            cursor_ts, cursor_id = page[-1][3], page[-1][0]
    assert len(seen) == 8 and len(set(seen)) == 8
    assert seen == sorted(seen, reverse=True)
    assert seen[0] == (T0 + timedelta(days=1), "pi|undated")


def test_adapter_incremental_pages_oldest_ingest_first_past_the_watermark(warehouse):
    _provision(warehouse)
    warehouse.insert_agent_session_events(
        [
            _event("codex", f"i{index}", 0, role="user", text=f"prompt {index}",
                   ingested_at=T0 + timedelta(hours=index))
            for index in range(5)
        ]
    )
    adapter = adapter_by_name("agent_session")
    with warehouse._connection.cursor() as cursor:
        cursor.execute(
            warehouse._expand_relations(adapter.incremental_sql),
            dict(watermark_ts=T0 + timedelta(hours=1), watermark_id="codex|i1", limit=10),
        )
        page = cursor.fetchall()
        cursor.execute(warehouse._expand_relations(adapter.max_ingest_sql))
        newest = cursor.fetchone()[0]
    assert [row[0] for row in page] == ["codex|i2", "codex|i3", "codex|i4"]
    assert [row[12] for row in page] == [T0 + timedelta(hours=h) for h in (2, 3, 4)]
    assert newest == T0 + timedelta(hours=4)


def test_adapter_page_no_longer_aggregates_the_event_tables():
    adapter = adapter_by_name("agent_session")
    for sql in (adapter.backfill_sql, adapter.incremental_sql, adapter.refresh_sql):
        page = sql.split("agent_session_page AS MATERIALIZED (", 1)[1].split("\n        )\n", 1)[0]
        assert "@ai_conversation_session_rollups" in page
        assert "@ai_conversation_events" not in page
        assert "GROUP BY" not in page
    assert "@ai_conversation_session_rollups" in adapter.max_ingest_sql

