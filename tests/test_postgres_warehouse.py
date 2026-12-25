from __future__ import annotations

import hashlib
import inspect
import json
import logging
import os
import re
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg2
import pytest
from dotenv import load_dotenv

from tests.conftest import cleanup_test_warehouse, make_test_schema, open_test_warehouse
from tests.local_test_runtime import provisions_template

import personal_data_warehouse.postgres as postgres_module
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.slack_sync import SlackApiCallError, SlackSyncRunner

from personal_data_warehouse.schema import (
    APPLE_MESSAGE_ATTACHMENT_COLUMNS,
    ANDROID_MESSAGE_ATTACHMENT_COLUMNS,
    APPLE_NOTE_ATTACHMENT_COLUMNS,
    APPLE_NOTE_REVISION_COLUMNS,
    WHATSAPP_MEDIA_ITEM_COLUMNS,
    ALICE_VOICE_RECORDING_COLUMNS,
    APPLE_MESSAGE_COLUMNS,
    APPLE_NOTE_COLUMNS,
    CALENDAR_EVENT_COLUMNS,
    CONTACT_CARD_COLUMNS,
    SLACK_ACCOUNT_IDENTITY_COLUMNS,
    SLACK_CONVERSATION_COLUMNS,
    SLACK_CONVERSATION_MEMBER_COLUMNS,
    SLACK_FILE_COLUMNS,
    SLACK_MESSAGE_COLUMNS,
    VOICE_MEMO_ENRICHMENT_COLUMNS,
    VOICE_MEMO_FILE_COLUMNS,
    VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,)
from personal_data_warehouse.relations import relation
from personal_data_warehouse.timeline import TimelineSyncEngine, adapter_by_name
from personal_data_warehouse.postgres import (
    ARRAY_COLUMNS,
    search_vector_hnsw_index_specs,
    ATTENTION_HEAP_WARM_SETTINGS,
    ATTACHMENT_BACKFILL_STATE_COLUMNS,
    ATTACHMENT_COLUMNS,
    FLOAT_COLUMNS,
    INTEGER_COLUMNS,
    INDEX_SCHEMA_REFRESH_LOCK_ID,
    QUERY_ROLE_SETUP_LOCK_ID,
    index_refresh_lock_key,
    query_role_setup_lock_key,
    POSTGRES_INDEXES,
    POSTGRES_TABLES,
    SEARCH_SCHEMA_REFRESH_LOCK_ID,
    SEARCH_TEXT_EXACT_PROBE_CAP,
    SEARCH_TEXT_EXACT_RECENT_ROWS,
    SEARCH_TEXT_LOW_VOLUME_ADAPTERS,
    SEARCH_TEXT_PREVIEW_CHARS,
    SEARCH_TEXT_SOURCE_FLOOR,
    TIMESTAMP_COLUMNS,
    PostgresWarehouse,
    _dedupe_conflict_rows,
    _identifier,
    _normalize_insert_value,
    _upsert_clause,
)


def _postgres_url() -> str:
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    return url


@pytest.fixture()
def warehouse(monkeypatch: pytest.MonkeyPatch):
    # A refresh skips itself while any session in the database holds its lock.
    # Under a configured POSTGRES_DATABASE_URL (as in CI) every xdist worker
    # shares one database, so give each test's warehouse a lock of its own.
    monkeypatch.setattr(postgres_module, "SLACK_ACCOUNT_STATE_REFRESH_LOCK_ID", uuid.uuid4().int >> 66)
    wh = open_test_warehouse(_postgres_url())
    try:
        yield wh
    finally:
        cleanup_test_warehouse(wh)


@provisions_template
def _provision_slack(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_slack_tables()


def _physical_relation(warehouse: PostgresWarehouse, logical_name: str):
    return relation(logical_name).with_namespace(warehouse.schema_namespace)


def _index_names(warehouse: PostgresWarehouse, logical_name: str) -> set[str]:
    rel = _physical_relation(warehouse, logical_name)
    return {
        row[0]
        for row in warehouse._query(
            "SELECT indexname FROM pg_indexes WHERE schemaname = %s AND tablename = %s",
            (rel.schema, rel.name),
        )
    }


def _message_row(*, message_id: str, subject: str, labels: list[str], sync_version: int, is_deleted: int = 0):
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    return {
        "account": "zach@example.test",
        "message_id": message_id,
        "thread_id": "thread-1",
        "history_id": sync_version,
        "internal_date": now,
        "label_ids": labels,
        "is_deleted": is_deleted,
        "snippet": "snippet",
        "subject": subject,
        "from_address": "sender@example.test",
        "to_addresses": ["zach@example.test"],
        "cc_addresses": [],
        "bcc_addresses": [],
        "delivered_to": "zach@example.test",
        "rfc822_message_id": f"<{message_id}@example.test>",
        "date_header": "Tue, 19 May 2026 12:00:00 +0000",
        "size_estimate": 123,
        "body_text": "body text",
        "body_html": "",
        "body_markdown": "body markdown",
        "body_markdown_full": "body markdown full",
        "body_markdown_clean": "body markdown clean",
        "payload_json": '{"id":"%s"}' % message_id,
        "synced_at": now,
        "sync_version": sync_version,
    }


def test_search_view_refresh_builds_indexes_before_taking_its_lock_and_never_blocks(monkeypatch) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    warehouse._schema = "public"
    steps: list[tuple[str, tuple | None]] = []

    monkeypatch.setattr(warehouse, "_relation_exists", lambda _table: True)
    monkeypatch.setattr(warehouse, "_ensure_indexes", lambda tables: steps.append(("indexes", tuple(tables))))
    monkeypatch.setattr(
        warehouse,
        "_query",
        lambda sql, params=None: steps.append((sql, params)) or [(True,)],
    )
    monkeypatch.setattr(warehouse, "_command", lambda sql, params=None: steps.append((sql, params)))
    monkeypatch.setattr(
        warehouse, "_ensure_search_views_if_possible_locked", lambda: steps.append(("locked", None))
    )
    monkeypatch.setattr(
        warehouse,
        "_drop_indexes_retired_by_search_functions",
        lambda: steps.append(("retire", None)),
    )

    warehouse._ensure_search_views_if_possible()

    # The index pass (which may run CREATE INDEX CONCURRENTLY) comes first,
    # outside the lock; the lock is only ever tried, never waited on inside
    # a blocking pg_advisory_lock statement. Retiring the indexes an older
    # search_text() named comes after the function refresh and inside the
    # lock, so no function refresh can reinstall a reference between the
    # check and the drop. DROP INDEX CONCURRENTLY waits only for sessions
    # holding a lock on the table, never for old snapshots, so the lock's
    # pollers (which hold neither) cannot deadlock it.
    assert steps == [
        ("indexes", ("timeline_events",)),
        ("SELECT pg_try_advisory_lock(%s)", (SEARCH_SCHEMA_REFRESH_LOCK_ID,)),
        ("locked", None),
        ("retire", None),
        ("SELECT pg_advisory_unlock(%s)", (SEARCH_SCHEMA_REFRESH_LOCK_ID,)),
    ]


def test_search_view_refresh_skips_without_lock_when_the_timeline_is_absent(monkeypatch) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    warehouse._schema = "public"
    monkeypatch.setattr(warehouse, "_relation_exists", lambda _table: False)
    monkeypatch.setattr(warehouse, "_query", lambda sql, params=None: pytest.fail(sql))
    monkeypatch.setattr(warehouse, "_command", lambda sql, params=None: pytest.fail(sql))
    monkeypatch.setattr(warehouse, "_ensure_indexes", lambda tables: pytest.fail("no timeline, no index pass"))

    warehouse._ensure_search_views_if_possible()


def _second_connection(warehouse: PostgresWarehouse) -> PostgresWarehouse:
    return PostgresWarehouse(warehouse._database_url, schema=warehouse._schema, initialize=False)


def _advisory_lock_waiters(observer: PostgresWarehouse, pids: list[int]) -> list[int]:
    rows = observer._query(
        "SELECT pid FROM pg_stat_activity WHERE pid = ANY(%s) "
        "AND wait_event_type = 'Lock' AND wait_event = 'advisory'",
        (pids,),
    )
    return [int(row[0]) for row in rows]


def test_ensure_call_during_a_concurrent_index_build_under_the_search_lock_does_not_deadlock(
    warehouse: PostgresWarehouse,
) -> None:
    # The 2026-11-27 deploy: one session held the search-schema lock while it
    # ran CREATE INDEX CONCURRENTLY; every other ensure_* call queued inside a
    # blocking pg_advisory_lock statement, and that statement's snapshot is
    # one the concurrent build must outlast. Postgres killed the build as a
    # deadlock four times in 15 minutes while the queue filled max_connections.
    # Whatever a holder does, a waiter must not be such a snapshot.
    import threading

    warehouse.ensure_timeline_tables()
    schema = _physical_relation(warehouse, "timeline_events").schema
    probe = f"{_identifier(schema)}.cic_probe"
    holder = _second_connection(warehouse)
    waiter = _second_connection(warehouse)
    try:
        holder._raw_command(f"CREATE TABLE {probe} AS SELECT g AS n FROM generate_series(1, 2000) AS g")
        waiter_pid = int(waiter._query("SELECT pg_backend_pid()")[0][0])
        holder._raw_command("SELECT pg_advisory_lock(%s)", (SEARCH_SCHEMA_REFRESH_LOCK_ID,))
        waiter_errors: list[BaseException] = []

        def refresh() -> None:
            try:
                waiter._ensure_search_views_if_possible()
            except BaseException as exc:  # noqa: BLE001 - reported by the assertion below
                waiter_errors.append(exc)

        thread = threading.Thread(target=refresh, daemon=True)
        thread.start()
        # Let the waiter reach the lock (its own index pass comes first).
        settle = time.monotonic() + 3
        while time.monotonic() < settle and not _advisory_lock_waiters(warehouse, [waiter_pid]):
            time.sleep(0.05)
        time.sleep(0.5)

        build_error: BaseException | None = None
        try:
            holder._raw_command(f"CREATE INDEX CONCURRENTLY cic_probe_idx ON {probe} (n)")
        except psycopg2.Error as exc:
            build_error = exc
        finally:
            holder._raw_command("SELECT pg_advisory_unlock(%s)", (SEARCH_SCHEMA_REFRESH_LOCK_ID,))
        thread.join(timeout=120)

        assert build_error is None, f"the concurrent index build failed: {build_error}"
        assert not thread.is_alive()
        assert waiter_errors == []
        valid = warehouse._query(
            "SELECT i.indisvalid AND i.indisready FROM pg_index AS i "
            "WHERE i.indexrelid = to_regclass(%s)",
            (f"{schema}.cic_probe_idx",),
        )
        assert valid == [(True,)]
    finally:
        holder.close()
        waiter.close()


def test_search_view_refresh_runs_its_index_pass_without_holding_the_search_lock(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    warehouse.ensure_timeline_tables()
    fresh = _second_connection(warehouse)
    try:
        held_during_index_pass: list[bool] = []
        index_pass = fresh._ensure_indexes

        def spy(tables):
            rows = fresh._query(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted "
                "AND pid = pg_backend_pid() AND classid = %s AND objid = %s AND objsubid = 1",
                (SEARCH_SCHEMA_REFRESH_LOCK_ID >> 32, SEARCH_SCHEMA_REFRESH_LOCK_ID & 0xFFFFFFFF),
            )
            held_during_index_pass.append(int(rows[0][0]) > 0)
            return index_pass(tables)

        monkeypatch.setattr(fresh, "_ensure_indexes", spy)

        fresh._ensure_search_views_if_possible()

        assert held_during_index_pass and not any(held_during_index_pass)
    finally:
        fresh.close()


def test_search_view_refresh_waiters_give_up_promptly_instead_of_piling_up(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # A long holder (an index build, a cold prewarm) must not collect every
    # ensure_* caller's connection behind it: on 2026-11-27 the queue reached
    # max_connections=60 and searches were refused. Waiters poll without a
    # snapshot and skip after a deadline; the holder is doing the same work.
    import threading

    warehouse.ensure_timeline_tables()
    monkeypatch.setattr(PostgresWarehouse, "_SEARCH_SCHEMA_LOCK_WAIT_SECONDS", 1.0)
    holder = _second_connection(warehouse)
    waiters = [_second_connection(warehouse) for _ in range(4)]
    try:
        pids = [int(w._query("SELECT pg_backend_pid()")[0][0]) for w in waiters]
        holder._raw_command("SELECT pg_advisory_lock(%s)", (SEARCH_SCHEMA_REFRESH_LOCK_ID,))
        errors: list[BaseException] = []

        def refresh(target: PostgresWarehouse) -> None:
            try:
                target._ensure_search_views_if_possible()
            except BaseException as exc:  # noqa: BLE001 - reported by the assertion below
                errors.append(exc)

        caplog.set_level(logging.WARNING, logger="personal_data_warehouse.postgres")
        started = time.monotonic()
        threads = [threading.Thread(target=refresh, args=(w,), daemon=True) for w in waiters]
        for thread in threads:
            thread.start()
        blocked_samples = 0
        while any(thread.is_alive() for thread in threads) and time.monotonic() - started < 15:
            blocked_samples += len(_advisory_lock_waiters(warehouse, pids))
            time.sleep(0.05)
        elapsed = time.monotonic() - started
        alive = [thread for thread in threads if thread.is_alive()]
        holder._raw_command("SELECT pg_advisory_unlock(%s)", (SEARCH_SCHEMA_REFRESH_LOCK_ID,))
        for thread in threads:
            thread.join(timeout=120)

        assert not alive, "waiters were still queued behind the holder after 15 s"
        assert elapsed < 10
        assert blocked_samples == 0, "a waiter blocked inside pg_advisory_lock"
        assert errors == []
        assert sum("search schema refresh" in record.getMessage() for record in caplog.records) == len(waiters)
    finally:
        holder.close()
        for w in waiters:
            w.close()


def test_index_pass_drops_a_leftover_invalid_bm25_index_and_rebuilds_it(warehouse: PostgresWarehouse) -> None:
    # An interrupted CREATE INDEX CONCURRENTLY leaves the name taken by an
    # invalid index (production after the 2026-11-27 deploy: the agent-work
    # index not ready, its low-volume partner ready but not valid). The next
    # index pass must drop and rebuild both rather than skip on "exists".
    warehouse.ensure_timeline_tables()
    schema = _physical_relation(warehouse, "timeline_events").schema
    names = (
        "timeline_events_search_text_bm25_agent_work_shard0_idx",
        "timeline_events_search_text_bm25_agent_work_lowvol_idx",
    )

    def state(name: str):
        return warehouse._query(
            "SELECT i.indexrelid::bigint, i.indisvalid, i.indisready FROM pg_index AS i "
            "WHERE i.indexrelid = to_regclass(%s)",
            (f"{schema}.{name}",),
        )

    if not all(state(name) for name in names):
        pytest.skip("this Postgres has no pg_textsearch, so the BM25 indexes are absent")
    before = {name: state(name)[0][0] for name in names}
    warehouse._raw_command(
        "UPDATE pg_index SET indisvalid = false, indisready = false WHERE indexrelid = to_regclass(%s)",
        (f"{schema}.{names[0]}",),
    )
    warehouse._raw_command(
        "UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass(%s)",
        (f"{schema}.{names[1]}",),
    )

    deploy = _second_connection(warehouse)
    try:
        deploy.ensure_timeline_tables()
    finally:
        deploy.close()

    for name in names:
        rebuilt = state(name)
        assert rebuilt and rebuilt[0][1:] == (True, True), name
        assert rebuilt[0][0] != before[name], f"{name} was not rebuilt"


def test_index_refresh_takes_nonblocking_advisory_lock(monkeypatch) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    warehouse._schema = "public"
    warehouse._ensured_index_names = set()
    commands: list[tuple[str, tuple | None]] = []

    monkeypatch.setattr(warehouse, "_command", lambda sql, params=None: commands.append((sql, params)))
    monkeypatch.setattr(
        warehouse,
        "_query",
        lambda sql, params=None: commands.append((sql, params)) or [(True,)],
    )
    monkeypatch.setattr(warehouse, "_ensure_indexes_locked", lambda tables: commands.append(("locked", tuple(tables))))

    warehouse._ensure_indexes(["slack_messages"])

    assert commands == [
        ("SELECT pg_try_advisory_lock(%s)", (INDEX_SCHEMA_REFRESH_LOCK_ID,)),
        ("locked", ("slack_messages",)),
        ("SELECT pg_advisory_unlock(%s)", (INDEX_SCHEMA_REFRESH_LOCK_ID,)),
    ]


def test_index_refresh_lock_is_keyed_per_namespace_and_unchanged_for_production() -> None:
    # Production is the one `public` namespace and keeps the historical key.
    # Each pdw_test_* namespace gets its own, so parallel test workers building
    # separate schemas no longer contend for one cluster-wide try-lock and
    # silently skip their own index pass (the 2026-09-20 xdist failures).
    assert index_refresh_lock_key("public") == INDEX_SCHEMA_REFRESH_LOCK_ID
    a = index_refresh_lock_key("pdw_test_20260920_a")
    b = index_refresh_lock_key("pdw_test_20260920_b")
    assert a != b != INDEX_SCHEMA_REFRESH_LOCK_ID and a != INDEX_SCHEMA_REFRESH_LOCK_ID
    assert index_refresh_lock_key("pdw_test_20260920_a") == a
    assert all(-(2**63) <= key < 2**63 for key in (a, b))


def test_query_role_setup_lock_is_keyed_per_namespace_and_unchanged_for_production() -> None:
    # The privilege sweep only rewrites its own namespace's schemas, so one
    # cluster-wide lock serialized every parallel test worker's setup behind
    # the others' sweeps: 80% of sampled backends waited on it (2026-10-24).
    assert query_role_setup_lock_key("public") == QUERY_ROLE_SETUP_LOCK_ID
    a = query_role_setup_lock_key("pdw_test_20261024_a")
    b = query_role_setup_lock_key("pdw_test_20261024_b")
    assert a != b and QUERY_ROLE_SETUP_LOCK_ID not in (a, b)
    assert query_role_setup_lock_key("pdw_test_20261024_a") == a
    assert all(-(2**63) <= key < 2**63 for key in (a, b))


def test_an_index_pass_reads_index_state_once_not_twice_per_index(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Asking the catalog "does it exist?" and "is it invalid?" per index was
    # two round trips each: ~80k statements and ~42 s of a full test run.
    state_reads: list[str] = []
    passes: list[int] = []
    query = warehouse._query
    each_index = warehouse._ensure_each_index

    def counting_query(sql, params=None):
        if "indisvalid" in sql:
            state_reads.append(sql)
        return query(sql, params)

    def counting_pass(table_names):
        passes.append(1)
        return each_index(table_names)

    monkeypatch.setattr(warehouse, "_query", counting_query)
    monkeypatch.setattr(warehouse, "_ensure_each_index", counting_pass)

    warehouse.ensure_slack_tables()

    slack_indexes = [index for index in POSTGRES_INDEXES if index.table.startswith("slack_")]
    assert len(slack_indexes) > 10
    assert passes
    assert len(state_reads) <= len(passes)
    assert {"slack_messages_thread_replies_live_idx"} <= set(_index_names(warehouse, "slack_messages"))


def test_index_refresh_skips_when_another_builder_holds_the_lock(monkeypatch) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    warehouse._schema = "pdw_test_x"
    commands: list[tuple[str, tuple | None]] = []

    monkeypatch.setattr(warehouse, "_query", lambda sql, params=None: [(False,)])
    monkeypatch.setattr(warehouse, "_command", lambda sql, params=None: commands.append((sql, params)))
    monkeypatch.setattr(
        warehouse,
        "_ensure_indexes_locked",
        lambda _tables: pytest.fail("a contending index builder must not queue"),
    )

    warehouse._ensure_indexes(["slack_messages"])

    assert commands == []


def test_index_refresh_releases_advisory_lock_on_error(monkeypatch) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    warehouse._schema = "public"
    commands: list[tuple[str, tuple | None]] = []

    monkeypatch.setattr(warehouse, "_query", lambda sql, params=None: [(True,)])
    monkeypatch.setattr(warehouse, "_command", lambda sql, params=None: commands.append((sql, params)))
    monkeypatch.setattr(
        warehouse,
        "_ensure_indexes_locked",
        lambda _tables: (_ for _ in ()).throw(RuntimeError("ddl failed")),
    )

    with pytest.raises(RuntimeError, match="ddl failed"):
        warehouse._ensure_indexes(["slack_messages"])

    assert commands[-1] == (
        "SELECT pg_advisory_unlock(%s)",
        (INDEX_SCHEMA_REFRESH_LOCK_ID,),
    )


def test_search_view_refresh_releases_advisory_lock_on_error(monkeypatch) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    commands: list[tuple[str, tuple | None]] = []

    def locked():
        raise RuntimeError("ddl failed")

    monkeypatch.setattr(warehouse, "_command", lambda sql, params=None: commands.append((sql, params)))
    monkeypatch.setattr(warehouse, "_query", lambda sql, params=None: [(True,)])
    monkeypatch.setattr(warehouse, "_relation_exists", lambda _table: True)
    monkeypatch.setattr(warehouse, "_ensure_indexes", lambda tables: None)
    monkeypatch.setattr(warehouse, "_ensure_search_views_if_possible_locked", locked)

    with pytest.raises(RuntimeError, match="ddl failed"):
        warehouse._ensure_search_views_if_possible()

    assert commands[-1] == ("SELECT pg_advisory_unlock(%s)", (SEARCH_SCHEMA_REFRESH_LOCK_ID,))


def test_slack_fingerprint_candidates_read_the_conformed_attachment_mart() -> None:
    warehouse = object.__new__(PostgresWarehouse)
    calls: list[tuple[str, tuple]] = []
    warehouse._query_dicts = lambda sql, params=(): calls.append((sql, params)) or []

    warehouse.slack_file_fingerprint_candidates(
        limit=5, now=datetime(2026, 9, 1, tzinfo=UTC)
    )

    sql, _ = calls[0]
    assert "FROM @marts_files_attachments" in sql
    assert "FROM @slack_files" not in sql


def test_search_residency_reads_pg_buffercache_once_for_indexes_and_heap() -> None:
    """One snapshot of shared_buffers answers both residency gauges.

    pg_buffercache materialises a header for every buffer, seconds of work on
    a large pool, and the heap gauge used to pay for a second full pass every
    five minutes. The view must be
    read once, grouped once, and never DISTINCTed: a buffer header is already
    unique per (relfilenode, fork, block).
    """
    warehouse = object.__new__(PostgresWarehouse)
    warehouse._schema = "test"
    calls: list[tuple[str, tuple | None]] = []

    def query(sql, params=None):
        calls.append((sql, params))
        if "FROM pg_extension" in sql:
            return [("public",)]
        return [(5, 10_000, 2_500, 8_000, 800)]

    warehouse._query = query
    measured = warehouse.measure_search_residency()

    assert measured == {
        "indexes": {
            "target_count": 5,
            "total_bytes": 10_000,
            "resident_bytes": 2_500,
            "resident_fraction": 0.25,
        },
        "timeline_heap": {
            "total_bytes": 8_000,
            "resident_bytes": 800,
            "resident_fraction": 0.1,
        },
    }
    sql, params = calls[1]
    assert sql.count('"public"."pg_buffercache"') == 1
    assert "DISTINCT" not in sql.upper()
    assert set(params["hnsw_names"]) == {
        "search_chunk_vectors_gmail_hnsw_idx",
        "search_chunk_vectors_slack_hnsw_idx",
        "search_chunk_vectors_slack_file_hnsw_idx",
        "search_chunk_vectors_other_hnsw_idx",
    }
    assert set(params["bm25_names"]) == set(warehouse.bm25_timeline_index_names())


def test_search_residency_query_executes_with_no_indexes_yet(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_pipeline_health_tables()

    measured = warehouse.measure_search_residency()

    assert measured["indexes"] == {
        "target_count": 0,
        "total_bytes": 0,
        "resident_bytes": 0,
        "resident_fraction": 0.0,
    }
    assert measured["timeline_heap"] == {
        "total_bytes": 0,
        "resident_bytes": 0,
        "resident_fraction": 0.0,
    }


def test_search_residency_counts_each_resident_block_exactly(
    warehouse: PostgresWarehouse,
) -> None:
    """The single pass agrees with a direct per-relation buffer count.

    The heap gauge counts main-fork blocks of timeline.events; the index
    gauge counts every resident block of the HNSW and BM25 indexes, capped
    at their main-fork size, exactly as the two separate reads did.
    """
    warehouse.ensure_pipeline_health_tables()
    warehouse.ensure_search_index_tables()
    warehouse.ensure_timeline_tables()
    warehouse._command(
        "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table) "
        "SELECT 't', 'e' || g, 's', 'k', now(), 'x' FROM generate_series(1, 2000) g"
    )
    # Pull every heap page into shared buffers.
    warehouse._query("SELECT count(*) FROM @timeline_events")
    buffer_view = warehouse._pg_buffercache_view()
    heap = warehouse.sql_relation("timeline_events")
    targets = warehouse._query(
        """
        SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE (n.nspname = %s AND c.relname = ANY(%s))
           OR (n.nspname = %s AND c.relname = ANY(%s))
        """,
        (
            warehouse._object_schema("timeline_events"),
            warehouse.bm25_timeline_index_names(),
            warehouse._object_schema("search_chunk_vectors"),
            [spec.name for spec in search_vector_hnsw_index_specs()],
        ),
    )
    block = int(warehouse._query("SELECT current_setting('block_size')::bigint")[0][0])

    measured = warehouse.measure_search_residency()

    expected_heap = warehouse._query(
        f"""
        SELECT count(*) FROM {buffer_view} b
        WHERE b.relfilenode = pg_relation_filenode(%s::regclass) AND b.relforknumber = 0
          AND b.reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())
        """,
        (heap,),
    )[0][0]
    heap_bytes = warehouse._query("SELECT pg_relation_size(%s::regclass)", (heap,))[0][0]
    # The gauge is read after the reference count, and the heap cannot leave
    # shared buffers between two reads of an idle test database.
    assert measured["timeline_heap"]["total_bytes"] == heap_bytes > 0
    assert measured["timeline_heap"]["resident_bytes"] == min(expected_heap * block, heap_bytes)
    assert measured["timeline_heap"]["resident_bytes"] > 0
    assert measured["indexes"]["target_count"] == len(targets)
    assert 0.0 <= measured["indexes"]["resident_fraction"] <= 1.0


def test_search_index_prewarm_buffers_hot_indexes_within_shared_buffers_budget_and_reads_overflow(
    monkeypatch,
) -> None:
    """Prewarm buffers hot indexes within 75% of shared_buffers and reads overflow.

    On a 20 GiB shared_buffers host (15 GiB buffer budget), all four HNSW graphs
    (~12.1 GiB) plus the attention and low-volume BM25 indexes (~2.8 GiB) fit in
    ``buffer`` mode so pg_buffercache residency lands well above the 20% rewarm
    floor, while larger agent-work and global BM25 indexes fall back to
    synchronous ``read`` (OS page cache) executed FIRST so they never evict the
    buffered working set. The attention heap warms LAST.
    """
    gib = 1024**3
    shared_buffers_bytes = 20 * gib
    sizes_by_name = {
        "derived_search.search_chunk_vectors_gmail_hnsw_idx": int(3.8 * gib),
        "derived_search.search_chunk_vectors_slack_hnsw_idx": int(4.7 * gib),
        "derived_search.search_chunk_vectors_slack_file_hnsw_idx": int(1.4 * gib),
        "derived_search.search_chunk_vectors_other_hnsw_idx": int(2.4 * gib),
        "timeline.timeline_events_search_text_bm25_attention_lowvol_idx": int(0.1 * gib),
        "timeline.timeline_events_search_text_bm25_attention_shard0_idx": int(0.8 * gib),
        "timeline.timeline_events_search_text_bm25_attention_shard1_idx": int(0.8 * gib),
        "timeline.timeline_events_search_text_bm25_attention_shard2_idx": int(0.8 * gib),
        "timeline.timeline_events_search_text_bm25_lowvol_idx": int(0.4 * gib),
        "timeline.timeline_events_search_text_bm25_agent_work_lowvol_idx": int(0.15 * gib),
        "timeline.timeline_events_search_text_bm25_agent_work_shard0_idx": int(0.6 * gib),
        "timeline.timeline_events_search_text_bm25_agent_work_shard1_idx": int(0.6 * gib),
        "timeline.timeline_events_search_text_bm25_agent_work_shard2_idx": int(0.6 * gib),
        "timeline.timeline_events_search_text_bm25_idx": int(8.9 * gib),
        "timeline.timeline_events_search_text_bm25_shard0_idx": int(5.3 * gib),
        "timeline.timeline_events_search_text_bm25_shard1_idx": int(5.3 * gib),
        "timeline.timeline_events_search_text_bm25_shard2_idx": int(5.3 * gib),
    }

    warehouse = object.__new__(PostgresWarehouse)
    warehouse._schema = "public"
    now = datetime(2026, 9, 2, 8, tzinfo=UTC)
    prewarm_calls: list[tuple[str, str]] = []
    state_updates: list[tuple[str, tuple | None]] = []

    monkeypatch.setattr(warehouse, "_pg_prewarm_available", lambda: True)
    monkeypatch.setattr(
        warehouse,
        "_search_prewarm_state",
        # Same code and postmaster: only a REINDEX-style relfilenode change
        # should be enough to trigger the warm.
        lambda: ("new-signature", now, "old-fingerprint"),
    )
    monkeypatch.setattr(
        warehouse,
        "_existing_search_index_targets",
        lambda targets: list(targets),
    )
    monkeypatch.setattr(
        warehouse,
        "_search_index_fingerprint",
        lambda _targets: "new-fingerprint",
    )

    def query(sql, params=None):
        if "pg_postmaster_start_time" in sql:
            return [(now,)]
        if "pg_size_bytes" in sql:
            return [
                (shared_buffers_bytes, name, sizes_by_name.get(name, int(0.5 * gib)))
                for name in params[0]
            ]
        if "pg_prewarm" in sql:
            prewarm_calls.append((params[0], params[1]))
            return [(1,)]
        raise AssertionError(sql)

    monkeypatch.setattr(warehouse, "_query", query)
    monkeypatch.setattr(
        warehouse,
        "_command",
        lambda sql, params=None: state_updates.append((sql, params)),
    )

    def warm_heap():
        prewarm_calls.append(("timeline.events attention heap", "bitmap"))
        return {"heap_rows": 7, "timed_out": False}

    monkeypatch.setattr(warehouse, "warm_attention_heap", warm_heap)

    result = warehouse.prewarm_search_indexes_if_needed(schema_signature="new-signature")

    assert result["warmed"] is True
    assert result["heap_rows"] == 7
    # The heap the lexical pool visits is warmed LAST, after every index.
    assert prewarm_calls[-1] == ("timeline.events attention heap", "bitmap")
    prewarm_calls.pop()
    modes = [mode for _name, mode in prewarm_calls]
    assert set(modes) == {"read", "buffer"}
    # Overflow "read" targets run FIRST, hot "buffer" targets run SECOND.
    first_buffer = modes.index("buffer")
    assert all(mode == "read" for mode in modes[:first_buffer])
    assert all(mode == "buffer" for mode in modes[first_buffer:])
    buffered_names = {name for name, mode in prewarm_calls if mode == "buffer"}
    read_names = {name for name, mode in prewarm_calls if mode == "read"}
    for partition in ("gmail", "slack", "slack_file", "other"):
        assert f"derived_search.search_chunk_vectors_{partition}_hnsw_idx" in buffered_names
    assert "timeline.timeline_events_search_text_bm25_attention_lowvol_idx" in buffered_names
    assert "timeline.timeline_events_search_text_bm25_idx" in read_names
    assert "prefetch" not in set(modes)
    assert "prewarmed_signature" in state_updates[-1][0]
    assert state_updates[-1][1] == (
        "new-signature",
        now,
        "new-fingerprint",
    )


def test_plan_search_index_prewarm_respects_shared_buffers_budget() -> None:
    from personal_data_warehouse.postgres import (
        SEARCH_PREWARM_BUFFER_BUDGET_FRACTION,
        plan_search_index_prewarm,
    )

    gib = 1024**3
    indexes = [
        ("hnsw_a", 4 * gib),
        ("hnsw_b", 5 * gib),
        ("bm25_att", 2 * gib),
        ("bm25_global", 10 * gib),
    ]
    # 8 GiB shared_buffers -> 6 GiB budget: only hnsw_a (4 GiB) + bm25_att (2 GiB) fit.
    plan_8g = plan_search_index_prewarm(indexes, shared_buffers_bytes=8 * gib)
    assert plan_8g == [
        ("hnsw_b", "read"),
        ("bm25_global", "read"),
        ("hnsw_a", "buffer"),
        ("bm25_att", "buffer"),
    ]
    # 20 GiB shared_buffers -> 15 GiB budget: hnsw_a + hnsw_b + bm25_att = 11 GiB fit.
    plan_20g = plan_search_index_prewarm(indexes, shared_buffers_bytes=20 * gib)
    assert plan_20g == [
        ("bm25_global", "read"),
        ("hnsw_a", "buffer"),
        ("hnsw_b", "buffer"),
        ("bm25_att", "buffer"),
    ]
    # 64 GiB shared_buffers -> 48 GiB budget: everything fits in buffer mode.
    plan_64g = plan_search_index_prewarm(indexes, shared_buffers_bytes=64 * gib)
    assert all(mode == "buffer" for _name, mode in plan_64g)
    # Zero budget falls back cleanly to read mode for every target.
    plan_zero = plan_search_index_prewarm(indexes, shared_buffers_bytes=0)
    assert all(mode == "read" for _name, mode in plan_zero)
    assert SEARCH_PREWARM_BUFFER_BUDGET_FRACTION == 0.75


def test_attention_heap_warm_reads_the_tier_heap_through_a_prefetched_bitmap_scan(
    warehouse: PostgresWarehouse,
) -> None:
    """The lexical pool's cold cost is the timeline heap, not its indexes.

    Measured 2026-11-11 on production: of the 1,529 reads a cold
    `search_text('boiler inspection', 20, self/direct/cc)` made, 1,309 (86%)
    were `timeline.events` heap pages and 171 the attention BM25 index, so a
    warm of the indexes alone leaves the leg cold. The attention-tier heap
    (~14% of heap pages) is warmed by a bitmap heap scan over the priority
    index, which PostgreSQL 18 prefetches through its read stream, instead of
    an index walk that reads one page at a time.
    """
    _ensure_all_table_groups(warehouse)
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, priority, actor, title, snippet, context)
        SELECT 'slack_message', 'hw-' || p || '-' || g, 'slack', 'message', now() - g * interval '1 minute',
               'slack_messages', 'heap warm probe', p, 'a', 't', 's', 'c'
        FROM generate_series(1, 30) g,
             unnest(ARRAY['self', 'direct', 'cc', 'noise', 'background']::@timeline_priority[]) p
        """
    )
    warehouse._command("ANALYZE @timeline_events")

    result = warehouse.warm_attention_heap()
    assert result == {"heap_rows": 90, "timed_out": False}

    warehouse._command("BEGIN")
    try:
        for name, value in ATTENTION_HEAP_WARM_SETTINGS:
            warehouse._command(f"SET LOCAL {name} = '{value}'")
        plan = "\n".join(
            row[0] for row in warehouse._query("EXPLAIN " + warehouse._attention_heap_warm_sql())
        )
    finally:
        warehouse._command("ROLLBACK")
    assert "Bitmap Heap Scan on events" in plan, plan
    assert "Bitmap Index Scan on timeline_events_priority_time_idx" in plan, plan
    # The warm runs inside the five-minute search_chunks job, after a chunk
    # build of up to 240 s: its budget must leave the tick room to finish.
    assert dict(ATTENTION_HEAP_WARM_SETTINGS)["statement_timeout"] == "180s"


def test_a_heap_warm_cut_off_by_its_budget_is_a_partial_warm(
    warehouse: PostgresWarehouse, monkeypatch
) -> None:
    """On a saturated disk the 180 s budget ends the warm: that is a partial
    warm reported as such, never an error that fails the search_chunks pass,
    and it leaves the session as it found it."""
    import personal_data_warehouse.postgres as postgres_module

    _ensure_all_table_groups(warehouse)
    monkeypatch.setattr(
        postgres_module,
        "ATTENTION_HEAP_WARM_SETTINGS",
        (("statement_timeout", "50ms"),),
    )
    monkeypatch.setattr(
        warehouse, "_attention_heap_warm_sql", lambda: "SELECT count(*) FROM pg_sleep(5)"
    )
    started = time.monotonic()
    assert warehouse.warm_attention_heap() == {"heap_rows": None, "timed_out": True}
    assert time.monotonic() - started < 4
    # SET LOCAL ended with the rolled-back transaction, and the connection works.
    assert warehouse._query("SHOW statement_timeout")[0][0] != "50ms"
    assert warehouse._query("SELECT 1") == [(1,)]


def test_search_index_prewarm_is_skipped_for_same_postmaster_and_fingerprint(
    monkeypatch,
) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    warehouse._schema = "public"
    now = datetime(2026, 9, 2, 8, tzinfo=UTC)
    calls: list[str] = []

    monkeypatch.setattr(warehouse, "_pg_prewarm_available", lambda: True)
    monkeypatch.setattr(
        warehouse,
        "_search_prewarm_state",
        lambda: ("sig", now, "fingerprint"),
    )
    monkeypatch.setattr(
        warehouse,
        "_existing_search_index_targets",
        lambda targets: list(targets),
    )
    monkeypatch.setattr(
        warehouse,
        "_search_index_fingerprint",
        lambda _targets: "fingerprint",
    )
    prewarm_calls: list[tuple[str, str]] = []

    def query(sql, params=None):
        if "pg_postmaster_start_time" in sql:
            return [(now,)]
        if "pg_size_bytes" in sql:
            return [(20 * 1024**3, name, 1024**2) for name in params[0]]
        if "pg_prewarm" in sql:
            prewarm_calls.append((params[0], params[1]))
            return [(1,)]
        raise AssertionError(sql)

    monkeypatch.setattr(warehouse, "_query", query)
    monkeypatch.setattr(
        warehouse,
        "_command",
        lambda sql, params=None: calls.append(sql),
    )

    heap_warms: list[bool] = []
    monkeypatch.setattr(
        warehouse,
        "warm_attention_heap",
        lambda: heap_warms.append(True) or {"heap_rows": 1, "timed_out": False},
    )

    result = warehouse.prewarm_search_indexes_if_needed(schema_signature="sig")

    assert result == {"warmed": False, "reason": "current", "blocks": 0}
    assert heap_warms == [], "a current cache reads no heap either"
    assert calls == []

    forced = warehouse.prewarm_search_indexes_if_needed(
        schema_signature="sig", force=True
    )
    assert forced["warmed"] is True
    assert prewarm_calls
    assert heap_warms == [True]
    assert calls, "a forced post-maintenance warm must update the state marker"


def test_search_prewarm_fingerprint_tracks_relfilenodes_not_normal_growth() -> None:
    warehouse = object.__new__(PostgresWarehouse)
    seen: list[str] = []

    def query(sql, params=None):
        seen.append(sql)
        return [("timeline.idx", 12345)]

    warehouse._query = query
    fingerprint = warehouse._search_index_fingerprint(
        ["timeline.idx"]
    )

    assert fingerprint
    assert "pg_relation_filenode" in seen[0]
    assert "pg_relation_size" not in seen[0], (
        "ordinary index growth must not trigger a multi-gigabyte prewarm every run"
    )


def test_search_schema_rebuild_is_skipped_when_unchanged(warehouse: PostgresWarehouse) -> None:
    _ensure_all_table_groups(warehouse)
    assert warehouse._search_text_function_exists()

    issued: list[str] = []
    original_command = warehouse._command

    def spy(sql, params=None):
        issued.append(sql)
        return original_command(sql, params)

    warehouse._command = spy
    try:
        warehouse._ensure_search_views_if_possible()
    finally:
        warehouse._command = original_command

    assert not any("CREATE OR REPLACE FUNCTION @search_text(" in sql for sql in issued), (
        "search_text() was recompiled even though its DDL was unchanged"
    )

    warehouse._command(f"DELETE FROM {warehouse.sql_relation('search_schema_state')} WHERE id = 1")
    issued.clear()
    warehouse._command = spy
    try:
        warehouse._ensure_search_views_if_possible()
    finally:
        warehouse._command = original_command

    assert any("CREATE OR REPLACE FUNCTION @search_text(" in sql for sql in issued), (
        "search_text() was not rebuilt after the signature marker was cleared"
    )


def _default_row(columns: tuple[str, ...], **overrides):
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    row = {}
    for column in columns:
        if column in ARRAY_COLUMNS:
            row[column] = []
        elif column in TIMESTAMP_COLUMNS:
            row[column] = epoch
        elif column in INTEGER_COLUMNS:
            row[column] = 0
        elif column in FLOAT_COLUMNS:
            row[column] = 0.0
        else:
            row[column] = ""
    row.update(overrides)
    return row


def _slack_conversation_row(*, conversation_id: str, conversation_type: str = "im", **overrides):
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    row = _default_row(
        SLACK_CONVERSATION_COLUMNS,
        account="zrl",
        team_id="T1",
        conversation_id=conversation_id,
        conversation_type=conversation_type,
        name=f"{conversation_id}-name",
        is_im=1 if conversation_type == "im" else 0,
        is_mpim=1 if conversation_type == "mpim" else 0,
        is_private=1 if conversation_type == "private_channel" else 0,
        is_channel=1 if conversation_type == "public_channel" else 0,
        is_member=1,
        is_archived=0,
        raw_json=f'{{"id":"{conversation_id}","last_read":"0"}}',
        created_at=now,
        synced_at=now,
        sync_version=1,
    )
    row.update(overrides)
    return row


def _slack_message_row(
    *,
    conversation_id: str,
    message_ts: str,
    message_datetime: datetime,
    sync_version: int = 1,
    is_deleted: int = 0,
    **overrides,
):
    row = _default_row(
        SLACK_MESSAGE_COLUMNS,
        account="zrl",
        team_id="T1",
        conversation_id=conversation_id,
        message_ts=message_ts,
        message_datetime=message_datetime,
        thread_ts=message_ts,
        text=f"message {message_ts}",
        is_deleted=is_deleted,
        raw_json="{}",
        synced_at=message_datetime,
        sync_version=sync_version,
    )
    row.update(overrides)
    return row


def _slack_member_row(*, conversation_id: str, user_id: str, sync_version: int = 1, is_deleted: int = 0, **overrides):
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    row = _default_row(
        SLACK_CONVERSATION_MEMBER_COLUMNS,
        account="zrl",
        team_id="T1",
        conversation_id=conversation_id,
        user_id=user_id,
        is_deleted=is_deleted,
        synced_at=now,
        sync_version=sync_version,
    )
    row.update(overrides)
    return row


def _contact_card_row(*, card_id: str, display_name: str, sync_version: int, is_deleted: int = 0, **overrides):
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    row = _default_row(
        CONTACT_CARD_COLUMNS,
        source="google_people",
        account="contact@example.test",
        source_kind="google_contacts",
        address_book_id="people/me",
        card_id=card_id,
        etag=f"etag-{card_id}",
        source_uid=f"source-{card_id}",
        display_name=display_name,
        primary_email=f"{card_id}@example.test",
        emails=[{"value": f"{card_id}@example.test"}],
        phones=[],
        addresses=[],
        organizations=[],
        urls=[],
        nicknames=[],
        groups=[],
        dates={"birthdays": [], "events": []},
        photos=[],
        is_deleted=is_deleted,
        source_updated_at=now,
        synced_at=now,
        sync_version=sync_version,
        raw_json={"resourceName": card_id},
    )
    row.update(overrides)
    return row


def test_postgres_message_upsert_keeps_highest_sync_version(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()

    warehouse.insert_messages([_message_row(message_id="m1", subject="new", labels=["INBOX"], sync_version=20)])
    warehouse.insert_messages([_message_row(message_id="m1", subject="old", labels=["INBOX"], sync_version=10)])

    rows = warehouse._query("SELECT subject, sync_version FROM @gmail_messages WHERE message_id = %s", ("m1",))

    assert rows == [("new", 20)]


def test_dedupe_conflict_rows_collapses_duplicate_primary_keys() -> None:
    columns = SLACK_MESSAGE_COLUMNS
    spec = POSTGRES_TABLES["slack_messages"]

    def _row(*, message_ts: str, sync_version: int, text: str) -> tuple:
        values = _default_row(
            columns,
            account="zrl",
            team_id="T1",
            conversation_id="C1",
            message_ts=message_ts,
            sync_version=sync_version,
            text=text,
        )
        return tuple(values[column] for column in columns)

    # Same primary key four times in one batch; the version guard keeps the
    # highest sync_version and, on ties, the last occurrence.
    rows = [
        _row(message_ts="100.1", sync_version=1, text="first"),
        _row(message_ts="100.1", sync_version=3, text="high-version"),
        _row(message_ts="100.1", sync_version=3, text="tie-last-wins"),
        _row(message_ts="100.1", sync_version=2, text="stale"),
        _row(message_ts="200.2", sync_version=1, text="distinct-key"),
    ]

    deduped = _dedupe_conflict_rows(list(rows), columns, spec)

    ts_index = columns.index("message_ts")
    text_index = columns.index("text")
    winners = {row[ts_index]: row[text_index] for row in deduped}
    assert winners == {"100.1": "tie-last-wins", "200.2": "distinct-key"}


def test_dedupe_conflict_rows_preserves_storage_columns_from_losing_rows() -> None:
    columns = ATTACHMENT_COLUMNS
    spec = POSTGRES_TABLES["gmail_attachments"]

    def _row(*, sync_version: int, **overrides) -> tuple:
        values = _default_row(
            columns,
            account="zach@example.test",
            message_id="m1",
            part_id="p1",
            sync_version=sync_version,
            **overrides,
        )
        return tuple(values[column] for column in columns)

    rows = [
        _row(sync_version=1, content_sha256="sha-1", storage_backend="google_drive", storage_file_id="file-1"),
        _row(sync_version=2),
    ]

    deduped = _dedupe_conflict_rows(rows, columns, spec, table="gmail_attachments")

    assert len(deduped) == 1
    winner = deduped[0]
    assert winner[columns.index("sync_version")] == 2
    assert winner[columns.index("storage_backend")] == "google_drive"
    assert winner[columns.index("storage_file_id")] == "file-1"


def test_dedupe_conflict_rows_leaves_unique_batch_untouched() -> None:
    columns = SLACK_MESSAGE_COLUMNS
    spec = POSTGRES_TABLES["slack_messages"]
    rows = [
        tuple(_default_row(columns, conversation_id="C1", message_ts="1.0", sync_version=1)[c] for c in columns),
        tuple(_default_row(columns, conversation_id="C1", message_ts="2.0", sync_version=1)[c] for c in columns),
    ]

    assert _dedupe_conflict_rows(rows, columns, spec) is rows


def test_postgres_insert_slack_messages_dedupes_duplicate_keys_in_one_batch(warehouse: PostgresWarehouse) -> None:
    _provision_slack(warehouse)
    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)

    # Two rows with the SAME (account, team_id, conversation_id, message_ts) in a
    # single insert batch — the exact shape that produced "ON CONFLICT DO UPDATE
    # command cannot affect row a second time" in prod. Must not raise, and the
    # higher sync_version must win.
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1", message_ts="100.1", message_datetime=message_datetime, sync_version=1, text="old"
            ),
            _slack_message_row(
                conversation_id="C1", message_ts="100.1", message_datetime=message_datetime, sync_version=2, text="new"
            ),
        ]
    )

    rows = warehouse._query(
        "SELECT text, sync_version FROM @slack_messages WHERE conversation_id = %s AND message_ts = %s",
        ("C1", "100.1"),
    )
    assert rows == [("new", 2)]


def _gmail_attachment_payload(*, message_id: str) -> str:
    return json.dumps(
        {
            "id": message_id,
            "payload": {
                "parts": [
                    {
                        "partId": "1",
                        "filename": "report.pdf",
                        "mimeType": "application/pdf",
                        "body": {"attachmentId": f"att-{message_id}", "size": 1024},
                    }
                ]
            },
        }
    )


def test_postgres_backfill_candidates_include_storage_pending(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()
    account = "zach@example.test"
    now = datetime(2026, 5, 1, tzinfo=UTC)

    def insert_message(message_id: str) -> None:
        row = _message_row(message_id=message_id, subject="s", labels=["INBOX"], sync_version=1)
        row["payload_json"] = _gmail_attachment_payload(message_id=message_id)
        warehouse.insert_messages([row])

    def mark_enriched(message_id: str) -> None:
        warehouse.insert_attachment_backfill_state(
            [
                _default_row(
                    ATTACHMENT_BACKFILL_STATE_COLUMNS,
                    account=account,
                    message_id=message_id,
                    status="ok",
                    updated_at=now,
                    sync_version=1,
                )
            ]
        )

    def insert_attachment(message_id: str, *, size: int, storage_status: str) -> None:
        warehouse.insert_attachments(
            [
                _default_row(
                    ATTACHMENT_COLUMNS,
                    account=account,
                    message_id=message_id,
                    part_id="1",
                    filename="report.pdf",
                    attachment_id=f"att-{message_id}",
                    size=size,
                    storage_status=storage_status,
                    is_deleted=0,
                    synced_at=now,
                    sync_version=1,
                )
            ]
        )

    storage_max_bytes = 25 * 1024

    # Enriched before Drive storage shipped: blob never stored -> must be reclaimed.
    insert_message("m_pending")
    mark_enriched("m_pending")
    insert_attachment("m_pending", size=1024, storage_status="")
    # Enriched and already stored -> must NOT be reselected (avoids re-upload loop).
    insert_message("m_stored")
    mark_enriched("m_stored")
    insert_attachment("m_stored", size=1024, storage_status="stored")
    # Enriched, unstored, but larger than max bytes -> never storable, must NOT loop forever.
    insert_message("m_toolarge")
    mark_enriched("m_toolarge")
    insert_attachment("m_toolarge", size=10 * 1024 * 1024, storage_status="")
    # No bytes and no reason recorded -> one more pass; a recorded reason is final.
    insert_message("m_unexplained")
    mark_enriched("m_unexplained")
    insert_attachment("m_unexplained", size=0, storage_status="")
    insert_message("m_empty")
    mark_enriched("m_empty")
    insert_attachment("m_empty", size=0, storage_status="empty_part")
    # Brand-new message, never backfilled -> normal candidate either way.
    insert_message("m_new")

    without_storage = warehouse.load_attachment_backfill_candidate_messages(
        account=account,
        limit=10,
    )
    # Reproduces the stall: backfilled-but-unstored history is invisible to the text-only gate.
    assert {message["id"] for message in without_storage} == {"m_new"}

    with_storage = warehouse.load_attachment_backfill_candidate_messages(
        account=account,
        limit=10,
        include_storage_pending=True,
        storage_max_bytes=storage_max_bytes,
    )
    # Storage-pending history is reclaimed without dropping normal AI candidates,
    # and already-stored / too-large attachments stay excluded.
    assert {message["id"] for message in with_storage} == {"m_new", "m_pending", "m_unexplained"}


def test_postgres_attachment_enrichment_candidates_select_stored_images(warehouse: PostgresWarehouse) -> None:
    from personal_data_warehouse.agent_runner import AgentRunResult, agent_run_row
    from personal_data_warehouse.file_attachment_enrichment import (
        AGENT_ATTACHMENT_PROMPT_VERSION,
        AGENT_ATTACHMENT_TASK_TYPE,
        GMAIL_SOURCE,
        has_file_enrichment_candidate,
        load_file_enrichment_candidates,
    )
    from personal_data_warehouse.schema import ATTACHMENT_ENRICHMENT_COLUMNS

    warehouse.ensure_tables()
    warehouse.ensure_agent_tables()
    account = "zach@example.test"
    now = datetime(2026, 6, 1, tzinfo=UTC)
    provider, current_model, version = "agent_codex", "current-model", AGENT_ATTACHMENT_PROMPT_VERSION

    def insert_attachment(message_id: str, *, sha: str, filename: str, mime_type: str, **overrides) -> None:
        defaults = dict(
            account=account,
            message_id=message_id,
            part_id="1",
            filename=filename,
            mime_type=mime_type,
            content_sha256=sha,
            size=2048,
            storage_backend="google_drive",
            storage_key=f"gmail-attachments/library/{sha}",
            storage_file_id=f"drive-{sha}",
            storage_status="stored",
            internal_date=now,
            is_deleted=0,
            synced_at=now,
            sync_version=1,
        )
        defaults.update(overrides)
        warehouse.insert_attachments([_default_row(ATTACHMENT_COLUMNS, **defaults)])

    def insert_enrichment(sha: str, *, ai_provider: str, ai_model: str, ai_prompt_version: str, status: str) -> None:
        warehouse.insert_attachment_enrichments(
            [
                _default_row(
                    ATTACHMENT_ENRICHMENT_COLUMNS,
                    content_sha256=sha,
                    ai_provider=ai_provider,
                    ai_model=ai_model,
                    ai_prompt_version=ai_prompt_version,
                    text_extraction_status=status,
                    updated_at=now,
                    sync_version=1,
                )
            ]
        )

    # Pending image attachment: stored blob, deterministic 'unsupported' row -> candidate.
    insert_attachment("m1", sha="sha-pending", filename="logo.png", mime_type="image/png")
    insert_enrichment("sha-pending", ai_provider="", ai_model="", ai_prompt_version="", status="unsupported")
    # Already agent-enriched -> excluded.
    insert_attachment("m2", sha="sha-done", filename="chart.png", mime_type="image/png")
    insert_enrichment(
        "sha-done",
        ai_provider=provider,
        ai_model="previous-model",
        ai_prompt_version=version,
        status="agent_ok",
    )
    # Plain text attachment -> never a vision candidate.
    insert_attachment("m3", sha="sha-text", filename="notes.txt", mime_type="text/plain")
    # Scanned PDF whose deterministic extraction was empty -> candidate.
    insert_attachment("m4", sha="sha-pdf", filename="scan.pdf", mime_type="application/pdf")
    insert_enrichment("sha-pdf", ai_provider="", ai_model="", ai_prompt_version="", status="empty")
    # Text PDF (deterministic ok) -> excluded.
    insert_attachment("m5", sha="sha-pdf-ok", filename="report.pdf", mime_type="application/pdf")
    insert_enrichment("sha-pdf-ok", ai_provider="", ai_model="", ai_prompt_version="", status="ok")
    # Image not yet in the object store -> excluded.
    insert_attachment("m6", sha="sha-unstored", filename="photo.jpg", mime_type="image/jpeg", storage_status="")
    # Image whose agent runs keep failing -> excluded after the attempt budget.
    insert_attachment("m7", sha="sha-flaky", filename="flaky.png", mime_type="image/png")
    for attempt in range(3):
        warehouse.insert_agent_runs(
            [
                agent_run_row(
                    AgentRunResult(
                        run_id=f"run-{attempt}",
                        provider="codex",
                        model="",
                        task_type=AGENT_ATTACHMENT_TASK_TYPE,
                        subject_id="sha-flaky",
                        prompt_version=version,
                        input_sha256="x",
                        status="error",
                        final_output_json={},
                        error="boom",
                        exit_code=1,
                        started_at=now,
                        completed_at=now + timedelta(seconds=attempt + 1),
                        events=[],
                    )
                )
            ]
        )

    # This test isolates the attempt-budget dimension, so disable the rolling
    # error window (error_window_days=0) and count every historical failure.
    # The flaky runs are stamped at the fixed 2026-06-01 base time, which a
    # real-clock window would otherwise age out. Windowing has its own test.
    assert has_file_enrichment_candidate(
        warehouse,
        source=GMAIL_SOURCE,
        provider=provider,
        prompt_version=version,
        max_error_attempts=3,
        error_window_days=0,
    )

    candidates = load_file_enrichment_candidates(
        warehouse,
        source=GMAIL_SOURCE,
        provider=provider,
        prompt_version=version,
        limit=10,
        max_error_attempts=3,
        error_window_days=0,
    )

    assert {candidate["content_sha256"] for candidate in candidates} == {"sha-pending", "sha-pdf"}
    by_sha = {candidate["content_sha256"]: candidate for candidate in candidates}
    assert by_sha["sha-pending"]["source_status"] == "unsupported"
    assert by_sha["sha-pending"]["storage_file_id"] == "drive-sha-pending"
    assert by_sha["sha-pdf"]["source_status"] == "empty"

    # Raising the attempt budget brings the flaky attachment back.
    retried = load_file_enrichment_candidates(
        warehouse,
        source=GMAIL_SOURCE,
        provider=provider,
        prompt_version=version,
        limit=10,
        max_error_attempts=5,
        error_window_days=0,
    )
    assert "sha-flaky" in {candidate["content_sha256"] for candidate in retried}

    insert_enrichment(
        "sha-pending", ai_provider=provider, ai_model=current_model, ai_prompt_version=version, status="agent_ok"
    )
    insert_enrichment(
        "sha-pdf", ai_provider=provider, ai_model=current_model, ai_prompt_version=version, status="agent_ok"
    )
    assert not has_file_enrichment_candidate(
        warehouse,
        source=GMAIL_SOURCE,
        provider=provider,
        prompt_version=version,
        max_error_attempts=3,
        error_window_days=0,
    )
    assert has_file_enrichment_candidate(
        warehouse,
        source=GMAIL_SOURCE,
        provider=provider,
        prompt_version=version,
        max_error_attempts=5,
        error_window_days=0,
    )


def test_postgres_attachment_enrichment_error_window_ages_out_stale_failures(warehouse: PostgresWarehouse) -> None:
    """Stale failures (e.g. attempts exhausted on a since-fixed bug) age out of
    the rolling window so the attachment can be retried, while recent failures
    still count against the per-attachment attempt budget."""
    from datetime import datetime as _datetime

    from personal_data_warehouse.agent_runner import AgentRunResult, agent_run_row
    from personal_data_warehouse.file_attachment_enrichment import (
        AGENT_ATTACHMENT_PROMPT_VERSION,
        AGENT_ATTACHMENT_TASK_TYPE,
        GMAIL_SOURCE,
        load_file_enrichment_candidates,
    )
    from personal_data_warehouse.schema import ATTACHMENT_ENRICHMENT_COLUMNS

    warehouse.ensure_tables()
    warehouse.ensure_agent_tables()
    account = "zach@example.test"
    base = datetime(2026, 6, 1, tzinfo=UTC)
    provider, model, version = "agent_codex", "", AGENT_ATTACHMENT_PROMPT_VERSION
    # Failure timestamps are measured against the database's real now(), so use a
    # real-clock anchor rather than the fixed base time the rows are stamped with.
    real_now = _datetime.now(tz=UTC)

    def insert_attachment(message_id: str, *, sha: str) -> None:
        warehouse.insert_attachments(
            [
                _default_row(
                    ATTACHMENT_COLUMNS,
                    account=account,
                    message_id=message_id,
                    part_id="1",
                    filename=f"{sha}.png",
                    mime_type="image/png",
                    content_sha256=sha,
                    size=2048,
                    storage_backend="google_drive",
                    storage_key=f"gmail-attachments/library/{sha}",
                    storage_file_id=f"drive-{sha}",
                    storage_status="stored",
                    internal_date=base,
                    is_deleted=0,
                    synced_at=base,
                    sync_version=1,
                )
            ]
        )
        warehouse.insert_attachment_enrichments(
            [
                _default_row(
                    ATTACHMENT_ENRICHMENT_COLUMNS,
                    content_sha256=sha,
                    ai_provider="",
                    ai_model="",
                    ai_prompt_version="",
                    text_extraction_status="unsupported",
                    updated_at=base,
                    sync_version=1,
                )
            ]
        )

    def insert_failures(sha: str, *, started_at: datetime, count: int) -> None:
        for attempt in range(count):
            warehouse.insert_agent_runs(
                [
                    agent_run_row(
                        AgentRunResult(
                            run_id=f"{sha}-run-{attempt}",
                            provider="codex",
                            model="",
                            task_type=AGENT_ATTACHMENT_TASK_TYPE,
                            subject_id=sha,
                            prompt_version=version,
                            input_sha256="x",
                            status="error",
                            final_output_json={},
                            error="unable to locate image",
                            exit_code=1,
                            started_at=started_at + timedelta(seconds=attempt),
                            completed_at=started_at + timedelta(seconds=attempt + 1),
                            events=[],
                        )
                    )
                ]
            )

    # Exhausted its 3 attempts 40 days ago on a since-fixed bug -> should re-enter
    # the pool once those failures fall outside a 14-day window.
    insert_attachment("m-stale", sha="sha-stale")
    insert_failures("sha-stale", started_at=real_now - timedelta(days=40), count=3)
    # Exhausted its 3 attempts yesterday -> still inside the window, stays excluded.
    insert_attachment("m-recent", sha="sha-recent")
    insert_failures("sha-recent", started_at=real_now - timedelta(days=1), count=3)

    def candidate_shas(*, error_window_days: int) -> set[str]:
        return {
            candidate["content_sha256"]
            for candidate in load_file_enrichment_candidates(
                warehouse,
                source=GMAIL_SOURCE,
                provider=provider,
                prompt_version=version,
                limit=10,
                max_error_attempts=3,
                error_window_days=error_window_days,
            )
        }

    windowed = candidate_shas(error_window_days=14)
    assert "sha-stale" in windowed
    assert "sha-recent" not in windowed

    # Disabling the window restores the old "count every failure forever" behavior:
    # both attachments are at the attempt cap, so neither is a candidate.
    unwindowed = candidate_shas(error_window_days=0)
    assert "sha-stale" not in unwindowed
    assert "sha-recent" not in unwindowed


def test_postgres_whatsapp_media_enrichment_candidates_select_downloaded_blobs(
    warehouse: PostgresWarehouse,
) -> None:
    from personal_data_warehouse.file_attachment_enrichment import (
        WHATSAPP_SOURCE,
        has_file_enrichment_candidate,
        load_file_enrichment_candidates,
    )
    from personal_data_warehouse.schema import ATTACHMENT_ENRICHMENT_COLUMNS, WHATSAPP_MEDIA_ITEM_COLUMNS

    warehouse.ensure_whatsapp_tables()
    warehouse.ensure_file_attachment_enrichment_tables()
    warehouse.ensure_agent_tables()
    account = "zach@example.test"
    now = datetime(2026, 6, 1, tzinfo=UTC)
    provider, model, version = "agent_codex", "", WHATSAPP_SOURCE.prompt_version

    def insert_media(message_id: str, *, sha: str, filename: str, mime_type: str, **overrides) -> None:
        defaults = dict(
            account=account,
            chat_id="chat-1",
            message_id=message_id,
            media_type="image",
            filename=filename,
            mime_type=mime_type,
            content_sha256=sha,
            size_bytes=2048,
            is_missing=0,
            storage_backend="google_drive",
            storage_key=f"whatsapp/library/media/{sha}",
            storage_file_id=f"drive-{sha}",
            storage_url="https://drive.example/x",
            message_at=now,
            ingested_at=now,
            sync_version=1,
        )
        defaults.update(overrides)
        warehouse.insert_whatsapp_media_items([_default_row(WHATSAPP_MEDIA_ITEM_COLUMNS, **defaults)])

    def insert_enrichment(sha: str, *, ai_provider: str, ai_prompt_version: str, status: str) -> None:
        warehouse.insert_attachment_enrichments(
            [
                _default_row(
                    ATTACHMENT_ENRICHMENT_COLUMNS,
                    content_sha256=sha,
                    ai_provider=ai_provider,
                    ai_model=model,
                    ai_prompt_version=ai_prompt_version,
                    text_extraction_status=status,
                    updated_at=now,
                    sync_version=1,
                )
            ]
        )

    # Downloaded image -> candidate.
    insert_media("m1", sha="wa-image", filename="photo.jpg", mime_type="image/jpeg")
    # Downloaded document PDF -> candidate (WhatsApp has no deterministic extraction step).
    insert_media("m2", sha="wa-pdf", filename="invoice.pdf", mime_type="application/pdf", media_type="document")
    # History-only metadata row (bytes never downloaded) -> excluded.
    insert_media(
        "m3", sha="wa-missing", filename="missing.jpg", mime_type="image/jpeg", is_missing=1, storage_file_id=""
    )
    # Non-image document (e.g. audio voice note) -> not a vision candidate.
    insert_media("m4", sha="wa-audio", filename="note.ogg", mime_type="audio/ogg", media_type="voice")
    # Already agent-enriched under this identity -> excluded.
    insert_media("m5", sha="wa-done", filename="done.png", mime_type="image/png")
    insert_enrichment("wa-done", ai_provider=provider, ai_prompt_version=version, status="agent_ok")
    # Enriched under an earlier prompt version or another source -> NOT paid for twice by default.
    insert_media("m6", sha="wa-other-source", filename="shared.png", mime_type="image/png")
    insert_enrichment("wa-other-source", ai_provider=provider, ai_prompt_version="gmail-attachment-agent-v1", status="agent_ok")

    assert has_file_enrichment_candidate(
        warehouse,
        source=WHATSAPP_SOURCE,
        provider=provider,
        prompt_version=version,
    )
    candidates = load_file_enrichment_candidates(
        warehouse,
        source=WHATSAPP_SOURCE,
        provider=provider,
        prompt_version=version,
        limit=10,
    )
    assert {candidate["content_sha256"] for candidate in candidates} == {"wa-image", "wa-pdf"}
    by_sha = {candidate["content_sha256"]: candidate for candidate in candidates}
    assert by_sha["wa-image"]["storage_file_id"] == "drive-wa-image"
    # size_bytes is projected through the shared "size" candidate column.
    assert by_sha["wa-image"]["size"] == 2048

    # Explicit force_prompt_version still allows deliberate prompt-version backfills.
    forced = load_file_enrichment_candidates(
        warehouse,
        source=WHATSAPP_SOURCE,
        provider=provider,
        prompt_version=version,
        limit=10,
        force_prompt_version=True,
    )
    assert {candidate["content_sha256"] for candidate in forced} == {"wa-image", "wa-pdf", "wa-other-source"}

    insert_enrichment("wa-image", ai_provider=provider, ai_prompt_version=version, status="agent_ok")
    insert_enrichment("wa-pdf", ai_provider=provider, ai_prompt_version=version, status="agent_not_useful")
    assert not has_file_enrichment_candidate(
        warehouse,
        source=WHATSAPP_SOURCE,
        provider=provider,
        prompt_version=version,
    )


def test_postgres_insert_normalizes_nul_text_values() -> None:
    assert _normalize_insert_value("before\x00after") == "before\\u0000after"
    assert _normalize_insert_value(["ok", "before\x00after", ("nested\x00value",)]) == [
        "ok",
        "before\\u0000after",
        ["nested\\u0000value"],
    ]


def test_apple_message_attachment_upsert_preserves_existing_storage_when_metadata_record_is_blank() -> None:
    clause = _upsert_clause("apple_message_attachments", POSTGRES_TABLES["apple_message_attachments"])

    assert (
        "\"storage_file_id\" = COALESCE(NULLIF(EXCLUDED.\"storage_file_id\", ''), "
        "\"apple_message_attachments\".\"storage_file_id\")"
    ) in clause
    assert (
        "\"storage_key\" = COALESCE(NULLIF(EXCLUDED.\"storage_key\", ''), "
        "\"apple_message_attachments\".\"storage_key\")"
    ) in clause
    assert (
        "\"content_sha256\" = COALESCE(NULLIF(EXCLUDED.\"content_sha256\", ''), "
        "\"apple_message_attachments\".\"content_sha256\")"
    ) in clause


def test_gmail_attachment_upsert_preserves_existing_storage_when_record_is_blank() -> None:
    clause = _upsert_clause("gmail_attachments", POSTGRES_TABLES["gmail_attachments"])

    assert (
        "\"storage_backend\" = COALESCE(NULLIF(EXCLUDED.\"storage_backend\", ''), "
        "\"gmail_attachments\".\"storage_backend\")"
    ) in clause
    assert (
        "\"storage_key\" = COALESCE(NULLIF(EXCLUDED.\"storage_key\", ''), "
        "\"gmail_attachments\".\"storage_key\")"
    ) in clause
    assert (
        "\"storage_file_id\" = COALESCE(NULLIF(EXCLUDED.\"storage_file_id\", ''), "
        "\"gmail_attachments\".\"storage_file_id\")"
    ) in clause
    assert (
        "\"storage_status\" = COALESCE(NULLIF(EXCLUDED.\"storage_status\", ''), "
        "\"gmail_attachments\".\"storage_status\")"
    ) in clause


def test_whatsapp_chat_upsert_preserves_group_name_when_record_is_blank() -> None:
    clause = _upsert_clause("whatsapp_chats", POSTGRES_TABLES["whatsapp_chats"])

    assert (
        "\"name\" = COALESCE(NULLIF(EXCLUDED.\"name\", ''), \"whatsapp_chats\".\"name\")"
    ) in clause


def test_whatsapp_chat_participant_upsert_preserves_display_name_when_blank() -> None:
    clause = _upsert_clause("whatsapp_chat_participants", POSTGRES_TABLES["whatsapp_chat_participants"])

    assert (
        "\"display_name\" = COALESCE(NULLIF(EXCLUDED.\"display_name\", ''), "
        "\"whatsapp_chat_participants\".\"display_name\")"
    ) in clause


def test_slack_message_upsert_compares_content_before_advancing_ingest_stamp() -> None:
    for table, content_column in (
        ("slack_messages", "text"),
        ("slack_files", "title"),
        ("slack_message_reactions", "reaction_count"),
    ):
        clause = _upsert_clause(table, POSTGRES_TABLES[table])
        assert "IS DISTINCT FROM" in clause
        current_row = clause.rsplit("ROW(", 2)[1]
        assert f'"{table}"."{content_column}"' in current_row
        assert f'"{table}"."synced_at"' not in current_row
        assert f'"{table}"."sync_version"' not in current_row


def test_slack_conversation_upsert_separates_observation_time_from_content_version() -> None:
    clause = _upsert_clause("slack_conversations", POSTGRES_TABLES["slack_conversations"])

    # Discovery health needs every successful conversations.list observation
    # in synced_at.  Consumers looking for a conversation CONTENT change must
    # not mistake that observation stamp for a changed read state/name/etc.
    assert '"synced_at" = GREATEST("slack_conversations"."synced_at", EXCLUDED."synced_at")' in clause
    assert '"sync_version" = CASE WHEN ROW(' in clause
    assert 'THEN EXCLUDED."sync_version" ELSE "slack_conversations"."sync_version" END' in clause
    comparison = clause.split('"sync_version" = CASE WHEN ROW(', 1)[1].split(" THEN ", 1)[0]
    assert '"slack_conversations"."name"' in comparison
    assert '"slack_conversations"."synced_at"' not in comparison
    assert '"slack_conversations"."sync_version"' not in comparison


def test_postgres_slack_message_refetch_is_a_noop_until_content_changes(
    warehouse: PostgresWarehouse,
) -> None:
    _provision_slack(warehouse)
    occurred_at = datetime(2026, 5, 19, 12, tzinfo=UTC)
    first_sync = occurred_at + timedelta(minutes=1)
    second_sync = occurred_at + timedelta(hours=1)
    changed_sync = occurred_at + timedelta(hours=2)
    original = _slack_message_row(
        conversation_id="C1",
        message_ts="1770000000.000001",
        message_datetime=occurred_at,
        synced_at=first_sync,
        sync_version=1,
        text="before edit",
        raw_json='{"text":"before edit"}',
    )
    warehouse.insert_slack_messages([original])

    warehouse.insert_slack_messages(
        [{**original, "synced_at": second_sync, "sync_version": 2}]
    )
    assert warehouse._query(
        "SELECT text, synced_at, sync_version FROM @slack_messages"
        " WHERE account = 'zrl' AND team_id = 'T1' AND conversation_id = 'C1'"
    ) == [("before edit", first_sync, 1)]

    warehouse.insert_slack_messages(
        [
            {
                **original,
                "text": "after edit",
                "raw_json": '{"text":"after edit"}',
                "synced_at": changed_sync,
                "sync_version": 3,
            }
        ]
    )
    assert warehouse._query(
        "SELECT text, synced_at, sync_version FROM @slack_messages"
        " WHERE account = 'zrl' AND team_id = 'T1' AND conversation_id = 'C1'"
    ) == [("after edit", changed_sync, 3)]


def test_postgres_slack_conversation_refetch_advances_observation_not_content_version(
    warehouse: PostgresWarehouse,
) -> None:
    _provision_slack(warehouse)
    first_sync = datetime(2026, 5, 19, 12, tzinfo=UTC)
    second_sync = first_sync + timedelta(hours=1)
    changed_sync = first_sync + timedelta(hours=2)
    original = _slack_conversation_row(
        conversation_id="C1",
        name="before rename",
        raw_json='{"id":"C1","name":"before rename"}',
        synced_at=first_sync,
        sync_version=int(first_sync.timestamp() * 1_000),
    )
    warehouse.insert_slack_conversations([original])

    warehouse.insert_slack_conversations(
        [
            {
                **original,
                "synced_at": second_sync,
                "sync_version": int(second_sync.timestamp() * 1_000),
            }
        ]
    )
    assert warehouse._query(
        "SELECT name, synced_at, sync_version FROM @slack_conversations"
        " WHERE account = 'zrl' AND team_id = 'T1' AND conversation_id = 'C1'"
    ) == [("before rename", second_sync, int(first_sync.timestamp() * 1_000))]

    warehouse.insert_slack_conversations(
        [
            {
                **original,
                "name": "after rename",
                "raw_json": '{"id":"C1","name":"after rename"}',
                "synced_at": changed_sync,
                "sync_version": int(changed_sync.timestamp() * 1_000),
            }
        ]
    )
    assert warehouse._query(
        "SELECT name, synced_at, sync_version FROM @slack_conversations"
        " WHERE account = 'zrl' AND team_id = 'T1' AND conversation_id = 'C1'"
    ) == [("after rename", changed_sync, int(changed_sync.timestamp() * 1_000))]


def test_postgres_whatsapp_chat_name_survives_later_blank_history_row(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_whatsapp_tables()
    base = datetime(2026, 5, 21, 12, tzinfo=UTC)

    def chat_row(*, name: str, sync_version: int) -> dict:
        return {
            "account": "zach@example.test",
            "chat_id": "120363000000000001@g.us",
            "name": name,
            "chat_type": "group",
            "is_archived": 0,
            "last_message_at": base,
            "raw_metadata_json": "{}",
            "ingested_at": base,
            "sync_version": sync_version,
        }

    warehouse.insert_whatsapp_chats([chat_row(name="Founders Group", sync_version=1)])
    # A newer history-sync row with no subject must not blank the real name.
    warehouse.insert_whatsapp_chats([chat_row(name="", sync_version=2)])

    rows = warehouse._query(
        "SELECT name FROM @whatsapp_chats WHERE chat_id = '120363000000000001@g.us'"
    )
    assert [row[0] for row in rows] == ["Founders Group"]


def test_postgres_whatsapp_chat_participants_roundtrip(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_whatsapp_tables()
    base = datetime(2026, 5, 21, 12, tzinfo=UTC)
    warehouse.insert_whatsapp_chat_participants(
        [
            {
                "account": "zach@example.test",
                "chat_id": "120363000000000001@g.us",
                "participant_jid": "15550000001@s.whatsapp.net",
                "phone_jid": "",
                "lid_jid": "",
                "display_name": "Alice",
                "is_admin": 1,
                "is_super_admin": 0,
                "raw_metadata_json": "{}",
                "ingested_at": base,
                "sync_version": 1,
            }
        ]
    )

    rows = warehouse._query(
        "SELECT display_name, is_admin FROM @whatsapp_chat_participants "
        "WHERE chat_id = '120363000000000001@g.us'"
    )
    assert rows == [("Alice", 1)]


def _wa_message_row(*, chat_id: str, message_id: str, sender_jid: str = "", is_from_me: int = 0,
                    push_name: str = "", body_text: str = "", sync_version: int = 1,
                    **overrides) -> dict:
    base = datetime(2026, 6, 1, 12, tzinfo=UTC)
    row = {
        "account": "zach@example.test",
        "chat_id": chat_id,
        "message_id": message_id,
        "sender_jid": sender_jid or chat_id,
        "push_name": push_name,
        "is_from_me": is_from_me,
        "body_text": body_text,
        "message_kind": "text",
        "media_type": "",
        "quoted_message_id": "",
        "message_at": base,
        "edited_at": datetime.fromtimestamp(0, tz=UTC),
        "is_deleted": 0,
        "raw_metadata_json": "{}",
        "ingested_at": base,
        "sync_version": sync_version,
    }
    row.update(overrides)
    return row


def test_backfill_whatsapp_chats_fills_gaps_without_clobbering(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_whatsapp_tables()
    base = datetime(2026, 6, 1, 12, tzinfo=UTC)
    # A real, named group chat already exists; backfill must not touch it.
    warehouse.insert_whatsapp_chats([
        {
            "account": "zach@example.test", "chat_id": "111@g.us", "name": "Real Group",
            "chat_type": "group", "is_archived": 0, "last_message_at": base,
            "raw_metadata_json": "{}", "ingested_at": base, "sync_version": 5,
        }
    ])
    warehouse.insert_whatsapp_messages([
        _wa_message_row(chat_id="111@g.us", message_id="g1"),                  # has a chat row
        _wa_message_row(chat_id="status@broadcast", message_id="s1"),         # no chat row -> status
        _wa_message_row(chat_id="222@g.us", message_id="g2"),                 # no chat row -> group
        _wa_message_row(chat_id="15550001@s.whatsapp.net", message_id="d1"),  # -> user
        _wa_message_row(chat_id="98765@lid", message_id="d2"),               # -> user
    ])

    inserted = warehouse.backfill_whatsapp_chats_from_messages()

    assert inserted == 4  # everything except the already-present 111@g.us
    kinds = dict(warehouse._query(
        "SELECT chat_id, chat_type FROM @whatsapp_chats WHERE account='zach@example.test'"
    ))
    assert kinds["status@broadcast"] == "status"
    assert kinds["222@g.us"] == "group"
    assert kinds["15550001@s.whatsapp.net"] == "user"
    assert kinds["98765@lid"] == "user"
    # Existing named group untouched.
    name = warehouse._query("SELECT name FROM @whatsapp_chats WHERE chat_id='111@g.us'")[0][0]
    assert name == "Real Group"
    # Idempotent: a second pass inserts nothing.
    assert warehouse.backfill_whatsapp_chats_from_messages() == 0


def test_clean_whatsapp_messages_view_classifies_and_resolves(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_whatsapp_tables()
    base = datetime(2026, 6, 1, 12, tzinfo=UTC)
    warehouse.insert_whatsapp_contacts([
        {
            "account": "zach@example.test", "jid": "15550001@s.whatsapp.net",
            "push_name": "Pushy", "first_name": "", "full_name": "Alice Example",
            "business_name": "", "raw_metadata_json": "{}", "ingested_at": base, "sync_version": 1,
        }
    ])
    warehouse.insert_whatsapp_messages([
        _wa_message_row(chat_id="status@broadcast", message_id="s1", sender_jid="15559999@s.whatsapp.net", push_name="Statusy"),
        _wa_message_row(chat_id="333@g.us", message_id="g1", sender_jid="15550001@s.whatsapp.net"),
        _wa_message_row(chat_id="15550001@s.whatsapp.net", message_id="d1", sender_jid="15550001@s.whatsapp.net"),
    ])
    warehouse.backfill_whatsapp_chats_from_messages()

    rows = dict(warehouse._query(
        "SELECT message_id, chat_kind FROM @clean_whatsapp_messages WHERE account='zach@example.test'"
    ))
    assert rows["s1"] == "status"
    assert rows["g1"] == "group"
    assert rows["d1"] == "user"
    # sender_name resolves via whatsapp_contacts (full_name wins over push_name).
    sender = warehouse._query(
        "SELECT sender_name FROM @clean_whatsapp_messages WHERE message_id='d1'"
    )[0][0]
    assert sender == "Alice Example"


def test_clean_whatsapp_messages_resolves_lid_sender_through_phone_jid(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_whatsapp_tables()
    base = datetime(2026, 7, 1, 12, tzinfo=UTC)
    account = "owner@example.test"
    phone_jid = "15551234567@s.whatsapp.net"
    lid_jid = "123456789012345@lid"
    warehouse.insert_whatsapp_contacts([
        {
            "account": account,
            "jid": phone_jid,
            "push_name": "",
            "first_name": "",
            "full_name": "Example Person",
            "business_name": "",
            "raw_metadata_json": "{}",
            "ingested_at": base,
            "sync_version": 1,
        }
    ])
    warehouse.insert_whatsapp_chat_participants([
        {
            "account": account,
            "chat_id": "123@g.us",
            "participant_jid": lid_jid,
            "phone_jid": phone_jid,
            "lid_jid": lid_jid,
            "display_name": "",
            "is_admin": 0,
            "is_super_admin": 0,
            "raw_metadata_json": "{}",
            "ingested_at": base,
            "sync_version": 1,
        }
    ])
    warehouse.insert_whatsapp_messages([
        _wa_message_row(
            account=account,
            chat_id="123@g.us",
            message_id="lid-message",
            sender_jid=lid_jid,
        )
    ])

    sender = warehouse._query(
        "SELECT sender_name FROM @clean_whatsapp_messages WHERE message_id='lid-message'"
    )[0][0]

    assert sender == "Example Person"


def test_canonical_contacts_and_apple_messages_resolve_apple_contact(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_contacts_tables()
    warehouse.ensure_apple_contacts_tables()
    warehouse.ensure_apple_messages_tables()
    base = datetime(2026, 7, 1, 12, tzinfo=UTC)
    apple_row = _contact_card_row(
        card_id="apple-contact-1",
        display_name="Example Person",
        primary_phone="+1 (555) 123-4567",
        phones=[{"value": "+1 (555) 123-4567", "metadata": {"primary": True}}],
        sync_version=1,
    )
    apple_row.update(
        source="apple_contacts",
        source_kind="apple_contacts",
        account="owner@example.test",
        address_book_id="icloud-source",
        source_uid="apple-contact-1",
        synced_at=base,
        source_updated_at=base,
    )
    warehouse.insert_apple_contact_cards([apple_row])
    warehouse.insert_apple_message_handles([
        {
            "account": "owner@example.test",
            "handle_id": "handle-1",
            "handle_rowid": 1,
            "address": "+15551234567",
            "country": "US",
            "service": "iMessage",
            "uncanonicalized_id": "",
            "person_centric_id": "",
            "raw_metadata_json": "{}",
            "ingested_at": base,
            "sync_version": 1,
        }
    ])
    message = _default_row(
        APPLE_MESSAGE_COLUMNS,
        account="owner@example.test",
        message_id="message-1",
        message_rowid=1,
        handle_id="handle-1",
        body_text="hello",
        message_at=base,
        ingested_at=base,
        sync_version=1,
    )
    warehouse.insert_apple_messages([message])

    contacts = warehouse._query(
        "SELECT source, display_name FROM @clean_contacts WHERE card_id='apple-contact-1'"
    )
    resolved = warehouse._query(
        "SELECT sender_name, sender_address FROM @clean_apple_messages WHERE message_id='message-1'"
    )

    assert contacts == [("apple_contacts", "Example Person")]
    assert resolved == [("Example Person", "+15551234567")]


def test_timeline_reemits_old_apple_message_when_contact_identity_changes(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_contacts_tables()
    warehouse.ensure_apple_contacts_tables()
    warehouse.ensure_apple_messages_tables()
    warehouse.ensure_file_attachment_enrichment_tables()
    warehouse.ensure_timeline_tables()
    base = datetime(2025, 1, 1, 12, tzinfo=UTC)
    account = "owner@example.test"
    phone = "+15551234567"
    warehouse.insert_apple_message_handles(
        [
            {
                "account": account,
                "handle_id": "handle-1",
                "handle_rowid": 1,
                "address": phone,
                "country": "US",
                "service": "iMessage",
                "uncanonicalized_id": "",
                "person_centric_id": "",
                "raw_metadata_json": "{}",
                "ingested_at": base,
                "sync_version": 1,
            }
        ]
    )
    warehouse.insert_apple_messages(
        [
            _default_row(
                APPLE_MESSAGE_COLUMNS,
                account=account,
                message_id=f"message-{index}",
                message_rowid=index,
                handle_id="handle-1",
                body_text="hello",
                message_at=base + timedelta(minutes=index),
                ingested_at=base + timedelta(minutes=index),
                sync_version=index,
            )
            for index in range(1, 6)
        ]
    )

    engine = TimelineSyncEngine(
        source_url=_postgres_url(),
        source_schema=warehouse._schema,
        dest_schema=warehouse._schema,
        adapters=[adapter_by_name("apple_message")],
        batch_size=2,
    )
    try:
        engine.run()
        assert warehouse._query(
            "SELECT DISTINCT actor FROM @timeline_events WHERE adapter='apple_message'"
        ) == [(phone,)]

        apple_row = _contact_card_row(
            card_id="apple-contact-1",
            display_name="Example Person",
            primary_phone=phone,
            phones=[{"value": phone, "metadata": {"primary": True}}],
            sync_version=2,
        )
        apple_row.update(
            source="apple_contacts",
            source_kind="apple_contacts",
            account=account,
            address_book_id="icloud-source",
            source_uid="apple-contact-1",
            synced_at=base + timedelta(days=1),
            source_updated_at=base + timedelta(days=1),
        )
        warehouse.insert_apple_contact_cards([apple_row])

        engine.run()
        assert warehouse._query(
            "SELECT actor, count(*) FROM @timeline_events "
            "WHERE adapter='apple_message' GROUP BY actor ORDER BY actor"
        ) == [(phone, 3), ("Example Person", 2)]

        engine.run()
        assert warehouse._query(
            "SELECT actor, count(*) FROM @timeline_events "
            "WHERE adapter='apple_message' GROUP BY actor ORDER BY actor"
        ) == [(phone, 1), ("Example Person", 4)]

        engine.run()
    finally:
        engine.close()

    assert warehouse._query(
        "SELECT actor, count(*) FROM @timeline_events "
        "WHERE adapter='apple_message' GROUP BY actor"
    ) == [("Example Person", 5)]


def test_postgres_warehouse_can_create_all_runtime_tables_and_views(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()
    warehouse.ensure_calendar_tables()
    warehouse.ensure_contacts_tables()
    warehouse.ensure_apple_voice_memos_tables()
    warehouse.ensure_apple_notes_tables()
    warehouse.ensure_apple_messages_tables()
    warehouse.ensure_slack_tables()

    expected = [
        "apple_messages",
        "apple_notes",
        "apple_voice_memos_files",
        "calendar_events",
        "contact_cards",
        "gmail_messages",
        "slack_messages",
    ]
    physical = [_physical_relation(warehouse, logical) for logical in expected]
    rows = warehouse._query(
        """
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema = ANY(%s) AND table_name = ANY(%s)
        ORDER BY table_schema, table_name
        """,
        (sorted({rel.schema for rel in physical}), sorted({rel.name for rel in physical})),
    )

    found = {(schema, table) for schema, table in rows}
    assert {(rel.schema, rel.name) for rel in physical} <= found


def test_postgres_slack_tables_create_recent_message_indexes(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_slack_tables()

    index_names = _index_names(warehouse, "slack_messages")
    assert "slack_messages_recent_scope_time_idx" in index_names
    assert "slack_messages_recent_thread_time_idx" in index_names
    # The historical missing-replies walk must stay inside two small covering
    # partial indexes.  Reading parent fields from the heap and probing the
    # all-messages thread index evicted the entire search working set every
    # five minutes in production.
    assert "slack_messages_thread_parent_walk_idx" in index_names
    assert "slack_messages_thread_replies_live_idx" in index_names
    assert "slack_messages_thread_parents_idx" not in index_names
    assert "slack_messages_user_time_idx" in index_names
    assert "slack_messages_user_conversation_time_idx" in index_names
    assert "slack_messages_time_idx" in index_names
    # Raw-table text search is retired: message text is searched through the
    # timeline document (timeline.search_text / timeline.search_text_exact).
    assert "slack_messages_text_trgm_idx" not in index_names
    assert "slack_messages_text_trgm_live_idx" not in index_names

    slack_user_index_names = _index_names(warehouse, "slack_users")
    assert "slack_users_email_lower_idx" in slack_user_index_names

    slack_file_index_names = _index_names(warehouse, "slack_files")
    assert "slack_files_event_time_idx" in slack_file_index_names


def test_slack_thread_backfill_indexes_cover_only_live_parent_and_reply_rows() -> None:
    from personal_data_warehouse import postgres as postgres_module

    specs = {spec.name: spec for spec in postgres_module.POSTGRES_INDEXES}

    parent_sql = specs["slack_messages_thread_parent_walk_idx"].sql
    assert (
        "(account, team_id, message_datetime DESC, message_ts DESC, conversation_id DESC)"
        in parent_sql
    )
    assert "INCLUDE (reply_count, latest_reply_ts)" in parent_sql
    assert "is_thread_reply = 0 AND reply_count > 0" in parent_sql

    reply_sql = specs["slack_messages_thread_replies_live_idx"].sql
    assert "(account, team_id, conversation_id, thread_ts)" in reply_sql
    assert "is_deleted = 0 AND is_thread_reply = 1" in reply_sql
    assert ("slack_messages_thread_parents_idx", "slack_messages") in (
        postgres_module.POSTGRES_OBSOLETE_INDEXES
    )


def test_slack_timeline_refresh_indexes_match_its_event_and_engagement_probes() -> None:
    """Keep the five-minute refresh off both large Slack heaps.

    File event time has an epoch/message-ts fallback, so ``created_at`` alone
    cannot serve the adapter's ORDER BY.  Engagement probes constrain one
    user in one conversation and a time range; the former user-only index made
    Postgres choose the conversation index and filter hundreds of messages per
    file in active channels.
    """

    from personal_data_warehouse import postgres as postgres_module

    specs = {spec.name: spec for spec in postgres_module.POSTGRES_INDEXES}
    event_sql = specs["slack_files_event_time_idx"].sql
    assert "COALESCE(" in event_sql
    assert "NULLIF(created_at" in event_sql
    assert "to_timestamp(message_ts::numeric)" in event_sql
    assert "NULLIF(synced_at" in event_sql

    engagement_sql = specs["slack_messages_user_conversation_time_idx"].sql
    assert (
        "(user_id, account, team_id, conversation_id, message_datetime DESC)"
        in engagement_sql
    )
    assert "WHERE is_deleted = 0" in engagement_sql


def test_postgres_slack_messages_set_autovacuum_storage_parameters(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_slack_tables()

    rel = _physical_relation(warehouse, "slack_messages")
    rows = warehouse._query(
        """
        SELECT unnest(c.reloptions)
        FROM pg_class AS c
        INNER JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = %s
          AND c.relname = %s
        """,
        (rel.schema, rel.name),
    )
    reloptions = {row[0] for row in rows}
    assert "autovacuum_analyze_scale_factor=0" in reloptions
    assert "autovacuum_analyze_threshold=50000" in reloptions
    assert "autovacuum_vacuum_scale_factor=0" in reloptions
    assert "autovacuum_vacuum_threshold=100000" in reloptions


def test_postgres_ensure_skips_repeat_ddl_when_already_applied(warehouse: PostgresWarehouse, monkeypatch) -> None:
    # ensure_* runs on every Dagster run; unconditional ALTERs take an ACCESS
    # EXCLUSIVE lock on hot tables each time (~2.3k repeats of the timeline
    # ALTERs in one prod stats window, ~2s of DDL per sync run on a 45 GB
    # table). Once the defaults/options are in place, re-ensuring must not
    # re-run them.
    warehouse.ensure_timeline_tables()
    warehouse.ensure_slack_tables()

    executed: list[str] = []
    original_command = PostgresWarehouse._command

    def recording_command(self, sql, params=None):
        executed.append(" ".join(str(sql).split()))
        return original_command(self, sql, params)

    monkeypatch.setattr(PostgresWarehouse, "_command", recording_command)

    warehouse.ensure_timeline_tables()
    warehouse.ensure_slack_tables()

    repeat_ddl = [
        sql
        for sql in executed
        if "ALTER COLUMN" in sql
        or "CREATE SEQUENCE" in sql
        or (sql.startswith("ALTER TABLE") and " SET (" in sql)
    ]
    assert repeat_ddl == []

    # The defaults the skipped DDL maintains really are in place.
    rel = _physical_relation(warehouse, "timeline_events")
    rows = warehouse._query(
        """
        SELECT column_name, column_default
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
          AND column_name IN ('seq', 'first_seen_at', 'updated_at')
        """,
        (rel.schema, rel.name),
    )
    defaults = {row[0]: str(row[1] or "") for row in rows}
    assert "nextval" in defaults["seq"]
    assert defaults["first_seen_at"].startswith("now()")
    assert defaults["updated_at"].startswith("now()")


def test_postgres_ensure_indexes_drops_obsolete_indexes(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_slack_tables()
    # Recreate the legacy partial index out-of-band, simulating an existing deployment
    # that ran on an older revision before the full-coverage index was introduced.
    warehouse._command(
        "CREATE INDEX IF NOT EXISTS slack_messages_text_trgm_live_idx "
        "ON @slack_messages USING gin (text public.gin_trgm_ops) WHERE is_deleted = 0"
    )
    rel = _physical_relation(warehouse, "slack_messages")
    pre_rows = warehouse._query(
        "SELECT indexname FROM pg_indexes WHERE schemaname = %s "
        "AND tablename = %s AND indexname = 'slack_messages_text_trgm_live_idx'",
        (rel.schema, rel.name),
    )
    assert pre_rows, "test setup failed: legacy index should exist before re-running ensure"

    warehouse.ensure_slack_tables()

    post_rows = warehouse._query(
        "SELECT indexname FROM pg_indexes WHERE schemaname = %s "
        "AND tablename = %s AND indexname = 'slack_messages_text_trgm_live_idx'",
        (rel.schema, rel.name),
    )
    assert post_rows == []


def test_postgres_gmail_tables_create_search_indexes(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()

    index_names = _index_names(warehouse, "gmail_messages")
    assert "gmail_messages_internal_date_idx" in index_names
    # Structured predicates keep their indexes: sender/subject lookups, and
    # snippet because the voice-memo identity hints OR it with from/subject (a
    # bitmap-OR plan needs every arm indexed). The body trigram family is
    # retired — body text is searched through the timeline document
    # (timeline.search_text / timeline.search_text_exact).
    assert "gmail_messages_from_trgm_idx" in index_names
    assert "gmail_messages_subject_trgm_idx" in index_names
    assert "gmail_messages_snippet_trgm_idx" in index_names
    assert "gmail_messages_body_text_trgm_idx" not in index_names
    assert "gmail_messages_body_markdown_trgm_idx" not in index_names
    assert "gmail_messages_body_html_trgm_idx" not in index_names


@pytest.mark.parametrize(
    ("schema", "expects_concurrent"),
    [("public", True), ("alternate_deployment", True), ("pdw_test_example", False)],
)
def test_postgres_concurrent_indexes_are_disabled_only_in_test_namespaces(
    monkeypatch: pytest.MonkeyPatch,
    schema: str,
    expects_concurrent: bool,
) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    warehouse._schema = schema
    warehouse._ensured_index_names = set()
    warehouse._pg_trgm_ensured = False
    warehouse._pg_textsearch_ensured = False
    warehouse._pg_textsearch_update_checked = True
    commands: list[str] = []
    monkeypatch.setattr(warehouse, "_query", lambda sql, params=None: [(True,)])
    monkeypatch.setattr(warehouse, "_index_exists", lambda _name: False)
    monkeypatch.setattr(warehouse, "_drop_invalid_index", lambda _name: None)
    monkeypatch.setattr(warehouse, "_command", lambda sql, params=None: commands.append(sql))

    warehouse._ensure_indexes(["gmail_messages"])

    [date_index_sql] = [sql for sql in commands if "gmail_messages_internal_date_idx" in sql]
    assert ("CREATE INDEX CONCURRENTLY" in date_index_sql) is expects_concurrent


def test_postgres_agent_tables_create_run_lookup_index(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_agent_tables()

    index_names = _index_names(warehouse, "agent_runs")
    assert "ai_processing_agent_runs_task_status_subject_idx" in index_names


def test_postgres_apple_messages_create_handle_history_index(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_apple_messages_tables()

    index_names = _index_names(warehouse, "apple_messages")
    assert "apple_messages_handle_time_idx" in index_names
    assert "apple_messages_body_trgm_idx" not in index_names

    attachment_index_names = _index_names(warehouse, "apple_message_attachments")
    assert "apple_message_attachments_message_idx" in attachment_index_names


def test_postgres_ai_conversation_event_tables_create_read_path_indexes(
    warehouse: PostgresWarehouse,
) -> None:
    # The marts_ai_conversations.events union view has no storage of its own, so
    # session probes, recency scans, first-prompt template detection, and
    # changed-session watermark scans all depend on per-source indexes.
    warehouse.ensure_agent_sessions_tables()

    import personal_data_warehouse.postgres as postgres_module

    for table in postgres_module._AI_CONVERSATION_EVENT_TABLES:
        index_names = _index_names(warehouse, table)
        assert f"{table}_session_seq_idx" in index_names, table
        assert f"{table}_occurred_at_idx" in index_names, table
        assert f"{table}_first_prompt_idx" in index_names, table
        assert f"{table}_broadcast_prompt_idx" in index_names, table
        assert f"{table}_agent_delivery_idx" in index_names, table
        assert f"{table}_ingested_at_idx" in index_names, table


def test_postgres_indexes_define_no_legacy_agent_session_events_specs() -> None:
    # The legacy mixed agent_session_events table is gone; index definitions
    # against it could never be created (the logical name now resolves to the
    # marts union view) and must not linger in the registry.
    import personal_data_warehouse.postgres as postgres_module

    legacy = [ix.name for ix in postgres_module.POSTGRES_INDEXES if ix.table == "agent_session_events"]
    assert legacy == []


def _pg_textsearch_usable(warehouse: PostgresWarehouse) -> bool:
    # The extension files must be installed AND the library preloaded;
    # CREATE EXTENSION fails without both.
    rows = warehouse._query(
        "SELECT 1 FROM pg_available_extensions WHERE name = 'pg_textsearch'"
        " AND current_setting('shared_preload_libraries') LIKE '%pg_textsearch%'"
    )
    return bool(rows)


def test_postgres_timeline_tables_create_only_timeline_bm25_index(warehouse: PostgresWarehouse) -> None:
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)

    timeline_indexes = _index_names(warehouse, "timeline_events")
    assert "timeline_events_search_text_bm25_idx" in timeline_indexes

    # The legacy source-table BM25 fan-out indexes should not be recreated; the
    # flow is timeline.search_text() on timeline -> detailed SQL on source tables.
    assert "slack_messages_text_bm25_idx" not in _index_names(warehouse, "slack_messages")
    assert "gmail_messages_subject_bm25_idx" not in _index_names(warehouse, "gmail_messages")


def test_postgres_ensure_indexes_tolerates_missing_pg_textsearch(warehouse: PostgresWarehouse, monkeypatch) -> None:
    original_command = warehouse._command

    def failing_command(sql, params=None):
        if "CREATE EXTENSION IF NOT EXISTS pg_textsearch" in sql:
            raise RuntimeError("pg_textsearch unavailable")
        return original_command(sql, params)

    monkeypatch.setattr(warehouse, "_command", failing_command)

    # Must not raise: hosts without the extension skip the timeline BM25 index
    # but keep creating everything else.
    warehouse.ensure_timeline_tables()

    index_names = _index_names(warehouse, "timeline_events")
    assert "timeline_events_search_text_bm25_idx" not in index_names
    assert "timeline_events_time_idx" in index_names


@provisions_template
def _ensure_all_table_groups(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()
    warehouse.ensure_calendar_tables()
    warehouse.ensure_contacts_tables()
    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    warehouse.ensure_apple_notes_tables()
    warehouse.ensure_apple_messages_tables()
    warehouse.ensure_whatsapp_tables()
    warehouse.ensure_photos_tables()
    warehouse.ensure_agent_sessions_tables()
    warehouse.ensure_slack_tables()
    warehouse.ensure_upstream_mutation_tables()
    warehouse.ensure_google_drive_source_tables()
    warehouse.ensure_whoop_tables()
    warehouse.ensure_whoop_private_tables()
    warehouse.ensure_hacker_news_tables()
    warehouse.ensure_github_tables()
    warehouse.ensure_browser_history_tables()
    warehouse.ensure_x_tables()
    warehouse.ensure_android_notifications_tables()
    warehouse.ensure_android_messages_tables()
    warehouse.ensure_android_location_tables()
    warehouse.ensure_android_screen_time_tables()
    warehouse.ensure_openwhoop_tables()
    warehouse.ensure_screen_timelapse_tables()
    warehouse.ensure_plaid_tables()
    warehouse.ensure_simplefin_tables()
    warehouse.ensure_manual_finance_tables()
    warehouse.ensure_finance_tables()
    warehouse.ensure_alice_voice_recordings_tables()
    warehouse.ensure_chatgpt_tables()
    warehouse.ensure_claude_desktop_tables()
    warehouse.ensure_agent_tables()
    warehouse.ensure_file_attachment_enrichment_tables()
    warehouse.ensure_search_index_tables()
    # Every source above has a timeline adapter, and timeline sync reads all of
    # them. Sources added since this helper was last updated were missing, so
    # each timeline-backed search_text test died on an UndefinedTable for
    # whichever unprovisioned source the engine reached first. Keep this list
    # exhaustive: it is the whole point of the helper.
    warehouse.ensure_timeline_tables()


def _sync_timeline(warehouse: PostgresWarehouse) -> None:
    engine = TimelineSyncEngine(
        source_url=_postgres_url(),
        source_schema=warehouse._schema,
        dest_schema=warehouse._schema,
    )
    try:
        engine.run()
    finally:
        engine.close()


def _search_text_index_names() -> set[str]:
    """The bm25 index names search_text() references via to_bm25query(), pulled
    straight from the generated function SQL (no DB needed)."""
    import re

    sql = _search_text_function_sql()
    return set(re.findall(r"to_bm25query\([^,]+,\s*'([a-z0-9_]+)'\)", sql))


def _search_text_function_sql(*, include_all: bool = False) -> str:
    import personal_data_warehouse.postgres as postgres_module

    captured: list[str] = []

    class _Capture:
        # _ensure_search_text_function is called unbound with this double as
        # `self`, so it must answer every attribute that function touches. It
        # grew a _raw_command/_search_text_alter_sql call (the search_path pin
        # that fixed the silent app-search outage) and the double was never
        # updated, so all eleven search_text tests errored on AttributeError —
        # leaving the default cross-source search path with no coverage at all.
        # Borrow the real SQL builders so what is captured is exactly what a
        # live warehouse would issue; only execution is faked.
        _schema = "public"
        _SEARCH_PRIORITY_TOKENS = postgres_module.PostgresWarehouse._SEARCH_PRIORITY_TOKENS
        _search_path_sql = postgres_module.PostgresWarehouse._search_path_sql
        _search_text_alter_sql = postgres_module.PostgresWarehouse._search_text_alter_sql
        sql_relation = postgres_module.PostgresWarehouse.sql_relation
        _object_schema = postgres_module.PostgresWarehouse._object_schema
        physical_schema_name = postgres_module.PostgresWarehouse.physical_schema_name
        physical_schema_names = postgres_module.PostgresWarehouse.physical_schema_names

        def _command(self, sql: str) -> None:
            captured.append(sql)

        def _raw_command(self, sql: str) -> None:
            captured.append(sql)

        # Report the vector prerequisites as present so the hybrid function's
        # DDL is generated and captured for the structural tests below.
        def pgvector_available(self) -> bool:
            return True

        def _relation_exists(self, table: str) -> bool:
            return True

    postgres_module.PostgresWarehouse._ensure_search_text_function(_Capture())
    if include_all:
        return "\n".join(captured)
    # The generator issues the core DDL first, then (prerequisites permitting)
    # the search_hybrid DDL as a second command; concatenate so structural
    # tests see everything a fully-equipped warehouse would run.
    return "\n".join(sql for sql in captured if "CREATE OR REPLACE FUNCTION" in sql or "DO $do$" in sql)


def test_search_hybrid_carries_a_comment_marking_it_as_internal_not_a_search_entry_point() -> None:
    """The function is a trap from `pdw schema`: agents found it and called
    search_hybrid('terms', 20), which fails with 42883 because it wants a
    precomputed embedding. The catalog cannot comment a function, so the
    comment is published beside the function itself."""
    statements = _search_text_function_sql(include_all=True)
    comments = [sql for sql in statements.split("\n") if "COMMENT ON FUNCTION @search_hybrid(" in sql]
    assert len(comments) == 1
    assert "INTERNAL IMPLEMENTATION FUNCTION" in comments[0]
    assert "not a second search entry point" in comments[0]
    assert "not callable from plain SQL" in comments[0]
    assert "42883" in comments[0]
    assert "timeline.search_text" in comments[0]


def test_search_hybrid_gives_semantic_rank_a_measured_bounded_boost() -> None:
    sql = _search_text_function_sql()
    import personal_data_warehouse.postgres as postgres_module

    assert (
        f"{postgres_module.SEARCH_HYBRID_SEMANTIC_WEIGHT} * COALESCE(1.0 / (60 + s.rnk), 0)"
    ) in sql


def test_search_hybrid_is_composed_from_independently_callable_legs() -> None:
    """The app can only use several host cores if each expensive leg can run
    on its own pooled Postgres connection.

    The public compatibility function must compose those helpers rather than
    retaining a second copy of the legacy monolith; otherwise the two ranking
    implementations drift on the first tuning change.
    """

    sql = _search_text_function_sql()
    for marker in (
        "CREATE OR REPLACE FUNCTION @search_hybrid_semantic(",
        "CREATE OR REPLACE FUNCTION @search_hybrid_exact(",
        "CREATE OR REPLACE FUNCTION @search_hybrid_fuse(",
        "CREATE OR REPLACE FUNCTION @search_hybrid(",
    ):
        assert marker in sql

    wrapper = sql[sql.rindex("CREATE OR REPLACE FUNCTION @search_hybrid("):]
    assert "FROM @search_hybrid_semantic(" in wrapper
    assert "FROM @search_hybrid_exact(" in wrapper
    assert "FROM @search_hybrid_fuse(" in wrapper
    assert "FROM @search_text(" in wrapper
    assert "OPERATOR(public.<=>)" not in wrapper, (
        "the compatibility wrapper must not retain the legacy ANN flow"
    )


def _semantic_function_sql() -> str:
    sql = _search_text_function_sql()
    start = sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_semantic(")
    end = sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_exact(", start)
    return sql[start:end]


def test_search_hybrid_semantic_helper_runs_exactly_one_vector_leg() -> None:
    semantic = _semantic_function_sql()

    # One query vector, scanned by exactly one of two routes.
    assert semantic.count("RETURN QUERY EXECUTE") == 1
    assert "qvec_alt" not in semantic
    assert "sum(1.0 / (" in semantic
    assert "chunk_id" in semantic


def test_search_hybrid_semantic_helper_can_override_its_candidate_pool() -> None:
    """The private tuning lab can collect a bounded ANN neighborhood without
    changing production defaults first.
    """

    sql = _search_text_function_sql()
    semantic = _semantic_function_sql()

    assert "candidate_limit integer DEFAULT NULL" in semantic
    assert "requested_candidates integer" in semantic
    assert "USING embedding_model, sem_adapters, since, qvec, requested_candidates" in semantic
    assert semantic.count("LIMIT $5") == 4  # exact branch, graph branch, parallel walks, merge
    assert "DROP FUNCTION IF EXISTS @search_hybrid_semantic(text, text, integer, text[], timestamptz)" in sql


def test_search_hybrid_semantic_reads_only_the_per_chunk_vector_table() -> None:
    """The scoped-search fix is the data layout: filters on the vector row.

    Joining per-sha vectors to chunks for adapter/occurred_at made a scoped ANN
    scan walk the global graph probing a join for survivors (10-20 s cold
    for slack since a date on 2026-10-14). Neither input table may come back.
    """

    import personal_data_warehouse.postgres as postgres_module

    semantic = _semantic_function_sql()
    for table, _ in postgres_module.SEARCH_VECTOR_PARTITIONS:
        assert f"$q$@{table}$q$" in semantic, f"no branch scans {table}"
    assert "@search_chunk_embeddings" not in semantic
    assert "@search_chunks" not in semantic
    assert "ARRAY['drive_file']" not in semantic, "no per-source special case: the router covers it"


def test_search_hybrid_semantic_routes_each_partition_by_its_slice() -> None:
    import personal_data_warehouse.postgres as postgres_module

    semantic = _semantic_function_sql()
    limit = postgres_module.SEARCH_VECTOR_EXACT_SLICE_ROWS
    partitions = len(postgres_module.SEARCH_VECTOR_PARTITIONS)
    # A slice is sized from the planner's estimate: counting a 1M-row slice
    # cost up to 1.4 s in production, more than the exact scan it chose.
    assert semantic.count("EXPLAIN (FORMAT JSON) SELECT 1 FROM %s v WHERE TRUE%s") == partitions
    assert semantic.count(f"<= {limit};") == partitions
    assert "count(*)" not in semantic
    # A partition wholly in scope never pays for an estimate or a filter.
    assert semantic.count("IF NOT part_whole THEN") == partitions
    # The exact branch sorts on an expression the HNSW operator cannot match,
    # so the planner cannot turn it back into an ANN scan -- and, unlike an
    # OFFSET 0 subquery barrier, it can still use parallel workers.
    exact = semantic[semantic.index("exact_scan constant text") : semantic.index("ann_branch constant text")]
    assert "(v.embedding OPERATOR(public.<=>) $4) + 0 AS distance" in exact
    assert "LIMIT" not in exact, "a per-partition LIMIT would stop the scans sharing workers"
    assert "(SELECT e.* FROM (%s) e ORDER BY e.distance LIMIT $5)" in semantic
    assert (
        "'max_parallel_workers_per_gather', "
        f"'{postgres_module.SEARCH_VECTOR_EXACT_SCAN_WORKERS}', true"
    ) in semantic
    assert "set_config('min_parallel_index_scan_size', '8kB', true)" in semantic
    ann = semantic[semantic.index("ann_branch constant text") :]
    assert "ORDER BY v.embedding OPERATOR(public.<=>) $4 LIMIT $5" in ann
    assert "ORDER BY u.distance LIMIT $5" in semantic


def test_search_hybrid_fuse_accepts_compact_parallel_leg_results() -> None:
    sql = _search_text_function_sql()
    start = sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_fuse(")
    end = sql.rindex("CREATE OR REPLACE FUNCTION @search_hybrid(")
    fuse = sql[start:end]

    assert "lexical_refs text[]" in fuse
    assert "semantic_legs jsonb" in fuse
    assert "exact_refs text[]" in fuse
    assert "jsonb_to_recordset" in fuse
    assert "sum(j.fuse)" in fuse, (
        "per-vector event evidence must still combine by reciprocal rank"
    )


def test_parallel_hybrid_helpers_reject_unknown_source_tokens() -> None:
    # The helpers are public catalogued functions, not private implementation
    # text. Calling one directly with a typo must fail loudly rather than make
    # an invalid scope look like an honestly empty result.
    sql = _search_text_function_sql()
    for function_name in ("search_hybrid_semantic", "search_hybrid_exact"):
        assert f"RAISE EXCEPTION '{function_name}: unknown source filter %'" in sql


def test_search_hybrid_uses_a_deep_filtered_semantic_candidate_pool() -> None:
    sql = _search_text_function_sql()

    # One instructed leg needs far fewer rows than the superseded four-leg
    # merge. On the 73-case scoped benchmark, a 400-row depth-50 pool improved
    # MRR and hit@5 with unchanged hit@1/hit@10/found, so do not bring the old
    # 1,000-2,000 row default back.
    assert sql.count("least(greatest(per_source * 8, 250), 800)") >= 1


def test_search_hybrid_promotes_only_the_measured_bm25_head() -> None:
    """A narrow, stronger head bonus raises good lexical hits without
    sacrificing semantic recall throughout the rest of the list.

    The expanded 73-case live-agent benchmark measured top-2 at 3x versus the
    previous top-5 at 2x: MRR 0.342 -> 0.399, hit@1 16 -> 22, hit@5 33 -> 38,
    and found@50 55 -> 56 with the single instructed ANN leg.
    """
    import personal_data_warehouse.postgres as postgres_module

    assert postgres_module.SEARCH_HYBRID_LEXICAL_HEAD_RANKS == 2
    assert postgres_module.SEARCH_HYBRID_LEXICAL_HEAD_WEIGHT == 3.0


def test_search_hybrid_bounds_agent_session_semantic_candidate_work() -> None:
    sql = _search_text_function_sql()

    # One helper invocation searches the single instructed vector.
    assert sql.count("sem_adapters <@ ARRAY[") >= 1
    assert sql.count("'agent_session', 'agent_session_turn'") >= 1
    assert sql.count("least(greatest(per_source * 4, 40), 200)") >= 1


def test_search_schema_signature_covers_hybrid_tuning(monkeypatch) -> None:
    import personal_data_warehouse.postgres as postgres_module

    warehouse = object.__new__(postgres_module.PostgresWarehouse)
    monkeypatch.setattr(warehouse, "pgvector_available", lambda: True)
    monkeypatch.setattr(warehouse, "_relation_exists", lambda _table: True)
    baseline = warehouse._search_schema_signature()
    baseline_weight = postgres_module.SEARCH_HYBRID_SEMANTIC_WEIGHT
    baseline_multiplier = postgres_module.SEARCH_HYBRID_CANDIDATE_MULTIPLIER

    monkeypatch.setattr(
        postgres_module,
        "SEARCH_HYBRID_SEMANTIC_WEIGHT",
        baseline_weight + 0.01,
    )
    assert warehouse._search_schema_signature() != baseline

    monkeypatch.setattr(
        postgres_module, "SEARCH_HYBRID_SEMANTIC_WEIGHT", baseline_weight
    )
    monkeypatch.setattr(
        postgres_module,
        "SEARCH_HYBRID_CANDIDATE_MULTIPLIER",
        baseline_multiplier + 1,
    )
    assert warehouse._search_schema_signature() != baseline

    monkeypatch.setattr(
        postgres_module,
        "SEARCH_HYBRID_CANDIDATE_MULTIPLIER",
        baseline_multiplier,
    )
    monkeypatch.setattr(
        postgres_module,
        "SEARCH_HYBRID_MIN_CANDIDATES",
        postgres_module.SEARCH_HYBRID_MIN_CANDIDATES + 1,
    )
    assert warehouse._search_schema_signature() != baseline


def test_search_hybrid_uses_iterative_hnsw_for_filtered_recent_searches() -> None:
    sql = _search_text_function_sql()

    assert "set_config('hnsw.iterative_scan', 'relaxed_order', true)" in sql
    assert "WHEN NOT has_filtered_walk" in sql
    assert "THEN least(1000, greatest(requested_candidates, 100))" in sql
    assert "ELSE 1000" in sql
    assert "set_config('hnsw.max_scan_tuples', '100000', true)" in sql
    assert "set_config('hnsw.scan_mem_multiplier', '4', true)" in sql


def _search_text_branch_source_labels() -> list[str]:
    """The per-branch source labels search_text() filters on, parsed from the
    generated `branch_sources` array in the function SQL (no DB needed)."""
    import re

    sql = _search_text_function_sql()
    match = re.search(r"branch_sources text\[\] := ARRAY\[(.*?)\]", sql, re.DOTALL)
    assert match, "expected search_text() to declare a branch_sources array"
    return re.findall(r"'([a-z0-9_]+)'", match.group(1))


def _search_text_sources_helper_labels() -> list[str]:
    """The labels enumerated by the @search_text_sources() helper, parsed from its
    VALUES list in the generated SQL (no DB needed)."""
    import re

    sql = _search_text_function_sql()
    match = re.search(
        r"CREATE OR REPLACE FUNCTION @search_text_sources\(\).*?\$sources\$(.*?)\$sources\$",
        sql,
        re.DOTALL,
    )
    assert match, "expected search_text_sources() to be defined alongside search_text()"
    return re.findall(r"\('([a-z0-9_]+)'\)", match.group(1))


def test_search_text_sources_helper_matches_branch_labels() -> None:
    # search_text_sources() exists so a caller can discover the exact (terse)
    # tokens search_text()'s `sources` arg accepts. The labels are terse and do
    # not always match source-table names (apple messages => 'imessage', voice
    # memos => 'transcript', ...), and an unknown token must raise rather than
    # silently returning nothing. The
    # helper must therefore enumerate exactly the distinct set of branch labels
    # search_text() filters on, sorted, with no drift.
    branch_labels = _search_text_branch_source_labels()
    assert branch_labels, "expected search_text() to declare branch source labels"

    helper_labels = _search_text_sources_helper_labels()
    assert helper_labels == sorted(set(branch_labels)), (
        "search_text_sources() must list every distinct search_text() source label, "
        f"sorted: branches={sorted(set(branch_labels))} helper={helper_labels}"
    )


def test_search_text_sources_filter_skips_unrequested_branches() -> None:
    sql = _search_text_function_sql()
    assert "branch_sources text[]" in sql
    assert "branch_sqls text[]" in sql
    assert "IF sources IS NOT NULL AND NOT branch_source = ANY (sources) THEN" in sql
    assert "CONTINUE;" in sql


def test_search_text_casts_branch_rows_to_the_physical_hit_type() -> None:
    # The per-branch row cast is built inside a SQL string literal, which the
    # relation qualifier deliberately does not rewrite, so it must already be
    # schema-qualified. An unqualified `::search_text_hit` there resolved —
    # through the function's own pinned search_path, whose last entry is public
    # — to the pre-reorganization public.search_text_hit type. Every branch then
    # silently depended on a legacy leftover, and sweeping that leftover emptied
    # all of them at once, because the per-branch guard swallows the type lookup
    # error exactly like it swallowed the missing BM25 index before it.
    sql = _search_text_function_sql()

    assert '::"timeline"."text_hit"' in sql, (
        "search_text()'s EXECUTE'd branch cast must name the physical hit type"
    )
    assert "::search_text_hit" not in sql, (
        "an unqualified hit-type cast resolves to the legacy public copy, not the search schema"
    )


def test_only_timeline_bm25_indexes_are_registered() -> None:
    # BM25 indexes are expensive enough that per-source sprawl once left ~25GB
    # of dead text indexes behind. Exactly six are justified, and every one
    # after the first has to index a small slice rather than a second copy of
    # the corpus: the global timeline index; the PARTIAL index over the
    # low-volume adapters the broad pool's second partition scans (2.6% of
    # rows); the two ATTENTION partitions over the attention tiers (2.72% of
    # rows and 7.9% of document bytes when added); and the two AGENT-WORK
    # partitions over `self,background` (~3.7% of rows, ~1.5 GB of text on
    # 2026-11-26). Any further bm25 index needs the same argument made
    # explicitly.
    import personal_data_warehouse.postgres as postgres_module

    bm25_indexes = {
        ix.name: ix
        for ix in postgres_module.POSTGRES_INDEXES
        if getattr(ix, "requires_pg_textsearch", False)
    }
    global_shards = postgres_module.SEARCH_TEXT_GLOBAL_SHARD_INDEXES
    attention_shards = postgres_module.SEARCH_TEXT_ATTENTION_SHARD_INDEXES
    agent_work_shards = postgres_module.SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES
    assert set(bm25_indexes) == {
        "timeline_events_search_text_bm25_idx",
        *global_shards,
        "timeline_events_search_text_bm25_lowvol_idx",
        *attention_shards,
        "timeline_events_search_text_bm25_attention_lowvol_idx",
        *agent_work_shards,
        "timeline_events_search_text_bm25_agent_work_lowvol_idx",
    }
    lowvol = bm25_indexes["timeline_events_search_text_bm25_lowvol_idx"].sql
    assert "WHERE adapter IN (" in lowvol, (
        "the low-volume bm25 index must be PARTIAL; a second full-corpus index "
        "doubles the most expensive index in the warehouse"
    )
    assert "'gmail_email'" not in lowvol and "'slack_message'" not in lowvol, (
        "high-volume adapters belong to the global index partition only"
    )
    for name in (*attention_shards, "timeline_events_search_text_bm25_attention_lowvol_idx"):
        attention = bm25_indexes[name].sql
        assert (
            f"WHERE priority IN ({postgres_module.SEARCH_TEXT_ATTENTION_PRIORITIES_SQL})"
            in attention
        ), f"{name} must be PARTIAL on the attention tiers, not a second full corpus"
    # The BIG attention partition is SHARDED (contract C6): an index-ordered
    # BM25 scan fetches its heap rows one at a time, so the 5,000-row pool was
    # one serial chain of random reads; one shard per worker makes it N chains.
    # Each shard deliberately carries NO adapter list. A predicate derived from
    # the adapter registry has to be rebuilt when that registry moves, and
    # rebuilding these is minutes of exclusive lock on a 40 GB table. The tiny
    # low-volume attention partition carries the list (it must, to be the
    # low-volume partition) and rebuilds in seconds.
    small = bm25_indexes["timeline_events_search_text_bm25_attention_lowvol_idx"]
    for shard, name in enumerate(attention_shards):
        big = bm25_indexes[name]
        assert "adapter" not in big.sql, (
            "a big attention shard must not carry the adapter registry in its predicate"
        )
        assert not big.rebuild_on_definition_change
        assert f"AND {postgres_module.search_text_pool_shard_sql('event_id', shard)}" in big.sql
        assert "CREATE INDEX CONCURRENTLY" in big.sql, (
            "a multi-minute build on the 40 GB timeline heap must not hold a write lock"
        )
    assert "adapter IN (" in small.sql
    assert small.rebuild_on_definition_change, (
        "a partial index whose predicate comes from the adapter registry must "
        "rebuild when the registry moves, or broad search goes down"
    )
    # The AGENT-WORK partitions (`self,background`, ~3.7% of rows) are argued in
    # SEARCH_TEXT_AGENT_WORK_PRIORITIES: the recommended prior-agent-work scope
    # otherwise walks the global index with a heap visit per candidate (14 s
    # cold on production, 2026-11-26). Same shape and shard rules as attention.
    agent_small = bm25_indexes["timeline_events_search_text_bm25_agent_work_lowvol_idx"]
    for shard, name in enumerate(agent_work_shards):
        agent_big = bm25_indexes[name]
        assert (
            f"WHERE priority IN ({postgres_module.SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL})"
            in agent_big.sql
        ), f"{name} must be PARTIAL on the agent-work tiers"
        assert "CREATE INDEX CONCURRENTLY" in agent_big.sql
        assert f"AND {postgres_module.search_text_pool_shard_sql('event_id', shard)}" in agent_big.sql
        assert "adapter" not in agent_big.sql and not agent_big.rebuild_on_definition_change
    assert (
        f"WHERE priority IN ({postgres_module.SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL})"
        in agent_small.sql
    )
    assert "CREATE INDEX CONCURRENTLY" in agent_small.sql
    assert "adapter IN (" in agent_small.sql and agent_small.rebuild_on_definition_change
    assert "'noise'" not in postgres_module.SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL
    # The unsharded big indexes they replace are retired, not left beside the
    # shards to be maintained on every timeline write -- but NOT through the
    # generic obsolete pass, which runs inside _ensure_indexes before the
    # function refresh while the old search_text() still names them.
    retired = set(postgres_module.POSTGRES_INDEXES_RETIRED_BY_SEARCH_FUNCTIONS)
    assert retired == {
        "timeline_events_search_text_bm25_attention_idx",
        "timeline_events_search_text_bm25_agent_work_idx",
    }
    assert not retired & {name for name, _table in postgres_module.POSTGRES_OBSOLETE_INDEXES}


def test_a_retired_search_index_outlives_every_function_that_names_it(
    warehouse: PostgresWarehouse,
) -> None:
    """The deploy order that would fail every search must not happen.

    The pre-shard search_text() names the unsharded attention index as a
    literal the planner folds on every call. If the index pass dropped it
    before CREATE OR REPLACE installed the new function, every search would
    raise "index ... does not exist" until the refresh ran -- or for as long
    as an older worker kept reinstalling the old function. So the index pass
    never drops it, and the post-refresh step drops it only once no function
    names it and every shard replacing it is valid.
    """
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")
    import personal_data_warehouse.postgres as postgres_module

    _ensure_all_table_groups(warehouse)
    schema = _physical_relation(warehouse, "timeline_events").schema
    table = _physical_relation(warehouse, "timeline_events")
    old = "timeline_events_search_text_bm25_attention_idx"

    def exists() -> bool:
        return bool(
            warehouse._query(
                "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = %s AND c.relname = %s",
                (schema, old),
            )
        )

    warehouse._command(f'CREATE INDEX {old} ON "{table.schema}"."{table.name}" (event_id)')
    # A function body that still names it, as the pre-shard search_text did.
    warehouse._command(
        f'CREATE FUNCTION "{schema}".old_search_probe() RETURNS text LANGUAGE plpgsql AS '
        f"$f$ BEGIN RETURN '{old}'; END $f$"
    )
    # The index pass (which runs before the function refresh) leaves it.
    warehouse._ensured_index_names.clear()
    warehouse._ensure_indexes(["timeline_events"])
    assert exists()
    # The post-refresh step leaves it while a function names it...
    warehouse._drop_indexes_retired_by_search_functions()
    assert exists()
    # ...and while a shard replacing it is not built.
    warehouse._command(f'DROP FUNCTION "{schema}".old_search_probe()')
    missing = postgres_module.SEARCH_TEXT_ATTENTION_SHARD_INDEXES[2]
    warehouse._command(f'DROP INDEX "{schema}".{missing}')
    warehouse._drop_indexes_retired_by_search_functions()
    assert exists()
    warehouse._ensured_index_names.discard(missing)
    warehouse._ensure_indexes(["timeline_events"])
    warehouse._drop_indexes_retired_by_search_functions()
    assert not exists()
    # And the full refresh path runs that step after the function refresh.
    source = inspect.getsource(postgres_module.PostgresWarehouse._ensure_search_views_if_possible)
    assert source.index("_ensure_search_views_if_possible_locked()") < source.index(
        "_drop_indexes_retired_by_search_functions()"
    ) < source.index("pg_advisory_unlock")


def test_the_scoped_pool_shards_fit_one_parallel_append() -> None:
    """Contract C6: every shard plus the low-volume partition gets its own process.

    PostgreSQL gives a Parallel Append of non-partial children
    fls(children) workers (add_paths_to_append_rel), plus the leader. Three
    shards and the low-volume partition are four children, three workers and
    the leader: one process each. A fourth shard would make five children and
    still three workers, so one process would run two scans back to back.
    """
    import personal_data_warehouse.postgres as postgres_module

    shards = postgres_module.SEARCH_TEXT_POOL_SHARDS
    children = shards + 1
    workers = children.bit_length()
    assert workers + 1 >= children, (shards, workers)
    assert shards >= 2
    assert shards * postgres_module.SEARCH_TEXT_POOL_SHARD_DEPTH >= postgres_module.SEARCH_TEXT_BROAD_POOL
    assert len(postgres_module.SEARCH_TEXT_POOL_PART_ATTENTION_HIGH_VOLUME_SHARDS) == shards
    assert len(postgres_module.SEARCH_TEXT_POOL_PART_AGENT_WORK_HIGH_VOLUME_SHARDS) == shards


def test_the_pool_shards_partition_every_event_exactly_once(warehouse: PostgresWarehouse) -> None:
    """Each event id lands in exactly one shard, including the int4 minimum hash.

    A row in no shard is invisible to a scoped search; one in two is pooled
    twice. The predicate masks the sign bit instead of calling abs(), which
    raises on hashtext()'s -2147483648 and would fail that row's INSERT.
    """
    import personal_data_warehouse.postgres as postgres_module

    shards = postgres_module.SEARCH_TEXT_POOL_SHARDS
    matches = " + ".join(
        f"({postgres_module.search_text_pool_shard_sql('e.event_id', k)})::int"
        for k in range(shards)
    )
    rows = warehouse._query(
        f"SELECT min({matches}), max({matches}), count(DISTINCT "
        f"((hashtext(e.event_id) & 2147483647) % {shards})) "
        "FROM (SELECT 'evt-' || g AS event_id FROM generate_series(1, 5000) AS g) AS e"
    )
    assert rows == [(1, 1, shards)]
    predicate = postgres_module.search_text_pool_shard_sql("x", 0)
    assert "abs(" not in predicate and "& 2147483647" in predicate


def test_search_text_only_references_defined_bm25_indexes() -> None:
    import personal_data_warehouse.postgres as postgres_module

    defined = {
        ix.name
        for ix in postgres_module.POSTGRES_INDEXES
        if getattr(ix, "requires_pg_textsearch", False)
    }
    referenced = _search_text_index_names()
    assert referenced, "expected search_text() to reference bm25 indexes"
    undefined = sorted(referenced - defined)
    assert not undefined, f"search_text() references undefined bm25 indexes: {undefined}"


def test_search_text_caps_per_branch_topk_for_broad_search() -> None:
    # The score column recomputes the bm25 operator per returned row (the one
    # form correct on every corpus size: a non-match scores 0). Its cost is
    # rows x tokenize(text), so on the huge Google-Drive/attachment-content
    # branches scoring max_results (50) multi-kB docs is the dominant query
    # latency. A broad (unscoped) search never needs that depth — the merge keeps
    # only each source's top-floor plus a global fill — so the function must cap
    # each branch's top-k for broad searches (SEARCH_TEXT_BROAD_PER_BRANCH_CAP)
    # while leaving a scoped (sources => ARRAY[...]) search at full max_results.
    sql = _search_text_function_sql()
    assert "per_branch_limit" in sql and "WHEN sources IS NULL THEN least(per_source," in sql, (
        "search_text() must cap each branch's top-k for broad (unscoped) searches "
        "via per_branch_limit = least(per_source, SEARCH_TEXT_BROAD_PER_BRANCH_CAP)"
    )
    assert "query, per_branch_limit" in sql, (
        "each branch's EXECUTE must use per_branch_limit (the broad cap), not the "
        "full per_source, as its LIMIT"
    )
    # The score must be the operator recompute, NOT bm25_get_current_score():
    # that helper returns a garbage constant whenever the planner doesn't run a
    # bm25 index scan (small/new tables or any join above the scan), which leaks
    # wrong scores silently — the failure class this function exists to avoid.
    assert "bm25_get_current_score" not in sql, (
        "@search_text() must not use bm25_get_current_score() (unreliable off the "
        "index-scan path); recompute the bm25 operator in the SELECT list instead"
    )


def test_search_text_merge_guarantees_per_source_floor() -> None:
    # A flat global `ORDER BY score LIMIT` can bury a low-volume source (one
    # matching contact card / Drive doc) under a high-volume one (dozens of
    # gmail/slack hits). The merge must rank within each source and guarantee
    # every source's top-N hits ahead of the global cut.
    sql = _search_text_function_sql()
    assert "row_number() OVER (" in sql and "PARTITION BY h.source" in sql, (
        "search_text() merge must rank hits per source with "
        "row_number() OVER (PARTITION BY source ...)"
    )
    assert "src_rank >" in sql, (
        "search_text() merge must order a per-source floor (src_rank > N) ahead "
        "of the global score fill"
    )


def test_search_text_pushes_since_into_branches() -> None:
    # `since` used to be applied only after every branch had already collected
    # (and scored) its top-k over all time, so a tightly time-scoped search paid
    # full-corpus cost and could return zero rows despite in-window matches
    # existing below the all-time top-k. Each branch must filter before ranking.
    sql = _search_text_function_sql()
    assert "%3$L::timestamptz IS NULL OR t.occurred_at >= %3$L::timestamptz" in sql, (
        "@search_text() branches must push the `since` bound into the branch WHERE"
    )
    assert "query, per_branch_limit, since" in sql, (
        "each branch's EXECUTE must pass `since` as the third format argument"
    )


def test_search_functions_clamp_max_results() -> None:
    # Broad overfetch (max_results 500-1000) followed by client-side filtering
    # was one of the dominant slow-query families; both search functions clamp
    # to a hard ceiling instead of silently accepting any depth.
    import personal_data_warehouse.postgres as postgres_module

    sql = _search_text_function_sql()
    clamp = (
        "least(greatest(coalesce(max_results, 50), 1), "
        f"{postgres_module.SEARCH_TEXT_MAX_RESULTS_CAP})"
    )
    assert sql.count(clamp) >= 2, (
        "both search_text() and search_text_exact() must clamp max_results to "
        "SEARCH_TEXT_MAX_RESULTS_CAP"
    )


def _search_text_exact_sql() -> str:
    sql = _search_text_function_sql()
    marker = "CREATE OR REPLACE FUNCTION @search_text_exact("
    assert marker in sql, "expected search_text_exact() to be generated alongside search_text()"
    return sql.split(marker, 1)[1]


def test_search_text_exact_uses_trigram_ilike_not_bm25() -> None:
    # Exact/substring search is the trigram index's job: one indexed scan over
    # the same timeline document ranked search uses, ordered by recency. Going
    # through BM25 here would re-introduce the overfetch-and-post-filter
    # pattern this function exists to remove.
    sql = _search_text_exact_sql()
    assert "t.search_text ~* %1$L" in sql
    assert "to_bm25query" not in sql
    assert "ORDER BY t.occurred_at DESC" in sql


def test_search_text_exact_escapes_like_wildcards() -> None:
    sql = _search_text_exact_sql()
    assert (
        r"regexp_replace(needle, '([\\^$.*+?()\[\]{}|])', '\\\&', 'g')" in sql
    ), "search_text_exact() must escape regex metacharacters so needles are literal"


def test_search_text_exact_rejects_short_needles_and_unknown_sources() -> None:
    sql = _search_text_exact_sql()
    assert "at least 3 characters" in sql
    assert "unknown source" in sql


def test_search_text_exact_windows_preview_around_the_match() -> None:
    # A preview cut from the head of a large document (full transcripts, Drive
    # extracts) routinely misses the matched text, which is exactly what pushed
    # agents back to raw-table scans. The preview must be windowed around the
    # first match position instead.
    sql = _search_text_exact_sql()
    assert "position(lower(%1$L) IN ld.lowdoc)" in sql


def test_search_text_exact_source_tokens_match_ranked_search() -> None:
    # Both functions must accept the same `sources` vocabulary, discoverable
    # via search_text_sources(); drift between them would make the documented
    # "ranked -> exact" escalation path error on valid tokens.
    import re

    sql = _search_text_exact_sql()
    match = re.search(r"JOIN \(VALUES (.*?)\) AS map\(adapter, source\)", sql, re.DOTALL)
    assert match, "expected search_text_exact() to map adapters to source tokens"
    tokens = set(re.findall(r"\('[a-z0-9_]+', '([a-z0-9_]+)'\)", match.group(1)))
    assert tokens == set(_search_text_branch_source_labels())


def test_search_text_alter_pins_search_path_for_both_functions() -> None:
    import personal_data_warehouse.postgres as postgres_module

    class _Stub:
        def _search_path_sql(self) -> str:
            return "SET search_path TO pdw_x, public"

        def physical_schema_name(self, schema: str) -> str:
            return schema

        _object_schema = postgres_module.PostgresWarehouse._object_schema

    # The ALTER names the function by its FULL argument list. Adding a
    # parameter without updating it here would leave the search_path pin on a
    # signature that no longer exists -- the exact shape of the 16-day
    # silent-zero outage, except the ALTER would now fail loudly instead.
    sql = postgres_module.PostgresWarehouse._search_text_alter_sql(_Stub())  # type: ignore[arg-type]
    assert '"search_text"(text, integer, text[], timestamptz, text[])' in sql
    assert '"search_text_exact"(text, integer, text[], timestamptz, text[])' in sql


def test_search_text_ranks_across_sources_via_bm25(warehouse: PostgresWarehouse) -> None:
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    # search_text() uses the explicit to_bm25query('q', 'index_name') form plus the
    # public-schema bm25 helpers; the schema-isolated test connection keeps public on
    # the canonical multi-schema search_path for them to resolve.
    warehouse._set_search_path()

    # Guard: every bm25 index search_text() names via to_bm25query must actually be
    # built. _ensure_indexes swallows DDL errors, so a missing/typo'd index would
    # otherwise only blow up (UndefinedObject) when the function is called.
    referenced = _search_text_index_names()
    built = {
        row[0]
        for row in warehouse._query(
            "SELECT indexname FROM pg_indexes WHERE schemaname = ANY(%s)",
            (warehouse.physical_schema_names(include_hidden=True),),
        )
    }
    missing = sorted(name for name in referenced if name not in built)
    assert not missing, f"search_text() references bm25 indexes that were not built: {missing}"

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=message_datetime,
                text="planning the zanzibar rollout schedule",
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.2",
                message_datetime=message_datetime,
                text="lunch plans for friday",
            ),
        ]
    )
    warehouse.insert_messages(
        [_message_row(message_id="m1", subject="zanzibar kickoff", labels=["INBOX"], sync_version=1)]
    )

    # A downloaded WhatsApp media blob whose agent enrichment text mentions the
    # query term must surface through the parent timeline message's search_text.
    from personal_data_warehouse.schema import (
        APPLE_MESSAGE_ATTACHMENT_COLUMNS,
        APPLE_MESSAGE_COLUMNS,
        ATTACHMENT_ENRICHMENT_COLUMNS,
        WHATSAPP_MEDIA_ITEM_COLUMNS,
        WHATSAPP_MESSAGE_COLUMNS,
    )

    warehouse.insert_whatsapp_messages(
        [
            _default_row(
                WHATSAPP_MESSAGE_COLUMNS,
                account="zach@example.com",
                chat_id="chat-1",
                message_id="wamid-1",
                body_text="",
                message_at=message_datetime,
                ingested_at=message_datetime,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_whatsapp_media_items(
        [
            _default_row(
                WHATSAPP_MEDIA_ITEM_COLUMNS,
                account="zach@example.com",
                chat_id="chat-1",
                message_id="wamid-1",
                media_type="image",
                filename="poster.jpg",
                mime_type="image/jpeg",
                content_sha256="wa-zan-sha",
                is_missing=0,
                message_at=message_datetime,
                ingested_at=message_datetime,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_attachment_enrichments(
        [
            _default_row(
                ATTACHMENT_ENRICHMENT_COLUMNS,
                content_sha256="wa-zan-sha",
                ai_provider="agent_codex",
                ai_model="",
                ai_prompt_version="whatsapp-media-agent-v1",
                text="zanzibar rollout launch poster",
                text_extraction_status="agent_ok",
                updated_at=message_datetime,
                sync_version=1,
            )
        ]
    )

    # An iMessage attachment whose agent enrichment text mentions the query term
    # (either vision-OCR'd or a cleaned-up audio transcript - both land in the
    # same shared table) must surface through the parent timeline message.
    warehouse.insert_apple_messages(
        [
            _default_row(
                APPLE_MESSAGE_COLUMNS,
                account="user@example.test",
                message_id="imsg-1",
                body_text="",
                message_at=message_datetime,
                ingested_at=message_datetime,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_apple_message_attachments(
        [
            _default_row(
                APPLE_MESSAGE_ATTACHMENT_COLUMNS,
                account="user@example.test",
                attachment_id="att-1",
                message_id="imsg-1",
                filename="zanzibar_photo.heic",
                mime_type="image/heic",
                content_sha256="im-zan-sha",
                is_missing=0,
                created_at=message_datetime,
                start_at=message_datetime,
                ingested_at=message_datetime,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_attachment_enrichments(
        [
            _default_row(
                ATTACHMENT_ENRICHMENT_COLUMNS,
                content_sha256="im-zan-sha",
                ai_provider="agent_codex",
                ai_model="",
                ai_prompt_version="apple-messages-attachment-agent-v1",
                text="zanzibar rollout launch photo",
                text_extraction_status="agent_ok",
                updated_at=message_datetime,
                sync_version=1,
            )
        ]
    )

    _sync_timeline(warehouse)

    # BM25 non-matches score 0; matches score negative. Isolate matches with score < 0
    # so the assertions hold regardless of how few total rows the fixture has.
    matched = warehouse._query(
        "SELECT source, subsource, ref FROM @search_text('zanzibar rollout', 20) WHERE score < 0"
    )
    matched_sources = {(row[0], row[1]) for row in matched}
    matched_refs = {row[2] for row in matched}
    assert ("slack", "message") in matched_sources
    assert ("gmail", "email") in matched_sources
    assert ("whatsapp", "message") in matched_sources
    assert ("imessage", "message") in matched_sources
    assert any(ref.endswith("100.1") for ref in matched_refs)  # the zanzibar slack message
    assert any(ref == "whatsapp_message:zach@example.com|chat-1|wamid-1" for ref in matched_refs)
    assert any(ref == "apple_message:user@example.test|imsg-1" for ref in matched_refs)
    assert all("100.2" not in ref for ref in matched_refs)  # the unrelated lunch message

    # sources filter restricts the fan-out.
    gmail_only = warehouse._query(
        "SELECT DISTINCT source FROM @search_text('zanzibar', 20, ARRAY['gmail']) WHERE score < 0"
    )
    assert gmail_only == [("gmail",)]

    # since filter excludes rows dated before the cutoff (fixtures are 2026-05-19).
    after_cutoff = warehouse._query(
        "SELECT count(*) FROM @search_text('zanzibar', 20, NULL, '2027-01-01'::timestamptz) WHERE score < 0"
    )
    assert after_cutoff == [(0,)]

    # search_text() must run on the read-only query surface (the MCP/CLI tool is
    # read-only), so it may not do DDL/DML at call time. Run it under a genuine
    # read-only transaction and assert it still returns the matches.
    warehouse._command("SET default_transaction_read_only = on")
    try:
        read_only = warehouse._query(
            "SELECT source, subsource FROM @search_text('zanzibar rollout', 20) WHERE score < 0"
        )
    finally:
        warehouse._command("SET default_transaction_read_only = off")
    read_only_sources = {(row[0], row[1]) for row in read_only}
    assert ("slack", "message") in read_only_sources
    assert ("gmail", "email") in read_only_sources

    # Legacy source-table BM25 indexes are no longer part of the general search
    # path. Dropping any leftovers must leave timeline search intact.
    warehouse._command("DROP INDEX IF EXISTS apple_voice_memos_title_bm25_idx")
    warehouse._command("DROP INDEX IF EXISTS contact_cards_name_bm25_idx")
    survived = warehouse._query(
        "SELECT source, subsource FROM @search_text('zanzibar rollout', 20) WHERE score < 0"
    )
    survived_sources = {(row[0], row[1]) for row in survived}
    assert ("slack", "message") in survived_sources
    assert ("gmail", "email") in survived_sources


def test_search_text_sources_lists_accepted_filter_tokens(warehouse: PostgresWarehouse) -> None:
    # search_text_sources() must return, on the read-only query surface, exactly
    # the tokens search_text()'s `sources` filter accepts — the discoverable
    # source of truth for the terse labels (note/transcript/agent_session/...).
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    expected = sorted(set(_search_text_branch_source_labels()))
    assert expected, "expected search_text() to declare branch source labels"

    # The MCP/CLI tool is read-only, so search_text_sources() must run under a
    # genuine read-only transaction (no DDL/DML at call time).
    warehouse._command("SET default_transaction_read_only = on")
    try:
        rows = warehouse._query("SELECT source FROM @search_text_sources() ORDER BY source")
    finally:
        warehouse._command("SET default_transaction_read_only = off")
    assert [row[0] for row in rows] == expected

    # Every label search_text_sources() advertises must actually be a token
    # search_text()'s sources filter recognizes (i.e. it does not skip every
    # branch and return nothing for a label it claims to accept). Use a term that
    # cannot match real fixtures so the branch executes but the assertion is about
    # the function compiling/accepting the token, not about hit counts.
    for label in expected:
        warehouse._query(
            "SELECT count(*) FROM @search_text('zzqqxx', 5, ARRAY[%s])",
            (label,),
        )


def test_search_text_rejects_unknown_source_tokens(warehouse: PostgresWarehouse) -> None:
    # An unknown `sources` token must RAISE (pointing the caller at
    # search_text_sources()), NOT silently return nothing. The accepted tokens
    # are terse and differ from some table/source names; the recurring wrong
    # guesses ('apple_messages', 'voice_memos', ...) resolve through
    # SEARCH_SOURCE_ALIASES instead of erroring, but anything outside the alias
    # map and the canonical tokens must stay loud: a silent empty result reads
    # as "nothing matched" and yields confident wrong answers.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    with pytest.raises(psycopg2.Error, match="unknown source"):
        warehouse._query("SELECT * FROM @search_text('zzqqxx', 5, ARRAY['file_attachment'])")

    # A mix of one valid and one invalid token still raises (no partial silent
    # drop of the unknown one).
    with pytest.raises(psycopg2.Error, match="unknown source"):
        warehouse._query("SELECT * FROM @search_text('zzqqxx', 5, ARRAY['imessage', 'bogus'])")

    # A valid token is unaffected.
    warehouse._query("SELECT count(*) FROM @search_text('zzqqxx', 5, ARRAY['imessage'])")


def test_search_source_aliases_are_disjoint_from_canonical_tokens() -> None:
    # Every alias must map onto a canonical token and never shadow one:
    # a key that equals a canonical token would silently rewrite a valid
    # request, and a value outside the token set would raise at call time.
    import personal_data_warehouse.postgres as postgres_module

    tokens = {source for source, _, _ in postgres_module.SEARCH_SOURCE_DEFS}
    aliases = postgres_module.SEARCH_SOURCE_ALIASES
    assert not set(aliases) & tokens, "aliases must not shadow canonical tokens"
    assert set(aliases.values()) <= tokens, "every alias must resolve to a canonical token"


def test_search_text_accepts_source_aliases(warehouse: PostgresWarehouse) -> None:
    # Production sessions guess warehouse-familiar names ('apple_messages',
    # 'voice_memos', 'contacts') for the terse source tokens over and over.
    # Both search functions resolve those aliases instead of round-tripping a
    # RAISE at the caller.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    for alias in ("apple_messages", "voice_memos", "contacts", "drive", "whoop_sleep"):
        warehouse._query("SELECT count(*) FROM @search_text('zzqqxx', 5, ARRAY[%s])", (alias,))
        warehouse._query(
            "SELECT count(*) FROM @search_text_exact('zzqqxx', 5, ARRAY[%s])", (alias,)
        )

    # Aliased and canonical requests hit the same branch.
    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=message_datetime,
                text="quokka sighting on the wallaby trail",
            )
        ]
    )
    _sync_timeline(warehouse)
    canonical = warehouse._query(
        "SELECT ref FROM @search_text('quokka', 5, ARRAY['slack']) WHERE score < 0"
    )
    assert canonical, "expected the canonical token to match the fixture"


def test_search_text_exact_finds_literal_phrases(warehouse: PostgresWarehouse) -> None:
    # The exact-search half of the timeline layer: a literal substring over the
    # same search document ranked search uses, served by the trigram index.
    # This is the supported replacement for raw-table ILIKE scans and for the
    # "overfetch search_text() then outer-ILIKE the preview" pattern.
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=message_datetime,
                text="deploy pin: rollout-cadence-7g4 approved for friday",
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.2",
                message_datetime=message_datetime,
                text="lunch plans for friday",
            ),
        ]
    )
    _sync_timeline(warehouse)

    rows = warehouse._query(
        "SELECT source, ref, text, score FROM @search_text_exact(%s, 10)",
        ("rollout-cadence-7g4",),
    )
    assert [row[0] for row in rows] == ["slack"]
    assert "rollout-cadence-7g4" in rows[0][2]

    # A needle that only matches as a BM25 stem, not a literal substring, must
    # not match: this function is exact.
    assert warehouse._query("SELECT * FROM @search_text_exact('rollout-cadence-9z9', 10)") == []

    # The sources filter uses the same tokens as ranked search.
    assert (
        warehouse._query(
            "SELECT * FROM @search_text_exact(%s, 10, sources => ARRAY['gmail'])",
            ("rollout-cadence-7g4",),
        )
        == []
    )
    with pytest.raises(psycopg2.Error, match="unknown source"):
        warehouse._query("SELECT * FROM @search_text_exact('zzqqxx', 5, ARRAY['file_attachment'])")

    # LIKE wildcards in the needle are literal characters, not patterns.
    assert warehouse._query("SELECT * FROM @search_text_exact('roll%cadence', 10)") == []

    # Needles below trigram length raise loudly instead of degrading to a scan.
    with pytest.raises(psycopg2.Error, match="at least 3 characters"):
        warehouse._query("SELECT * FROM @search_text_exact('ab', 5)")

    # `since` bounds results.
    assert (
        warehouse._query(
            "SELECT * FROM @search_text_exact(%s, 10, since => %s)",
            ("rollout-cadence-7g4", datetime(2026, 6, 1, tzinfo=UTC)),
        )
        == []
    )


def test_search_text_exact_matches_number_format_variants(warehouse: PostgresWarehouse) -> None:
    # Agents paste machine tokens in whatever format the copy source used and
    # then probe variants by hand ('1,234.56' AND '1234.56'; full phone AND
    # fragments — both observed in production sessions). Exact search matches
    # deterministic formatting variants of the needle in one call: thousands
    # separators both ways, and phone punctuation stripped.
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=message_datetime,
                text="invoice total came to 1,234.56 for the venue",
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.2",
                message_datetime=message_datetime,
                text="wire exactly 2716.09 by friday",
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.3",
                message_datetime=message_datetime,
                text="text me at +14155550100 when you land",
            ),
        ]
    )
    _sync_timeline(warehouse)

    # Needle without separators finds the comma-formatted document.
    rows = warehouse._query("SELECT text FROM @search_text_exact('1234.56', 10)")
    assert len(rows) == 1 and "1,234.56" in rows[0][0]
    # Needle with separators finds the plain document.
    rows = warehouse._query("SELECT text FROM @search_text_exact('2,716.09', 10)")
    assert len(rows) == 1 and "2716.09" in rows[0][0]
    # Phone punctuation in the needle is stripped to a digits-only variant.
    rows = warehouse._query("SELECT text FROM @search_text_exact('(415) 555-0100', 10)")
    assert len(rows) == 1 and "+14155550100" in rows[0][0]
    # The verbatim needle still matches exactly.
    rows = warehouse._query("SELECT text FROM @search_text_exact('1,234.56', 10)")
    assert len(rows) == 1 and "1,234.56" in rows[0][0]

    # Contact cards additionally index digits-only phone variants, so ANY
    # formatting of a stored number matches — not just the app's display form.
    warehouse.insert_contact_cards(
        [
            _contact_card_row(
                card_id="card-ph",
                display_name="Phone Fixture",
                sync_version=1,
                primary_phone="+1 (415) 555-0199",
                phones=[{"value": "+1 (415) 555-0199"}],
            )
        ]
    )
    _sync_timeline(warehouse)
    rows = warehouse._query(
        "SELECT text FROM @search_text_exact('415-555-0199', 10, ARRAY['contact'])"
    )
    assert len(rows) == 1 and "Phone Fixture" in rows[0][0]


def test_search_text_exact_priority_scope_uses_partial_trigram_index_without_rechecking_noise(
    warehouse: PostgresWarehouse,
) -> None:
    """A priority-scoped exact search must use the partial trigram index so it
    never fetches or detoasts noise rows for regex recheck (contract C6)."""
    warehouse.ensure_timeline_tables()
    warehouse._ensure_search_views_if_possible()

    # Both partial trigram indexes must exist alongside the global one.
    index_names = {
        row[0]
        for row in warehouse._query(
            """
            SELECT indexname
            FROM pg_indexes
            WHERE schemaname = %s AND tablename = 'events'
            """,
            (warehouse.physical_schema_name("timeline"),),
        )
    }
    assert "timeline_events_search_text_trgm_attention_idx" in index_names
    assert "timeline_events_search_text_trgm_agent_work_idx" in index_names

    # Seed 500 noise rows with the needle, 500 unrelated attention rows (so the
    # btree priority index does not look cheaper than the partial trigram index),
    # and 4 matching attention/background rows.
    needle = "exact-trgm-needle-7741"
    warehouse._command(
        """
        INSERT INTO @timeline_events
            (adapter, event_id, occurred_at, source, kind, priority, search_text, metadata)
        SELECT
            'slack_message',
            'noise-' || g,
            timestamptz '2026-01-01 00:00:00+00' + make_interval(secs => g),
            'slack',
            'message',
            'noise'::@timeline_priority,
            'bulk chatter ' || %s || ' row ' || g,
            '{}'::jsonb
        FROM generate_series(1, 500) AS g
        """,
        (needle,),
    )
    warehouse._command(
        """
        INSERT INTO @timeline_events
            (adapter, event_id, occurred_at, source, kind, priority, search_text, metadata)
        SELECT
            'gmail_email',
            'att-other-' || g,
            timestamptz '2026-01-01 00:00:00+00' + make_interval(secs => g),
            'gmail',
            'email',
            'direct'::@timeline_priority,
            'unrelated correspondence number ' || g,
            '{}'::jsonb
        FROM generate_series(1, 500) AS g
        """
    )
    for event_id, prio in (
        ("att-self", "self"),
        ("att-direct", "direct"),
        ("att-cc", "cc"),
        ("bg-1", "background"),
    ):
        warehouse._command(
            """
            INSERT INTO @timeline_events
                (adapter, event_id, occurred_at, source, kind, priority, search_text, metadata)
            VALUES (
                'gmail_email', %s, timestamptz '2026-01-02 00:00:00+00',
                'gmail', 'email', %s::@timeline_priority,
                'important note ' || %s, '{}'::jsonb
            )
            """,
            (event_id, prio, needle),
        )
    warehouse._command("VACUUM ANALYZE @timeline_events")

    # Under Stage 2's scan settings, an attention-scoped literal predicate must
    # pick the partial attention trigram index and never inspect the 500 noise rows.
    with warehouse._connection.cursor() as cursor:
        cursor.execute("BEGIN")
        try:
            cursor.execute("SET LOCAL enable_seqscan = off")
            cursor.execute("SET LOCAL enable_indexscan = off")
            cursor.execute("SET LOCAL cpu_operator_cost = 1")
            cursor.execute(
                warehouse._expand_relations(
                    f"""
                    EXPLAIN (ANALYZE, FORMAT JSON)
                    SELECT t.ctid
                    FROM @timeline_events t
                    WHERE t.search_text ~* 'exact-trgm-needle-7741'
                      AND t.search_text != ''
                      AND t.priority IN ('self', 'direct', 'cc')
                      AND t.priority::text = ANY (ARRAY['self', 'direct', 'cc'])
                    LIMIT 2001
                    """
                )
            )
            plan_json = cursor.fetchone()[0]
        finally:
            cursor.execute("ROLLBACK")

    plan_text = json.dumps(plan_json)
    assert "timeline_events_search_text_trgm_attention_idx" in plan_text

    def _walk(node: dict) -> list[dict]:
        out = [node]
        for child in node.get("Plans", []):
            out.extend(_walk(child))
        return out

    nodes = _walk(plan_json[0]["Plan"])
    bitmap_index_scans = [n for n in nodes if n.get("Node Type") == "Bitmap Index Scan"]
    assert bitmap_index_scans, plan_text
    # Only the 3 attention rows should emerge from the partial index, never the 500 noise rows.
    assert bitmap_index_scans[0]["Actual Rows"] == 3, plan_text

    # End-to-end search_text_exact respects exact subset filters.
    att_refs = {
        r[0]
        for r in warehouse._query(
            "SELECT ref FROM @search_text_exact(%s, 10, priorities => ARRAY['self','direct','cc'])",
            (needle,),
        )
    }
    assert att_refs == {"gmail_email:att-self", "gmail_email:att-direct", "gmail_email:att-cc"}

    self_refs = {
        r[0]
        for r in warehouse._query(
            "SELECT ref FROM @search_text_exact(%s, 10, priorities => ARRAY['self'])",
            (needle,),
        )
    }
    assert self_refs == {"gmail_email:att-self"}

    bg_refs = {
        r[0]
        for r in warehouse._query(
            "SELECT ref FROM @search_text_exact(%s, 10, priorities => ARRAY['self','background'])",
            (needle,),
        )
    }
    assert bg_refs == {"gmail_email:att-self", "gmail_email:bg-1"}


def test_every_python_postgres_connect_sets_application_name() -> None:
    """Every psycopg/psycopg2.connect() call under src/ must set application_name
    so Postgres connections can always be attributed in pg_stat_activity."""
    import ast
    from pathlib import Path

    src_root = Path(__file__).resolve().parents[1] / "src"
    offenders: list[str] = []
    for path in sorted(src_root.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if (
                isinstance(func, ast.Attribute)
                and func.attr == "connect"
                and isinstance(func.value, ast.Name)
                and func.value.id in {"psycopg2", "psycopg"}
            ):
                kw_names = {kw.arg for kw in node.keywords if kw.arg is not None}
                if "application_name" not in kw_names:
                    rel = path.relative_to(src_root.parent)
                    offenders.append(f"{rel}:{node.lineno}")
    assert not offenders, (
        "psycopg/psycopg2.connect() calls missing application_name:\n  "
        + "\n  ".join(offenders)
    )


def test_search_text_broad_scores_are_the_real_operator_score_on_a_small_corpus(
    warehouse: PostgresWarehouse,
) -> None:
    """A broad hit's score must be the bm25 operator's own number, on ANY corpus.

    The broad pool no longer carries a per-row score -- it carries the scan
    ordinal, and only the few candidates that survive the per-source floor are
    scored. Two things have to stay true for that to be a pure speed change,
    and this test is deliberately run against a TINY corpus, which is where the
    tempting shortcut (`bm25_get_current_score()`, banned by
    test_search_text_scores_with_the_bm25_operator_not_the_scan_helper) returns
    a garbage constant instead of failing:

    * every reported score equals an independent recompute of the operator for
      that exact row, and the scores are not all the same value; and
    * within a source, the returned order is score order -- which is the
      assumption that lets the ordinal stand in for the score.
    """
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id="C1", conversation_type="private_channel", sync_version=1
            )
        ]
    )
    # Documents chosen so their BM25 scores genuinely differ: term frequency
    # falls and document length rises down the list. A constant-score bug
    # cannot survive rows whose true scores are this far apart.
    filler = " ".join(f"unrelatedword{n}" for n in range(120))
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts=f"200.{index}",
                message_datetime=message_datetime,
                text=text,
            )
            for index, text in enumerate(
                [
                    "zanzibar zanzibar zanzibar zanzibar rollout rollout",
                    "zanzibar zanzibar rollout",
                    "zanzibar rollout schedule",
                    "zanzibar schedule",
                    f"zanzibar rollout {filler}",
                    "friday lunch plans",
                ]
            )
        ]
    )
    # ...and a low-volume source too, so the cross-partition merge is exercised
    # rather than one partition's ordering standing in for the whole answer.
    warehouse.insert_contact_cards(
        [
            _contact_card_row(
                card_id="card-zan-1", display_name="Zanzibar Rollout Person", sync_version=1
            ),
            _contact_card_row(
                card_id="card-zan-2", display_name="Zanzibar Person", sync_version=1
            ),
        ]
    )
    _sync_timeline(warehouse)

    hits = warehouse._query(
        "SELECT source, ref, score FROM @search_text('zanzibar rollout', 20)"
    )
    assert len(hits) >= 5, f"expected the fixture corpus to produce hits, got {hits}"
    assert all(score < 0 for _, _, score in hits), (
        "a BM25 hit scores negative; a non-negative score means the merge "
        "returned a document the scan never matched"
    )
    assert len({score for _, _, score in hits}) > 1, (
        "every hit carrying the same score is the signature of a scan-state "
        "helper standing in for the operator"
    )

    # Independent recompute, through the same index the row's pool partition
    # was scanned with. Equality here is what proves the reported score is the
    # operator's own value and not an artifact of how the row was fetched.
    import personal_data_warehouse.postgres as postgres_module

    for _, ref, score in hits:
        adapter, event_id = ref.split(":", 1)
        if adapter in SEARCH_TEXT_LOW_VOLUME_ADAPTERS:
            index_name = "timeline_events_search_text_bm25_lowvol_idx"
        else:
            [(shard,)] = warehouse._query(
                f"SELECT mod(hashtext(%s) & 2147483647, {postgres_module.SEARCH_TEXT_POOL_SHARDS})",
                (event_id,),
            )
            index_name = postgres_module.SEARCH_TEXT_GLOBAL_SHARD_INDEXES[int(shard)]
        expected = warehouse._query(
            "SELECT (t.search_text <@> to_bm25query(%s, '" + index_name + "'))::real "
            "FROM @timeline_events t WHERE t.adapter = %s AND t.event_id = %s",
            ("zanzibar rollout", adapter, event_id),
        )
        assert expected and expected[0][0] == score, (
            f"{ref} was reported with score {score} but the bm25 operator "
            f"scores it {expected}"
        )

    # Within one source the output order must be score order. It is produced
    # from the scan ORDINAL, so this is the assertion that fails if the ordinal
    # ever stops tracking the score.
    for source in {source for source, _, _ in hits}:
        scores = [score for hit_source, _, score in hits if hit_source == source]
        assert scores == sorted(scores), (
            f"{source} hits came back out of score order: {scores}"
        )
        assert len(scores) >= 1


def test_search_text_broad_and_scoped_agree_on_a_source_ordering(
    warehouse: PostgresWarehouse,
) -> None:
    """One source, two code paths, one answer.

    The scoped path still scores every branch row with the operator; the broad
    path ranks by scan ordinal and scores only the survivors. If the ordinal
    were not the score order, these two would disagree about the same source --
    silently, because both return plausible-looking hits.
    """
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id="C1", conversation_type="private_channel", sync_version=1
            )
        ]
    )
    filler = " ".join(f"unrelatedword{n}" for n in range(80))
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts=f"300.{index}",
                message_datetime=message_datetime,
                text=text,
            )
            for index, text in enumerate(
                [
                    "quokka quokka quokka migration migration",
                    "quokka migration plan",
                    "quokka migration",
                    f"quokka migration {filler}",
                    "quokka",
                ]
            )
        ]
    )
    _sync_timeline(warehouse)

    broad = [
        (ref, score)
        for source, ref, score in warehouse._query(
            "SELECT source, ref, score FROM @search_text('quokka migration', 20)"
        )
        if source == "slack"
    ]
    scoped = [
        (ref, score)
        for ref, score in warehouse._query(
            "SELECT ref, score FROM @search_text('quokka migration', 20, ARRAY['slack'])"
        )
    ]
    assert broad, "the broad path returned no slack hits for the fixture corpus"
    # The broad path caps each source at SEARCH_TEXT_BROAD_PER_BRANCH_CAP-ish
    # depth via the floor + global fill, so compare the prefix they share.
    depth = min(len(broad), len(scoped))
    assert depth >= 3
    assert broad[:depth] == scoped[:depth], (
        "the ordinal-ranked broad path and the score-ranked scoped path "
        f"disagree: broad={broad[:depth]} scoped={scoped[:depth]}"
    )


def test_search_text_hits_carry_drilldown_columns(warehouse: PostgresWarehouse) -> None:
    # A hit must terminate in one hop: its time column is occurred_at, the
    # same name as timeline.events' (one name, so an agent copying a column
    # list between the two never hits a 42703), and title/source_table/
    # source_pk point straight at the source row without the intermediate
    # timeline.events lookup.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=message_datetime,
                text="planning the zanzibar rollout schedule",
            )
        ]
    )
    _sync_timeline(warehouse)

    rows = warehouse._query(
        "SELECT occurred_at, title, source_table, source_pk"
        " FROM @search_text('zanzibar', 10) WHERE score < 0"
    )
    assert rows, "expected a ranked hit"
    occurred_at, title, source_table, source_pk = rows[0]
    assert occurred_at == message_datetime
    assert source_table == "slack_messages"
    assert source_pk and "conversation_id" in source_pk
    assert title is not None

    exact_rows = warehouse._query(
        "SELECT occurred_at, source_table, source_pk"
        " FROM @search_text_exact('zanzibar rollout', 10)"
    )
    assert exact_rows and exact_rows[0][0] == message_datetime
    assert exact_rows[0][1] == "slack_messages"
    hit_columns = {
        row[0]
        for row in warehouse._query(
            "SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0",
            (warehouse.sql_relation("search_text_hit"),),
        )
    }
    assert "occurred_at" in hit_columns and "event_ts" not in hit_columns


def test_search_text_windows_ranked_preview_around_match(warehouse: PostgresWarehouse) -> None:
    # The ranked preview must be windowed around the first query-term match,
    # not cut from the head of the document: a head cut routinely misses the
    # matched span in large documents, which made true hits read as false
    # positives (and was already fixed for search_text_exact).
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    filler = " ".join(f"filler{i}" for i in range(2500))  # far past the preview cap
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=message_datetime,
                text=f"{filler} the xylocarp shipment arrives tuesday",
            )
        ]
    )
    _sync_timeline(warehouse)

    rows = warehouse._query("SELECT text FROM @search_text('xylocarp', 10) WHERE score < 0")
    assert rows, "expected a ranked hit on the long document"
    assert "xylocarp" in rows[0][0], (
        "ranked preview must include the matched span, not the head of the document"
    )


def test_search_text_raises_when_every_branch_fails(warehouse: PostgresWarehouse) -> None:
    # A broken search layer must be loud. The per-branch guard may degrade a
    # PARTIAL failure (mid-deploy index build) to a WARNING, but when the scan
    # cannot run at all there are no results to degrade to — returning an empty
    # set here is exactly the silent-outage mode that went unnoticed for 16
    # days.
    #
    # The assertion deliberately does NOT pin the old "every source branch
    # failed" wording. A broad search no longer fans out per source; it pools
    # two index-ordered scans, so a missing index now surfaces as the raw
    # undefined-object error instead of the fan-out summary. What must stay
    # true is that it RAISES and names the index, not the exact prose.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    import personal_data_warehouse.postgres as postgres_module

    warehouse._command("DROP INDEX IF EXISTS timeline_events_search_text_bm25_idx")
    for shard_idx in postgres_module.SEARCH_TEXT_GLOBAL_SHARD_INDEXES:
        warehouse._command(f"DROP INDEX IF EXISTS {shard_idx}")
    # The per-branch guard (and therefore the aggregate "every branch failed"
    # message) belongs to the SCOPED path. This assertion used to be written
    # against an unscoped call, and silently stopped testing what it claims to
    # when broad search moved off the branch loop onto the pooled scan: it has
    # been failing on main since, with the raw index error instead of the
    # guard's message.
    with pytest.raises(psycopg2.Error, match="every source branch failed"):
        warehouse._query("SELECT * FROM @search_text('zanzibar', 5, ARRAY['slack','gmail'])")
    warehouse._connection.rollback()
    # The BROAD path has no per-branch guard by design — one pooled scan, not
    # eighteen branches — but it must be just as loud. An empty result here is
    # the 16-day silent outage, so a raise (of any message) is the contract.
    with pytest.raises(psycopg2.Error):
        warehouse._query("SELECT * FROM @search_text('zanzibar', 5)")


def test_timeline_backfill_resets_when_adapter_definition_changes(
    warehouse: PostgresWarehouse,
) -> None:
    # Changing an adapter's normalization SQL (new search-document fields,
    # reclassified priority, ...) used to apply only to rows the sync touched
    # afterwards: historical rows kept the old shape forever because the
    # backfill cursor was spent. The engine now fingerprints each adapter's
    # definition in timeline_sync_state and restarts the backfill when it
    # changes, so history converges; the content-guarded upsert keeps
    # unchanged rows free.
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=message_datetime,
                text="signature reset fixture",
            )
        ]
    )
    _sync_timeline(warehouse)

    rows = warehouse._query(
        "SELECT adapter_signature, backfill_done, backfill_rows"
        " FROM @timeline_sync_state WHERE adapter = 'slack_message'"
    )
    assert rows, "expected a slack_message sync-state row"
    signature, backfill_done, backfill_rows = rows[0]
    assert signature != "", "the engine must record the adapter definition signature"
    assert backfill_done == 1

    # An unchanged definition must NOT re-walk (the whole point of the guard).
    _sync_timeline(warehouse)
    unchanged = warehouse._query(
        "SELECT backfill_rows FROM @timeline_sync_state WHERE adapter = 'slack_message'"
    )
    assert unchanged[0][0] == backfill_rows, "unchanged definition re-walked the backfill"

    # Simulate a definition change (as a deploy with edited adapter SQL would
    # look to the stored state): the next run restarts and re-walks history.
    warehouse._command(
        "UPDATE @timeline_sync_state SET adapter_signature = 'stale' WHERE adapter = 'slack_message'"
    )
    _sync_timeline(warehouse)
    after = warehouse._query(
        "SELECT adapter_signature, backfill_done, backfill_rows"
        " FROM @timeline_sync_state WHERE adapter = 'slack_message'"
    )
    assert after[0][0] == signature, "the current signature must be re-recorded"
    assert after[0][1] == 1, "the re-walk must run to completion"
    assert after[0][2] > backfill_rows, "history must actually re-walk after a definition change"


def test_timeline_context_returns_neighboring_events(warehouse: PostgresWarehouse) -> None:
    # timeline.context(ref, before, after) turns a search hit into a readable
    # conversation: the surrounding events of the same (source, context)
    # stream, ordered by time, anchored on the ref the search functions return.
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    base = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1),
            _slack_conversation_row(conversation_id="C2", conversation_type="private_channel", sync_version=1),
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=base,
                text="first: agenda for the offsite",
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.2",
                message_datetime=base + timedelta(minutes=1),
                text="second: the vexillology budget is approved",
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.3",
                message_datetime=base + timedelta(minutes=2),
                text="third: lunch afterwards",
            ),
            _slack_message_row(
                conversation_id="C2",
                message_ts="200.1",
                message_datetime=base + timedelta(minutes=1),
                text="unrelated channel chatter",
            ),
        ]
    )
    _sync_timeline(warehouse)

    ref_rows = warehouse._query("SELECT ref FROM @search_text_exact('vexillology', 5)")
    assert ref_rows, "expected the anchor hit"
    ref = ref_rows[0][0]

    rows = warehouse._query(
        "SELECT snippet FROM @timeline_context(%s, 5, 5) ORDER BY occurred_at, seq", (ref,)
    )
    snippets = [row[0] for row in rows]
    assert len(snippets) == 3, f"expected exactly the three C1 messages, got {snippets}"
    assert "first" in snippets[0] and "vexillology" in snippets[1] and "third" in snippets[2]
    assert not any("unrelated" in s for s in snippets)

    # before/after bounds are honored.
    rows = warehouse._query("SELECT snippet FROM @timeline_context(%s, 0, 1)", (ref,))
    assert len(rows) == 2

    # A ref that resolves to nothing is loud, not empty.
    with pytest.raises(psycopg2.Error, match="no timeline event"):
        warehouse._query("SELECT * FROM @timeline_context('slack_message:nope', 1, 1)")
    with pytest.raises(psycopg2.Error, match="ref must look like"):
        warehouse._query("SELECT * FROM @timeline_context('not-a-ref', 1, 1)")


def test_timeline_context_of_a_gmail_hit_is_its_thread(warehouse: PostgresWarehouse) -> None:
    # gmail's timeline `context` is the MAILBOX ACCOUNT, so the generic
    # (source, context) walk answered an email with whatever else happened to
    # land in the inbox around it -- measured on production 2026-08-27, 1,187
    # emails over 472 threads in one account-week, so a 15-a-side window was
    # thirty strangers and never the reply. The thread is resolved from
    # base_gmail.messages (account, thread_id, internal_date DESC) instead.
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    base = datetime(2026, 5, 19, 12, tzinfo=UTC)

    def _gmail(message_id: str, thread_id: str, minutes: int, subject: str) -> None:
        warehouse._command(
            """
            INSERT INTO @gmail_messages (account, message_id, thread_id, internal_date,
                                         subject, from_address, to_addresses, snippet, synced_at)
            VALUES ('z@x.test', %s, %s, %s, %s, 'alice@example.test', %s, %s, %s)
            """,
            (
                message_id,
                thread_id,
                base + timedelta(minutes=minutes),
                subject,
                ["Zach <z@x.test>"],
                subject,
                base,
            ),
        )

    _gmail("m1", "th1", 0, "offsite agenda")
    # An unrelated email lands BETWEEN the thread's messages: it is the
    # nearest neighbour in time and the exact row the old walk returned.
    _gmail("m2", "th2", 1, "vexillology newsletter")
    _gmail("m3", "th1", 2, "Re: offsite agenda")
    _gmail("m4", "th1", 3, "Re: offsite agenda again")
    _sync_timeline(warehouse)

    rows = warehouse._query(
        "SELECT title FROM @timeline_context('gmail_email:z@x.test|m3', 5, 5) "
        "ORDER BY occurred_at, seq"
    )
    titles = [row[0] for row in rows]
    assert titles == ["offsite agenda", "Re: offsite agenda", "Re: offsite agenda again"], titles
    assert not any("newsletter" in title for title in titles), (
        "a different thread's mail must not appear just because it is near in time"
    )

    # The window still bounds the thread in both directions, so a long thread
    # cannot be materialized and sliced.
    rows = warehouse._query(
        "SELECT title FROM @timeline_context('gmail_email:z@x.test|m3', 1, 0) "
        "ORDER BY occurred_at, seq"
    )
    assert [row[0] for row in rows] == ["offsite agenda", "Re: offsite agenda"]


def test_timeline_context_of_a_slack_reply_is_its_thread(warehouse: PostgresWarehouse) -> None:
    # In a channel a threaded reply reads as noise beside whatever else was
    # said at that minute; what makes it readable is the thread it answers.
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    base = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="public_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=base,
                thread_ts="100.1",
                reply_count=2,
                is_thread_parent=1,
                text="parent: can we ship the offsite budget",
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.2",
                message_datetime=base + timedelta(minutes=1),
                thread_ts="100.2",
                text="unrelated channel chatter at the same minute",
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.3",
                message_datetime=base + timedelta(minutes=2),
                thread_ts="100.1",
                is_thread_reply=1,
                text="reply one: yes",
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.4",
                message_datetime=base + timedelta(minutes=3),
                thread_ts="100.1",
                is_thread_reply=1,
                text="reply two: shipping it",
            ),
        ]
    )
    _sync_timeline(warehouse)

    rows = warehouse._query(
        "SELECT snippet FROM @timeline_context('slack_message:zrl|T1|C1|100.3', 5, 5) "
        "ORDER BY occurred_at, seq"
    )
    snippets = [row[0] for row in rows]
    assert len(snippets) == 3, f"expected the thread parent and both replies, got {snippets}"
    assert "parent" in snippets[0] and "reply one" in snippets[1] and "reply two" in snippets[2]
    assert not any("unrelated" in snippet for snippet in snippets)

    # A message that is NOT in a thread still gets its channel, which is the
    # only readable answer for it.
    rows = warehouse._query(
        "SELECT snippet FROM @timeline_context('slack_message:zrl|T1|C1|100.2', 5, 5) "
        "ORDER BY occurred_at, seq"
    )
    snippets = [row[0] for row in rows]
    assert len(snippets) == 4, f"expected the whole channel around it, got {snippets}"
    assert any("unrelated" in snippet for snippet in snippets)


def test_timeline_context_keeps_two_group_dms_apart(warehouse: PostgresWarehouse) -> None:
    # Every Slack mpim stores the LITERAL string 'group DM' as its timeline
    # context, so the generic walk spliced unrelated group DMs into one
    # transcript -- 65 conversations and 635 events over thirty days on
    # production, 2026-08-27. Conversation identity comes from the source row.
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    base = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(conversation_id="G1", conversation_type="mpim", sync_version=1),
            _slack_conversation_row(conversation_id="G2", conversation_type="mpim", sync_version=1),
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="G1", message_ts="100.1", message_datetime=base,
                text="G1 first",
            ),
            _slack_message_row(
                conversation_id="G2", message_ts="200.1",
                message_datetime=base + timedelta(seconds=30), text="G2 interloper",
            ),
            _slack_message_row(
                conversation_id="G1", message_ts="100.2",
                message_datetime=base + timedelta(minutes=1), text="G1 second",
            ),
        ]
    )
    _sync_timeline(warehouse)

    contexts = warehouse._query(
        "SELECT DISTINCT context FROM @timeline_events WHERE source = 'slack'"
    )
    assert [row[0] for row in contexts] == ["group DM"], (
        "this test is only meaningful while both conversations share one context string"
    )

    rows = warehouse._query(
        "SELECT snippet FROM @timeline_context('slack_message:zrl|T1|G1|100.1', 5, 5) "
        "ORDER BY occurred_at, seq"
    )
    snippets = [row[0] for row in rows]
    assert snippets == ["G1 first", "G1 second"], snippets


def test_timeline_context_falls_back_when_the_source_row_is_gone(
    warehouse: PostgresWarehouse,
) -> None:
    # A stream that resolves nothing must not answer an empty conversation.
    # An empty result is never a broken lookup in disguise here: the generic
    # (source, context) walk still runs, so the caller gets the best available
    # answer rather than silence.
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    base = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1", message_ts="100.1", message_datetime=base, text="first",
            ),
            _slack_message_row(
                conversation_id="C1", message_ts="100.2",
                message_datetime=base + timedelta(minutes=1), text="second",
            ),
        ]
    )
    _sync_timeline(warehouse)
    # The timeline row survives its source row, which is exactly what a
    # source-side delete plus a not-yet-run prune looks like.
    warehouse._command("DELETE FROM @slack_messages WHERE message_ts = '100.1'")

    rows = warehouse._query(
        "SELECT snippet FROM @timeline_context('slack_message:zrl|T1|C1|100.1', 5, 5) "
        "ORDER BY occurred_at, seq"
    )
    assert [row[0] for row in rows] == ["first", "second"], rows


def test_search_text_excludes_internal_agent_run_events(warehouse: PostgresWarehouse) -> None:
    # agent_run_events holds the warehouse's OWN internal enrichment-agent
    # operational logs: its `text` column is raw JSON / stderr for every event
    # type (item.completed, turn.started, error, ...), never human-readable
    # content. Surfacing it in the cross-source search_text() only injects raw
    # JSON noise that crowds out real matches. The agent's actual output is
    # already searchable via the enrichment tables and the agent_session source,
    # so the internal agent branch must be excluded entirely.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    created_at = datetime(2026, 5, 19, 12, tzinfo=UTC)
    # Raw-JSON event text mirroring what production stores in agent_run_events.
    warehouse.insert_agent_run_events(
        [
            {
                "run_id": "agent-zzz",
                "event_index": 0,
                "stream": "stdout",
                "event_type": "item.completed",
                "event_json": '{"type":"item.completed"}',
                "text": '{"type":"item.completed","item":{"text":"zanzibar rollout plan"}}',
                "created_at": created_at,
                "sync_version": 1,
            }
        ]
    )
    # A real human source carrying the same term, to prove search still works.
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="200.1",
                message_datetime=created_at,
                text="planning the zanzibar rollout schedule",
            )
        ]
    )
    _sync_timeline(warehouse)

    matched = warehouse._query(
        "SELECT DISTINCT source FROM @search_text('zanzibar rollout', 50) WHERE score < 0"
    )
    sources = {row[0] for row in matched}
    assert "slack" in sources
    assert "agent" not in sources

    # 'agent' is not a valid source token — the internal agent branch was removed
    # and the agent *sessions* token is 'agent_session' — so explicitly
    # requesting it now raises (unknown-source guard) rather than silently
    # returning nothing.
    with pytest.raises(psycopg2.Error, match="unknown source"):
        warehouse._query("SELECT count(*) FROM @search_text('zanzibar', 50, ARRAY['agent'])")


def test_search_text_alter_sql_is_prequalified_and_executed_raw() -> None:
    # The ALTER that pins search_text()'s search_path is a list of physical
    # schema names, not relation references. It carries no @markers, so it must
    # already be complete when it is issued — and it goes through _raw_command
    # so nothing can reinterpret it on the way out.
    import inspect

    from personal_data_warehouse.relations import expand_relations

    wh = PostgresWarehouse.__new__(PostgresWarehouse)
    wh._schema = "public"
    statement = wh._search_text_alter_sql()
    assert statement.startswith('ALTER FUNCTION "timeline"."search_text"(')
    assert "SET search_path TO" in statement
    assert expand_relations(statement, namespace="public") == statement
    assert "_raw_command(self._search_text_alter_sql())" in inspect.getsource(
        PostgresWarehouse._ensure_search_text_function
    )


def test_search_text_returns_hits_under_default_search_path(warehouse: PostgresWarehouse) -> None:
    # The app's Go query sessions (pdw sql, the MCP connector, the timeline UI)
    # never set a search path, so the function must not depend on the caller's:
    # to_bm25query() resolves the timeline BM25 index by name and the EXECUTE'd
    # branch SQL resolves the search_text_hit row type through search_path. The
    # function pins its own path (proconfig); without that, the per-branch
    # exception guard swallows the lookup errors and every search silently
    # returns zero rows.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, priority, actor, title, snippet, context)
        VALUES ('slack_message', 'dp1', 'slack', 'message', now(), 'slack_messages',
                'zanzibar default path probe', 'cc', 'a', 't', 's', 'c')
        """
    )
    warehouse._command('SET search_path TO "$user", public')
    try:
        rows = warehouse._query(
            "SELECT ref FROM @search_text('zanzibar', 10, ARRAY['slack']) WHERE score < 0"
        )
    finally:
        warehouse._set_search_path()
    assert rows == [("slack_message:dp1",)]


def test_every_search_function_runs_with_jit_off(warehouse: PostgresWarehouse) -> None:
    """Measured 2026-11-11 on prod: a priority-scoped lexical pool scan is
    costed at 5.5M, so Postgres JIT-compiled it on every call (22 functions,
    ~600 ms of inlining and optimization) for a statement that then ran in
    ~200 ms warm: 811-868 ms with JIT against 185-215 ms without. Every
    search statement returns a page of rows, never the long analytic scan JIT
    pays off on, so each search function pins jit off for everything it runs.
    The test database already sets jit off per role, which is why only the
    catalog can show this."""
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    rows = warehouse._query(
        """
        SELECT p.proname, coalesce(p.proconfig, '{}')
        FROM pg_proc p
        JOIN pg_language l ON l.oid = p.prolang
        WHERE p.pronamespace = to_regnamespace(%s)
          AND l.lanname = 'plpgsql'
          AND p.proname LIKE 'search%%'
        ORDER BY p.proname
        """,
        (warehouse._object_schema("search_text"),),
    )
    names = {name for name, _config in rows}
    assert {
        "search_text",
        "search_text_exact",
        "search_hybrid",
        "search_hybrid_semantic",
        "search_hybrid_exact",
        "search_hybrid_fuse",
    } <= names
    assert [name for name, config in rows if "jit=off" not in config] == []


@pytest.mark.parametrize("priorities", [None, ["self", "direct", "cc"]], ids=["broad", "attention"])
def test_search_text_runs_its_pool_partitions_on_parallel_workers(
    warehouse: PostgresWarehouse, priorities: list[str] | None
) -> None:
    """Contract C6: each pool partition is an index-ordered BM25 scan that
    fetches its heap rows one at a time, and in one backend the pool cost the
    sum of its partitions (prod, 2026-11-11, cold, scoped: 13.1 s and then
    1.65 s). The partitions must run as the children of one Parallel Append,
    each on its own process, and the pool must still hold both partitions'
    rows."""
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, priority, actor, title, snippet, context)
        VALUES ('slack_message', 'pp1', 'slack', 'message', now(), 'slack_messages',
                'quokka parallel pool probe', 'direct', 'a', 't', 's', 'c'),
               ('apple_note_revision', 'pp2', 'apple_notes', 'note_edit', now(),
                'apple_note_revisions', 'quokka parallel pool note', 'self', 'a', 't', 's', 'c')
        """
    )
    connection = warehouse._connection
    warehouse._command("LOAD 'auto_explain'")
    warehouse._command("SET auto_explain.log_min_duration = 0")
    warehouse._command("SET auto_explain.log_analyze = on")
    warehouse._command("SET auto_explain.log_nested_statements = on")
    warehouse._command("SET client_min_messages = log")
    del connection.notices[:]
    try:
        rows = warehouse._query(
            "SELECT ref FROM @search_text('quokka', 10, NULL, NULL, %s::text[])",
            (priorities,),
        )
        plans = "".join(connection.notices)
    finally:
        warehouse._command("RESET client_min_messages")
        warehouse._command("RESET auto_explain.log_min_duration")

    import personal_data_warehouse.postgres as postgres_module

    # Broad, attention, and agent work each run three high-volume shards plus
    # the low-volume partition (four parallel children).
    children = postgres_module.SEARCH_TEXT_POOL_SHARDS + 1
    assert "Parallel Append" in plans, plans
    assert plans.count("Function Scan on search_text_pool_partition") == children, plans
    # Planned is the plan's promise (one process per child, with the leader);
    # Launched can be lower when a busy test cluster is out of workers.
    planned = [int(n) for n in re.findall(r"Workers Planned: (\d+)", plans)]
    assert planned and max(planned) >= children - 1, plans
    launched = [int(n) for n in re.findall(r"Workers Launched: (\d+)", plans)]
    assert launched and max(launched) >= 1, plans
    assert {ref for (ref,) in rows} == {
        "slack_message:pp1",
        "apple_note_revision:pp2",
    }


def test_search_text_serves_agent_work_scopes_from_the_agent_work_indexes(
    warehouse: PostgresWarehouse,
) -> None:
    """Contract C6: `self,background` reads the agent-work pair on parallel
    workers, returns exactly the requested tiers, and falls back to the general
    pool -- still correct -- while that pair is not built."""
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, priority, actor, title, snippet, context)
        VALUES ('slack_message', 'aw1', 'slack', 'message', now(), 'slack_messages',
                'wombat agent work probe', 'self', 'a', 't', 's', 'c'),
               ('agent_session_turn', 'aw2', 'claude_code', 'turn', now(), 'agent_sessions',
                'wombat agent work answer', 'background', 'a', 't', 's', 'c'),
               ('apple_note_revision', 'aw3', 'apple_notes', 'note_edit', now(),
                'apple_note_revisions', 'wombat agent work note', 'background', 'a', 't', 's', 'c'),
               ('slack_message', 'aw4', 'slack', 'message', now(), 'slack_messages',
                'wombat direct message', 'direct', 'a', 't', 's', 'c'),
               ('gmail_email', 'aw5', 'gmail', 'email', now(), 'gmail_messages',
                'wombat newsletter', 'noise', 'a', 't', 's', 'c')
        """
    )
    connection = warehouse._connection

    def search(priorities: list[str]) -> tuple[set[str], str]:
        warehouse._command("LOAD 'auto_explain'")
        warehouse._command("SET auto_explain.log_min_duration = 0")
        warehouse._command("SET auto_explain.log_nested_statements = on")
        warehouse._command("SET client_min_messages = log")
        del connection.notices[:]
        try:
            rows = warehouse._query(
                "SELECT ref FROM @search_text('wombat', 10, NULL, NULL, %s::text[])",
                (priorities,),
            )
            plans = "".join(connection.notices)
        finally:
            warehouse._command("RESET client_min_messages")
            warehouse._command("RESET auto_explain.log_min_duration")
        return {ref for (ref,) in rows}, plans

    import personal_data_warehouse.postgres as postgres_module

    def pool_parts(plans: str) -> set[int]:
        # The partitions the pool statement unioned. Read off the pool's own
        # logged statement, not the partitions' plans: a partition that runs
        # on a parallel worker does not log its nested plan to this client.
        return {
            int(part)
            for part in re.findall(r'search_text_pool_partition"?\(\$1, (\d+),', plans)
        }

    agent_parts = {
        *postgres_module.SEARCH_TEXT_POOL_PART_AGENT_WORK_HIGH_VOLUME_SHARDS,
        postgres_module.SEARCH_TEXT_POOL_PART_AGENT_WORK_LOW_VOLUME,
    }
    general_parts = {
        *postgres_module.SEARCH_TEXT_POOL_PART_GLOBAL_HIGH_VOLUME_SHARDS,
        postgres_module.SEARCH_TEXT_POOL_PART_LOW_VOLUME,
    }

    refs, plans = search(["self", "background"])
    assert refs == {
        "slack_message:aw1",
        "agent_session_turn:aw2",
        "apple_note_revision:aw3",
    }
    assert pool_parts(plans) == agent_parts, plans
    assert "Parallel Append" in plans, plans

    refs, plans = search(["background"])
    assert refs == {"agent_session_turn:aw2", "apple_note_revision:aw3"}
    assert pool_parts(plans) == agent_parts, plans

    # Not a subset: the general pool, never a partial index.
    refs, plans = search(["self", "background", "noise"])
    assert refs == {
        "slack_message:aw1",
        "agent_session_turn:aw2",
        "apple_note_revision:aw3",
        "gmail_email:aw5",
    }
    assert pool_parts(plans) == general_parts, plans

    # A deploy that has not finished the CONCURRENTLY build: same answer from
    # the general pool rather than an error naming a missing index.
    # One missing shard is enough: the other shards alone would silently
    # drop a third of the scope's documents.
    missing_shard = postgres_module.SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES[1]
    warehouse._set_search_path()
    warehouse._command(f"DROP INDEX IF EXISTS {missing_shard}")
    try:
        refs, plans = search(["self", "background"])
    finally:
        warehouse._ensured_index_names.discard(missing_shard)
        warehouse._ensure_indexes(["timeline_events"])
    assert refs == {
        "slack_message:aw1",
        "agent_session_turn:aw2",
        "apple_note_revision:aw3",
    }
    assert pool_parts(plans) == general_parts, plans


def test_search_text_serves_attention_scopes_from_every_shard_and_falls_back_while_one_is_missing(
    warehouse: PostgresWarehouse,
) -> None:
    """Contract C6: `self,direct,cc` reads one attention shard per worker.

    Documents in every shard must come back, and while a deploy has not
    finished building a shard the scope must use the general pool -- the same
    answer, slower -- rather than raise on the missing index or answer from
    the shards that exist.
    """
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")
    import personal_data_warehouse.postgres as postgres_module

    _ensure_all_table_groups(warehouse)
    shards = postgres_module.SEARCH_TEXT_POOL_SHARDS
    # Pick event ids that land in each shard, so the test does not depend on
    # which shard a given string hashes to.
    ids_by_shard: dict[int, list[str]] = {}
    for (event_id, shard) in warehouse._query(
        f"SELECT 'sh' || g, (hashtext('sh' || g) & 2147483647) % {shards} "
        "FROM generate_series(1, 200) AS g"
    ):
        ids_by_shard.setdefault(int(shard), []).append(str(event_id))
    chosen = [ids_by_shard[k][0] for k in range(shards)]
    values = ", ".join(
        f"('slack_message', '{event_id}', 'slack', 'message', now(), 'slack_messages', "
        f"'pangolin shard probe {event_id}', 'direct', 'a', 't', 's', 'c')"
        for event_id in chosen
    )
    warehouse._command(
        "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, "
        "search_text, priority, actor, title, snippet, context) VALUES " + values
    )
    connection = warehouse._connection

    def search() -> tuple[set[str], set[int]]:
        warehouse._command("LOAD 'auto_explain'")
        warehouse._command("SET auto_explain.log_min_duration = 0")
        warehouse._command("SET auto_explain.log_nested_statements = on")
        warehouse._command("SET client_min_messages = log")
        del connection.notices[:]
        try:
            rows = warehouse._query(
                "SELECT ref FROM @search_text('pangolin', 10, NULL, NULL, ARRAY['self','direct','cc'])"
            )
            plans = "".join(connection.notices)
        finally:
            warehouse._command("RESET client_min_messages")
            warehouse._command("RESET auto_explain.log_min_duration")
        parts = {
            int(part)
            for part in re.findall(r'search_text_pool_partition"?\(\$1, (\d+),', plans)
        }
        return {ref for (ref,) in rows}, parts

    expected = {f"slack_message:{event_id}" for event_id in chosen}
    refs, parts = search()
    assert refs == expected
    assert parts == {
        *postgres_module.SEARCH_TEXT_POOL_PART_ATTENTION_HIGH_VOLUME_SHARDS,
        postgres_module.SEARCH_TEXT_POOL_PART_ATTENTION_LOW_VOLUME,
    }

    missing_shard = postgres_module.SEARCH_TEXT_ATTENTION_SHARD_INDEXES[0]
    warehouse._set_search_path()
    warehouse._command(f"DROP INDEX IF EXISTS {missing_shard}")
    try:
        refs, parts = search()
    finally:
        warehouse._ensured_index_names.discard(missing_shard)
        warehouse._ensure_indexes(["timeline_events"])
    assert refs == expected
    assert parts == {
        *postgres_module.SEARCH_TEXT_POOL_PART_GLOBAL_HIGH_VOLUME_SHARDS,
        postgres_module.SEARCH_TEXT_POOL_PART_LOW_VOLUME,
    }


def test_a_sharded_scope_ranks_and_floors_like_one_unsharded_corpus(
    warehouse: PostgresWarehouse,
) -> None:
    """Sharding the pool must not reorder hits or break the per-source floor.

    Every shard holds four documents of one length that all say the query
    word, so each shard corpus has the same document count, document
    frequency and average length: the same scoring function, and the order
    is the count of the word (distinct per document, so no ties). Gmail's
    four best documents all sit in shard 0 and its two weak ones in the other
    shards. Its floor must still be its best three -- chosen by score across
    the shards, not by taking each shard's first ordinal in turn, which would
    floor the two weak ones. The general (unsharded) pool over the same rows
    is the reference answer.
    """
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")
    import personal_data_warehouse.postgres as postgres_module

    _ensure_all_table_groups(warehouse)
    shards = postgres_module.SEARCH_TEXT_POOL_SHARDS
    assert shards == 3, "the layout below is written for three shards"
    ids_by_shard: dict[int, list[str]] = {}
    for (event_id, shard) in warehouse._query(
        f"SELECT 'rk' || g, (hashtext('rk' || g) & 2147483647) % {shards} "
        "FROM generate_series(1, 400) AS g"
    ):
        ids_by_shard.setdefault(int(shard), []).append(str(event_id))
    length = 16

    def doc(hits: int) -> str:
        return " ".join(["capybara"] * hits + ["walrus"] * (length - hits))

    layout = {
        0: [("gmail", 12), ("gmail", 11), ("gmail", 10), ("gmail", 9)],
        1: [("slack", 8), ("slack", 7), ("slack", 6), ("gmail", 2)],
        2: [("slack", 5), ("slack", 4), ("slack", 3), ("gmail", 1)],
    }
    adapters = {"gmail": "gmail_email", "slack": "slack_message"}
    rows: list[tuple[str, str, str, int]] = []
    for shard, docs in layout.items():
        for slot, (source, hits) in enumerate(docs):
            rows.append((adapters[source], ids_by_shard[shard][slot], source, hits))
    values = ", ".join(
        f"('{adapter}', '{event_id}', '{source}', 'message', now(), 'x', '{doc(hits)}', "
        "'direct', 'a', 't', 's', 'c')"
        for adapter, event_id, source, hits in rows
    )
    warehouse._command(
        "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, "
        "search_text, priority, actor, title, snippet, context) VALUES " + values
    )

    def search(priorities: list[str], limit: int) -> list[str]:
        return [
            ref
            for (ref,) in warehouse._query(
                "SELECT ref FROM @search_text('capybara', %s, NULL, NULL, %s::text[])",
                (limit, priorities),
            )
        ]

    assert postgres_module.SEARCH_TEXT_SOURCE_FLOOR == 3
    hits_by_ref = {f"{adapter}:{event_id}": hits for adapter, event_id, _source, hits in rows}
    # Floor first (gmail 12/11/10, slack 8/7/6, by score), then the fill.
    expected = {4: [12, 11, 10, 8], 8: [12, 11, 10, 8, 7, 6, 9, 5]}
    for limit in (4, 8):
        sharded = search(["self", "direct", "cc"], limit)
        # Not a subset of attention or agent work: the general pool.
        reference = search(["self", "direct", "cc", "noise"], limit)
        assert [hits_by_ref[ref] for ref in reference] == expected[limit], reference
        assert sharded == reference, (limit, sharded, reference)


def test_search_text_preview_strips_tracking_urls_and_table_scaffolding(warehouse: PostgresWarehouse) -> None:
    # Measured 2026-09-22: a newsletter hit's whole 800-char preview was
    # mail-tracker redirect URLs and `| | --- |` markdown-table debris,
    # and bulk mail pads its preheader with zero-width joiners. The preview is
    # for reading; strip what nobody reads, AFTER windowing so the regexes run
    # over the preview and never over a multi-megabyte document.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    doc = (
        "| | | | --- | --- | | | [Example Hall](https://click.mail.example.com/r?m=0000&u=https%3A%2F%2Fwww.example.org)"
        " Example Hall, Springfield, XX \u200b\u200c\u034f see https://example.com/tickets?id=1 tonight | | --- |"
    )
    preview = warehouse._query("SELECT @search_text_preview(%s, %s)", (doc, "Example Hall"))[0][0]
    assert "click.mail" not in preview and "https://" not in preview
    assert "\u200b" not in preview and "\u034f" not in preview
    assert "---" not in preview and "| |" not in preview
    assert "Example Hall, Springfield, XX" in preview and "tonight" in preview

    # A short document with nothing to strip is returned as-is; an all-noise
    # one becomes NULL rather than an empty string.
    assert warehouse._query("SELECT @search_text_preview(%s, %s)", ("plain words", "plain"))[0][0] == "plain words"
    assert warehouse._query("SELECT @search_text_preview(%s, %s)", ("https://a.b/c | | --- |", "c"))[0][0] is None


def test_search_text_caps_hit_text_to_preview(warehouse: PostgresWarehouse) -> None:
    # A search hit's `text` is a relevance PREVIEW, not the full document. Some
    # branches read multi-megabyte columns (Google Drive doc text, large email /
    # attachment bodies); carrying them untrimmed makes search_text() array_agg
    # tens of MB per branch into its intermediate plpgsql array, slow enough to
    # trip the gateway timeout for common terms. Every branch must therefore cap
    # the text it contributes to SEARCH_TEXT_PREVIEW_CHARS.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    created_at = datetime(2026, 5, 19, 12, tzinfo=UTC)
    long_body = "zanzibar " + ("padding " * (SEARCH_TEXT_PREVIEW_CHARS // 4))
    assert len(long_body) > SEARCH_TEXT_PREVIEW_CHARS
    short_body = "zanzibar rollout quick note"
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="300.1",
                message_datetime=created_at,
                text=long_body,
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="300.2",
                message_datetime=created_at,
                text=short_body,
            ),
        ]
    )
    _sync_timeline(warehouse)

    rows = warehouse._query(
        "SELECT ref, text FROM @search_text('zanzibar', 50, ARRAY['slack']) WHERE score < 0"
    )
    by_ref = {row[0]: row[1] for row in rows}
    long_ref = next(ref for ref in by_ref if ref.endswith("300.1"))
    short_ref = next(ref for ref in by_ref if ref.endswith("300.2"))

    # The oversized hit is truncated to exactly the preview cap, and the preview
    # is a genuine prefix of the stored text (no corruption, no padding).
    assert len(by_ref[long_ref]) == SEARCH_TEXT_PREVIEW_CHARS
    assert long_body[:100] in by_ref[long_ref]
    # A normal-length hit is returned with timeline context and is not truncated.
    assert short_body in by_ref[short_ref]
    assert len(by_ref[short_ref]) < SEARCH_TEXT_PREVIEW_CHARS


def test_search_text_broad_path_keeps_a_huge_document_whose_match_is_past_the_scored_prefix(
    warehouse: PostgresWarehouse,
) -> None:
    """Scoring a bounded prefix must never drop a document the index matched.

    A huge document is scored on its first SEARCH_TEXT_SCORE_SCAN_CHARS. When
    its only match lies beyond that prefix the prefix scores zero, and the
    `score < 0` guard would silently drop a real hit; it ranks last instead.
    """
    import personal_data_warehouse.postgres as postgres_module

    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    created_at = datetime(2026, 5, 19, 12, tzinfo=UTC)
    cap = postgres_module.SEARCH_TEXT_SCORE_SCAN_CHARS
    huge_body = ("padding " * (cap // 8 + 10)) + "quokkaterm appears late"
    assert huge_body.index("quokkaterm") > cap
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1", message_ts="400.1", message_datetime=created_at, text=huge_body,
            ),
            _slack_message_row(
                conversation_id="C1", message_ts="400.2", message_datetime=created_at,
                text="quokkaterm in a short note",
            ),
        ]
    )
    _sync_timeline(warehouse)

    refs = [row[0] for row in warehouse._query("SELECT ref FROM @search_text('quokkaterm', 50)")]
    assert any(ref.endswith("400.1") for ref in refs), refs
    assert refs[0].endswith("400.2"), "the fully scored short note must outrank the prefix-scored giant"


def test_search_text_low_volume_source_survives_high_volume_source(warehouse: PostgresWarehouse) -> None:
    # A low-volume source (one matching contact card) must surface in a bare
    # cross-source search even when a high-volume source (many slack hits) would
    # dominate a flat global score LIMIT. The merge guarantees each source's top
    # hits ahead of the cut;
    # without that, the single contact card ranked far down the global list and a
    # "who is X" question wrongly returned nothing from contacts.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    created_at = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    # Many slack hits for the term — the high-volume source.
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts=f"500.{i}",
                message_datetime=created_at,
                text="zanzibar zanzibar rollout planning thread",
            )
            for i in range(8)
        ]
    )
    # Exactly one matching contact card — the low-volume source that a flat
    # global score LIMIT would bury under the slack hits.
    warehouse.insert_contact_cards(
        [_contact_card_row(card_id="card-zan", display_name="Zanzibar Person", sync_version=1)]
    )
    _sync_timeline(warehouse)

    # A small max_results makes the global race tight: the per-source floor must
    # still let the lone contact hit through.
    sources = {
        row[0]
        for row in warehouse._query(
            "SELECT source FROM @search_text('zanzibar', 4) WHERE score < 0"
        )
    }
    assert "contact" in sources, (
        "low-volume 'contact' source was starved out of the cross-source merge by "
        "the high-volume 'slack' source"
    )
    assert "slack" in sources


def test_whatsapp_client_session_round_trips_binary_snapshot(warehouse: PostgresWarehouse) -> None:
    now = datetime(2026, 6, 14, 12, tzinfo=UTC)
    payload = b"SQLite format 3\x00binary\x00session"

    summary = warehouse.upsert_whatsapp_client_session(
        account="zach@example.com",
        session_key="default",
        client_id="client-id",
        database_bytes=payload,
        updated_at=now,
    )
    row = warehouse.get_whatsapp_client_session(account="zach@example.com", session_key="default")

    assert summary["database_sha256"] == hashlib.sha256(payload).hexdigest()
    assert row is not None
    assert row["client_id"] == "client-id"
    assert row["database_bytes"] == payload
    assert row["database_sha256"] == hashlib.sha256(payload).hexdigest()
    assert row["database_bytes_size"] == len(payload)


def test_postgres_contacts_tables_use_jsonb_without_changing_existing_raw_json(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_contacts_tables()
    warehouse.ensure_slack_tables()

    contact_rel = _physical_relation(warehouse, "contact_cards")
    slack_rel = _physical_relation(warehouse, "slack_conversations")
    raw_rows = warehouse._query(
        """
        SELECT table_schema, table_name, column_name, data_type
        FROM information_schema.columns
        WHERE (
            table_schema = %s AND table_name = %s AND column_name IN ('emails', 'nicknames', 'raw_json')
          ) OR (
            table_schema = %s AND table_name = %s AND column_name = 'raw_json'
          )
        ORDER BY table_schema, table_name, column_name
        """,
        (contact_rel.schema, contact_rel.name, slack_rel.schema, slack_rel.name),
    )
    logical_by_physical = {
        (contact_rel.schema, contact_rel.name): "contact_cards",
        (slack_rel.schema, slack_rel.name): "slack_conversations",
    }
    rows = sorted(
        (
            logical_by_physical[(schema, table)],
            column,
            data_type,
        )
        for schema, table, column, data_type in raw_rows
    )

    assert rows == [
        ("contact_cards", "emails", "jsonb"),
        ("contact_cards", "nicknames", "jsonb"),
        ("contact_cards", "raw_json", "jsonb"),
        ("slack_conversations", "raw_json", "text"),
    ]


def test_postgres_contacts_view_appends_new_nicknames_column_on_existing_view(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse._ensure_table_group(["contact_cards", "contact_sync_state"])
    warehouse._command("ALTER TABLE @contact_cards ADD COLUMN IF NOT EXISTS nicknames jsonb NOT NULL DEFAULT '[]'::jsonb")
    warehouse._command(
        """
        CREATE OR REPLACE VIEW @clean_contacts AS
        SELECT
            source,
            account,
            source_kind,
            address_book_id,
            card_id,
            etag,
            source_uid,
            display_name,
            given_name,
            family_name,
            organization,
            job_title,
            primary_email,
            primary_phone,
            emails,
            phones,
            addresses,
            organizations,
            urls,
            groups,
            dates,
            photos,
            notes,
            source_updated_at,
            synced_at,
            raw_json
        FROM @contact_cards
        WHERE is_deleted = 0
        """
    )

    warehouse.ensure_contacts_tables()

    columns = [
        row[0]
        for row in warehouse._query(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = %s
              AND table_name = %s
            ORDER BY ordinal_position
            """,
            (_physical_relation(warehouse, "clean_contacts").schema, _physical_relation(warehouse, "clean_contacts").name),
        )
    ]
    assert columns[-2:] == ["raw_json", "nicknames"]


def test_postgres_contact_cards_upsert_jsonb_and_clean_view(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_contacts_tables()

    warehouse.insert_contact_cards([
        _contact_card_row(
            card_id="people/c1",
            display_name="New Name",
            sync_version=20,
            nicknames=[{"value": "N"}],
        )
    ])
    warehouse.insert_contact_cards([
        _contact_card_row(card_id="people/c1", display_name="Old Name", sync_version=10)
    ])
    warehouse.insert_contact_cards([
        _contact_card_row(card_id="people/c2", display_name="Deleted", sync_version=20, is_deleted=1)
    ])

    rows = warehouse._query(
        """
        SELECT display_name, emails #>> '{0,value}', nicknames #>> '{0,value}', raw_json ->> 'resourceName'
        FROM @clean_contacts
        ORDER BY card_id
        """
    )

    assert rows == [("New Name", "people/c1@example.test", "N", "people/c1")]


def test_postgres_contact_card_edit_replaces_existing_active_card(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_contacts_tables()

    warehouse.insert_contact_cards([
        _contact_card_row(card_id="people/c1", display_name="Old Name", sync_version=10)
    ])
    warehouse.insert_contact_cards([
        _contact_card_row(
            card_id="people/c1",
            display_name="Edited Name",
            sync_version=20,
            primary_email="edited@example.test",
            emails=[{"value": "edited@example.test"}],
            raw_json={"resourceName": "people/c1", "etag": "edited"},
        )
    ])

    rows = warehouse._query(
        """
        SELECT display_name, primary_email, emails #>> '{0,value}', raw_json ->> 'etag'
        FROM @clean_contacts
        WHERE card_id = 'people/c1'
        """
    )

    assert rows == [("Edited Name", "edited@example.test", "edited@example.test", "edited")]


def test_postgres_contact_card_incremental_delete_removes_card_from_clean_contacts(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_contacts_tables()

    warehouse.insert_contact_cards([
        _contact_card_row(card_id="people/c1", display_name="Active Name", sync_version=10)
    ])
    warehouse.insert_contact_cards([
        _contact_card_row(
            card_id="people/c1",
            display_name="",
            sync_version=20,
            is_deleted=1,
            primary_email="",
            emails=[],
            raw_json={"resourceName": "people/c1", "metadata": {"deleted": True}},
        )
    ])

    rows = warehouse._query(
        """
        SELECT is_deleted, raw_json #>> '{metadata,deleted}'
        FROM @contact_cards
        WHERE card_id = 'people/c1'
        """
    )
    clean_rows = warehouse._query("SELECT count(*) FROM @clean_contacts WHERE card_id = 'people/c1'")

    assert rows == [(1, "true")]
    assert clean_rows == [(0,)]


def test_postgres_load_contact_alias_hints_flags_ambiguity_and_ranks_by_interaction(
    warehouse: PostgresWarehouse,
) -> None:
    from personal_data_warehouse.apple_voice_memos_enrichment import load_contact_alias_hints

    warehouse.ensure_contacts_tables()
    warehouse.ensure_tables()
    warehouse.ensure_calendar_tables()
    warehouse.ensure_apple_messages_tables()
    warehouse.ensure_whatsapp_tables()

    recorded_at = datetime(2026, 3, 10, 15, 0, tzinfo=UTC)
    recent_at = datetime(2026, 3, 7, 15, 0, tzinfo=UTC)

    cards = [
        # Nickname holder whose nickname ("Alex") collides with 10 same-given-name contacts.
        _contact_card_row(
            card_id="people/nick-alex",
            display_name="Alexander Vance",
            given_name="Alexander",
            family_name="Vance",
            primary_email="alexvance@example.org",
            emails=[{"value": "alexvance@example.org"}],
            organization="Example Org",
            job_title="Fellow",
            nicknames=[{"value": "Alex"}],
            sync_version=10,
        ),
        # Unambiguous nickname holder ("Ace", zero same-given-name contacts).
        _contact_card_row(
            card_id="people/nick-ace",
            display_name="Jordan Example",
            given_name="Jordan",
            family_name="Example",
            primary_email="jordan@example.org",
            emails=[{"value": "jordan@example.org"}],
            nicknames=[{"value": "Ace"}],
            sync_version=10,
        ),
        # Close collaborator placed alphabetically LAST (after 9 other Alex A..I contacts)
        # so it would be dropped by the cap of 8 without interaction-based ranking.
        # Split across two cards (personal + work) to verify multi-card email aggregation.
        _contact_card_row(
            card_id="people/alex-z-personal",
            display_name="Alex Zeta",
            given_name="Alex",
            family_name="Zeta",
            primary_email="alex.zeta@personal.example",
            emails=[{"value": "alex.zeta@personal.example"}],
            organization="Example Org",
            job_title="Tech Lead",
            sync_version=10,
        ),
        _contact_card_row(
            card_id="people/alex-z-work",
            display_name="Alex Zeta",
            given_name="Alex",
            family_name="Zeta",
            primary_email="alex@example.org",
            emails=[{"value": "alex@example.org"}],
            organization="",
            sync_version=10,
        ),
    ]
    for letter in "ABCDEFGHI":
        cards.append(
            _contact_card_row(
                card_id=f"people/alex-{letter.lower()}",
                display_name=f"Alex {letter}person",
                given_name="Alex",
                family_name=f"{letter}person",
                primary_email=f"alex.{letter.lower()}@other.example",
                emails=[{"value": f"alex.{letter.lower()}@other.example"}],
                organization="Other Org",
                sync_version=10,
            )
        )
    warehouse.insert_contact_cards(cards)

    # Seed real interactions: Alex Zeta has 3 messages + 2 emails + 1 calendar event = 6;
    # Alexander Vance has 1 calendar event = 1; all other Alex A..I have 0.
    warehouse.insert_apple_message_handles(
        [
            {
                "account": "zach@example.test",
                "handle_id": "handle-zeta",
                "handle_rowid": 1,
                "address": "alex@example.org",
                "country": "US",
                "service": "iMessage",
                "uncanonicalized_id": "",
                "person_centric_id": "",
                "raw_metadata_json": "{}",
                "ingested_at": recent_at,
                "sync_version": 10,
            }
        ]
    )
    warehouse.insert_apple_messages(
        [
            _default_row(
                APPLE_MESSAGE_COLUMNS,
                account="zach@example.test",
                message_id=f"imsg-{i}",
                message_rowid=i + 1,
                handle_id="handle-zeta",
                body_text="Checking in on the project.",
                message_at=recent_at,
                ingested_at=recent_at,
                sync_version=10,
            )
            for i in range(3)
        ]
    )
    warehouse.insert_messages(
        [
            {
                **_message_row(message_id=f"gm-{i}", subject="Project update", labels=["INBOX"], sync_version=10),
                "internal_date": recent_at,
                "to_addresses": ["alex@example.org"],
            }
            for i in range(2)
        ]
    )
    warehouse.insert_calendar_events(
        [
            _default_row(
                CALENDAR_EVENT_COLUMNS,
                account="zach@example.test",
                calendar_id="primary",
                event_id="ev-zeta",
                summary="Weekly Sync",
                attendees_json='[{"email":"alex@example.org"}]',
                start_at=recent_at,
                end_at=recent_at,
                synced_at=recent_at,
                sync_version=10,
            ),
            _default_row(
                CALENDAR_EVENT_COLUMNS,
                account="zach@example.test",
                calendar_id="primary",
                event_id="ev-vance",
                summary="Cohort Check-in",
                attendees_json='[{"email":"alexvance@example.org"}]',
                start_at=recent_at,
                end_at=recent_at,
                synced_at=recent_at,
                sync_version=10,
            ),
        ]
    )

    hints = load_contact_alias_hints(
        warehouse,
        recording={
            "title": "Call",
            "recorded_at": recorded_at,
            "transcript_text": "Thanks for joining, Alex. Also tell Ace hello.",
        },
        transcript_segments=[],
    )

    by_mention = {h["mention"]: h for h in hints}
    assert set(by_mention) == {"Alex", "Ace"}

    alex_hint = by_mention["Alex"]
    assert alex_hint["canonical_name"] == "Alexander Vance"
    assert alex_hint["is_ambiguous"] is True
    assert alex_hint["other_given_name_match_count"] == 10
    assert alex_hint["recent_interaction_count"] == 1
    assert len(alex_hint["competing_contacts"]) == 8
    assert alex_hint["competing_contacts"][0]["canonical_name"] == "Alex Zeta"
    assert alex_hint["competing_contacts"][0]["recent_interaction_count"] == 6

    ace_hint = by_mention["Ace"]
    assert ace_hint["canonical_name"] == "Jordan Example"
    assert ace_hint["is_ambiguous"] is False
    assert ace_hint["other_given_name_match_count"] == 0
    assert ace_hint["competing_contacts"] == []


def test_ensure_view_replaces_view_whose_columns_cannot_be_dropped(warehouse: PostgresWarehouse) -> None:
    # CREATE OR REPLACE VIEW cannot drop a column, and this database is shared:
    # another checkout running a different revision leaves views whose shape does
    # not match this code's. _ensure_view must recreate rather than wedge.
    warehouse._command("CREATE VIEW @clean_photos AS SELECT 1 AS a, 2 AS b")

    warehouse._ensure_view(
        "clean_photos",
        "CREATE OR REPLACE VIEW @clean_photos AS SELECT 1 AS a",
    )

    assert warehouse._query("SELECT * FROM @clean_photos") == [(1,)]


def test_postgres_ensure_contacts_recovers_when_existing_view_has_extra_columns(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_contacts_tables()

    # Reproduce out-of-band drift: another checkout ran a newer definition
    # against the shared database, leaving clean_contacts with a trailing
    # column this code's definition does not select. CREATE OR REPLACE VIEW
    # cannot drop view columns, so every ensure used to fail until the
    # definitions matched again.
    viewdef = warehouse._query(
        "SELECT pg_get_viewdef(to_regclass(%s))",
        (warehouse.sql_relation("clean_contacts"),),
    )[0][0]
    warehouse._command("DROP VIEW @marts_contacts_person_points")
    warehouse._command("DROP VIEW @marts_contacts_people")
    warehouse._command("DROP VIEW @clean_contact_points")
    warehouse._command("DROP VIEW @clean_contacts")
    warehouse._command(
        "CREATE VIEW @clean_contacts AS "
        f"SELECT base.*, 'drift'::text AS drift_extra FROM ({viewdef.strip().rstrip(';')}) AS base"
    )

    warehouse.ensure_contacts_tables()

    columns = [
        row[0]
        for row in warehouse._query(
            """
            SELECT attname
            FROM pg_attribute
            WHERE attrelid = to_regclass(%s) AND attnum > 0 AND NOT attisdropped
            ORDER BY attnum
            """,
            (warehouse.sql_relation("clean_contacts"),),
        )
    ]
    assert "drift_extra" not in columns
    assert columns[-2:] == ["raw_json", "nicknames"]


def test_postgres_mark_missing_contact_cards_deleted_tombstones_only_scope(warehouse: PostgresWarehouse) -> None:
    synced_at = datetime(2026, 5, 20, 12, tzinfo=UTC)
    warehouse.ensure_contacts_tables()
    warehouse.insert_contact_cards(
        [
            _contact_card_row(card_id="people/keep", display_name="Keep", sync_version=1),
            _contact_card_row(card_id="people/delete", display_name="Delete", sync_version=1),
            _contact_card_row(
                card_id="people/other",
                display_name="Other",
                sync_version=1,
                account="other@example.test",
            ),
        ]
    )

    deleted = warehouse.mark_missing_contact_cards_deleted(
        source="google_people",
        account="contact@example.test",
        source_kind="google_contacts",
        address_book_id="people/me",
        active_card_ids={"people/keep"},
        synced_at=synced_at,
    )

    rows = warehouse._query(
        """
        SELECT account, card_id, is_deleted, synced_at
        FROM @contact_cards
        ORDER BY account, card_id
        """
    )

    assert deleted == 1
    assert rows == [
        ("contact@example.test", "people/delete", 1, synced_at),
        ("contact@example.test", "people/keep", 0, datetime(2026, 5, 19, 12, tzinfo=UTC)),
        ("other@example.test", "people/other", 0, datetime(2026, 5, 19, 12, tzinfo=UTC)),
    ]


def test_postgres_slack_tables_create_conversation_stats_table(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_slack_tables()

    rel = _physical_relation(warehouse, "slack_conversation_stats")
    rows = warehouse._query(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
        ORDER BY ordinal_position
        """,
        (rel.schema, rel.name),
    )

    assert [row[0] for row in rows] == [
        "account",
        "team_id",
        "conversation_id",
        "message_count",
        "latest_message_at",
        "updated_at",
    ]


def test_postgres_replace_slack_conversation_members_tombstones_missing_members(warehouse: PostgresWarehouse) -> None:
    old_sync = datetime(2026, 5, 18, 12, tzinfo=UTC)
    new_sync = datetime(2026, 5, 19, 12, tzinfo=UTC)
    _provision_slack(warehouse)
    warehouse.insert_slack_conversation_members(
        [
            _slack_member_row(conversation_id="G1", user_id="U1", synced_at=old_sync, sync_version=1),
            _slack_member_row(conversation_id="G1", user_id="U2", synced_at=old_sync, sync_version=1),
            _slack_member_row(conversation_id="G2", user_id="U9", synced_at=old_sync, sync_version=1),
        ]
    )

    warehouse.replace_slack_conversation_members(
        account="zrl",
        team_id="T1",
        conversation_id="G1",
        rows=[
            _slack_member_row(conversation_id="G1", user_id="U2", synced_at=new_sync, sync_version=2),
            _slack_member_row(conversation_id="G1", user_id="U3", synced_at=new_sync, sync_version=2),
        ],
        synced_at=new_sync,
        sync_version=2,
    )

    rows = warehouse._query(
        """
        SELECT conversation_id, user_id, is_deleted, synced_at, sync_version
        FROM @slack_conversation_members
        ORDER BY conversation_id, user_id
        """
    )

    assert rows == [
        ("G1", "U1", 1, new_sync, 2),
        ("G1", "U2", 0, new_sync, 2),
        ("G1", "U3", 0, new_sync, 2),
        ("G2", "U9", 0, old_sync, 1),
    ]


def test_postgres_slack_sync_state_preserves_cursor_ts_when_error_write_has_empty_cursor(
    warehouse: PostgresWarehouse,
) -> None:
    first_sync = datetime(2026, 5, 18, 12, tzinfo=UTC)
    error_sync = datetime(2026, 5, 19, 12, tzinfo=UTC)
    key = ("zrl", "T1", "conversation", "C-cursor")
    _provision_slack(warehouse)

    warehouse.insert_slack_sync_state(
        account=key[0],
        team_id=key[1],
        object_type=key[2],
        object_id=key[3],
        cursor_ts="1700.0001",
        last_sync_type="messages",
        status="ok",
        error="",
        updated_at=first_sync,
        sync_version=1,
    )
    warehouse.insert_slack_sync_state(
        account=key[0],
        team_id=key[1],
        object_type=key[2],
        object_id=key[3],
        cursor_ts="",
        last_sync_type="messages",
        status="error",
        error="channel_not_found",
        updated_at=error_sync,
        sync_version=2,
    )

    state = warehouse.load_slack_non_thread_sync_state()[key]
    assert state["cursor_ts"] == "1700.0001"
    assert state["status"] == "error"
    assert state["error"] == "channel_not_found"


def test_postgres_member_sync_candidates_prioritize_never_synced_private_channels(warehouse: PostgresWarehouse) -> None:
    old_sync = datetime(2026, 5, 18, 12, tzinfo=UTC)
    newer_sync = datetime(2026, 5, 19, 12, tzinfo=UTC)
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id="G1",
                conversation_type="private_channel",
                raw_json='{"id":"G1","name":"never-synced","is_private":true,"is_member":true}',
                num_members=5,
            ),
            _slack_conversation_row(
                conversation_id="G2",
                conversation_type="private_channel",
                raw_json='{"id":"G2","name":"already-synced","is_private":true,"is_member":true}',
                num_members=20,
            ),
            _slack_conversation_row(
                conversation_id="G3",
                conversation_type="private_channel",
                raw_json='{"id":"G3","name":"archived","is_private":true,"is_member":true,"is_archived":true}',
                is_archived=1,
            ),
            _slack_conversation_row(
                conversation_id="C1",
                conversation_type="public_channel",
                raw_json='{"id":"C1","name":"public","is_channel":true,"is_member":true}',
                num_members=100,
            ),
        ]
    )
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type="conversation_members",
        object_id="G2",
        cursor_ts="",
        last_sync_type="members",
        status="ok",
        error="",
        updated_at=old_sync,
        sync_version=1,
    )
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type="conversation_members",
        object_id="C1",
        cursor_ts="",
        last_sync_type="members",
        status="ok",
        error="",
        updated_at=newer_sync,
        sync_version=2,
    )

    payloads = warehouse.load_slack_member_sync_candidate_payloads(
        account="zrl",
        team_id="T1",
        conversation_types=("private_channel",),
        limit=10,
    )

    assert [payload["id"] for payload in payloads] == ["G1", "G2"]


def test_postgres_rebuild_slack_conversation_stats_backfills_live_messages(
    warehouse: PostgresWarehouse,
) -> None:
    older = datetime(2026, 5, 19, 11, tzinfo=UTC)
    newer = datetime(2026, 5, 19, 12, tzinfo=UTC)
    _provision_slack(warehouse)
    warehouse.insert_slack_messages(
        [
            _slack_message_row(conversation_id="C1", message_ts="1770000000.000001", message_datetime=older),
            _slack_message_row(conversation_id="C1", message_ts="1770000000.000002", message_datetime=newer),
            _slack_message_row(
                conversation_id="C2",
                message_ts="1770000000.000003",
                message_datetime=newer,
                is_deleted=1,
            ),
        ]
    )
    warehouse._command("TRUNCATE @slack_conversation_stats")

    warehouse.rebuild_slack_conversation_stats()

    rows = warehouse._query(
        """
        SELECT conversation_id, message_count, latest_message_at
        FROM @slack_conversation_stats
        ORDER BY conversation_id
        """
    )
    assert rows == [("C1", 2, newer)]


def test_postgres_ensure_slack_tables_backfills_empty_conversation_stats(
    warehouse: PostgresWarehouse,
) -> None:
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.ensure_slack_tables()
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="1770000000.000001",
                message_datetime=now,
            )
        ]
    )
    warehouse._command("TRUNCATE @slack_conversation_stats")

    warehouse.ensure_slack_tables()

    rows = warehouse._query(
        "SELECT conversation_id, message_count, latest_message_at FROM @slack_conversation_stats",
    )
    assert rows == [("C1", 1, now)]


def test_postgres_insert_slack_messages_refreshes_conversation_stats(
    warehouse: PostgresWarehouse,
) -> None:
    older = datetime(2026, 5, 19, 11, tzinfo=UTC)
    newer = datetime(2026, 5, 19, 12, tzinfo=UTC)
    _provision_slack(warehouse)

    warehouse.insert_slack_messages(
        [
            _slack_message_row(conversation_id="C1", message_ts="1770000000.000001", message_datetime=older),
            _slack_message_row(conversation_id="C1", message_ts="1770000000.000002", message_datetime=newer),
        ]
    )

    rows = warehouse._query(
        "SELECT message_count, latest_message_at FROM @slack_conversation_stats WHERE conversation_id = %s",
        ("C1",),
    )
    assert rows == [(2, newer)]


def test_postgres_insert_slack_messages_updates_stats_without_full_conversation_recompute(
    warehouse: PostgresWarehouse,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    _provision_slack(warehouse)

    def fail_full_recompute(keys):
        raise AssertionError(f"unexpected full conversation recompute: {keys}")

    monkeypatch.setattr(warehouse, "_refresh_slack_conversation_stats_for_keys", fail_full_recompute)

    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="1770000000.000001",
                message_datetime=now,
            )
        ]
    )

    rows = warehouse._query(
        "SELECT message_count, latest_message_at FROM @slack_conversation_stats WHERE conversation_id = %s",
        ("C1",),
    )
    assert rows == [(1, now)]


def test_postgres_slack_conversation_stats_follow_tombstones_and_ignore_stale_rows(
    warehouse: PostgresWarehouse,
) -> None:
    older = datetime(2026, 5, 19, 11, tzinfo=UTC)
    newer = datetime(2026, 5, 19, 12, tzinfo=UTC)
    _provision_slack(warehouse)
    live = _slack_message_row(
        conversation_id="C1",
        message_ts="1770000000.000001",
        message_datetime=older,
        sync_version=10,
    )

    warehouse.insert_slack_messages(
        [
            live,
            _slack_message_row(
                conversation_id="C1",
                message_ts="1770000000.000002",
                message_datetime=newer,
                sync_version=10,
            ),
        ]
    )
    warehouse.insert_slack_messages([{**live, "is_deleted": 1, "sync_version": 20}])
    warehouse.insert_slack_messages([{**live, "is_deleted": 0, "sync_version": 5}])

    rows = warehouse._query(
        "SELECT message_count, latest_message_at FROM @slack_conversation_stats WHERE conversation_id = %s",
        ("C1",),
    )
    assert rows == [(1, newer)]


def test_postgres_slack_conversation_loader_uses_stats_for_zero_message_filter(
    warehouse: PostgresWarehouse,
) -> None:
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(conversation_id="C-empty", raw_json='{"id":"C-empty"}'),
            _slack_conversation_row(conversation_id="C-with-message", raw_json='{"id":"C-with-message"}'),
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C-with-message",
                message_ts="1770000000.000001",
                message_datetime=now,
            )
        ]
    )

    payloads = warehouse.load_slack_conversation_payloads(
        account="zrl",
        team_id="T1",
        zero_messages_only=True,
    )

    assert payloads == [{"id": "C-empty"}]


def test_postgres_public_sweep_offers_hot_channels_then_the_least_recently_polled(
    warehouse: PostgresWarehouse,
) -> None:
    # The sweep is the only path that polls a public channel Zach is not in
    # after its backfill, so it must not filter on membership, and it must pick
    # by when we last LOOKED (sync_state.updated_at), not by when the channel
    # last spoke — otherwise a busy channel starves the other thirteen thousand.
    # Recency is judged against the database clock, so these anchor on real now.
    now = datetime.now(tz=UTC)
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id="C-hot",
                conversation_type="public_channel",
                is_member=0,
                raw_json='{"id":"C-hot"}',
            ),
            _slack_conversation_row(
                conversation_id="C-cold",
                conversation_type="public_channel",
                is_member=0,
                raw_json='{"id":"C-cold"}',
            ),
            _slack_conversation_row(
                conversation_id="C-cold-polled",
                conversation_type="public_channel",
                is_member=0,
                raw_json='{"id":"C-cold-polled"}',
            ),
            _slack_conversation_row(
                conversation_id="C-archived",
                conversation_type="public_channel",
                is_member=0,
                is_archived=1,
                raw_json='{"id":"C-archived"}',
            ),
            _slack_conversation_row(
                conversation_id="D-dm",
                conversation_type="im",
                raw_json='{"id":"D-dm"}',
            ),
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C-hot",
                message_ts="1770000000.000001",
                message_datetime=now - timedelta(days=1),
            ),
            _slack_message_row(
                conversation_id="C-cold",
                message_ts="1770000000.000002",
                message_datetime=now - timedelta(days=90),
            ),
            _slack_message_row(
                conversation_id="C-cold-polled",
                message_ts="1770000000.000003",
                message_datetime=now - timedelta(days=90),
            ),
        ]
    )
    # C-cold-polled was looked at recently; C-cold has never been polled at all.
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type="conversation",
        object_id="C-cold-polled",
        cursor_ts="1770000000.000003",
        last_sync_type="full",
        status="ok",
        error="",
        updated_at=datetime.now(tz=UTC),
        sync_version=1,
    )

    hot_only = warehouse.load_slack_public_sweep_candidate_payloads(
        account="zrl", team_id="T1", hot_within_days=7, hot_limit=10, cold_limit=0
    )
    assert [payload["id"] for payload in hot_only] == ["C-hot"]

    both = warehouse.load_slack_public_sweep_candidate_payloads(
        account="zrl", team_id="T1", hot_within_days=7, hot_limit=10, cold_limit=10
    )
    # Never-polled cold channels come before ones we already looked at, and
    # neither archived channels nor other conversation types are candidates.
    assert [payload["id"] for payload in both] == ["C-hot", "C-cold", "C-cold-polled"]


def test_postgres_a_gone_verdict_holds_only_while_the_conversation_is_archived(
    warehouse: PostgresWarehouse,
) -> None:
    """Slack listing a conversation again overrules an old channel_not_found.

    A gone-code failure marks the conversation archived; only conversations.list
    can set it live again, and it does so only for a conversation Slack lists.
    Measured 2026-11-11: eleven public channels carried a 'gone' verdict from
    May to October while discovery kept re-listing them as live, so
    marts_ops.slack_conversation_health counted them as live and unpolled (the
    oldest since 2026-05-28) -- and ten of the eleven answered
    conversations.history normally that day. The verdict was a transient
    channel_not_found that nothing ever retried.
    """
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id="C-relisted",
                conversation_type="public_channel",
                is_member=0,
                raw_json='{"id":"C-relisted"}',
            ),
            _slack_conversation_row(
                conversation_id="C-archived",
                conversation_type="public_channel",
                is_member=0,
                is_archived=1,
                raw_json='{"id":"C-archived","is_archived":true}',
            ),
            _slack_conversation_row(
                conversation_id="G-relisted",
                conversation_type="private_channel",
                raw_json='{"id":"G-relisted","is_private":true}',
            ),
        ]
    )
    for conversation_id in ("C-relisted", "C-archived", "G-relisted"):
        warehouse.insert_slack_sync_state(
            account="zrl",
            team_id="T1",
            object_type="conversation",
            object_id=conversation_id,
            cursor_ts="",
            last_sync_type="partial",
            status="gone",
            error="conversations.history failed: channel_not_found",
            updated_at=datetime(2026, 5, 28, tzinfo=UTC),
            sync_version=1,
        )

    swept = warehouse.load_slack_public_sweep_candidate_payloads(
        account="zrl", team_id="T1", hot_limit=10, cold_limit=10
    )
    assert [payload["id"] for payload in swept] == ["C-relisted"]

    live = warehouse.load_slack_conversation_payloads(
        account="zrl", team_id="T1", skip_known_errors=True
    )
    assert sorted(payload["id"] for payload in live) == ["C-relisted", "G-relisted"]

    # The archived-only coverage stages still never retry an archived channel
    # that Slack reported gone: nothing would list it live again.
    archived = warehouse.load_slack_conversation_payloads(
        account="zrl", team_id="T1", archived_only=True, skip_known_errors=True
    )
    assert archived == []


def test_postgres_touch_slack_conversation_sync_state_keeps_the_cursor_and_moves_the_clock(
    warehouse: PostgresWarehouse,
) -> None:
    # A poll that found nothing must still record that it happened, without
    # claiming history it did not fetch: the cursor, sync type and status are the
    # sweep's input on the next pass and overwriting them would lose progress.
    _provision_slack(warehouse)
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type="conversation",
        object_id="C1",
        cursor_ts="1770000000.000009",
        last_sync_type="full",
        status="ok",
        error="",
        updated_at=datetime(2026, 4, 24, tzinfo=UTC),
        sync_version=1,
    )

    polled_at = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.touch_slack_conversation_sync_state(
        account="zrl",
        team_id="T1",
        conversation_id="C1",
        updated_at=polled_at,
        sync_version=2,
    )

    rows = warehouse._query(
        """
        SELECT cursor_ts, last_sync_type, status, updated_at
        FROM @slack_sync_state
        WHERE account = %s AND team_id = %s AND object_type = 'conversation' AND object_id = %s
        """,
        ("zrl", "T1", "C1"),
    )
    assert rows == [("1770000000.000009", "full", "ok", polled_at)]

    # A conversation with no state yet is recorded rather than silently skipped,
    # so it leaves the never-polled front of the rotation.
    warehouse.touch_slack_conversation_sync_state(
        account="zrl",
        team_id="T1",
        conversation_id="C2",
        updated_at=polled_at,
        sync_version=2,
    )
    fresh = warehouse._query(
        """
        SELECT cursor_ts, last_sync_type, status
        FROM @slack_sync_state
        WHERE account = %s AND team_id = %s AND object_type = 'conversation' AND object_id = %s
        """,
        ("zrl", "T1", "C2"),
    )
    assert fresh == [("", "sweep", "ok")]

    # A poll that answered proves the conversation is reachable, so a 'gone'
    # verdict from an earlier channel_not_found is cleared -- otherwise the
    # tombstone outlives the conversation's return. The cursor and sync type
    # are still preserved.
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type="conversation",
        object_id="C3",
        cursor_ts="1770000000.000011",
        last_sync_type="partial",
        status="gone",
        error="conversations.history failed: channel_not_found",
        updated_at=datetime(2026, 5, 1, tzinfo=UTC),
        sync_version=1,
    )
    warehouse.touch_slack_conversation_sync_state(
        account="zrl",
        team_id="T1",
        conversation_id="C3",
        updated_at=polled_at,
        sync_version=3,
    )
    healed = warehouse._query(
        """
        SELECT cursor_ts, last_sync_type, status, error, updated_at
        FROM @slack_sync_state
        WHERE account = %s AND team_id = %s AND object_type = 'conversation' AND object_id = %s
        """,
        ("zrl", "T1", "C3"),
    )
    assert healed == [("1770000000.000011", "partial", "ok", "", polled_at)]


def test_postgres_a_poll_that_answered_clears_a_transient_conversation_error(
    warehouse: PostgresWarehouse,
) -> None:
    """A quiet poll after a credential outage clears the outage's error.

    Only a poll that finds new messages writes a cursor (and with it
    status 'ok'); a quiet one only stamps the clock. Until 2026-12-02 that
    stamp kept an 'error' verdict, so 19 public channels that failed with
    token_revoked during the 2026-11-23 outage would have read 'error' forever
    once polled, holding the slack pipeline at attention with
    state_error_rows=19. The cursor and sync type are still preserved.
    """
    _provision_slack(warehouse)
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type="conversation",
        object_id="C-revoked",
        cursor_ts="1770000000.000012",
        last_sync_type="sweep",
        status="error",
        error="conversations.history failed: token_revoked",
        updated_at=datetime(2026, 11, 23, 18, 44, tzinfo=UTC),
        sync_version=1,
    )

    polled_at = datetime(2026, 12, 2, 19, tzinfo=UTC)
    warehouse.touch_slack_conversation_sync_state(
        account="zrl",
        team_id="T1",
        conversation_id="C-revoked",
        updated_at=polled_at,
        sync_version=2,
    )

    rows = warehouse._query(
        """
        SELECT cursor_ts, last_sync_type, status, error, updated_at
        FROM @slack_sync_state
        WHERE account = %s AND team_id = %s AND object_type = 'conversation' AND object_id = %s
        """,
        ("zrl", "T1", "C-revoked"),
    )
    assert rows == [("1770000000.000012", "sweep", "ok", "", polled_at)]


def test_postgres_public_sweep_retries_a_failed_channel_before_its_rotation_comes_round(
    warehouse: PostgresWarehouse,
) -> None:
    """A transient failure is retried within the hour, not a rotation later.

    The sweep orders by the last poll, and a failure stamps that clock, so a
    channel that failed went to the back of a ~5-day cold rotation: on
    2026-12-02 the 19 channels that failed with token_revoked on 2026-11-23
    had not been asked again, behind 6,471 channels last polled earlier. A
    failure older than the retry delay is offered first in its bucket; one
    that just failed waits, so a channel that keeps failing costs one call an
    hour, not one every pass.
    """
    now = datetime.now(tz=UTC)
    _provision_slack(warehouse)
    channel_ids = ("C-never", "C-polled-long-ago", "C-failed-earlier", "C-failed-just-now", "C-hot-failed")
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id=conversation_id,
                conversation_type="public_channel",
                is_member=0,
                raw_json=f'{{"id":"{conversation_id}"}}',
            )
            for conversation_id in channel_ids
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id=conversation_id,
                message_ts=f"1770000000.00000{index}",
                message_datetime=now - (timedelta(days=1) if conversation_id == "C-hot-failed" else timedelta(days=90)),
            )
            for index, conversation_id in enumerate(channel_ids)
        ]
    )
    states = {
        "C-polled-long-ago": ("ok", "", now - timedelta(days=30)),
        "C-failed-earlier": ("error", "conversations.history failed: token_revoked", now - timedelta(days=9)),
        "C-failed-just-now": ("error", "conversations.history failed: token_revoked", now - timedelta(minutes=5)),
        "C-hot-failed": ("error", "conversations.history failed: token_revoked", now - timedelta(hours=2)),
    }
    for conversation_id, (status, error, updated_at) in states.items():
        warehouse.insert_slack_sync_state(
            account="zrl",
            team_id="T1",
            object_type="conversation",
            object_id=conversation_id,
            cursor_ts="1770000000.000001",
            last_sync_type="sweep",
            status=status,
            error=error,
            updated_at=updated_at,
            sync_version=1,
        )

    swept = warehouse.load_slack_public_sweep_candidate_payloads(
        account="zrl", team_id="T1", hot_within_days=7, hot_limit=10, cold_limit=10
    )
    assert [payload["id"] for payload in swept] == [
        "C-hot-failed",
        "C-failed-earlier",
        "C-never",
        "C-polled-long-ago",
        "C-failed-just-now",
    ]

    # With a budget of one cold poll, the overdue retry is the one taken.
    one = warehouse.load_slack_public_sweep_candidate_payloads(
        account="zrl", team_id="T1", hot_within_days=7, hot_limit=0, cold_limit=1
    )
    assert [payload["id"] for payload in one] == ["C-failed-earlier"]


def test_postgres_mark_slack_conversation_inactive_excludes_it_from_active_loads(
    warehouse: PostgresWarehouse,
) -> None:
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(conversation_id="C-gone", raw_json='{"id":"C-gone"}'),
            _slack_conversation_row(conversation_id="C-live", raw_json='{"id":"C-live"}'),
        ]
    )

    warehouse.mark_slack_conversation_inactive(account="zrl", team_id="T1", conversation_id="C-gone")

    active = warehouse.load_slack_conversation_payloads(account="zrl", team_id="T1")
    assert active == [{"id": "C-live"}]

    archived = warehouse.load_slack_conversation_payloads(
        account="zrl", team_id="T1", archived_only=True
    )
    assert archived == [{"id": "C-gone"}]

    # Re-discovering the channel as active (is_archived=0) self-heals it.
    rediscovered_at = datetime.now(tz=UTC) + timedelta(seconds=1)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id="C-gone",
                raw_json='{"id":"C-gone"}',
                synced_at=rediscovered_at,
                sync_version=int(rediscovered_at.timestamp() * 1_000),
            )
        ]
    )
    healed = warehouse.load_slack_conversation_payloads(account="zrl", team_id="T1")
    assert {payload["id"] for payload in healed} == {"C-gone", "C-live"}


class _RecordingSlackClient:
    """Minimal Slack client for end-to-end runner tests against a real warehouse."""

    def __init__(self, responses):
        self._responses = {method: list(values) for method, values in responses.items()}
        self.calls = []

    def call(self, method, **params):
        self.calls.append((method, params))
        values = self._responses.get(method)
        if not values:
            raise AssertionError(f"Unexpected Slack call: {method} {params}")
        value = values.pop(0)
        if isinstance(value, Exception):
            raise value
        return value


def test_freshness_sync_end_to_end_archives_gone_channel_in_real_warehouse(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    # End-to-end: drive the real SlackSyncRunner freshness path through the real
    # PostgresWarehouse. A channel_not_found on one channel must not abort the run;
    # the channel must be archived in the DB and the next channel must still sync.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id="C_GONE",
                conversation_type="public_channel",
                raw_json=json.dumps({"id": "C_GONE", "is_channel": True, "latest": {"ts": "1999.000000"}}),
            ),
            _slack_conversation_row(
                conversation_id="C_OK",
                conversation_type="public_channel",
                raw_json=json.dumps({"id": "C_OK", "is_channel": True, "latest": {"ts": "1995.000000"}}),
            ),
        ]
    )
    client = _RecordingSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                SlackApiCallError("conversations.history failed: channel_not_found", code="channel_not_found"),
                {"ok": True, "messages": [{"ts": "1995.000000", "user": "U4", "text": "hi"}], "response_metadata": {}},
            ],
        }
    )

    summary = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logging.getLogger("test-freshness-e2e"),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()[0]

    assert summary.messages_written == 1

    # The dead channel is archived in the real DB; the healthy channel stays active.
    archived = warehouse._query(
        "SELECT conversation_id, is_archived FROM @slack_conversations ORDER BY conversation_id"
    )
    assert dict(archived) == {"C_GONE": 1, "C_OK": 0}

    # Subsequent active loads now skip the archived channel entirely.
    active_ids = {p["id"] for p in warehouse.load_slack_conversation_payloads(account="zrl", team_id="T1")}
    assert active_ids == {"C_OK"}

    # The healthy channel's message was persisted.
    persisted = warehouse._query(
        "SELECT conversation_id FROM @slack_messages WHERE is_deleted = 0 ORDER BY conversation_id"
    )
    assert [row[0] for row in persisted] == ["C_OK"]


def test_postgres_slack_conversation_loader_query_uses_stats_not_message_grouping(
    warehouse: PostgresWarehouse,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, str] = {}

    def fake_query(sql, params=None):
        captured["sql"] = sql
        return []

    monkeypatch.setattr(warehouse, "_query", fake_query)

    warehouse.load_slack_conversation_payloads(account="zrl", team_id="T1")

    assert "slack_conversation_stats AS m" in captured["sql"]
    assert "FROM @slack_messages" not in captured["sql"]
    assert "GROUP BY account, team_id, conversation_id" not in captured["sql"]


def test_postgres_slack_thread_missing_replies_filter_ignores_tombstones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    captured: dict[str, object] = {}

    def fake_query(sql, params=None):
        captured["sql"] = sql
        captured["params"] = params
        return []

    monkeypatch.setattr(warehouse, "_query", fake_query)

    warehouse.load_slack_thread_parent_refs(
        account="zrl",
        team_id="T1",
        missing_replies_only=True,
        order="oldest",
        limit=5,
    )

    assert "NOT EXISTS" in str(captured["sql"])
    assert "r.thread_ts = m.message_ts" in str(captured["sql"])
    assert "AND r.is_deleted = 0" in str(captured["sql"])
    assert "AND r.is_thread_reply = 1" in str(captured["sql"])
    assert "ORDER BY m.message_datetime ASC, m.message_ts ASC" in str(captured["sql"])
    assert captured["params"] == ("zrl", "T1", 5)


def test_postgres_slack_thread_parent_refs_bound_since_on_indexed_datetime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The numeric message_ts cutoff cannot use an index (it is an expression on
    # a text column), so the candidate query seq-scanned all 42M messages —
    # ~46 GB of buffer reads every ~5 minutes in production. The equivalent
    # message_datetime bound lets the thread-parents partial index range-scan
    # and stop at the cutoff.
    warehouse = object.__new__(PostgresWarehouse)
    captured: dict[str, object] = {}

    def fake_query(sql, params=None):
        captured["sql"] = sql
        captured["params"] = params
        return []

    monkeypatch.setattr(warehouse, "_query", fake_query)

    warehouse.load_slack_thread_parent_refs(
        account="zrl",
        team_id="T1",
        since_ts=1777000000.5,
        limit=5,
    )

    sql = str(captured["sql"])
    assert "m.message_datetime >= to_timestamp(%s)" in sql
    assert captured["params"] == ("zrl", "T1", 1777000000.5, 1777000000.5, 5)


def test_postgres_slack_thread_parent_refs_resume_from_a_complete_keyset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    captured: dict[str, object] = {}

    def fake_query(sql, params=None):
        captured["sql"] = sql
        captured["params"] = params
        return []

    monkeypatch.setattr(warehouse, "_query", fake_query)

    warehouse.load_slack_thread_parent_refs(
        account="zrl",
        team_id="T1",
        before_thread_ts="1777000000.500001",
        before_conversation_id="C123",
        limit=5,
    )

    sql = str(captured["sql"])
    assert (
        "(m.message_datetime, m.message_ts, m.conversation_id)"
        " < (to_timestamp(%s), %s, %s)"
    ) in sql
    assert "ORDER BY m.message_datetime DESC, m.message_ts DESC, m.conversation_id DESC" in sql
    assert captured["params"] == (
        "zrl",
        "T1",
        1777000000.500001,
        "1777000000.500001",
        "C123",
        5,
    )


def test_postgres_slack_thread_parent_refs_since_filters_rows(warehouse: PostgresWarehouse) -> None:
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", raw_json='{"id":"C1"}')]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="1770000000.000001",
                message_datetime=datetime(2026, 2, 1, 12, tzinfo=UTC),
                reply_count=1,
            ),
            _slack_message_row(
                conversation_id="C1",
                message_ts="1780000000.000001",
                message_datetime=datetime(2026, 5, 28, 12, tzinfo=UTC),
                reply_count=1,
            ),
        ]
    )

    refs = warehouse.load_slack_thread_parent_refs(
        account="zrl", team_id="T1", since_ts=1775000000.0
    )

    assert [ref["thread_ts"] for ref in refs] == ["1780000000.000001"]


def test_postgres_slack_thread_parent_refs_exclude_gone_conversations(
    warehouse: PostgresWarehouse,
) -> None:
    # Once a conversation is marked inactive (channel_not_found etc.), none of its
    # thread parents should ever be offered up for backfill again — trying them
    # wastes an API call that is guaranteed to fail the exact same way every time.
    _provision_slack(warehouse)
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(conversation_id="C-gone", raw_json='{"id":"C-gone"}'),
            _slack_conversation_row(conversation_id="C-live", raw_json='{"id":"C-live"}'),
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C-gone",
                message_ts="1770000000.000001",
                message_datetime=now,
                reply_count=1,
            ),
            _slack_message_row(
                conversation_id="C-live",
                message_ts="1770000000.000002",
                message_datetime=now,
                reply_count=1,
            ),
        ]
    )

    warehouse.mark_slack_conversation_inactive(account="zrl", team_id="T1", conversation_id="C-gone")

    refs = warehouse.load_slack_thread_parent_refs(account="zrl", team_id="T1")

    assert [ref["conversation_id"] for ref in refs] == ["C-live"]


def _insert_sync_state(
    warehouse: PostgresWarehouse,
    *,
    object_type: str,
    object_id: str,
    status: str,
    error: str = "",
) -> None:
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type=object_type,
        object_id=object_id,
        cursor_ts="",
        last_sync_type="thread_replies" if object_type == "thread" else "partial",
        status=status,
        error=error,
        updated_at=datetime(2026, 5, 19, 12, tzinfo=UTC),
        sync_version=1,
    )


def test_slack_sync_state_loads_every_non_thread_row_and_only_the_threads_asked_for(
    warehouse: PostgresWarehouse,
) -> None:
    """Thread rows are nearly all of ops.slack_sync_state and no stage reads them all.

    Every Slack job used to materialise the whole table into a dict, seconds
    per run. The run-wide load is
    every non-thread row -- every conversation's polling state stays loaded,
    which is what S1's freshness and coverage passes decide from -- and the
    thread-replies stage fetches only its current batch's threads.
    """
    _provision_slack(warehouse)
    for object_type, object_id in (
        ("conversation", "C1"),
        ("conversation", "D1"),
        ("conversation_list", "public_channel"),
        ("read_state", "D1"),
        ("thread", "C1:1700.0001"),
        ("thread", "C1:1700.0002"),
        ("thread", "C2:1700.0003"),
    ):
        _insert_sync_state(warehouse, object_type=object_type, object_id=object_id, status="ok")
    warehouse.insert_slack_sync_state(
        account="zrl", team_id="T-other", object_type="thread", object_id="C1:1700.0001",
        cursor_ts="", last_sync_type="thread_replies", status="gone", error="",
        updated_at=datetime(2026, 5, 19, 12, tzinfo=UTC), sync_version=1,
    )

    run_wide = warehouse.load_slack_non_thread_sync_state()
    assert set(run_wide) == {
        ("zrl", "T1", "conversation", "C1"),
        ("zrl", "T1", "conversation", "D1"),
        ("zrl", "T1", "conversation_list", "public_channel"),
        ("zrl", "T1", "read_state", "D1"),
    }
    assert run_wide[("zrl", "T1", "conversation", "D1")]["status"] == "ok"

    threads = warehouse.load_slack_thread_sync_state(
        account="zrl", team_id="T1", object_ids=["C1:1700.0001", "C2:1700.0003", "C9:missing"]
    )
    assert set(threads) == {
        ("zrl", "T1", "thread", "C1:1700.0001"),
        ("zrl", "T1", "thread", "C2:1700.0003"),
    }
    assert threads[("zrl", "T1", "thread", "C1:1700.0001")]["status"] == "ok"
    assert warehouse.load_slack_thread_sync_state(account="zrl", team_id="T1", object_ids=[]) == {}

    # Both reads are index-backed: the run-wide one by a partial index over
    # the non-thread rows, the batch one by the scope index.
    warehouse._command("ANALYZE @slack_sync_state")
    with warehouse._connection.cursor() as cursor:
        cursor.execute("SET enable_seqscan = off")
        try:
            cursor.execute(
                warehouse._expand_relations(
                    "EXPLAIN SELECT * FROM @slack_sync_state WHERE object_type <> 'thread'"
                )
            )
            non_thread_plan = "\n".join(row[0] for row in cursor.fetchall())
            cursor.execute(
                warehouse._expand_relations(
                    "EXPLAIN SELECT * FROM @slack_sync_state WHERE account = 'zrl' AND team_id = 'T1' "
                    "AND object_type = 'thread' AND object_id = ANY(ARRAY['C1:1700.0001'])"
                )
            )
            thread_plan = "\n".join(row[0] for row in cursor.fetchall())
        finally:
            cursor.execute("RESET enable_seqscan")
    assert "slack_sync_state_non_thread_idx" in non_thread_plan
    assert "Seq Scan" not in thread_plan


def test_postgres_slack_thread_parent_refs_skip_gone_but_retry_errors(
    warehouse: PostgresWarehouse,
) -> None:
    # skip_known_errors permanently drops threads recorded as 'gone' (deleted
    # parent / dead channel — retrying is a guaranteed identical failure) but
    # keeps offering threads whose last attempt was a transient 'error', so
    # they self-heal instead of freezing in the failing count forever.
    _provision_slack(warehouse)
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(conversation_id=cid, raw_json=f'{{"id":"{cid}"}}')
            for cid in ("C-gone", "C-error", "C-fresh")
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id=cid,
                message_ts=ts,
                message_datetime=now,
                reply_count=1,
            )
            for cid, ts in (
                ("C-gone", "1770000000.000001"),
                ("C-error", "1770000000.000002"),
                ("C-fresh", "1770000000.000003"),
            )
        ]
    )
    _insert_sync_state(
        warehouse,
        object_type="thread",
        object_id="C-gone:1770000000.000001",
        status="gone",
        error="conversations.replies failed: thread_not_found",
    )
    _insert_sync_state(
        warehouse,
        object_type="thread",
        object_id="C-error:1770000000.000002",
        status="error",
        error="conversations.replies failed: internal_error",
    )

    refs = warehouse.load_slack_thread_parent_refs(account="zrl", team_id="T1", skip_known_errors=True)

    assert sorted(ref["conversation_id"] for ref in refs) == ["C-error", "C-fresh"]


def test_postgres_slack_conversation_payloads_skip_gone_but_retry_errors(
    warehouse: PostgresWarehouse,
) -> None:
    # The archived-only coverage stages: a gone verdict on an archived
    # conversation is never retried, a transient error always is. (A live
    # conversation's gone verdict is retried; see
    # test_postgres_a_gone_verdict_holds_only_while_the_conversation_is_archived.)
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(conversation_id=cid, is_archived=1, raw_json=f'{{"id":"{cid}"}}')
            for cid in ("C-gone", "C-error", "C-fresh")
        ]
    )
    _insert_sync_state(
        warehouse,
        object_type="conversation",
        object_id="C-gone",
        status="gone",
        error="conversations.history failed: channel_not_found",
    )
    _insert_sync_state(
        warehouse,
        object_type="conversation",
        object_id="C-error",
        status="error",
        error="conversations.history failed: fatal_error",
    )

    payloads = warehouse.load_slack_conversation_payloads(
        account="zrl", team_id="T1", archived_only=True, skip_known_errors=True
    )

    assert sorted(p["id"] for p in payloads) == ["C-error", "C-fresh"]


def test_postgres_known_slack_conversation_ids_separate_unseen_from_unchanged(
    warehouse: PostgresWarehouse,
) -> None:
    """The freshness pass needs "we have never seen this" to be a distinct answer.

    Its candidates come from the cached conversations table, so an id the change feed
    names but no row exists for is silently dropped -- which is what made a newly
    created group DM wait 13.6 hours for the paged discovery walk on 2026-08-27.
    """
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="D-known", raw_json='{"id":"D-known"}')]
    )

    known = warehouse.load_slack_known_conversation_ids(
        account="zrl", team_id="T1", conversation_ids=["D-known", "D-never-seen"]
    )

    assert known == {"D-known"}
    assert warehouse.load_slack_known_conversation_ids(account="zrl", team_id="T1", conversation_ids=[]) == set()
    # Scoped to the account/workspace: another workspace's id is not "known" here.
    assert (
        warehouse.load_slack_known_conversation_ids(
            account="zrl", team_id="T-other", conversation_ids=["D-known"]
        )
        == set()
    )


def test_postgres_slack_member_candidates_skip_gone_but_retry_errors(
    warehouse: PostgresWarehouse,
) -> None:
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id=cid,
                conversation_type="private_channel",
                raw_json=f'{{"id":"{cid}"}}',
            )
            for cid in ("G-gone", "G-error", "G-fresh")
        ]
    )
    _insert_sync_state(
        warehouse,
        object_type="conversation_members",
        object_id="G-gone",
        status="gone",
        error="conversations.members failed: channel_not_found",
    )
    _insert_sync_state(
        warehouse,
        object_type="conversation_members",
        object_id="G-error",
        status="error",
        error="conversations.members failed: internal_error",
    )

    payloads = warehouse.load_slack_member_sync_candidate_payloads(account="zrl", team_id="T1", skip_known_errors=True)

    assert sorted(p["id"] for p in payloads) == ["G-error", "G-fresh"]


def test_postgres_ensure_slack_tables_reclassifies_legacy_gone_errors(
    warehouse: PostgresWarehouse,
) -> None:
    # Rows written before the 'gone' status existed recorded terminal
    # channel/thread-gone failures as status 'error', which the pipeline health
    # dashboard counts as actively failing forever (they are never retried, so
    # nothing ever resolves them). ensure_slack_tables reclassifies them in
    # place; transient errors are left alone for retry.
    warehouse.ensure_slack_tables()
    legacy = {
        "C-dead:1770000000.000001": ("thread", "conversations.replies failed: channel_not_found"),
        "C-dead-thread:1770000000.000002": ("thread", "conversations.replies failed: thread_not_found"),
        "C-left": ("conversation", "conversations.history failed: not_in_channel"),
        "C-archived": ("conversation", "conversations.history failed: is_archived"),
        "G-dead": ("conversation_members", "conversations.members failed: channel_not_found"),
        "C-flaky": ("conversation", "conversations.history failed: fatal_error"),
    }
    for object_id, (object_type, error) in legacy.items():
        _insert_sync_state(
            warehouse,
            object_type=object_type,
            object_id=object_id,
            status="error",
            error=error,
        )

    warehouse.ensure_slack_tables()

    states = {
        **warehouse.load_slack_non_thread_sync_state(),
        **warehouse.load_slack_thread_sync_state(
            account="zrl", team_id="T1",
            object_ids=["C-dead:1770000000.000001", "C-dead-thread:1770000000.000002"],
        ),
    }
    by_id = {key[3]: state for key, state in states.items() if key[3] in legacy}
    assert by_id["C-dead:1770000000.000001"]["status"] == "gone"
    assert by_id["C-dead-thread:1770000000.000002"]["status"] == "gone"
    assert by_id["C-left"]["status"] == "gone"
    assert by_id["C-archived"]["status"] == "gone"
    assert by_id["G-dead"]["status"] == "gone"
    # The recorded failure itself is preserved as the reason the object is gone.
    assert by_id["C-left"]["error"] == "conversations.history failed: not_in_channel"
    # A transient failure stays a retryable error.
    assert by_id["C-flaky"]["status"] == "error"


def test_postgres_slack_read_state_candidates_use_stats_latest_message_at(
    warehouse: PostgresWarehouse,
) -> None:
    recent = datetime.now(tz=UTC)
    old = datetime(2026, 1, 1, 12, tzinfo=UTC)
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(conversation_id="C-recent", raw_json='{"id":"C-recent","last_read":"0"}'),
            _slack_conversation_row(conversation_id="C-old", raw_json='{"id":"C-old","last_read":"0"}'),
            _slack_conversation_row(conversation_id="C-empty", raw_json='{"id":"C-empty","last_read":"0"}'),
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C-recent",
                message_ts="1770000000.000001",
                message_datetime=recent,
            ),
            _slack_message_row(
                conversation_id="C-old",
                message_ts="1760000000.000001",
                message_datetime=old,
            ),
        ]
    )

    payloads = warehouse.load_slack_read_state_candidate_payloads(account="zrl", team_id="T1")

    assert payloads == [{"id": "C-recent", "last_read": "0"}]


def test_postgres_slack_read_state_candidates_rotate_by_last_refresh(
    warehouse: PostgresWarehouse,
) -> None:
    # The read-state pass refreshes `last_read` for a bounded number of
    # conversations a run. Ordered by recent activity alone it refreshed the
    # same most-active 25 every run, and every other conversation kept the
    # last_read it had when it last ranked: on 2026-10-03 six of eight sampled
    # conversations were behind Slack, one by 105 days, and 110 approved
    # mark-reads could never be observed. So candidates rotate: never-refreshed
    # first, then those the warehouse thinks are unread (only Zach reading them
    # can change that), oldest refresh first; one already read waits.
    now = datetime.now(tz=UTC)
    _provision_slack(warehouse)
    warehouse.insert_slack_conversations(
        [
            # Read up to its newest message: nothing to learn until a new one lands.
            _slack_conversation_row(conversation_id="D-read", raw_json=f'{{"id":"D-read","last_read":"{now.timestamp() + 60:.6f}"}}'),
            # Unread as far as the warehouse knows, refreshed long ago.
            _slack_conversation_row(conversation_id="D-stale", raw_json='{"id":"D-stale","last_read":"1700000000.000001"}'),
            # Unread too, but refreshed a minute ago, and the busiest.
            _slack_conversation_row(conversation_id="D-fresh", raw_json='{"id":"D-fresh","last_read":"1700000000.000001"}'),
            # Never refreshed at all.
            _slack_conversation_row(conversation_id="D-new", raw_json='{"id":"D-new","last_read":"1700000000.000001"}'),
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(conversation_id="D-read", message_ts=f"{(now - timedelta(hours=3)).timestamp():.6f}", message_datetime=now - timedelta(hours=3)),
            _slack_message_row(conversation_id="D-stale", message_ts=f"{(now - timedelta(hours=2)).timestamp():.6f}", message_datetime=now - timedelta(hours=2)),
            _slack_message_row(conversation_id="D-fresh", message_ts=f"{(now - timedelta(minutes=1)).timestamp():.6f}", message_datetime=now - timedelta(minutes=1)),
            _slack_message_row(conversation_id="D-new", message_ts=f"{(now - timedelta(days=5)).timestamp():.6f}", message_datetime=now - timedelta(days=5)),
        ]
    )
    warehouse.touch_slack_read_state_sync_state(
        account="zrl", team_id="T1", conversation_ids=["D-read", "D-stale"], updated_at=now - timedelta(hours=6), sync_version=1
    )
    warehouse.touch_slack_read_state_sync_state(
        account="zrl", team_id="T1", conversation_ids=["D-fresh"], updated_at=now - timedelta(minutes=1), sync_version=2
    )

    payloads = warehouse.load_slack_read_state_candidate_payloads(account="zrl", team_id="T1")

    assert [payload["id"] for payload in payloads] == ["D-new", "D-stale", "D-fresh", "D-read"]
    limited = warehouse.load_slack_read_state_candidate_payloads(account="zrl", team_id="T1", limit=2)
    assert [payload["id"] for payload in limited] == ["D-new", "D-stale"]


def test_postgres_slack_read_state_stamp_is_its_own_sync_state(
    warehouse: PostgresWarehouse,
) -> None:
    # The stamp says when last_read was refreshed. It must not touch the
    # conversation's history cursor, which the freshness schedule reads.
    _provision_slack(warehouse)
    _insert_sync_state(warehouse, object_type="conversation", object_id="D1", status="ok")
    stamped_at = datetime(2026, 10, 3, 20, tzinfo=UTC)

    warehouse.touch_slack_read_state_sync_state(
        account="zrl", team_id="T1", conversation_ids=["D1"], updated_at=stamped_at, sync_version=7
    )
    warehouse.touch_slack_read_state_sync_state(
        account="zrl", team_id="T1", conversation_ids=[], updated_at=stamped_at, sync_version=8
    )

    states = warehouse.load_slack_non_thread_sync_state()
    assert states[("zrl", "T1", "read_state", "D1")]["updated_at"] == stamped_at
    assert states[("zrl", "T1", "conversation", "D1")]["updated_at"] == datetime(2026, 5, 19, 12, tzinfo=UTC)


def test_postgres_slack_read_state_candidate_query_uses_stats_not_message_grouping(
    warehouse: PostgresWarehouse,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, str] = {}

    def fake_query(sql, params=None):
        captured["sql"] = sql
        return []

    monkeypatch.setattr(warehouse, "_query", fake_query)

    warehouse.load_slack_read_state_candidate_payloads(account="zrl", team_id="T1")

    assert "slack_conversation_stats AS m" in captured["sql"]
    assert "FROM @slack_messages" not in captured["sql"]
    assert "GROUP BY account, team_id, conversation_id" not in captured["sql"]


def test_postgres_slack_account_state_query_does_not_materialize_recent_messages(warehouse: PostgresWarehouse) -> None:
    sql = warehouse._slack_account_state_items_select_sql()

    assert "recent_messages AS NOT MATERIALIZED" in sql
    assert "current_conversations AS NOT MATERIALIZED" in sql


def test_postgres_slack_account_state_refresh_uses_content_version_for_conversation_changes(
    warehouse: PostgresWarehouse,
) -> None:
    now = datetime.now(tz=UTC)
    _seed_slack_inbox_scope(warehouse, now=now)
    old = now - timedelta(hours=6)
    _seed_slack_dm(warehouse, conversation_id="D1", now=now, synced_at=old)
    warehouse.refresh_slack_account_state_items(
        account="zrl", team_id="T1", synced_at=now - timedelta(hours=3)
    )

    # Re-listing the same conversation is an observation for discovery health,
    # not an inbox-content change.  The message upsert is likewise a no-op.
    _seed_slack_dm(warehouse, conversation_id="D1", now=now, synced_at=now)
    result = warehouse.refresh_slack_account_state_items(
        account="zrl", team_id="T1", synced_at=now
    )

    assert result.mode == "incremental"
    assert result.changed_conversations == 0
    assert warehouse._query(
        "SELECT synced_at FROM @slack_conversations WHERE conversation_id = 'D1'"
    ) == [(now,)]


def test_postgres_existing_slack_message_ids_only_returns_top_level_messages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warehouse = object.__new__(PostgresWarehouse)
    captured: dict[str, object] = {}

    def fake_query(sql, params=None):
        captured["sql"] = sql
        captured["params"] = params
        return [("1713974400.000100",)]

    monkeypatch.setattr(warehouse, "_query", fake_query)

    message_ids = warehouse.existing_slack_message_ids(
        account="zrl",
        team_id="T1",
        conversation_id="C1",
        oldest_ts="1713974000.000000",
        latest_ts="1713975000.000000",
    )

    assert message_ids == {"1713974400.000100"}
    assert "AND is_deleted = 0" in str(captured["sql"])
    assert "AND is_thread_reply = 0" in str(captured["sql"])
    assert "message_datetime >= to_timestamp(%s)" in str(captured["sql"])
    assert "message_datetime <= to_timestamp(%s)" in str(captured["sql"])
    assert "NULLIF(message_ts" not in str(captured["sql"])
    assert captured["params"] == ("zrl", "T1", "C1", 1713974000.0, 1713975000.0)


def test_postgres_message_upsert_preserves_latest_tombstone(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()

    warehouse.insert_messages([_message_row(message_id="m1", subject="live", labels=["INBOX"], sync_version=10)])
    warehouse.insert_messages([_message_row(message_id="m1", subject="deleted", labels=[], sync_version=20, is_deleted=1)])

    assert warehouse.existing_message_ids(account="zach@example.test", message_ids=["m1"]) == set()
    rows = warehouse._query("SELECT subject, is_deleted, sync_version FROM @gmail_messages WHERE message_id = %s", ("m1",))
    assert rows == [("deleted", 1, 20)]


def test_postgres_gmail_clean_inbox_view_matches_current_state(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()

    warehouse.insert_messages(
        [
            _message_row(message_id="m1", subject="older", labels=["INBOX"], sync_version=10),
            {
                **_message_row(message_id="m2", subject="newer", labels=["INBOX", "UNREAD"], sync_version=11),
                "internal_date": datetime(2026, 5, 19, 13, tzinfo=UTC),
            },
        ]
    )

    rows = warehouse._query(
        """
        SELECT thread_id, subject, state, unread_count, important_count, thread_messages_json
        FROM @clean_gmail_inbox
        """
    )

    assert len(rows) == 1
    assert rows[0][0:5] == ("thread-1", "newer", "unread", 1, 0)
    assert "body_markdown_clean" in rows[0][5]


def test_postgres_gmail_clean_inbox_preview_uses_byte_prefix(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()
    preview = ("a" * 998) + "€" + "after"
    expected = preview.encode("utf-8")[:1000].decode("utf-8", errors="ignore")
    row = _message_row(message_id="m1", subject="subject", labels=["INBOX"], sync_version=10)
    row["body_markdown_clean"] = preview

    warehouse.insert_messages([row])

    rows = warehouse._query("SELECT latest_preview FROM @clean_gmail_inbox")

    assert rows == [(expected,)]


def test_postgres_gmail_clean_inbox_ties_latest_message_by_lowest_message_id(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()
    lower = _message_row(message_id="a", subject="lower", labels=["INBOX"], sync_version=10)
    higher = _message_row(message_id="b", subject="higher", labels=["INBOX"], sync_version=11)

    warehouse.insert_messages([higher, lower])

    rows = warehouse._query("SELECT subject FROM @clean_gmail_inbox")

    assert rows == [("lower",)]


def test_postgres_calendar_transcript_views_use_latest_grouping(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_calendar_tables()
    warehouse.ensure_apple_voice_memos_tables()
    older = datetime(2026, 5, 19, 11, tzinfo=UTC)
    newer = datetime(2026, 5, 19, 12, tzinfo=UTC)

    warehouse.insert_calendar_events(
        [
            _default_row(
                CALENDAR_EVENT_COLUMNS,
                account="calendar-a",
                calendar_id="primary",
                event_id="event-1",
                summary="old calendar",
                start_at=older,
                end_at=older,
                synced_at=older,
                sync_version=1,
            ),
            _default_row(
                CALENDAR_EVENT_COLUMNS,
                account="calendar-b",
                calendar_id="primary",
                event_id="event-1",
                summary="new calendar",
                start_at=newer,
                end_at=newer,
                synced_at=newer,
                sync_version=2,
            ),
        ]
    )
    warehouse.insert_apple_voice_memos_files(
        [
            _default_row(
                VOICE_MEMO_FILE_COLUMNS,
                account="recording-account",
                recording_id="rec-1",
                title="recording title",
                recorded_at=older,
                created_at=older,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_apple_voice_memos_enrichments(
        [
            _default_row(
                VOICE_MEMO_ENRICHMENT_COLUMNS,
                source="apple_voice_memos",
                account="recording-account",
                recording_id="rec-1",
                content_sha256="sha-old",
                provider="agent",
                model="old",
                prompt_version="v1",
                status="completed",
                calendar_event_id="event-1",
                title="old title",
                created_at=older,
                sync_version=1,
            ),
            _default_row(
                VOICE_MEMO_ENRICHMENT_COLUMNS,
                source="apple_voice_memos",
                account="recording-account",
                recording_id="rec-1",
                content_sha256="sha-new",
                provider="agent",
                model="new",
                prompt_version="v1",
                status="completed",
                calendar_event_id="event-1",
                title="new title",
                created_at=newer,
                sync_version=2,
            ),
        ]
    )

    rows = warehouse._query(
        """
        SELECT calendar_account, calendar_title, recording_id, title, created_at
        FROM @clean_calendar_with_transcripts
        """
    )

    assert rows == [("calendar-b", "new calendar", "rec-1", "new title", newer)]


def test_postgres_voice_memo_ensure_can_skip_runtime_content_hash_backfill(warehouse: PostgresWarehouse) -> None:
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    warehouse.insert_apple_voice_memos_files(
        [
            _default_row(
                VOICE_MEMO_FILE_COLUMNS,
                account="zach@example.test",
                recording_id="rec-1",
                content_sha256="audio-hash",
                created_at=now,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_apple_voice_memos_transcription_runs(
        [
            _default_row(
                VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                source="apple_voice_memos",
                account="zach@example.test",
                recording_id="rec-1",
                provider="assemblyai",
                content_sha256="",
                requested_at=now,
                sync_version=1,
            )
        ]
    )

    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    assert warehouse._query("SELECT content_sha256 FROM @apple_voice_memos_transcription_runs") == [("",)]

    warehouse.ensure_apple_voice_memos_tables()
    assert warehouse._query("SELECT content_sha256 FROM @apple_voice_memos_transcription_runs") == [("audio-hash",)]


def test_postgres_audio_transcripts_seed_once_from_completed_voice_runs(warehouse: PostgresWarehouse) -> None:
    """Months of voice transcripts predate the per-sha table: a fresh table is
    filled from them, once, so a copy of an old memo is a hit immediately."""
    now = datetime(2026, 10, 24, 12, tzinfo=UTC)
    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)

    def run(recording_id: str, sha: str, status: str, result: dict) -> dict:
        return _default_row(
            VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
            source="apple_voice_memos",
            account="zach@example.test",
            recording_id=recording_id,
            provider="assemblyai",
            provider_transcript_id=str(result.get("id", "")),
            content_sha256=sha,
            status=status,
            raw_result_json=json.dumps(result),
            requested_at=now,
            completed_at=now,
            sync_version=1,
        )

    warehouse.insert_apple_voice_memos_transcription_runs(
        [
            run("rec-1", "sha-done", "completed", {"id": "tx-1", "status": "completed", "text": "hello"}),
            run("rec-2", "sha-failed", "error", {}),
            run("rec-3", "", "completed", {"id": "tx-3", "status": "completed", "text": "no hash"}),
        ]
    )

    warehouse.ensure_audio_transcript_tables()

    assert warehouse.load_audio_transcript(content_sha256="sha-done", provider="assemblyai") == {
        "id": "tx-1",
        "status": "completed",
        "text": "hello",
    }
    assert warehouse.load_audio_transcript(content_sha256="sha-failed", provider="assemblyai") is None
    assert warehouse._query("SELECT count(*) FROM @audio_transcripts") == [(1,)]

    # Once the table holds anything the seed is skipped; new results arrive
    # through the transcriber, not by re-reading every run.
    warehouse.insert_apple_voice_memos_transcription_runs(
        [run("rec-4", "sha-later", "completed", {"id": "tx-4", "status": "completed", "text": "later"})]
    )
    warehouse.ensure_audio_transcript_tables()
    assert warehouse.load_audio_transcript(content_sha256="sha-later", provider="assemblyai") is None


def test_postgres_apple_notes_revision_history_keeps_latest_state(warehouse: PostgresWarehouse) -> None:
    older = datetime(2026, 5, 21, 12, tzinfo=UTC)
    newer = datetime(2026, 5, 21, 13, tzinfo=UTC)
    warehouse.ensure_apple_notes_tables()

    warehouse.insert_apple_notes(
        [
            _default_row(
                APPLE_NOTE_COLUMNS,
                account="zach@example.test",
                note_id="note-1",
                latest_revision_id="rev-old",
                title="old",
                modified_at=older,
                ingested_at=older,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_apple_notes(
        [
            _default_row(
                APPLE_NOTE_COLUMNS,
                account="zach@example.test",
                note_id="note-1",
                latest_revision_id="rev-new",
                title="new",
                modified_at=newer,
                ingested_at=newer,
                sync_version=2,
            )
        ]
    )
    warehouse.insert_apple_note_revisions(
        [
            _default_row(
                APPLE_NOTE_REVISION_COLUMNS,
                account="zach@example.test",
                note_id="note-1",
                revision_id="rev-old",
                title="old",
                modified_at=older,
                exported_at=older,
                ingested_at=older,
                sync_version=1,
            ),
            _default_row(
                APPLE_NOTE_REVISION_COLUMNS,
                account="zach@example.test",
                note_id="note-1",
                revision_id="rev-new",
                title="new",
                modified_at=newer,
                exported_at=newer,
                ingested_at=newer,
                sync_version=2,
            ),
        ]
    )
    warehouse.insert_apple_note_attachments(
        [
            _default_row(
                APPLE_NOTE_ATTACHMENT_COLUMNS,
                account="zach@example.test",
                note_id="note-1",
                revision_id="rev-new",
                attachment_id="att-1",
                filename="photo.txt",
                content_sha256="att-sha",
                ingested_at=newer,
                sync_version=2,
            )
        ]
    )

    latest = warehouse._query("SELECT latest_revision_id, title FROM @apple_notes WHERE note_id = %s", ("note-1",))
    revisions = warehouse._query("SELECT revision_id FROM @apple_note_revisions WHERE note_id = %s ORDER BY revision_id", ("note-1",))
    attachments = warehouse._query("SELECT attachment_id FROM @apple_note_attachments WHERE note_id = %s", ("note-1",))

    assert latest == [("rev-new", "new")]
    assert revisions == [("rev-new",), ("rev-old",)]
    assert attachments == [("att-1",)]


def test_postgres_slack_account_state_uses_empty_actor_for_missing_user(warehouse: PostgresWarehouse) -> None:
    now = datetime.now(tz=UTC)
    message_ts = f"{int(now.timestamp())}.000001"
    _provision_slack(warehouse)
    warehouse.insert_slack_account_identities(
        [
            _default_row(
                SLACK_ACCOUNT_IDENTITY_COLUMNS,
                account="zrl",
                team_id="T1",
                user_id="U_SELF",
                synced_at=now,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_slack_conversations(
        [
            _default_row(
                SLACK_CONVERSATION_COLUMNS,
                account="zrl",
                team_id="T1",
                conversation_id="C1",
                conversation_type="mpim",
                name="mpdm-test",
                is_mpim=1,
                is_member=1,
                raw_json='{"last_read":"0"}',
                created_at=now,
                synced_at=now,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_slack_messages(
        [
            _default_row(
                SLACK_MESSAGE_COLUMNS,
                account="zrl",
                team_id="T1",
                conversation_id="C1",
                message_ts=message_ts,
                message_datetime=now,
                thread_ts=message_ts,
                user_id="U_MISSING",
                text="hello",
                raw_json="{}",
                synced_at=now,
                sync_version=1,
            )
        ]
    )

    warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now)

    assert warehouse._query("SELECT actor_name FROM @slack_account_state_item_rows WHERE is_deleted = 0") == [("",)]


def _seed_slack_inbox_scope(warehouse: PostgresWarehouse, *, now: datetime) -> None:
    _provision_slack(warehouse)
    warehouse.insert_slack_account_identities(
        [
            _default_row(
                SLACK_ACCOUNT_IDENTITY_COLUMNS,
                account="zrl",
                team_id="T1",
                user_id="U_SELF",
                synced_at=now,
                sync_version=1,
            )
        ]
    )


def _seed_slack_dm(
    warehouse: PostgresWarehouse,
    *,
    conversation_id: str,
    now: datetime,
    synced_at: datetime,
    message_ts: str | None = None,
    is_deleted: int = 0,
) -> None:
    message_ts = message_ts or f"{int(now.timestamp())}.{conversation_id[-1]}00001"
    warehouse.insert_slack_conversations(
        [
            _default_row(
                SLACK_CONVERSATION_COLUMNS,
                account="zrl",
                team_id="T1",
                conversation_id=conversation_id,
                conversation_type="im",
                is_im=1,
                raw_json='{"last_read":"0"}',
                created_at=now,
                synced_at=synced_at,
                sync_version=int(synced_at.timestamp() * 1_000),
            )
        ]
    )
    warehouse.insert_slack_messages(
        [
            _default_row(
                SLACK_MESSAGE_COLUMNS,
                account="zrl",
                team_id="T1",
                conversation_id=conversation_id,
                message_ts=message_ts,
                message_datetime=now,
                thread_ts=message_ts,
                user_id="U_OTHER",
                text="hello",
                raw_json="{}",
                is_deleted=is_deleted,
                synced_at=synced_at,
                sync_version=int(synced_at.timestamp() * 1_000),
            )
        ]
    )


def _inbox_rows(warehouse: PostgresWarehouse) -> dict[str, tuple[int, int]]:
    rows = warehouse._query(
        "SELECT container_id, is_deleted, sync_version FROM @slack_account_state_item_rows ORDER BY container_id"
    )
    return {str(container): (int(deleted), int(version)) for container, deleted, version in rows}


def test_postgres_slack_account_state_refresh_combines_changes_with_bounded_reconciliation(
    warehouse: PostgresWarehouse,
) -> None:
    now = datetime.now(tz=UTC)
    _seed_slack_inbox_scope(warehouse, now=now)
    _seed_slack_dm(warehouse, conversation_id="D1", now=now, synced_at=now - timedelta(hours=6))

    first = warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now - timedelta(hours=3))
    assert first.mode == "full"
    before = _inbox_rows(warehouse)
    assert before["D1"][0] == 0

    _seed_slack_dm(warehouse, conversation_id="D2", now=now, synced_at=now)
    second = warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now)

    assert second.mode == "incremental"
    assert second.changed_conversations == 1
    assert second.reconciled_conversations == 2
    after = _inbox_rows(warehouse)
    assert after["D2"][0] == 0
    # The only older conversation is the bounded correctness-backstop slice.
    assert after["D1"][0] == 0
    assert after["D1"][1] > before["D1"][1]


def test_postgres_slack_account_state_refresh_ignores_messages_outside_the_inbox_scope(
    warehouse: PostgresWarehouse,
) -> None:
    now = datetime.now(tz=UTC)
    old = now - timedelta(hours=6)
    _seed_slack_inbox_scope(warehouse, now=now)
    _seed_slack_dm(warehouse, conversation_id="D1", now=now, synced_at=old)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id="C-public",
                conversation_type="public_channel",
                is_member=0,
                synced_at=old,
                sync_version=int(old.timestamp() * 1_000),
            )
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C-public",
                message_ts=f"{int(old.timestamp())}.000001",
                message_datetime=old,
                synced_at=old,
                sync_version=int(old.timestamp() * 1_000),
            )
        ]
    )
    warehouse.refresh_slack_account_state_items(
        account="zrl", team_id="T1", synced_at=now - timedelta(hours=3)
    )

    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C-public",
                message_ts=f"{int(now.timestamp())}.000001",
                message_datetime=now,
                synced_at=now,
                sync_version=int(now.timestamp() * 1_000),
            )
        ]
    )
    result = warehouse.refresh_slack_account_state_items(
        account="zrl", team_id="T1", synced_at=now
    )

    # Public channels the account is not a member of can be extremely busy,
    # but none of the four inbox branches can emit an item for them.  Feeding
    # them into the scoped refresh was 118/145 production candidates and made
    # one five-minute refresh read 154k heap blocks for no possible output.
    assert result.changed_conversations == 0


def test_postgres_slack_account_state_refresh_tombstones_items_of_changed_conversations(
    warehouse: PostgresWarehouse,
) -> None:
    now = datetime.now(tz=UTC)
    _seed_slack_inbox_scope(warehouse, now=now)
    _seed_slack_dm(warehouse, conversation_id="D1", now=now, synced_at=now - timedelta(hours=6))
    _seed_slack_dm(warehouse, conversation_id="D2", now=now, synced_at=now - timedelta(hours=6))
    warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now - timedelta(hours=3))

    # The only message in D1 is deleted upstream; D2 is untouched.
    _seed_slack_dm(warehouse, conversation_id="D1", now=now, synced_at=now, is_deleted=1)
    warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now)

    rows = _inbox_rows(warehouse)
    assert rows["D1"][0] == 1
    assert rows["D2"][0] == 0


def test_postgres_slack_account_state_refresh_ages_out_items_without_touching_their_conversation(
    warehouse: PostgresWarehouse,
) -> None:
    now = datetime.now(tz=UTC)
    _seed_slack_inbox_scope(warehouse, now=now)
    _seed_slack_dm(warehouse, conversation_id="D1", now=now, synced_at=now - timedelta(hours=6))
    warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now - timedelta(hours=3))
    warehouse._command(
        "UPDATE @slack_account_state_item_rows"
        " SET item_id = 'orphan', container_id = 'D-orphan', latest_activity_at = %s"
        " WHERE container_id = 'D1'",
        (now - timedelta(days=40),),
    )

    result = warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now)

    assert result.mode == "incremental"
    rows = _inbox_rows(warehouse)
    assert rows["D-orphan"][0] == 1
    assert rows["D1"][0] == 0


def test_postgres_slack_account_state_refresh_reconciles_a_bounded_daily_slice(
    warehouse: PostgresWarehouse,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from personal_data_warehouse.postgres import SLACK_ACCOUNT_STATE_RECONCILE_BATCH_SIZE

    now = datetime.now(tz=UTC)
    _seed_slack_inbox_scope(warehouse, now=now)
    for index in range(SLACK_ACCOUNT_STATE_RECONCILE_BATCH_SIZE + 2):
        _seed_slack_dm(
            warehouse,
            conversation_id=f"D{index:03d}",
            now=now,
            synced_at=now - timedelta(days=3),
        )
    warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now - timedelta(days=2))

    scoped_calls: list[bool] = []
    original = warehouse._slack_account_state_items_select_sql

    def recording_select_sql(*, scoped: bool = False) -> str:
        scoped_calls.append(scoped)
        return original(scoped=scoped)

    monkeypatch.setattr(warehouse, "_slack_account_state_items_select_sql", recording_select_sql)

    result = warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now)

    # A daily all-conversation rebuild used to scan every member channel's
    # thirty-day message history and evict the search working set.  Continuous
    # bounded reconciliation gives every conversation the same <=24h backstop
    # without ever issuing the unscoped query after bootstrap.
    assert result.mode == "incremental"
    assert result.reconciled_conversations == SLACK_ACCOUNT_STATE_RECONCILE_BATCH_SIZE
    assert scoped_calls == [True]
    assert warehouse._query(
        "SELECT count(*) FROM @slack_sync_state"
        " WHERE object_type = 'account_state_reconcile' AND updated_at = %s",
        (now,),
    ) == [(SLACK_ACCOUNT_STATE_RECONCILE_BATCH_SIZE,)]


def test_postgres_slack_account_state_refresh_skips_while_another_refresh_holds_the_lock(
    warehouse: PostgresWarehouse,
) -> None:
    now = datetime.now(tz=UTC)
    _seed_slack_inbox_scope(warehouse, now=now)
    _seed_slack_dm(warehouse, conversation_id="D1", now=now, synced_at=now)

    lock_id = postgres_module.SLACK_ACCOUNT_STATE_REFRESH_LOCK_ID
    other = psycopg2.connect(_postgres_url())
    other.autocommit = True
    try:
        with other.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_lock(%s)", (lock_id,))
            result = warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now)
            # close() returns before the server has released the session's locks, so
            # release explicitly: the next refresh must not race the backend's exit.
            cursor.execute("SELECT pg_advisory_unlock(%s)", (lock_id,))
            assert cursor.fetchone() == (True,)
    finally:
        other.close()

    assert result.mode == "skipped"
    assert _inbox_rows(warehouse) == {}

    result = warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now)
    assert result.mode == "full"
    assert _inbox_rows(warehouse)["D1"][0] == 0


def test_files_attachments_mart_conforms_every_attachment_source(warehouse: PostgresWarehouse) -> None:
    """One row per attachment from all five sources, in one column set.

    Every enrichment pass and the receipt evidence check read this view, so a
    source missing here is a source that is silently never enriched -- the
    Apple Notes shape (40 audio attachments, 0 transcripts) that motivated it.
    """
    now = datetime(2026, 8, 20, 12, tzinfo=UTC)
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    warehouse.ensure_tables()
    warehouse.ensure_whatsapp_tables()
    warehouse.ensure_apple_messages_tables()
    warehouse.ensure_apple_notes_tables()
    warehouse.ensure_slack_tables()
    warehouse.insert_attachments(
        [
            _default_row(
                ATTACHMENT_COLUMNS,
                account="z", message_id="gm1", part_id="1", attachment_id="ga1", filename="invoice.pdf",
                mime_type="application/pdf", size=10, content_sha256="sha-g", storage_status="stored",
                internal_date=now, synced_at=now,
            ),
            _default_row(
                ATTACHMENT_COLUMNS,
                account="z", message_id="gm2", part_id="1", attachment_id="ga2", filename="pending.pdf",
                mime_type="application/pdf", size=10, content_sha256="sha-g2", storage_status="pending",
                internal_date=epoch, synced_at=now,
            ),
        ]
    )
    warehouse.insert_whatsapp_media_items(
        [
            _default_row(
                WHATSAPP_MEDIA_ITEM_COLUMNS,
                account="z", chat_id="c1", message_id="wm1", filename="receipt.jpg", mime_type="image/jpeg",
                size_bytes=20, content_sha256="sha-w", storage_file_id="drive-w", is_missing=0, message_at=now, ingested_at=now,
            ),
            _default_row(
                WHATSAPP_MEDIA_ITEM_COLUMNS,
                account="z", chat_id="c1", message_id="wm2", filename="gone.jpg", mime_type="image/jpeg",
                size_bytes=20, content_sha256="", is_missing=1, message_at=now, ingested_at=now,
            ),
        ]
    )
    warehouse.insert_apple_message_attachments(
        [
            _default_row(
                APPLE_MESSAGE_ATTACHMENT_COLUMNS,
                account="z", attachment_id="aa1", message_id="am1", filename="voice.caf", mime_type="audio/x-caf",
                size_bytes=30, content_sha256="sha-a", storage_file_id="drive-a", is_missing=0, created_at=now, ingested_at=now,
            )
        ]
    )
    warehouse.insert_apple_note_revisions(
        [
            _default_row(
                APPLE_NOTE_REVISION_COLUMNS,
                account="z", note_id="n1", revision_id="r1", title="memo", modified_at=now, ingested_at=now,
            )
        ]
    )
    warehouse.insert_apple_note_attachments(
        [
            _default_row(
                APPLE_NOTE_ATTACHMENT_COLUMNS,
                account="z", note_id="n1", revision_id="r1", attachment_id="na1", filename="Recording.m4a",
                content_type="audio/mp4a-latm", size_bytes=40, content_sha256="sha-n", storage_file_id="drive-n",
                is_missing=0, ingested_at=now,
            )
        ]
    )
    warehouse.insert_slack_files(
        [
            _default_row(
                SLACK_FILE_COLUMNS,
                account="z",
                team_id="T1",
                file_id="sf1",
                conversation_id="C1",
                message_ts="123.456",
                name="diagram.png",
                mimetype="image/png",
                size=50,
                url_private="https://files.slack.example/sf1",
                is_deleted=0,
                created_at=now,
                synced_at=now,
            )
        ]
    )

    rows = {
        (row["source"], row["attachment_id"]): row
        for row in warehouse._query_dicts("SELECT * FROM @marts_files_attachments")
    }
    assert set(rows) == {
        ("gmail", "ga1"), ("gmail", "ga2"), ("whatsapp", "wm1"), ("whatsapp", "wm2"),
        ("apple_messages", "aa1"), ("apple_notes", "na1"), ("slack", "sf1"),
    }
    assert rows[("gmail", "ga1")]["is_stored"] == 1
    assert rows[("gmail", "ga2")]["is_stored"] == 0
    assert rows[("gmail", "ga2")]["occurred_at"] is None  # epoch sentinel translated
    assert rows[("whatsapp", "wm1")]["is_stored"] == 1
    assert rows[("whatsapp", "wm2")]["is_stored"] == 0
    assert rows[("apple_messages", "aa1")]["parent_id"] == "am1"
    note = rows[("apple_notes", "na1")]
    assert note["parent_id"] == "n1"
    assert note["mime_type"] == "audio/mp4a-latm"
    assert note["occurred_at"] == now
    assert note["is_stored"] == 1
    slack = rows[("slack", "sf1")]
    assert slack["parent_id"] == "T1:C1:123.456"
    assert slack["storage_backend"] == "slack"
    assert slack["storage_key"] == "T1"
    assert slack["storage_file_id"] == "sf1"
    assert slack["storage_url"] == "https://files.slack.example/sf1"
    assert slack["is_stored"] == 0  # remotely fetchable, not persisted in the object store
    assert {row["size_bytes"] for row in rows.values()} == {10, 20, 30, 40, 50}
    assert all(row["is_deleted"] == 0 for row in rows.values())


def test_files_attachments_mart_says_stored_or_why_not(warehouse: PostgresWarehouse) -> None:
    """A file PDW holds is stored whatever the app did later; one it does not hold says why."""
    now = datetime(2026, 8, 20, 12, tzinfo=UTC)
    warehouse.ensure_tables()
    warehouse.ensure_whatsapp_tables()
    warehouse.ensure_apple_messages_tables()
    warehouse.ensure_apple_notes_tables()
    warehouse.ensure_android_messages_tables()
    warehouse.ensure_slack_tables()
    kept = {"content_sha256": "sha", "storage_file_id": "drive-1"}

    def gmail(key: str, **values: Any) -> dict[str, Any]:
        return _default_row(
            ATTACHMENT_COLUMNS, account="z", message_id=key, part_id="1", attachment_id=key,
            internal_date=now, synced_at=now, **values,
        )

    warehouse.insert_attachments(
        [
            gmail("g-stored", storage_status="stored", **kept),
            gmail("g-empty", storage_status="empty_part"),
            gmail("g-container", storage_status="container_part"),
            gmail("g-pending", size=9),
            gmail("g-deleted", is_deleted=1),
        ]
    )
    warehouse.insert_whatsapp_media_items(
        [
            _default_row(
                WHATSAPP_MEDIA_ITEM_COLUMNS, account="z", chat_id="c", message_id=key, is_missing=1,
                message_at=now, ingested_at=now, **values,
            )
            for key, values in {"w-removed-later": {**kept, "total_bytes": 21}, "w-pending": {}}.items()
        ]
    )
    warehouse.insert_apple_message_attachments(
        [
            _default_row(
                APPLE_MESSAGE_ATTACHMENT_COLUMNS, account="z", attachment_id=key, message_id=key, is_missing=1,
                created_at=now, ingested_at=now, **values,
            )
            for key, values in {
                "a-removed-later": {"filename": "a.heic", "total_bytes": 31, **kept},
                "a-app-data": {"filename": "~/x/B.pluginPayloadAttachment"},
                "a-never": {},
                "a-removed": {"filename": "~/x/a.heic"},
            }.items()
        ]
    )
    no_file = "table attachment has no file; the table is embedded in the note body"
    warehouse.insert_apple_note_attachments(
        [
            _default_row(
                APPLE_NOTE_ATTACHMENT_COLUMNS, account="z", note_id="n", revision_id=revision, attachment_id=key,
                is_missing=1, ingested_at=now, **values,
            )
            for key, revision, values in (
                ("n-table", "r1", {"error": no_file}),
                ("n-moved", "r1", {"error": "file is not locally available"}),
                ("n-moved", "r2", kept),
                ("n-gone", "r1", {"error": "file is not locally available"}),
            )
        ]
    )
    warehouse.insert_android_message_attachments(
        [
            _default_row(
                ANDROID_MESSAGE_ATTACHMENT_COLUMNS, account="z", device="d", message_key=key, part_key=key,
                message_at=now, ingested_at=now, **values,
            )
            for key, values in {
                "rcs:1#0": {"bugle_part_id": 1, "file_status": "stored", **kept},
                "bugle:1#0": {"bugle_part_id": 1, "file_status": "missing", "is_missing": 1},
                "rcs:2#0": {"bugle_part_id": 2, "content_type": "application/vnd.gsma.rcspushlocation+xml"},
                "rcs:3#0": {"bugle_part_id": 3, "file_status": "missing", "is_missing": 1},
                "rcs:4#0": {"bugle_part_id": 4, "file_status": "pending"},
            }.items()
        ]
    )
    warehouse.insert_slack_files(
        [_default_row(SLACK_FILE_COLUMNS, account="z", team_id="T", file_id="s", created_at=now, synced_at=now)]
    )

    rows = warehouse._query_dicts("SELECT * FROM @marts_files_attachments")
    assert sorted((row["attachment_id"], row["not_stored_reason"]) for row in rows) == sorted(
        [
            ("g-stored", ""), ("g-empty", "empty_part"), ("g-container", "container_part"),
            ("g-pending", "not_fetched"), ("g-deleted", "deleted_in_source"),
            ("w-removed-later", ""), ("w-pending", "not_fetched"),
            ("a-removed-later", ""), ("a-app-data", "app_payload_removed"), ("a-never", "never_downloaded"),
            ("a-removed", "removed_by_app"),
            ("n-table", "not_a_file"), ("n-moved", "superseded"), ("n-moved", ""), ("n-gone", "removed_by_app"),
            ("rcs:1#0", ""), ("bugle:1#0", "superseded"), ("rcs:2#0", "not_a_file"),
            ("rcs:3#0", "removed_by_app"), ("rcs:4#0", "not_fetched"),
            ("s", "remote_only"),
        ]
    )
    assert all(row["is_stored"] == (0 if row["not_stored_reason"] else 1) for row in rows)
    sizes = {row["attachment_id"]: row["size_bytes"] for row in rows}
    assert (sizes["w-removed-later"], sizes["a-removed-later"]) == (21, 31)


def test_postgres_load_untranscribed_voice_memos_uses_valid_retryable_error_sql(
    warehouse: PostgresWarehouse,
) -> None:
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    warehouse.insert_apple_voice_memos_files(
        [
            _default_row(
                VOICE_MEMO_FILE_COLUMNS,
                account="zach@example.test",
                recording_id="rec-1",
                filename="memo.m4a",
                content_type="audio/mp4",
                size_bytes=123,
                content_sha256="audio-hash",
                recorded_at=now,
                created_at=now,
                sync_version=1,
            )
        ]
    )

    rows = warehouse.load_untranscribed_voice_recordings(provider="assemblyai", limit=1)

    assert [row["recording_id"] for row in rows] == ["rec-1"]
    assert rows[0]["source"] == "apple_voice_memos"


def test_voice_derived_tables_migrate_onto_the_source_key_in_place(
    warehouse: PostgresWarehouse,
) -> None:
    """An existing production table has to move onto the new key by itself.

    CREATE TABLE IF NOT EXISTS never revisits a primary key, so without this
    migration the deployed table would keep upserting on the OLD conflict
    target -- which is not a loud error, it is a silent overwrite of a
    different source's row. Every pre-existing row belongs to Apple Voice
    Memos, because nothing else could have written one.
    """
    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    runs = warehouse.sql_relation("apple_voice_memos_transcription_runs")

    # Rewind to the pre-multi-source shape and plant a row in it. The marts
    # views go with it: on the deployed database they are the OLD definitions,
    # which do not reference `source` at all.
    warehouse._command(
        f"DROP VIEW IF EXISTS {warehouse.sql_relation('marts_voice_memos_recordings')} CASCADE"
    )
    warehouse._command(f"ALTER TABLE {runs} DROP CONSTRAINT transcription_runs_pkey")
    warehouse._command(f"ALTER TABLE {runs} DROP COLUMN source")
    warehouse._command(
        f"ALTER TABLE {runs} ADD PRIMARY KEY (account, recording_id, provider)"
    )
    warehouse._command(
        f"INSERT INTO {runs} (account, recording_id, provider, transcript_text) "
        "VALUES ('zach', 'legacy-1', 'assemblyai', 'legacy transcript')"
    )

    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)

    assert warehouse._primary_key_columns("apple_voice_memos_transcription_runs") == (
        "source",
        "account",
        "recording_id",
        "provider",
    )
    assert warehouse._query(
        "SELECT source, transcript_text FROM @apple_voice_memos_transcription_runs "
        "WHERE recording_id = 'legacy-1'"
    ) == [("apple_voice_memos", "legacy transcript")]


def test_transcription_candidates_include_every_voice_source(
    warehouse: PostgresWarehouse,
) -> None:
    """The defect, as a test: a second voice source must be transcribable.

    Transcription used to scan base_apple_voice_memos.files, so
    base_alice_voice_recordings -- fully registered, catalogued, pipelined and
    on the timeline -- was never a candidate. It sat at 53 recordings, 0
    transcripts and 0 summaries with every ENFORCED registry green, because no
    registry asks what a transformation READS.
    """
    now = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    warehouse.ensure_alice_voice_recordings_tables()
    warehouse.insert_apple_voice_memos_files(
        [
            _default_row(
                VOICE_MEMO_FILE_COLUMNS,
                account="zach@example.test",
                recording_id="rec-1",
                filename="memo.m4a",
                content_type="audio/mp4",
                size_bytes=123,
                content_sha256="apple-hash",
                recorded_at=now,
                storage_backend="google_drive",
                storage_file_id="drive-apple",
                sync_version=1,
            )
        ]
    )
    warehouse.insert_alice_voice_recordings(
        [
            _default_row(
                ALICE_VOICE_RECORDING_COLUMNS,
                account="zach@example.test",
                recording_id="alice-1",
                filename="walk.m4a",
                content_type="audio/mp4",
                size_bytes=456,
                content_sha256="alice-hash",
                recorded_at=now,
                storage_backend="google_drive",
                storage_file_id="drive-alice",
                ingested_at=now,
                sync_version=1,
            )
        ]
    )

    rows = warehouse.load_untranscribed_voice_recordings(provider="assemblyai", limit=10)

    assert {(row["source"], row["recording_id"]) for row in rows} == {
        ("apple_voice_memos", "rec-1"),
        ("alice_voice_recordings", "alice-1"),
    }
    # Every candidate carries what the runner needs to fetch its own bytes.
    for row in rows:
        assert row["storage_file_id"]
        assert row["filename"]


def test_voice_mart_treats_apple_notes_audio_as_a_voice_source(warehouse: PostgresWarehouse) -> None:
    """Audio saved in Apple Notes is a recording, once, on the newest revision.

    40 audio attachments across 10 notes sat in base_apple_notes.attachments
    with 0 transcripts: uploaded, stored, and voice to nobody. The mart is the
    input to transcription, so listing them here is what gets them transcribed,
    enriched, calendar-matched and onto the timeline with no new code.
    """
    now = datetime(2026, 8, 20, 12, tzinfo=UTC)
    warehouse.ensure_apple_notes_tables()
    warehouse.insert_apple_note_revisions(
        [
            _default_row(APPLE_NOTE_REVISION_COLUMNS, account="z", note_id="n1", revision_id="r1",
                         title="Call with the bank", modified_at=now - timedelta(days=1), ingested_at=now),
            _default_row(APPLE_NOTE_REVISION_COLUMNS, account="z", note_id="n1", revision_id="r2",
                         title="Call with the bank (edited)", modified_at=now, ingested_at=now),
        ]
    )
    # 2001-01-01 + 800000000s = 2026-05-09T06:13:20Z (Core Data reference date).
    core_data = '{"raw": {"ZCREATIONDATE": "800000000.5", "ZDURATION": "44.92", "ZTITLE": "Call Recording"}}'
    warehouse.insert_apple_note_attachments(
        [
            _default_row(APPLE_NOTE_ATTACHMENT_COLUMNS, account="z", note_id="n1", revision_id=rev,
                         attachment_id="att-audio", filename="Call Recording.m4a",
                         content_type="audio/mp4a-latm", size_bytes=870960, content_sha256="sha-audio",
                         is_missing=0, storage_backend="google_drive", storage_file_id="drive-note-audio",
                         raw_metadata_json=core_data, ingested_at=now)
            for rev in ("r1", "r2")
        ]
        + [
            _default_row(APPLE_NOTE_ATTACHMENT_COLUMNS, account="z", note_id="n1", revision_id="r2",
                         attachment_id="att-image", filename="photo.png", content_type="image/png",
                         size_bytes=10, content_sha256="sha-img", is_missing=0, ingested_at=now),
            _default_row(APPLE_NOTE_ATTACHMENT_COLUMNS, account="z", note_id="n1", revision_id="r2",
                         attachment_id="att-octet", filename="memo.m4a", content_type="application/octet-stream",
                         size_bytes=10, content_sha256="sha-octet", is_missing=0, ingested_at=now),
            _default_row(APPLE_NOTE_ATTACHMENT_COLUMNS, account="z", note_id="n1", revision_id="r2",
                         attachment_id="att-missing", filename="lost.m4a", content_type="audio/mp4",
                         size_bytes=10, content_sha256="", is_missing=1, ingested_at=now),
        ]
    )

    rows = {
        row["recording_id"]: row
        for row in warehouse._query_dicts(
            "SELECT * FROM @marts_voice_memos_recordings WHERE source = 'apple_notes'"
        )
    }
    # One row per recording (not per revision); the image and the never-stored
    # file are not recordings; an audio file typed octet-stream still is.
    assert set(rows) == {"att-audio", "att-octet"}
    audio = rows["att-audio"]
    assert audio["title"] == "Call Recording"
    assert audio["recorded_at"] == datetime(2026, 5, 9, 6, 13, 20, 500000, tzinfo=UTC)
    assert float(audio["duration_seconds"]) == pytest.approx(44.92)
    assert audio["storage_file_id"] == "drive-note-audio"
    assert audio["transcript"] is None
    assert rows["att-octet"]["title"] == "Call with the bank (edited)"
    assert rows["att-octet"]["recorded_at"] == now

    candidates = warehouse.load_untranscribed_voice_recordings(provider="assemblyai", limit=10)
    assert {(row["source"], row["recording_id"]) for row in candidates} == {
        ("apple_notes", "att-audio"),
        ("apple_notes", "att-octet"),
    }


def test_voice_mart_serves_the_newest_bytes_of_a_revised_note_recording(warehouse: PostgresWarehouse) -> None:
    """A Notes recording that grew is the new bytes, transcribed again.

    An attachment's audio replaced by a longer recording while the note's
    modified_at did not move tied every revision, and the tie fell to
    revision_id, a content hash: the mart could keep serving the older bytes
    and the new revision was never transcribed. Within a tie the
    revision ingested last is the newest.
    """
    now = datetime(2026, 10, 15, 20, tzinfo=UTC)
    warehouse.ensure_apple_notes_tables()
    # Revision ids are hashes, so their order says nothing; "f..." sorts last.
    revisions = [("f-old-1", now), ("a-old-2", now + timedelta(hours=4)),
                 ("9-new-1", now + timedelta(days=1)), ("0-new-2", now + timedelta(days=2))]
    warehouse.insert_apple_note_revisions(
        [
            _default_row(APPLE_NOTE_REVISION_COLUMNS, account="z", note_id="n1", revision_id=rev,
                         title="Meeting", modified_at=now, ingested_at=ingested)
            for rev, ingested in revisions
        ]
    )
    warehouse.insert_apple_note_attachments(
        [
            _default_row(APPLE_NOTE_ATTACHMENT_COLUMNS, account="z", note_id="n1", revision_id=rev,
                         attachment_id="att-audio", filename="Recording.m4a", content_type="audio/mp4",
                         size_bytes=20 if rev.endswith(("new-1", "new-2")) else 10,
                         content_sha256="sha-new" if rev.endswith(("new-1", "new-2")) else "sha-old",
                         is_missing=0, storage_file_id=f"drive-{rev}", ingested_at=ingested)
            for rev, ingested in revisions
        ]
    )
    # The old bytes were transcribed when they were the only ones.
    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    warehouse.insert_apple_voice_memos_transcription_runs(
        [
            _default_row(VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS, source="apple_notes", account="z",
                         recording_id="att-audio", content_sha256="sha-old", provider="assemblyai",
                         provider_transcript_id="t-old", status="completed", transcript_text="first half",
                         requested_at=now, completed_at=now)
        ]
    )

    (row,) = warehouse._query_dicts(
        "SELECT content_sha256, size_bytes FROM @marts_voice_memos_recordings WHERE source = 'apple_notes'"
    )
    assert (row["content_sha256"], row["size_bytes"]) == ("sha-new", 20)
    (candidate,) = warehouse.load_untranscribed_voice_recordings(provider="assemblyai", limit=10)
    assert (candidate["recording_id"], candidate["content_sha256"]) == ("att-audio", "sha-new")


def test_voice_mart_never_replaces_a_note_recording_with_a_newer_empty_revision(
    warehouse: PostgresWarehouse,
) -> None:
    """The newest NONEMPTY revision is the recording.

    A later note revision whose copy of the attachment is 0 bytes (an iCloud
    stub, a failed export) carries the SHA-256 of empty bytes, not an empty
    hash, so a hash check alone let it replace good audio.
    """
    now = datetime(2026, 10, 15, 20, tzinfo=UTC)
    warehouse.ensure_apple_notes_tables()
    revisions = [("r-good", now, 1000, "sha-good"),
                 ("r-empty", now + timedelta(days=1), 0, hashlib.sha256(b"").hexdigest())]
    warehouse.insert_apple_note_revisions(
        [
            _default_row(APPLE_NOTE_REVISION_COLUMNS, account="z", note_id="n1", revision_id=rev,
                         title="Meeting", modified_at=at, ingested_at=at)
            for rev, at, _size, _sha in revisions
        ]
    )
    warehouse.insert_apple_note_attachments(
        [
            _default_row(APPLE_NOTE_ATTACHMENT_COLUMNS, account="z", note_id="n1", revision_id=rev,
                         attachment_id="att-audio", filename="Recording.m4a", content_type="audio/mp4",
                         size_bytes=size, content_sha256=sha, is_missing=0,
                         storage_file_id=f"drive-{rev}", ingested_at=at)
            for rev, at, size, sha in revisions
        ]
    )

    (row,) = warehouse._query_dicts(
        "SELECT content_sha256, size_bytes FROM @marts_voice_memos_recordings WHERE source = 'apple_notes'"
    )
    assert (row["content_sha256"], row["size_bytes"]) == ("sha-good", 1000)


def test_postgres_sync_state_round_trips_latest_update(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_tables()
    older = datetime(2026, 5, 19, 11, tzinfo=UTC)
    newer = datetime(2026, 5, 19, 12, tzinfo=UTC)

    warehouse.insert_sync_state(
        account="zach@example.test",
        last_history_id=1,
        last_sync_type="full",
        status="ok",
        error="",
        updated_at=newer,
    )
    warehouse.insert_sync_state(
        account="zach@example.test",
        last_history_id=0,
        last_sync_type="full",
        status="old",
        error="",
        updated_at=older,
    )

    state = warehouse.load_sync_state()["zach@example.test"]
    assert state.last_history_id == 1
    assert state.status == "ok"


# --- query role privilege sweep --------------------------------------------


def test_query_role_setup_is_skipped_once_privileges_are_correct(warehouse: PostgresWarehouse) -> None:
    # The sweep rewrites the ACL of every table in every managed schema, so
    # re-running it on each of the ~30k warehouse constructions a day churned
    # pg_class by millions of row updates and raced concurrent DDL ("tuple
    # concurrently updated"). A freshly constructed warehouse must report no
    # drift, i.e. the next construction does zero catalog writes.
    assert warehouse._query_role_setup_needed() is False


def test_query_role_drift_probe_checks_privileges_only_inside_the_managed_schemas(
    warehouse: PostgresWarehouse,
) -> None:
    """Privilege checks run on the managed schemas' objects, never the catalog's.

    Every warehouse construction runs this probe on a fresh connection.
    Flattened, the planner put has_*_privilege in
    the seq-scan filter of pg_class and pg_proc, so it checked every function
    in the database -- pg_catalog's thousands included -- before the namespace
    join discarded them. The privilege filter must sit above the scan.
    """
    sql, params = warehouse._query_role_drift_probe()
    with warehouse._connection.cursor() as cursor:
        cursor.execute("EXPLAIN (FORMAT JSON) " + sql, params)
        plan = cursor.fetchone()[0]

    scans: list[dict] = []

    def walk(node: dict) -> None:
        if node.get("Relation Name") in {"pg_class", "pg_proc"}:
            scans.append(node)
        for child in node.get("Plans", []):
            walk(child)

    walk(plan[0]["Plan"])
    assert {node["Relation Name"] for node in scans} == {"pg_class", "pg_proc"}
    for node in scans:
        conditions = " ".join(str(node.get(key, "")) for key in ("Filter", "Index Cond", "Recheck Cond"))
        assert "privilege" not in conditions, (node["Relation Name"], conditions)


def test_query_role_setup_detects_a_function_the_role_cannot_execute(
    warehouse: PostgresWarehouse,
) -> None:
    schema = warehouse.physical_schema_names()[0]
    function = f'"{schema}".pdw_drift_probe_fn'
    warehouse._raw_command(f"CREATE FUNCTION {function}() RETURNS int LANGUAGE sql AS 'SELECT 1'")
    try:
        warehouse._raw_command(f"REVOKE EXECUTE ON FUNCTION {function}() FROM PUBLIC")
        warehouse._raw_command(f'REVOKE EXECUTE ON FUNCTION {function}() FROM "{warehouse.query_role}"')
        assert warehouse._query_role_setup_needed() is True
        warehouse._raw_command(f'GRANT EXECUTE ON FUNCTION {function}() TO "{warehouse.query_role}"')
        assert warehouse._query_role_setup_needed() is False
    finally:
        warehouse._raw_command(f"DROP FUNCTION {function}()")


def test_a_cluster_without_the_query_role_creates_it_and_joins_it(monkeypatch) -> None:
    # Roles are cluster-wide, and the test cluster outlives a run, so the
    # default pdw_query exists after the first one. Name a role no cluster
    # has seen, so the create-and-grant branch runs on every run.
    role = "pdw_query_t" + uuid.uuid4().hex[:12]
    monkeypatch.setenv("PDW_QUERY_POSTGRES_ROLE", role)
    url = _postgres_url()
    wh = PostgresWarehouse(url, schema=make_test_schema("fresh_query_role"))
    try:
        assert wh.query_role == role
        assert wh._query_role_membership_ready() is True
        (member,) = wh._query(
            "SELECT pg_has_role(current_user, %s, 'MEMBER') FROM pg_roles WHERE rolname = %s", (role, role)
        )[0]
        assert member is True
        # A second construction finds the role and membership already there.
        again = PostgresWarehouse(url, schema=wh.schema_namespace)
        again.close()
    finally:
        cleanup_test_warehouse(wh)
        connection = psycopg2.connect(url)
        connection.autocommit = True
        try:
            with connection.cursor() as cursor:
                cursor.execute(f'DROP OWNED BY "{role}"')
                cursor.execute(f'DROP ROLE "{role}"')
        finally:
            connection.close()


def test_query_role_setup_detects_and_repairs_revoked_table_privileges(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_plaid_tables()
    # ensure_* created new tables; default privileges keep them readable.
    assert warehouse._query_role_setup_needed() is False

    accounts = warehouse.sql_relation("plaid_accounts")
    warehouse._raw_command(f'REVOKE SELECT ON {accounts} FROM "{warehouse.query_role}"')
    assert warehouse._query_role_setup_needed() is True

    # A new construction notices the drift and repairs it.
    repaired = PostgresWarehouse(_postgres_url(), schema=warehouse.schema_namespace)
    try:
        assert repaired._query_role_setup_needed() is False
        connection = psycopg2.connect(_postgres_url())
        try:
            with connection.cursor() as cursor:
                cursor.execute(f'SET LOCAL ROLE "{repaired.query_role}"')
                cursor.execute(f"SELECT count(*) FROM {accounts}")
                assert cursor.fetchone() == (0,)
        finally:
            connection.rollback()
            connection.close()
    finally:
        repaired.close()


def test_query_role_setup_detects_private_schema_leak(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_plaid_tables()
    tokens = warehouse.sql_relation("plaid_item_tokens")
    private_schema = warehouse.physical_schema_name("private")

    # Anything that hands the query role access to private token storage is
    # drift, no matter how it got granted.
    warehouse._raw_command(f'GRANT USAGE ON SCHEMA "{private_schema}" TO "{warehouse.query_role}"')
    warehouse._raw_command(f'GRANT SELECT ON {tokens} TO "{warehouse.query_role}"')
    assert warehouse._query_role_setup_needed() is True

    repaired = PostgresWarehouse(_postgres_url(), schema=warehouse.schema_namespace)
    try:
        assert repaired._query_role_setup_needed() is False
        connection = psycopg2.connect(_postgres_url())
        try:
            with connection.cursor() as cursor:
                cursor.execute(f'SET LOCAL ROLE "{repaired.query_role}"')
                with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                    cursor.execute(f"SELECT access_token FROM {tokens}")
        finally:
            connection.rollback()
            connection.close()
    finally:
        repaired.close()


def test_query_role_setup_retries_tuple_concurrently_updated(warehouse: PostgresWarehouse, monkeypatch) -> None:
    # The advisory lock serializes competing sweeps but not unrelated DDL
    # touching the same pg_class rows, so the collision has to be survivable.
    attempts: list[int] = []

    def flaky() -> None:
        attempts.append(1)
        if len(attempts) < 3:
            raise psycopg2.errors.InternalError_("tuple concurrently updated")

    monkeypatch.setattr(warehouse, "_query_role_setup_needed", lambda: True)
    monkeypatch.setattr(warehouse, "_ensure_query_role_locked", flaky)
    monkeypatch.setattr("personal_data_warehouse.postgres.time.sleep", lambda _seconds: None)

    warehouse._ensure_query_role()

    assert len(attempts) == 3


def test_query_role_setup_reraises_unrelated_errors(warehouse: PostgresWarehouse, monkeypatch) -> None:
    def boom() -> None:
        raise psycopg2.errors.InsufficientPrivilege("permission denied")

    monkeypatch.setattr(warehouse, "_query_role_setup_needed", lambda: True)
    monkeypatch.setattr(warehouse, "_ensure_query_role_locked", boom)

    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        warehouse._ensure_query_role()


def test_query_role_setup_detects_non_select_private_grants(warehouse: PostgresWarehouse) -> None:
    # The sweep issues REVOKE ALL on private, so the probe must not certify a
    # boundary narrower than that: a stray INSERT grant is still drift.
    warehouse.ensure_plaid_tables()
    tokens = warehouse.sql_relation("plaid_item_tokens")

    warehouse._raw_command(f'GRANT INSERT ON {tokens} TO "{warehouse.query_role}"')
    assert warehouse._query_role_setup_needed() is True

    repaired = PostgresWarehouse(_postgres_url(), schema=warehouse.schema_namespace)
    try:
        assert repaired._query_role_setup_needed() is False
    finally:
        repaired.close()


def test_search_text_broad_search_runs_one_pooled_bm25_scan_not_a_branch_loop() -> None:
    # A broad (unscoped) search used to execute one BM25 branch per coarse
    # source -- eighteen EXECUTEs in a plpgsql loop, strictly serial on one
    # backend, so wall clock was the SUM of every branch. Measured on the
    # production corpus that was 6.9s warm / 21.7s cold, while a single
    # index-ordered scan of the same BM25 index returns the global top 200 in
    # 36ms: the fan-out cost ~200x what the index costs. Worse, the planner
    # refuses the index for a selective adapter filter and re-scores every row
    # instead (~5.6ms per document), which is why the small `transcript` branch
    # alone took 3.4s.
    #
    # The broad path must therefore be ONE pooled scan, and the branch loop
    # must remain only for scoped (sources => ARRAY[...]) searches.
    sql = _search_text_function_sql()
    assert "IF sources IS NULL THEN" in sql, (
        "search_text() must take a pooled fast path for broad searches instead "
        "of looping every source branch"
    )
    assert "pool_adapter" in sql and "broad_ranked" in sql, (
        "the broad fast path must build a single candidate pool"
    )


def test_search_text_broad_pool_scans_low_volume_adapters_separately() -> None:
    # One flat global scan buries low-volume sources: a matching contact card
    # or voice-memo scores below hundreds of gmail/slack hits, and the
    # per-source floor cannot promote a row the pool never contained. The pool
    # is therefore scanned in two partitions -- high-volume adapters and
    # everything else -- so the floor still has candidates to promote. The
    # second partition costs ~143ms, versus ~4.8s for the per-source branches
    # it replaces.
    sql = _search_text_function_sql()
    for adapter in ("'gmail_email'", "'slack_message'", "'apple_message'"):
        assert adapter in sql
    assert "UNION ALL" in sql
    assert "t.adapter NOT IN (" in sql and "t.adapter IN (" in sql, (
        "the broad pool must scan high-volume adapters and the low-volume "
        "remainder as two separate index-ordered scans"
    )



def _search_text_pool_partitions_sql() -> str:
    """The partition scans: the CASE body of search_text_pool_partition()."""
    sql = _search_text_function_sql()
    start = sql.index("CREATE OR REPLACE FUNCTION @search_text_pool_partition(")
    body = sql[sql.index("partition_sql text := CASE partition_number", start) :]
    return body[: body.index("END;")]


def _search_text_pool_window_sql() -> str:
    """search_text()'s statement under the enable_sort hint."""
    sql = _search_text_function_sql()
    fn = sql[sql.index("CREATE OR REPLACE FUNCTION @search_text(") :]
    return fn[
        fn.index("set_config('enable_sort', 'off', true)") : fn.index(
            "set_config('enable_sort', 'on', true)"
        )
    ]


def test_search_text_broad_pool_forces_the_index_ordered_plan() -> None:
    # With the default cost model the planner reads every row of a selective
    # adapter filter and recomputes the bm25 operator per row, which is ~100x
    # slower than scanning the score-ordered index and filtering. The operator
    # has no cost declaration the planner could use, so the fast path pins the
    # plan for the duration of the scan and restores it immediately.
    sql = _search_text_function_sql()
    assert "set_config('enable_sort', 'off', true)" in sql
    assert "set_config('enable_sort', 'on', true)" in sql, (
        "enable_sort must be restored right after the pooled scan so the hint "
        "cannot leak into the caller's query"
    )
    # ...and it must cover ONLY the scans. Leaving it on for the ranking query
    # too left the planner no sane way to feed the window function: at a 10k
    # pool one query ran for five MINUTES. The pool is therefore collected in
    # its own statement, into arrays, before the hint is restored.
    scoped = _search_text_pool_window_sql()
    assert "array_agg" in scoped and "@search_text_pool(" in scoped, (
        "the pooled scan must be collected in its own statement while the "
        "enable_sort hint is in force"
    )
    assert "PARTITION BY" not in scoped, (
        "the per-source ranking must run AFTER enable_sort is restored"
    )
    # The scans themselves run in search_text_pool_partition on parallel
    # workers, which inherit the hint from the session that launched them.
    scoped = _search_text_pool_partitions_sql()
    # The one window allowed under the hint is the bare `row_number() OVER ()`
    # that captures each partition's scan ordinal. It carries no PARTITION BY
    # and no ORDER BY, so it needs no sort and cannot be the plan the disabled
    # sort would have broken -- it reads its input in the order the
    # index-ordered scan produced it.
    for window in re.findall(r"OVER \([^)]*\)", scoped):
        assert window == "OVER ()", (
            "only an unordered, unpartitioned window may run while enable_sort "
            f"is off; found {window}"
        )
    assert "row_number() OVER ()" in scoped, (
        "the pooled scan must capture its ordinal, which is what lets the "
        "ranking stage rank without recomputing the bm25 operator per row"
    )


def test_search_text_broad_pool_keeps_the_per_source_floor() -> None:
    # Same guarantee the branch merge gave: every source's top-N hits survive
    # ahead of the global score fill.
    sql = _search_text_function_sql()
    pool = sql[sql.index("pool_adapter"):]
    assert "PARTITION BY" in pool and "src_rank >" in pool, (
        "the pooled broad path must rank within each source and put each "
        "source's top-floor hits ahead of the global fill"
    )


def test_search_text_broad_pool_previews_only_the_returned_rows() -> None:
    # The branch loop previewed 12 rows x 18 branches (216 documents) to return
    # 50. Windowing a preview scans up to SEARCH_TEXT_PREVIEW_SCAN_CHARS of a
    # possibly multi-MB document, so previewing candidates that never survive
    # the merge is pure waste.
    sql = _search_text_function_sql()
    pool = sql[sql.index("pool_adapter"):]
    preview_at = pool.index("search_text_preview")
    floor_at = pool.index("src_rank >")
    assert preview_at > floor_at, (
        "the broad path must window previews after the per-source floor merge, "
        "not for every pooled candidate"
    )


def test_search_text_broad_path_windows_previews_only_for_the_rows_it_returns() -> None:
    """Preview after the LIMIT, not for every floor and fill candidate.

    Measured 2026-09-30 on production: a one-word search ("Sonoma") pooled
    18 floor candidates, three of them 5 MB Drive documents that did not make
    the top 10. Windowing their previews cost 170ms of a 3.8s leg; the rows
    that are returned are the only ones whose preview anybody reads.
    """
    sql = _search_text_function_sql()
    broad = sql[sql.index("WITH broad_ranked"):]
    broad = broad[: broad.index("RETURN;")]
    limit_at = broad.index("LIMIT per_source")
    assert broad.index("search_text_preview") > limit_at, (
        "the broad path must window previews only for the rows that survive "
        "LIMIT per_source"
    )


def test_search_text_broad_candidates_score_a_bounded_prefix_of_huge_documents() -> None:
    """Scoring re-tokenizes the document, and a 5 MB Drive file cost 620ms.

    The same 2026-09-30 one-word search spent 1.86s scoring three 5 MB Drive
    candidates. Retrieval chunks and previews already read only the first
    SEARCH_TEXT_SCORE_SCAN_CHARS; scoring the same prefix bounds the cost per
    candidate, and the size test reads octet_length, which does not detoast.
    """
    import personal_data_warehouse.postgres as postgres_module

    sql = _search_text_function_sql()
    broad = sql[sql.index("WITH broad_ranked"):]
    cap = postgres_module.SEARCH_TEXT_SCORE_SCAN_CHARS
    assert cap == postgres_module.SEARCH_TEXT_PREVIEW_SCAN_CHARS
    assert f"octet_length(t.search_text) > {cap}" in broad
    assert f"left(t.search_text, {cap})" in broad


def test_search_text_broad_candidates_are_scored_once_each(warehouse: PostgresWarehouse) -> None:
    """Contract C6: scoring re-tokenizes the document, in one process.

    Every later step reads the score several times: the guard, the floor's
    rank, the order. As an inlined CTE each reading ran the operator again:
    43 candidates took 1,058 ms on production 2026-12-23 with every page in
    memory, against 331 ms scored once, for the same rows and scores.
    """
    _seed_exact_probe_messages(warehouse)
    notices = _capture_nested_plans(warehouse)
    try:
        notices.clear()
        assert warehouse._query("SELECT count(*) FROM @search_text('order', 5)")[0][0] > 0
        plans = [n for n in notices if "broad_scored" in n.split("\nLimit", 1)[0] and "CTE Scan on broad_scored" in n]
    finally:
        _release_nested_plans(warehouse)
    assert len(plans) == 1, "broad_scored must be computed on its own, not inlined into every use of the score"


def test_search_text_broad_pool_ranks_by_scan_ordinal_not_a_per_row_rescore() -> None:
    """The pooled scan must not recompute the bm25 operator per pooled row.

    Each partition is `ORDER BY <bm25 operator> LIMIT n`, an index-ordered
    scan, so its rows already emerge in exact descending relevance order and
    the scan ordinal IS the rank. Naming the operator in the pool's SELECT list
    as well re-tokenizes every pooled document to recover a number the ordering
    already encoded. Measured on the production corpus 2026-08-26, collecting
    the pool the way the function actually collects it (one array_agg
    statement): 5,000 high-volume rows cost 350ms with the score column and
    108ms without; a whole broad pool 575ms against 85ms; and with
    `priorities => ARRAY['self']`, where every surviving document is one of
    Zach's own large ones, 11.5s against 0.47s.

    This is the guard for the defect, not for the fix: it fails on the shape
    that was shipped.
    """
    pooled = _search_text_pool_partitions_sql()
    assert "<@>" in pooled, "the pooled scan must still ORDER BY the bm25 operator"
    for match in re.finditer("<@>", pooled):
        assert pooled[: match.start()].rstrip().endswith("ORDER BY t.search_text"), (
            "the bm25 operator may appear only in the pooled scan's ORDER BY; "
            "anywhere else in the pool it re-scores every pooled document"
        )


def test_search_text_broad_candidates_are_scored_through_their_own_partition_index() -> None:
    """A candidate's score must come from the index its partition was scanned through.

    The two partitions are two BM25 corpora with their own term statistics, so
    a low-volume row scored against the global index is not the number the
    merge was built on. The pool therefore carries which partition a row came
    from, and the ranking stage picks the index from it.
    """
    sql = _search_text_function_sql()
    ranking = sql[sql.index("set_config('enable_sort', 'on', true)") :]
    ranking = ranking[: ranking.index("RETURN;")]
    assert "c.part" in ranking, (
        "the ranking stage must know which pool partition a candidate came from"
    )
    assert "to_bm25query(query, 'timeline_events_search_text_bm25_idx')" in ranking
    assert "to_bm25query(query, 'timeline_events_search_text_bm25_lowvol_idx')" in ranking
    # The attention partitions are more corpora with their own statistics.
    assert (
        "to_bm25query(query, 'timeline_events_search_text_bm25_attention_lowvol_idx')" in ranking
    )
    import personal_data_warehouse.postgres as postgres_module

    # Each shard is a corpus of its own. Shards are built CONCURRENTLY, so
    # their arms name the index through a scalar sub-SELECT: a folded
    # to_bm25query() raises on a shard a deploy has not finished building.
    for shard_part, name in (
        *zip(
            postgres_module.SEARCH_TEXT_POOL_PART_GLOBAL_HIGH_VOLUME_SHARDS,
            postgres_module.SEARCH_TEXT_GLOBAL_SHARD_INDEXES,
            strict=True,
        ),
        *zip(
            postgres_module.SEARCH_TEXT_POOL_PART_ATTENTION_HIGH_VOLUME_SHARDS,
            postgres_module.SEARCH_TEXT_ATTENTION_SHARD_INDEXES,
            strict=True,
        ),
        *zip(
            postgres_module.SEARCH_TEXT_POOL_PART_AGENT_WORK_HIGH_VOLUME_SHARDS,
            postgres_module.SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES,
            strict=True,
        ),
    ):
        arm = ranking[ranking.index(f"c.part = {shard_part} ") :]
        arm = arm[: arm.index("WHEN c.part") if "WHEN c.part" in arm else arm.index("END")]
        assert f"(SELECT '{name}'::text)" in arm, (shard_part, arm)
    for part in (
        postgres_module.SEARCH_TEXT_POOL_PART_HIGH_VOLUME,
        postgres_module.SEARCH_TEXT_POOL_PART_LOW_VOLUME,
        *postgres_module.SEARCH_TEXT_POOL_PART_GLOBAL_HIGH_VOLUME_SHARDS,
        *postgres_module.SEARCH_TEXT_POOL_PART_ATTENTION_HIGH_VOLUME_SHARDS,
        postgres_module.SEARCH_TEXT_POOL_PART_ATTENTION_LOW_VOLUME,
        *postgres_module.SEARCH_TEXT_POOL_PART_AGENT_WORK_HIGH_VOLUME_SHARDS,
        postgres_module.SEARCH_TEXT_POOL_PART_AGENT_WORK_LOW_VOLUME,
    ):
        assert f"c.part = {part} " in ranking, (
            f"pool partition {part} has no scoring branch, so its rows are scored "
            "against another partition's term statistics"
        )


def test_search_hybrid_wrapper_uses_exactly_one_query_embedding() -> None:
    # The public wrapper must not retain the superseded alternate-vector flow
    # after the app moves to one instructed ANN leg.
    sql = _search_text_function_sql()
    wrapper = sql[sql.rindex("CREATE OR REPLACE FUNCTION @search_hybrid("):]
    assert "query_embedding_alt" not in wrapper
    assert wrapper.count("FROM @search_hybrid_semantic(") == 1


def test_search_hybrid_fuses_semantic_legs_by_rank_not_distance() -> None:
    # Distances from two different query vectors are not comparable (each is
    # calibrated to its own neighbourhood), so the legs merge by reciprocal
    # rank, the same argument that keeps BM25 scores and cosine distances
    # apart in the outer fusion.
    sql = _search_text_function_sql()
    assert "sum(1.0 / (" in sql
    assert "sum(j.fuse)" in sql


def test_search_hybrid_clamps_ef_search_to_pgvectors_maximum() -> None:
    # pgvector rejects hnsw.ef_search above 1000. The exploration floor was
    # written as greatest(1000, max_results * 8), which exceeds that ceiling
    # for any max_results above 125 -- and search_text caps max_results at 200,
    # so `search(..., max_results => 150)` raised
    # `1600 is outside the valid range for parameter "hnsw.ef_search"` instead
    # of searching. The floor must be clamped, not just floored.
    sql = _search_text_function_sql()
    assert "set_config('hnsw.ef_search', greatest(" not in sql, (
        "an unclamped ef_search errors for max_results > 125"
    )
    assert "least(1000, greatest(requested_candidates, 100))" in sql


def test_search_schema_signature_covers_the_broad_pool_constants() -> None:
    # The signature guard skips recompiling the search DDL when nothing
    # changed. It is derived from the generator's SOURCE plus an explicit list
    # of constants, because the source only mentions a constant by NAME --
    # retuning the pool sizes or moving a source between the high- and
    # low-volume partitions would otherwise leave production running the old
    # functions forever.
    import inspect

    import personal_data_warehouse.postgres as postgres_module

    signature_source = inspect.getsource(postgres_module.PostgresWarehouse._search_schema_signature)
    for constant in (
        "SEARCH_TEXT_BROAD_POOL",
        "SEARCH_TEXT_BROAD_SMALL_POOL",
        "SEARCH_TEXT_LOW_VOLUME_ADAPTERS_SQL",
    ):
        assert constant in signature_source, f"{constant} is missing from the search DDL signature"


def test_rewording_an_exact_shard_changes_the_search_signature(monkeypatch) -> None:
    # The scan has to repeat the index predicate word for word or the planner
    # cannot use the shard. The function text comes from SearchTrigramShard, so
    # a reworded predicate that kept the signature would leave the old function
    # running beside rebuilt indexes it can no longer read.
    import personal_data_warehouse.postgres as postgres_module

    warehouse = object.__new__(postgres_module.PostgresWarehouse)
    monkeypatch.setattr(warehouse, "pgvector_available", lambda: False, raising=False)
    before = warehouse._search_schema_signature()
    assert before == warehouse._search_schema_signature()
    monkeypatch.setattr(
        postgres_module.SearchTrigramShard, "predicate", lambda self, prefix: f"{prefix}adapter = 'reworded'"
    )
    reworded = warehouse._search_schema_signature()
    assert reworded != before
    monkeypatch.setattr(
        postgres_module.SearchTrigramShard, "text", staticmethod(lambda prefix: f"lower({prefix}search_text)")
    )
    assert warehouse._search_schema_signature() not in (before, reworded)


def test_search_hybrid_drops_its_previous_signature() -> None:
    # CREATE OR REPLACE FUNCTION with a new parameter creates an OVERLOAD, it
    # does not replace. Drop both superseded single-vector and alternate-vector
    # signatures so an upgraded warehouse has exactly the new one-leg wrapper.
    sql = _search_text_function_sql()
    assert "DROP FUNCTION IF EXISTS" in sql
    assert "@search_hybrid(text, text, text, integer, text[], timestamptz)" in sql
    assert "@search_hybrid(text, text, text, integer, text[], timestamptz, text, text[])" in sql


def test_search_hybrid_fuses_a_literal_leg_for_short_queries() -> None:
    # An identifier-shaped question is where BM25 tokenization and embeddings
    # both fail and literal matching wins: on the labeled benchmark, exact mode
    # scores MRR 0.518 on that stratum against hybrid's 0.245. Fusing the
    # literal hits in as a third leg took hybrid overall from 0.292 to 0.383
    # and answered three queries that previously had nothing in the top 50.
    sql = _search_text_function_sql()
    assert "exact_refs" in sql and "@search_text_exact(" in sql


def test_search_hybrid_literal_leg_searches_machine_tokens_in_bounded_chunks() -> None:
    # search_text_exact() has to preserve literal lookup across the full
    # timeline document, but hybrid only needs a cheap identifier-recall leg.
    # Calling the full function here makes every short hybrid query recheck
    # multi-megabyte TOASTed documents through the timeline trigram index.
    # The retrieval chunks cover the first 200k characters in bounded 2-6k
    # rows, so their own trigram index can confirm the same short identifiers
    # without decompressing the source document.
    import personal_data_warehouse.postgres as postgres_module

    index = next(
        spec
        for spec in postgres_module.POSTGRES_INDEXES
        if spec.name == "search_chunks_text_trgm_idx"
    )
    assert index.table == "search_chunks"
    assert index.requires_pg_trgm
    assert "CONCURRENTLY" in index.sql
    assert "text public.gin_trgm_ops" in index.sql

    sql = _search_text_function_sql()
    exact = sql[sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_exact("):]
    literal = exact[exact.index("exact_refs"):exact.index("RETURN QUERY")]
    # Every short needle takes the chunk path. The machine-token gate that
    # kept alphabetic names on the full-document recheck cost ~1 GB of heap
    # read and ~2s per two-word search (2026-09-19) and was the host's largest
    # search-cache evictor; the chat-window recovery keeps the full path where
    # the chunk cannot name the member event.
    assert "exact_needle ~ '[0-9_./@-]'" not in literal
    assert "pg_catalog.to_regclass" in literal
    assert "i.indisvalid" in literal and "i.indisready" in literal
    assert "FROM @search_chunks" in literal
    assert "JOIN @timeline_events t" in literal
    assert "c.anchor NOT LIKE c.adapter || '|w|%%'" in literal
    assert "t.metadata->>'deleted'" in literal
    assert "t.adapter = 'drive_file'" in literal
    assert "t.metadata->>'excluded'" in literal
    assert "t.priority::text = ANY ($3)" in literal, (
        "bounded exact candidates must be priority-scoped before top-k"
    )
    # A matching chat window is resolved to the member that holds the literal
    # by re-reading only that window's events. A full-corpus search_text_exact
    # over every chat event took 1.6-11s on production (2026-09-30).
    chat = literal[literal.index("SELECT array_agg(m.ref"):]
    chat = chat[: chat.index("ELSE")]
    assert "@search_text_exact(" not in chat, (
        "chat-window recovery must not rescan every chat event in the timeline"
    )
    assert "ON t.source = w.source" in chat and "AND t.context = w.context" in chat
    assert "t.occurred_at < w.window_start + interval '1 hour'" in chat
    assert "t.search_text ILIKE %2$L ESCAPE" in chat, (
        "the member that actually contains the literal is the one returned"
    )
    assert "t.priority::text = ANY ($3)" in chat, (
        "chat exact-ref recovery must preserve the hybrid priority scope"
    )
    assert "c.ctid = ANY ($5)" in chat, (
        "chat windows come from the chunks the one trigram probe matched"
    )
    assert "GROUP BY" in literal, (
        "several chunks from one event must produce one literal rank"
    )
    assert "t.adapter = ANY ($1)" in literal
    assert "t.occurred_at >= $2" in literal
    assert "c.occurred_at + interval '1 hour' > $2" in literal


def test_search_hybrid_ranks_symbolic_chunk_matches_by_prominence() -> None:
    # Recency-only literal ranking put the labeled definition of one symbolic
    # identifier at rank 7. Preferring an earlier occurrence within a bounded
    # chunk moved it to rank 2 without moving any other labeled answer. Opaque
    # ids containing digits are different: position is arbitrary there and
    # hurt one label, so they deliberately keep the old recency order.
    sql = _search_text_function_sql()
    exact = sql[sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_exact("):]
    literal = exact[exact.index("exact_refs"):exact.index("RETURN QUERY")]
    assert "WHEN %1$L ~ '[0-9]' THEN NULL" in literal
    assert "c.chunk_index" in literal
    assert "strpos(lower(c.text), lower(%1$L))" in literal
    assert "match_chunk ASC NULLS LAST" in literal


def test_search_hybrid_literal_leg_is_gated_on_query_length() -> None:
    # Literal matching is not free and a natural-language question gains
    # nothing from it -- ungated it scored WORSE (0.374 against 0.383) while
    # making every long query pay. It must also never run below
    # search_text_exact's minimum needle length, which raises.
    sql = _search_text_function_sql()
    assert "regexp_split_to_array" in sql, "the leg must be gated on the query's word count"
    assert f"<= {postgres_module_exact_max_words()}" in sql
    assert f"length(btrim(query)) >= {postgres_module_exact_min_chars()}" in sql, (
        "a shorter needle makes search_text_exact raise, which would take the "
        "whole hybrid search down with it"
    )


def test_search_hybrid_literal_leg_steps_aside_for_a_needle_too_common_to_be_evidence() -> None:
    """A literal match is evidence only while it is rare.

    'Robinhood' matched 113,227 chunks on production (2026-09-30) and the leg
    grouped all of them single-threaded for 7.4s, to rank a word every BM25
    hit already contains. Of the 74 labeled cases only one needle exceeds the
    cap (7,651 chunks) and the leg never ranked its answer, so the cap changes
    no labeled result. The count stops at cap + 1, so a rare needle pays for
    the matches it has and a common one for no more than the cap.
    """
    import personal_data_warehouse.postgres as postgres_module

    cap = postgres_module.SEARCH_HYBRID_EXACT_MAX_CHUNK_MATCHES
    sql = _search_text_function_sql()
    exact = sql[sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_exact("):]
    literal = exact[exact.index("exact_refs"):exact.index("RETURN QUERY")]
    gate_at = literal.index(f"LIMIT {cap + 1}")
    assert gate_at < literal.index("INTO exact_refs"), "the count must gate the ranking query"
    assert f"> {cap}" in literal


def postgres_module_exact_max_words() -> int:
    import personal_data_warehouse.postgres as postgres_module

    return postgres_module.SEARCH_HYBRID_EXACT_MAX_WORDS


def postgres_module_exact_min_chars() -> int:
    import personal_data_warehouse.postgres as postgres_module

    return postgres_module.SEARCH_HYBRID_EXACT_MIN_CHARS


def test_search_hybrid_weights_the_literal_leg_above_the_others() -> None:
    # A literal match on a short query is strong evidence; a rank-1 BM25 hit on
    # two common words is not.
    sql = _search_text_function_sql()
    import personal_data_warehouse.postgres as postgres_module

    assert f"{postgres_module.SEARCH_HYBRID_EXACT_WEIGHT} * COALESCE(1.0 / (" in sql


def test_search_hybrid_gives_a_term_bag_query_a_bm25_head_bonus_but_not_a_sentence() -> None:
    # Four ANN legs return hundreds of candidates each, so at a flat weight
    # semantic ranks 1-16 outvote a correct BM25 #1 on a term bag. The head
    # bonus is conditional on the query NOT reading like a sentence, using the
    # same function-word test the app's hint uses.
    sql = _search_text_function_sql()
    import personal_data_warehouse.postgres as postgres_module

    assert (
        f"CASE WHEN NOT query_is_sentence AND l.rnk <= "
        f"{postgres_module.SEARCH_HYBRID_LEXICAL_HEAD_RANKS} THEN "
        f"{postgres_module.SEARCH_HYBRID_LEXICAL_HEAD_WEIGHT} ELSE 1.0 END"
    ) in sql
    assert "query_is_sentence := coalesce(array_length(query_words, 1), 0) >= 5" in sql
    assert postgres_module.SEARCH_HYBRID_SEMANTIC_WEIGHT <= 1.0


def test_search_hybrid_literal_leg_failure_does_not_take_down_the_search() -> None:
    # The literal leg is an enhancement over the ranked and semantic legs.
    # Losing an entire search because it errored (a future validation in
    # search_text_exact, a statement timeout on a pathological needle) would be
    # worse than returning the other two legs -- but the drop must be LOUD,
    # because a silent degrade is how a broken search layer goes unnoticed for
    # weeks. Same contract as search_text's per-branch guard.
    sql = _search_text_function_sql()
    leg = sql[sql.index("exact_refs"):]
    assert "EXCEPTION WHEN OTHERS THEN" in leg
    assert "RAISE WARNING 'search_hybrid_exact: literal leg failed" in leg


def test_each_search_branch_names_the_index_that_covers_its_adapters() -> None:
    # vchord-bm25 raises "query specifies index X but planner chose index Y"
    # when the index named in to_bm25query() is not the one the plan used. A
    # low-volume branch's adapter filter is fully covered by the PARTIAL index,
    # so the planner may legitimately choose it -- and then a branch that names
    # the global index fails, taking a scoped search down with it (all-branches-
    # failed raises). Each branch must name the index that covers its own
    # adapters, which is also the fast plan: the transcript branch went from
    # 3.5s to ~150ms.
    import re

    import personal_data_warehouse.postgres as postgres_module

    sql = _search_text_function_sql()
    body = sql[sql.index("branch_sqls text[]"):]
    for source, adapters, _ in postgres_module.SEARCH_SOURCE_DEFS:
        branch = next(
            (line for line in body.split("$b$") if f"'{source}'::text AS source" in line),
            None,
        )
        assert branch, f"no generated branch for {source}"
        indexes = set(re.findall(r"to_bm25query\([^,]+,\s*'([a-z0-9_]+)'\)", branch))
        low_volume = source not in postgres_module.SEARCH_TEXT_HIGH_VOLUME_SOURCES
        want = (
            "timeline_events_search_text_bm25_lowvol_idx"
            if low_volume
            else "timeline_events_search_text_bm25_idx"
        )
        assert indexes == {want}, f"{source} branch scores through {indexes}, want {want}"


def test_search_text_branch_loop_pins_the_index_ordered_plan() -> None:
    # Same argument as the broad pool: without the hint the planner re-scores
    # every row of a selective adapter filter instead of scanning the index.
    # The hint has to cover the branch EXECUTEs and be restored before the
    # merge, which needs a real sort.
    sql = _search_text_function_sql()
    loop_at = sql.index("FOR branch_idx IN 1..")
    assert "set_config('enable_sort', 'off', true)" in sql[:loop_at]
    merge_at = sql.index("PARTITION BY h.source")
    assert "set_config('enable_sort', 'on', true)" in sql[loop_at:merge_at], (
        "enable_sort must be restored after the branch loop and before the merge"
    )


def test_search_hybrid_pushes_the_source_filter_into_the_ann_scan() -> None:
    # Filtering the semantic legs through a joined adapter->source VALUES list
    # keeps the predicate ABOVE the index scan, so pgvector's iterative scan
    # cannot use it: it walks the graph feeding candidates up to be discarded.
    # Measured on the production corpus, a photo-scoped hybrid search took 44.6s
    # that way -- past the app's 30s statement budget -- while the same ANN scan
    # with the adapter predicate pushed down took 1.0s. Resolve `sources` to
    # adapters once, then filter the scan on the vector row's adapter directly.
    semantic = _semantic_function_sql()
    scan = semantic[semantic.index("part_scope :=") :]
    assert "v.adapter = ANY ($2)" in scan
    assert "v.occurred_at >= $3" in scan
    assert "map.source = ANY (sources)" not in scan, (
        "a post-join source filter blocks pgvector's filtered iterative scan"
    )


def test_search_functions_accept_a_priorities_filter() -> None:
    # Every timeline event carries a priority tier, and until now an agent
    # could not use it: the human web UI could filter, the agent surface could
    # not, and `priority` was not even on the hit. All three entry points take
    # the same trailing `priorities text[] DEFAULT NULL` so a scoped question
    # ("what did a real person send me") is one parameter, not a post-filter
    # over whatever the unscoped top-k happened to return.
    sql = _search_text_function_sql()
    for function_name in ("@search_text(", "@search_text_exact(", "@search_hybrid("):
        body = sql.split(f"CREATE OR REPLACE FUNCTION {function_name}", 1)
        assert len(body) == 2, f"expected {function_name} to be generated"
        signature = body[1].split(")", 1)[0]
        assert "priorities text[] DEFAULT NULL" in signature, (
            f"{function_name} must accept a trailing priorities filter; got {signature!r}"
        )


def test_search_text_pushes_priorities_into_every_scan() -> None:
    # A tier filter applied AFTER a top-k scan returns the whole corpus's top-k
    # intersected with the tier, which for 'self' (503k of 48M rows) is almost
    # always empty. It has to be part of the WHERE of every scan: each per-source
    # branch AND both partitions of the broad pooled scan.
    sql = _search_text_function_sql()
    branch_count = sql.count("%4$L::text[] IS NULL OR t.priority::text = ANY (%4$L::text[])")
    assert branch_count >= len(postgres_module_source_defs()), (
        "every per-source branch must filter on priority inside its WHERE; "
        f"found {branch_count} branches with the predicate"
    )
    assert "query, per_branch_limit, since, priorities" in sql, (
        "each branch's EXECUTE must pass `priorities` as the fourth format argument"
    )
    # Both pooled partitions of both pools (global + low-volume, attention +
    # attention low-volume) run as one-shot dynamic SQL, so the tier filter
    # is the USING parameter $1 there; search_text_exact's scan keeps the
    # static form.
    assert sql.count("AND ($1 IS NULL OR t.priority::text = ANY ($1))") >= 4, (
        "the pooled scan's partitions must filter on priority in the WHERE, "
        "not after the top-k"
    )
    assert sql.count("AND (priorities IS NULL OR t.priority::text = ANY (priorities))") >= 1, (
        "search_text_exact's scan must filter on priority in the WHERE"
    )


def postgres_module_source_defs() -> tuple:
    import personal_data_warehouse.postgres as postgres_module

    return postgres_module.SEARCH_SOURCE_DEFS


def test_search_functions_reject_unknown_priority_tokens() -> None:
    # Same contract `sources` has. Silently dropping an unrecognized tier is
    # the worst outcome available: the caller asked for one tier and gets the
    # entire corpus, which reads downstream as a correct answer.
    import personal_data_warehouse.postgres as postgres_module

    sql = _search_text_function_sql()
    for function_name in ("search_text", "search_text_exact", "search_hybrid"):
        assert f"RAISE EXCEPTION '{function_name}: unknown priority %'" in sql, (
            f"{function_name}() must RAISE on an unknown priority token"
        )
    valid = ", ".join(postgres_module.PostgresWarehouse._SEARCH_PRIORITY_TOKENS)
    assert f"valid priorities are {valid}" in sql, (
        "the RAISE must name the whole valid set, so a caller can self-correct"
    )
    # An empty array means "every tier", exactly like omitting the parameter:
    # callers build it from an optional tool field and [] must not mean
    # "match nothing".
    assert "IF priorities IS NOT NULL AND coalesce(array_length(priorities, 1), 0) = 0 THEN" in sql


def test_search_hit_carries_its_priority_tier() -> None:
    # A hit that does not say which tier it came from cannot be triaged, and a
    # filtered search cannot show its work. The composite type is rebuilt
    # (DROP ... CASCADE) whenever its attribute count changes, so this column
    # must be counted in that guard too.
    sql = _search_text_function_sql()
    assert "source_pk jsonb, priority text" in sql, (
        "the search hit composite type must carry priority"
    )
    # 13 since the event_ts mirror left the hit (2026-10-25); production's
    # type had 14, so the changed count is what rebuilds it.
    assert "hit_attr_count IS DISTINCT FROM 13" in sql, (
        "the composite-type rebuild guard must count every attribute; a stale "
        "count leaves the old type in place and every branch cast fails"
    )


def test_search_hybrid_filters_the_semantic_leg_on_priority() -> None:
    # The two lexical legs push the tier down into their own scans. The ANN legs
    # cannot (derived_search.chunks carries no priority, and a filter above
    # pgvector's iterative scan is what made a source-scoped search take 44.6s),
    # so the fusion must filter on the timeline row it already probes by primary
    # key. Without it a hybrid search would honor the tier in two legs of three.
    sql = _search_text_function_sql()
    assert "@search_text(query, per_source, sources, since, priorities)" in sql, (
        "search_hybrid's lexical leg must pass the tier filter down"
    )
    assert "query, per_source, sources, since, priorities" in sql, (
        "search_hybrid's literal leg must pass the tier filter down"
    )
    assert "OR t.priority::text = ANY (priorities))" in sql, (
        "search_hybrid must filter its fused output on priority, or the semantic "
        "leg would return rows from tiers the caller excluded"
    )


def test_search_text_exact_scopes_parallel_hints_to_the_recheck() -> None:
    # The trigram index answers in ~170ms; the ILIKE recheck then detoasts every
    # candidate document, and that is where the seconds go -- single-core CPU on
    # a 28-vCPU box (measured on prod: shared hit=50871, zero reads). The planner
    # costs the bitmap heap scan by ROWS and has no idea a row can be a
    # multi-megabyte TOASTed document, so it never parallelizes. Telling it setup
    # is free took the identifier query from 4143ms to 782ms on 8 workers, same
    # buffers, same rows.
    #
    # The scoping is the load-bearing part, exactly like enable_sort in
    # search_text(): a hint left over a whole plan is how a query once ran for
    # five MINUTES. Save, set, run the ONE statement, restore.
    sql = _search_text_exact_sql()
    assert "saved_parallel_setup_cost := current_setting('parallel_setup_cost')" in sql
    assert "saved_min_parallel_scan := current_setting('min_parallel_table_scan_size')" in sql
    set_at = sql.index("PERFORM set_config('parallel_setup_cost', '0', true)")
    query_at = sql.index("RETURN QUERY")
    restore_at = sql.rindex("PERFORM set_config('parallel_setup_cost', saved_parallel_setup_cost, true)")
    assert set_at < query_at < restore_at, (
        "the parallel hint must be set immediately before the recheck and restored "
        "immediately after it, never left over the rest of the function"
    )
    assert "PERFORM set_config('min_parallel_table_scan_size', saved_min_parallel_scan, true)" in sql, (
        "both hints must be restored to what the deployment actually configures, "
        "not to the shipped defaults"
    )


def test_read_only_search_helpers_are_parallel_safe() -> None:
    # Marking governs the CALLER's plan, and only the bodies that touch session
    # state have to stay unsafe. context() and search_text_sources() read and
    # nothing else, so a caller joining them to anything keeps its parallel plan.
    sql = _search_text_function_sql()
    for marker in ("@search_text_sources()", "@timeline_context("):
        body = sql.split(f"CREATE OR REPLACE FUNCTION {marker}", 1)[1]
        header = body.split("AS $", 1)[0]
        assert "PARALLEL SAFE" in header, f"{marker} should be PARALLEL SAFE: {header!r}"
    # search_text/search_text_exact call set_config(), which raises under
    # IsInParallelMode() in the LEADER as well as in a worker -- so PARALLEL
    # RESTRICTED would not save them either. They must stay unsafe.
    for marker in ("@search_text(", "@search_text_exact("):
        header = sql.split(f"CREATE OR REPLACE FUNCTION {marker}", 1)[1].split("AS $", 1)[0]
        assert "PARALLEL SAFE" not in header and "PARALLEL RESTRICTED" not in header, (
            f"{marker} calls set_config() and must remain PARALLEL UNSAFE: {header!r}"
        )


def test_search_schema_signature_covers_the_priority_tokens() -> None:
    # The generated DDL embeds the tier list; if the list changes without the
    # signature changing, the rebuild guard skips the recompile and the
    # validation keeps accepting (or rejecting) the old set forever.
    import personal_data_warehouse.postgres as postgres_module

    class _Stub:
        _SEARCHABLE_TEXT_TABLES = ("timeline_events",)
        _SEARCH_PRIORITY_TOKENS = postgres_module.PostgresWarehouse._SEARCH_PRIORITY_TOKENS
        _search_schema_signature = postgres_module.PostgresWarehouse._search_schema_signature
        _ensure_search_text_function = postgres_module.PostgresWarehouse._ensure_search_text_function

        def pgvector_available(self) -> bool:
            return True

        def _relation_exists(self, table: str) -> bool:
            return True

    stub = _Stub()
    before = stub._search_schema_signature()
    stub._SEARCH_PRIORITY_TOKENS = ("self", "direct")
    after = stub._search_schema_signature()
    assert before and before != after, (
        "changing the priority token list must change the search schema signature"
    )


def test_search_text_serves_an_attention_scoped_call_from_the_attention_index() -> None:
    """A priority-scoped broad call must scan the PARTIAL attention index.

    `self` is 1.01% of a 49M-row timeline and `self` + `direct` together are
    2.72%. Filling a 5,000-row pool from the global BM25 index therefore walks
    ~500k score-ordered documents and pays a random heap visit for each to
    check the tier -- measured on production 2026-08-26 at 15-20s cold on a
    novel query, which took `pdw search --priority self` through the app's
    multi-leg hybrid past the 60s statement ceiling twice. The same pool from
    an index that contains only those tiers is a shallow scan.
    """
    import personal_data_warehouse.postgres as postgres_module

    pool = _search_text_pool_window_sql()
    assert (
        "priorities <@ ARRAY["
        + postgres_module.SEARCH_TEXT_ATTENTION_PRIORITIES_SQL
        + "]" in pool
    ), (
        "the broad pool must choose the attention index only when the requested "
        "tiers are a SUBSET of the ones it contains"
    )
    partitions = _search_text_pool_partitions_sql()
    for name in postgres_module.SEARCH_TEXT_ATTENTION_SHARD_INDEXES:
        assert f"to_bm25query(%1$L, '{name}')" in partitions
    assert (
        "to_bm25query(%1$L, 'timeline_events_search_text_bm25_attention_lowvol_idx')"
        in partitions
    )


def test_search_text_pool_is_one_shot_dynamic_sql_with_the_query_inlined() -> None:
    """The pooled scan must not run as a cached plan with the query as a parameter.

    Measured 2026-09-19 on production, same words, same session: the pool as
    a static plpgsql statement took 14-28s on queries whose matches include a
    few multi-megabyte `self`-tier documents (pg_textsearch re-scores every
    returned row on that path), while the identical statement with the query
    inlined as a literal took 4-190ms. A PREPAREd statement was slow under
    force_custom_plan too, so it is the cached-plan path itself. Only the
    query needs to be a literal; priorities and since travel through USING.
    """
    sql = _search_text_function_sql()
    pool = _search_text_pool_partitions_sql()
    assert "to_bm25query(query," not in pool, (
        "the pool must inline the query as a literal (%1$L), never reference "
        "the plpgsql variable, which makes it a cached parameterized plan"
    )
    import personal_data_warehouse.postgres as postgres_module

    # Broad fallback (2) + global shards (3) + attention (shards+1) + agent work (shards+1).
    partitions = 2 + postgres_module.SEARCH_TEXT_POOL_SHARDS + 2 * (postgres_module.SEARCH_TEXT_POOL_SHARDS + 1)
    assert pool.count("to_bm25query(%1$L,") == partitions, "every partition inlines the query"
    assert "RETURN QUERY EXECUTE format(partition_sql, query) USING priorities, since;" in sql
    assert "($1 IS NULL OR t.priority::text = ANY ($1))" in pool
    assert "($2 IS NULL OR t.occurred_at >= $2)" in pool
    assert "(priorities IS NULL OR" not in pool and "(since IS NULL OR" not in pool
    assert "%" not in pool.replace("%1$L", ""), "format() would misread any other percent sign in the template"


def _without_format_codes(template: str) -> str:
    return re.sub(r"%[1-9]\$[Ls]", "", template).replace("%%", "")


def test_search_text_exact_scan_is_one_shot_dynamic_sql_with_the_patterns_inlined() -> None:
    """The literal statements must not be cached plans with the patterns as parameters.

    Measured 2026-10-26 on production with plan_cache_mode = force_generic_plan:
    the generic plan walked timeline_events_time_idx backwards and filtered
    every row, so a no-match needle hit the 60s timeout and 'Zorbin Hall' took
    25.7s. plpgsql switches a static statement to that plan after its fifth
    call on a pooled connection. With the patterns as literals the planner
    sees their trigrams and takes the trigram index. Every stage is one-shot.
    """
    sql = _search_text_exact_sql()
    sql = sql[: sql.index("$fn$;")]
    assert sql.count("RETURN QUERY") == 1
    assert sql.count("EXECUTE format($lit$") == 4

    recent_at = sql.index("EXECUTE format($lit$")
    recent = sql[recent_at : sql.index("INTO matched", recent_at)]
    # The probe is one format()ted branch per trigram index, joined and run once.
    probe_at = sql.index("EXECUTE (\n", recent_at + 1)
    probe = sql[probe_at : sql.index("INTO matched", probe_at)]
    assert sql.count("string_agg(format($lit$") == 1
    source_walk_at = sql.index("EXECUTE format($lit$", probe_at + 1)
    source_walk = sql[source_walk_at : sql.index("INTO matched", source_walk_at)]
    priority_walk_at = sql.index("EXECUTE format($lit$", source_walk_at + 1)
    priority_walk = sql[priority_walk_at : sql.index("INTO matched", priority_walk_at)]
    scan = sql[
        sql.index("RETURN QUERY") : sql.index(
            "USING sources, since, priorities, per_source, matched, scope_adapters;",
            sql.index("RETURN QUERY"),
        )
    ]
    assert "$lit$, needle_regex, recent_scope," in recent
    assert "$lit$, needle_regex, scope.predicate, probe_text), ' UNION ALL ') || ' LIMIT $4) m'" in probe
    assert "$lit$, needle_regex, coalesce(scope_timeline_sources, '{}'::text[]))" in source_walk
    assert "$lit$, needle_regex)" in priority_walk
    assert scan.startswith("RETURN QUERY EXECUTE format($lit$")
    assert "$lit$, needle, needle_b, needle_c, match_clause)" in scan
    recent_template = recent[: recent.index("$lit$, needle_regex")]
    probe_template = probe[: probe.index("$lit$, needle_regex")]
    source_walk_template = source_walk[: source_walk.index("$lit$, needle_regex")]
    priority_walk_template = priority_walk[: priority_walk.index("$lit$, needle_regex")]
    template = scan[: scan.index("$lit$, needle")]

    # Five slice bounds, and the test that the slice is full.
    assert sql.count(f"{SEARCH_TEXT_EXACT_RECENT_ROWS}") == 6
    assert "WHERE %2$s" in recent_template
    assert "t.occurred_at %3$s $7" in recent_template
    # The regex as a function: as ~* the trigram index could answer this
    # stage, and then it would not be the recent rows any more.
    assert "pg_catalog.texticregexeq(t.search_text, %1$L)" in recent_template
    assert "~*" not in recent_template
    assert "WHERE %3$s ~* %1$L" in probe_template
    # The column itself for the whole index, the shards' own expression for a shard.
    assert "probe_text text := 't.search_text';" in sql
    assert "probe_text := $p$NULLIF(t.search_text, '')$p$;" in sql
    assert "t.source = s.source" in source_walk_template
    assert "t.search_text ~* %1$L" in source_walk_template
    assert "t.priority = p.priority" in priority_walk_template
    assert "t.search_text ~* %1$L" in priority_walk_template
    assert " LIMIT $4) m'" in probe and "LIMIT" not in probe_template, "one cap over every branch"
    assert "ORDER BY" not in probe_template, (
        "ordered by time, the probe is the newest-first walk it exists to avoid"
    )
    assert (
        f"USING sources, since, priorities, {SEARCH_TEXT_EXACT_PROBE_CAP + 1}, matched, scope_adapters;"
        in sql
    )
    assert sql.count("USING sources, since, priorities, per_source, matched, scope_adapters;") == 3
    assert (
        sql.count("USING sources, since, priorities, per_source, matched, scope_adapters, recent_cutoff;") == 1
    )
    assert "WHERE %4$s" in template
    # The final query keeps %1$L-%3$L as the plain unescaped needles so
    # position() windows the preview around the match even on metacharacter needles.
    for code in ("%1$L", "%2$L", "%3$L"):
        assert f"position(lower({code}) IN ld.lowdoc)" in template
    for template_text in (
        recent_template,
        probe_template,
        source_walk_template,
        priority_walk_template,
        template,
    ):
        assert re.search(r"~* needle_regex", template_text) is None, (
            "the regex must be inlined as a literal (%1$L), never read from the "
            "plpgsql variable, which makes the scan a cached parameterized plan"
        )
        assert "lower(needle" not in template_text
        assert "($6 IS NULL OR (t.adapter || '') = ANY ($6))" in template_text
        assert "($2 IS NULL OR t.occurred_at >= $2)" in template_text
        assert "($3 IS NULL OR t.priority::text = ANY ($3))" in template_text
        # The probe is one branch per index and is capped once, over them all.
        assert template_text is probe_template or "LIMIT $4" in template_text
        assert "%" not in _without_format_codes(template_text), (
            "format() would misread any other percent sign in the template"
        )
    assert "($1 IS NULL OR map.source = ANY ($1))" in template
    assert "ORDER BY t.occurred_at DESC" in template
    # The dense-needle clause inlines the regex too and turns bitmap scans off.
    assert "PERFORM set_config('enable_bitmapscan', 'off', true);" in sql
    assert "match_clause := format('t.search_text ~* %L', needle_regex);" in sql
    assert sql.count("match_clause := 't.ctid = ANY ($5)';") == 3


def test_search_hybrid_exact_literal_leg_is_one_shot_dynamic_sql_with_the_patterns_inlined() -> None:
    """The hybrid literal leg's chunk probe inlines the needle and patterns.

    Measured 2026-10-26 on production with plan_cache_mode = force_generic_plan:
    the chunk-count probe became a Seq Scan over the whole chunk heap (7.4 GB)
    instead of the search_chunks_text_trgm_idx bitmap scan its custom plan
    uses, and the chat-window scan's estimate went from 867 rows per needle to
    46,859.
    """
    sql = _search_text_function_sql()
    exact = sql[sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_exact(") :]
    exact = exact[: exact.index("$exact$;")]
    literal = exact[exact.index("exact_pattern_c := ") : exact.index("ELSE\n                            SELECT array_agg(x.ref)")]
    statements = literal.split("EXECUTE format($lit$")[1:]
    assert len(statements) == 3, "the chunk probe, the document refs and the chat refs"
    for index, (statement, target) in enumerate(
        zip(statements, ("matched_chunks", "exact_refs", "chat_exact_refs"), strict=True)
    ):
        template, call = statement.split("$lit$, ", 1)
        using = "per_source;" if index == 0 else "per_source, matched_chunks;"
        assert call.startswith(
            "exact_needle, exact_pattern, exact_pattern_b, exact_pattern_c)\n"
            f"                              INTO {target}\n"
            f"                              USING sem_adapters, since, priorities, {using}"
        )
        assert "exact_needle" not in template and "sem_adapters" not in template
        assert "(since" not in template and "priorities IS NULL" not in template
        assert "%" not in _without_format_codes(template), (
            "format() would misread any other percent sign in the template"
        )
    probe = statements[0].split("$lit$, ", 1)[0]
    assert "c.text ILIKE %2$L ESCAPE" in probe
    assert "c.text ILIKE %3$L ESCAPE" in probe
    assert "c.text ILIKE %4$L ESCAPE" in probe
    assert "c.occurred_at + interval '1 hour' > $2" in probe


def test_scoped_search_text_uses_attention_and_agent_work_partial_indexes() -> None:
    """Source-scoped search_text with attention or agent-work priorities must
    route through the sharded partial BM25 indexes instead of the 8.9 GB global
    index (measured 3.53s / 202k buffers on prod for gmail + self/direct/cc)."""
    sql = _search_text_function_sql()
    fn = sql[sql.index("CREATE OR REPLACE FUNCTION @search_text(") : sql.index("CREATE OR REPLACE FUNCTION @search_text_exact(")]
    assert "attention_branch_sqls text[] :=" in fn
    assert "agent_work_branch_sqls text[] :=" in fn
    assert "active_branch_sqls := attention_branch_sqls;" in fn
    assert "active_branch_sqls := agent_work_branch_sqls;" in fn
    for idx in (
        "timeline_events_search_text_bm25_shard0_idx",
        "timeline_events_search_text_bm25_shard1_idx",
        "timeline_events_search_text_bm25_shard2_idx",
        "timeline_events_search_text_bm25_attention_shard0_idx",
        "timeline_events_search_text_bm25_attention_shard1_idx",
        "timeline_events_search_text_bm25_attention_shard2_idx",
        "timeline_events_search_text_bm25_attention_lowvol_idx",
        "timeline_events_search_text_bm25_agent_work_shard0_idx",
        "timeline_events_search_text_bm25_agent_work_shard1_idx",
        "timeline_events_search_text_bm25_agent_work_shard2_idx",
        "timeline_events_search_text_bm25_agent_work_lowvol_idx",
    ):
        assert idx in fn


def test_scoped_search_text_filters_priorities_falls_back_on_invalid_shard_and_keeps_truncated_hits(
    warehouse: PostgresWarehouse,
) -> None:
    """Real-Postgres behavioral check for scoped search_text (M2/M3):
    - sources + attention priorities ('self','direct') filters strictly to those tiers
    - sources + agent-work priorities ('self','background') filters strictly to those tiers
    - sources + priority outside both ('noise') routes through global shards and returns noise only
    - a >200k-char document matching only past the prefix keeps -1e-9 score instead of being dropped
    - dropping one attention shard or one global shard falls back cleanly without losing hits
    """
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")
    import personal_data_warehouse.postgres as postgres_module

    _ensure_all_table_groups(warehouse)
    long_body = ("fillerword " * 22000) + " quokka tailmatch"
    assert len(long_body.encode("utf-8")) > postgres_module.SEARCH_TEXT_SCORE_SCAN_CHARS
    rows = [
        ("gmail_email", "gm-self", "gmail", "email", "quokka self email", "self"),
        ("gmail_email", "gm-direct", "gmail", "email", "quokka direct email", "direct"),
        ("gmail_email", "gm-cc", "gmail", "email", "quokka cc email", "cc"),
        ("gmail_email", "gm-noise", "gmail", "email", "quokka noise email", "noise"),
        ("gmail_email", "gm-bg", "gmail", "email", "quokka background email", "background"),
        ("gmail_email", "gm-long", "gmail", "email", long_body, "direct"),
        ("slack_message", "sl-direct", "slack", "message", "quokka direct slack", "direct"),
    ]
    for adapter, event_id, source, kind, text, priority in rows:
        warehouse._command(
            "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, "
            "source_table, search_text, priority, actor, title, snippet, context) "
            "VALUES (%s, %s, %s, %s, now(), 'test_table', %s, %s, 'a', 't', 's', 'c')",
            (adapter, event_id, source, kind, text, priority),
        )

    # 1. Attention-scoped source search: strictly self + direct Gmail (including >200k doc).
    att_rows = warehouse._query(
        "SELECT ref, priority, score FROM @search_text('quokka', 20, ARRAY['gmail'], NULL, ARRAY['self','direct'])"
    )
    att_by_ref = {ref: (prio, score) for ref, prio, score in att_rows}
    assert set(att_by_ref) == {"gmail_email:gm-self", "gmail_email:gm-direct", "gmail_email:gm-long"}
    assert {prio for prio, _ in att_by_ref.values()} == {"self", "direct"}
    assert att_by_ref["gmail_email:gm-long"][1] == pytest.approx(-1e-9, rel=1e-2)

    # 2. Agent-work-scoped source search: strictly self + background Gmail.
    aw_rows = warehouse._query(
        "SELECT ref, priority FROM @search_text('quokka', 20, ARRAY['gmail'], NULL, ARRAY['self','background'])"
    )
    assert {ref for ref, _ in aw_rows} == {"gmail_email:gm-self", "gmail_email:gm-bg"}
    assert {prio for _, prio in aw_rows} == {"self", "background"}

    # 3. Priority outside both attention and agent-work ('noise'): strictly noise Gmail.
    noise_rows = warehouse._query(
        "SELECT ref, priority FROM @search_text('quokka', 20, ARRAY['gmail'], NULL, ARRAY['noise'])"
    )
    assert noise_rows == [("gmail_email:gm-noise", "noise")]

    # 4. Fallback when one attention shard is missing: identical results, no error.
    missing_att = postgres_module.SEARCH_TEXT_ATTENTION_SHARD_INDEXES[0]
    warehouse._set_search_path()
    warehouse._command(f"DROP INDEX IF EXISTS {missing_att}")
    try:
        fallback_att = warehouse._query(
            "SELECT ref FROM @search_text('quokka', 20, ARRAY['gmail'], NULL, ARRAY['self','direct'])"
        )
    finally:
        warehouse._ensured_index_names.discard(missing_att)
        warehouse._ensure_indexes(["timeline_events"])
    assert {ref for (ref,) in fallback_att} == {
        "gmail_email:gm-self",
        "gmail_email:gm-direct",
        "gmail_email:gm-long",
    }

    # 5. Unscoped broad search uses global shards and falls back when a global shard is missing.
    all_expected = {f"{a}:{eid}" for a, eid, *_ in rows}
    broad_sharded = warehouse._query("SELECT ref FROM @search_text('quokka', 20)")
    assert {ref for (ref,) in broad_sharded} == all_expected

    missing_global = postgres_module.SEARCH_TEXT_GLOBAL_SHARD_INDEXES[0]
    warehouse._set_search_path()
    warehouse._command(f"DROP INDEX IF EXISTS {missing_global}")
    try:
        broad_fallback = warehouse._query("SELECT ref FROM @search_text('quokka', 20)")
    finally:
        warehouse._ensured_index_names.discard(missing_global)
        warehouse._ensure_indexes(["timeline_events"])
    assert {ref for (ref,) in broad_fallback} == all_expected


def test_search_hybrid_semantic_whole_partition_walk_does_not_inflate_ef_search_to_1000() -> None:
    """Whole-partition semantic walks (e.g. sources=['gmail'], since=NULL) are
    unfiltered and must use requested_candidates (250), reserving ef_search=1000
    strictly for filtered graph walks."""
    import personal_data_warehouse.postgres as postgres_module

    assert postgres_module.SEARCH_HYBRID_MIN_CANDIDATES == 250
    sql = _search_text_function_sql()
    sem = sql[sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_semantic(") :]
    sem = sem[: sem.index("$semantic$;")]
    assert "has_filtered_walk boolean := false;" in sem
    assert "WHEN NOT has_filtered_walk" in sem
    assert "THEN least(1000, greatest(requested_candidates, 100))" in sem


def test_search_hybrid_exact_rechecks_the_chunk_text_once() -> None:
    """One trigram recheck over the chunk heap, not three.

    Measured 2026-10-27 on production: "zach@hackclub.com Zach Latta" has
    437,728 trigram candidate chunks and 49 matches. The count gate, the
    document refs and the chat-window refs each rechecked all of them, 7.5-8.5s
    a pass on one core and 22-29s per search, warm. The probe collects the
    matching ctids once and the two ranking statements read only those rows.
    """
    sql = _search_text_function_sql()
    exact = sql[sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_exact(") :]
    exact = exact[: exact.index("$exact$;")]
    literal = exact[exact.index("exact_pattern_c := ") : exact.index("ELSE\n                            SELECT array_agg(x.ref)")]
    probe_and_ranking = literal[literal.index("INTO exact_plan;") :]
    assert probe_and_ranking.count("c.text ILIKE") == 3, "only the probe matches chunk text"
    statements = literal.split("EXECUTE format($lit$")[1:]
    for ranking in statements[1:]:
        assert "c.ctid = ANY ($5)" in ranking.split("$lit$, ", 1)[0]


def test_search_hybrid_exact_has_planner_row_estimate_gate() -> None:
    """Common-word exact scans are skipped via a ~1ms EXPLAIN row-estimate gate."""
    from personal_data_warehouse.postgres import SEARCH_HYBRID_EXACT_PLANNER_MAX_ROWS

    sql = _search_text_function_sql()
    exact = sql[sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_exact(") :]
    exact = exact[: exact.index("$exact$;")]
    assert "VOLATILE" in exact[: exact.index("AS $exact$")]
    assert "EXPLAIN (FORMAT JSON) SELECT 1 FROM @search_chunks c WHERE " in exact
    assert f"IF exact_est_rows > {SEARCH_HYBRID_EXACT_PLANNER_MAX_ROWS} THEN" in exact
    assert "c.occurred_at > %L::timestamptz - interval ''1 hour''" in exact
    assert exact.index("INTO exact_plan;") < exact.index("INTO matched_chunks")


def test_search_hybrid_exact_planner_gate_skips_common_needles_and_keeps_rare_ones(
    warehouse: PostgresWarehouse, monkeypatch
) -> None:
    """Integration test: planner gate skips needles estimated above the threshold
    while allowing rare needles and narrowly scoped queries through."""
    import personal_data_warehouse.postgres as postgres_module

    _ensure_all_table_groups(warehouse)
    base_time = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    for idx in range(50):
        adapter = "scan_document" if idx < 2 else "gmail_email"
        source = "scans" if idx < 2 else "gmail"
        occurred_at = base_time + timedelta(days=idx)
        text = f"commonphrase document {idx}" + (" raretoken99" if idx == 49 else "")
        warehouse._command(
            """
            INSERT INTO @timeline_events
                (adapter, event_id, source, kind, occurred_at, source_table,
                 search_text, priority, actor, title, snippet, context)
            VALUES (%s, %s, %s, 'note', %s, 'test_tbl', %s, 'self', 'a', 't', 's', 'c')
            """,
            (adapter, f"pgate-{idx}", source, occurred_at, text),
        )
        warehouse._command(
            """
            INSERT INTO @search_chunks
                (chunk_id, adapter, event_id, source, context, occurred_at,
                 chunk_index, anchor, text, text_sha256)
            VALUES (%s, %s, %s, %s, 'c', %s, 0, %s, %s, %s)
            """,
            (
                f"pgate-c-{idx}",
                adapter,
                f"pgate-{idx}",
                source,
                occurred_at,
                f"{adapter}|pgate-{idx}|0",
                text,
                f"sha-pgate-{idx}",
            ),
        )
    warehouse._command("ANALYZE @search_chunks")

    # Lower the planner gate threshold to 10 so 50 matching chunks triggers it
    # while 1-2 matching chunks pass through.
    monkeypatch.setattr(postgres_module, "SEARCH_HYBRID_EXACT_PLANNER_MAX_ROWS", 10)
    warehouse._ensure_search_text_function()

    # Unscoped common phrase (50 est rows > 10) -> skipped by planner gate.
    warehouse._connection.notices.clear()
    assert warehouse._query("SELECT ref FROM @search_hybrid_exact('commonphrase', 10)") == []
    assert not warehouse._connection.notices, warehouse._connection.notices
    # Rare token (<= 10 est rows) -> passes planner gate and returns its ref.
    rare_refs = [
        r[0] for r in warehouse._query("SELECT ref FROM @search_hybrid_exact('raretoken99', 10)")
    ]
    assert not warehouse._connection.notices, warehouse._connection.notices
    assert rare_refs == ["gmail_email:pgate-49"]
    # Same common phrase scoped to scans (2 rows <= 10) -> passes planner gate.
    scoped_refs = [
        r[0]
        for r in warehouse._query(
            "SELECT ref FROM @search_hybrid_exact('commonphrase', 10, ARRAY['scans'])"
        )
    ]
    assert not warehouse._connection.notices, warehouse._connection.notices
    assert set(scoped_refs) == {"scan_document:pgate-0", "scan_document:pgate-1"}
    # Same common phrase scoped by recent since (2 rows <= 10) -> passes planner gate.
    since_refs = [
        r[0]
        for r in warehouse._query(
            "SELECT ref FROM @search_hybrid_exact('commonphrase', 10, NULL, %s)",
            (base_time + timedelta(days=48),),
        )
    ]
    assert not warehouse._connection.notices, warehouse._connection.notices
    assert set(since_refs) == {"gmail_email:pgate-48", "gmail_email:pgate-49"}


def test_search_hybrid_exact_probe_runs_on_parallel_workers_and_restores_the_planner() -> None:
    """The probe is costed for its recheck, for that one statement only.

    The trigram estimate (871 rows against 437,728 candidates) keeps the bitmap
    heap scan serial: 8.5s on one core against 2.9s on 4 workers, measured
    2026-10-27. The hints are the ones search_text_exact scopes the same way,
    and they are put back before the ranking statements are planned.
    """
    sql = _search_text_function_sql()
    exact = sql[sql.index("CREATE OR REPLACE FUNCTION @search_hybrid_exact(") :]
    exact = exact[: exact.index("$exact$;")]
    probe_at = exact.index("INTO matched_chunks")
    refs_at = exact.index("INTO exact_refs")
    for setting, value in (
        ("parallel_setup_cost", "0"),
        ("parallel_tuple_cost", "0"),
        ("min_parallel_table_scan_size", "0"),
        ("cpu_operator_cost", "1"),
    ):
        hint = f"PERFORM set_config('{setting}', '{value}', true);"
        assert exact.index(hint) < probe_at
        restore = exact.index(f"PERFORM set_config('{setting}', saved_")
        assert probe_at < restore < refs_at


def _capture_nested_plans(warehouse: PostgresWarehouse) -> list[str]:
    """Force generic plans and echo every nested statement's plan as a NOTICE."""
    warehouse._command("SET plan_cache_mode = force_generic_plan")
    warehouse._command("LOAD 'auto_explain'")
    warehouse._command("SET auto_explain.log_min_duration = 0")
    warehouse._command("SET auto_explain.log_nested_statements = on")
    warehouse._command("SET auto_explain.log_level = 'notice'")
    warehouse._command("SET client_min_messages = notice")
    notices: list[str] = []
    warehouse._connection.notices = notices
    return notices


def _release_nested_plans(warehouse: PostgresWarehouse) -> None:
    warehouse._command("RESET plan_cache_mode")
    warehouse._command("RESET auto_explain.log_min_duration")
    warehouse._command("RESET client_min_messages")


def test_search_text_exact_stays_on_a_literal_plan_past_the_fifth_call(
    warehouse: PostgresWarehouse,
) -> None:
    """Repeated calls on one connection keep the patterns as literals.

    A static statement switches to a cached generic plan after its fifth call;
    that plan walked the whole timeline on production (2026-10-26). The test
    corpus is too small for that to be slow, so the plans themselves are read
    through auto_explain, with force_generic_plan set so a parameterized
    statement would show its $N.
    """
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()
    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    long_phrase = (
        "The quick brown fox jumps over the lazy dog while the warehouse "
        "timeline indexes every real-world event across sixty-four million "
        "rows with full trigram search coverage and hybrid retrieval"
    )
    assert len(long_phrase) >= 180
    padding = "head-padding " * 800  # > SEARCH_TEXT_PREVIEW_CHARS (8000)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.1",
                message_datetime=message_datetime,
                text=(
                    padding
                    + "the path is zq\\w_7%k and a\\b and $1,234.56 and a+b (test) [1] and "
                    + long_phrase
                    + " for now"
                ),
            ),
            # Would match if '_', '%', '.', '+', '()', '[]', '$' or '\' were wildcards/unescaped.
            _slack_message_row(
                conversation_id="C1",
                message_ts="100.2",
                message_datetime=message_datetime,
                text=padding + "the path is zqYwZ7Xk and axb and 1X441Y52 and aaab test 1 for now",
            ),
        ]
    )
    _sync_timeline(warehouse)

    notices = _capture_nested_plans(warehouse)
    try:
        for attempt in range(8):
            needle = f"qzvxk-no-match-{attempt}"
            notices.clear()
            started = time.monotonic()
            assert warehouse._query("SELECT * FROM @search_text_exact(%s, 10)", (needle,)) == []
            assert time.monotonic() - started < 5
            plans = "".join(notices)
            assert f"'{needle}'" in plans, plans
            assert "~* $" not in plans, plans
        # Metacharacter needles and long phrases must match literally AND window
        # the preview around the match past SEARCH_TEXT_PREVIEW_CHARS (not fall
        # back to the head of the document because position() saw the escaped regex).
        for literal_needle in ("zq\\w_7%k", "a\\b", "$1,234.56", "a+b (test) [1]", "[1]", long_phrase):
            rows = warehouse._query("SELECT text FROM @search_text_exact(%s, 10)", (literal_needle,))
            assert len(rows) == 1 and literal_needle in rows[0][0], (literal_needle, rows)
        # Variant matching when the needle contains regex metacharacters: '$1234.56'
        # matches '$1,234.56' via needle_b/needle_c and still windows around '$1,234.56'.
        rows = warehouse._query("SELECT text FROM @search_text_exact(%s, 10)", ("$1,234.56",))
        assert len(rows) == 1 and "$1,234.56" in rows[0][0], rows
        rows = warehouse._query(
            "SELECT text FROM @search_text_exact(%s, 10, since => %s, priorities => ARRAY['self','direct','cc','noise','background'])",
            ("zq\\w_7%k", datetime(2026, 5, 1, tzinfo=UTC)),
        )
        assert len(rows) == 1 and "zq\\w_7%k" in rows[0][0], rows
    finally:
        _release_nested_plans(warehouse)


def _seed_exact_probe_messages(warehouse: PostgresWarehouse) -> None:
    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    texts = {
        "100.1": "order 112-4417092-3305861 shipped",
        "100.2": "order 11244170923305861 refunded",
        "100.3": "lunch plans",
        "100.4": "the order 112-4417092-3305861 was a gift",
        "100.5": "order 112-4417092-3305861 arrives friday",
    }
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts=ts,
                message_datetime=datetime(2026, 5, 10 + index, 12, tzinfo=UTC),
                text=text,
            )
            for index, (ts, text) in enumerate(texts.items())
        ]
    )
    _sync_timeline(warehouse)
    # Two adapters (`muse_file` and `agent_session_turn`) share timeline.events.source = 'muse'.
    # Even when `muse_file` owns the newest 'muse' row, `sources => ARRAY['agent_session']`
    # must still walk 'muse' in Stages 1 and 3 and return the newer Muse turns ahead of
    # older turns from other harnesses, while `$6` (`scope_adapters`) drops the `muse_file` row.
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, priority, actor, title, snippet, context)
        VALUES
            ('agent_session_turn', 'claude_code|s0|1', 'claude_code', 'agent_turn',
             '2026-05-10 12:00:00+00', 'ai_conversation_events',
             'muse-shared-7741 claude turn 1', 'self', 'user', 't', 's', 'claude_code|s0'),
            ('agent_session_turn', 'claude_code|s0|2', 'claude_code', 'agent_turn',
             '2026-05-10 12:01:00+00', 'ai_conversation_events',
             'muse-shared-7741 claude turn 2', 'self', 'user', 't', 's', 'claude_code|s0'),
            ('agent_session_turn', 'claude_code|s0|3', 'claude_code', 'agent_turn',
             '2026-05-10 12:02:00+00', 'ai_conversation_events',
             'muse-shared-7741 claude turn 3', 'self', 'user', 't', 's', 'claude_code|s0'),
            ('agent_session_turn', 'muse|s1|1', 'muse', 'agent_turn',
             '2026-05-11 12:00:00+00', 'ai_conversation_events',
             'muse-shared-7741 muse turn 1', 'self', 'user', 't', 's', 'muse|s1'),
            ('agent_session_turn', 'muse|s1|2', 'muse', 'agent_turn',
             '2026-05-12 12:00:00+00', 'ai_conversation_events',
             'muse-shared-7741 muse turn 2', 'self', 'user', 't', 's', 'muse|s1'),
            ('agent_session_turn', 'muse|s1|3', 'muse', 'agent_turn',
             '2026-05-13 12:00:00+00', 'ai_conversation_events',
             'muse-shared-7741 muse turn 3', 'self', 'user', 't', 's', 'muse|s1'),
            ('muse_file', 'mf-newest', 'muse', 'muse_file',
             '2026-05-14 12:00:00+00', 'muse_files',
             'muse-shared-7741 muse file newest', 'self', 'muse', 't', 's', 'mf-newest')
        """
    )


@pytest.mark.parametrize(
    ("recent_rows", "probe_cap"),
    [
        pytest.param(SEARCH_TEXT_EXACT_RECENT_ROWS, SEARCH_TEXT_EXACT_PROBE_CAP, id="recent-rows"),
        pytest.param(1, SEARCH_TEXT_EXACT_PROBE_CAP, id="probe"),
        pytest.param(1, 2, id="time-walk"),
    ],
)
def test_search_text_exact_returns_the_newest_matches_from_every_stage(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch, recent_rows: int, probe_cap: int
) -> None:
    """All three stages return the same newest-first matches.

    Four rows match (one through the digits-only variant). The newest rows
    answer a limit they fill; one recent row never does, so the probe's ctids
    are read back; with a cap of 2 the probe overflows and the scan walks the
    time, source, or priority index.
    """
    import personal_data_warehouse.postgres as postgres_module

    monkeypatch.setattr(postgres_module, "SEARCH_TEXT_EXACT_RECENT_ROWS", recent_rows)
    monkeypatch.setattr(postgres_module, "SEARCH_TEXT_EXACT_PROBE_CAP", probe_cap)
    _seed_exact_probe_messages(warehouse)
    warehouse._command("DELETE FROM @search_schema_state")
    warehouse._ensure_search_views_if_possible()

    expected_top_3 = [
        "order 112-4417092-3305861 arrives friday",
        "the order 112-4417092-3305861 was a gift",
        "order 11244170923305861 refunded",
    ]
    for extra_sql, extra_params in (
        ("", ()),
        (", sources => ARRAY['slack']", ()),
        (", priorities => ARRAY['cc']", ()),
        (", sources => ARRAY['slack'], priorities => ARRAY['cc']", ()),
    ):
        rows = warehouse._query(
            f"SELECT occurred_at, text FROM @search_text_exact(%s, 3{extra_sql})",
            ("112-4417092-3305861", *extra_params),
        )
        assert [text.splitlines()[-1] for _, text in rows] == expected_top_3, extra_sql
    rows = warehouse._query("SELECT text FROM @search_text_exact(%s, 10)", ("112-4417092-3305861",))
    assert len(rows) == 4 and rows[-1][0].endswith("order 112-4417092-3305861 shipped")
    assert warehouse._query(
        "SELECT count(*) FROM @search_text_exact(%s, 10, since => %s)",
        ("112-4417092-3305861", datetime(2026, 5, 12, tzinfo=UTC)),
    ) == [(2,)]
    assert warehouse._query(
        "SELECT count(*) FROM @search_text_exact(%s, 10, sources => ARRAY['gmail'])",
        ("112-4417092-3305861",),
    ) == [(0,)]
    assert warehouse._query(
        "SELECT ref FROM @search_text_exact(%s, 3, sources => ARRAY['agent_session'])",
        ("muse-shared-7741",),
    ) == [
        ("agent_session_turn:muse|s1|3",),
        ("agent_session_turn:muse|s1|2",),
        ("agent_session_turn:muse|s1|1",),
    ]
    assert warehouse._query(
        "SELECT ref FROM @search_text_exact(%s, 3, sources => ARRAY['muse_file'])",
        ("muse-shared-7741",),
    ) == [("muse_file:mf-newest",)]
    assert warehouse._query("SELECT count(*) FROM @search_text_exact(%s, 10)", ("qzvxk-no-match",)) == [(0,)]


def _exact_trgm_shards():
    import personal_data_warehouse.postgres as postgres_module

    return postgres_module.SEARCH_TEXT_EXACT_TRGM_SHARDS


def test_the_exact_trigram_shards_hold_every_event_exactly_once(warehouse: PostgresWarehouse) -> None:
    """A row in no shard is a literal match exact search silently loses.

    The adapters are the two that get shards of their own, one that does not,
    and one no registry knows: the last shard is everything else, so a new
    adapter needs no index rebuild.
    """
    shards = _exact_trgm_shards()
    matches = " + ".join(f"({shard.predicate('e.')})::int" for shard in shards)
    rows = warehouse._query(
        f"SELECT e.adapter, min({matches}), max({matches}) "
        "FROM (SELECT a.adapter, 'evt-' || g AS event_id FROM generate_series(1, 2000) AS g, "
        "unnest(ARRAY['slack_message', 'gmail_email', 'drive_file', 'an_adapter_added_later']) AS a(adapter)) AS e "
        "GROUP BY 1"
    )
    assert len(rows) == 4 and all((low, high) == (1, 1) for _, low, high in rows), rows
    # Every shard is a real index on exactly the predicate the scan repeats.
    import personal_data_warehouse.postgres as postgres_module

    specs = {spec.name: spec.sql for spec in postgres_module.POSTGRES_INDEXES}
    for shard in shards:
        assert specs[shard.index_name].endswith(f"WHERE {shard.predicate('')}")
        assert f"gin (({shard.text('')}) public.gin_trgm_ops)" in specs[shard.index_name]
        assert "CREATE INDEX CONCURRENTLY IF NOT EXISTS" in specs[shard.index_name]


def test_the_planner_sizes_every_exact_shard_like_a_large_scan(warehouse: PostgresWarehouse) -> None:
    """PostgreSQL picks a scan's workers from the rows it expects.

    With `adapter = 'gmail_email'` in the predicate it expected a handful, so a
    Gmail-only search over 1.7M synthetic rows lost its parallel plan and one
    process rechecked 30,000 documents: 1.9 s warm, against 0.9 s on the whole
    index. The predicate is therefore one expression the planner cannot
    estimate, for which it assumes a third of the table.
    """
    warehouse.ensure_timeline_tables()
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, actor, title, snippet, context)
        SELECT CASE WHEN g % 100 = 0 THEN 'gmail_email' WHEN g % 100 = 1 THEN 'drive_file'
                    ELSE 'slack_message' END,
               'sized-' || g, 's', 'filler', timestamptz '2020-01-01', 'filler', 'filler', 'x', 't', 's', 'c'
        FROM generate_series(1, 6000) AS g
        """
    )
    warehouse._command("ANALYZE @timeline_events")
    for shard in _exact_trgm_shards():
        plan = warehouse._query(
            f"EXPLAIN (FORMAT JSON) SELECT * FROM @timeline_events t WHERE {shard.predicate('t.')}"
        )[0][0]
        assert 1500 <= plan[0]["Plan"]["Plan Rows"] <= 2500, (shard.index_name, plan)


def _exact_probe_plan(warehouse: PostgresWarehouse, call: str, params: tuple) -> str:
    """The plan of the trigram probe one search_text_exact() call ran."""
    notices = _capture_nested_plans(warehouse)
    try:
        notices.clear()
        warehouse._query(call, params)
        return "".join(n for n in notices if "SELECT array_agg(m.ctid) FROM (" in n and "Bitmap Index Scan" in n)
    finally:
        _release_nested_plans(warehouse)


def test_search_text_exact_probes_only_the_shards_its_scope_can_match(
    warehouse: PostgresWarehouse,
) -> None:
    """Contract C6: one 14 GB trigram index is read by one process.

    Measured on production 2026-12-23: a cold two-word needle spent 2-5 s of a
    5-8.5 s exact search in that single serial index scan while eight planned
    workers waited. The shards are scanned side by side, and a source scope
    skips the shards that cannot hold it.
    """
    _seed_exact_probe_messages(warehouse)
    names = {shard.index_name for shard in _exact_trgm_shards()}
    slack = {name for name in names if "_slack" in name}
    gmail = {name for name in names if "_gmail" in name}
    assert slack and gmail and names - slack - gmail
    # Enough rows that reading a whole adapter or tier through a btree index is
    # not the cheaper plan, as it is for the handful seeded above.
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, priority, actor, title, snippet, context)
        SELECT a.adapter, a.adapter || '-filler-' || g, a.source, 'filler', timestamptz '2020-01-01',
               'filler', 'filler row ' || g,
               (ARRAY['direct', 'noise', 'background'])[1 + g % 3]::@timeline_priority,
               'x', 't', 's', 'c'
        FROM generate_series(1, 6000) AS g,
             (VALUES ('slack_message', 'slack'), ('gmail_email', 'gmail'), ('drive_file', 'google_drive'))
                 AS a(adapter, source)
        """
    )
    warehouse._command("VACUUM ANALYZE @timeline_events")

    def used(extra: str = "", needle: str = "qzvxk-no-match") -> set[str]:
        plan = _exact_probe_plan(
            warehouse, f"SELECT count(*) FROM @search_text_exact(%s, 10{extra})", (needle,)
        )
        assert '_trgm_' in plan, plan
        # The shard already holds only its adapter, so reading that adapter
        # through the primary key as well would add a scan and drop no row.
        assert "BitmapAnd" not in plan and "_pkey" not in plan, plan
        return {name for name in names if name in plan}

    assert used() == names
    assert used(", sources => ARRAY['slack']") == slack
    assert used(", sources => ARRAY['gmail']") == gmail
    assert used(", sources => ARRAY['google_drive']") == names - slack - gmail
    assert used(", sources => ARRAY['gmail', 'imessage']") == names - slack
    # A word in every row, where the whole index does get combined with the
    # primary key (production's planner, 2026-12-23).
    assert used(needle="filler row") == names
    # A tier scope keeps its own small partial index.
    assert used(", priorities => ARRAY['self']") == set()


def test_rows_just_written_do_not_send_the_exact_probe_to_the_whole_index(
    warehouse: PostgresWarehouse,
) -> None:
    """A GIN index keeps new rows in a pending list, and the planner charges for it.

    Under the probe's operator cost every waiting page adds about 51 to a scan's
    cost, and nothing else sets a shard far apart from the whole index. So a
    shard with a longer list than the whole index lost its branch to it, and one
    search read the whole index up to six times (found 2026-12-24).
    """
    _seed_exact_probe_messages(warehouse)
    warehouse._command("VACUUM ANALYZE @timeline_events")
    # About 2 MB for each shard's list, under the 4 MB at which a write empties it.
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, actor, title, snippet, context)
        SELECT a.adapter, a.adapter || '-new-' || g, a.source, 'filler', timestamptz '2020-01-01',
               'filler', (SELECT string_agg(md5(g || '-' || i), ' ') FROM generate_series(1, 12) AS i),
               'x', 't', 's', 'c'
        FROM (VALUES ('slack_message', 'slack', 1200), ('gmail_email', 'gmail', 800),
                     ('drive_file', 'google_drive', 400)) AS a(adapter, source, n),
             generate_series(1, a.n) AS g
        """
    )
    warehouse._query(
        "SELECT gin_clean_pending_list(to_regclass('timeline.timeline_events_search_text_trgm_idx'))"
    )
    plan = _exact_probe_plan(
        warehouse, "SELECT count(*) FROM @search_text_exact(%s, 10)", ("qzvxk-no-match",)
    )
    assert "timeline_events_search_text_trgm_idx" not in plan, plan
    assert all(shard.index_name in plan for shard in _exact_trgm_shards()), plan


def test_search_text_exact_reads_the_whole_index_until_every_shard_is_valid(
    warehouse: PostgresWarehouse,
) -> None:
    """The shards are CONCURRENTLY builds a deploy may not have finished.

    A scan of the shards that do exist would drop the rest of the corpus
    without a word, so one missing or invalid shard keeps the whole index.
    """
    _seed_exact_probe_messages(warehouse)
    needle = ("112-4417092-3305861",)
    call = "SELECT ref FROM @search_text_exact(%s, 10)"
    expected = warehouse._query(call, needle)
    assert len(expected) == 4
    broken = next(s.index_name for s in _exact_trgm_shards() if "_slack" in s.index_name)
    warehouse._command(
        "UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass(%s)",
        (f"{warehouse.physical_schema_name('timeline')}.{broken}",),
    )
    try:
        plan = _exact_probe_plan(warehouse, call, ("qzvxk-no-match",))
        assert "timeline_events_search_text_trgm_idx" in plan, plan
        assert not any(shard.index_name in plan for shard in _exact_trgm_shards()), plan
        assert warehouse._query(call, needle) == expected
    finally:
        warehouse._command(
            "UPDATE pg_index SET indisvalid = true WHERE indexrelid = to_regclass(%s)",
            (f"{warehouse.physical_schema_name('timeline')}.{broken}",),
        )


def test_search_text_exact_reads_the_recent_rows_by_bitmap_not_one_at_a_time(
    warehouse: PostgresWarehouse,
) -> None:
    """Contract C6: PostgreSQL reads ahead for a bitmap heap scan, never for an index walk.

    The newest 5,000 rows of a scope were one chain of up to ~1,800 random
    reads: 0.8-1.6 s cold on production 2026-12-23, before the probe began.
    """
    _seed_exact_probe_messages(warehouse)
    for extra in ("", ", sources => ARRAY['slack']", ", priorities => ARRAY['cc']"):
        notices = _capture_nested_plans(warehouse)
        try:
            notices.clear()
            warehouse._query(f"SELECT count(*) FROM @search_text_exact(%s, 10{extra})", ("qzvxk-no-match",))
            recent = [n for n in notices if "SELECT array_agg(w.ctid) FROM (" in n]
        finally:
            _release_nested_plans(warehouse)
        assert recent, (extra, notices)
        assert all("Bitmap Heap Scan" in n and "_trgm_" not in n for n in recent), (extra, recent)


def test_search_text_exact_recent_rows_survive_a_crowd_at_the_cutoff_time(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Many rows at one timestamp (a batch import) straddle the recent-rows cutoff.

    The cutoff row's own timestamp is left out when the slice is full, so a
    crowd there is neither half read nor read whole, and the answer is still
    the newest matches.
    """
    import personal_data_warehouse.postgres as postgres_module

    monkeypatch.setattr(postgres_module, "SEARCH_TEXT_EXACT_RECENT_ROWS", 10)
    _seed_exact_probe_messages(warehouse)
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, priority, actor, title, snippet, context)
        SELECT 'photo', 'crowd-' || g, 'apple_photos', 'photo',
               CASE WHEN g <= 3 THEN timestamptz '2026-06-02' + make_interval(secs => g)
                    ELSE timestamptz '2026-06-01' END,
               'photos', 'crowd-needle-88 row ' || g, 'self', 'me', 't', 's', 'c'
        FROM generate_series(1, 200) AS g
        """
    )
    warehouse._command("DELETE FROM @search_schema_state")
    warehouse._ensure_search_views_if_possible()
    for extra in ("", ", sources => ARRAY['photo']", ", priorities => ARRAY['self']"):
        top = warehouse._query(f"SELECT ref FROM @search_text_exact(%s, 3{extra})", ("crowd-needle-88",))
        assert top == [("photo:crowd-3",), ("photo:crowd-2",), ("photo:crowd-1",)], extra
        assert warehouse._query(
            f"SELECT count(*), count(DISTINCT ref) FROM @search_text_exact(%s, 50{extra})", ("crowd-needle-88",)
        ) == [(50, 50)], extra


def test_search_text_exact_restores_the_probe_planner_settings(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The probe and Stage 3 planner hints must not outlive the call, on any return path."""
    import personal_data_warehouse.postgres as postgres_module

    _seed_exact_probe_messages(warehouse)
    settings = (
        "enable_indexscan",
        "enable_seqscan",
        "enable_bitmapscan",
        "cpu_operator_cost",
        "parallel_tuple_cost",
        "parallel_setup_cost",
        "min_parallel_table_scan_size",
    )

    def current() -> list[tuple[str, ...]]:
        return warehouse._query(
            "SELECT " + ", ".join(f"current_setting('{name}')" for name in settings)
        )

    for recent_rows, probe_cap in ((SEARCH_TEXT_EXACT_RECENT_ROWS, SEARCH_TEXT_EXACT_PROBE_CAP), (1, 2)):
        monkeypatch.setattr(postgres_module, "SEARCH_TEXT_EXACT_RECENT_ROWS", recent_rows)
        monkeypatch.setattr(postgres_module, "SEARCH_TEXT_EXACT_PROBE_CAP", probe_cap)
        warehouse._command("DELETE FROM @search_schema_state")
        warehouse._ensure_search_views_if_possible()
        before = current()
        warehouse._command("BEGIN")
        try:
            for sql_call, needle in (
                ("SELECT count(*) FROM @search_text_exact(%s, 10)", "112-4417092-3305861"),
                ("SELECT count(*) FROM @search_text_exact(%s, 10, sources => ARRAY['slack'])", "112-4417092-3305861"),
                ("SELECT count(*) FROM @search_text_exact(%s, 10, priorities => ARRAY['cc'])", "112-4417092-3305861"),
                ("SELECT count(*) FROM @search_text_exact(%s, 10)", "qzvxk-no-match"),
            ):
                warehouse._query(sql_call, (needle,))
                assert current() == before, (recent_rows, probe_cap, sql_call, needle)
        finally:
            warehouse._command("ROLLBACK")


def test_the_attention_pool_repeats_the_index_predicate_as_a_literal() -> None:
    """The scan's WHERE must literally imply the partial index's predicate.

    A partial index is only usable when the planner can PROVE the query implies
    its predicate, and `priorities` is a runtime array parameter it can prove
    nothing about. Without the literal tier predicate beside it the planner
    falls back to the global index -- and vchord-bm25 then RAISES, because
    to_bm25query() pins an index by name and the plan used another one. So this
    is not an optimization that degrades quietly; getting it wrong takes broad
    priority search down.
    """
    import personal_data_warehouse.postgres as postgres_module

    pool = _search_text_pool_partitions_sql()
    literal = f"t.priority IN ({postgres_module.SEARCH_TEXT_ATTENTION_PRIORITIES_SQL})"
    shards = postgres_module.SEARCH_TEXT_POOL_SHARDS
    assert pool.count(literal) == shards + 1, (
        "every attention partition and shard must carry the index predicate as a "
        f"literal; found {pool.count(literal)}"
    )
    # A shard's hash predicate is load-bearing the same way: without it the
    # planner cannot prove the shard index covers the scan.
    for shard in range(shards):
        assert pool.count(
            f"{literal} AND {postgres_module.search_text_pool_shard_sql('t.event_id', shard)}"
        ) == 1
    # And the index it names must be partial on exactly that predicate.
    for name in (
        *postgres_module.SEARCH_TEXT_ATTENTION_SHARD_INDEXES,
        "timeline_events_search_text_bm25_attention_lowvol_idx",
    ):
        spec = next(ix for ix in postgres_module.POSTGRES_INDEXES if ix.name == name)
        assert (
            f"priority IN ({postgres_module.SEARCH_TEXT_ATTENTION_PRIORITIES_SQL})" in spec.sql
        )


def test_the_agent_work_scope_is_served_from_the_agent_work_indexes() -> None:
    """`self,background` (prior agent work) must scan the PARTIAL agent-work pair.

    Contract C6. That scope is ~3.7% of the timeline, so a 5,000-row pool from
    the global index cost ~53,000 one-at-a-time heap visits: 14.1 s cold on
    production 2026-11-26 (13.5 s read wait) on an otherwise idle host. The
    pool chooses the pair only for a SUBSET of its tiers (anything else would
    come back silently empty), only after the attention pair has had its turn,
    and only once both indexes are valid (a CONCURRENTLY build a deploy has not
    finished must not take this scope's searches down).
    """
    import personal_data_warehouse.postgres as postgres_module

    assert postgres_module.SEARCH_TEXT_AGENT_WORK_PRIORITIES == ("self", "background")
    sql = _search_text_function_sql()
    pool_fn = sql[sql.index("CREATE OR REPLACE FUNCTION @search_text_pool(") :]
    pool_fn = pool_fn[: pool_fn.index("$pool$;")]
    attention_at = pool_fn.index("IF attention AND")
    agent_at = pool_fn.index(
        "priorities <@ ARRAY[" + postgres_module.SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL + "]"
    )
    global_sharded_at = pool_fn.index("Global sharded pool:")
    general_at = pool_fn.index("ELSE\n")
    assert attention_at < agent_at < global_sharded_at < general_at
    agent_branch = pool_fn[agent_at:global_sharded_at]
    attention_branch = pool_fn[attention_at:agent_at]
    assert "priorities IS NOT NULL" in attention_branch
    for branch, names in (
        (
            attention_branch,
            (
                *postgres_module.SEARCH_TEXT_ATTENTION_SHARD_INDEXES,
                "timeline_events_search_text_bm25_attention_lowvol_idx",
            ),
        ),
        (
            agent_branch,
            (
                *postgres_module.SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES,
                "timeline_events_search_text_bm25_agent_work_lowvol_idx",
            ),
        ),
    ):
        for name in names:
            assert f"to_regclass('{name}')" in branch, (
                f"the scoped pool must check {name} is built before naming it"
            )
        assert "indisvalid" in branch and "indisready" in branch
        assert f") = {len(names)} THEN" in branch
    agent_parts = {
        int(part)
        for part in re.findall(r"@search_text_pool_partition\(\$1, (\d+),", agent_branch)
    }
    assert agent_parts == {
        *postgres_module.SEARCH_TEXT_POOL_PART_AGENT_WORK_HIGH_VOLUME_SHARDS,
        postgres_module.SEARCH_TEXT_POOL_PART_AGENT_WORK_LOW_VOLUME,
    }
    partitions = _search_text_pool_partitions_sql()
    literal = f"t.priority IN ({postgres_module.SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL})"
    assert partitions.count(literal) == postgres_module.SEARCH_TEXT_POOL_SHARDS + 1, (
        "every agent-work partition and shard must carry the index predicate as a literal"
    )
    for name in postgres_module.SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES:
        assert f"to_bm25query(%1$L, '{name}')" in partitions
    assert (
        "to_bm25query(%1$L, 'timeline_events_search_text_bm25_agent_work_lowvol_idx')"
        in partitions
    )


def test_a_non_subset_priority_call_keeps_the_general_indexes() -> None:
    """`noise`, `cc`, `background` and an unscoped call must NOT read the attention index.

    The attention index contains only `self` and `direct`, so serving any other
    tier from it silently returns nothing -- the worst failure this search layer
    has: an empty result that reads as "no matches". The general pool has to
    stay the default and the attention pool has to be the guarded exception.
    """
    import personal_data_warehouse.postgres as postgres_module

    sql = _search_text_function_sql()
    # The attention pool sits under a guard, passed to search_text_pool as
    # its `attention` flag; the general pool is that function's ELSE.
    guard = "priorities <@ ARRAY[" + postgres_module.SEARCH_TEXT_ATTENTION_PRIORITIES_SQL + "]"
    window = _search_text_pool_window_sql()
    assert "priorities IS NOT NULL" in window and guard in window
    pool_fn = sql[sql.index("CREATE OR REPLACE FUNCTION @search_text_pool(") :]
    pool_fn = pool_fn[: pool_fn.index("$pool$;")]
    general = pool_fn[pool_fn.index("ELSE") :]
    general_parts = {
        int(part) for part in re.findall(r"@search_text_pool_partition\(\$1, (\d+),", general)
    }
    assert general_parts == {
        postgres_module.SEARCH_TEXT_POOL_PART_HIGH_VOLUME,
        postgres_module.SEARCH_TEXT_POOL_PART_LOW_VOLUME,
    }
    partitions = _search_text_pool_partitions_sql()
    for part in general_parts:
        branch = partitions[partitions.index(f"WHEN {part} THEN") :]
        branch = branch[: branch.index("$part$", branch.index("$part$") + 1)]
        assert "attention" not in branch, (
            "the fallback pool must not name an attention index: it cannot answer "
            "a call for noise/cc/background at all"
        )
    general_sql = "".join(
        partitions[partitions.index(f"WHEN {part} THEN") :][:4000] for part in general_parts
    )
    assert "to_bm25query(%1$L, 'timeline_events_search_text_bm25_idx')" in general_sql
    assert "to_bm25query(%1$L, 'timeline_events_search_text_bm25_lowvol_idx')" in general_sql


def test_search_schema_signature_covers_the_attention_tiers() -> None:
    # The attention tier list is baked into the generated pool SQL and into the
    # index predicates. If it moves without the signature moving, the rebuild
    # guard skips the recompile and the function keeps naming an index whose
    # predicate no longer matches its WHERE -- which is a RAISE, not a slowdown.
    import personal_data_warehouse.postgres as postgres_module

    class _Stub:
        _SEARCHABLE_TEXT_TABLES = ("timeline_events",)
        _SEARCH_PRIORITY_TOKENS = postgres_module.PostgresWarehouse._SEARCH_PRIORITY_TOKENS
        _search_schema_signature = postgres_module.PostgresWarehouse._search_schema_signature
        _ensure_search_text_function = postgres_module.PostgresWarehouse._ensure_search_text_function

        def pgvector_available(self) -> bool:
            return True

        def _relation_exists(self, table: str) -> bool:
            return True

    stub = _Stub()
    before = stub._search_schema_signature()
    original = postgres_module.SEARCH_TEXT_ATTENTION_PRIORITIES_SQL
    postgres_module.SEARCH_TEXT_ATTENTION_PRIORITIES_SQL = "'self'"
    try:
        after = stub._search_schema_signature()
    finally:
        postgres_module.SEARCH_TEXT_ATTENTION_PRIORITIES_SQL = original
    assert before and before != after, (
        "changing the attention tier list must change the search schema signature"
    )


def test_search_text_attention_scoped_results_match_the_general_path(
    warehouse: PostgresWarehouse,
) -> None:
    """Correctness before speed: the fast index must return the same rows.

    Against a real timeline, a call scoped to `self` / `direct` / both --
    served by the attention partitions -- must return exactly what the general
    pool returns filtered to the same tiers, and a call that mixes an attention
    tier with a non-attention one must fall back and still be right.
    """
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(
                conversation_id="C1", conversation_type="private_channel", sync_version=1
            )
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="900.1",
                message_datetime=message_datetime,
                text="xylocarp rollout schedule",
            )
        ]
    )
    warehouse.insert_messages(
        [
            _message_row(
                message_id="m-xylo",
                subject="xylocarp kickoff",
                labels=["INBOX"],
                sync_version=1,
            )
        ]
    )
    warehouse.insert_contact_cards(
        [_contact_card_row(card_id="card-xylo", display_name="Xylocarp Person", sync_version=1)]
    )
    _sync_timeline(warehouse)

    general = {
        (row[0], row[1])
        for row in warehouse._query(
            "SELECT ref, priority FROM @search_text('xylocarp', 50) WHERE score < 0"
        )
    }
    assert general, "expected ranked hits before any tier filter"

    def scoped(tiers: list[str]) -> set[tuple[str, str]]:
        return {
            (row[0], row[1])
            for row in warehouse._query(
                "SELECT ref, priority FROM @search_text('xylocarp', 50, NULL, NULL, %s::text[]) "
                "WHERE score < 0",
                (tiers,),
            )
        }

    attention_tiers = ["self", "direct"]
    for tiers in (["self"], ["direct"], attention_tiers):
        want = {hit for hit in general if hit[1] in tiers}
        assert scoped(tiers) == want, (
            f"the attention-index path disagrees with the general path for {tiers}"
        )

    # A tier the attention index does not contain must fall back, not vanish.
    mixed = ["self", "noise"]
    assert scoped(mixed) == {hit for hit in general if hit[1] in mixed}
    assert scoped(["noise"]) == {hit for hit in general if hit[1] == "noise"}

    # The test is only meaningful if the seeded corpus actually reaches the
    # attention path with rows in it.
    assert any(hit[1] in attention_tiers for hit in general), (
        "seed a self/direct event or this test proves nothing about the "
        "attention partitions"
    )

    # Scores come from a DIFFERENT corpus here (the attention index has its own
    # term statistics), so they are not comparable to the general path's
    # numbers -- but they must still be real operator scores, and within one
    # source the output must still be in score order, which is what proves the
    # pool ordinal still tracks the score on this path.
    ranked = warehouse._query(
        "SELECT source, score FROM @search_text('xylocarp', 50, NULL, NULL, %s::text[]) "
        "WHERE score < 0",
        (attention_tiers,),
    )
    assert ranked, "expected attention-scoped hits to score"
    for source in {row[0] for row in ranked}:
        scores = [row[1] for row in ranked if row[0] == source]
        assert scores == sorted(scores), (
            f"{source} attention hits came back out of score order: {scores}"
        )


def test_search_functions_drop_their_previous_signature() -> None:
    # CREATE OR REPLACE with a new parameter OVERLOADS rather than replaces.
    # Leaving the four-argument form in place makes every existing positional
    # call ambiguous and lets a caller that omits `priorities` keep reaching an
    # implementation that cannot filter.
    sql = _search_text_function_sql()
    assert "DROP FUNCTION IF EXISTS @search_text(text, integer, text[], timestamptz);" in sql
    assert "DROP FUNCTION IF EXISTS @search_text_exact(text, integer, text[], timestamptz);" in sql
    assert (
        "DROP FUNCTION IF EXISTS @search_hybrid(text, text, text, integer, text[], timestamptz, text);"
        in sql
    )


def test_search_text_filters_hits_to_the_requested_priority(warehouse: PostgresWarehouse) -> None:
    # End-to-end against a real timeline: the tier filter must actually restrict
    # the result set (both ranked and literal search), an unknown tier must
    # RAISE, and an unfiltered call must be unchanged.
    if not _pg_textsearch_usable(warehouse):
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _ensure_all_table_groups(warehouse)
    warehouse._set_search_path()

    message_datetime = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts="700.1",
                message_datetime=message_datetime,
                text="zanzibar rollout schedule",
            )
        ]
    )
    warehouse.insert_contact_cards(
        [_contact_card_row(card_id="card-zan", display_name="Zanzibar Person", sync_version=1)]
    )
    _sync_timeline(warehouse)

    unfiltered = {
        (row[0], row[1])
        for row in warehouse._query(
            "SELECT ref, priority FROM @search_text('zanzibar', 20) WHERE score < 0"
        )
    }
    assert unfiltered, "expected ranked hits before filtering"
    assert all(priority for _, priority in unfiltered), (
        "every hit must report the tier it came from"
    )
    tiers = {priority for _, priority in unfiltered}

    for tier in sorted(tiers):
        rows = warehouse._query(
            "SELECT ref, priority FROM @search_text('zanzibar', 20, NULL, NULL, %s::text[]) WHERE score < 0",
            ([tier],),
        )
        assert rows, f"expected at least one hit in tier {tier}"
        assert {priority for _, priority in rows} == {tier}
        assert {ref for ref, _ in rows} == {ref for ref, priority in unfiltered if priority == tier}

    # Every tier at once is the same answer as no filter at all.
    all_tiers = warehouse._query(
        "SELECT ref FROM @search_text('zanzibar', 20, NULL, NULL, %s::text[]) WHERE score < 0",
        (sorted(tiers),),
    )
    assert {row[0] for row in all_tiers} == {ref for ref, _ in unfiltered}

    # An EMPTY array means every tier, not "match nothing".
    empty_filter = warehouse._query(
        "SELECT ref FROM @search_text('zanzibar', 20, NULL, NULL, %s::text[]) WHERE score < 0",
        ([],),
    )
    assert {row[0] for row in empty_filter} == {ref for ref, _ in unfiltered}

    # Literal search filters on the same vocabulary.
    exact_tier = sorted(tiers)[0]
    exact_rows = warehouse._query(
        "SELECT priority FROM @search_text_exact('zanzibar', 20, NULL, NULL, %s::text[])",
        ([exact_tier],),
    )
    assert exact_rows and {row[0] for row in exact_rows} == {exact_tier}

    for function in ("@search_text", "@search_text_exact"):
        with pytest.raises(psycopg2.errors.RaiseException) as excinfo:
            warehouse._query(
                f"SELECT ref FROM {function}('zanzibar', 20, NULL, NULL, %s::text[])",
                (["urgent"],),
            )
        assert "unknown priority" in str(excinfo.value)
        warehouse._connection.rollback()


# --- marts_ops.slack_conversation_health --------------------------------------


def _poll_every_health_conversation(warehouse: PostgresWarehouse) -> None:
    """Stamp every seeded conversation as polled a minute ago (poll age is judged)."""
    now = datetime.now(tz=UTC)
    for account, team_id, conversation_id in warehouse._query(
        "SELECT account, team_id, conversation_id FROM @slack_conversations"
    ):
        warehouse.insert_slack_sync_state(
            account=account, team_id=team_id, object_type="conversation", object_id=conversation_id,
            cursor_ts="1770000000.000001", last_sync_type="partial", status="ok", error="",
            updated_at=now - timedelta(minutes=1), sync_version=1,
        )
        warehouse.touch_slack_read_state_sync_state(
            account=account, team_id=team_id, conversation_ids=[conversation_id],
            updated_at=now - timedelta(minutes=1), sync_version=1,
        )


def _health_conversation_row(
    conversation_id: str,
    conversation_type: str,
    *,
    synced_at: datetime,
) -> dict:
    return {
        "account": "zrl",
        "team_id": "T1",
        "conversation_id": conversation_id,
        "conversation_type": conversation_type,
        "name": conversation_id.lower(),
        "is_channel": 1 if conversation_type.endswith("channel") else 0,
        "is_group": 0,
        "is_im": 1 if conversation_type == "im" else 0,
        "is_mpim": 1 if conversation_type == "mpim" else 0,
        "is_private": 0,
        "is_archived": 0,
        "is_member": 1,
        "creator": "U1",
        "created_at": datetime(2026, 1, 1, tzinfo=UTC),
        "topic": "",
        "purpose": "",
        "num_members": 3,
        "raw_json": "{}",
        "synced_at": synced_at,
        "sync_version": 1,
    }


def test_slack_conversation_health_catches_a_discovery_walk_that_never_advances(
    warehouse: PostgresWarehouse,
) -> None:
    """The exact production failure: page-1-only conversation discovery.

    ``conversations.list`` was re-read from page 1 on every metadata run and
    stopped after one page, so only the first 200 conversations of a type were
    ever re-stamped. 172 group DMs and 1,948 public channels created after the
    last full walk were never discovered at all, and because the freshness pass
    reads *cached* conversation rows they were never polled for messages either.

    marts_ops.pipeline_health could not see it: it aggregates Slack as one
    pipeline, and ~19k public-channel messages a day kept it green. The signal
    that works is per type and is about the *sync attempt*, not the messages —
    mpim legitimately has zero-message days, but a conversation whose metadata
    has not been re-stamped in three months is always a broken walk.
    """
    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    fresh = now - timedelta(minutes=30)
    ancient = now - timedelta(days=98)

    warehouse.insert_slack_conversations(
        [
            # A healthy type: the whole list was walked recently.
            _health_conversation_row("D1", "im", synced_at=fresh),
            _health_conversation_row("D2", "im", synced_at=fresh),
            # mpim: only page 1 got re-stamped; the tail is frozen in May.
            _health_conversation_row("C_PAGE1", "mpim", synced_at=fresh),
            _health_conversation_row("C_TAIL_A", "mpim", synced_at=ancient),
            _health_conversation_row("C_TAIL_B", "mpim", synced_at=ancient),
        ]
    )
    # Polling is not this test's subject; every conversation was just polled.
    _poll_every_health_conversation(warehouse)

    rows = {
        row[0]: row[1:]
        for row in warehouse._query(
            """
            SELECT conversation_type, conversation_count, status,
                   oldest_conversation_synced_at, newest_conversation_synced_at
            FROM @marts_ops_slack_conversation_health
            WHERE account = 'zrl'
            ORDER BY conversation_type
            """
        )
    }

    assert rows["im"][1] == "ok"
    assert rows["mpim"][0] == 3
    assert rows["mpim"][1] == "stale", "a three-month-old discovery walk must not read as ok"
    # The newest stamp alone looks perfectly healthy — that is why the view
    # judges the OLDEST one. Reporting max(synced_at) is what let page-1-only
    # discovery hide behind a fresh-looking timestamp for three months.
    assert rows["mpim"][3] >= fresh - timedelta(minutes=1)


def test_slack_conversation_health_catches_public_channels_discovered_but_never_re_read(
    warehouse: PostgresWarehouse,
) -> None:
    """The second, longer-lived Slack outage: discovered and then frozen.

    A public channel Zach is not in is backfilled once, marked ``full``, and
    from then on no stage asks it for anything — the change feed only reports
    conversations he participates in and coverage only offers channels whose
    history is incomplete. Measured 2026-08-27, 11,488 of them had not been
    polled in a fortnight, and PDW held 40% of that month's public-channel
    messages against Slack's own admin analytics, while this very view read
    99.2% refreshed and ``ok`` — because it judged discovery only. Listing a
    channel you never read again is not coverage.
    """
    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    fresh = now - timedelta(minutes=30)

    warehouse.insert_slack_conversations(
        [
            _health_conversation_row("C_POLLED", "public_channel", synced_at=fresh),
            _health_conversation_row("C_FROZEN_A", "public_channel", synced_at=fresh),
            _health_conversation_row("C_FROZEN_B", "public_channel", synced_at=fresh),
            # A DM nobody polled is judged too: polling is the only way a
            # message in it is found.
            _health_conversation_row("D_QUIET", "im", synced_at=fresh),
        ]
    )
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type="conversation",
        object_id="C_POLLED",
        cursor_ts="1770000000.000001",
        last_sync_type="full",
        status="ok",
        error="",
        updated_at=fresh,
        sync_version=1,
    )
    for frozen in ("C_FROZEN_A", "C_FROZEN_B"):
        warehouse.insert_slack_sync_state(
            account="zrl",
            team_id="T1",
            object_type="conversation",
            object_id=frozen,
            cursor_ts="1770000000.000001",
            last_sync_type="full",
            status="ok",
            error="",
            updated_at=now - timedelta(days=60),
            sync_version=1,
        )

    rows = {
        row[0]: row[1:]
        for row in warehouse._query(
            """
            SELECT conversation_type, refreshed_fraction, history_polled_count,
                   history_polled_fraction, history_status, status,
                   expected_history_cycle_seconds
            FROM @marts_ops_slack_conversation_health
            WHERE account = 'zrl'
            """
        )
    }

    public = rows["public_channel"]
    assert public[0] == 1  # discovery is perfect, which is exactly the trap
    assert public[1] == 1
    assert public[2] < 0.75
    assert public[3] == "stale"
    assert public[4] == "stale", "a frozen public channel must not hide behind healthy discovery"
    assert public[5] == 345600

    dm = rows["im"]
    # Never polled: since the change feed was removed, that is evidence.
    assert dm[5] == 86400
    assert dm[3] == "stale"


def _landed_slack_messages(warehouse: PostgresWarehouse, *, now: datetime, written: dict[str, list[int]]) -> None:
    """Seed DM/channel messages written N minutes ago and land them on the timeline now.

    ``written`` maps a conversation id to the ages, in minutes, of its
    messages. The timeline sync stamps ``first_seen_at`` with now(), so each
    message's landing latency is exactly its age -- which is what the view
    measures, and why the seed uses real ages rather than fixed dates.
    """
    rows = []
    for conversation_id, ages in written.items():
        for index, age in enumerate(ages):
            written_at = now - timedelta(minutes=age)
            rows.append(
                _slack_message_row(
                    conversation_id=conversation_id,
                    message_ts=f"{written_at.timestamp():.6f}",
                    message_datetime=written_at,
                    user_id=f"U{index}",
                    text=f"{conversation_id} message {index}",
                )
            )
    warehouse.insert_slack_messages(rows)
    # The engine runs every adapter and fails the run if any source table is
    # missing, so the whole warehouse must exist before it lands the rows.
    _ensure_all_table_groups(warehouse)
    _sync_timeline(warehouse)


def test_slack_conversation_health_judges_dm_landing_latency(
    warehouse: PostgresWarehouse,
) -> None:
    """The third Slack outage shape: everything polled, everything listed, DMs late.

    Measured 2026-08-28 in production while this view read ``ok`` on every
    type: 1:1 DMs landed p50 3.5 min / p95 62 min, group DMs p50 46 min, and a
    DM written at 18:13 arrived at 19:15 with the rest of its conversation in
    one batch. Discovery and history polling are about whether we ASK; this is
    about how long the answer takes, and it needs its own column because the
    other two cannot see it.

    The stamp is timeline.events.first_seen_at. base_slack.messages.synced_at
    is re-stamped by every re-fetch of the freshness window, so that same
    18:13 message read synced_at 19:15:16 -- the re-read, not the arrival.
    """
    from personal_data_warehouse.postgres import (
        SLACK_DM_LANDING_LATE_P95_SECONDS,
        SLACK_DM_LANDING_P95_SECONDS,
    )

    assert SLACK_DM_LANDING_P95_SECONDS < SLACK_DM_LANDING_LATE_P95_SECONDS
    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    fresh = now - timedelta(minutes=30)
    warehouse.insert_slack_conversations(
        [
            _health_conversation_row("D_FAST", "im", synced_at=fresh),
            _health_conversation_row("G_SLOW", "mpim", synced_at=fresh),
            _health_conversation_row("P_QUIET", "private_channel", synced_at=fresh),
            _health_conversation_row("C_SWEPT", "public_channel", synced_at=fresh),
        ]
    )
    # Polling is not this test's subject; every conversation was just polled.
    _poll_every_health_conversation(warehouse)
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type="conversation",
        object_id="C_SWEPT",
        cursor_ts="1770000000.000001",
        last_sync_type="full",
        status="ok",
        error="",
        updated_at=fresh,
        sync_version=1,
    )
    _landed_slack_messages(
        warehouse,
        now=now,
        written={
            # A DM that landed within the ok bound: p95 of these is 4 minutes.
            "D_FAST": [1, 2, 4],
            # A group DM whose whole conversation arrived in one batch after
            # two hours -- the production shape -- reads stale.
            "G_SLOW": [121, 125, 130],
            # A public channel Zach is not in landed a day late, and that is
            # the sweep rotation working as designed, not a fault.
            "C_SWEPT": [60 * 25, 60 * 26],
        },
    )

    rows = {
        row[0]: row[1:]
        for row in warehouse._query(
            """
            SELECT conversation_type, landing_sample_24h, landing_p50_seconds, landing_p95_seconds,
                   expected_landing_p95_seconds, landing_status, refreshed_fraction, history_status, status
            FROM @marts_ops_slack_conversation_health
            WHERE account = 'zrl'
            """
        )
    }

    im = rows["im"]
    assert im[0] == 3
    assert 60 <= im[1] <= 60 * 3 and 60 * 3 <= im[2] <= 60 * 5, im
    assert im[3] == SLACK_DM_LANDING_P95_SECONDS
    assert im[4] == "ok" and im[7] == "ok"

    mpim = rows["mpim"]
    assert mpim[0] == 3
    assert mpim[2] > SLACK_DM_LANDING_LATE_P95_SECONDS
    assert mpim[4] == "stale"
    assert mpim[5] == 1 and mpim[6] == "ok", "discovery and polling read perfect -- that is the trap"
    assert mpim[7] == "stale", "a DM type that lands hours late is the row's status, not a footnote"

    private = rows["private_channel"]
    assert private[0] == 0 and private[1] is None and private[2] is None
    assert private[3] is None and private[4] == "ok" and private[7] == "ok", "channels are not judged on landing"

    public = rows["public_channel"]
    # A message written 25 hours ago is outside the window entirely; the one
    # at 26h likewise. The sample is empty and nothing is judged.
    assert public[0] == 0 and public[4] == "ok" and public[7] == "ok"


def test_slack_conversation_health_reads_late_dms_as_late_and_quiet_dms_as_unknown(
    warehouse: PostgresWarehouse,
) -> None:
    """Between ok and stale sits late; and a DM type with nothing written is unknown.

    mpim genuinely has zero-message days, so an empty 24h sample must not be a
    fault -- and must not fold into the row's status either.
    """
    from personal_data_warehouse.postgres import SLACK_DM_LANDING_P95_SECONDS

    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    fresh = now - timedelta(minutes=30)
    warehouse.insert_slack_conversations(
        [
            _health_conversation_row("D_LATE", "im", synced_at=fresh),
            _health_conversation_row("G_SILENT", "mpim", synced_at=fresh),
        ]
    )
    # Polling is not this test's subject; every conversation was just polled.
    _poll_every_health_conversation(warehouse)
    # Four fast messages and one forty-minute straggler: p50 is fine, p95 is
    # past the ok bound and short of the hour that means stale.
    _landed_slack_messages(warehouse, now=now, written={"D_LATE": [1, 2, 3, 4, 40]})

    rows = {
        row[0]: row[1:]
        for row in warehouse._query(
            """
            SELECT conversation_type, landing_sample_24h, landing_p50_seconds, landing_p95_seconds,
                   landing_status, status
            FROM @marts_ops_slack_conversation_health
            WHERE account = 'zrl'
            """
        )
    }

    im = rows["im"]
    assert im[0] == 5
    assert im[1] < SLACK_DM_LANDING_P95_SECONDS < im[2]
    assert im[3] == "late" and im[4] == "late"

    mpim = rows["mpim"]
    assert mpim[0] == 0 and mpim[1] is None and mpim[2] is None
    assert mpim[3] == "unknown"
    assert mpim[4] == "ok", "no messages in a day is not a landing fault"


def test_slack_conversation_message_low_water_is_the_oldest_top_level_message(
    warehouse: PostgresWarehouse,
) -> None:
    """The backfill floor coverage walks below: oldest stored ts, replies excluded.

    conversations.history never returns thread replies, so the floor mirrors
    the forward cursor's rule and ignores them -- a reply's ts is never older
    than its parent anyway, but a reply-only conversation (all parents
    deleted) must not produce a floor the history call cannot step below.
    """
    _provision_slack(warehouse)
    base = datetime(2026, 5, 19, 12, tzinfo=UTC)
    warehouse.insert_slack_conversations(
        [
            _slack_conversation_row(conversation_id="C_HELD", conversation_type="public_channel"),
            _slack_conversation_row(conversation_id="C_EMPTY", conversation_type="public_channel"),
        ]
    )
    warehouse.insert_slack_messages(
        [
            _slack_message_row(conversation_id="C_HELD", message_ts="300.000300", message_datetime=base),
            _slack_message_row(
                conversation_id="C_HELD",
                message_ts="100.000100",
                message_datetime=base - timedelta(days=2),
            ),
            # A reply older than every parent we hold must not become the floor.
            _slack_message_row(
                conversation_id="C_HELD",
                message_ts="50.000050",
                message_datetime=base - timedelta(days=3),
                is_thread_reply=1,
                thread_ts="40.000040",
            ),
        ]
    )

    floors = warehouse.load_slack_conversation_message_low_water(
        account="zrl", team_id="T1", conversation_ids=["C_HELD", "C_EMPTY", "C_HELD"]
    )

    assert floors == {"C_HELD": "100.000100"}
    assert warehouse.load_slack_conversation_message_low_water(account="zrl", team_id="T1", conversation_ids=[]) == {}


def test_slack_conversation_health_reports_the_discovery_cursor(
    warehouse: PostgresWarehouse,
) -> None:
    """A resumable walk's cursor is the evidence that discovery is advancing."""
    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    warehouse.insert_slack_conversations(
        [_health_conversation_row("C1", "mpim", synced_at=now - timedelta(minutes=5))]
    )
    # Polling is not this test's subject; every conversation was just polled.
    _poll_every_health_conversation(warehouse)
    warehouse.insert_slack_sync_state(
        account="zrl",
        team_id="T1",
        object_type="conversation_list",
        object_id="mpim",
        cursor_ts="page12",
        last_sync_type="conversation_refresh",
        status="ok",
        error="",
        updated_at=now - timedelta(minutes=5),
        sync_version=1,
    )

    rows = warehouse._query(
        """
        SELECT conversation_type, discovery_cursor, status
        FROM @marts_ops_slack_conversation_health
        WHERE account = 'zrl' AND conversation_type = 'mpim'
        """
    )
    assert rows == [("mpim", "page12", "ok")]


# --- marts_slack.huddles -------------------------------------------------------


def test_slack_huddles_view_extracts_participants_and_duration(
    warehouse: PostgresWarehouse,
) -> None:
    """Huddle *metadata* is capturable, and was already being stored.

    Slack has no API that lists huddles and none that exposes huddle audio or
    Slack-AI huddle notes, so it is easy to conclude huddles are entirely
    missing from the warehouse. They are not: a huddle posts a message with
    subtype 'huddle_thread' whose payload carries a `room` object with
    created_by, date_start, date_end and the full participant_history. 5,942 of
    them were already sitting in base_slack.messages.raw_json, unreadable
    without hand-parsing JSON.

    What genuinely is NOT in PDW is what was *said* in a huddle. Absence of a
    decision in the warehouse is therefore never evidence it was not made.
    """
    _provision_slack(warehouse)
    now = datetime(2026, 8, 20, 15, 0, tzinfo=UTC)
    payload = {
        "metadata": {"event_type": "slack_system.huddle.started"},
        "room": {
            "id": "R0EXAMPLE",
            "name": "sync on the ledger",
            "created_by": "UZACH",
            "date_start": 1787530888,
            "date_end": 1787537706,
            "has_ended": True,
            "call_family": "huddle",
            "huddle_link": "https://app.slack.com/huddle/E1/C1",
            "participant_history": ["UZACH", "UMAX", "UDEV"],
            "channels": ["C1"],
        },
    }
    warehouse.insert_slack_messages(
        [
            {
                "account": "zrl",
                "team_id": "T1",
                "conversation_id": "C1",
                "message_ts": "1787530888.000100",
                "message_datetime": now,
                "thread_ts": "1787530888.000100",
                "parent_message_ts": "",
                "user_id": "UZACH",
                "bot_id": "",
                "username": "",
                "type": "message",
                "subtype": "huddle_thread",
                "text": "A huddle started",
                "blocks_json": "[]",
                "attachments_json": "[]",
                "is_thread_parent": 1,
                "is_thread_reply": 0,
                "reply_count": 3,
                "reply_users_count": 3,
                "latest_reply_ts": "",
                "edited_ts": "",
                "client_msg_id": "",
                "is_deleted": 0,
                "raw_json": json.dumps(payload),
                "synced_at": now,
                "sync_version": 1,
            }
        ]
    )

    rows = warehouse._query(
        """
        SELECT huddle_id, huddle_name, created_by, participant_count,
               duration_seconds, participant_user_ids
        FROM @marts_slack_huddles
        WHERE account = 'zrl'
        """
    )
    assert len(rows) == 1
    huddle_id, name, created_by, participants, duration, user_ids = rows[0]
    assert huddle_id == "R0EXAMPLE"
    assert name == "sync on the ledger"
    assert created_by == "UZACH"
    assert participants == 3
    # date_start/date_end are epoch INTEGERS inside the JSON payload, not the
    # timestamps the rest of the warehouse uses; the view converts them so a
    # caller never has to know that.
    assert duration == 1787537706 - 1787530888
    assert sorted(user_ids) == ["UDEV", "UMAX", "UZACH"]


def test_slack_huddles_view_reports_an_unfinished_huddle_as_null_not_the_epoch(
    warehouse: PostgresWarehouse,
) -> None:
    """A live huddle has no end. It must read NULL, not 1970 and not a duration."""
    _provision_slack(warehouse)
    now = datetime(2026, 8, 20, 15, 0, tzinfo=UTC)
    payload = {
        "room": {
            "id": "R0LIVE",
            "name": "",
            "created_by": "UZACH",
            "date_start": 1787530888,
            "date_end": 0,
            "has_ended": False,
            "participant_history": ["UZACH"],
        }
    }
    warehouse.insert_slack_messages(
        [
            {
                "account": "zrl",
                "team_id": "T1",
                "conversation_id": "C1",
                "message_ts": "1787530999.000100",
                "message_datetime": now,
                "thread_ts": "",
                "parent_message_ts": "",
                "user_id": "UZACH",
                "bot_id": "",
                "username": "",
                "type": "message",
                "subtype": "huddle_thread",
                "text": "A huddle started",
                "blocks_json": "[]",
                "attachments_json": "[]",
                "is_thread_parent": 0,
                "is_thread_reply": 0,
                "reply_count": 0,
                "reply_users_count": 0,
                "latest_reply_ts": "",
                "edited_ts": "",
                "client_msg_id": "",
                "is_deleted": 0,
                "raw_json": json.dumps(payload),
                "synced_at": now,
                "sync_version": 1,
            }
        ]
    )

    rows = warehouse._query(
        """
        SELECT ended_at, duration_seconds, has_ended
        FROM @marts_slack_huddles
        WHERE account = 'zrl' AND huddle_id = 'R0LIVE'
        """
    )
    assert rows == [(None, None, 0)]


def test_slack_conversation_list_cursor_reset_survives_the_upsert(
    warehouse: PostgresWarehouse,
) -> None:
    """A finished walk must be able to say so through the real upsert.

    ops.slack_sync_state preserves a non-empty ``cursor_ts`` against an empty
    write, deliberately: a per-conversation error row records status/error with
    no cursor and must not wipe the message high-water mark from the last
    successful page. That rule also silently swallows "the walk finished, start
    over" if completion is expressed by blanking the cursor — the row keeps the
    last page's cursor and discovery stays pinned to the end of the list
    forever, never cycling back to re-stamp older conversations. Completion is
    therefore carried by `status`, which has no preserve rule.
    """
    _provision_slack(warehouse)
    now = datetime(2026, 8, 24, 3, 0, tzinfo=UTC)
    common = dict(
        account="zrl",
        team_id="T1",
        object_type="conversation_list",
        object_id="mpim",
        last_sync_type="conversation_refresh",
        error="",
        sync_version=1,
    )
    warehouse.insert_slack_sync_state(cursor_ts="page14", status="ok", updated_at=now, **common)
    warehouse.insert_slack_sync_state(
        cursor_ts="", status="complete", updated_at=now + timedelta(minutes=1), **common
    )

    rows = warehouse._query(
        """
        SELECT cursor_ts, status FROM @slack_sync_state
        WHERE object_type = 'conversation_list' AND object_id = 'mpim'
        """
    )
    cursor_ts, status = rows[0]
    # The cursor is preserved by design...
    assert cursor_ts == "page14"
    # ...so the status is the only thing that can mean "begin a new cycle".
    assert status == "complete"


def test_slack_conversation_health_ignores_archived_conversations(
    warehouse: PostgresWarehouse,
) -> None:
    """Archived conversations must not hold the freshness clock hostage.

    Discovery calls conversations.list with exclude_archived=true, so an
    archived conversation's synced_at is frozen at whatever it was when it was
    last active and can never be refreshed. Judging the oldest stamp over ALL
    rows therefore reports 'stale' forever after a perfectly healthy complete
    walk -- measured on production, three archived IMs stuck at 2026-07-06 held
    the im row at 48.9 days old seconds after its walk finished. A monitor that
    cannot ever go green is a monitor everyone learns to ignore.
    """
    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    warehouse.insert_slack_conversations(
        [
            _health_conversation_row("D_LIVE", "im", synced_at=now - timedelta(minutes=10)),
            {
                **_health_conversation_row("D_ARCHIVED", "im", synced_at=now - timedelta(days=120)),
                "is_archived": 1,
            },
        ]
    )
    # Polling is not this test's subject; every conversation was just polled.
    _poll_every_health_conversation(warehouse)

    rows = warehouse._query(
        """
        SELECT status, conversation_count, archived_count, oldest_conversation_synced_at
        FROM @marts_ops_slack_conversation_health
        WHERE account = 'zrl' AND conversation_type = 'im'
        """
    )
    status, total, archived, oldest = rows[0]
    assert status == "ok"
    # Both rows are still counted -- the archived one is simply not judged.
    assert (total, archived) == (2, 1)
    assert oldest >= now - timedelta(minutes=11)


def test_slack_conversation_health_judges_how_recently_unread_state_was_refreshed(
    warehouse: PostgresWarehouse,
) -> None:
    """A conversation the warehouse thinks is unread must have its read state re-read.

    `last_read` arrives only through conversations.info, a bounded number a run.
    Until 2026-10-03 the pass took the same most-active conversations every run
    and froze the rest -- one public channel 105 days behind Slack, 313 of 412
    recent conversations showing unread -- while every column here read `ok`.
    A conversation already read past its newest message is not judged: only a
    new message can make it unread, and that puts it back in the rotation.
    """
    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    newest = now - timedelta(hours=1)
    unread = f'{{"last_read":"{(newest - timedelta(days=1)).timestamp():.6f}"}}'
    read = f'{{"last_read":"{(newest + timedelta(seconds=1)).timestamp():.6f}"}}'
    rows = []
    for conversation_id, raw_json in (
        ("D_UNREAD_FRESH", unread),
        ("D_UNREAD_FROZEN", unread),
        ("D_READ_UNSTAMPED", read),
        ("G_UNREAD_FRESH", unread),
    ):
        row = _health_conversation_row(
            conversation_id, "mpim" if conversation_id.startswith("G") else "im", synced_at=now - timedelta(minutes=5)
        )
        row["raw_json"] = raw_json
        rows.append(row)
    warehouse.insert_slack_conversations(rows)
    warehouse.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id=row["conversation_id"],
                message_ts=f"{newest.timestamp():.6f}",
                message_datetime=newest,
            )
            for row in rows
        ]
    )
    _poll_every_health_conversation(warehouse)
    warehouse.touch_slack_read_state_sync_state(
        account="zrl", team_id="T1", conversation_ids=["D_UNREAD_FRESH", "G_UNREAD_FRESH"],
        updated_at=now - timedelta(minutes=20), sync_version=1,
    )
    warehouse.touch_slack_read_state_sync_state(
        account="zrl", team_id="T1", conversation_ids=["D_UNREAD_FROZEN"],
        updated_at=now - timedelta(days=30), sync_version=1,
    )

    rows_by_type = {
        row[0]: row[1:]
        for row in warehouse._query(
            """
            SELECT conversation_type, read_state_unread_count, read_state_refreshed_count,
                   read_state_refreshed_fraction, read_state_status, status
            FROM @marts_ops_slack_conversation_health WHERE account = 'zrl'
            """
        )
    }
    assert rows_by_type["im"][:2] == (2, 1)
    assert float(rows_by_type["im"][2]) == 0.5
    assert rows_by_type["im"][3] == "stale" and rows_by_type["im"][4] == "stale"
    assert rows_by_type["mpim"][:2] == (1, 1)
    assert rows_by_type["mpim"][3] == "ok"


def test_slack_conversation_health_tolerates_a_handful_of_unreachable_stragglers(
    warehouse: PostgresWarehouse,
) -> None:
    """Judge the share refreshed, not the single oldest row.

    Excluding archived rows is not enough. A conversation archived *upstream*
    after we last listed it keeps is_archived = 0 in the warehouse forever,
    because the only path that would correct the flag is the same walk that
    excludes it -- so a small tail of rows can never be re-stamped and the
    oldest-row rule reports 'stale' on a perfectly healthy pipeline. Measured
    right after the production walks completed: private_channel 114/115 and
    public_channel 13,165/13,272 refreshed, both flagged stale by the oldest row
    alone.

    The share is what discriminates: those are 99.1% and 99.2%, where the actual
    outage was 200 of 2,597 mpims -- 7.7%.
    """
    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    rows = [
        _health_conversation_row(f"C_FRESH_{i}", "private_channel", synced_at=now - timedelta(minutes=5))
        for i in range(99)
    ]
    rows.append(
        _health_conversation_row("C_STRAGGLER", "private_channel", synced_at=now - timedelta(days=120))
    )
    warehouse.insert_slack_conversations(rows)
    # Polling is not this test's subject; every conversation was just polled.
    _poll_every_health_conversation(warehouse)

    status, fraction = warehouse._query(
        """
        SELECT status, refreshed_fraction
        FROM @marts_ops_slack_conversation_health
        WHERE account = 'zrl' AND conversation_type = 'private_channel'
        """
    )[0]
    assert status == "ok"
    assert 0.98 <= float(fraction) <= 0.99


def test_slack_conversation_health_still_catches_the_page_one_outage_by_share(
    warehouse: PostgresWarehouse,
) -> None:
    """The real production shape: one page re-stamped, the rest frozen."""
    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    rows = [
        _health_conversation_row(f"C_PAGE1_{i}", "mpim", synced_at=now - timedelta(minutes=5))
        for i in range(8)
    ]
    rows += [
        _health_conversation_row(f"C_TAIL_{i}", "mpim", synced_at=now - timedelta(days=98))
        for i in range(92)
    ]
    warehouse.insert_slack_conversations(rows)

    status, fraction = warehouse._query(
        """
        SELECT status, refreshed_fraction
        FROM @marts_ops_slack_conversation_health
        WHERE account = 'zrl' AND conversation_type = 'mpim'
        """
    )[0]
    assert status == "stale"
    assert abs(float(fraction) - 0.08) < 0.001


def test_postgres_slack_account_state_refresh_is_debounced(warehouse: PostgresWarehouse) -> None:
    """Sixty-six refreshes an hour of a five-minute snapshot was the host's biggest cost.

    Measured 2026-08-28: every Slack stage ended by refreshing, 1,308 calls in
    20 hours at 26s each -- the largest statement on the box. A refresh that
    ran within SLACK_ACCOUNT_STATE_REFRESH_DEBOUNCE is skipped; the next one's
    overlap re-reads the window it would have covered.
    """
    from personal_data_warehouse.postgres import (
        SLACK_ACCOUNT_STATE_REFRESH_DEBOUNCE,
        SLACK_ACCOUNT_STATE_REFRESH_OVERLAP,
    )

    assert SLACK_ACCOUNT_STATE_REFRESH_OVERLAP > SLACK_ACCOUNT_STATE_REFRESH_DEBOUNCE
    now = datetime.now(tz=UTC)
    _seed_slack_inbox_scope(warehouse, now=now)
    _seed_slack_dm(warehouse, conversation_id="D1", now=now, synced_at=now - timedelta(hours=6))
    assert warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now - timedelta(hours=3)).mode == "full"
    assert warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now - timedelta(hours=2)).mode == "incremental"
    debounced = warehouse.refresh_slack_account_state_items(
        account="zrl", team_id="T1", synced_at=now - timedelta(hours=2) + timedelta(minutes=2)
    )
    assert debounced.mode == "debounced"
    _seed_slack_dm(warehouse, conversation_id="D2", now=now, synced_at=now)
    assert warehouse.refresh_slack_account_state_items(account="zrl", team_id="T1", synced_at=now).mode == "incremental"
    assert _inbox_rows(warehouse)["D2"][0] == 0


def test_slack_conversation_health_judges_every_type_on_how_recently_it_was_polled(
    warehouse: PostgresWarehouse,
) -> None:
    """Polling is the only way PDW learns a Slack message exists.

    Until 2026-10-01 DMs, group DMs and private channels were left unjudged on
    poll age because client.counts said what moved. That feed is gone
    (team_is_restricted, then removed), and on that day only 108 of 3,717 DMs
    and 114 of 2,889 group DMs had been polled in 24 hours while these rows read
    `ok`. Every type is now judged on the share polled within its cycle.
    """
    _provision_slack(warehouse)
    now = datetime.now(tz=UTC)
    warehouse.insert_slack_conversations(
        [
            _health_conversation_row("D_POLLED", "im", synced_at=now - timedelta(minutes=5)),
            _health_conversation_row("D_FORGOTTEN", "im", synced_at=now - timedelta(minutes=5)),
            _health_conversation_row("G_POLLED", "mpim", synced_at=now - timedelta(minutes=5)),
        ]
    )
    for conversation_id, polled in (
        ("D_POLLED", now - timedelta(hours=2)),
        ("D_FORGOTTEN", now - timedelta(days=3)),
        ("G_POLLED", now - timedelta(hours=5)),
    ):
        warehouse.insert_slack_sync_state(
            account="zrl", team_id="T1", object_type="conversation", object_id=conversation_id,
            cursor_ts="1770000000.000001", last_sync_type="partial", status="ok", error="",
            updated_at=polled, sync_version=1,
        )
    rows = {
        row[0]: row[1:]
        for row in warehouse._query(
            """
            SELECT conversation_type, history_polled_fraction, history_status, status,
                   expected_history_cycle_seconds
            FROM @marts_ops_slack_conversation_health WHERE account = 'zrl'
            """
        )
    }
    assert float(rows["im"][0]) == 0.5 and rows["im"][1] == "stale" and rows["im"][2] == "stale"
    assert rows["im"][3] == 86400
    assert rows["mpim"][1] == "ok" and rows["mpim"][2] == "ok"
    view = warehouse.sql_relation("marts_ops_slack_conversation_health")
    columns = [d[0] for d in warehouse._query_description(f"SELECT * FROM {view} LIMIT 0")] if hasattr(
        warehouse, "_query_description"
    ) else [r[0] for r in warehouse._query(
        "SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0", (view,)
    )]
    assert not [c for c in columns if c.startswith("change_feed")], columns


def test_ensure_upstream_mutation_tables_drops_their_obsolete_bm25_indexes(
    warehouse: PostgresWarehouse,
) -> None:
    """The mutation tables declare their own indexes inline and never reached
    _ensure_indexes, so the retired BM25 indexes on them were never dropped.
    On 2026-10-06 all three still existed in production, were maintained on
    every write, and one was corrupt: every autovacuum of
    ops.upstream_mutation_requests failed with "memtable ... has invalid
    magic". The drop is by name, so a btree stand-in proves it runs."""

    warehouse.ensure_upstream_mutation_tables()
    warehouse._command("CREATE INDEX upstream_mutation_requests_title_bm25_idx ON @upstream_mutation_requests (title)")
    warehouse._command("CREATE INDEX upstream_mutation_requests_reason_bm25_idx ON @upstream_mutation_requests (status)")
    warehouse._command("CREATE INDEX upstream_mutations_title_bm25_idx ON @upstream_mutations (title)")

    # The next process to start (a deploy) converges the schema.
    PostgresWarehouse(_postgres_url(), schema=warehouse._schema).ensure_upstream_mutation_tables()

    for name in (
        "upstream_mutation_requests_title_bm25_idx",
        "upstream_mutation_requests_reason_bm25_idx",
        "upstream_mutations_title_bm25_idx",
    ):
        assert not warehouse._index_exists(name), name


def test_ensure_indexes_updates_a_stale_pg_textsearch_extension(
    warehouse: PostgresWarehouse, monkeypatch
) -> None:
    """A new pg_textsearch binary does nothing for the catalog until
    ALTER EXTENSION ... UPDATE runs; the ensure path does it once the image
    ships a newer default_version than the database has installed."""

    commands: list[str] = []
    original_query = warehouse._query
    original_command = warehouse._command

    def fake_query(sql, params=None):
        if "pg_available_extensions" in sql:
            return [("1.3.0", "1.5.1")]
        return original_query(sql, params)

    def recording_command(sql, params=None):
        commands.append(sql)
        if "ALTER EXTENSION" in sql:
            return None
        return original_command(sql, params)

    monkeypatch.setattr(warehouse, "_query", fake_query)
    monkeypatch.setattr(warehouse, "_command", recording_command)

    warehouse.ensure_timeline_tables()

    assert "ALTER EXTENSION pg_textsearch UPDATE" in commands


def test_claude_identical_tool_blocks_survive_upsert(warehouse: PostgresWarehouse) -> None:
    from personal_data_warehouse.agent_runner import AgentRunResult, agent_events_from_streams, agent_run_tool_call_rows

    now = datetime.now(tz=UTC)
    events = agent_events_from_streams(stdout="\n".join(map(json.dumps, [
        {"type": "assistant", "message": {"content": [
            {"type": "tool_use", "id": "call-a", "name": "Bash", "input": {"command": "pdw search budget"}},
            {"type": "tool_use", "id": "call-b", "name": "Bash", "input": {"command": "pdw search budget"}},
        ]}},
        {"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": "call-b", "content": "second"},
            {"type": "tool_result", "tool_use_id": "call-a", "content": "first"},
        ]}},
    ])), stderr="", created_at=now)
    result = AgentRunResult("run", "claude", "test", "generic", "", "", "", "completed", {}, "", 0, now, now, events)
    warehouse.ensure_agent_tables()
    rows = agent_run_tool_call_rows(result)
    warehouse.insert_agent_run_tool_calls(rows)
    warehouse.insert_agent_run_tool_calls(rows)
    stored = warehouse._query(
        "SELECT event_index, tool_name, result_json FROM @agent_run_tool_calls ORDER BY event_index"
    )
    assert len(stored) == 2
    assert [row[1] for row in stored] == ["pdw search", "pdw search"]
    assert [json.loads(row[2])["output"] for row in stored] == ["first", "second"]
