from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from dotenv import load_dotenv

from tests.conftest import cleanup_test_warehouse, make_test_schema, open_test_warehouse
from tests.local_test_runtime import active_database, provisions_template

from personal_data_warehouse.github_api import comment_row, commit_row, event_row, issue_row
from personal_data_warehouse.postgres import POSTGRES_INDEXES, POSTGRES_TABLES, PostgresWarehouse
from personal_data_warehouse.relations import (
    AI_EVENT_SOURCE_RELATIONS,
    CANONICAL_RELATIONS,
    VOICE_EVENT_SOURCE_RELATIONS,
    physical_schema_names,
    relation,
)
from personal_data_warehouse.timeline import (
    RAW_DDL_TABLES,
    RETIRED_TIMELINE_ADAPTERS,
    TIMELINE_ADAPTERS,
    TIMELINE_CONTEXT_GENERIC_ADAPTERS,
    TIMELINE_CONTEXT_STREAMS,
    TIMELINE_NORMALIZED_COLUMNS,
    TIMELINE_PRIORITY_DEFINITIONS,
    TIMELINE_PRIORITY_LABELS,
    TIMELINE_PRIORITY_UNCLASSIFIED,
    TIMELINE_TABLE_COVERAGE,
    BACKFILL_CURSOR_START,
    TimelineContextStream,
    TimelineSyncEngine,
    TimelineSyncError,
    _context_stream_sql,
    _simple_adapter,
    adapter_definition_signature,
    adapter_by_name,
    gmail_correspondents_sql,
    timeline_context_branch_sql,
    timeline_upsert_sql,
)


def _postgres_url() -> str:
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    return url


@pytest.fixture()
def warehouse():
    wh = open_test_warehouse(_postgres_url())
    try:
        yield wh
    finally:
        cleanup_test_warehouse(wh)


@provisions_template
def _ensure_all_source_tables(wh: PostgresWarehouse) -> None:
    """Run every ensure_* path so the schema contains every warehouse table."""
    wh.ensure_tables()
    wh.ensure_calendar_tables()
    wh.ensure_contacts_tables()
    wh.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    wh.ensure_alice_voice_recordings_tables()
    wh.ensure_apple_notes_tables()
    wh.ensure_apple_messages_tables()
    wh.ensure_whatsapp_tables()
    wh.ensure_photos_tables()
    wh.ensure_agent_sessions_tables()
    wh.ensure_claude_desktop_tables()
    wh.ensure_agent_tables()
    wh.ensure_slack_tables()
    wh.ensure_upstream_mutation_tables()
    wh.ensure_google_drive_source_tables()
    wh.ensure_whoop_tables()
    wh.ensure_whoop_private_tables()
    wh.ensure_hacker_news_tables()
    wh.ensure_resideo_tables()
    wh.ensure_comma_tables()
    wh.ensure_github_tables()
    wh.ensure_browser_history_tables()
    wh.ensure_x_tables()
    wh.ensure_android_notifications_tables()
    wh.ensure_android_messages_tables()
    wh.ensure_android_location_tables()
    wh.ensure_android_screen_time_tables()
    wh.ensure_openwhoop_tables()
    wh.ensure_scans_tables()
    wh.ensure_screen_timelapse_tables()
    wh.ensure_plaid_tables()
    wh.ensure_simplefin_tables()
    wh.ensure_finance_tables()
    wh.ensure_manual_finance_tables()
    wh.ensure_receipt_tables()
    wh.ensure_search_index_tables()
    wh.ensure_timeline_tables()
    wh.ensure_pipeline_health_tables()


# --- coverage registry (pure) -------------------------------------------------


def test_every_registered_table_is_classified():
    registered = set(POSTGRES_TABLES) | set(RAW_DDL_TABLES)
    classified = set(TIMELINE_TABLE_COVERAGE)
    assert registered - classified == set(), "warehouse tables missing timeline classification"
    assert classified - registered == set(), "timeline classifications for unknown tables"


def test_adapter_source_tables_are_classified_as_events():
    adapter_tables: set[str] = set()
    for adapter in TIMELINE_ADAPTERS:
        # An adapter over a conforming mart covers every raw table that mart
        # unions, and those raw tables are what the coverage registry knows
        # about. The registry is the only thing that can say so.
        if adapter.source_table == "ai_conversation_events":
            adapter_tables.update(AI_EVENT_SOURCE_RELATIONS.values())
        elif adapter.source_table == "marts_voice_memos_recordings":
            adapter_tables.update(VOICE_EVENT_SOURCE_RELATIONS.values())
        else:
            adapter_tables.add(adapter.source_table)
    event_tables = {
        table for table, coverage in TIMELINE_TABLE_COVERAGE.items() if coverage.role == "events"
    }
    assert adapter_tables == event_tables


def test_adapter_names_are_unique_and_resolvable():
    names = [adapter.name for adapter in TIMELINE_ADAPTERS]
    assert len(names) == len(set(names))
    for name in names:
        assert adapter_by_name(name).name == name
    with pytest.raises(KeyError):
        adapter_by_name("nope")


def test_one_voice_adapter_covers_every_voice_source():
    """Voice reaches the timeline through the mart, not once per source.

    There were two adapters, one per raw table, and only the Apple one had
    ever been taught about transcripts and summaries -- so the second source's
    rows carried a filename and nothing else. One adapter over
    marts_voice_memos.recordings is what makes a third source free.
    """
    voice = [a for a in TIMELINE_ADAPTERS if a.source_table in set(VOICE_EVENT_SOURCE_RELATIONS.values())]
    assert voice == [], "a voice adapter still reads a raw source table"
    adapter = adapter_by_name("voice_memo")
    assert adapter.source_table == "marts_voice_memos_recordings"
    assert "alice_voice_recording" in RETIRED_TIMELINE_ADAPTERS
    with pytest.raises(KeyError):
        adapter_by_name("alice_voice_recording")


def test_timeline_includes_finance_activity_adapters():
    requested = {
        "finance_transaction": ("finance", "transaction"),
        "finance_observation": ("finance", "balance_observation"),
        "manual_finance_document": ("finance", "document"),
    }

    for adapter_name, expected_source_kind in requested.items():
        adapter = adapter_by_name(adapter_name)
        assert (adapter.source, adapter.kind) == expected_source_kind


def test_detail_coverage_points_at_covered_tables():
    for table, coverage in TIMELINE_TABLE_COVERAGE.items():
        if coverage.role != "detail":
            continue
        parent = TIMELINE_TABLE_COVERAGE.get(coverage.parent)
        assert parent is not None, f"{table} detail parent {coverage.parent!r} is unclassified"
        assert parent.role in ("events", "detail"), (
            f"{table} detail parent {coverage.parent!r} must chain to an events table"
        )

        seen = {table}
        cursor = coverage
        while cursor.role == "detail":
            assert cursor.parent not in seen, f"detail coverage cycle: {seen} -> {cursor.parent}"
            seen.add(cursor.parent)
            cursor = TIMELINE_TABLE_COVERAGE[cursor.parent]
        assert cursor.role == "events", f"{table} does not ultimately belong to a timeline event"


def test_every_non_event_user_table_records_why_it_has_no_adapter():
    """``detail``/``entity`` must be decisions, not convenient labels.

    Requiring the reason is the timeline equivalent of the raw-enrichment-read
    exemption registry: a new activity-shaped table cannot be classified away
    without someone saying how users reach it instead.
    """

    missing = sorted(
        table
        for table, coverage in TIMELINE_TABLE_COVERAGE.items()
        if coverage.role in {"detail", "entity"} and not coverage.note.strip()
    )
    assert missing == []


def test_go_warming_filter_catalog_matches_runtime_event_sources():
    go_source = (
        Path(__file__).resolve().parents[1] / "app" / "internal" / "server" / "timeline.go"
    ).read_text()
    catalog_block = go_source.split("var timelineFilterCatalog", 1)[1].split(
        "var timelinePriorityCatalog", 1
    )[0]
    actual = set(re.findall(r'\{source: "([^"]+)", kind: "([^"]+)"\}', catalog_block))
    expected = {
        (adapter.source, adapter.kind)
        for adapter in TIMELINE_ADAPTERS
        if adapter.name not in ("agent_session", "agent_session_turn")
    }
    # The agent-session adapters emit per-provider `source` values at runtime.
    expected.update((source, "agent_session") for source in AI_EVENT_SOURCE_RELATIONS)
    expected.update((source, "agent_turn") for source in AI_EVENT_SOURCE_RELATIONS)
    assert actual == expected


def test_coverage_roles_are_valid():
    for table, coverage in TIMELINE_TABLE_COVERAGE.items():
        assert coverage.role in ("events", "detail", "entity", "state"), table


def test_adapter_sql_carries_the_pagination_contract():
    for adapter in TIMELINE_ADAPTERS:
        for param in ("%(cursor_ts)s", "%(cursor_id)s", "%(limit)s"):
            assert param in adapter.backfill_sql, (adapter.name, param)
        for param in ("%(watermark_ts)s", "%(watermark_id)s", "%(limit)s"):
            assert param in adapter.incremental_sql, (adapter.name, param)
        assert ";" not in adapter.backfill_sql
        assert ";" not in adapter.incremental_sql
        assert adapter.max_ingest_sql.lstrip().upper().startswith("SELECT")


def test_slack_max_ingest_probes_do_not_join_the_message_heap():
    """A watermark probe must be an index-only max, not a 49 GB join.

    The Slack adapters need user/conversation joins to normalize rows, but
    ``max(synced_at)`` only needs the source table. Reusing the normalized
    FROM clause here caused a parallel sequential scan every five minutes and
    evicted the hybrid-search indexes from both Postgres and the OS cache.
    """

    assert adapter_by_name("slack_message").max_ingest_sql == (
        "SELECT max(synced_at) FROM @slack_messages"
    )
    assert adapter_by_name("slack_file").max_ingest_sql == (
        "SELECT max(synced_at) FROM @slack_files"
    )


def test_refresh_queries_bound_the_event_window_inside_postgres():
    """A recent-content refresh must not fetch and normalize old rows.

    The old refresh reused the backfill query and discarded rows older than
    the cutoff in Python.  On ``base_slack.files`` that meant a full 1.7 GB
    sort merely to learn that the 5,000th row was outside the 48-hour window,
    evicting the hybrid-search working set every five minutes.  The database
    must receive the cutoff so its event-time index can stop at the window.
    """

    refreshed = [adapter for adapter in TIMELINE_ADAPTERS if adapter.refresh_hours > 0]
    assert refreshed
    for adapter in refreshed:
        assert adapter.refresh_sql, adapter.name
        for param in ("%(cutoff_ts)s", "%(cursor_ts)s", "%(cursor_id)s", "%(limit)s"):
            assert param in adapter.refresh_sql, (adapter.name, param)
        assert ">= %(cutoff_ts)s" in adapter.refresh_sql, adapter.name


def _priority_literals(sql: str) -> set[str]:
    """Every enum-label literal the adapter's SQL could emit as a priority.

    The priority expression is always built from quoted label literals (the
    TIMELINE_PRIORITY_* constants or an inline CASE arm), so scanning for
    quoted occurrences of the six enum labels is exact enough to catch both a
    typo'd tier and the unclassified sentinel.
    """
    labels = (*TIMELINE_PRIORITY_LABELS, TIMELINE_PRIORITY_UNCLASSIFIED.strip("'"))
    return {label for label in labels if f"'{label}'" in sql}


def test_every_adapter_emits_a_real_priority_tier():
    """The tiers are a contract, not free text.

    Agents are told to filter on these five labels; an adapter that emitted a
    sixth (or nothing) would silently drop its whole source out of every
    documented review. The engine has no fallback: a missing or NULL tier
    stops that adapter and is recorded on the health surface.
    """
    for adapter in TIMELINE_ADAPTERS:
        for sql in (adapter.backfill_sql, adapter.incremental_sql):
            emitted = _priority_literals(sql)
            assert emitted, f"{adapter.name} emits no priority tier literal"
            assert emitted <= set(TIMELINE_PRIORITY_LABELS), (adapter.name, emitted)


def test_adapter_registration_requires_an_intentional_priority_expression():
    with pytest.raises(TypeError):
        _simple_adapter(
            name="missing_priority",
            source_table="gmail_messages",
            source="gmail",
            kind="email",
            from_sql="@gmail_messages m",
            event_id="m.id",
            event_ts="m.internal_date",
            ingest_ts="m.synced_at",
            source_pk="m.id",
        )

    assert all(adapter.priority_expression.strip() for adapter in TIMELINE_ADAPTERS)


def test_generated_adapter_sql_has_no_silent_cc_fallback_and_keeps_rollout_signature():
    adapter = adapter_by_name("gmail_email")
    fallback = "COALESCE((" + adapter.priority_expression + "), 'cc') AS priority"
    assert fallback not in adapter.backfill_sql
    assert fallback in adapter.signature_backfill_sql

    # Only the removed engine wrapper differs. The compatibility SQL exactly
    # reproduces the pre-rollout fingerprint, avoiding a 48M-row rewalk.
    legacy_payload = "\n".join(
        [
            adapter.name,
            adapter.source_table,
            adapter.source,
            adapter.kind,
            adapter.signature_backfill_sql,
            adapter.signature_incremental_sql,
            adapter.signature_max_ingest_sql or adapter.max_ingest_sql,
        ]
    )
    assert adapter_definition_signature(adapter) == hashlib.sha256(
        legacy_payload.encode("utf-8")
    ).hexdigest()


def test_lean_slack_max_ingest_probe_does_not_reset_adapter_signature():
    adapter = adapter_by_name("slack_message")

    assert adapter.max_ingest_sql == "SELECT max(synced_at) FROM @slack_messages"
    assert "LEFT JOIN @slack_users" in adapter.signature_max_ingest_sql
    assert "LEFT JOIN @slack_conversations" in adapter.signature_max_ingest_sql

    legacy_payload = "\n".join(
        [
            adapter.name,
            adapter.source_table,
            adapter.source,
            adapter.kind,
            adapter.signature_backfill_sql,
            adapter.signature_incremental_sql,
            adapter.signature_max_ingest_sql,
        ]
    )
    assert adapter_definition_signature(adapter) == hashlib.sha256(
        legacy_payload.encode("utf-8")
    ).hexdigest()


def test_slack_incremental_prefilters_the_watermark_page_without_resetting_history():
    """Normalize 5k candidates, not every row in a multi-day backlog.

    The join is an execution-only LIMIT barrier and therefore must be absent
    from the compatibility SQL used for adapter_signature. These hashes are
    the deployed pre-barrier signatures. Changing only the barrier must not
    reset history; the documented public-firehose rule preserves Slack SQL.
    """

    expected = {
        "slack_message": (
            "@slack_messages",
            "2f8fcc39c5bd7e88469e43e2e5e93ee18217cc80aa303f529fb651c3279fb444",
        ),
        "slack_file": (
            "@slack_files",
            "516be8aaaefc200f99409b705d5f702d295f01b8334ed4da562f92551536fc4b",
        ),
    }
    for name, (relation, deployed_signature) in expected.items():
        adapter = adapter_by_name(name)
        sql = adapter.incremental_sql
        barrier = f"FROM {relation} changed_source"
        assert barrier in sql
        outer_from = sql.split(f"FROM {relation} t", 1)[1]
        assert outer_from.index(barrier) < outer_from.index("LEFT JOIN @slack_users u")
        candidate = sql.split(barrier, 1)[1].split(") changed ON", 1)[0]
        assert "ORDER BY changed_source.synced_at ASC" in candidate
        assert "LIMIT %(limit)s" in candidate
        assert "changed_source" not in adapter.signature_incremental_sql
        assert adapter_definition_signature(adapter) == deployed_signature


def test_no_adapter_can_emit_the_unclassified_sentinel():
    """'unclassified' is the column DEFAULT and a bug marker, never a tier.

    The label cannot be dropped (rewriting a 60 GB enum column), so the
    guarantee that it only ever marks a row the sync engine never wrote has to
    be enforced here instead.
    """
    assert TIMELINE_PRIORITY_UNCLASSIFIED.strip("'") not in TIMELINE_PRIORITY_LABELS
    for adapter in TIMELINE_ADAPTERS:
        for sql in (adapter.backfill_sql, adapter.incremental_sql):
            assert TIMELINE_PRIORITY_UNCLASSIFIED not in sql, adapter.name


def test_expected_fixtures_cover_every_adapter():
    """Pin the fixtures to the registry, not the other way round.

    test_backfill_normalizes_every_source iterates EXPECTED_SEEDED_EVENTS, so
    for as long as that dict was the source of truth an adapter could be added
    with no row count and no tier assertion anywhere — which is exactly how the
    four whoop adapters and apple_contact_update went unasserted.
    """
    registered = {adapter.name for adapter in TIMELINE_ADAPTERS}
    assert set(EXPECTED_SEEDED_EVENTS) == registered
    assert set(EXPECTED_SEEDED_PRIORITIES) == registered


def test_drive_incremental_prefilters_changed_files_without_resetting_history():
    """drive_file's watermark is GREATEST over a text-extraction LATERAL.

    No index serves that expression, so every five-minute tick scanned every
    Drive file plus a lateral probe each. The candidate set is the union
    of two index-backed watermark scans -- files ingested and texts extracted
    since the watermark -- and the outer predicate still applies the exact
    GREATEST, so it is a plan barrier only: adapter_signature must stay the
    deployed one, or the deploy re-walks every Drive file.
    """
    adapter = adapter_by_name("drive_file")
    sql = adapter.incremental_sql
    assert "pdw_changed" in sql
    candidates = sql.split("pdw_changed", 1)[0]
    assert "ingested_at >= %(watermark_ts)s" in candidates
    assert "extracted_at >= %(watermark_ts)s" in candidates
    assert "UNION" in candidates
    # Backfill, refresh and the signature SQL stay full-range.
    assert "pdw_changed" not in adapter.backfill_sql
    assert "pdw_changed" not in adapter.signature_incremental_sql
    # The high-water probe is two index-backed max() reads, not a max() over
    # the LATERAL join of every file.
    assert "LATERAL" not in adapter.max_ingest_sql
    assert "LATERAL" in adapter.signature_max_ingest_sql
    assert adapter_definition_signature(adapter) == (
        "1b77062ef5ddf5d603bd709b648dd5582d77712b284e6afba5e451433dd78bae"
    )
    indexed = {(spec.table, spec.name) for spec in POSTGRES_INDEXES}
    assert ("google_drive_files", "google_drive_files_ingested_at_idx") in indexed
    assert ("google_drive_file_texts", "google_drive_file_texts_extracted_at_idx") in indexed


def test_drive_incremental_candidates_match_the_full_watermark_scan(warehouse):
    """Same rows, same order, same priority as the unfiltered GREATEST scan.

    Covers each input of ingest_ts: a newly ingested file, an old file whose
    text was extracted after the watermark, an old file with a new but failed
    or empty extraction (a candidate the outer GREATEST must still reject),
    an untouched file, and the keyset tie-break at exactly the watermark.
    """
    _ensure_all_source_tables(warehouse)
    old = _NOW - timedelta(days=30)
    watermark = _NOW - timedelta(hours=1)
    owner = '[{"displayName": "Zach Latta", "emailAddress": "z@x.test"}]'
    files = [
        # (file_id, ingested_at, last_modifying_user, starred)
        ("f-new", _NOW, "Zach Latta", 0),
        ("f-text", old, "Someone Else", 0),
        ("f-failed", old, "Zach Latta", 0),
        ("f-empty", old, "Zach Latta", 0),
        ("f-old", old, "Zach Latta", 0),
        ("f-tie-a", watermark, "Zach Latta", 1),
        ("f-tie-b", watermark, "Zach Latta", 0),
    ]
    for file_id, ingested_at, modifier, starred in files:
        warehouse._command(
            """
            INSERT INTO @google_drive_files (account, file_id, name, owners_json,
                                            last_modifying_user, starred, modified_time, ingested_at)
            VALUES ('z@x.test', %s, %s, %s::jsonb, %s, %s, %s, %s)
            """,
            (file_id, f"{file_id}.doc", owner, modifier, starred, old, ingested_at),
        )
    texts = [
        # (file_id, text, status, extracted_at)
        ("f-text", "fresh extraction", "ok", _NOW - timedelta(minutes=5)),
        ("f-failed", "", "error", _NOW - timedelta(minutes=5)),
        ("f-empty", "", "ok", _NOW - timedelta(minutes=5)),
        ("f-old", "stale extraction", "ok", old),
    ]
    for file_id, text, status, extracted_at in texts:
        warehouse._command(
            """
            INSERT INTO @google_drive_file_texts (account, file_id, extractor, text,
                                                  text_extraction_status, extracted_at)
            VALUES ('z@x.test', %s, 'drive_export', %s, %s, %s)
            """,
            (file_id, text, status, extracted_at),
        )
    adapter = adapter_by_name("drive_file")
    engine = _engine(warehouse)
    try:
        engine._connect()

        def page(sql: str, watermark_id: str, limit: int) -> list[tuple]:
            return engine._fetch(
                sql, {"watermark_ts": watermark, "watermark_id": watermark_id, "limit": limit}
            )

        for watermark_id, limit in (("", 100), ("z@x.test|f-tie-a", 100), ("", 2)):
            fast = page(adapter.incremental_sql, watermark_id, limit)
            full = page(adapter.signature_incremental_sql, watermark_id, limit)
            assert fast == full
        rows = page(adapter.incremental_sql, "", 100)
        columns = list(TIMELINE_NORMALIZED_COLUMNS)
        by_id = {row[0]: dict(zip(columns, row, strict=True)) for row in rows}
        assert list(by_id) == [
            "z@x.test|f-tie-a",
            "z@x.test|f-tie-b",
            "z@x.test|f-text",
            "z@x.test|f-new",
        ]
        assert by_id["z@x.test|f-text"]["ingest_ts"] == _NOW - timedelta(minutes=5)
        assert "fresh extraction" in by_id["z@x.test|f-text"]["search_text"]
        assert by_id["z@x.test|f-text"]["priority"] == "cc"
        assert by_id["z@x.test|f-new"]["priority"] == "self"
        # The keyset skips the row at exactly (watermark, id) and keeps the tie after it.
        after_tie = page(adapter.incremental_sql, "z@x.test|f-tie-a", 100)
        assert [row[0] for row in after_tie][:1] == ["z@x.test|f-tie-b"]
        # The lean high-water probe agrees with the full one.
        with engine._source_conn.cursor() as cursor:
            cursor.execute(engine._source_sql(adapter.max_ingest_sql))
            lean = cursor.fetchone()[0]
            cursor.execute(engine._source_sql(adapter.signature_max_ingest_sql))
            full_max = cursor.fetchone()[0]
        assert lean == full_max == _NOW
    finally:
        engine.close()


def test_heavy_adapters_bound_incremental_scans_to_changed_candidates():
    # The incremental predicate is a computed ingest_ts (GREATEST over the
    # attachment/enrichment LATERAL), which no index can serve: without a
    # candidate pre-filter every tick re-evaluates the full multi-join for
    # every source row (measured at ~3 minutes per 5-minute tick for
    # apple_message in production — the single largest recurring load on the
    # database). The attachment-carrying adapters must instead join a
    # watermark-driven candidate set covering every input of ingest_ts:
    # message ingestion, attachment ingestion, and enrichment updates.
    for name in ("apple_message", "gmail_email", "whatsapp_message"):
        adapter = adapter_by_name(name)
        assert "pdw_changed" in adapter.incremental_sql, name
        assert "e.updated_at >= %(watermark_ts)s" in adapter.incremental_sql, (
            f"{name}: enrichment updates must re-emit their parent message"
        )
        # The candidate join is an incremental-only optimization; backfill and
        # first-contact max-ingest stay full-range.
        assert "pdw_changed" not in adapter.backfill_sql, name
        assert "pdw_changed" not in adapter.max_ingest_sql, name


def test_every_adapter_declares_how_its_conversation_is_read():
    """C1's context sibling: "no stream" must be a decision, not an omission.

    timeline.context() answers a hit with either a source-resolved
    conversation (the email thread, the Slack thread or channel, the chat) or
    the generic neighbours-in-time walk. Both are legitimate, and nothing in
    the SQL can tell a deliberate generic answer from an adapter whose author
    never considered the question -- so the decision is written down per
    adapter and checked here, exactly as TIMELINE_TABLE_COVERAGE does for
    whether a table reaches the timeline at all.
    """
    registered = {adapter.name for adapter in TIMELINE_ADAPTERS}
    declared = set(TIMELINE_CONTEXT_STREAMS) | set(TIMELINE_CONTEXT_GENERIC_ADAPTERS)
    assert registered - declared == set(), (
        "these adapters declare no conversation shape: add a TimelineContextStream "
        "or list them in TIMELINE_CONTEXT_GENERIC_ADAPTERS"
    )
    assert declared - registered == set(), "these declarations name no registered adapter"
    assert not (set(TIMELINE_CONTEXT_STREAMS) & set(TIMELINE_CONTEXT_GENERIC_ADAPTERS)), (
        "an adapter is either source-resolved or generic, never both"
    )


def test_context_streams_use_their_adapters_own_event_id_expression():
    """A stream resolves ids in the source table and joins them to
    timeline.events by (adapter, event_id). If the two expressions ever drift,
    the join matches nothing and context() returns SILENTLY EMPTY -- the worst
    failure this layer has, and one no runtime check can see. Compare them
    character for character; the stream fragments deliberately alias the
    source table `t`, the same alias the adapters use, so this can be an
    equality rather than a resemblance.
    """
    for adapter_name, streams in TIMELINE_CONTEXT_STREAMS.items():
        for stream in streams:
            neighbor = adapter_by_name(stream.neighbor_adapter)
            assert stream.event_id_sql == neighbor.event_id_expression, (
                f"{adapter_name}/{stream.label} builds event_id as {stream.event_id_sql!r} "
                f"but adapter {neighbor.name} emits {neighbor.event_id_expression!r}"
            )


def test_the_last_context_stream_of_an_adapter_is_unconditional():
    """Streams are tried in order and the generated branch falls through when
    one does not apply. A final conditional stream would leave the adapter
    silently on the generic walk whenever its condition is false, which is the
    one outcome the registry exists to make explicit."""
    for adapter_name, streams in TIMELINE_CONTEXT_STREAMS.items():
        assert streams, f"{adapter_name} declares an empty stream tuple"
        assert streams[-1].applies_sql.strip() == "TRUE", (
            f"the last stream for {adapter_name} is conditional"
        )


def test_context_branches_are_generated_for_every_stream():
    sql = timeline_context_branch_sql()
    for adapter_name, streams in TIMELINE_CONTEXT_STREAMS.items():
        assert f"IF anchor.adapter = '{adapter_name}' THEN" in sql
        for stream in streams:
            assert stream.where_sql in sql, f"{adapter_name}/{stream.label} scoping is missing"
    # The walk must stay bounded by the caller's window in BOTH directions.
    # Materializing a conversation and slicing it is the failure this shape
    # exists to avoid: production Gmail threads run past 60 messages and a
    # Slack channel past a million.
    assert sql.count("LIMIT n_before") == 6
    assert sql.count("LIMIT n_after + 1") == 6


def test_a_context_stream_edit_forces_the_search_layer_to_rebuild():
    """The deployed timeline.context() is only recreated when the search
    schema signature changes, and that signature is built from the SOURCE of
    search_functions.py's generator -- which does not contain the branches, only the
    call that interpolates them. Without the registry in the payload, editing
    TIMELINE_CONTEXT_STREAMS would leave production serving the previous
    conversation shapes indefinitely, with nothing to see."""
    import inspect

    from personal_data_warehouse.postgres import PostgresWarehouse

    source = inspect.getsource(PostgresWarehouse._search_schema_signature)
    assert "timeline_context_branch_sql()" in source, (
        "the context-stream registry must be part of the search schema signature"
    )


def test_context_stream_ordering_columns_must_be_bare_columns():
    with pytest.raises(ValueError, match="bare column name"):
        _context_stream_sql(
            TimelineContextStream(
                label="bad",
                anchor_sql="SELECT 1",
                from_sql="@gmail_messages t",
                where_sql="TRUE",
                time_column="coalesce(t.internal_date, now())",
                tiebreak_column="message_id",
                event_id_sql="t.message_id",
                neighbor_adapter="gmail_email",
            )
        )


def test_apple_message_contact_changes_invalidate_message_history():
    adapter = adapter_by_name("apple_message")

    assert "contact_cards" in adapter.incremental_sql
    assert "apple_contact_cards" in adapter.incremental_sql
    assert "contact_sync.latest_synced_at" in adapter.incremental_sql
    assert "identity_sync.latest_synced_at" in adapter.incremental_sql
    assert "m.is_from_me = 0" in adapter.incremental_sql
    assert adapter.incremental_sql.count("LIMIT %(limit)s") == 2
    assert adapter.incremental_sql.index("pdw_changed") < adapter.incremental_sql.index(
        "apple_message_handles h"
    )
    assert adapter.batch_size == 2_000
    assert adapter.max_incremental_batches_per_run == 1
    assert adapter.refresh_hours == 168


def test_upsert_sql_bumps_seq_only_on_content_change():
    sql = timeline_upsert_sql(table_ref='"timeline"."events"', sequence_ref='"timeline"."events_seq"')
    assert "ON CONFLICT (adapter, event_id) DO UPDATE" in sql
    assert "seq = nextval('\"timeline\".\"events_seq\"')" in sql
    assert "IS DISTINCT FROM" in sql
    # A re-sync that only refreshes the source's ingestion timestamp must not
    # count as a content change, or every re-synced row looks new to
    # arrival-order consumers.
    guard = sql.split("WHERE", 1)[1]
    assert "ingest_ts = EXCLUDED.ingest_ts" not in guard


def test_timeline_indexes_are_registered_for_timeline_tables():
    names = {index.name for index in POSTGRES_INDEXES if index.table == "timeline_events"}
    assert {
        "timeline_events_time_idx",
        "timeline_events_source_time_idx",
        "timeline_events_priority_time_idx",
        "timeline_events_search_text_bm25_idx",
        "timeline_events_search_text_trgm_idx",
    } <= names
    # Retired after production usage counters showed zero lifetime scans: the
    # kind filter rides the time/priority indexes. (timeline_events_seq_idx was
    # retired for the same reason, then revived: the search-chunk builder pages
    # timeline changes by bare seq as its incremental cursor.)
    assert "timeline_events_kind_time_idx" not in names
    assert "timeline_events_seq_idx" in names


# --- live schema coverage (Postgres) -------------------------------------------


def test_live_schema_has_no_unclassified_tables(warehouse):
    _ensure_all_source_tables(warehouse)
    rows = warehouse._query(
        """
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema = ANY(%s) AND table_type = 'BASE TABLE'
        """,
        (warehouse.physical_schema_names(include_hidden=True),),
    )
    physical_to_logical = {
        (rel.with_namespace(warehouse.schema_namespace).schema, rel.name): logical
        for logical, rel in CANONICAL_RELATIONS.items()
        if logical in TIMELINE_TABLE_COVERAGE
    }
    live_tables = {physical_to_logical.get((schema, table), f"{schema}.{table}") for schema, table in rows}
    unclassified = live_tables - set(TIMELINE_TABLE_COVERAGE)
    assert unclassified == set(), (
        "tables exist in canonical warehouse schemas without a timeline classification; "
        "add them to TIMELINE_TABLE_COVERAGE (and an adapter if they hold activity): "
        f"{sorted(unclassified)}"
    )
    # And the classification list should not reference canonical tables that no longer exist.
    expected_physical = {
        (rel.with_namespace(warehouse.schema_namespace).schema, rel.name): logical
        for logical, rel in CANONICAL_RELATIONS.items()
        if logical in (set(POSTGRES_TABLES) | set(RAW_DDL_TABLES))
    }
    live_physical = set(rows)
    stale = {
        logical
        for physical, logical in expected_physical.items()
        if physical not in live_physical
    }
    assert stale == set(), f"classified tables missing from the live schema: {sorted(stale)}"


def test_ensure_timeline_tables_is_idempotent_and_indexed(warehouse):
    warehouse.ensure_timeline_tables()
    warehouse.ensure_timeline_tables()
    rows = warehouse._query(
        "SELECT indexname FROM pg_indexes WHERE schemaname = %s AND tablename = 'events'",
        (warehouse.physical_schema_name("timeline"),),
    )
    names = {row[0] for row in rows}
    assert "timeline_events_time_idx" in names
    assert "timeline_events_source_time_idx" in names
    assert "timeline_events_priority_time_idx" in names
    # A fresh install builds priority as the self-describing enum, defaulting to
    # 'unclassified'; the value IS the label and only valid labels are accepted.
    col = warehouse._query(
        """
        SELECT data_type, udt_name FROM information_schema.columns
        WHERE table_schema = %s AND table_name = 'events' AND column_name = 'priority'
        """,
        (warehouse.physical_schema_name("timeline"),),
    )[0]
    assert col == ("USER-DEFINED", "timeline_priority")
    warehouse._command(
        "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, priority) "
        "VALUES ('t', 'ep', 's', 'k', now(), 'x', 'self')"
    )
    assert warehouse._query(
        "SELECT priority FROM @timeline_events WHERE event_id = 'ep'"
    )[0][0] == "self"
    with pytest.raises(Exception):
        warehouse._command(
            "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, priority) "
            "VALUES ('t', 'ebad', 's', 'k', now(), 'x', 'not-a-tier')"
        )
    # The tiers and the columns must be self-documenting in Postgres itself:
    # agents are told to filter on `priority` and many of them read the schema
    # directly, where col_description() used to return NULL for all nineteen
    # columns and the tier labels were undefined anywhere but a Python comment.
    type_comment = warehouse._query(
        "SELECT obj_description(%s::regtype, 'pg_type')",
        (warehouse.sql_relation("timeline_priority"),),
    )[0][0]
    for label, meaning in TIMELINE_PRIORITY_DEFINITIONS:
        assert f"{label} = {meaning}" in type_comment, label
    column_comments = dict(
        warehouse._query(
            """
            SELECT a.attname, col_description(a.attrelid, a.attnum)
            FROM pg_attribute a
            WHERE a.attrelid = %s::regclass AND a.attnum > 0 AND NOT a.attisdropped
            """,
            (warehouse.sql_relation("timeline_events"),),
        )
    )
    assert all(comment for comment in column_comments.values()), column_comments
    assert "timeline_priority" in column_comments["priority"]

    # seq must be sequence-backed so upserts can bump it.
    warehouse._command(
        "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table) "
        "VALUES ('t', 'e1', 's', 'k', now(), 'x'), ('t', 'e2', 's', 'k', now(), 'x')"
    )
    seqs = [row[0] for row in warehouse._query("SELECT seq FROM @timeline_events ORDER BY event_id")]
    assert seqs[0] != seqs[1]


def test_adapter_queries_run_against_the_real_schema(warehouse):
    """Every adapter's generated SQL must execute against the ensured schema.

    This is the drift guard: renaming or dropping a source column breaks the
    corresponding adapter here, not in production.
    """
    _ensure_all_source_tables(warehouse)
    engine = _engine(warehouse)
    try:
        engine._connect()
        for adapter in TIMELINE_ADAPTERS:
            backfill = engine._fetch(
                adapter.backfill_sql,
                {"cursor_ts": BACKFILL_CURSOR_START, "cursor_id": "", "limit": 5},
            )
            incremental = engine._fetch(
                adapter.incremental_sql,
                {
                    "watermark_ts": datetime(1970, 1, 1, tzinfo=UTC),
                    "watermark_id": "",
                    "limit": 5,
                },
            )
            assert backfill == []
            assert incremental == []
            with engine._source_conn.cursor() as cursor:
                cursor.execute(
                    engine._source_sql(adapter.backfill_sql),
                    {"cursor_ts": BACKFILL_CURSOR_START, "cursor_id": "", "limit": 5},
                )
                columns = [d[0] for d in cursor.description]
            assert tuple(columns) == TIMELINE_NORMALIZED_COLUMNS, adapter.name
    finally:
        engine.close()


# --- sync engine (Postgres) -----------------------------------------------------


def _engine(warehouse, dest_schema: str | None = None, **kwargs) -> TimelineSyncEngine:
    engine = TimelineSyncEngine(
        source_url=_postgres_url(),
        source_schema=warehouse._schema,
        dest_schema=dest_schema or warehouse._schema,
        **kwargs,
    )
    if dest_schema is None:
        active = active_database()
        if (
            active is not None
            and active.provisioner is _ensure_all_source_tables
            and active.provisioned
        ):
            engine._connect_provisioned_destination()
    return engine


_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_EPOCH_TS = datetime(1970, 1, 1, tzinfo=UTC)


def _seed_sources(wh: PostgresWarehouse) -> None:
    """A little bit of everything, with distinct event times."""
    wh.insert_android_location_samples([dict(account="z@x.test", device="testphone", sample_id="sample1", latitude=0.0, longitude=0.0, accuracy_m=500.0, provider="network", measured_at=_NOW-timedelta(hours=1), received_at=_NOW, exported_at=_NOW, synced_at=_NOW, sync_version=1, raw_json={})])
    wh._command(
        """
        INSERT INTO @gmail_messages (account, message_id, thread_id, internal_date, subject,
                                    from_address, to_addresses, snippet, synced_at)
        VALUES ('z@x.test', 'm1', 'th1', %s, 'Hello world', 'alice@example.test',
                %s, 'hi there', %s)
        """,
        (_NOW - timedelta(hours=1), ["Zach <z@x.test>"], _NOW),
    )
    wh._command(
        """
        INSERT INTO @slack_users (account, team_id, user_id, display_name)
        VALUES ('z', 'T1', 'U1', 'alice')
        """
    )
    wh._command(
        """
        INSERT INTO @slack_account_identities (account, team_id, user_id)
        VALUES ('z', 'T1', 'UME')
        """
    )
    wh._command(
        """
        INSERT INTO @slack_conversations (account, team_id, conversation_id, name, is_member)
        VALUES ('z', 'T1', 'C1', 'general', 1)
        """
    )
    wh._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, text, synced_at)
        VALUES ('z', 'T1', 'C1', '1000.1', %s, 'U1', 'slack says hi', %s)
        """,
        (_NOW - timedelta(hours=2), _NOW),
    )
    wh._command(
        """
        INSERT INTO @slack_files (account, team_id, file_id, conversation_id, message_ts,
                                 user_id, created_at, name, title, mimetype, synced_at)
        VALUES ('z', 'T1', 'F1', 'C1', '1000.1', 'U1', %s, 'notes.pdf', '', 'application/pdf', %s)
        """,
        (_NOW - timedelta(hours=3), _NOW),
    )
    wh._command(
        """
        INSERT INTO @apple_message_handles (account, handle_id, address)
        VALUES ('z@x.test', 'h1', '+15551234567')
        """
    )
    wh._command(
        """
        INSERT INTO @apple_message_chats (account, chat_id, display_name)
        VALUES ('z@x.test', 'c1', 'Family')
        """
    )
    wh._command(
        """
        INSERT INTO @apple_message_chat_messages (account, chat_id, message_id, message_date, ingested_at)
        VALUES ('z@x.test', 'c1', 'am1', %s, %s)
        """,
        (_NOW - timedelta(hours=4), _NOW),
    )
    wh._command(
        """
        INSERT INTO @apple_messages (account, message_id, handle_id, body_text, message_at,
                                    is_from_me, ingested_at)
        VALUES ('z@x.test', 'am1', 'h1', 'imessage body', %s, 0, %s)
        """,
        (_NOW - timedelta(hours=4), _NOW),
    )
    # Zach has replied in this chat, so it reads as a conversation rather
    # than a one-way broadcast.
    wh._command(
        """
        INSERT INTO @apple_message_chat_messages (account, chat_id, message_id, message_date, ingested_at)
        VALUES ('z@x.test', 'c1', 'am0', %s, %s)
        """,
        (_NOW - timedelta(hours=3), _NOW),
    )
    wh._command(
        """
        INSERT INTO @apple_messages (account, message_id, handle_id, body_text, message_at,
                                    is_from_me, ingested_at)
        VALUES ('z@x.test', 'am0', '', 'sounds good!', %s, 1, %s)
        """,
        (_NOW - timedelta(hours=3), _NOW),
    )
    wh._command(
        """
        INSERT INTO @whatsapp_chats (account, chat_id, name)
        VALUES ('z@x.test', 'chat@g.us', 'The Group')
        """
    )
    wh._command(
        """
        INSERT INTO @whatsapp_messages (account, chat_id, message_id, sender_jid, push_name,
                                       body_text, message_at, is_from_me, ingested_at)
        VALUES ('z@x.test', 'chat@g.us', 'wm1', 'p@s.whatsapp.net', 'bob',
                'whatsapp body', %s, 0, %s)
        """,
        (_NOW - timedelta(hours=5), _NOW),
    )
    for seq, (role, text) in enumerate([("user", "fix the bug"), ("assistant", "done")]):
        wh._command(
            """
            INSERT INTO @claude_code_events (source, session_id, event_uuid, seq, occurred_at,
                                              role, text, session_title, cwd, device, ingested_at)
            VALUES ('claude_code', 'sess1', %s, %s, %s, %s, %s, 'Fix the bug', '/repo', 'porygon', %s)
            """,
            (f"u{seq}", seq, _NOW - timedelta(hours=6) + timedelta(minutes=seq), role, text, _NOW),
        )
    wh._command(
        """
        INSERT INTO @apple_note_revisions (account, note_id, revision_id, title, body_text,
                                          folder_path, modified_at, ingested_at)
        VALUES ('z@x.test', 'n1', 'r1', 'Groceries', 'milk, eggs', 'Notes', %s, %s)
        """,
        (_NOW - timedelta(hours=7), _NOW),
    )
    wh._command(
        """
        INSERT INTO @apple_note_attachments (account, note_id, revision_id, attachment_id, filename,
                                            content_type, size_bytes, content_sha256, is_missing,
                                            storage_file_id, ingested_at)
        VALUES ('z@x.test', 'n1', 'r1', 'note-audio-1', 'Call Recording.m4a',
                'audio/mp4a-latm', 4096, 'note-audio-sha', 0, 'drive-note-audio', %s)
        """,
        (_NOW,),
    )
    wh._command(
        """
        INSERT INTO @apple_voice_memos_files (account, recording_id, title, filename, recorded_at, ingested_at)
        VALUES ('z@x.test', 'rec1', 'Standup', 'standup.m4a', %s, %s)
        """,
        (_NOW - timedelta(hours=8), _NOW),
    )
    wh._command(
        """
        INSERT INTO @apple_voice_memos_enrichments (source, account, recording_id, provider, model,
                                                   prompt_version, status, title, summary, created_at)
        VALUES ('apple_voice_memos', 'z@x.test', 'rec1', 'p', 'm', 'v1', 'completed',
                'Standup notes', 'we discussed things', %s)
        """,
        (_NOW,),
    )
    wh._command(
        """
        INSERT INTO @alice_voice_recordings (account, recording_id, title, filename,
                                            content_type, recorded_at, duration_seconds, ingested_at)
        VALUES ('z@x.test', 'alice-rec1', 'Alice walk', 'alice-walk.m4a',
                'audio/mp4', %s, 321, %s)
        """,
        (_NOW - timedelta(hours=8, minutes=30), _NOW),
    )
    wh._command(
        """
        INSERT INTO @calendar_events (account, calendar_id, event_id, summary, description,
                                     organizer_email, start_at, end_at, updated_at, synced_at)
        VALUES ('z@x.test', 'cal1', 'ev1', 'Team sync', 'weekly', 'z@x.test', %s, %s, %s, %s)
        """,
        (_NOW - timedelta(hours=9), _NOW - timedelta(hours=8, minutes=30), _NOW, _NOW),
    )
    wh._command(
        """
        INSERT INTO @google_drive_files (account, file_id, name, mime_type, folder_path,
                                        last_modifying_user, modified_time, ingested_at)
        VALUES ('z@x.test', 'f1', 'Design doc', 'application/vnd.google-apps.document',
                'My Drive', 'zach', %s, %s)
        """,
        (_NOW - timedelta(hours=10), _NOW),
    )
    wh._command(
        """
        INSERT INTO @contact_cards (source, account, source_kind, address_book_id, card_id,
                                   display_name, organization, source_updated_at, synced_at)
        VALUES ('google', 'z@x.test', 'personal', 'ab1', 'card1', 'Ada Example', 'Example Engines',
                %s, %s)
        """,
        (_NOW - timedelta(hours=11), _NOW),
    )
    wh._command(
        """
        INSERT INTO @photo_assets (photo_id, account, kind, capture_ts, camera_make, camera_model,
                                  width, height, best_file_sha256, best_file_mime_type,
                                  best_file_filename, thumbnail_content_sha256,
                                  thumbnail_content_type, thumbnail_storage_file_id,
                                  created_at, updated_at)
        VALUES ('ph1', 'z@x.test', 'image', %s, 'Apple', 'iPhone 16 Pro', 4284, 5712,
                'stillsha', 'image/heic', 'IMG_0001.HEIC', 'thumbsha', 'image/jpeg', 'drive-th1',
                %s, %s)
        """,
        (_NOW - timedelta(hours=10, minutes=30), _NOW, _NOW),
    )
    wh._command(
        """
        INSERT INTO @photo_asset_files (source, account, source_native_id, role, content_sha256,
                                       photo_id, match_method, created_at)
        VALUES ('apple_photos', 'z@x.test', 'UUID-1', 'original', 'stillsha', 'ph1', 'new', %s)
        """,
        (_NOW,),
    )
    wh._command(
        """
        INSERT INTO @file_attachment_enrichments (content_sha256, ai_provider, ai_model,
                                                 ai_prompt_version, text, updated_at)
        VALUES ('thumbsha', 'agent_codex', 'm', 'photo-agent-v1',
                'A golden retriever on a beach at sunset', %s)
        """,
        (_NOW,),
    )
    wh._command(
        """
        INSERT INTO @upstream_mutations (id, provider, operation, status, title, reason,
                                        requested_by, executed_at, created_at, updated_at)
        VALUES ('mut1', 'slack', 'chat.postMessage', 'executed', 'Send standup reminder',
                'weekly reminder', 'assistant', %s, %s, %s)
        """,
        (_NOW - timedelta(hours=12), _NOW - timedelta(hours=13), _NOW),
    )
    wh._command(
        """
        INSERT INTO @upstream_mutation_requests (id, status, title, reason, requested_by,
                                                created_at, updated_at)
        VALUES ('req1', 'approved', 'Standup reminders', 'requested by zach', 'assistant', %s, %s)
        """,
        (_NOW - timedelta(hours=13), _NOW),
    )
    wh._command(
        """
        INSERT INTO @agent_runs (run_id, provider, model, task_type, subject_id, status,
                                started_at, completed_at)
        VALUES ('run1', 'codex', 'gpt-5', 'attachment_enrichment', 'sha1', 'ok', %s, %s)
        """,
        (_NOW - timedelta(hours=14), _NOW - timedelta(hours=13, minutes=50)),
    )
    sync_version = int(_NOW.timestamp() * 1_000_000)
    wh._command(
        """
        INSERT INTO @finance_accounts (account_id, account, name, kind, side, currency,
                                      institution, created_at, updated_at, sync_version)
        VALUES ('fa1', 'z@x.test', 'Checking', 'checking', 'asset', 'USD',
                'Example Bank', %s, %s, %s)
        """,
        (_NOW, _NOW, sync_version),
    )
    wh._command(
        """
        INSERT INTO @finance_transactions (transaction_id, account_id, posted_at, amount,
                                          currency, description, merchant, pending, source,
                                          created_at, sync_version)
        VALUES ('ft1', 'fa1', %s, -12.34, 'USD', 'Lunch', 'Cafe', 0, 'plaid', %s, %s)
        """,
        (_NOW - timedelta(hours=15), _NOW, sync_version),
    )
    wh._command(
        """
        INSERT INTO @finance_observations (account_id, as_of, kind, value, currency,
                                          source, observed_at, sync_version)
        VALUES ('fa1', '2026-05-31', 'balance', 1234.56, 'USD', 'plaid', %s, %s)
        """,
        (_NOW, sync_version),
    )
    wh._command(
        """
        INSERT INTO @manual_finance_documents (source, account, source_native_id, filename,
                                              original_path, mime_type, content_sha256,
                                              file_modified_at, ingested_at, sync_version)
        VALUES ('manual_evidence', 'z@x.test', 'docsha', 'statement.pdf', 'Bank/Checking',
                'application/pdf', 'docsha', %s, %s, %s)
        """,
        (_NOW - timedelta(hours=16), _NOW, sync_version),
    )
    wh._command(
        """
        INSERT INTO @scan_documents (account, scan_id, device, scanned_at, scan_profile, color_mode,
                                     is_duplex, duplex_status, page_count, front_page_count,
                                     back_page_count, scanner_name, filename, mime_type,
                                     content_sha256, storage_file_id, synced_at, sync_version)
        VALUES ('z@x.test', 'scan1', 'scanbox', %s, 'pdw-duplex-color', 'color', 1, 'paired', 4, 2, 2,
                'Test MFC Scanner', 'Scan 2026-06-01 10-00.pdf', 'application/pdf', 'scansha',
                'drive-scan1', %s, %s)
        """,
        (_NOW - timedelta(hours=3), _NOW, sync_version),
    )
    wh._command(
        """
        INSERT INTO @file_attachment_enrichments (content_sha256, ai_provider, ai_model,
                                                 ai_prompt_version, text, updated_at)
        VALUES ('scansha', 'agent_codex', 'm', 'scan-agent-v1',
                'Lease renewal letter from a property manager', %s)
        """,
        (_NOW,),
    )
    wh._command(
        """
        INSERT INTO @muse_files (account, path, directory, filename, device, content_sha256,
                                 size_bytes, modified_at, mime_type, is_text, content_text,
                                 ingested_at, sync_version)
        VALUES ('z@x.test', 'memory/people/INDEX.md', 'memory/people', 'INDEX.md', 'muse', 'musesha',
                24, %s, 'text/markdown', 1, 'People the agent knows about', %s, %s)
        """,
        (_NOW - timedelta(hours=2), _NOW, sync_version),
    )
    wh._command(
        """
        INSERT INTO @manual_finance_extractions (content_sha256, ai_provider, ai_model,
                                                ai_prompt_version, status, institution,
                                                period_end, summary, created_at, sync_version)
        VALUES ('docsha', 'agent_codex', 'm', 'v1', 'completed', 'Example Bank',
                '2026-06-01', 'Monthly checking statement', %s, %s)
        """,
        (_NOW, sync_version),
    )
    wh._command(
        """
        INSERT INTO @apple_contact_cards (source, account, source_kind, address_book_id, card_id,
                                         display_name, organization, source_updated_at, synced_at)
        VALUES ('apple', 'z@x.test', 'local', 'ab-apple', 'apple-card1', 'Bo Example',
                'Example Engines', %s, %s)
        """,
        (_NOW - timedelta(hours=17), _NOW),
    )
    wh._command(
        """
        INSERT INTO @comma_routes (account, dongle_id, route_name, start_at, end_at, distance_miles,
                                   has_gps, start_lat, start_lng, end_lat, end_lng, car_make,
                                   car_platform, openpilot_version, git_branch, segment_count, synced_at)
        VALUES ('00aa11bb22cc33dd', 'feedfacecafe0001', '00000001--abcdef0123', %s, %s, 12.34,
                1, 40.01, -75.2, 40.3, -75.1, 'examplemake', 'EXAMPLE_PLATFORM', '0.11.2', 'release3', 21, %s)
        """,
        (_NOW - timedelta(hours=3), _NOW - timedelta(hours=3) + timedelta(minutes=20), _NOW),
    )
    wh._command(
        """
        INSERT INTO @resideo_thermostat_readings (account, device_id, observed_at, name, is_online,
                                                  indoor_temperature, heat_setpoint, cool_setpoint,
                                                  system_mode, operation_mode, setpoint_status,
                                                  temperature_units, state_sha256, synced_at)
        VALUES ('home', 'AABBCCDDEEFF', %s, 'Thermostat', 1, 70, 66, 80, 'Heat', 'Off', 'NoHold', 'F', 'h1', %s)
        """,
        (_NOW - timedelta(hours=1), _NOW),
    )
    wh._command(
        """
        INSERT INTO @whoop_cycles (account, cycle_id, start_at, end_at, score_state, strain,
                                  average_heart_rate, max_heart_rate, created_at, synced_at)
        VALUES ('z@x.test', 'cyc1', %s, %s, 'SCORED', 12.5, 62, 141, %s, %s)
        """,
        (_NOW - timedelta(hours=18), _NOW - timedelta(hours=17), _NOW, _NOW),
    )
    wh._command(
        """
        INSERT INTO @whoop_recoveries (account, cycle_id, sleep_id, score_state, recovery_score,
                                      resting_heart_rate, hrv_rmssd_milli, created_at,
                                      updated_at, synced_at)
        VALUES ('z@x.test', 'cyc1', 'slp1', 'SCORED', 71, 54, 84.2, %s, %s, %s)
        """,
        (_NOW, _NOW, _NOW),
    )
    wh._command(
        """
        INSERT INTO @whoop_sleeps (account, sleep_id, cycle_id, start_at, end_at, nap,
                                  score_state, respiratory_rate,
                                  sleep_performance_percentage, sleep_efficiency_percentage,
                                  created_at, synced_at)
        VALUES ('z@x.test', 'slp1', 'cyc1', %s, %s, 0, 'SCORED', 14.1, 92, 95, %s, %s)
        """,
        (_NOW - timedelta(hours=19), _NOW - timedelta(hours=18), _NOW, _NOW),
    )
    wh._command(
        """
        INSERT INTO @whoop_workouts (account, workout_id, start_at, end_at, sport_name,
                                    score_state, strain, average_heart_rate, max_heart_rate,
                                    distance_meter, created_at, synced_at)
        VALUES ('z@x.test', 'wk1', %s, %s, 'Running', 'SCORED', 9.4, 148, 172, 5000, %s, %s)
        """,
        (_NOW - timedelta(hours=20), _NOW - timedelta(hours=19), _NOW, _NOW),
    )
    # The one whoop_private table with an adapter. Everything else that source
    # syncs is `detail` of the public base_whoop row it duplicates, so seeding
    # it would be seeding rows no adapter reads.
    wh._command(
        """
        INSERT INTO @whoop_private_journal_entries (account, day, question_id, question_text,
                                                   answer, behavior_id, synced_at, sync_version)
        VALUES ('z@x.test', %s, '62', 'Did you drink any alcohol?', 'false', '7', %s, %s)
        """,
        # `day` is a DATE, so this lands at midnight UTC of the seeded day —
        # deliberately not older than the finance observation the ordering
        # assertions treat as the oldest seeded row.
        (_NOW.date(), _NOW, sync_version),
    )
    # The weekly Healthspan update: one event per week, anchored at the week's
    # first day like the journal's day (so, again, not the oldest seeded row).
    wh._command(
        """
        INSERT INTO @whoop_private_healthspan_weeks (account, week_start, week_end, whoop_age,
                                                    years_difference, chronological_age, pace_of_aging,
                                                    previous_whoop_age, previous_pace_of_aging,
                                                    synced_at, sync_version)
        VALUES ('z@x.test', %s, %s, 31.2, -0.6, 31.8, 0.9, 31.0, 0.5, %s, %s)
        """,
        (_NOW.date(), _NOW.date() + timedelta(days=6), _NOW, sync_version),
    )
    # WHOOP Coach: Zach's question (self), a hidden tool turn the adapter must
    # skip, and the coach's answer (background).
    for index, role, content, visible in (
        (0, "user", "Should I run today?", 1),
        (1, "tool", '{"recovery": 40}', 0),
        (2, "assistant", "Keep it easy today.", 1),
    ):
        wh._command(
            """
            INSERT INTO @whoop_private_coach_messages (account, conversation_id, message_id, message_index,
                                                      role, content, visible_to_user, conversation_title,
                                                      conversation_started_at, synced_at, sync_version)
            VALUES ('z@x.test', 'conv-1', %s, %s, %s, %s, %s, 'Is my run too much?', %s, %s, %s)
            """,
            (f"m{index}", index, role, content, visible, _NOW - timedelta(hours=2), _NOW, sync_version),
        )
    # Hacker News: a story Zach upvoted, his comment under it, a reply to that
    # comment and a stranger's sibling comment — one row per classification
    # branch (self / self / direct / cc).
    wh.insert_hacker_news_items(
        [
            {
                "account": "zachlatta", "item_id": "100", "item_type": "story", "author": "someone",
                "posted_at": _NOW - timedelta(hours=8), "title": "Show HN: a thing", "url": "https://example.test",
                "text": "", "body_text": "", "parent_id": "", "root_story_id": "100", "score": 42,
                "descendants": 3, "is_dead": 0, "is_deleted": 0, "kids_json": ["101", "103"],
                "raw_json": {"id": 100}, "fetched_at": _NOW, "first_seen_at": _NOW, "synced_at": _NOW,
            },
            {
                "account": "zachlatta", "item_id": "101", "item_type": "comment", "author": "zachlatta",
                "posted_at": _NOW - timedelta(hours=7), "title": "", "url": "",
                "text": "<p>nice &amp; useful</p>", "body_text": "nice & useful", "parent_id": "100",
                "root_story_id": "100", "score": 0, "descendants": 0, "is_dead": 0, "is_deleted": 0,
                "kids_json": ["102"], "raw_json": {"id": 101}, "fetched_at": _NOW, "first_seen_at": _NOW,
                "synced_at": _NOW,
            },
            {
                "account": "zachlatta", "item_id": "102", "item_type": "comment", "author": "replier",
                "posted_at": _NOW - timedelta(hours=6), "title": "", "url": "", "text": "thanks",
                "body_text": "thanks", "parent_id": "101", "root_story_id": "100", "score": 0,
                "descendants": 0, "is_dead": 0, "is_deleted": 0, "kids_json": [], "raw_json": {"id": 102},
                "fetched_at": _NOW, "first_seen_at": _NOW, "synced_at": _NOW,
            },
            {
                "account": "zachlatta", "item_id": "103", "item_type": "comment", "author": "stranger",
                "posted_at": _NOW - timedelta(hours=5), "title": "", "url": "", "text": "meh",
                "body_text": "meh", "parent_id": "100", "root_story_id": "100", "score": 0,
                "descendants": 0, "is_dead": 0, "is_deleted": 0, "kids_json": [], "raw_json": {"id": 103},
                "fetched_at": _NOW, "first_seen_at": _NOW, "synced_at": _NOW,
            },
        ]
    )
    wh.upsert_hacker_news_user_items(account="zachlatta", relation="upvoted", item_ids=["100"], now=_NOW)
    _seed_x(wh)
    _seed_github(wh)
    _seed_feed(wh)


def _seed_x(wh: PostgresWarehouse) -> None:
    """X: one post per classification branch (self / direct / self / direct /
    noise / self), oldest first: his post, a reply to him (his handle in a
    different case), a post he liked, a post X filed under his mentions, the
    post he quoted, and his repost."""

    def post(post_id: str, hours: int, author: str, text: str, **extra) -> dict:
        return {
            "account": "zachlatta", "post_id": post_id, "author_user_id": f"u-{author}",
            "author_screen_name": author, "author_name": author.title(), "created_at": _NOW - timedelta(hours=hours),
            "text": text, "lang": "en", "conversation_id": extra.pop("conversation_id", post_id),
            "url": f"https://x.com/{author}/status/{post_id}", "raw_json": {"rest_id": post_id},
            "synced_at": _NOW, "exported_at": _NOW, **extra,
        }

    wh.insert_x_posts(
        [
            post("x1", 9, "zachlatta", "Shipping a new warehouse source"),
            post(
                "x2", 8, "replier", "Congrats on the launch", conversation_id="x1",
                in_reply_to_post_id="x1", in_reply_to_user_id="u-zachlatta", in_reply_to_screen_name="ZachLatta",
            ),
            post("x3", 7, "writer", "A thread about databases"),
            post("x4", 6, "fan", "Look at what the team built"),
            post("x5", 5, "quoted", "The post that got quoted"),
            post("x6", 4, "zachlatta", "RT @writer: A thread about databases", is_retweet=1, retweeted_post_id="x3"),
            # Quote of Zach's own post x1 without @-mentioning him: still direct.
            post("x7", 3, "quoter", "Great launch!", is_quote=1, quoted_post_id="x1"),
        ]
    )
    wh.insert_x_user_posts(
        [
            {"account": "zachlatta", "post_id": post_id, "relation": relation, "discovered_at": _NOW, "synced_at": _NOW}
            for post_id, relation in (("x1", "authored"), ("x3", "liked"), ("x4", "mentioned"), ("x6", "authored"))
        ]
    )
    wh.insert_x_notifications(
        [
            # Like notification (cc), quote notification (direct), system notice (noise),
            # plus a TimelineTweet entry (is_tweet_entry=1) which must stay out of x_notification
            # because x_post already emits it.
            {
                "account": "zachlatta",
                "notification_id": "xn1",
                "interaction_type": "like",
                "notification_icon": "heart_icon",
                "message": "Synth A liked your post",
                "primary_actor_user_id": "701",
                "primary_actor_screen_name": "synth_a",
                "primary_actor_name": "Synth A",
                "actor_count": 1,
                "actors_json": [{"user_id": "701", "screen_name": "synth_a", "name": "Synth A"}],
                "target_post_id": "x1",
                "target_post_ids_json": ["x1"],
                "is_tweet_entry": 0,
                "occurred_at": _NOW - timedelta(hours=4),
                "sort_index": 100,
                "raw_json": {"id": "xn1"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            {
                "account": "zachlatta",
                "notification_id": "xn2",
                "interaction_type": "quote",
                "notification_icon": "quote_icon",
                "message": "Synth B quoted your post",
                "primary_actor_user_id": "702",
                "primary_actor_screen_name": "synth_b",
                "primary_actor_name": "Synth B",
                "actor_count": 1,
                "actors_json": [{"user_id": "702", "screen_name": "synth_b", "name": "Synth B"}],
                "target_post_id": "x1",
                "target_post_ids_json": ["x1"],
                "is_tweet_entry": 0,
                "occurred_at": _NOW - timedelta(hours=3),
                "sort_index": 101,
                "raw_json": {"id": "xn2"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            {
                "account": "zachlatta",
                "notification_id": "xn3",
                "interaction_type": "other",
                "notification_icon": "bird_icon",
                "message": "New login alert",
                "primary_actor_user_id": "",
                "primary_actor_screen_name": "",
                "primary_actor_name": "",
                "actor_count": 0,
                "actors_json": [],
                "target_post_id": "",
                "target_post_ids_json": [],
                "is_tweet_entry": 0,
                "occurred_at": _NOW - timedelta(hours=2),
                "sort_index": 102,
                "raw_json": {"id": "xn3"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            {
                "account": "zachlatta",
                "notification_id": "tweet-x2",
                "interaction_type": "reply",
                "notification_icon": "",
                "message": "Congrats on the launch",
                "primary_actor_user_id": "u-replier",
                "primary_actor_screen_name": "replier",
                "primary_actor_name": "replier",
                "actor_count": 1,
                "actors_json": [{"user_id": "u-replier", "screen_name": "replier", "name": "replier"}],
                "target_post_id": "x1",
                "target_post_ids_json": ["x1"],
                "is_tweet_entry": 1,
                "occurred_at": _NOW - timedelta(hours=8),
                "sort_index": 99,
                "raw_json": {"rest_id": "x2"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            # Grouped repost notification stays out of x_notification because
            # per-person reposts are emitted individually by x_post_engagement.
            {
                "account": "zachlatta",
                "notification_id": "xn-repost-grp",
                "interaction_type": "repost",
                "notification_icon": "retweet_icon",
                "message": "Synth R1 and 1 other reposted your post",
                "primary_actor_user_id": "901",
                "primary_actor_screen_name": "synth_r1",
                "primary_actor_name": "Synth R1",
                "actor_count": 2,
                "actors_json": [
                    {"user_id": "901", "screen_name": "synth_r1", "name": "Synth R1"},
                    {"user_id": "902", "screen_name": "synth_r2", "name": "Synth R2"},
                ],
                "target_post_id": "x1",
                "target_post_ids_json": ["x1"],
                "is_tweet_entry": 0,
                "occurred_at": _NOW - timedelta(hours=2),
                "sort_index": 104,
                "raw_json": {"id": "xn-repost-grp"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
        ]
    )
    wh.insert_x_post_engagements(
        [
            # Two individual reposters (both reach timeline as cc), one quote with
            # engagement_post_id (skipped because x_post already emits x7), one
            # quote expanded from a non-tweet notification (skipped because
            # x_notification already emits it), and one like (kept in base_x only).
            {
                "account": "zachlatta",
                "post_id": "x1",
                "actor_user_id": "901",
                "engagement_type": "repost",
                "actor_screen_name": "synth_r1",
                "actor_name": "Synth R1",
                "engagement_post_id": "",
                "occurred_at": _NOW - timedelta(hours=2),
                "first_seen_at": _NOW - timedelta(hours=2),
                "last_seen_at": _NOW,
                "source_method": "retweeters",
                "raw_json": {"rest_id": "901"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            {
                "account": "zachlatta",
                "post_id": "x1",
                "actor_user_id": "902",
                "engagement_type": "repost",
                "actor_screen_name": "synth_r2",
                "actor_name": "Synth R2",
                "engagement_post_id": "",
                "occurred_at": _NOW - timedelta(hours=1),
                "first_seen_at": _NOW - timedelta(hours=1),
                "last_seen_at": _NOW,
                "source_method": "retweeters",
                "raw_json": {"rest_id": "902"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            {
                "account": "zachlatta",
                "post_id": "x1",
                "actor_user_id": "u-quoter",
                "engagement_type": "quote",
                "actor_screen_name": "quoter",
                "actor_name": "Quoter",
                "engagement_post_id": "x7",
                "occurred_at": _NOW - timedelta(hours=3),
                "first_seen_at": _NOW - timedelta(hours=3),
                "last_seen_at": _NOW,
                "source_method": "quote_search",
                "raw_json": {"rest_id": "x7"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            {
                "account": "zachlatta",
                "post_id": "x1",
                "actor_user_id": "903",
                "engagement_type": "quote",
                "actor_screen_name": "synth_q3",
                "actor_name": "Synth Q3",
                "engagement_post_id": "",
                "occurred_at": _NOW - timedelta(hours=1),
                "first_seen_at": _NOW - timedelta(hours=1),
                "last_seen_at": _NOW,
                "source_method": "notification",
                "raw_json": {"id": "notif-q3"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            {
                "account": "zachlatta",
                "post_id": "x1",
                "actor_user_id": "701",
                "engagement_type": "like",
                "actor_screen_name": "synth_a",
                "actor_name": "Synth A",
                "engagement_post_id": "",
                "is_initial_snapshot": 0,
                "occurred_at": _NOW - timedelta(hours=4),
                "first_seen_at": _NOW - timedelta(hours=4),
                "last_seen_at": _NOW,
                "source_method": "notification",
                "raw_json": {"id": "xn1"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            # Historical first-walk repost (is_initial_snapshot=1) stays in base_x
            # so old reposts do not flood today's timeline.
            {
                "account": "zachlatta",
                "post_id": "x1",
                "actor_user_id": "904",
                "engagement_type": "repost",
                "actor_screen_name": "synth_r4_hist",
                "actor_name": "Synth R4 Hist",
                "engagement_post_id": "",
                "is_initial_snapshot": 1,
                "occurred_at": _NOW - timedelta(hours=1),
                "first_seen_at": _NOW - timedelta(hours=1),
                "last_seen_at": _NOW,
                "source_method": "retweeters",
                "raw_json": {"rest_id": "904"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
        ]
    )
    wh.insert_x_follower_events(
        [
            # Initial baseline snapshot (is_initial_snapshot=1) stays out of timeline.events.
            {
                "account": "zachlatta",
                "event_id": "follow:801:s0",
                "follower_user_id": "801",
                "screen_name": "synth_f1",
                "name": "Follower One",
                "event_type": "followed",
                "is_initial_snapshot": 1,
                "occurred_at": _NOW - timedelta(hours=6),
                "sweep_id": "s0",
                "raw_json": {"rest_id": "801"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            # Post-baseline follow and unfollow transitions reach timeline.events as cc.
            {
                "account": "zachlatta",
                "event_id": "follow:802:s1",
                "follower_user_id": "802",
                "screen_name": "synth_f2",
                "name": "Follower Two",
                "event_type": "followed",
                "is_initial_snapshot": 0,
                "occurred_at": _NOW - timedelta(hours=3),
                "sweep_id": "s1",
                "raw_json": {"rest_id": "802"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
            {
                "account": "zachlatta",
                "event_id": "unfollow:801:s1",
                "follower_user_id": "801",
                "screen_name": "synth_f1",
                "name": "Follower One",
                "event_type": "unfollowed",
                "is_initial_snapshot": 0,
                "occurred_at": _NOW - timedelta(hours=2),
                "sweep_id": "s1",
                "raw_json": {"rest_id": "801"},
                "exported_at": _NOW,
                "synced_at": _NOW,
            },
        ]
    )


def _gh_ts(hours: int) -> str:
    return (_NOW - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _seed_feed(wh) -> None:
    # Feed tab: one card, and one of each kind of phone event on it. Only the
    # opens (the card's url, then one of its extra links) and the dismiss are
    # timeline events; the impression, the close and the session rows are
    # telemetry.
    wh._command(
        "INSERT INTO @feed_items (item_id, source, item_key, title, body, url, site) "
        "VALUES ('hn:1', 'hn', '1', 'A synthetic story', 'about synthetic things', "
        "'https://example.test/story', 'example.test')"
    )
    for n, (event_type, metadata) in enumerate((
        ("session_start", "{}"), ("impression", "{}"), ("open", '{"mode": "browser"}'),
        ("close", "{}"),
        ("open", '{"mode": "browser", "url": "https://example.test/discussion", "link_index": 1}'), ("dismiss", '{"reason": "less_like_this"}'),
        ("save", "{}"), ("session_end", "{}"),
    )):
        wh._command(
            "INSERT INTO @feed_events (event_id, event_type, item_id, session_id, occurred_at, "
            "received_at, metadata) VALUES (%s, %s, %s, 's1', %s, %s, %s::jsonb)",
            (f"fe{n}", event_type, "" if event_type.startswith("session") else "hn:1",
             _NOW - timedelta(hours=6) + timedelta(minutes=n), _NOW, metadata),
        )


def _seed_github(wh) -> None:
    """One GitHub row per classification branch (asserted in test_backfill_normalizes_every_source)."""
    me = {"login": "zachlatta", "type": "User"}
    friend = {"login": "a-friend", "type": "User"}
    bot = {"login": "ci-helper[bot]", "type": "Bot"}
    wh.upsert_github_commits(
        [
            commit_row(
                "zachlatta",
                {
                    "sha": "abc123", "html_url": "https://example.test/c/abc123",
                    "repository": {"full_name": "zachlatta/demo", "private": False},
                    "author": me, "committer": me,
                    "commit": {
                        "message": "Fix the thing\n\nLonger body",
                        "author": {"name": "Z", "email": "z@example.test", "date": _gh_ts(9)},
                        "committer": {"date": _gh_ts(9)},
                    },
                },
                now=_NOW,
            )
        ]
    )
    wh.upsert_github_issues(
        [
            # His PR (self); a stranger's issue that @-mentions him (direct);
            # a stranger's issue elsewhere he later commented on (noise).
            issue_row("zachlatta", {
                "id": 1, "number": 7, "repository_url": "https://api.example.test/repos/org/app",
                "title": "Add widgets", "body": "This adds widgets", "state": "open", "user": me,
                "pull_request": {"merged_at": None}, "created_at": _gh_ts(20), "updated_at": _gh_ts(3),
                "labels": [{"name": "feature"}], "comments": 2,
            }, now=_NOW),
            issue_row("zachlatta", {
                "id": 2, "number": 8, "repository_url": "https://api.example.test/repos/org/app",
                "title": "Crash on start", "body": "@zachlatta can you look?", "state": "open", "user": friend,
                "created_at": _gh_ts(18), "updated_at": _gh_ts(4),
            }, now=_NOW),
            issue_row("zachlatta", {
                "id": 3, "number": 9, "repository_url": "https://api.example.test/repos/other/lib",
                "title": "Docs typo", "body": "fix docs", "state": "closed", "user": friend,
                "created_at": _gh_ts(30), "updated_at": _gh_ts(5),
            }, now=_NOW),
        ]
    )

    def comment(kind, cid, repo, number, issue_id, user, body, hours, **extra):
        item = {"id": cid, "user": user, "body": body, "html_url": f"https://example.test/{cid}", **extra}
        item["submitted_at" if kind == "review" else "created_at"] = _gh_ts(hours)
        return comment_row("zachlatta", kind, item, repo=repo, issue_number=number, issue_id=issue_id, now=_NOW)

    wh.upsert_github_comments(
        [
            # On his PR: a friend's approval (direct) and a bot (noise), plus
            # the empty COMMENTED envelope of an inline review (not an event).
            comment("review", 50, "org/app", 7, "1", friend, "", 6, state="APPROVED"),
            comment("issue_comment", 51, "org/app", 7, "1", bot, "Build passed", 7),
            comment("review", 52, "org/app", 7, "1", friend, "", 6, state="COMMENTED"),
            # On the docs issue: his comment (self), then a friend's reply a
            # day later in a thread he is active in (cc).
            comment("issue_comment", 53, "other/lib", 9, "3", me, "Happy to help", 28),
            comment("issue_comment", 54, "other/lib", 9, "3", friend, "Thanks, merged", 4),
        ]
    )
    wh.upsert_github_events(
        [
            event_row("zachlatta", {"id": "e1", "type": "WatchEvent", "actor": me, "repo": {"name": "org/cool"},
                                    "created_at": _gh_ts(2), "public": True, "payload": {"action": "started"}}, now=_NOW),
            event_row("zachlatta", {"id": "e2", "type": "PushEvent", "actor": me, "repo": {"name": "org/app"},
                                    "created_at": _gh_ts(1), "public": True, "payload": {}}, now=_NOW),
        ]
    )
    wh.insert_intelligence_bots(
        [
            {
                "account": "zach@example.com",
                "bot_id": "11111111-1111-4111-8111-111111111111",
                "slug": "ops-bot",
                "name": "Ops Bot",
                "role": "Operations helper",
                "is_primary": 0,
                "template": "blank",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "repo": "",
                "repo_url": "",
                "provider": "claude",
                "model": "claude-sonnet-5-5",
                "thinking": "",
                "bg_provider": "claude",
                "bg_model": "claude-sonnet-5-5",
                "bg_thinking": "",
                "notify_policy": "important",
                "comms_wakes_enabled": 1,
                "created_by": "account:owner",
                "created_at": _NOW - timedelta(hours=5),
                "updated_at": _NOW - timedelta(hours=5),
                "deleted_at": _EPOCH_TS,
                "raw_json": "{}",
                "ingested_at": _NOW,
                "sync_version": 1,
            }
        ]
    )
    wh.insert_intelligence_bot_messages(
        [
            {
                "account": "zach@example.com",
                "message_id": 101,
                "bot_id": "11111111-1111-4111-8111-111111111111",
                "thread_id": "22222222-2222-4222-8222-222222222222",
                "turn_id": "33333333-3333-4333-8333-333333333333",
                "role": "user",
                "origin_class": "owner",
                "author": "account:owner",
                "body": "Check the nightly build status",
                "created_at": _NOW - timedelta(hours=2),
                "steered_at": _EPOCH_TS,
                "raw_json": "{}",
                "ingested_at": _NOW,
                "sync_version": 1,
            },
            {
                "account": "zach@example.com",
                "message_id": 102,
                "bot_id": "11111111-1111-4111-8111-111111111111",
                "thread_id": "22222222-2222-4222-8222-222222222222",
                "turn_id": "33333333-3333-4333-8333-333333333333",
                "role": "bot",
                "origin_class": "bot",
                "author": "turn:33333333-3333-4333-8333-333333333333",
                "body": "All nightly builds are green.",
                "created_at": _NOW - timedelta(hours=1, minutes=59),
                "steered_at": _EPOCH_TS,
                "raw_json": "{}",
                "ingested_at": _NOW,
                "sync_version": 1,
            },
        ]
    )
    # Channels: one topic, where the owner asks and the bot answers.
    channels_stamp = {"account": "zach@example.com", "raw_json": "{}", "ingested_at": _NOW, "sync_version": 1}
    wh.reconcile_intelligence_comms_rows(
        "intelligence_comms_channels",
        [{**channels_stamp, "channel_id": "44444444-4444-4444-8444-444444444444", "slug": "ops", "name": "Ops",
          "description": "", "created_by": "owner", "created_at": _NOW - timedelta(hours=5), "archived_at": _EPOCH_TS}],
        account="zach@example.com",
    )
    wh.reconcile_intelligence_comms_rows(
        "intelligence_comms_topics",
        [{**channels_stamp, "topic_id": "55555555-5555-4555-8555-555555555555",
          "channel_id": "44444444-4444-4444-8444-444444444444", "title": "Nightly builds", "status": "open",
          "owner_bot_id": "", "decision_summary": "", "bot_turns_used": 0, "max_bot_turns": 12,
          "created_by": "owner", "created_at": _NOW - timedelta(hours=4), "last_message_at": _NOW - timedelta(hours=3),
          "waiting_since": _EPOCH_TS, "resolved_at": _EPOCH_TS}],
        account="zach@example.com",
    )
    wh.reconcile_intelligence_comms_rows(
        "intelligence_comms_messages",
        [
            {**channels_stamp, "message_id": 1, "topic_id": "55555555-5555-4555-8555-555555555555",
             "sender_type": "owner", "sender_bot_id": "", "turn_id": "", "body": "Who watches the nightly builds?",
             "mentions": [], "silent_mentions": [], "refs": [], "created_at": _NOW - timedelta(hours=4)},
            {**channels_stamp, "message_id": 2, "topic_id": "55555555-5555-4555-8555-555555555555",
             "sender_type": "bot", "sender_bot_id": "11111111-1111-4111-8111-111111111111", "turn_id": "",
             "body": "I do, every morning.", "mentions": [], "silent_mentions": [], "refs": [],
             "created_at": _NOW - timedelta(hours=3)},
        ],
        account="zach@example.com",
    )
    # Browser history: two real page views of one page 2h apart, a redirect
    # hop, a revisit inside 30 minutes, a reload and one web search. Only the
    # two page views and the search are timeline events.
    def _visit(visit_id, url_id, hours_ago, **overrides):
        row = {
            "account": "zach@example.com", "device": "testmac", "browser": "chrome",
            "profile": "Default", "visit_id": visit_id, "profile_name": "Personal",
            "url_id": url_id, "url": f"https://example.test/{url_id}", "host": "example.test",
            "title": f"Page {url_id}", "visited_at": _NOW - timedelta(hours=hours_ago),
            "transition": "link", "transition_raw": 0x30000000, "is_redirect": 0, "is_synced": 0,
            "from_visit_id": "0", "visit_duration_ms": 1000, "search_term": "", "raw_json": {},
            "exported_at": _NOW, "synced_at": _NOW, "sync_version": 1,
        }
        row.update(overrides)
        return row

    wh.insert_browser_history_visits(
        [
            _visit("1", "1", 4),
            _visit("2", "2", 3.99, is_redirect=1),
            _visit("3", "1", 3.8),
            _visit("4", "3", 3.5, transition="reload"),
            _visit("5", "4", 3, search_term="synthetic query", title="synthetic query - Search",
                   url="https://www.google.com/search?q=synthetic+query", host="www.google.com"),
            _visit("6", "1", 2),
        ]
    )

    # Android notifications: a message and its update, a re-post of the same
    # text, a group summary, a media notification, a promotion, the tap that
    # opened the message and the swipe that dismissed the promotion.
    def _notification(event_id, key, hours_ago, **overrides):
        row = {
            "account": "zach@example.com", "device": "testphone", "event_id": event_id,
            "event_type": "posted", "event_at": _NOW - timedelta(hours=hours_ago),
            "notification_key": key, "package_name": "com.example.chat", "app_label": "Chat",
            "notification_id": 1, "notification_tag": "", "user_id": "0",
            "posted_at": _NOW - timedelta(hours=hours_ago),
            "notification_when_at": _NOW - timedelta(hours=hours_ago),
            "channel_id": "messages", "channel_name": "Messages", "category": "msg",
            "group_key": "", "sort_key": "", "importance": 4, "is_group_summary": 0,
            "is_ongoing": 0, "is_clearable": 1, "is_conversation": 1, "is_group_conversation": 0,
            "flags": 0, "visibility": 0, "title": "Alex Example", "text": "lunch?", "sub_text": "",
            "big_text": "", "info_text": "", "summary_text": "", "conversation_title": "",
            "text_lines": [], "messages": [{"sender": "Alex Example", "text": "lunch?", "time_ms": 0}],
            "people": [], "actions": ["Reply", "Mark read"], "removal_reason": 0, "removal_reason_name": "",
            "content_sha256": "sha-lunch", "raw_json": {}, "exported_at": _NOW, "synced_at": _NOW,
            "sync_version": 1,
        }
        row.update(overrides)
        return row

    wh.insert_android_notification_events(
        [
            _notification("n1", "k-chat", 3),
            _notification("n2", "k-chat", 2.95),
            _notification("n3", "k-chat", 2.9, text="lunch at noon?", content_sha256="sha-noon"),
            _notification("n4", "k-summary", 2.9, is_group_summary=1, content_sha256="sha-summary"),
            _notification("n5", "k-media", 2.8, package_name="com.example.music", app_label="Music",
                          category="transport", is_ongoing=1, title="Some Song", text="Some Artist",
                          messages=[], content_sha256="sha-song"),
            _notification("n6", "k-promo", 2.7, package_name="com.example.shop", app_label="Shop",
                          category="", title="Sale today", text="Everything 20% off", messages=[],
                          content_sha256="sha-sale"),
            _notification("n7", "k-chat", 2.6, event_type="removed", text="lunch at noon?",
                          content_sha256="sha-noon", removal_reason=1, removal_reason_name="click"),
            _notification("n8", "k-promo", 2.5, event_type="removed", package_name="com.example.shop",
                          app_label="Shop", category="", title="Sale today", messages=[],
                          content_sha256="sha-sale", removal_reason=2, removal_reason_name="cancel"),
            _notification("n9", "k-summary", 2.45, event_type="removed", is_group_summary=1,
                          content_sha256="sha-summary", removal_reason=2, removal_reason_name="cancel"),
            # PDW's own alert, drawn as a conversation: machinery, not a person.
            _notification("n10", "k-pdw", 2.4, package_name="com.zachlatta.pdw", app_label="PDW",
                          title="Alex Example", content_sha256="sha-pdw"),
            # Android's events log: the tap behind n7 (which n7 then only
            # repeats), a button, an expansion Zach made and one he did not,
            # and the notification coming on screen. Only the key is logged.
            *(
                _notification(event_id, "k-chat", hours_ago, event_type=kind, event_source="system_log",
                              app_label="", title="", text="", messages=[], category="",
                              content_sha256="", raw_json=raw, action_index=index)
                for event_id, hours_ago, kind, raw, index in (
                    ("s1", 2.6 + 1 / 3600, "clicked", {}, 0),
                    ("s2", 2.55, "action_clicked", {}, 1),
                    ("s3", 2.54, "expansion", {"user_action": 1.0, "expanded": 1.0}, 0),
                    ("s4", 2.53, "expansion", {"user_action": 0, "expanded": 1}, 0),
                    ("s5", 2.52, "visibility", {"visible": 1}, 0),
                )
            ),
        ]
    )

    # Android messages: a text from a person (the oldest), Zach's reply, a
    # short-code text and an RCS conversation event with no text.
    def _android_message(key, hours_ago, **overrides):
        row = {
            "account": "zach@example.com", "device": "testphone", "message_key": key, "bugle_id": 1,
            "chat_key": "+15550000002", "chat_name": "Alex Example",
            "participants": [{"address": "+15550000002", "name": "Alex Example"}],
            "participant_count": 1, "is_group": 0, "protocol": 0, "protocol_name": "sms",
            "bugle_status": 100, "is_from_me": 0, "message_kind": "text",
            "sender_address": "+15550000002", "sender_name": "Alex Example",
            "self_address": "+15550000001", "sim_name": "Example Carrier",
            "message_at": _NOW - timedelta(hours=hours_ago), "sent_at": _NOW - timedelta(hours=hours_ago),
            "subject": "", "body_text": "lunch?",
            "parts": [{"content_type": "text/plain", "text": "lunch?"}], "attachment_count": 0,
            "is_read": 1, "is_seen": 1, "is_hidden": 0, "telephony_uri": key, "rcs_message_id": "",
            "raw_json": {}, "exported_at": _NOW, "synced_at": _NOW, "sync_version": 1,
        }
        row.update(overrides)
        return row

    wh.insert_android_messages(
        [
            _android_message("content://sms/1", 4),
            _android_message("content://sms/2", 3.9, is_from_me=1, bugle_status=2, body_text="sure",
                             sender_address="+15550000001", sender_name=""),
            _android_message("content://sms/3", 3.8, chat_key="12345", chat_name="12345",
                             sender_address="12345", sender_name="", body_text="Your code is 000000"),
            _android_message("content://mms/4", 3.7, protocol=3, protocol_name="rcs", bugle_status=233,
                             message_kind="system", body_text="", parts=[]),
        ]
    )

    # Screen timelapse: crobat's two displays at one moment, the moment's
    # tree, and one phone frame with no tree at all.
    for device, display, hours_ago, name in (
        ("crobat", 1, 1.5, "periodic-screenshot-2026-06-23_10-30-00-display-1.heic"),
        ("crobat", 2, 1.5, "periodic-screenshot-2026-06-23_10-30-00-display-2.heic"),
        ("joltik", 1, 1.25, "phone-screenshot-2026-06-23_10-45-00.png"),
    ):
        wh._command(
            """
            INSERT INTO @screen_timelapse_screenshots (device, captured_at, display_index,
                source_filename, content_sha256, mime_type, size_bytes, storage_backend,
                storage_key, storage_file_id, ingested_at)
            VALUES (%s, %s, %s, %s, %s, 'image/heic', 480000, 'google_drive', %s, %s, %s)
            """,
            (device, _NOW - timedelta(hours=hours_ago), display, name, f"sha-{device}-{display}",
             f"screen-timelapse/library/{name}", f"fid-{device}-{display}", _NOW),
        )
    wh._command(
        """
        INSERT INTO @screen_timelapse_accessibility_trees (device, captured_at, source_filename,
            content_sha256, mime_type, size_bytes, storage_backend, storage_key, storage_file_id,
            ingested_at)
        VALUES ('crobat', %s, 'periodic-screenshot-2026-06-23_10-30-00.ax.json.gz', 'sha-tree',
            'application/gzip', 40000, 'google_drive', 'k', 'fid-tree', %s)
        """,
        (_NOW - timedelta(hours=1.5), _NOW),
    )


# The seeded fixture rows exercise one classification branch per adapter:
# gmail addressed directly to the account (2), a member-channel slack message
# from someone else (3), a 1:1 iMessage in a chat Zach replies in (2, plus
# his own reply at 1), an unknown-roster whatsapp group (3), a session Zach
# prompted (1), his own notes/memos (1), a calendar event he organizes (1),
# an unstarred drive file (3), contact churn (5: sync machinery), device
# telemetry vs a workout he did and a journal answer he typed (4 vs 1), and
# the warehouse's own machinery (5).
# Every adapter appears: test_expected_fixtures_cover_every_adapter pins the
# keys to the registry, so a new adapter cannot ship without a tier assertion.
EXPECTED_SEEDED_PRIORITIES = {
    "gmail_email": "direct",
    "slack_message": "noise",
    "slack_file": "noise",
    "apple_message": "direct",
    "whatsapp_message": "cc",
    "agent_session": "self",
    "agent_session_turn": "self",
    "apple_note_revision": "self",
    "voice_memo": "self",
    "calendar_event": "self",
    "drive_file": "background",
    "photo": "self",
    "contact_update": "background",
    "apple_contact_update": "background",
    "resideo_thermostat_reading": "noise",
    "comma_drive": "self",
    "whoop_cycle": "noise",
    "whoop_recovery": "noise",
    "whoop_sleep": "noise",
    "whoop_workout": "self",
    "whoop_private_journal": "self",
    "whoop_private_healthspan": "noise",
    # Newest-first, last row kept: Zach's own question, which is his words.
    "whoop_private_coach": "self",
    # Four seeded rows, one per branch, asserted individually in
    # test_backfill_normalizes_every_source; this dict is built newest-first
    # and keeps the LAST row per adapter, which is the upvoted story (self).
    "hacker_news_item": "self",
    # Oldest seeded post: Zach's own.
    "x_post": "self",
    # Oldest seeded notification: like (cc); oldest post-baseline follower event: follow (cc);
    # oldest seeded post engagement: repost (cc).
    "x_notification": "cc",
    "x_follower_event": "cc",
    "x_post_engagement": "cc",
    # Oldest row per adapter: his commit, the old docs issue (noise), his own
    # comment on it (self) and the star (self).
    "github_commit": "self",
    "github_issue": "noise",
    "github_comment": "self",
    "github_event": "self",
    "intelligence_bot_message": "self",
    # The oldest seeded post is the owner's own.
    "intelligence_comms_message": "self",
    "browser_visit": "self",
    "browser_search": "self",
    # The oldest seeded notification is the one-to-one message.
    "android_location": "noise",
    "android_notification": "direct",
    "android_notification_opened": "self",
    # The oldest seeded text is from a person.
    "android_message": "direct",
    "android_notification_action": "self",
    # A frame of Zach's own screen is telemetry about him, the tier his own
    # health telemetry is in.
    "screen_capture": "noise",
    "feed_engagement": "self",
    "finance_transaction": "self",
    "finance_observation": "background",
    "manual_finance_document": "self",
    # Zach put the paper on the scanner and pressed Start.
    "scan_document": "self",
    "muse_file": "background",
    "mutation": "background",
    "mutation_request": "background",
    "enrichment_run": "background",
}

EXPECTED_SEEDED_EVENTS = {
    "android_location": 1,
    "resideo_thermostat_reading": 1,
    "comma_drive": 1,
    "gmail_email": 1,
    "slack_message": 1,
    "slack_file": 1,
    "apple_message": 2,
    "whatsapp_message": 1,
    "agent_session": 1,
    "agent_session_turn": 2,
    "apple_note_revision": 1,
    # One adapter, two seeded sources: the Apple memo and the Alice recording.
    "voice_memo": 3,
    "calendar_event": 1,
    "drive_file": 1,
    "photo": 1,
    "contact_update": 1,
    "apple_contact_update": 1,
    "whoop_cycle": 1,
    "whoop_recovery": 1,
    "whoop_sleep": 1,
    "whoop_workout": 1,
    "whoop_private_journal": 1,
    "whoop_private_healthspan": 1,
    # The hidden tool turn is machinery, not conversation.
    "whoop_private_coach": 2,
    "hacker_news_item": 4,
    "x_post": 7,
    # 3 non-tweet notifications (xn1 like, xn2 quote, xn3 system); tweet-x2 and xn-repost-grp are skipped.
    "x_notification": 3,
    # 2 post-baseline transitions (follow:802, unfollow:801); baseline follow:801 is skipped.
    "x_follower_event": 2,
    # 2 individual reposts (901, 902); quotes (x7 via x_post, 903 via x_notification) and like 701 are skipped.
    "x_post_engagement": 2,
    "github_commit": 1,
    "github_issue": 3,
    # The empty COMMENTED review envelope is not an event.
    "github_comment": 4,
    # Only the star: a push duplicates commit search.
    "github_event": 1,
    "intelligence_bot_message": 2,
    "intelligence_comms_message": 2,
    # Visits 1 and 6 of one page; 2 (redirect), 3 (revisit within 30 min) and
    # 4 (reload) stay in base_browser_history only.
    "browser_visit": 2,
    "browser_search": 1,
    # The message, its update, the media, the promotion and PDW's own alert;
    # the re-post of the same text and the group summary stay in
    # base_android_notifications.
    "android_notification": 5,
    # The tap, once: the system log's click, not the listener's removal
    # that repeats it.
    "android_notification_opened": 1,
    # The text, the reply and the short code; the conversation event stays in base.
    "android_message": 3,
    # The swipe, the button and the expansion Zach made.
    "android_notification_action": 3,
    # One per capture moment: crobat's second display is the same moment.
    "screen_capture": 2,
    # two opens + dismiss; impression, close and the session rows stay in base_feed.
    "feed_engagement": 4,
    "finance_transaction": 1,
    "finance_observation": 1,
    "manual_finance_document": 1,
    "scan_document": 1,
    "muse_file": 1,
    "mutation": 1,
    "mutation_request": 1,
    "enrichment_run": 1,
}


def test_backfill_normalizes_every_source(warehouse):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse)
    try:
        stats = engine.run()
    finally:
        engine.close()
    by_adapter = {s.adapter: s for s in stats}
    for adapter, expected in EXPECTED_SEEDED_EVENTS.items():
        assert by_adapter[adapter].backfill_rows == expected, adapter
        assert by_adapter[adapter].backfill_done, adapter

    rows = warehouse._query_dicts(
        "SELECT * FROM @timeline_events ORDER BY occurred_at DESC"
    )
    assert len(rows) == sum(EXPECTED_SEEDED_EVENTS.values())
    # Newest first: several sources share NOW-1h; finance observations include older days.
    assert rows[0]["occurred_at"] == _NOW - timedelta(hours=1)
    assert rows[-1]["adapter"] == "finance_observation"

    gmail = next(row for row in rows if row["adapter"] == "gmail_email")
    assert gmail["source"] == "gmail"
    assert gmail["kind"] == "email"
    assert gmail["actor"] == "alice@example.test"
    assert gmail["title"] == "Hello world"
    assert gmail["source_table"] == "gmail_messages"
    assert gmail["source_pk"] == {"account": "z@x.test", "message_id": "m1"}
    assert gmail["metadata"]["thread_id"] == "th1"
    assert "Hello world" in gmail["search_text"]
    assert "hi there" in gmail["search_text"]

    slack = next(r for r in rows if r["adapter"] == "slack_message")
    assert slack["actor"] == "alice"
    assert slack["context"] == "#general"
    assert slack["snippet"] == "slack says hi"
    assert "slack says hi" in slack["search_text"]

    imsg = next(
        r for r in rows
        if r["adapter"] == "apple_message" and not r["metadata"]["from_me"]
    )
    assert imsg["actor"] == "+15551234567"
    assert imsg["context"] == "Family"

    session = next(r for r in rows if r["adapter"] == "agent_session")
    assert session["source"] == "claude_code"
    assert session["title"] == "Fix the bug"
    assert session["context"] == "/repo"
    assert session["metadata"]["events"] == 2
    assert session["end_ts"] > session["occurred_at"]
    assert "fix the bug" in session["search_text"]
    # Transcript content is indexed per turn, not on the session row: one
    # session-sized document diluted BM25 relevance and hid the matched turn
    # outside the search preview.
    assert "done" not in session["search_text"]

    drive = next(r for r in rows if r["adapter"] == "drive_file")
    # The file id is searchable: an agent holding a Drive id (from a URL or
    # an email) must be able to reach the file itself, not only the mail
    # that mentions it.
    assert "f1" in drive["search_text"].split()
    assert "Design doc" in drive["search_text"]

    turns = [r for r in rows if r["adapter"] == "agent_session_turn"]
    assert len(turns) == 2
    assert {t["kind"] for t in turns} == {"agent_turn"}
    assert {t["source"] for t in turns} == {"claude_code"}
    assert {t["context"] for t in turns} == {"claude_code|sess1"}
    # The typed turn is his; the model's reply is machinery.
    assert {t["actor"]: t["priority"] for t in turns} == {"user": "self", "assistant": "background"}
    reply = next(t for t in turns if t["metadata"]["role"] == "assistant")
    assert reply["actor"] == "assistant"
    assert "done" in reply["search_text"]
    assert reply["source_pk"]["session_id"] == "sess1"
    assert reply["metadata"]["seq"] == 1

    memos = [r for r in rows if r["adapter"] == "voice_memo"]
    assert {r["metadata"]["voice_source"] for r in memos} == {
        "apple_voice_memos",
        "alice_voice_recordings",
        "apple_notes",
    }
    note_audio = next(r for r in memos if r["metadata"]["voice_source"] == "apple_notes")
    assert note_audio["source_pk"]["recording_id"] == "note-audio-1"
    assert note_audio["title"] == "Groceries"  # the note's title until an enrichment names it
    memo = next(r for r in memos if r["metadata"]["voice_source"] == "apple_voice_memos")
    assert memo["title"] == "Standup notes"
    assert memo["snippet"] == "we discussed things"

    alice = next(r for r in memos if r["metadata"]["voice_source"] == "alice_voice_recordings")
    assert alice["title"] == "Alice walk"
    # The second source is on the SAME adapter, so it inherits every field the
    # first one has -- including the summary a transcript will later fill in.
    assert alice["source_pk"]["recording_id"] == "alice-rec1"

    transaction = next(r for r in rows if r["adapter"] == "finance_transaction")
    assert transaction["title"] == "Cafe"
    assert transaction["snippet"] == "-12.34 USD"
    assert transaction["context"] == "Example Bank · Checking"

    observation = next(r for r in rows if r["adapter"] == "finance_observation")
    assert observation["title"] == "Checking balance"
    assert observation["snippet"] == "1234.56 USD"

    document = next(r for r in rows if r["adapter"] == "manual_finance_document")
    assert document["metadata"]["evidence_only"] is True
    assert document["title"] == "statement.pdf"
    assert document["snippet"] == "Monthly checking statement"

    scanned = next(r for r in rows if r["adapter"] == "scan_document")
    assert (scanned["source"], scanned["kind"], scanned["actor"]) == ("scans", "scan", "me")
    assert scanned["title"] == "Duplex color scan, 4 pages"
    assert scanned["context"] == "Test MFC Scanner"
    # The vision pass's reading of the PDF is the snippet, and searchable.
    assert scanned["snippet"] == "Lease renewal letter from a property manager"
    assert "Lease renewal" in scanned["search_text"]
    assert scanned["source_pk"] == {"account": "z@x.test", "scan_id": "scan1"}
    assert scanned["metadata"]["storage_file_id"] == "drive-scan1"
    assert scanned["metadata"]["is_duplex"] is True

    cal = next(r for r in rows if r["adapter"] == "calendar_event")
    assert cal["end_ts"] > cal["occurred_at"]

    photo = next(r for r in rows if r["adapter"] == "photo")
    assert photo["source"] == "photos"
    assert photo["kind"] == "photo"
    assert photo["actor"] == "me"
    assert photo["title"] == "IMG_0001.HEIC"
    assert photo["source_table"] == "photo_assets"
    assert photo["source_pk"] == {"photo_id": "ph1"}
    assert photo["metadata"]["thumbnail_file_id"] == "drive-th1"
    assert photo["metadata"]["camera_model"] == "iPhone 16 Pro"
    # The AI caption (keyed by the thumbnail sha) is the snippet and searchable.
    assert "golden retriever" in photo["snippet"]
    assert "golden retriever" in photo["search_text"]

    priorities = {row["adapter"]: row["priority"] for row in rows}
    assert priorities == EXPECTED_SEEDED_PRIORITIES

    # Hacker News: one row per classification branch, and the discussion is
    # one context so timeline.context() returns the thread.
    hn = {r["source_pk"]["item_id"]: r for r in rows if r["adapter"] == "hacker_news_item"}
    assert {k: v["priority"] for k, v in hn.items()} == {
        "100": "self",  # upvoted story by someone else
        "101": "self",  # Zach's own comment
        "102": "direct",  # a reply to Zach's comment
        "103": "noise",  # a stranger's comment elsewhere in the thread: nobody is talking to Zach
    }
    assert {v["context"] for v in hn.values()} == {"100"}
    assert hn["100"]["title"] == "HN: Show HN: a thing"
    assert hn["101"]["title"] == "Re: Show HN: a thing"
    assert hn["101"]["snippet"] == "nice & useful"
    assert hn["100"]["metadata"]["relations"] == ["upvoted"]
    assert hn["100"]["source_table"] == "hacker_news_items"
    assert hn["102"]["actor"] == "replier"

    # X: one row per classification branch; a reply shares its thread's context.
    x_posts = {r["source_pk"]["post_id"]: r for r in rows if r["adapter"] == "x_post"}
    assert {k: v["priority"] for k, v in x_posts.items()} == {
        "x1": "self",  # his post
        "x2": "direct",  # a reply to him
        "x3": "self",  # a post he liked
        "x4": "direct",  # filed under his mentions
        "x5": "noise",  # context that rode along
        "x6": "self",  # his repost
        "x7": "cc",  # a quote of his post without an @-mention: talk about him, not to him
    }
    assert x_posts["x2"]["context"] == x_posts["x1"]["context"] == "x1"
    assert x_posts["x1"]["title"] == "X: @zachlatta"
    assert x_posts["x2"]["title"] == "X: @replier replied to @ZachLatta"
    assert x_posts["x6"]["title"] == "X: @zachlatta reposted"
    assert x_posts["x2"]["actor"] == "@replier"
    assert x_posts["x2"]["metadata"]["post_kind"] == "reply"
    assert x_posts["x6"]["metadata"]["post_kind"] == "repost"
    assert x_posts["x3"]["metadata"]["relations"] == ["liked"]
    assert x_posts["x1"]["snippet"] == "Shipping a new warehouse source"
    assert x_posts["x1"]["source_table"] == "x_posts"

    x_notifs = {r["source_pk"]["notification_id"]: r for r in rows if r["adapter"] == "x_notification"}
    assert {k: v["priority"] for k, v in x_notifs.items()} == {
        "xn1": "cc",
        "xn2": "cc",  # a quote: talk about him in public
        "xn3": "noise",
    }
    assert x_notifs["xn1"]["context"] == "x1"
    assert x_notifs["xn1"]["actor"] == "@synth_a"

    x_foll = {r["source_pk"]["event_id"]: r for r in rows if r["adapter"] == "x_follower_event"}
    assert {k: v["priority"] for k, v in x_foll.items()} == {
        "follow:802:s1": "cc",
        "unfollow:801:s1": "cc",
    }
    assert x_foll["unfollow:801:s1"]["title"] == "X: @synth_f1 unfollowed you"

    x_eng = {
        (r["source_pk"]["actor_user_id"], r["source_pk"]["engagement_type"]): r
        for r in rows
        if r["adapter"] == "x_post_engagement"
    }
    assert {k: v["priority"] for k, v in x_eng.items()} == {
        ("901", "repost"): "cc",
        ("902", "repost"): "cc",
    }
    assert x_eng[("901", "repost")]["actor"] == "@synth_r1"
    assert x_eng[("901", "repost")]["context"] == "x1"
    assert x_eng[("901", "repost")]["title"] == "X: @synth_r1 reposted your post"
    assert "Shipping a new warehouse source" in x_eng[("901", "repost")]["snippet"]

    # GitHub: one row per classification branch.
    gh = {r["event_id"].split("|", 1)[1]: r for r in rows if r["source"] == "github"}
    assert {k: v["priority"] for k, v in gh.items()} == {
        "zachlatta/demo|abc123": "self",  # his commit
        "1": "self",  # his PR
        "2": "direct",  # an issue that @-mentions him
        "3": "noise",  # someone else's issue he only joined later
        "review|50": "direct",  # an approval on his PR
        "issue_comment|51": "noise",  # a bot on his PR
        "issue_comment|53": "self",  # his own comment
        "issue_comment|54": "cc",  # a reply in a thread he was active in
        "e1": "self",  # a star
    }
    assert gh["1"]["context"] == "org/app#7"
    assert gh["1"]["title"] == "PR org/app#7: Add widgets"
    assert gh["review|50"]["title"] == "Approved org/app#7: Add widgets"
    assert gh["review|50"]["context"] == "org/app#7"
    assert gh["zachlatta/demo|abc123"]["title"] == "Commit to zachlatta/demo: Fix the thing"
    assert gh["e1"]["title"] == "Starred org/cool"
    assert gh["1"]["metadata"]["subtype"] == "pull_request"
    browser = {r["source_pk"]["visit_id"]: r for r in rows if r["source"] == "browser_history"}
    assert set(browser) == {"1", "5", "6"}
    assert browser["1"]["kind"] == "visit"
    assert browser["1"]["title"] == "Page 1"
    assert browser["1"]["snippet"] == "https://example.test/1"
    assert browser["1"]["metadata"]["url"] == "https://example.test/1"
    assert browser["1"]["source_table"] == "browser_history_visits"
    assert browser["5"]["kind"] == "search"
    assert browser["5"]["title"] == "Searched: synthetic query"
    assert "synthetic query" in browser["5"]["search_text"]
    assert browser["1"]["context"] == browser["5"]["context"]
    notifications = {r["source_pk"]["event_id"]: r for r in rows if r["source"] == "android_notifications"}
    assert set(notifications) == {"n1", "n3", "n5", "n6", "n8", "n10", "s1", "s2", "s3"}
    assert notifications["n1"]["kind"] == "notification"
    assert notifications["n1"]["title"] == "Chat: Alex Example"
    assert notifications["n1"]["actor"] == "Alex Example"
    assert notifications["n1"]["priority"] == "direct"
    assert "lunch at noon?" in notifications["n3"]["search_text"]
    assert "[]" not in notifications["n6"]["search_text"]
    assert notifications["n5"]["priority"] == "noise", "an ongoing status alert is a system notice"
    assert notifications["n6"]["priority"] == "noise"
    assert notifications["n10"]["priority"] == "background"
    assert notifications["s1"]["kind"] == "opened"
    assert notifications["s1"]["title"] == "Opened: Chat: Alex Example"
    assert notifications["s1"]["priority"] == "self"
    assert "lunch at noon?" in notifications["s1"]["search_text"]
    assert notifications["s2"]["title"] == 'Pressed "Mark read" on: Chat: Alex Example'
    assert notifications["s3"]["title"] == "Expanded: Chat: Alex Example"
    assert notifications["n8"]["title"] == "Dismissed: Shop: Sale today"
    assert notifications["n8"]["kind"] == "notification_action"
    assert notifications["s2"]["metadata"]["event_source"] == "system_log"
    assert notifications["n1"]["source_table"] == "android_notification_events"
    screens = {r["source_pk"]["device"]: r for r in rows if r["source"] == "screen_timelapse"}
    assert set(screens) == {"crobat", "joltik"}
    assert screens["crobat"]["kind"] == "screen_capture"
    assert screens["crobat"]["title"] == "crobat screen"
    assert screens["crobat"]["source_table"] == "screen_timelapse_screenshots"
    assert screens["crobat"]["source_pk"]["display_index"] == 1
    assert screens["crobat"]["metadata"]["storage_file_id"] == "fid-crobat-1"
    # Raw frames carry no text yet, so they stay out of search until the
    # enrichment step gives them some.
    assert screens["crobat"]["search_text"] == ""
    feed = {r["source_pk"]["event_id"]: r for r in rows if r["source"] == "feed"}
    assert set(feed) == {"fe2", "fe4", "fe5", "fe6"}
    assert feed["fe6"]["title"] == "Saved for later: A synthetic story"
    assert feed["fe4"]["title"] == "Opened: A synthetic story"
    assert feed["fe4"]["metadata"]["url"] == "https://example.test/discussion"
    assert feed["fe2"]["metadata"]["url"] == "https://example.test/story"
    assert feed["fe2"]["title"] == "Opened: A synthetic story"
    assert feed["fe5"]["metadata"]["reason"] == "less_like_this"
    assert feed["fe4"]["context"] == "s1"
    assert "synthetic things" in feed["fe4"]["search_text"]

    # Second run is a no-op: nothing new, no seq churn. Keyed on the real
    # primary key: event_id alone is only unique within an adapter, and the
    # whoop cycle/recovery adapters legitimately share one (account, cycle_id).
    seqs_before = {(row["adapter"], row["event_id"]): row["seq"] for row in rows}
    engine2 = _engine(warehouse)
    try:
        stats2 = engine2.run()
    finally:
        engine2.close()
    assert all(s.backfill_rows == 0 and s.incremental_rows == 0 for s in stats2)
    rows_after = warehouse._query_dicts("SELECT adapter, event_id, seq FROM @timeline_events")
    assert {(r["adapter"], r["event_id"]): r["seq"] for r in rows_after} == seqs_before


def test_a_whoop_journal_day_that_lands_weeks_late_still_reaches_the_timeline(warehouse):
    """Incremental sync follows when the row was written, not the day it is about."""
    _ensure_all_source_tables(warehouse)

    def answer(day, written):
        warehouse._command(
            """
            INSERT INTO @whoop_private_journal_entries (account, day, question_id, question_text,
                                                       answer, synced_at)
            VALUES ('z@x.test', %s, '62', 'Did you nap?', 'true', %s)
            """,
            (day, written),
        )

    late_day = _NOW.date() - timedelta(days=20)
    answer(_NOW.date(), _NOW)
    engine = _engine(warehouse, adapters=[adapter_by_name("whoop_private_journal")])
    try:
        engine.run()
        answer(late_day, _NOW + timedelta(minutes=15))
        stats = engine.run()
    finally:
        engine.close()

    assert stats[0].backfill_rows == 0
    assert stats[0].incremental_rows == 1
    rows = warehouse._query_dicts("SELECT occurred_at, priority FROM @timeline_events ORDER BY occurred_at")
    assert [(row["occurred_at"].date(), row["priority"]) for row in rows] == [
        (late_day, "self"),
        (_NOW.date(), "self"),
    ]


def test_priority_classifies_self_direct_mention_bulk_and_cron(warehouse):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    # My own slack message -> self.
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, text, synced_at)
        VALUES ('z', 'T1', 'C1', '3000.1', %s, 'UME', 'shipping it', %s)
        """,
        (_NOW, _NOW),
    )
    # A mention of me in a member channel -> direct.
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, text, synced_at)
        VALUES ('z', 'T1', 'C1', '3000.2', %s, 'U1', 'hey <@UME> take a look', %s)
        """,
        (_NOW, _NOW),
    )
    # A DM from a real person -> direct.
    warehouse._command(
        """
        INSERT INTO @slack_conversations (account, team_id, conversation_id, is_im)
        VALUES ('z', 'T1', 'D1', 1)
        """
    )
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, text, synced_at)
        VALUES ('z', 'T1', 'D1', '3000.3', %s, 'U1', 'lunch?', %s)
        """,
        (_NOW, _NOW),
    )
    # A bot post in the member channel -> noise.
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, bot_id, text, synced_at)
        VALUES ('z', 'T1', 'C1', '3000.4', %s, '', 'B1', 'deploy finished', %s)
        """,
        (_NOW, _NOW),
    )
    # A promo email addressed directly to me is still bulk -> noise.
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, internal_date, subject, from_address,
                                    to_addresses, label_ids, synced_at)
        VALUES ('z@x.test', 'm-promo', %s, 'SALE', 'deals@shop.example',
                %s, %s, %s)
        """,
        (_NOW, ["z@x.test"], ["CATEGORY_PROMOTIONS", "INBOX"], _NOW),
    )
    # A reply by someone else in a thread I participated in -> direct.
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts, thread_ts,
                                    message_datetime, user_id, text, synced_at)
        VALUES ('z', 'T1', 'C1', '4000.1', '4000.1', %s, 'UME', 'starting a thread', %s),
               ('z', 'T1', 'C1', '4000.2', '4000.1', %s, 'U1', 'replying to zach', %s)
        """,
        (_NOW, _NOW, _NOW, _NOW),
    )
    # Slack narrating that I was added to a channel is not my action -> noise.
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, subtype, text, synced_at)
        VALUES ('z', 'T1', 'C1', '3000.5', %s, 'UME', 'channel_join',
                '<@UME> has joined the channel', %s)
        """,
        (_NOW, _NOW),
    )
    # A drive file I own and last modified myself -> self; my file edited by
    # someone else keeps me in the loop -> cc.
    warehouse._command(
        """
        INSERT INTO @google_drive_files (account, file_id, name, owners_json,
                                        last_modifying_user, modified_time, ingested_at)
        VALUES ('z@x.test', 'f-mine', 'journal.txt',
                '[{"displayName": "Zach Latta", "emailAddress": "z@x.test"}]'::jsonb,
                'Zach Latta', %s, %s),
               ('z@x.test', 'f-shared', 'proposal.doc',
                '[{"displayName": "Zach Latta", "emailAddress": "z@x.test"}]'::jsonb,
                'Someone Else', %s, %s)
        """,
        (_NOW, _NOW, _NOW, _NOW),
    )
    # Uncategorized automation: broadcast senders -> noise; transactional
    # senders -> cc tier; both even when addressed straight to me.
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, internal_date, subject, from_address,
                                    to_addresses, synced_at)
        VALUES ('z@x.test', 'm-noreply', %s, 'Weekly digest', 'noreply@service.example', %s, %s),
               ('z@x.test', 'm-notify', %s, 'Receipt attached', 'receipts@service.example', %s, %s)
        """,
        (_NOW, ["z@x.test"], _NOW, _NOW, ["z@x.test"], _NOW),
    )
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, internal_date, subject, from_address,
                                    to_addresses, label_ids, synced_at)
        VALUES ('z@x.test', 'm-starred', %s, 'Contract', 'lawyer@firm.example', %s, %s, %s)
        """,
        (_NOW, ["z@x.test"], ["STARRED", "INBOX"], _NOW),
    )
    # A business/RCS sender (not a phone number, not an email) -> noise.
    warehouse._command(
        """
        INSERT INTO @apple_message_handles (account, handle_id, address)
        VALUES ('z@x.test', 'h-biz', 'some_airline_dsqx1')
        """
    )
    warehouse._command(
        """
        INSERT INTO @apple_messages (account, message_id, handle_id, body_text, message_at,
                                    is_from_me, ingested_at)
        VALUES ('z@x.test', 'am-biz', 'h-biz', 'Your flight changed', %s, 0, %s)
        """,
        (_NOW, _NOW),
    )
    # The warehouse's own excluded Drive storage blobs -> background.
    warehouse._command(
        """
        INSERT INTO @google_drive_files (account, file_id, name, is_excluded, modified_time, ingested_at)
        VALUES ('z@x.test', 'f-excluded', 'blob-shard.bin', 1, %s, %s)
        """,
        (_NOW, _NOW),
    )
    # An openclaw cron heartbeat session -> background.
    for seq, (role, text) in enumerate([("user", "[cron:abc123 Monitor things] Run checks"), ("assistant", "ok")]):
        warehouse._command(
            """
            INSERT INTO @openclaw_events (source, session_id, event_uuid, seq, occurred_at,
                                              role, text, ingested_at)
            VALUES ('openclaw', 'cron-sess', %s, %s, %s, %s, %s, %s)
            """,
            (f"c{seq}", seq, _NOW, role, text, _NOW),
        )

    engine = _engine(warehouse)
    try:
        engine.run()
    finally:
        engine.close()

    def priority_of(event_id: str) -> str:
        return warehouse._query(
            "SELECT priority FROM @timeline_events WHERE event_id = %s", (event_id,)
        )[0][0]

    assert priority_of("z|T1|C1|3000.1") == "self", "my own message is self-priority"
    assert priority_of("z|T1|C1|3000.2") == "direct", "a mention of me is direct"
    assert priority_of("z|T1|D1|3000.3") == "direct", "a DM is direct"
    assert priority_of("z|T1|C1|3000.4") == "noise", "bot posts are noise"
    assert priority_of("z|T1|C1|4000.2") == "direct", "a reply in my thread is direct"
    assert priority_of("z@x.test|f-mine") == "self", "my own drive edits are self"
    assert priority_of("z@x.test|f-shared") == "cc", "someone editing my file keeps me in the loop"
    assert priority_of("z|T1|C1|3000.5") == "noise", "a channel_join narrated by Slack is not his action"
    assert priority_of("z@x.test|am-biz") == "noise", "business/RCS senders are noise"
    assert priority_of("z@x.test|f-excluded") == "background", "warehouse-excluded drive blobs are background"
    assert priority_of("z@x.test|m-promo") == "noise", "promos are noise even when addressed to me"
    assert priority_of("z@x.test|m-noreply") == "noise", "broadcast senders are noise"
    assert priority_of("z@x.test|m-notify") == "noise", "pure machine mail is noise"
    assert priority_of("z@x.test|m-starred") == "direct", "starred email is direct"
    assert priority_of("openclaw|cron-sess") == "background", "cron heartbeat sessions are background"


def test_priority_separates_conversations_automation_and_machinery(warehouse):
    """The benchmark-tuned heuristics (sampling/, 2026-07): active-window and
    thread-root promotion in chats, mail-merge and correspondent rules in
    gmail, interactive-vs-programmatic agent sessions, calendar and drive
    pipeline demotions."""
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)

    # --- slack: engagement windows, name mentions, group DMs ----------------
    warehouse._command(
        """
        INSERT INTO @slack_conversations (account, team_id, conversation_id, name, is_member,
                                         num_members, is_mpim, is_private)
        VALUES ('z', 'T1', 'CBIG', 'lounge', 1, 40000, 0, 0),
               ('z', 'T1', 'G1', 'mpdm-group', 1, 7, 1, 0),
               ('z', 'T1', 'G2', 'mpdm-small', 1, 4, 1, 0)
        """
    )
    # Zach posts twice in #general around _NOW -> surrounding messages are a
    # conversation he is in; a single drive-by post in #lounge is not.
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, text, synced_at)
        VALUES ('z', 'T1', 'C1', '5000.1', %s, 'UME', 'working on it', %s),
               ('z', 'T1', 'C1', '5000.2', %s, 'UME', 'done', %s),
               ('z', 'T1', 'C1', '5000.3', %s, 'U1', 'nice work everyone', %s),
               ('z', 'T1', 'CBIG', '5000.4', %s, 'UME', 'hello lounge', %s),
               ('z', 'T1', 'CBIG', '5000.5', %s, 'U1', 'ambient chatter', %s),
               ('z', 'T1', 'CBIG', '5000.6', %s, 'U1', 'they should ask zach latta', %s),
               ('z', 'T1', 'G1', '5000.7', %s, 'U1', 'big group dm chatter', %s),
               ('z', 'T1', 'G2', '5000.8', %s, 'U1', 'small group dm', %s)
        """,
        (
            _NOW - timedelta(hours=1), _NOW,
            _NOW + timedelta(hours=1), _NOW,
            _NOW, _NOW,
            _NOW, _NOW,
            _NOW + timedelta(hours=2), _NOW,
            _NOW + timedelta(hours=8), _NOW,
            _NOW, _NOW,
            _NOW, _NOW,
        ),
    )
    # A real <@id> ping in the 40k channel is aimed at him wherever it lands;
    # a message in a member channel days from any post of his is the public
    # firehose; and replies under his <!channel> announcement are a crowd
    # reacting to a broadcast, not people addressing him -- unless one of them
    # says his name.
    warehouse._command(
        """
        INSERT INTO @slack_conversations (account, team_id, conversation_id, name, is_member,
                                         num_members, is_mpim, is_private)
        VALUES ('z', 'T1', 'CANN', 'announcements', 1, 40000, 0, 0)
        """
    )
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts, thread_ts,
                                    message_datetime, user_id, text, reply_count, synced_at)
        VALUES ('z', 'T1', 'CBIG', '5000.10', '', %s, 'U1', 'hey <@UME> can you look at this', 0, %s),
               ('z', 'T1', 'C1', '5000.11', '', %s, 'U1', 'ambient member-channel chatter', 0, %s),
               ('z', 'T1', 'CANN', '6000.1', '6000.1', %s, 'UME', '<!channel> watch this video', 40, %s),
               ('z', 'T1', 'CANN', '6000.2', '6000.1', %s, 'U1', 'First', 0, %s),
               ('z', 'T1', 'CANN', '6000.3', '6000.1', %s, 'U1', 'zach can i still sign up?', 0, %s)
        """,
        (
            _NOW + timedelta(hours=8), _NOW,
            _NOW - timedelta(days=4), _NOW,
            _NOW - timedelta(hours=2), _NOW,
            _NOW - timedelta(hours=1), _NOW,
            _NOW - timedelta(hours=1), _NOW,
        ),
    )
    # A legacy integration posting with a username and no user account.
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, username, text, synced_at)
        VALUES ('z', 'T1', 'C1', '5000.9', %s, '', 'streambot', 'streaming activity', %s)
        """,
        (_NOW, _NOW),
    )

    # --- gmail: merge blasts, replies, relays, OTP, RSVP --------------------
    merge_rows = []
    for i in range(31):
        merge_rows.append(
            (
                "z@x.test", f"merge-{i}", f"mth-{i}",
                _NOW - timedelta(minutes=i), "join the program?",
                "Zach <z@x.test>", [f"school{i}@example.test"], _NOW,
            )
        )
    for row in merge_rows:
        warehouse._command(
            """
            INSERT INTO @gmail_messages (account, message_id, thread_id, internal_date,
                                        subject, from_address, to_addresses, synced_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            row,
        )
    # A personal reply in a thread someone else wrote in first stays his.
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, thread_id, internal_date,
                                    subject, from_address, to_addresses, synced_at)
        VALUES ('z@x.test', 'inbound-1', 'mth-5', %s, 'Re: join the program?',
                'school5@example.test', %s, %s),
               ('z@x.test', 'my-reply', 'mth-5', %s, 'join the program?',
                'Zach <z@x.test>', %s, %s)
        """,
        (
            _NOW - timedelta(minutes=30), ["z@x.test"], _NOW,
            _NOW - timedelta(minutes=2), ["school5@example.test"], _NOW,
        ),
    )
    # Human mail he answered within 48h -> attention, even unaddressed.
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, thread_id, internal_date,
                                    subject, from_address, to_addresses, synced_at)
        VALUES ('z@x.test', 'm-replied', 'th-conv', %s, 'quick question',
                'friend@example.test', %s, %s),
               ('z@x.test', 'm-my-answer', 'th-conv', %s, 'Re: quick question',
                'Zach <z@x.test>', %s, %s)
        """,
        (
            _NOW - timedelta(hours=3), ["z@x.test"], _NOW,
            _NOW - timedelta(hours=2), ["friend@example.test"], _NOW,
        ),
    )
    # Relay notifications: a mention copy is direct; a bot payload is noise;
    # a plain relayed comment is cc.
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, internal_date, subject, from_address,
                                    to_addresses, cc_addresses, snippet, synced_at)
        VALUES ('z@x.test', 'gh-mention', %s, 'Re: [org/repo] fix (PR #1)',
                'notifications@github.com', %s, %s, 'someone: @zach take a look', %s),
               ('z@x.test', 'gh-bot', %s, 'Re: [org/repo] bump deps (PR #2)',
                'notifications@github.com', %s, %s,
                'vercel[bot] left a comment (org/repo#2)', %s),
               ('z@x.test', 'gh-plain', %s, 'Re: [org/repo] discussion (Issue #3)',
                'notifications@github.com', %s, %s, 'a human wrote words here', %s),
               ('z@x.test', 'gh-bot-author', %s, 'Re: [org/repo] my feature (PR #4)',
                'notifications@github.com', %s, %s,
                '@coderabbitai[bot] commented on this pull request. In src/x.go:', %s),
               ('z@x.test', 'gh-state-author', %s, 'Re: [org/repo] my feature (PR #4)',
                'notifications@github.com', %s, %s, 'Merged #4 into main.', %s),
               ('z@x.test', 'gh-push', %s, 'Re: [org/repo] their feature (PR #5)',
                'notifications@github.com', %s, %s, '@someone pushed 1 commit. abc123 tidy', %s)
        """,
        (
            _NOW, ["z@x.test"], ["mention@noreply.github.com"], _NOW,
            _NOW, ["z@x.test"], ["push@noreply.github.com"], _NOW,
            _NOW, ["z@x.test"], ["subscribed@noreply.github.com"], _NOW,
            _NOW, ["z@x.test"], ["author@noreply.github.com"], _NOW,
            _NOW, ["z@x.test"], ["author@noreply.github.com"], _NOW,
            _NOW, ["z@x.test"], ["push@noreply.github.com"], _NOW,
        ),
    )
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, internal_date, subject, from_address,
                                    to_addresses, synced_at)
        VALUES ('z@x.test', 'm-otp', %s, 'Your login code: 123-456', 'human.sounding@bank.example', %s, %s),
               ('z@x.test', 'm-confirm-code', %s, '123456 is your confirmation code', 'human.sounding@example.test', %s, %s),
               ('z@x.test', 'm-rsvp', %s, 'Accepted: 1:1 @ Fri (owner)', 'colleague@example.test', %s, %s),
               ('z@x.test', 'm-outlook-cancel', %s, 'Canceled: Partner sync', 'partner@example.test', %s, %s),
               ('z@x.test', 'm-shipment-confirmation', %s, 'Shipment Confirmation', 'dinobox@example.test', %s, %s)
        """,
        (
            _NOW, ["z@x.test"], _NOW,
            _NOW, ["z@x.test"], _NOW,
            _NOW, ["z@x.test"], _NOW,
            _NOW, ["z@x.test"], _NOW,
            _NOW, ["z+recipient@x.test"], _NOW,
        ),
    )
    # A known correspondent whose mail Gmail mis-categorized as bulk.
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, internal_date, subject, from_address,
                                    to_addresses, label_ids, synced_at)
        VALUES ('z@x.test', 'm-corr', %s, 'travel receipts', 'friend@example.test', %s,
                %s, %s)
        """,
        (_NOW, ["z@x.test"], ["CATEGORY_UPDATES", "INBOX"], _NOW),
    )
    warehouse._command(
        """
        INSERT INTO @timeline_gmail_correspondents (addr, n_sent_to, last_sent_at, refreshed_at)
        VALUES ('friend@example.test', 12, %s, now())
        """,
        (_NOW,),
    )
    # Gmail's Forums bucket mixes real list discussion with broadcast digests
    # and newsletters. Individual human posts to work aliases remain cc, but
    # digest/newsletter/list-announcement shapes are noise.
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, internal_date, subject, from_address,
                                    to_addresses, label_ids, snippet, synced_at)
        VALUES ('z@x.test', 'm-forum-human', %s, 'WFH today', 'teammate@example.test', %s,
                %s, 'Hi, I will be working from home today. -- You received this message because you are subscribed.', %s),
               ('z@x.test', 'm-forum-digest', %s, 'Digest for ops@example.test - 8 updates in 6 topics',
                'ops@example.test', %s, %s,
                'ops@example.test Google Groups Logo Google Groups Topic digest View all topics', %s),
               ('z@x.test', 'm-forum-newsletter', %s, 'Recommendations from your newsletters',
                'news@example.test', %s, %s,
                'View in browser ͏ ͏ ͏ weekly reading recommendations', %s),
               ('z@x.test', 'm-forum-announcement', %s, '[publiclist] Funding opportunities',
                'person@example.test', %s, %s,
                'Here are several announcements for subscribers.', %s),
               ('z@x.test', 'm-forum-new-comment', %s, 'New comment on Budget',
                'notify@example.test', %s, %s,
                'A person left a new comment on the document.', %s),
               ('z@x.test', 'm-figma-upgrade', %s, 'Upgrade request from teammate',
                'no-reply@email.figma.com', %s, %s,
                'teammate is requesting a Full seat.', %s),
               ('z@x.test', 'm-airtable-access', %s, 'teammate (teammate@example.test) requested access to Ops - Airtable',
                'noreply@airtable.com', %s, %s,
                'teammate would like to access the Ops base. Grant Access', %s),
               ('z@x.test', 'm-sign-request', %s, 'Example Agreement: Signature Request from Example Org',
                'mail@signnow.com', %s, %s,
                'You were invited to review and sign a document Example Org invited you to sign', %s),
               ('z@x.test', 'm-drive-share', %s, 'Document shared with you: "Plan"',
                'drive-shares-dm-noreply@google.com', %s, %s,
                'teammate shared a document teammate has invited you to edit the following document', %s),
               ('z@x.test', 'm-vercel-access', %s, '[Access Request] teammate requested access to app.example.dev',
                'notifications@vercel.com', %s, %s,
                'Access request Hello, teammate@example.test wants access to a URL', %s)
        """,
        (
            _NOW, ["timeoff@example.test"], ["CATEGORY_FORUMS", "INBOX"], _NOW,
            _NOW, ["ops@example.test"], ["CATEGORY_FORUMS", "INBOX"], _NOW,
            _NOW, ["news@example.test"], ["CATEGORY_FORUMS", "INBOX"], _NOW,
            _NOW, ["publiclist@googlegroups.com"], ["CATEGORY_FORUMS", "INBOX"], _NOW,
            _NOW, ["z@x.test"], ["CATEGORY_FORUMS", "INBOX"], _NOW,
            _NOW, ["z@x.test"], ["CATEGORY_UPDATES", "INBOX"], _NOW,
            _NOW, ["z@x.test"], ["CATEGORY_UPDATES", "INBOX"], _NOW,
            _NOW, ["z@x.test"], ["CATEGORY_UPDATES", "INBOX"], _NOW,
            _NOW, ["z@x.test"], ["CATEGORY_UPDATES", "INBOX"], _NOW,
            _NOW, ["z@x.test"], ["CATEGORY_UPDATES", "INBOX"], _NOW,
        ),
    )

    # --- apple: one-way broadcasts, toll-free, shortcode groups, windows ----
    warehouse._command(
        """
        INSERT INTO @apple_message_handles (account, handle_id, address)
        VALUES ('z@x.test', 'h-oneway', '+15559990000'),
               ('z@x.test', 'h-tollfree', '+18335551234'),
               ('z@x.test', 'h-group', '+15558887777')
        """
    )
    warehouse._command(
        """
        INSERT INTO @apple_message_chats (account, chat_id, display_name, style)
        VALUES ('z@x.test', 'c-oneway', '', 45),
               ('z@x.test', 'c-shortcode', '56789', 43),
               ('z@x.test', 'c-biggroup', 'Trip Crew', 43)
        """
    )
    # c-biggroup: a big group Zach takes part in that week (two of his own
    # posts, a fair share of the traffic). c-crowd: a big group where he
    # posted once amid a crowd, in the very same hour as the crowd's messages.
    # The tier belongs to the group's week, not to the hour: am-group-farweek
    # is five days from any post of his and still direct; am-crowd-samehour
    # sits an hour from his one post and is still cc. The old +/-6h rule
    # flipped one real group between direct and cc every few hours.
    apple_rows = [
        ("c-oneway", "h-oneway", "am-oneway", 0, 0),
        ("c-shortcode", "h-group", "am-shortcode", 0, 0),
        ("c-biggroup", "h-group", "am-group-active", 0, 0),
        ("c-biggroup", "h-group", "am-group-farweek", 5, 0),
        ("c-biggroup", "h-group", "am-group-idle", 90, 0),
        ("c-biggroup", "", "am-group-mine", 0.1, 1),
        ("c-biggroup", "", "am-group-mine2", 3, 1),
        ("c-crowd", "", "am-crowd-mine", 0.05, 1),
        ("c-crowd", "h-group", "am-crowd-samehour", 0, 0),
    ] + [("c-crowd", "h-group", f"am-crowd-{i}", i / 24, 0) for i in range(30)]
    for chat_id, handle, mid, offset, mine in apple_rows:
        warehouse._command(
            """
            INSERT INTO @apple_message_chat_messages (account, chat_id, message_id, message_date, ingested_at)
            VALUES ('z@x.test', %s, %s, %s, %s)
            """,
            (chat_id, mid, _NOW - timedelta(days=offset), _NOW),
        )
        warehouse._command(
            """
            INSERT INTO @apple_messages (account, message_id, handle_id, body_text, message_at,
                                        is_from_me, ingested_at)
            VALUES ('z@x.test', %s, %s, 'hello', %s, %s, %s)
            """,
            (mid, handle, _NOW - timedelta(days=offset), mine, _NOW),
        )
    # Eleven other participants make both a big group (the attention
    # threshold is nine distinct addresses).
    for chat_id in ("c-biggroup", "c-crowd"):
        warehouse._command(
            """
            INSERT INTO @apple_message_chats (account, chat_id, display_name, style)
            VALUES ('z@x.test', %s, 'Crowd', 43) ON CONFLICT DO NOTHING
            """,
            (chat_id,),
        )
        for i in range(11):
            warehouse._command(
                """
                INSERT INTO @apple_message_chat_handles (account, chat_id, handle_id)
                VALUES ('z@x.test', %s, %s)
                """,
                (chat_id, f"h-g{i}"),
            )

    # --- whatsapp: business senders and E2E stubs ----------------------------
    warehouse._command(
        """
        INSERT INTO @whatsapp_contacts (account, jid, push_name, business_name)
        VALUES ('z@x.test', 'agent@lid', 'Agent', 'Agent Service')
        """
    )
    warehouse._command(
        """
        INSERT INTO @whatsapp_messages (account, chat_id, message_id, sender_jid, push_name,
                                       body_text, message_at, is_from_me, ingested_at)
        VALUES ('z@x.test', 'agent@lid', 'wm-agent', 'agent@lid', 'Agent',
                'task finished', %s, 0, %s),
               ('z@x.test', 'chat@g.us', 'wm-stub', 'chat@g.us', '', '', %s, 0, %s)
        """,
        (_NOW, _NOW, _NOW, _NOW),
    )

    # --- whatsapp: big groups are one tier for the week, not per hour --------
    for chat_id, n in (("crew@g.us", 8), ("crowd@g.us", 23)):
        warehouse._command(
            """
            INSERT INTO @whatsapp_chats (account, chat_id, name, chat_type, ingested_at)
            VALUES ('z@x.test', %s, 'Group', 'group', %s)
            """,
            (chat_id, _NOW),
        )
        for i in range(n):
            warehouse._command(
                """
                INSERT INTO @whatsapp_chat_participants (account, chat_id, participant_jid, ingested_at)
                VALUES ('z@x.test', %s, %s, %s)
                """,
                (chat_id, f"p{i}@s.whatsapp.net", _NOW),
            )
    wa_rows = [
        ("crew@g.us", "wm-crew-mine", 0.1, 1),
        ("crew@g.us", "wm-crew-mine2", 3, 1),
        ("crew@g.us", "wm-crew-farweek", 5, 0),
        ("crowd@g.us", "wm-crowd-mine", 0.05, 1),
        ("crowd@g.us", "wm-crowd-samehour", 0, 0),
    ] + [("crowd@g.us", f"wm-crowd-{i}", i / 24, 0) for i in range(30)]
    for chat_id, mid, offset, mine in wa_rows:
        warehouse._command(
            """
            INSERT INTO @whatsapp_messages (account, chat_id, message_id, sender_jid, push_name,
                                           body_text, message_at, is_from_me, ingested_at)
            VALUES ('z@x.test', %s, %s, 'p1@s.whatsapp.net', 'Pat', 'hey', %s, %s, %s)
            """,
            (chat_id, mid, _NOW - timedelta(days=offset), mine, _NOW),
        )

    # --- slack: Slackbot and app uploads are machines posting files ---------
    warehouse._command(
        """
        INSERT INTO @slack_files (account, team_id, file_id, conversation_id, message_ts,
                                 user_id, created_at, name, title, mimetype, synced_at)
        VALUES ('z', 'T1', 'FSLACKBOT', 'C1', '7000.1', 'USLACKBOT', %s,
                'zoom.txt', 'Someone has joined your meeting - Zoom Meeting', 'text/plain', %s)
        """,
        (_NOW, _NOW),
    )

    # --- agent sessions: programmatic entrypoints and empty transcripts -----
    for sess, entrypoint, rows in (
        ("sdk-sess", "sdk-cli", [("user", "Reply with ONLY minified JSON")]),
        ("sdk-typed", "sdk-cli", [("user", "how did the freight break down for this?")]),
        ("scheduled-once", "sdk-cli", [("user", 'Recurring desk task "Example". You are one run of this Paseo schedule.')]),
        ("agent-envelope", "sdk-cli", [("user", '<paseo-system kind="agent-message">Please check the service</paseo-system>')]),
        ("cli-brief", "cli", [("user", "You are auditing the PDW repo at /tmp/x. Report findings.")]),
        ("empty-sess", "", []),
        ("desktop-conv", "", []),
    ):
        source = "claude_desktop" if sess == "desktop-conv" else "claude_code"
        # Writes go to the source-owned raw table; the unified view is read-only.
        events_table = f"@{source}_events"
        if not rows:
            warehouse._command(
                f"""
                INSERT INTO {events_table} (source, session_id, event_uuid, seq, occurred_at,
                                                  role, event_type, session_title, entrypoint, ingested_at)
                VALUES (%s, %s, 'meta0', 0, %s, 'meta', 'conversation', 'A titled conversation', %s, %s)
                """,
                (source, sess, _NOW, entrypoint, _NOW),
            )
        for seq, (role, text) in enumerate(rows):
            warehouse._command(
                f"""
                INSERT INTO {events_table} (source, session_id, event_uuid, seq, occurred_at,
                                                  role, text, entrypoint, ingested_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (source, sess, f"e{seq}", seq, _NOW, role, text, entrypoint, _NOW),
            )
    # A sidechain-only subagent transcript is machinery even with user rows.
    for seq, (role, text) in enumerate(
        [("user", "You are a code-review finder"), ("assistant", "findings: [] ")]
    ):
        warehouse._command(
            """
            INSERT INTO @claude_code_events (source, session_id, event_uuid, seq, occurred_at,
                                              role, text, is_sidechain, ingested_at)
            VALUES ('claude_code', 'side-sess', %s, %s, %s, %s, %s, 1, %s)
            """,
            (f"s{seq}", seq, _NOW, role, text, _NOW),
        )
    # An identical opening prompt on a fixed daily clock is a schedule.
    monitor_prompt = "Monitor and debug the example service in production, checking dashboards"
    for day in range(4):
        warehouse._command(
            """
            INSERT INTO @claude_code_events (source, session_id, event_uuid, seq, occurred_at,
                                              role, text, entrypoint, ingested_at)
            VALUES ('claude_code', %s, 'r0', 0, %s, 'user', %s, 'cli', %s)
            """,
            (f"routine-{day}", _NOW - timedelta(days=day), monitor_prompt, _NOW),
        )

    # --- calendar: feeds, promo invites, flighty ------------------------------
    warehouse._command(
        """
        INSERT INTO @calendar_events (account, calendar_id, event_id, summary, description,
                                     organizer_email, start_at, updated_at, synced_at)
        VALUES ('z@x.test', 'cal1', 'ev-feed', 'Example Class', '',
                'studio_x1@group.calendar.google.com', %s, %s, %s),
               ('z@x.test', 'cal1', 'ev-promo', 'Free Ticket!', 'come along ͏ ­͏ ­',
                'random@gmail.example', %s, %s, %s),
               ('z@x.test', 'cal1', 'ev-flight', '✈ AAA→BBB • XX 1234', '',
                'z@x.test', %s, %s, %s),
               ('z@x.test', 'cal1', 'ev-invite', 'Coffee', '',
                'human@example.test', %s, %s, %s),
               ('z@x.test', 'cal1', 'ev-luma', 'AMA with a founder', '',
                'calendar-invite@lu.ma', %s, %s, %s),
               ('z@x.test', 'cal1', 'ev-autoflight', 'Flight to Exampleville (XX 1234)',
                'To see detailed information for automatically created events like this one, '
                'use the official Google Calendar app. https://g.co/calendar',
                'z@x.test', %s, %s, %s)
        """,
        (_NOW, _NOW, _NOW) * 6,
    )

    # A secondary calendar is the organizer of its own events, so who made the
    # event is what tells his own entry from another member's.
    warehouse._command(
        """
        INSERT INTO @calendar_events (account, calendar_id, event_id, summary, creator_email,
                                     organizer_email, start_at, updated_at, synced_at)
        VALUES ('z@x.test', 'home@group.calendar.google.com', 'ev-own', 'Water the plants', 'z@x.test',
                'home@group.calendar.google.com', %s, %s, %s),
               ('z@x.test', 'home@group.calendar.google.com', 'ev-theirs', 'Out of town', 'human@example.test',
                'home@group.calendar.google.com', %s, %s, %s),
               ('z@x.test', 'primary', 'ev-copy', 'Team lunch', 'z@x.test',
                'team@group.calendar.google.com', %s, %s, %s)
        """,
        (_NOW, _NOW, _NOW) * 3,
    )

    # Google marks the owner's own attendee entry "self" and the organizer's
    # "organizer"; that pair identifies an event Zach set up even when
    # organizer_email is an alias. A meeting he declined is not attention owed,
    # and an invite alongside a crowd is activity he is peripheral to.
    warehouse._command(
        """
        INSERT INTO @calendar_events (account, calendar_id, event_id, summary, organizer_email,
                                     attendees_json, start_at, updated_at, synced_at)
        VALUES ('z@x.test', 'cal1', 'ev-alias', 'Board prep', 'alias@x.test',
                '[{"email": "alias@x.test", "self": true, "organizer": true}]', %s, %s, %s),
               ('z@x.test', 'cal1', 'ev-declined', 'Optional sync', 'human@example.test',
                '[{"email": "human@example.test", "organizer": true},
                  {"email": "z@x.test", "self": true, "responseStatus": "declined"}]',
                %s, %s, %s),
               ('z@x.test', 'cal1', 'ev-allhands', 'All hands', 'human@example.test',
                '[{"email": "human@example.test", "organizer": true},
                  {"email": "a@example.test"}, {"email": "b@example.test"},
                  {"email": "c@example.test"}, {"email": "d@example.test"},
                  {"email": "e@example.test"}, {"email": "f@example.test"},
                  {"email": "g@example.test"}, {"email": "h@example.test"},
                  {"email": "z@x.test", "self": true}]', %s, %s, %s),
               ('z@x.test', 'cal1', 'ev-room', 'Design review', 'human@example.test',
                '[{"email": "human@example.test", "organizer": true},
                  {"email": "room@resource.calendar.google.com", "resource": true},
                  {"email": "z@x.test", "self": true}]', %s, %s, %s)
        """,
        (_NOW, _NOW, _NOW) * 4,
    )

    # --- finance: his own spend vs money a machine moved ----------------------
    sync_version = int(_NOW.timestamp() * 1_000_000)
    warehouse._command(
        """
        INSERT INTO @finance_transactions (transaction_id, account_id, posted_at, amount,
                                          currency, description, merchant, pending, source,
                                          created_at, sync_version)
        VALUES ('ft-coffee', 'fa1', %s, -6.50, 'USD', 'EXAMPLE CAFE', '', 0,
                'plaid', %s, %s),
               ('ft-sweep', 'fa1', %s, -1000.00, 'USD',
                'PURCHASE INTO CORE ACCOUNT FDIC INSURED DEPOSIT', '', 0, 'plaid', %s, %s),
               ('ft-interest', 'fa1', %s, 0.55, 'USD', 'Interest Earned', '', 0, 'plaid', %s, %s),
               ('ft-autopay', 'fa1', %s, -240.00, 'USD', 'EXAMPLE BANK AUTOPAY PYMT', '', 0,
                'plaid', %s, %s)
        """,
        (_NOW, _NOW, sync_version) * 4,
    )

    # --- codex: the harness-injected opening turn is not a human prompt -------
    for session in ("codex-a", "codex-b", "codex-c", "codex-d"):
        warehouse._command(
            """
            INSERT INTO @codex_events (source, session_id, event_uuid, seq, occurred_at,
                                       role, text, entrypoint, ingested_at)
            VALUES ('codex', %s, 'p0', 0, %s, 'user', %s, 'codex_cli_rs', %s),
                   ('codex', %s, 'u1', 1, %s, 'user', %s, 'codex_cli_rs', %s)
            """,
            (
                session,
                _NOW,
                "<recommended_plugins>\nHere is a list of plugins that are available "
                "but not installed. Ask before installing any of them.",
                _NOW,
                session,
                _NOW,
                f"pull latest from main and keep going on {session}",
                _NOW,
            ),
        )

    # Codex's approval reviewer replays the session to the model on the user
    # channel. 241 of these read `self` in the fortnight to 2026-10-03.
    warehouse._command(
        """
        INSERT INTO @codex_events (source, session_id, event_uuid, seq, occurred_at,
                                   role, text, entrypoint, ingested_at)
        VALUES ('codex', 'codex-a', 'h2', 2, %s, 'user', %s, 'codex_cli_rs', %s),
               ('codex', 'codex-a', 'h3', 3, %s, 'user', %s, 'codex_cli_rs', %s)
        """,
        (
            _NOW + timedelta(minutes=2),
            "The following is the Codex agent history added since your last approval "
            "decision. Decide whether the requested action is safe.",
            _NOW,
            _NOW + timedelta(minutes=3),
            "The following is the Codex agent history whose request action you are assessing.",
            _NOW,
        ),
    )

    # --- agent turns: Zach's own words are searchable under 'self' -----------
    # sdk-typed is a session he drove; its typed user turn is his, its
    # assistant turn and a harness-injected task notification are not.
    # cli-brief is orchestrator-written, so even its user turn is machinery.
    for sess, seq, role, text in (
        ("sdk-typed", 1, "assistant", "The freight came to 412.10 across three carriers."),
        ("sdk-typed", 2, "user", "<task-notification>\n<task-id>abc</task-id>\n</task-notification>"),
        ("sdk-typed", 3, "user", "ok now split it by carrier"),
        ("sdk-typed", 4, "user", '<paseo-system kind="agent-message">The check finished.</paseo-system>'),
        ("cli-brief", 1, "user", "continue"),
    ):
        warehouse._command(
            """
            INSERT INTO @claude_code_events (source, session_id, event_uuid, seq, occurred_at,
                                              role, text, entrypoint, ingested_at)
            VALUES ('claude_code', %s, %s, %s, %s, %s, %s, 'sdk-cli', %s)
            """,
            (sess, f"t{seq}", seq, _NOW + timedelta(minutes=seq), role, text, _NOW),
        )

    # --- drive: form pipelines and shortcuts ---------------------------------
    warehouse._command(
        """
        INSERT INTO @google_drive_files (account, file_id, name, mime_type, folder_path,
                                        last_modifying_user, modified_time, ingested_at)
        VALUES ('z@x.test', 'f-form', 'logo - applicant.png', 'image/png',
                '/apps form/Application (File responses)/Upload Logo (File responses)',
                'applicant', %s, %s),
               ('z@x.test', 'f-shortcut', 'Old Report', 'application/vnd.google-apps.shortcut',
                '/My Drive', 'someone', %s, %s)
        """,
        (_NOW, _NOW, _NOW, _NOW),
    )
    # The three branches of drive_file's eight-way CASE that nothing exercised.
    # A multi-branch classifier with partial coverage is how a tier silently
    # moves: the untested branches are exactly the ones a refactor can drop.
    warehouse._command(
        """
        INSERT INTO @google_drive_files (account, file_id, name, mime_type, folder_path,
                                        owners_json, last_modifying_user, trashed, starred,
                                        modified_time, ingested_at)
        VALUES ('z@x.test', 'f-trashed', 'Deleted Plan', 'application/pdf', '/My Drive',
                '[{"emailAddress": "z@x.test", "displayName": "Zach"}]', 'Zach', 1, 0, %s, %s),
               ('z@x.test', 'f-starred', 'Someone Else Doc', 'application/pdf', '/My Drive',
                '[{"emailAddress": "other@x.test", "displayName": "Other"}]', 'Other', 0, 1, %s, %s),
               ('z@x.test', 'f-other', 'Their Doc', 'application/pdf', '/My Drive',
                '[{"emailAddress": "other@x.test", "displayName": "Other"}]', 'Other', 0, 0, %s, %s)
        """,
        (_NOW, _NOW, _NOW, _NOW, _NOW, _NOW),
    )

    engine = _engine(warehouse)
    try:
        engine.run()
    finally:
        engine.close()

    def priority_of(event_id: str) -> str:
        return warehouse._query(
            "SELECT priority FROM @timeline_events WHERE event_id = %s", (event_id,)
        )[0][0]

    # slack
    assert priority_of("z|T1|C1|5000.3") == "direct", "channel msg inside his two-post window is a conversation"
    assert priority_of("z|T1|CBIG|5000.5") == "cc", "one drive-by post does not promote a 40k channel"
    assert priority_of("z|T1|CBIG|5000.6") == "cc", "his name in public, outside his window, is people talking about him"
    assert priority_of("z|T1|CBIG|5000.10") == "direct", "a real <@id> ping is aimed at him anywhere"
    assert priority_of("z|T1|C1|5000.11") == "noise", "untargeted public community chatter stays outside attention"
    assert priority_of("z|T1|CANN|6000.2") == "cc", "a reply under his <!channel> broadcast is a crowd reacting"
    assert priority_of("z|T1|CANN|6000.3") == "direct", "a reply under his broadcast that names him is aimed at him"
    assert priority_of("z|T1|G1|5000.7") == "cc", "a big group DM he is not engaged in is peripheral"
    assert priority_of("z|T1|G2|5000.8") == "direct", "small group DMs are attention"
    assert priority_of("z|T1|C1|5000.9") == "noise", "username-only legacy integrations are bots"
    # gmail
    assert priority_of("z@x.test|merge-20") == "noise", "mail-merge blast sends are not his actions"
    assert priority_of("z@x.test|my-reply") == "self", "a personal reply after inbound mail stays his"
    assert priority_of("z@x.test|m-replied") == "direct", "mail he answered within 48h has his attention"
    assert priority_of("z@x.test|gh-mention") == "direct", "github mention copies are direct"
    assert priority_of("z@x.test|gh-bot") == "noise", "relayed bot payloads are noise"
    assert priority_of("z@x.test|gh-plain") == "cc", "relayed human comments are cc"
    assert priority_of("z@x.test|gh-bot-author") == "noise", "a review bot on his own PR is still a machine"
    assert priority_of("z@x.test|gh-state-author") == "cc", "a merge of his PR is the platform reporting, not a person writing"
    assert priority_of("z@x.test|gh-push") == "noise", "push notifications on a watched repo are machinery"
    assert priority_of("z@x.test|m-outlook-cancel") == "cc", "Outlook-style Canceled: stubs are auto-RSVP notices"
    assert priority_of("z@x.test|m-otp") == "noise", "login codes are noise"
    assert priority_of("z@x.test|m-confirm-code") == "noise", "confirmation codes are noise"
    assert priority_of("z@x.test|m-rsvp") == "cc", "auto-RSVP notices are cc"
    assert priority_of("z@x.test|m-shipment-confirmation") == "noise", "shipment automations are noise"
    assert priority_of("z@x.test|m-corr") == "direct", "known correspondents beat gmail's bulk category"
    assert priority_of("z@x.test|m-forum-human") == "cc", "human work-list posts are cc"
    assert priority_of("z@x.test|m-forum-digest") == "noise", "forum digests are noise"
    assert priority_of("z@x.test|m-forum-newsletter") == "noise", "forum newsletters are noise"
    assert priority_of("z@x.test|m-forum-announcement") == "noise", "public-list announcements are noise"
    assert priority_of("z@x.test|m-forum-new-comment") == "cc", "automated human comment relays remain cc"
    assert priority_of("z@x.test|m-figma-upgrade") == "cc", "seat requests are human-action relays"
    assert priority_of("z@x.test|m-airtable-access") == "cc", "access requests are human-action relays"
    assert priority_of("z@x.test|m-sign-request") == "cc", "signature requests are human-action relays"
    assert priority_of("z@x.test|m-drive-share") == "cc", "drive shares are human-action relays"
    assert priority_of("z@x.test|m-vercel-access") == "cc", "app access requests are human-action relays"
    # apple
    assert priority_of("z@x.test|am-oneway") == "noise", "a 1:1 chat he never answers is a broadcast"
    assert priority_of("z@x.test|am-shortcode") == "noise", "shortcode-named group blasts are noise"
    assert priority_of("z@x.test|am-group-active") == "direct", "big group he takes part in that week"
    assert priority_of("z@x.test|am-group-farweek") == "direct", (
        "the tier belongs to the group's week: five days from his nearest post is still direct"
    )
    assert priority_of("z@x.test|am-group-idle") == "cc", "big group in a week he is absent from is peripheral"
    assert priority_of("z@x.test|am-crowd-samehour") == "cc", (
        "one post amid a crowd does not promote the crowd, not even the messages an hour from it"
    )
    # whatsapp
    assert priority_of("z@x.test|agent@lid|wm-agent") == "noise", "business/bot accounts are automated"
    assert priority_of("z@x.test|chat@g.us|wm-stub") == "noise", "contentless E2E stubs are noise"
    assert priority_of("z@x.test|crew@g.us|wm-crew-farweek") == "direct", "a big group he takes part in that week"
    assert priority_of("z@x.test|crowd@g.us|wm-crowd-samehour") == "cc", (
        "a big group where he is one voice in thirty stays cc in the hour he spoke"
    )
    assert priority_of("z@x.test|crowd@g.us|wm-crowd-3") == "cc", "and the rest of that group's week"
    # slack files
    assert priority_of("z|T1|FSLACKBOT|C1|7000.1") == "noise", "Slackbot uploads are a machine posting"
    # agent sessions
    assert priority_of("claude_code|sdk-sess") == "background", "an output-format brief is a program talking"
    assert priority_of("claude_code|sdk-typed") == "self", "sdk-cli is also how paseo launches the sessions he types into"
    assert priority_of("claude_code|cli-brief") == "background", "a 'You are ...' role brief is orchestrator-written whatever the entrypoint"
    assert priority_of("claude_code|empty-sess") == "background", "zero-user-turn transcripts are machinery"
    assert priority_of("claude_desktop|desktop-conv") == "self", "desktop conversations are his even header-only"
    assert priority_of("claude_code|side-sess") == "background", "sidechain-only subagent transcripts are machinery"
    assert priority_of("claude_code|routine-0") == "background", "recurring template prompts are scheduled routines"
    # calendar
    assert priority_of("z@x.test|cal1|ev-feed") == "noise", "subscribed calendar feeds are noise"
    assert priority_of("z@x.test|cal1|ev-promo") == "noise", "promo-invite blasts are noise"
    assert priority_of("z@x.test|cal1|ev-flight") == "noise", "flighty auto-events are not his actions"
    assert priority_of("z@x.test|cal1|ev-invite") == "direct", "human invites are attention"
    assert priority_of("z@x.test|cal1|ev-luma") == "noise", "event-platform robots are not a person inviting him"
    assert priority_of("z@x.test|cal1|ev-autoflight") == "noise", (
        "Gmail's auto-created flight events name him as organizer but he never made them"
    )
    assert priority_of("z@x.test|cal1|ev-alias") == "self", "the self+organizer attendee flags are him"
    assert priority_of("z@x.test|home@group.calendar.google.com|ev-own") == "self", "he wrote it on his own calendar"
    assert priority_of("z@x.test|home@group.calendar.google.com|ev-theirs") == "noise", "another member wrote it"
    assert priority_of("z@x.test|primary|ev-copy") == "noise", "events already synced keep their tier"
    assert priority_of("z@x.test|cal1|ev-declined") == "noise", "a meeting he declined is not attention"
    assert priority_of("z@x.test|cal1|ev-allhands") == "cc", "an invite alongside a crowd is peripheral"
    assert priority_of("z@x.test|cal1|ev-room") == "direct", "a booked room is not an extra attendee"
    # finance
    assert priority_of("ft-coffee") == "self", (
        "a card purchase is money he chose to move -- an action he took, even if nobody "
        "reads it (Zach, 2026-08-27, reversing a same-day move to background)"
    )
    assert priority_of("ft-sweep") == "noise", "brokerage cash sweeps are automated movement"
    assert priority_of("ft-interest") == "noise", "interest is credited by the institution"
    assert priority_of("ft-autopay") == "noise", "autopay runs without him"
    # agent turns
    assert priority_of("claude_code|sdk-typed|0") == "self", "the words he typed are his"
    assert priority_of("claude_code|sdk-typed|3") == "self", "every typed turn, not only the opener"
    for event_id in ("claude_code|scheduled-once", "claude_code|scheduled-once|0",
                     "claude_code|agent-envelope", "claude_code|agent-envelope|0",
                     "claude_code|sdk-typed|4"):
        assert priority_of(event_id) == "background", "automation is not a typed user turn"
    assert priority_of("claude_code|sdk-typed|1") == "background", "the model's reply is machinery"
    assert priority_of("claude_code|sdk-typed|2") == "background", "a harness notification on the user channel is not him"
    assert priority_of("claude_code|cli-brief|1") == "background", "typed into an orchestrated session is still machinery"
    # codex
    assert priority_of("codex|codex-a|1") == "self", "the words he typed into codex are his"
    assert priority_of("codex|codex-a|2") == "background", "codex's approval-review replay is not him"
    assert priority_of("codex|codex-a|3") == "background", "nor its request-assessment replay"
    assert priority_of("codex|codex-a") == "self", (
        "the identical <recommended_plugins> preamble every codex session opens with "
        "must not read as a recurring scheduled prompt"
    )
    # drive
    assert priority_of("z@x.test|f-form") == "background", "form-response uploads are pipeline traffic"
    assert priority_of("z@x.test|f-shortcut") == "background", "shortcut churn is machinery"
    assert priority_of("z@x.test|f-trashed") == "noise", (
        "a trashed file is noise even though he owns and last touched it -- the "
        "trashed branch must win over the ownership branches below it"
    )
    assert priority_of("z@x.test|f-starred") == "cc", (
        "starring someone else's file is Zach asking to be kept in the loop"
    )
    assert priority_of("z@x.test|f-other") == "background", (
        "a file he neither owns nor starred changing is other people's work"
    )


def test_gmail_person_relays_and_specific_requests_are_attention_not_bulk(warehouse):
    _ensure_all_source_tables(warehouse)
    for event_id, sender, subject, snippet in (
        ('person', 'fictional123@members.ebay.com', 'Re: Example listing', 'Thank you for your reply'),
        ('offer', 'ebay@ebay.com', 'You have a new offer: Example', 'A buyer sent a new offer'),
        ('install', 'noreply@github.com', 'Request to install Example in example-org', 'Integration Installation Request'),
        ('promo', 'ebay@ebay.com', 'Explore our weekly deals', 'Shop these popular picks'),
    ):
        warehouse._command(
            "INSERT INTO @gmail_messages (account,message_id,thread_id,internal_date,from_address,"
            "subject,snippet,to_addresses,synced_at) VALUES ('z@x.test',%s,%s,%s,%s,%s,%s,ARRAY['z@x.test'],%s)",
            (event_id, event_id, _NOW, sender, subject, snippet, _NOW),
        )
    engine = _engine(warehouse, adapters=[adapter_by_name('gmail_email')])
    try:
        engine.run()
    finally:
        engine.close()
    actual = dict(warehouse._query("SELECT event_id,priority::text FROM @timeline_events"))
    assert actual == {'z@x.test|person': 'direct', 'z@x.test|offer': 'cc',
                      'z@x.test|install': 'cc', 'z@x.test|promo': 'noise'}


def _gmail_tiers(warehouse, messages: list[dict]) -> dict[str, str]:
    """Each message's tier, all of it addressed to Zach, by message id."""
    from psycopg2.extras import execute_values

    _ensure_all_source_tables(warehouse)
    rows = [
        (
            "z@x.test",
            message["id"],
            message.get("thread", message["id"]),
            message.get("at", _NOW),
            message["from"],
            message["subject"],
            message.get("snippet", message.get("body", ""))[:200],
            message.get("body", ""),
            message.get("labels", ["CATEGORY_PERSONAL"]),
            message.get("to", ["z@x.test"]),
            message.get("cc", []),
            json.dumps({"payload": {"headers": [{"name": name, "value": value} for name, value in message.get("headers", {}).items()]}}),
            message.get("rfc822_message_id", ""),
            _NOW,
        )
        for message in messages
    ]
    if rows:
        with warehouse._connection.cursor() as cursor:
            execute_values(
                cursor,
                warehouse._expand_relations(
                    "INSERT INTO @gmail_messages (account,message_id,thread_id,internal_date,from_address,subject,snippet,"
                    "body_text,label_ids,to_addresses,cc_addresses,payload_json,rfc822_message_id,synced_at) VALUES %s"
                ),
                rows,
                page_size=500,
            )
    engine = _engine(warehouse, adapters=[adapter_by_name("gmail_email")])
    try:
        engine.run()
    finally:
        engine.close()
    rows = warehouse._query("SELECT event_id, priority::text FROM @timeline_events WHERE adapter = 'gmail_email'")
    return {event_id.removeprefix("z@x.test|"): tier for event_id, tier in rows}


def _sent_by_zach(thread: str, *, to: str, at) -> dict:
    return {"id": f"zach-{thread}-{to}-{at:%H%M}", "thread": thread, "from": "Zach <z@x.test>", "subject": "Fwd: note",
            "body": f"to {to}", "at": at, "labels": ["SENT"]}


def test_a_monitoring_alert_from_a_teammates_address_is_noise_and_a_teammates_warning_is_direct(warehouse):
    software = {"X-Auto-Response-Suppress": "All", "Feedback-ID": "1:example"}
    sender = "Teammate <teammate@example.com>"
    tiers = _gmail_tiers(warehouse, [
        {"id": "firing", "from": sender, "subject": "[example-tool] WARNING: Kettle is cold", "headers": software},
        {"id": "resolved", "from": sender, "subject": "[example-tool] RESOLVED: Kettle is cold", "headers": software},
        {"id": "test", "from": sender, "subject": "[example-tool] TEST WARNING: Kettle is cold", "headers": software},
        {"id": "grafana", "from": sender, "subject": "[FIRING:2] HighLatency example-service", "headers": software},
        # The same words from a person's own mail client, a person answering an
        # alert, and mail software sending something that is not an alert.
        {"id": "typed", "from": sender, "subject": "WARNING: the oven is still on"},
        {"id": "bracketed", "from": sender, "subject": "[CRITICAL] can you call me back?"},
        {"id": "reply", "from": sender, "subject": "Re: [example-tool] WARNING: Kettle is cold", "headers": software},
        {"id": "helpdesk", "from": sender, "subject": "Your note about the kettle", "headers": software},
    ])
    assert tiers == {
        "firing": "noise", "resolved": "noise", "test": "noise", "grafana": "noise",
        "typed": "direct", "bracketed": "direct", "reply": "direct", "helpdesk": "direct",
    }


def test_a_relayed_mention_titled_like_an_alert_stays_direct(warehouse):
    """GitHub sends for a person: what someone named their issue says nothing
    about who is reaching Zach. The same title from a monitoring tool is noise."""
    message = {"subject": "[example/repo] ERROR: kite will not fly (Issue #3)", "snippet": "someone: @zach take a look",
               "headers": {"Feedback-ID": "1:example", "X-Auto-Response-Suppress": "All"}}
    tiers = _gmail_tiers(warehouse, [
        {**message, "id": "mention", "from": "Someone <notifications@github.com>", "cc": ["mention@noreply.github.com"]},
        {**message, "id": "alert", "from": "Teammate <teammate@example.com>"},
    ])
    assert tiers == {"mention": "direct", "alert": "noise"}


def test_a_finished_signature_is_noise_and_a_request_to_sign_stays_direct(warehouse):
    asked = "Example Sender sent you a document to review and sign."
    done = "Your document has been completed View Completed Document"
    signer = "Example Sender via Docusign <dse_na1@docusign.net>"
    messages = [
        {"id": "request", "from": signer, "subject": "Please DocuSign: Example agreement", "body": asked},
        {"id": "reminder", "from": signer, "subject": "Reminder: Please DocuSign: Example agreement", "body": asked},
        # Named by whoever sent it: the wording of the request decides.
        {"id": "odd-title", "from": signer, "subject": "Completed: kite checklist for your signature", "body": asked},
        {"id": "completed", "from": signer, "subject": "Completed: Please DocuSign: Example agreement", "body": done},
        {"id": "completed-elsewhere", "from": "Example Docs <docs@pandadoc.net>",
         "subject": '"Example contract" is done', "body": "Your document has been completed by all participants"},
        {"id": "person", "from": "Friend <friend@example.com>", "subject": "Completed: the shelf!", "body": done},
    ]
    # Zach forwards each one to a colleague, which is what put them at direct.
    messages += [_sent_by_zach(m["id"], to="colleague@example.com", at=_NOW + timedelta(hours=1)) for m in list(messages)]
    tiers = _gmail_tiers(warehouse, messages)
    assert {key: tier for key, tier in tiers.items() if not key.startswith("zach-")} == {
        "request": "direct", "reminder": "direct", "odd-title": "direct", "person": "direct",
        "completed": "noise", "completed-elsewhere": "noise",
    }


_TYPED = "<CAExampleTypedByHand@mail.gmail.com>"
_AWAY = {"Auto-Submitted": "auto-replied", "X-Autoreply": "yes", "Precedence": "bulk"}


def _away_reply(thread: str, *, to: str, at) -> dict:
    """Zach's vacation responder answering in a thread: sent as him, not by him."""
    return {**_sent_by_zach(thread, to=to, at=at), "to": [to], "subject": "Away for the week Re: note",
            "headers": _AWAY}


def test_a_role_name_is_the_whole_mailbox_not_part_of_a_persons_address(warehouse):
    tiers = _gmail_tiers(warehouse, [
        {"id": "role", "from": "Example Shop <hello@example-shop.test>", "subject": "News from the shop"},
        {"id": "bare-role", "from": "support@example-shop.test", "subject": "A note about the shop"},
        {"id": "person-hello", "from": "Robin <example.user.hello@gmail.com>", "subject": "Kite evening"},
        {"id": "person-design", "from": "Casey <exampleupdates@outlook.com>", "subject": "Kite drawings"},
        {"id": "person-at-work", "from": "Taylor <taylor.contact@example-guild.test>", "subject": "Kite evening",
         "rfc822_message_id": _TYPED},
        {"id": "role-in-name", "from": '"info@example-guild.test" <robin@example-guild.test>', "subject": "Kite evening"},
        # A machine's compound name: no person's mail client wrote it.
        {"id": "machine-compound", "from": "clientsupport@example-shop.test", "subject": "Your case",
         "rfc822_message_id": "<1.2.3@mailer.example-shop.test>"},
        {"id": "machine-suffix", "from": "calendar-alerts@example-shop.test", "subject": "Schedule"},
        {"id": "list-address", "from": "kite_updates@googlegroups.com", "subject": "Kite news",
         "rfc822_message_id": _TYPED},
        {"id": "away", "from": "Example Library <front.info@example-library.test>",
         "subject": "Automatic reply: Kite evening", "rfc822_message_id": _TYPED, "to": ["teammate@example.com"]},
        {"id": "desk", "from": "library_mail@example-library.test", "subject": "Your posters are up"},
        # A bot can send through Gmail and still is a bot.
        {"id": "bot", "from": "Example Bot <example-bot@example-guild.test>", "subject": "Report",
         "rfc822_message_id": _TYPED},
    ])
    assert tiers == {
        "role": "noise", "bare-role": "noise", "machine-compound": "noise", "machine-suffix": "noise",
        "bot": "noise", "list-address": "noise", "away": "noise", "desk": "direct",
        "person-hello": "direct", "person-design": "direct", "person-at-work": "direct",
        "role-in-name": "direct",
    }


def test_a_persons_message_relayed_by_a_marketplace_reaches_him(warehouse):
    """A rental site passes on what a host typed. Its Reply-To is a private
    address for that one conversation; its receipts and reviews have none."""
    token = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4"
    message = {"from": "Example Rentals <express@example-rentals.test>", "labels": ["CATEGORY_UPDATES"],
               "subject": "RE: Reservation at Example Cabin, June 3 - 5",
               "body": "The key is under the blue pot. Will you arrive before noon?"}
    relayed = {"X-Category": "message", "List-Unsubscribe": "<https://example-rentals.test/u>",
               "Reply-To": f'"Host, Example" <{token}@reply.example-rentals.test>'}
    tiers = _gmail_tiers(warehouse, [
        {**message, "id": "host", "headers": relayed},
        {**message, "id": "host-to-group", "headers": relayed, "to": ["friend@example.com"], "cc": ["z@x.test"]},
        {**message, "id": "receipt", "subject": "Your receipt from Example Rentals", "headers": relayed},
        {**message, "id": "review", "headers": {"X-Category": "message"}, "subject": "Write a review"},
        {**message, "id": "no-token", "headers": {**relayed, "Reply-To": "help@reply.example-rentals.test"}},
        {**message, "id": "campaign", "headers": {**relayed, "X-Category": "marketing"}},
    ])
    assert tiers == {"host": "direct", "host-to-group": "cc", "receipt": "noise", "review": "noise",
                     "no-token": "noise", "campaign": "noise"}


def test_a_staff_answer_from_a_support_desk_follows_his_involvement(warehouse):
    """Help-desk software stamps the comment a person wrote. In a case Zach
    opened it is an answer to him; in a colleague's case he is copied."""
    desk = {"X-Intercom-Comment-Id": "123", "X-Intercom-Notification-Reason": "support_email",
            "X-Auto-Response-Suppress": "All"}
    answer = {"from": "Robin from Example Bank <support@example-bank.test>", "subject": "Re: Moving the kite fund",
              "body": "I moved it this morning. Anything else?", "headers": desk}
    earlier, later = _NOW - timedelta(hours=2), _NOW + timedelta(hours=1)
    tiers = _gmail_tiers(warehouse, [
        {**answer, "id": "his-case"},
        _sent_by_zach("his-case", to="support@example-bank.test", at=earlier),
        {**answer, "id": "colleagues-case", "to": ["teammate@example.com"], "cc": ["z@x.test"]},
        {**answer, "id": "away-case"},
        _away_reply("away-case", to="support@example-bank.test", at=later),
        {**answer, "id": "auto-answer", "headers": {**desk, "Auto-Submitted": "auto-replied"}},
        {**answer, "id": "statement", "subject": "Your statement is ready"},
        {**answer, "id": "not-staff", "headers": {"X-Auto-Response-Suppress": "All"}},
    ])
    assert {key: tier for key, tier in tiers.items() if not key.startswith("zach-")} == {
        "his-case": "direct", "colleagues-case": "cc", "away-case": "cc",
        "auto-answer": "noise", "statement": "noise", "not-staff": "noise",
    }


def test_mail_a_person_typed_is_not_noise_because_gmail_filed_it_under_updates(warehouse):
    note = {"from": "Robin <robin@example-guild.test>", "subject": "The robot club started",
            "body": "Eleven students came. Thank you for the kit!", "labels": ["CATEGORY_UPDATES"],
            "rfc822_message_id": _TYPED}
    tiers = _gmail_tiers(warehouse, [
        {**note, "id": "typed"},
        {**note, "id": "typed-to-others", "to": ["teammate@example.com"], "cc": ["z@x.test"]},
        {**note, "id": "software", "rfc822_message_id": "<1.2@mailer.example-guild.test>"},
        {**note, "id": "mail-merge", "headers": {"List-Unsubscribe": "<https://example-guild.test/u>"}},
        {**note, "id": "list", "headers": {"List-Id": "<news.example-guild.test>"}},
        {**note, "id": "role", "from": "Example Guild <updates@example-guild.test>"},
        {**note, "id": "promotion", "labels": ["CATEGORY_PROMOTIONS"]},
    ])
    assert tiers == {"typed": "direct", "typed-to-others": "cc", "software": "noise", "mail-merge": "noise",
                     "list": "noise", "role": "noise", "promotion": "noise"}


def test_a_request_to_sign_reaches_him_the_first_time_and_a_finished_one_does_not(warehouse):
    """Nothing in the thread has to be his for a document to wait on him."""
    signer = {"from": "Example Sender via Docusign <dse_na1@docusign.net>", "labels": ["CATEGORY_UPDATES"]}
    asked = "Example Sender sent you a document to review and sign."
    tiers = _gmail_tiers(warehouse, [
        {**signer, "id": "first", "subject": "Please DocuSign: Example agreement", "body": asked},
        {**signer, "id": "for-a-colleague", "subject": "Please DocuSign: Example agreement", "body": asked,
         "to": ["teammate@example.com"], "cc": ["z@x.test"]},
        # Some services put mass-mail headers on a request for one signature.
        {**signer, "id": "bulk-headers", "from": "Example Sign <mail@signnow.com>", "subject": "Please sign the example lease",
         "body": "You were invited to review and sign a document",
         "headers": {"List-Id": "<example.sign.test>", "List-Unsubscribe-Post": "List-Unsubscribe=One-Click"}},
        {**signer, "id": "copied-notice", "from": "Example Sign <mail@signnow.com>",
         "subject": "sender@example.com has CC'd you on an invitation",
         "body": "sender@example.com has invited a colleague to review and sign a document"},
        {**signer, "id": "done", "subject": "Completed: Example agreement", "body": "Your document has been completed"},
        {**signer, "id": "voided", "subject": "Voided: Please DocuSign: Example agreement",
         "body": "Example Sender voided the document sent to you to review and sign."},
        {**signer, "id": "tips", "subject": "Get more from your account", "body": "Five ways to work faster."},
        {**signer, "id": "not-the-service", "from": "Offers <deals@example-shop.test>",
         "subject": "Please DocuSign: Example agreement", "body": asked},
    ])
    assert tiers == {"first": "direct", "for-a-colleague": "cc", "bulk-headers": "direct",
                     "copied-notice": "noise", "done": "noise",
                     "voided": "noise", "tips": "noise", "not-the-service": "noise"}


def test_an_automated_reminder_to_sign_is_cc_unless_he_wrote_in_the_thread(warehouse):
    """The service repeats a request on a timer: the first one is direct, the
    copies are not, whichever Gmail category they land in."""
    signer = {"from": "Example Sender via Docusign <dse_na1@docusign.net>", "labels": ["CATEGORY_UPDATES"]}
    asked = "Example Sender sent you a document to review and sign."
    reminder = {**signer, "subject": "Reminder: Please DocuSign: Example agreement", "body": asked}
    tiers = _gmail_tiers(warehouse, [
        {**signer, "id": "first", "subject": "Please DocuSign: Example agreement", "body": asked},
        {**reminder, "id": "reminder"},
        {**reminder, "id": "reminder-personal", "labels": ["CATEGORY_PERSONAL"]},
        {**reminder, "id": "reminder-no-colon", "from": "Example Sign <mail@signnow.com>",
         "subject": "Reminder Example agreement: Signature Request from Example Guild"},
        {**reminder, "id": "reminder-awaiting", "from": "Example Sign <noreply@mail.hellosign.com>",
         "subject": "Reminder: Example agreement is awaiting your signature", "body": "Get started"},
        # The same service on its own business, not on a document.
        {**reminder, "id": "billing", "subject": "Reminder: your credit card is out of date", "body": "Please update your card."},
        {**reminder, "id": "engaged"},
        _sent_by_zach("engaged", to="sender@example.com", at=_NOW + timedelta(hours=1)),
        # A document may be about reminders, and a person may send one.
        {**signer, "id": "titled", "subject": "Please DocuSign: Reminder policy", "body": asked},
        {"id": "person", "from": "Friend <friend@example.com>", "subject": "Reminder: please sign the card", "body": "By Friday?"},
    ])
    assert {key: tier for key, tier in tiers.items() if not key.startswith("zach-")} == {
        "first": "direct", "reminder": "cc", "reminder-personal": "cc", "reminder-no-colon": "cc",
        "reminder-awaiting": "cc", "billing": "noise", "engaged": "direct", "titled": "direct", "person": "direct",
    }


_SIGNER = {"from": "Example Sender via Docusign <dse_na1@docusign.net>", "labels": ["CATEGORY_UPDATES"]}
_HELLOSIGN = {**_SIGNER, "from": "Example Sign <noreply@mail.hellosign.com>"}
_PERSONAL = {"labels": ["CATEGORY_PERSONAL"]}
_COPIED = {"to": ["teammate@example.com"], "cc": ["z@x.test"]}
_ASKED = "Example Sender sent you a document to review and sign. REVIEW DOCUMENT Example Sender sender@example.com"
_VIEWED = {
    **_SIGNER, "subject": "Robin Example viewed Please DocuSign: Example agreement.pdf",
    "body": "Robin Example viewed Please DocuSign: Example agreement.pdf. REVIEW DOCUMENT At 1/2/2034 5:06:07 AM PDT, "
            "Robin Example opened and viewed your documents, Example agreement.pdf.",
}
_REQUEST = {**_SIGNER, "subject": "Please DocuSign: Example agreement", "body": _ASKED}
_COMMENT = {
    **_SIGNER, "subject": "New comment on Please DocuSign: Example agreement.pdf",
    "body": "Robin Example commented on Please DocuSign: Example agreement.pdf Robin Example Does page two cover kites? VIEW",
}
_EXPIRING = {**_SIGNER, "subject": "Expiration Pending: Please DocuSign: Example agreement", "body": _ASKED}
_REMINDER = {**_SIGNER, "subject": "Reminder: Please DocuSign: Example agreement", "body": _ASKED}
_COMPLETED = {**_SIGNER, "subject": "Completed: Please DocuSign: Example agreement",
              "body": "Your document has been completed View Completed Document"}
_KITE_VIEWED = {"subject": "Please DocuSign: How the kite was viewed"}
_MASS_MAIL = {"headers": {"List-Id": "<example.sign.test>", "List-Unsubscribe-Post": "List-Unsubscribe=One-Click"}}
_HIS_THREAD = {"his_thread": True}

# Each case: the mail, and the tier it reads as.
_SIGNING_MAIL = {
    "viewed": [
        (_VIEWED, "noise"), ({**_VIEWED, **_COPIED}, "noise"), ({**_VIEWED, **_PERSONAL}, "noise"),
        ({**_VIEWED, **_HIS_THREAD}, "noise"), ({**_VIEWED, **_PERSONAL, **_HIS_THREAD}, "noise"),
        # The title is so long that the snippet ends inside it.
        ({**_VIEWED, "snippet": "Robin Example viewed Please DocuSign: Example"}, "noise"),
        ({**_HELLOSIGN, "subject": "Robin Example has viewed Example lease", "body": "HelloSign The easiest way to sign and send "
          "documents online Document viewed: Example lease Robin Example has viewed the document."}, "noise"),
        ({**_VIEWED, "subject": "Example lease has been viewed", "body": "Your document has been viewed Document Example lease"}, "noise"),
        # The same words from anyone else.
        ({**_VIEWED, **_PERSONAL, "from": "Friend <friend@example.com>"}, "direct"),
    ],
    # The title says "viewed", or the subject reads like a notice, but somebody waits for him.
    "request beside viewed": [
        ({**_REQUEST, **_KITE_VIEWED}, "direct"), ({**_REQUEST, **_KITE_VIEWED, **_COPIED}, "cc"),
        ({**_REQUEST, **_KITE_VIEWED, "body": "Your document has been viewed by Robin."}, "direct"),
        ({**_REQUEST, "subject": "Robin Example viewed Example lease - Please sign"}, "direct"),
        ({**_REQUEST, "subject": "Account viewed form - Signature Requested by Example Sender", "body": "Open the document."}, "direct"),
        ({**_REQUEST, **_PERSONAL, "subject": "Account viewed form for your signature", "body": "Open the document."}, "direct"),
        ({**_REQUEST, **_PERSONAL, "subject": "Robin Example viewed Example lease",
          "body": "Your document has been viewed by Robin. Example Sender has requested your signature."}, "direct"),
        ({**_REQUEST, "subject": _VIEWED["subject"], "body": _VIEWED["body"] + " " + _ASKED}, "direct"),
    ],
    "first request": [(_REQUEST, "direct"), ({**_REQUEST, **_COPIED}, "cc"), ({**_REQUEST, **_PERSONAL}, "direct")],
    "reminder": [(_REMINDER, "cc"), ({**_REMINDER, **_HIS_THREAD}, "direct"),
                 ({**_REMINDER, "subject": "Reminder: Please DocuSign: How the kite was viewed"}, "cc")],
    # A person is speaking, whatever the title says.
    "new comment": [
        (_COMMENT, "direct"), ({**_COMMENT, **_COPIED}, "cc"), ({**_COMMENT, **_PERSONAL}, "direct"),
        ({**_COMMENT, **_MASS_MAIL}, "direct"), ({**_COMMENT, **_HIS_THREAD, **_COPIED}, "cc"),
        ({**_COMMENT, "subject": "New comment on Example kite form",
          "body": "Robin Example commented on Example kite form Robin Example I cannot open page two. VIEW"}, "direct"),
        ({**_COMMENT, "subject": "New comment on How the kite was viewed"}, "direct"),
        ({**_COMMENT, "labels": ["SPAM"]}, "noise"),
    ],
    "expiration pending": [
        (_EXPIRING, "cc"), ({**_EXPIRING, **_PERSONAL}, "cc"), ({**_EXPIRING, **_COPIED}, "cc"),
        ({**_EXPIRING, **_HIS_THREAD}, "direct"), ({**_EXPIRING, **_HIS_THREAD, **_COPIED}, "cc"),
    ],
    "completed": [(_COMPLETED, "noise"), ({**_COMPLETED, "subject": "Completed: How the kite was viewed"}, "noise")],
}


@pytest.mark.parametrize("kind", _SIGNING_MAIL)
def test_mail_from_a_signing_service_reads_as_what_it_is(warehouse, kind):
    messages = []
    for number, (mail, _) in enumerate(_SIGNING_MAIL[kind]):
        messages.append({**mail, "id": str(number)})
        if mail.get("his_thread"):
            messages.append(_sent_by_zach(str(number), to="colleague@example.com", at=_NOW + timedelta(hours=1)))
    tiers = _gmail_tiers(warehouse, messages)
    assert [tiers[str(number)] for number in range(len(_SIGNING_MAIL[kind]))] == [tier for _, tier in _SIGNING_MAIL[kind]]


def test_an_away_message_is_not_taking_part_in_a_thread(warehouse):
    """The vacation responder answers machines too. None of the participation
    checks, nor the people Zach writes to, may count what it sent."""
    earlier, later = _NOW - timedelta(hours=1), _NOW + timedelta(hours=1)
    notice = {"from": "Example Host <express@example-host.test>", "labels": ["CATEGORY_UPDATES"],
              "subject": "Server example-1 is offline", "body": "The server stopped answering."}
    colleague = {"from": "Robin <robin@example-guild.test>", "subject": "Kite evening",
                 "to": ["teammate@example.com"], "cc": ["z@x.test"]}
    tiers = _gmail_tiers(warehouse, [
        {**notice, "id": "away-after"},
        _away_reply("away-after", to="express@example-host.test", at=later),
        {**notice, "id": "away-before"},
        _away_reply("away-before", to="express@example-host.test", at=earlier),
        # Both away messages went to one address: not two letters to a contact.
        {**notice, "id": "third-notice"},
        {**colleague, "id": "answered"},
        _sent_by_zach("answered", to="robin@example-guild.test", at=later),
        {**colleague, "id": "away-only"},
        _away_reply("away-only", to="robin@example-guild.test", at=later),
    ])
    assert {key: tier for key, tier in tiers.items() if not key.startswith("zach-")} == {
        "away-after": "noise", "away-before": "noise", "third-notice": "noise",
        "answered": "direct", "away-only": "cc",
    }


def test_the_people_zach_writes_to_are_counted_in_one_pass_over_his_accounts(warehouse):
    """Mail from any synced account counts, whichever mailbox holds the copy. The
    account list is read once: a lookup per message keeps the scan on one worker."""
    _ensure_all_source_tables(warehouse)
    for account in ("z@x.test", "other@y.test", ""):
        warehouse._command("INSERT INTO @gmail_sync_state (account) VALUES (%s)", (account,))
    away = '{"headers": [{"name": "Auto-Submitted", "value": "auto-replied"}]}'
    earlier = _NOW - timedelta(hours=1)
    for message_id, account, sender, to, at, payload in (
        ("own", "z@x.test", "Zach <Z@X.test>", ["Robin <Robin@example.test>", "casey@example.test"], earlier, "{}"),
        ("other-account", "z@x.test", "other@y.test", ["robin@example.test"], _NOW, "{}"),
        # A mailbox that has mail but no sync state yet still counts as his.
        ("unlisted", "new@w.test", "new@w.test", ["taylor@example.test"], _NOW, "{}"),
        ("away", "z@x.test", "z@x.test", ["casey@example.test"], _NOW, away),
        ("inbound", "z@x.test", "robin@example.test", ["z@x.test"], _NOW, "{}"),
        ("nobody", "z@x.test", "z@x.test", [], _NOW, "{}"),
    ):
        warehouse._command(
            "INSERT INTO @gmail_messages (account, message_id, from_address, to_addresses, internal_date, payload_json) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (account, message_id, sender, to, at, payload),
        )
    sql = gmail_correspondents_sql() % {}
    assert sorted(warehouse._query(sql)) == [
        ("casey@example.test", 1, earlier), ("robin@example.test", 2, _NOW), ("taylor@example.test", 1, _NOW),
    ]
    plan = "\n".join(row[0] for row in warehouse._query("EXPLAIN " + sql))
    assert "InitPlan" in plan and "SubPlan" not in plan, plan
    warehouse._command("DELETE FROM @gmail_sync_state")
    assert sorted(row[0] for row in warehouse._query(sql)) == [
        "casey@example.test", "robin@example.test", "taylor@example.test",
    ]


def test_a_hosting_traffic_notice_is_noise_and_a_person_or_a_shutdown_is_not(warehouse):
    host = {"from": "Example Host <express@example-host.test>", "labels": ["CATEGORY_PERSONAL"],
            "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}}
    earlier = _NOW - timedelta(hours=1)
    tiers = _gmail_tiers(warehouse, [
        {**host, "id": "exceeded", "subject": "Server example-1 has exceeded its included traffic",
         "body": "Further traffic is billed per terabyte."},
        {**host, "id": "close", "subject": "Server example-1 is close to exceeding its included bandwidth",
         "body": "It has used 75% of its included bandwidth."},
        {**host, "id": "shutdown", "subject": "Server example-1 has exceeded its included traffic",
         "body": "Your server will be suspended today."},
        {**host, "id": "teammate", "from": "Robin <example.user@gmail.com>", "headers": {},
         "subject": "We exceeded our included traffic", "body": "Shall I move the kite photos?"},
        {**host, "id": "answered", "subject": "Re: example-1 has exceeded its included traffic",
         "body": "I raised the ceiling for you."},
        _sent_by_zach("answered", to="express@example-host.test", at=earlier),
        {**host, "id": "sights", "subject": "Your guide to the old town", "body": "A walk with no traffic is included."},
    ])
    assert {key: tier for key, tier in tiers.items() if not key.startswith("zach-")} == {
        "exceeded": "noise", "close": "noise", "shutdown": "direct", "teammate": "direct",
        "answered": "direct", "sights": "direct",
    }


def test_forwarding_a_newsletter_does_not_make_it_a_conversation(warehouse):
    one_click = {"List-Unsubscribe": "<https://example.com/u>", "List-Unsubscribe-Post": "List-Unsubscribe=One-Click"}
    newsletter = {**one_click, "List-Id": "Example News <news.example.com>"}
    later, earlier = _NOW + timedelta(hours=1), _NOW - timedelta(hours=1)
    messages = [
        {"id": "forwarded", "from": "Example News <editor@example.org>", "subject": "This week", "headers": newsletter},
        # A help desk's person answering a case, and a ticket for a sign-up.
        {"id": "case", "from": "Help desk <case-1@example.org>", "subject": "Your kite case",
         "body": "You asked us to change the kite on file. Which one should replace it?", "headers": {"Precedence": "bulk"}},
        {"id": "sign-up", "from": "Organizer <kites@example.org>", "subject": "Your place at the kite evening",
         "headers": {"Precedence": "bulk", "List-Unsubscribe": "<https://example.com/u>"}},
        # An answer to something Zach wrote, sent through list software.
        {"id": "answer", "from": "Editor <editor@example.org>", "subject": "Re: a question", "headers": newsletter},
        # People, whose mail carries some of the same headers.
        {"id": "group", "from": "Neighbor <neighbor@example.net>", "subject": "Block party?",
         "headers": {"List-Id": "<street.example.net>", "List-Unsubscribe": "<mailto:leave@example.net>"}},
        {"id": "discussion", "from": "Maintainer <dev@example.net>", "subject": "Patch review",
         "headers": {**newsletter, "Precedence": "list"}},
        {"id": "party", "from": "Friend <friend@invites.example.com>", "subject": "Holiday party", "headers": one_click},
    ]
    messages += [
        _sent_by_zach(m["id"], to="colleague@example.com", at=earlier if m["id"] == "answer" else later)
        for m in list(messages)
    ]
    tiers = _gmail_tiers(warehouse, messages)
    assert {key: tier for key, tier in tiers.items() if not key.startswith("zach-")} == {
        "forwarded": "noise", "case": "direct", "sign-up": "direct",
        "answer": "direct", "group": "direct", "discussion": "direct", "party": "direct",
    }


@pytest.mark.parametrize("opt_out", [
    'Type "unsubscribe" and we will leave you alone.',
    "Say ‘please stop’ and I’ll leave it there.",
    "Respond with “remove me” and that was the last email.",
    'If it is not relevant, respond "opt out".',
])
def test_a_sales_sequence_that_scripts_its_own_opt_out_is_noise(warehouse, opt_out):
    body = f"Hi Zach,\n\nWe help teams like yours. Worth a quick call?\n\nSam Seller\nExample Co\n\n{opt_out}"
    tiers = _gmail_tiers(warehouse, [
        {"id": "pitch", "from": "Sam Seller <sam@example-sales.com>", "subject": "Quick question", "body": body},
    ])
    assert tiers == {"pitch": "noise"}


def test_a_stranger_writing_to_zach_personally_stays_direct(warehouse):
    script = 'Type "unsubscribe" and we will leave you alone.'
    pitch = f"Hi Zach,\n\nWorth a quick call?\n\n{script}"
    messages = [
        {"id": "student", "from": "Student <student@example.edu>", "subject": "Question about kites",
         "body": "Hi Zach, I build kites. Could you look at my drawing?"},
        # Asking a favour and inviting a plain "no".
        {"id": "invites-no", "from": "Founder <founder@example-startup.com>", "subject": "A favour",
         "body": 'Would you look over my drawing?\n\nIf you are busy, say "no" and I will not follow up.'},
        {"id": "last-note", "from": "Student <student@example.edu>", "subject": "Following up",
         "body": "Last note from me about the kite. No worries if not!"},
        # A pitch with nothing scripted cannot be told from a person: direct.
        {"id": "plain-pitch", "from": "Sam <sam@example-sales.com>", "subject": "Aquariums",
         "body": "Hi Zach, we install aquariums. Open to a visit?"},
        {"id": "personal-mailbox", "from": "Sam <sam@gmail.com>", "subject": "Quick question", "body": pitch},
        {"id": "asks-about-a-pitch", "from": "Colleague <colleague@example.org>", "subject": "Is this real?",
         "body": f"Have you seen this one?\n\nOn Sat, Jan 1, 2000 at 9:00 AM Sam Seller wrote:\n> {script}"},
        {"id": "forwards-a-pitch", "from": "Colleague <colleague@example.org>", "subject": "Fwd: Quick question",
         "body": pitch},
        # Zach answered, or writes to them: a relationship, however it began.
        {"id": "answered", "from": "Sam <sam@example-sales.com>", "subject": "Quick question", "body": pitch},
        _sent_by_zach("answered", to="sam@example-sales.com", at=_NOW + timedelta(hours=1)),
        {"id": "vendor", "from": "Vendor <vendor@example-vendor.com>", "subject": "Reorder?", "body": pitch},
    ]
    _ensure_all_source_tables(warehouse)
    for hour in (2, 3):
        warehouse._command(
            "INSERT INTO @gmail_messages (account,message_id,thread_id,internal_date,from_address,to_addresses,synced_at)"
            " VALUES ('z@x.test',%s,%s,%s,'z@x.test',ARRAY['vendor@example-vendor.com'],%s)",
            (f"zach-order-{hour}", f"order-{hour}", _NOW - timedelta(days=hour), _NOW),
        )
    tiers = _gmail_tiers(warehouse, messages)
    assert {tier for key, tier in tiers.items() if not key.startswith("zach-")} == {"direct"}, tiers


@pytest.mark.parametrize("sender", ["student@example.edu", "sam@example-startup.com"])
@pytest.mark.parametrize("way_out", [
    'If kites are not for you, reply "pass" and I will not follow up.',
    'If it is not relevant, respond "pass".',
    'Say "no thanks" and I will leave it there.',
    'If this isn\'t a priority, respond "no, thank you".',
    'Type "skip" and I will close my notebook.',
    'Reply "not interested" and I won\'t write again.',
    "Not interested? Send any reply and I will stop.",
])
def test_a_polite_way_to_say_no_does_not_make_a_letter_cold(warehouse, sender, way_out):
    tiers = _gmail_tiers(warehouse, [
        {"id": "letter", "from": f"Stranger <{sender}>", "subject": "Kite interview",
         "body": f"Hi Zach,\n\nMay I interview you about kites?\n\n{way_out}"},
    ])
    assert tiers == {"letter": "direct"}


@pytest.mark.parametrize("answer", [
    "Thank you for asking about our kites. Which questions can I answer?",
    "Good to meet you through our friend. When could we talk?",
    "You asked to see the kite in flight. Does Tuesday work?",
    "You opened an account with us. How is the first kite?",
    "You are registered for the kite evening. Doors open at six.",
])
@pytest.mark.parametrize("footer", [
    "To stop these emails, click here <https://example.com/u>.",
    "Should we stop sending you messages? Unsubscribe <https://example.com/u>.",
    "Would you like to opt out?",
])
def test_an_answer_to_zachs_own_enquiry_stays_direct_whatever_sales_tool_sent_it(warehouse, answer, footer):
    """The tool's footer and header say how it was sent, not that it was unasked for."""
    tiers = _gmail_tiers(warehouse, [
        {"id": "answer", "from": "Rep <rep@example-kites.com>", "subject": "Your kite",
         "body": f"Hi Zach,\n\n{answer}\n\nRep\n\n{footer}", "headers": {"X-SalesLoft-Example": "1"}},
    ])
    assert tiers == {"answer": "direct"}


def test_automated_booking_and_checkin_notices_are_noise_while_human_and_urgent_booking_mail_stays_direct(warehouse):
    """Routine automated booking confirmations, parking reminders and check-in
    prompts go to noise via general signals; personal notes, hosts/landlords,
    threads Zach engaged in, and urgent cancellation/payment notices stay direct."""
    later = _NOW + timedelta(hours=2)
    earlier = _NOW - timedelta(hours=2)
    messages = [
        # Automated parking confirmations & reminders (including policy boilerplate)
        {"id": "lot-confirm", "from": "garages@example-lots.test",
         "subject": "North Garage Parking Confirmation",
         "body": ("Parking pass issued for Lot B.\nReference: KITE9911\n"
                  "Free cancellation up to 12 hours before arrival."),
         "headers": {"X-Authentic-SMTP": "9001.1:4001"}},
        {"id": "lot-reminder", "from": "garages@example-lots.test",
         "subject": "Reminder: Parking Reservation for East Garage",
         "body": "Upcoming pass reminder for Saturday morning. Bring your pass code.",
         "headers": {"X-Authentic-SMTP": "9001.2:4001"}},
        # Automated travel reminder and forwarded itinerary confirmation
        {"id": "trip-reminder", "from": "desk@example-trips.test",
         "subject": "Upcoming glider booking reminder #GLD9021",
         "body": "Your upcoming trip is three days away. Review pickup instructions online.",
         "headers": {"X-Mailer": "sendhtml"}},
        {"id": "flight-confirm-fwd", "from": "bookings@example-carrier.test",
         "subject": "Your booking confirmation PLANE77",
         "body": "Ticket issued for reference PLANE77. Manage your itinerary online.",
         "labels": ["CATEGORY_UPDATES"]},
        _sent_by_zach("flight-confirm-fwd", to="colleague@example.com", at=later),
        # Automated check-in reminders (including forwarded CATEGORY_UPDATES)
        {"id": "car-checkin", "from": "booking@example-vehicles.test",
         "subject": "Complete online check-in before arrival",
         "body": "Mobile check-in is ready before arrival; skip the counter at the desk.",
         "labels": ["CATEGORY_UPDATES"],
         "headers": {"X-SFMC-Stack": "9", "List-Help": "<https://example-vehicles.test/prefs>"}},
        _sent_by_zach("car-checkin", to="colleague@example.com", at=later),
        {"id": "flight-checkin", "from": "checkin@example-carrier.test",
         "subject": "Online check-in is now open for your trip",
         "body": "Ready to check in for your flight and save your boarding pass.",
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        # MUST STAY DIRECT: urgent exceptions (passive, active, future, payment due)
        {"id": "canceled-passive", "from": "booking@example-vehicles.test",
         "subject": "Your booking has been canceled - Ref: PLANE77",
         "body": "Your kayak reservation has been canceled. Contact our desk for options.",
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        {"id": "canceled-active", "from": "booking@example-vehicles.test",
         "subject": "Booking update for Ref: CAR8811",
         "body": "Our dispatch team had to cancel your reservation. Please pick another kayak.",
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        {"id": "payment-due-cancel", "from": "booking@example-stay.test",
         "subject": "Reservation reminder: payment due today",
         "body": "Your stay will be canceled tonight unless you pay the balance.",
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        {"id": "payment-deadline-lose", "from": "booking@example-stay.test",
         "subject": "Booking reminder for Friday",
         "body": "Please complete payment by 5pm or you will lose your reservation.",
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        {"id": "unable-to-confirm", "from": "desk@example-trips.test",
         "subject": "Kayak booking reference notice #KYK4410",
         "body": "We regret to inform you that we are unable to confirm your vehicle request.",
         "headers": {"X-Mailer": "sendhtml"}},
        {"id": "failed-payment", "from": "billing-desk@example-cover.test",
         "subject": "Urgent: Update your payment card for account 4012",
         "body": "Payment declined for your monthly plan. Please update your payment card today.",
         "labels": ["CATEGORY_UPDATES"],
         "headers": {"X-SFMC-Stack": "4", "List-Help": "<https://example-cover.test/prefs>"}},
        _sent_by_zach("failed-payment", to="colleague@example.com", at=later),
        # MUST STAY DIRECT: real people, lodges, landlords, hosts, engaged threads
        {"id": "lodge-person", "from": "Robin <robin@example-lodge.test>",
         "subject": "Cabin reservation confirmation",
         "body": "Lovely chat about the cabin! Confirmation number: 48213. Let me know if you want extra firewood."},
        {"id": "landlord-rental", "from": "Pat <pat@example-rentals.test>",
         "subject": "Kiln rental confirmation",
         "body": "Arrival date: June 3. I will meet you with the keys at the front porch."},
        {"id": "person-personal-mb", "from": "sitter@gmail.com",
         "subject": "Pet Boarding Reservation Confirmation",
         "body": "We have space next week. Give me a call whenever you want to arrange drop-off."},
        {"id": "inn-staff-note", "from": "desk@example-inn.test",
         "subject": "Question about your check-in tonight",
         "body": "Hi, we have an upstairs corner room open if you prefer a quieter floor."},
        {"id": "host-door-code", "from": "alex@example-cabin.test",
         "subject": "Your weekend stay details",
         "body": "Welcome! The porch keypad code for check-in is 4829."},
        {"id": "meeting-checkin", "from": "jordan@example-partner.test",
         "subject": "Rocket club check-in",
         "body": "Wanted to check in before we wrap up the schedule. Does Thursday work?"},
        {"id": "thread-i-started", "from": "bookings@example-hall.test",
         "subject": "Your hall reservation confirmation",
         "body": "Reference HALL42 is confirmed per your earlier note.",
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        _sent_by_zach("thread-i-started", to="bookings@example-hall.test", at=earlier),
        # Human concierge thread where Zach replied directly back to the sender
        {"id": "concierge-replied", "from": "agent@concierge.example-card.test",
         "subject": "Table Reservation Confirmation",
         "body": "Good speaking with you earlier. They are booked at 7pm; would 8pm work instead?",
         "labels": ["CATEGORY_UPDATES"]},
        {"id": "zach-concierge-reply", "thread": "concierge-replied", "from": "Zach <z@x.test>",
         "subject": "Re: Table Reservation Confirmation", "body": "8pm works great, thank you!",
         "at": later, "labels": ["SENT"], "to": ["agent@concierge.example-card.test"]},
    ]
    tiers = _gmail_tiers(warehouse, messages)
    assert {k: v for k, v in tiers.items() if not k.startswith("zach-")} == {
        "lot-confirm": "noise",
        "lot-reminder": "noise",
        "trip-reminder": "noise",
        "flight-confirm-fwd": "noise",
        "car-checkin": "noise",
        "flight-checkin": "noise",
        "canceled-passive": "direct",
        "canceled-active": "direct",
        "payment-due-cancel": "direct",
        "payment-deadline-lose": "direct",
        "unable-to-confirm": "direct",
        "failed-payment": "direct",
        "lodge-person": "direct",
        "landlord-rental": "direct",
        "person-personal-mb": "direct",
        "inn-staff-note": "direct",
        "host-door-code": "direct",
        "meeting-checkin": "direct",
        "thread-i-started": "direct",
        "concierge-replied": "direct",
    }


def test_a_changed_trip_stays_direct_while_policy_wording_about_changes_is_noise(warehouse):
    """A booking notice saying a time, gate or schedule changed needs Zach to act,
    so it stays direct. Text about what might change, how to change it, or an
    amendment that moves no time leaves the routine notice in noise."""
    changed = {
        # (subject, body)
        "now-departs": ("Your itinerary has been updated",
                        "Your flight now departs at 6:10 AM instead of 9:45 AM on Friday."),
        "time-has-changed": ("Booking updated: PLANE77",
                             "Schedule change: your departure time has changed to 6:10 AM."),
        "delayed-by": ("Reservation reminder: gate and time change", "Your flight is delayed by 3 hours."),
        "new-departure-time": ("Schedule change for booking ref PLANE77", "New departure time 6:10 AM."),
        # One wording each, under a subject that says nothing changed.
        **{key: ("Your booking confirmation PLANE77", body) for key, body in {
            "schedule-change": "There has been a schedule change to your glider trip.",
            "schedule-has-changed": "The glider schedule has changed.",
            "been-delayed": "Unfortunately the glider has been delayed until 8 PM.",
            "will-be-delayed": "Glider 77 will be delayed by an hour.",
            "glider-delayed": "Flight 77 delayed until 8 PM.",
            "rescheduled": "Your glider was rescheduled for Sunday.",
            "we-rescheduled": "We've rescheduled your glider ride.",
            "had-to-reschedule": "The pilot had to reschedule the glider ride.",
            "arrival-changed": "The arrival time was changed to 7:20 PM.",
            "pickup-moved": "Your pickup time has been moved to 4 PM.",
            "pickup-moved-clock": "Your pickup has moved to 4 PM.",
            "checkin-now": "Your check-in time is now 5 PM.",
            "checkin-new": "Please note the new check-in time: 5 PM.",
            "revised-pickup": "Revised pick-up time: 4 PM at the hangar.",
            "changed-your-time": "The pilot changed your departure time to noon.",
            "gate-change": "Gate change: walk to B12.",
            "gate-has-changed": "Your gate has changed to B12.",
            "new-gate": "The new gate is B12.",
            "now-leaves": "The glider now leaves at noon.",
            "now-arrives": "The glider now arrives at noon.",
            "will-now-depart": "The glider will now depart at noon.",
            "pickup-changed-clock": "Your pickup changed from 2:30 PM to 4 PM.",
            "scheduled-time": "Your new scheduled\ndeparture time is noon.",
            "new-time": "New time: 4 PM at the hangar.",
            "departure-is-now": "Glider departure is now 6:10 AM.",
            "will-change-to": "The glider ride will change to 6:10 AM.",
            "gate-is-now": "Your gate is now B12.",
            "instead-of": "The glider takes off at 6:10 AM instead of 9:45 AM.",
            # Policy wording beside a real change does not hide the change.
            "policy-then-change": "Glider times may change. If the wind is delayed, wait in the hangar.\n"
                                  "Your glider now departs at noon.",
            "condition-then-change": "If you still want to fly, your new departure time is noon.",
            "condition-without-comma": "If you fly with us tomorrow your glider now departs at noon.",
            "condition-line-then-change": "Fold the kites if needed\nNew departure time 6:10 AM",
            # "Allow extra time" is advice around a change, not a fare rule.
            "allow-as-delayed": "Please allow extra time as your glider flight is delayed by 3 hours.",
            "allow-because-moved": "Please allow extra time because your glider pickup time has changed.",
            "fare-allows-because": "Your fare allows a free kite swap because your glider is delayed until noon.",
            "will-notify-because": "We will notify you of a kite swap because your glider is delayed until noon.",
            # The change named first, or the trip part without the word "time".
            "change-to-schedule": "There has been a change to your flight schedule, glider friend.",
            "change-to-schedule-times": "There has been a change to your flight schedule\n"
                                        "Glider out: 6:10 AM Friday\nGlider back: 9:15 AM Friday",
            "change-to-time": "There is a change to your departure time from the hangar.",
            "changes-to-time": "The pilot had to make changes to your pickup time.",
            "delay-to-flight": "There is a delay to your flight over the kite field.",
            "flight-delay": "Flight delay: PLANE77 glides out at 8 PM.",
            "departure-has-changed": "Your glider flight departure has changed.",
            "checkin-has-changed": "The hangar check-in has changed.",
            "flight-moved-to": "Your flight has been moved to Saturday with the gliders.",
            "booking-moved-to": "Your booking has been moved to Saturday with the gliders.",
        }.items()},
    }
    routine = {
        "amendment": ("Your booking has been updated - Ref: PLANE77",
                      "We completed the adjustment you requested for your glider rental."),
        "reference-changed": ("Your booking has been updated - Ref: PLANE77",
                              "The kite code on your booking has changed."),
        **{key: ("Your booking confirmation PLANE77", body) for key, body in {
            "changes-free": "Glider changes are free until Thursday noon.",
            "times-may": "Glider departure times may change with the wind.",
            "subject-to-change": "Your departure time and gate are subject to change.",
            "if-delayed": "The hangar stays open if your glider is delayed.",
            "if-delayed-wrapped": "The hangar stays open late if your\nglider is delayed by the wind.",
            "if-list": "If your glider is late, delayed, or rescheduled, visit the hangar.",
            "in-the-event": "In the event of a schedule change, visit the hangar.",
            "any-change": "The pilot will text you about any schedule change.",
            "may-be-delayed": "Gliders may be delayed by wind.",
            "that-are-delayed": "Kites are lent out for gliders that are delayed.",
            "is-it-delayed": "Has your glider been delayed? Visit the hangar.",
            "can-be-rescheduled": "Glider rides can be rescheduled up to noon on Thursday.",
            "when-changed": "The hangar board shows when your gate has changed.",
            "pick-new-time": "Open the hangar page to choose a new departure time.",
            "free-change": "Your ticket has one free time change until Thursday.",
            "change-is-free": "A schedule change is free until Thursday.",
            "checkin-time-open": "The check-in time is now open for booking.",
            "change-fee": "The schedule change fee is two kites.",
            "plain-times": "Departure time: 9:45 AM. Arrival time: 11:30 AM. Gate: B12.",
            "gate-code": "Your new gate code for the hangar is 4829.",
            "changes-to-reservation": "Changes to your reservation: we understand kite plans change.",
            "need-to-make-changes": "Visit the hangar if you need to make changes to your trip by glider.",
            "online-changes": "You can make a change to your departure time at the hangar.",
            "change-costs": "A change to your departure time costs two kites.",
            "liability-for-delay": "The hangar accepts no liability for delay or lost kites.",
            "liability-for-flight-delay": "The hangar accepts no liability for flight delay or lost kites.",
            "delay-cover": "Add flight delay insurance for two kites.",
            "fare-allows": "Your glider fare allows a schedule change until Thursday.",
            "allows-changes": "The hangar allows free time changes until Thursday.",
            "will-notify": "We will notify you of a schedule change by kite.",
            "not-responsible": "The hangar is not responsible for a schedule change.",
            "moved-to-account": "Your booking has been moved to your hangar account.",
        }.items()},
    }
    headers = {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}
    messages = [
        {"id": key, "from": "desk@example-gliders.test", "subject": subject, "body": body, "headers": headers}
        for key, (subject, body) in {**changed, **routine}.items()
    ]
    # The check-in rule shares the guard.
    for key, body in {"checkin-delayed": "Your glider is delayed by 2 hours.",
                      "checkin-routine": "The hangar stays open if your glider is delayed."}.items():
        messages.append({"id": key, "from": "desk@example-gliders.test", "headers": headers,
                         "subject": "Online check-in is now open for your trip", "body": body})
    assert _gmail_tiers(warehouse, messages) == {
        **dict.fromkeys([*changed, "checkin-delayed"], "direct"),
        **dict.fromkeys([*routine, "checkin-routine"], "noise"),
    }


def test_automated_usage_limit_and_mass_holiday_mailings_are_noise_while_human_notes_stay_direct(warehouse):
    """Automated usage-limit notices and mass holiday/bulk mailings go to noise;
    personal holiday notes, plain pitches, grants, impending suspensions, and
    direct replies to senders stay direct."""
    later = _NOW + timedelta(hours=1)
    one_click = {
        "List-Unsubscribe": "<https://example-bulk.test/u>",
        "List-Unsubscribe-Post": "List-Unsubscribe=One-Click",
    }
    messages = [
        # Automated usage limit notice sent under a rep's name via CRM and forwarded
        {"id": "usage-limit-fwd", "from": "Taylor Rep <taylor@example-pipe.test>",
         "subject": "Notice: 95% of monthly quota used on ExamplePipe",
         "body": "Hello, your workspace has reached 95% of its monthly workflow quota.",
         "labels": ["CATEGORY_UPDATES"],
         "headers": {"Feedback-ID": "abc:def:ghi:HubSpot", "X-HS-Cid": "cid-456"}},
        _sent_by_zach("usage-limit-fwd", to="teammate@example.com", at=later),
        {"id": "quota-alert", "from": "cloud@example-cloud.test",
         "subject": "Quota alert: 90% of your API limit reached",
         "body": "Your project has exceeded its monthly API allowance.",
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        # Mass holiday mailing with collective audience salutation/sign-off (no bulk headers)
        {"id": "mass-holiday", "from": "Morgan <morgan@example-guild.test>",
         "subject": "Happy Holidays from Example Guild",
         "body": "Dear valued partners,\n\nWarm seasonal wishes from all of us at Example Guild!"},
        {"id": "mass-holiday-bulk", "from": "Team <team@example-studio.test>",
         "subject": "Season's Greetings!",
         "body": "Warmest wishes for the winter season.",
         "headers": {"List-Unsubscribe": "<https://example-studio.test/unsub>"}},
        # Forwarded bulk broadcast (Precedence: bulk + One-Click)
        {"id": "bulk-promo-fwd", "from": "hi@example-card.test",
         "subject": "Seasonal partner offer ends Friday",
         "body": "Claim your partner credit before the end of the month.",
         "labels": ["CATEGORY_PROMOTIONS"],
         "headers": {**one_click, "Precedence": "bulk"}},
        _sent_by_zach("bulk-promo-fwd", to="teammate@example.com", at=later),
        # Regression (Blocker #4): existing List-Id + one-click newsletter stays
        # noise even when its body mentions a cancellation (never promoted to direct).
        {"id": "newsletter-mentions-cancel", "from": "digest@example-news.test",
         "subject": "Weekly theater roundup",
         "body": "The big show was canceled this week due to weather.",
         "headers": {**one_click, "List-Id": "Weekly Roundup <news.example-news.test>"}},
        _sent_by_zach("newsletter-mentions-cancel", to="teammate@example.com", at=later),
        # MUST STAY DIRECT:
        {"id": "friend-holiday-place", "from": "Sam <sam@example-friends.test>",
         "subject": "Happy Holidays from Exampleville",
         "body": "Hope the snow on Example Hill is holding up — we should ski in January!"},
        {"id": "personal-holiday", "from": "Colleague <colleague@example-partner.test>",
         "subject": "Happy Holidays, moonbase pal!",
         "body": "Hi Zach, hope you get a good rest over the break. Let's catch up in January!"},
        {"id": "holiday-cold-pitch", "from": "Sales Rep <rep@example-vendor.test>",
         "subject": "Happy New Year, moonbase pal!",
         "body": "Hi Zach, we help organizations modernize their directory. Open to a quick call?"},
        {"id": "grant-dear-friends", "from": "Officer <officer@example-foundation.test>",
         "subject": "Fellowship award discussion",
         "body": "Dear Friends, we would like to discuss a fellowship award with your team next week."},
        {"id": "limit-will-suspend", "from": "cloud@example-cloud.test",
         "subject": "Usage limit reached",
         "body": "Service will be suspended today unless you upgrade your plan.",
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        {"id": "account-suspended", "from": "trust@example-host.test",
         "subject": "Account suspended after usage review",
         "body": "Your account has been suspended due to unusual activity. Please respond today.",
         "labels": ["CATEGORY_UPDATES"],
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        _sent_by_zach("account-suspended", to="teammate@example.com", at=later),
        {"id": "human-usage-pitch", "from": "Founder <founder@example-metrics.test>",
         "subject": "Quick idea on API usage",
         "body": "Hi Zach, saw your open-source project and noticed usage is growing fast. Worth chatting?"},
    ]
    tiers = _gmail_tiers(warehouse, messages)
    assert {k: v for k, v in tiers.items() if not k.startswith("zach-")} == {
        "usage-limit-fwd": "noise",
        "quota-alert": "noise",
        "mass-holiday": "noise",
        "mass-holiday-bulk": "noise",
        "bulk-promo-fwd": "noise",
        "newsletter-mentions-cancel": "noise",
        "friend-holiday-place": "direct",
        "personal-holiday": "direct",
        "holiday-cold-pitch": "direct",
        "grant-dear-friends": "direct",
        "limit-will-suspend": "direct",
        "account-suspended": "direct",
        "human-usage-pitch": "direct",
    }


def test_vendor_policy_notices_are_noise_while_a_person_writing_about_a_policy_stays_direct(warehouse):
    """A vendor announcing a change to its own legal documents through mail
    software goes to noise. A person writing about a contract or a policy stays
    direct, with or without a sales tool, and so does a notice that needs him."""
    earlier = _NOW - timedelta(hours=1)
    mailer = {"Feedback-ID": "example-cloud:1:2:Mailer"}
    messages = [
        {"id": "subprocessor", "from": "hello-team@example-cloud.test",
         "subject": "Changes to the ExampleCloud subprocessor list",
         "body": ("We are adding a vendor to our list of subprocessors.\nNew entry: Example Queue\n"
                  "Starts on: March 3\nThe full list lives at https://example-cloud.test/vendors."),
         "headers": mailer},
        {"id": "privacy-marketo", "from": "privacy@example-charts.test",
         "subject": "We've changed our Privacy Notice",
         "body": "Hi Zach, the short version: shorter sentences and a new section on cookies.",
         "headers": {"X-MarketoID": "000-EXA-000:1:2"}},
        {"id": "terms-eloqua", "from": "crew@example-phones.test",
         "subject": "ExamplePhones: revised Terms of Use and Acceptable Use Policy",
         "body": "The revised terms take effect on May 9. No action is required from any pilot.",
         "headers": {"X-elqPod": "0x00"}},
        {"id": "dpa-ses", "from": "crew@example-mapper.test",
         "subject": "Upcoming changes to our Data Processing Addendum",
         "body": "We will be revising our Data Processing Addendum on June 6 for every customer.",
         "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"}},
        {"id": "notice-my-link", "from": "crew@example-mapper.test",
         "subject": "Upcoming changes to our Data Processing Addendum",
         "body": ("We will be revising our Data Processing Addendum on June 6 for every mapper. "
                  "Read it at https://example-mapper.test/my/legal. "
                  "If you have any concerns, write to maps@example-mapper.test."),
         "headers": mailer},
        # MUST STAY DIRECT: people, by their own mail client
        {"id": "person-dpa", "from": "Robin <robin@example-partner.test>",
         "subject": "Updated data processing agreement",
         "body": "We have updated our data processing agreement with the clause on student records. Does it work for the robot clubs?"},
        {"id": "person-legal-desk", "from": "legal@example-partner.test",
         "subject": "Changes to our moonbase terms of service",
         "body": "We have changed our terms of service so your clubs can sign up. Tell us if section 4 is a problem."},
        {"id": "person-question", "from": "Parent <parent@gmail.com>",
         "subject": "Question on your privacy policy and subprocessors",
         "body": "Which subprocessors see my kid's address?"},
        # MUST STAY DIRECT: people whose sales or practice tool stamps their mail
        {"id": "rep-crm-draft", "from": "Taylor <taylor@example-vendor.test>",
         "subject": "Updated DPA for the pilot",
         "body": "Hi Zach, we have updated our DPA with the edits you asked for. The redline is attached.",
         "headers": {**mailer, "X-HS-Cid": "hs-1"}},
        {"id": "rep-crm-first-person", "from": "Taylor <taylor@example-vendor.test>",
         "subject": "Changes to our moonbase terms of service",
         "body": "I wanted to walk you through it before we change our moonbase terms of service in the fall.",
         "headers": {**mailer, "X-HS-Cid": "hs-2"}},
        {"id": "rep-crm-asks", "from": "Taylor <taylor@example-vendor.test>",
         "subject": "New subprocessor for the pilot",
         "body": "We are adding a subprocessor to our list for the pilot. Would you be fine with that?",
         "headers": {**mailer, "X-HS-Cid": "hs-3"}},
        {"id": "rep-crm-offers-call", "from": "Taylor <taylor@example-vendor.test>",
         "subject": "Changes to our moonbase terms of service",
         "body": "We are changing our moonbase terms of service in the fall. Happy to go over it with your team.",
         "headers": {**mailer, "X-HS-Cid": "hs-4"}},
        *({"id": f"rep-crm-{key}", "from": "Robin <robin@example-partner.test>",
           "subject": "Updated DPA for the moonbase",
           "body": f"Hi Zach, we have updated our moonbase DPA. {ask} Robin", "headers": mailer}
          for key, ask in {
              "i-need": "I need the kite page back by Friday.",
              "i-can": "I can mail the old kite page too.",
              "call-me": "Call me if section 4 grounds the kites.",
              "email-me": "Just email me when the kites land.",
              "tell-me": "Tell me if section 4 grounds the kites.",
              "please-sign": "Please sign it when the kites land.",
              "please-review-send": "Please review and\nsend the kite page over.",
              "please-section-send": "Please read section 4 and send over any kite edits.",
              "please-return": "Please return it with the kites.",
              "please-approve": "Please read, then approve the kite page.",
              "send-back": "Read the kite page and send it back.",
              "any-thoughts": "It covers your kite pilots now. Any thoughts on the kites?",
              "any-concerns": "Any concerns about the kite page?",
          }.items()),
        {"id": "counsel-his-policy", "from": "Counsel <counsel@example-law.test>",
         "subject": "Revised privacy policy",
         "body": "We have revised your privacy policy for the new site. It takes effect when the board approves it.",
         "headers": mailer},
        {"id": "known-rep", "from": "rep@example-known.test",
         "subject": "Changes to our moonbase terms of service",
         "body": "We are changing our terms of service on July 7.",
         "headers": mailer},
        *({"id": f"zach-to-rep-{n}", "from": "Zach <z@x.test>", "subject": f"Pilot note {n}", "at": earlier,
           "labels": ["SENT"], "to": ["rep@example-known.test"]} for n in (1, 2)),
        # MUST STAY DIRECT: the notice needs him
        {"id": "must-accept", "from": "crew@example-host.test",
         "subject": "We've updated our moonbase Terms of Service",
         "body": "We have updated our moonbase Terms of Service. You must accept them by tonight to keep access.",
         "headers": mailer},
        *({"id": f"must-{key}", "from": "crew@example-host.test",
           "subject": "We've updated our moonbase Terms of Service",
           "body": f"We have updated our moonbase Terms of Service. {ask}", "headers": mailer}
          for key, ask in {
              "please-accept": "Please accept the moonbase terms by Friday.",
              "please-agree": "Please agree to the moonbase terms by Friday.",
              "keep-your": "Tick the moonbase box by Friday to keep your rover.",
              "lose-access": "Rovers without a tick by June 1 will lose\naccess.",
              "havent-accepted": "Rovers that haven't accepted by June 1 will be parked.",
              "not-accepted": "Rovers that have not accepted by June 1 will be parked.",
          }.items()),
        {"id": "action-required", "from": "crew@example-host.test",
         "subject": "Action required: changes to our Terms of Service",
         "body": "We are changing our Terms of Service this week.", "headers": mailer},
        {"id": "will-suspend", "from": "crew@example-host.test",
         "subject": "We've updated our Acceptable Use Policy",
         "body": "We have updated our Acceptable Use Policy and your account will be suspended on Friday.",
         "headers": mailer},
        # MUST STAY DIRECT: "policy" and "agreement" that are not a vendor's own legal page
        {"id": "insurance", "from": "broker@example-insure.test",
         "subject": "Update to the club liability policy",
         "body": "We have updated the liability policy to add the summer event.", "headers": mailer},
        {"id": "grant", "from": "officer@example-foundation.test",
         "subject": "Revised grant agreement", "body": "We have revised the grant agreement dates.",
         "headers": mailer},
    ]
    tiers = _gmail_tiers(warehouse, messages)
    noise = {"subprocessor", "privacy-marketo", "terms-eloqua", "dpa-ses", "notice-my-link"}
    assert {k: v for k, v in tiers.items() if not k.startswith("zach-")} == {
        m["id"]: "noise" if m["id"] in noise else "direct"
        for m in messages if m["from"] != "Zach <z@x.test>"
    }


def test_an_automated_notice_with_list_headers_is_noise_and_other_list_mail_stays_cc(warehouse):
    """The automated-notice branch is read before the list/system-notice one."""
    headers = {"List-Id": "<notices.example-lots.test>", "Auto-Submitted": "auto-generated"}
    tiers = _gmail_tiers(warehouse, [
        {"id": "booking", "from": "garages@example-lots.test", "subject": "North Garage Parking Confirmation",
         "body": "Parking pass issued for Lot B.", "headers": headers},
        {"id": "announcement", "from": "garages@example-lots.test", "subject": "North Garage gets a new roof",
         "body": "Work starts in spring.", "headers": headers},
    ])
    assert tiers == {"booking": "noise", "announcement": "cc"}


def test_a_targeted_rewalk_walks_only_candidates_resumes_and_survives_orphans(warehouse):
    """Upgrading from a listed completed signature re-walks only candidate rows,
    resumes across ticks, does not terminate early on an orphaned timeline row,
    and falls back to full backfill from an unknown signature."""
    _ensure_all_source_tables(warehouse)
    adapter = adapter_by_name("gmail_email")
    old_sig = adapter.targeted_rewalk_from_signatures[0]
    new_sig = adapter_definition_signature(adapter)
    assert old_sig != new_sig

    # Seed 3 source emails: a request to sign, a viewed notice (previously direct), other mail.
    rows = [
        ("m-request", _NOW, _SIGNER["from"], "Please DocuSign: Example agreement", _ASKED, ["CATEGORY_UPDATES"], "direct"),
        ("m-viewed", _NOW - timedelta(hours=2), _VIEWED["from"], _VIEWED["subject"], _VIEWED["body"],
         ["CATEGORY_UPDATES"], "direct"),
        ("m-other", _NOW - timedelta(hours=3), "noreply@example-shop.test", "Sale", "50% off", ["CATEGORY_PROMOTIONS"], "noise"),
    ]
    for msg_id, at, sender, subject, body, labels, old_tier in rows:
        warehouse._command(
            "INSERT INTO @gmail_messages (account,message_id,thread_id,internal_date,from_address,subject,snippet,"
            "body_text,label_ids,to_addresses,payload_json,synced_at) "
            "VALUES ('z@x.test',%s,%s,%s,%s,%s,%s,%s,%s,ARRAY['z@x.test'],'{}',%s)",
            (msg_id, msg_id, at, sender, subject, body[:200], body, labels, at),
        )
        warehouse._command(
            "INSERT INTO @timeline_events (adapter,event_id,source,kind,priority,actor,occurred_at,source_table,source_pk,ingest_ts) "
            "VALUES ('gmail_email',%s,'gmail','email',%s,%s,%s,'gmail_messages',%s::jsonb,%s)",
            (f"z@x.test|{msg_id}", old_tier, sender, at, json.dumps({"account": "z@x.test", "message_id": msg_id}), at),
        )
    # Also seed an orphaned `direct` row between m-request and m-viewed (no
    # corresponding base_gmail.messages row) to prove inner-page completion does
    # not end the walk early before reaching m-viewed.
    orphan_at = _NOW - timedelta(hours=1)
    warehouse._command(
        "INSERT INTO @timeline_events (adapter,event_id,source,kind,priority,actor,occurred_at,source_table,source_pk,ingest_ts) "
        "VALUES ('gmail_email','z@x.test|m-orphan','gmail','email','direct',%s,%s,'gmail_messages',%s::jsonb,%s)",
        (_SIGNER["from"], orphan_at, json.dumps({"account": "z@x.test", "message_id": "m-orphan"}), orphan_at),
    )
    warehouse._command(
        "INSERT INTO @timeline_sync_state (adapter,backfill_cursor_event_ts,backfill_cursor_event_id,backfill_done,"
        "watermark_ingest_ts,watermark_event_id,adapter_signature,last_reconcile_at) "
        "VALUES ('gmail_email',%s,'',1,%s,'',%s,%s)",
        (_NOW - timedelta(days=1), _NOW + timedelta(hours=1), old_sig, _NOW),
    )

    # Tick 1 with batch_size=2 and backfill_max_seconds=0 transitions into
    # targeted mode and persists targeted:<new_sig>.
    engine = _engine(warehouse, adapters=[adapter], batch_size=2)
    try:
        stats0 = engine.run(backfill_max_seconds=0)
        assert stats0[0].backfill_rows == 0
        state0 = warehouse._query_dicts(
            "SELECT backfill_done, adapter_signature, backfill_rows "
            "FROM @timeline_sync_state WHERE adapter = 'gmail_email'"
        )[0]
        assert state0["backfill_done"] == 0
        assert state0["adapter_signature"] == f"targeted:{new_sig}"

        # Batch 1 pages [m-request, m-orphan] (len(page)==2 == limit), joins only
        # 1 source row (m-request), yet MUST NOT mark backfill_done because the
        # inner page was full.
        state = engine._load_state(adapter)
        assert state.targeted_rewalk is True
        assert engine._run_backfill_batch(adapter, state) == 1
        assert state.backfill_done is False
        state1 = warehouse._query_dicts(
            "SELECT backfill_done, adapter_signature, backfill_rows "
            "FROM @timeline_sync_state WHERE adapter = 'gmail_email'"
        )[0]
        assert state1["backfill_done"] == 0
        assert state1["adapter_signature"] == f"targeted:{new_sig}"
        assert state1["backfill_rows"] == 1
    finally:
        engine.close()

    # Tick 2 (fresh engine): resumes targeted:<new_sig>, reaches m-viewed,
    # demotes it to noise, and never touches m-other.
    engine2 = _engine(warehouse, adapters=[adapter], batch_size=2)
    try:
        stats2 = engine2.run()
        assert stats2[0].backfill_done is True
        state2 = warehouse._query_dicts(
            "SELECT backfill_done, adapter_signature, backfill_rows "
            "FROM @timeline_sync_state WHERE adapter = 'gmail_email'"
        )[0]
        assert state2["backfill_done"] == 1
        assert state2["adapter_signature"] == new_sig
        # Only the 2 live signing rows were upserted, never the other mail.
        assert state2["backfill_rows"] == 2
    finally:
        engine2.close()

    tiers = dict(warehouse._query("SELECT event_id, priority::text FROM @timeline_events WHERE adapter = 'gmail_email'"))
    assert tiers == {
        "z@x.test|m-request": "direct",
        "z@x.test|m-orphan": "direct",
        "z@x.test|m-viewed": "noise",
        "z@x.test|m-other": "noise",
    }

    # Upgrading from an unknown signature must still do a full backfill across all 3 source rows.
    warehouse._command(
        "UPDATE @timeline_sync_state SET adapter_signature = 'unknown-old-sig', backfill_rows = 0, backfill_done = 1 "
        "WHERE adapter = 'gmail_email'"
    )
    engine3 = _engine(warehouse, adapters=[adapter])
    try:
        stats3 = engine3.run()
        assert stats3[0].backfill_done is True
        assert stats3[0].backfill_rows == 3
    finally:
        engine3.close()


def test_the_gmail_upgrade_reaches_every_row_its_rules_can_move_and_no_other(warehouse):
    """The candidate page is written apart from the rules, so each rule needs a
    stored row here: one it leaves out would stay wrong for good. Only mail from
    signing services is walked, whatever its tier; the same words from anyone
    else are not even read."""
    messages = [
        {**_VIEWED, "id": "viewed"},
        {**_VIEWED, "id": "viewed-copied", **_COPIED},
        {**_COMMENT, "id": "comment"},
        {**_COMMENT, "id": "comment-copied", **_COPIED},
        {**_EXPIRING, "id": "expiring"},
        {**_SIGNER, "id": "request", "subject": "Please DocuSign: Example agreement", "body": _ASKED},
        {**_VIEWED, "id": "person", "from": "Friend <friend@example.com>", "labels": ["CATEGORY_PERSONAL"]},
        {**_VIEWED, "id": "shop", "from": "Offers <deals@example-shop.test>"},
        {"id": "traffic", "from": "express@example-host.test", "subject": "Server example-1 has exceeded its included traffic",
         "headers": {"X-SES-Outgoing": "1"}},
    ]
    expected = _gmail_tiers(warehouse, messages)
    assert expected == {"viewed": "noise", "viewed-copied": "noise", "comment": "direct", "comment-copied": "cc",
                        "expiring": "cc", "request": "direct", "person": "direct", "shop": "noise", "traffic": "noise"}
    adapter = adapter_by_name("gmail_email")
    # As stored before: each signing row at a tier it can leave, the others at a
    # tier the walk would correct if it read them.
    before = {"viewed": "direct", "viewed-copied": "cc", "comment": "noise", "comment-copied": "noise",
              "expiring": "direct", "request": "direct", "person": "noise", "shop": "direct", "traffic": "direct"}
    for message_id, tier in before.items():
        warehouse._command(
            "UPDATE @timeline_events SET snippet = 'as stored', priority = %s WHERE event_id = %s",
            (tier, f"z@x.test|{message_id}"),
        )
    warehouse._command(
        "UPDATE @timeline_sync_state SET adapter_signature = %s, backfill_rows = 0 WHERE adapter = 'gmail_email'",
        (adapter.targeted_rewalk_from_signatures[0],),
    )
    engine = _engine(warehouse, adapters=[adapter], batch_size=2)
    try:
        engine._connect()
        state = engine._load_state(adapter)
        assert state.targeted_rewalk is True
        while not state.backfill_done:
            engine._run_backfill_batch(adapter, state)
    finally:
        engine.close()
    rows = warehouse._query("SELECT event_id, priority::text, snippet = 'as stored' FROM @timeline_events")
    others = {"person", "shop", "traffic"}
    assert {event_id.removeprefix("z@x.test|") for event_id, _, untouched in rows if untouched} == others
    assert {event_id.removeprefix("z@x.test|"): tier for event_id, tier, _ in rows} == {
        **expected, **{message_id: before[message_id] for message_id in others}}


def test_gmail_targeted_rewalk_is_pinned_to_the_change_it_was_proven_for():
    """The candidate page was proven for one step between two signatures.

    If this fails, the gmail SQL changed again. A database still on the listed
    signature would then skip every row the new change moves and the page leaves
    out. Replay those rows and pin the new signature here, or empty
    `_GMAIL_TARGETED_REWALK_FROM_SIGNATURES` to take the full re-walk.
    """
    adapter = adapter_by_name("gmail_email")
    if adapter.targeted_rewalk_from_signatures:
        assert adapter_definition_signature(adapter) == (
            "9711cb965fe7d0625560cf6defdd4f4b65f578418e377957852d65904d3be196"
        )


def test_targeted_rewalk_config_does_not_alter_adapter_signature():
    from dataclasses import replace

    adapter = adapter_by_name("gmail_email")
    baseline = adapter_definition_signature(adapter)
    mutated = replace(
        adapter,
        targeted_rewalk_from_signatures=(),
        targeted_rewalk_page_sql="",
        targeted_rewalk_sql="",
    )
    assert adapter_definition_signature(mutated) == baseline


def test_an_x_reread_that_only_moves_engagement_counts_does_not_bump_seq(warehouse):
    # Every uploader run re-reads the newest page and rewrites those rows with
    # fresh like/view counts. The counts stay in base_x.posts: were they in the
    # timeline row's content-guarded metadata, every run would bump seq and
    # re-chunk and re-embed the same posts.
    _ensure_all_source_tables(warehouse)

    def post(synced_at, views: int) -> dict:
        return {
            "account": "zachlatta", "post_id": "x1", "author_screen_name": "zachlatta",
            "created_at": _NOW - timedelta(hours=1), "text": "Shipping a new warehouse source",
            "conversation_id": "x1", "url": "https://x.com/zachlatta/status/x1",
            "like_count": views // 10, "view_count": views, "synced_at": synced_at, "exported_at": synced_at,
        }

    def run_and_read_seq() -> int:
        engine = _engine(warehouse, adapters=[adapter_by_name("x_post")])
        try:
            engine.run()
        finally:
            engine.close()
        return warehouse._query("SELECT seq FROM @timeline_events WHERE adapter = 'x_post'")[0][0]

    warehouse.insert_x_posts([post(_NOW, 100)])
    first = run_and_read_seq()
    warehouse.insert_x_posts([post(_NOW + timedelta(minutes=30), 5000)])
    assert run_and_read_seq() == first


def test_agent_harness_provenance_and_short_daily_schedules_are_background(warehouse):
    _ensure_all_source_tables(warehouse)
    rows = [
        ("interactive", 0, "help me understand this code", "{}", _NOW),
        (
            "interactive",
            1,
            "Check the fictional pipeline and report when it finishes",
            '{"isMeta":true}',
            _NOW,
        ),
        (
            "interactive",
            2,
            "a generated summary with arbitrary wording",
            '{"isCompactSummary":true}',
            _NOW,
        ),
        (
            "interactive",
            3,
            "This session is being continued from a previous conversation. Summary follows.",
            "{}",
            _NOW,
        ),
        ("interactive", 4, "continue", "{}", _NOW),
        # Task prose alone does not prove automation, and malformed provider
        # JSON must not halt the whole adapter.
        ("interactive", 5, "please inspect this build", "{broken", _NOW),
        ("interactive", 6, "continue", "", _NOW),
        # Metadata rows in a subagent are sometimes non-sidechain; the session
        # namespace still proves that its first user prompt came from an agent.
        ("agent-fictional", 0, "please inspect the build result", "{}", _NOW),
        (
            "broadcast-a",
            0,
            "Inspect this fictional service and return the exact build status.",
            "{}",
            _NOW,
        ),
        (
            "broadcast-a",
            1,
            "A later instruction does not turn an automated session into a human session.",
            "{}",
            _NOW,
        ),
        (
            "broadcast-b",
            0,
            "Inspect this fictional service and return the exact build status.",
            "{}",
            _NOW,
        ),
        (
            "review-envelope",
            0,
            "This is a LANDING REVIEW: agent 11111111-1111-4111-8111-111111111111 asks for review.",
            "{}",
            _NOW,
        ),
        (
            "workflow-envelope",
            0,
            "A new input. This is run 11111111-1111-4111-8111-111111111111 of the workflow Example.",
            "{}",
            _NOW,
        ),
        (
            "subagent-entrypoint",
            0,
            "Inspect the fictional build output for a parent agent.",
            "{}",
            _NOW,
        ),
        (
            "detached-sdk",
            0,
            "Check a disposable fictional workspace before exiting.",
            "{}",
            _NOW,
        ),
        (
            "unattended-envelope",
            0,
            "Inspect a fictional service. This is an unattended agent session, so you cannot prompt me.",
            "{}",
            _NOW,
        ),
        (
            "late-broadcast-a",
            20,
            "Inspect this later fictional delivery and return the build status.",
            "{}",
            _NOW,
        ),
        (
            "late-broadcast-b",
            0,
            "Inspect this later fictional delivery and return the build status.",
            "{}",
            _NOW,
        ),
        (
            "prefix-a",
            0,
            "A fictional prefix shared by independent prompts is not the whole request: first ending.",
            "{}",
            _NOW,
        ),
        (
            "prefix-b",
            0,
            "A fictional prefix shared by independent prompts is not the whole request: second ending.",
            "{}",
            _NOW,
        ),
    ]
    for day in range(3):
        rows.append(
            (
                f"daily-{day}",
                0,
                "Start the pass",
                "{}",
                _NOW.replace(hour=15, minute=3 if day == 2 else 0, second=day + 1)
                - timedelta(days=day),
            )
        )
    for suffix in ("c", "d"):
        rows += [
            (
                f"broadcast-{suffix}",
                0,
                "Inspect this fictional service and return the exact build status.",
                "{}",
                _NOW,
            ),
            (
                f"late-broadcast-{suffix}",
                0,
                "Inspect this later fictional delivery and return the build status.",
                "{}",
                _NOW,
            ),
        ]
    rows.append(
        (
            "late-broadcast-e",
            0,
            "Inspect this later fictional delivery and return the build status.",
            "{}",
            _NOW,
        )
    )
    for session, seq, text, raw, occurred in rows:
        warehouse._command(
            "INSERT INTO @claude_code_events (source,session_id,event_uuid,seq,occurred_at,"
            "role,text,cwd,raw_json,entrypoint,ingested_at) "
            "VALUES ('claude_code',%s,%s,%s,%s,'user',%s,'/fictional/project',%s,'sdk-cli',%s)",
            (session, f"event-{seq}", seq, occurred, text, raw, _NOW),
        )
    warehouse._command(
        "UPDATE @claude_code_events SET entrypoint='subagent' WHERE session_id='subagent-entrypoint'"
    )
    warehouse._command(
        "UPDATE @claude_code_events SET cwd='/tmp',git_branch='HEAD' WHERE session_id='detached-sdk'"
    )
    engine = _engine(
        warehouse,
        adapters=[
            adapter_by_name("agent_session"),
            adapter_by_name("agent_session_turn"),
        ],
    )
    try:
        engine.run()
    finally:
        engine.close()
    actual = dict(
        warehouse._query("SELECT event_id,priority::text FROM @timeline_events")
    )
    assert actual["claude_code|interactive"] == "self"
    assert actual["claude_code|interactive|0"] == "self"
    assert actual["claude_code|interactive|4"] == "self"
    assert actual["claude_code|interactive|5"] == "self"
    assert actual["claude_code|interactive|6"] == "self"
    for seq in (1, 2, 3):
        assert actual[f"claude_code|interactive|{seq}"] == "background"
    for session in (
        "agent-fictional",
        "daily-0",
        "daily-1",
        "daily-2",
        "broadcast-a",
        "broadcast-b",
        "broadcast-c",
        "broadcast-d",
        "review-envelope",
        "workflow-envelope",
        "subagent-entrypoint",
        "detached-sdk",
        "unattended-envelope",
    ):
        assert actual[f"claude_code|{session}"] == "background"
        assert actual[f"claude_code|{session}|0"] == "background"
    for session in (
        "late-broadcast-a",
        "late-broadcast-b",
        "late-broadcast-c",
        "late-broadcast-d",
        "late-broadcast-e",
    ):
        assert actual[f"claude_code|{session}"] == "background"
        seq = 20 if session == "late-broadcast-a" else 0
        assert actual[f"claude_code|{session}|{seq}"] == "background"
    for session in ("prefix-a", "prefix-b"):
        assert actual[f"claude_code|{session}"] == "self"
        assert actual[f"claude_code|{session}|0"] == "self"
    headlines = dict(
        (event_id, (title, snippet))
        for event_id, title, snippet in warehouse._query(
            "SELECT event_id,title,snippet FROM @timeline_events WHERE adapter='agent_session'"
        )
    )
    for session, seq, text, raw, occurred in rows:
        if seq == min(row[1] for row in rows if row[0] == session):
            assert headlines[f"claude_code|{session}"] == (text[:300], text[:500])
    # Even a later user turn must have an indexed route through the union
    # view. Small fictional tables otherwise prefer sequential scans.
    from personal_data_warehouse.timeline import _agent_broadcast_prompt

    warehouse._command("SET enable_seqscan=off")
    try:
        plan = warehouse._query(
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT u.seq FROM @ai_conversation_events u "
            "WHERE u.source='claude_code' AND u.session_id='late-broadcast-a' AND u.seq=20 "
            f"AND {_agent_broadcast_prompt('u')}"
        )[0][0][0]["Plan"]
    finally:
        warehouse._command("RESET enable_seqscan")

    def indexed_probe(node):
        if (
            node.get("Index Name", "").endswith(
                ("_broadcast_prompt_idx", "_first_prompt_idx")
            )
            and node.get("Actual Loops", 0) > 0
        ):
            return True
        return any(indexed_probe(child) for child in node.get("Plans", []))

    assert indexed_probe(plan)


def test_human_duplicates_and_codex_subagent_copies_keep_the_human_self(warehouse):
    _ensure_all_source_tables(warehouse)
    typed = "Can you help me find why the fictional preview service is unavailable?"
    for session, entrypoint in (("typed-cli", "cli"), ("typed-sdk", "sdk-cli")):
        warehouse._command(
            "INSERT INTO @claude_code_events (source,session_id,event_uuid,seq,occurred_at,"
            "role,text,entrypoint,ingested_at) VALUES ('claude_code',%s,'typed',0,%s,'user',%s,%s,%s)",
            (session, _NOW, typed, entrypoint, _NOW),
        )
    # Four copies must not turn the human original into dispatcher fan-out.
    # Each child has its own first header, followed by the copied human header.
    # Codex's copied request retains its sequence after injected setup, beyond
    # the early rows main's repeated-opener baseline reads.
    for session in ("human-original", "child-a", "child-b", "child-c", "child-d"):
        subagent = session != "human-original"
        header = {
            "payload": {
                "source": {
                    "subagent": {"thread_spawn": {"parent_thread_id": "human-original"}}
                }
            }
        }
        for seq, payload in (
            (0, header if subagent else {"payload": {"source": "vscode"}}),
            (1, {"payload": {"source": "vscode"}}),
        ):
            warehouse._command(
                "INSERT INTO @codex_events (source,session_id,event_uuid,seq,event_type,occurred_at,raw_json,ingested_at) "
                "VALUES ('codex',%s,%s,%s,'session_meta',%s,%s,%s)",
                (session, f"header-{seq}", seq, _NOW, json.dumps(payload), _NOW),
            )
        warehouse._command(
            "INSERT INTO @codex_events (source,session_id,event_uuid,seq,occurred_at,role,text,ingested_at) "
            "VALUES ('codex',%s,'request',8,%s,'user',%s,%s)",
            (session, _NOW, typed, _NOW),
        )
    engine = _engine(
        warehouse,
        adapters=[
            adapter_by_name("agent_session"),
            adapter_by_name("agent_session_turn"),
        ],
    )
    try:
        engine.run()
    finally:
        engine.close()
    actual = dict(
        warehouse._query("SELECT event_id,priority::text FROM @timeline_events")
    )
    for session in ("typed-cli", "typed-sdk"):
        assert actual[f"claude_code|{session}"] == "self"
        assert actual[f"claude_code|{session}|0"] == "self"
    assert actual["codex|human-original"] == "self"
    assert actual["codex|human-original|8"] == "self"
    for session in ("child-a", "child-b", "child-c", "child-d"):
        assert actual[f"codex|{session}"] == "background"
        assert actual[f"codex|{session}|8"] == "background"


def test_main_repeated_opener_and_weekly_schedules_are_background(warehouse):
    _ensure_all_source_tables(warehouse)
    prefix = "Review the fictional file service and its automated weekly health audit. "
    rows = []
    for i, occurred in enumerate(
        (
            datetime(2026, 10, 26, 8, tzinfo=UTC),
            datetime(2026, 11, 2, 9, tzinfo=UTC),
            datetime(2026, 11, 9, 9, tzinfo=UTC),
        )
    ):
        rows.append(
            (
                f"weekly-{i}",
                prefix + f"Version {i} of the instructions.",
                occurred,
                f"/fictional/.paseo/worktrees/project/week-{i}",
                "background",
            )
        )
    for i in range(4):
        rows.append(
            (
                f"scheduled-repeat-{i}",
                "Review the fictional service and report its current health summary. "
                f"Instructions for run {i} differ after the opening prefix.",
                _NOW - timedelta(days=i * 2, hours=i),
                "/fictional/project",
                "background",
            )
        )
    for session, text, occurred, cwd, expected in rows:
        warehouse._command(
            "INSERT INTO @claude_code_events (source,session_id,event_uuid,seq,occurred_at,role,text,cwd,ingested_at) "
            "VALUES ('claude_code',%s,'opener',0,%s,'user',%s,%s,%s)",
            (session, occurred, text, cwd, _NOW),
        )
    engine = _engine(
        warehouse,
        adapters=[
            adapter_by_name("agent_session"),
            adapter_by_name("agent_session_turn"),
        ],
    )
    try:
        engine.run()
    finally:
        engine.close()
    actual = dict(
        warehouse._query("SELECT event_id,priority::text FROM @timeline_events")
    )
    for session, text, occurred, cwd, expected in rows:
        assert actual[f"claude_code|{session}"] == expected
        assert actual[f"claude_code|{session}|0"] == expected


@pytest.mark.parametrize("adapter_name", ["agent_session", "agent_session_turn"])
def test_agent_priority_probes_are_outside_materialized_page(warehouse, adapter_name):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    adapter = adapter_by_name(adapter_name)
    sql = adapter.backfill_sql % dict(
        cursor_ts="'9999-01-01'::timestamptz", cursor_id="'~'", limit=1
    )
    plan = warehouse._query("EXPLAIN (ANALYZE, FORMAT JSON) " + sql)[0][0][0]["Plan"]

    def nodes(node):
        yield node
        for child in node.get("Plans", []):
            yield from nodes(child)

    cte_name = (
        "agent_session_page" if adapter_name == "agent_session" else "agent_turn_page"
    )
    page = next(n for n in nodes(plan) if n.get("Subplan Name") == "CTE " + cte_name)
    assert page["Node Type"] == "Limit" and page["Actual Rows"] == 1
    # No first-prompt/harness/repetition subquery can execute while selecting
    # candidates: their plans belong to the consumer of the materialized page.
    assert not any(n.get("Parent Relationship") == "SubPlan" for n in nodes(page))


def test_quality_regressions_for_recent_self_timeline_samples(warehouse):
    _ensure_all_source_tables(warehouse)
    now = datetime.now(tz=UTC)

    # Slack DMs should identify the other participant; attachment-only
    # message shells and inaccessible file stubs should not surface as self
    # activity, and stale file stubs should use the Slack message timestamp
    # rather than the sync timestamp.
    warehouse._command("""
        INSERT INTO @slack_users (account, team_id, user_id, display_name)
        VALUES ('z', 'T1', 'UME', 'self'),
               ('z', 'T1', 'U1', 'Teammate One'),
               ('z', 'T1', 'U2', 'Teammate Two')
        """)
    warehouse._command("""
        INSERT INTO @slack_account_identities (account, team_id, user_id)
        VALUES ('z', 'T1', 'UME')
        """)
    warehouse._command("""
        INSERT INTO @slack_conversations (account, team_id, conversation_id, name, is_im)
        VALUES ('z', 'T1', 'D1', '', 1),
               ('z', 'T1', 'D2', 'U2', 1)
        """)
    warehouse._command("""
        INSERT INTO @slack_conversation_members (account, team_id, conversation_id, user_id)
        VALUES ('z', 'T1', 'D1', 'UME'),
               ('z', 'T1', 'D1', 'U1')
        """)
    stale_message_ts = f"{(now - timedelta(hours=1)).timestamp():.6f}"
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, text, raw_json, synced_at)
        VALUES ('z', 'T1', 'D1', 'dm-1', %s, 'UME', 'hello there', '{}', %s),
               ('z', 'T1', 'D1', 'dm-file-shell', %s, 'UME', '',
                '{"files":[{"id":"FREAL"}]}', %s),
               ('z', 'T1', 'D2', 'dm-name-fallback', %s, 'UME', 'named fallback', '{}', %s)
        """,
        (now, now, now, now, now, now),
    )
    warehouse._command(
        """
        INSERT INTO @slack_files (account, team_id, file_id, conversation_id, message_ts,
                                 user_id, created_at, name, title, filetype, size, raw_json, synced_at)
        VALUES ('z', 'T1', 'FSTUB', 'D1', %s, 'UME', '1970-01-01', '', '',
                'jpg', 0, '{"file_access":"file_not_found"}', %s)
        """,
        (stale_message_ts, now),
    )

    # WhatsApp 1:1 chats should use contact names for context, and voice rows
    # with stored media should have a readable placeholder instead of a blank
    # snippet.
    warehouse._command(
        """
        INSERT INTO @whatsapp_contacts (account, jid, push_name)
        VALUES ('z@x.test', 'friend@lid', 'Saved Contact')
        """
    )
    warehouse._command(
        """
        INSERT INTO @whatsapp_messages (account, chat_id, message_id, sender_jid, body_text,
                                       message_kind, media_type, message_at, is_from_me, ingested_at)
        VALUES ('z@x.test', 'friend@lid', 'voice-1', '', '', 'voice', 'voice', %s, 1, %s)
        """,
        (now, now),
    )

    # Gmail should decode common HTML entities in timeline display fields.
    warehouse._command(
        """
        INSERT INTO @gmail_messages (account, message_id, internal_date, subject, from_address,
                                    snippet, synced_at)
        VALUES ('z@x.test', 'html-1', %s, 'Re: &lt;Plan&gt;', 'Zach <z@x.test>',
                'I&#39;m ready &amp; excited &lt;3', %s)
        """,
        (now, now),
    )

    # iMessage attachment-only rows should show attachment labels instead of
    # the object-replacement placeholder character.
    warehouse._command(
        """
        INSERT INTO @apple_message_chat_messages (account, chat_id, message_id, message_date, ingested_at)
        VALUES ('z@x.test', 'chat-attach', 'im-attach', %s, %s)
        """,
        (now, now),
    )
    warehouse._command(
        """
        INSERT INTO @apple_messages (account, message_id, body_text, message_at,
                                    is_from_me, cache_has_attachments, ingested_at)
        VALUES ('z@x.test', 'im-attach', '￼', %s, 1, 1, %s)
        """,
        (now, now),
    )
    warehouse._command(
        """
        INSERT INTO @apple_message_attachments (account, attachment_id, message_id, filename,
                                               mime_type, is_missing, ingested_at)
        VALUES ('z@x.test', 'att-1', 'im-attach', '~/Library/Messages/Attachments/x/photo.jpg',
                'image/jpeg', 0, %s)
        """,
        (now,),
    )

    # Cancelled/deleted calendar events are noise. A meeting Zach set up is his
    # own action whether or not it has started yet: the tier describes who
    # organized it, and a past-window review bounds on occurred_at, so a future
    # event cannot leak into one. Classifying not-yet-started events 'cc' froze
    # them there forever (no refresh window), which is why prod held 0 'self'
    # and 0 'direct' calendar rows in the future.
    warehouse._command(
        """
        INSERT INTO @calendar_events (account, calendar_id, event_id, summary, organizer_email,
                                     start_at, status, is_deleted, updated_at, synced_at)
        VALUES ('z@x.test', 'primary', 'cancelled', 'Cancelled haircut', 'z@x.test',
                %s, 'cancelled', 1, %s, %s),
               ('z@x.test', 'primary', 'future', 'Future office', 'z@x.test',
                %s, 'confirmed', 0, %s, %s)
        """,
        (now - timedelta(hours=1), now, now, now + timedelta(days=1), now, now),
    )

    # OpenClaw subagent/cron monitor sessions are background machinery even
    # when they contain a user row.
    warehouse._command(
        """
        INSERT INTO @openclaw_events (source, session_id, event_uuid, seq, occurred_at,
                                          role, text, device, ingested_at)
        VALUES ('openclaw', 'subagent-cron', 'u0', 0, %s, 'user',
                '[Subagent Context] You are running as a subagent.\n\n[Subagent Task]\nCron monitor subtask.',
                'openclaw', %s)
        """,
        (now, now),
    )

    adapters = [
        adapter_by_name(name)
        for name in (
            "slack_message",
            "slack_file",
            "whatsapp_message",
            "gmail_email",
            "apple_message",
            "calendar_event",
            "agent_session",
        )
    ]
    engine = _engine(warehouse, adapters=adapters)
    try:
        engine.run()
    finally:
        engine.close()

    by_event_id = {
        row["event_id"]: row
        for row in warehouse._query_dicts("SELECT * FROM @timeline_events")
    }

    assert by_event_id["z|T1|D1|dm-1"]["context"] == "DM with Teammate One"
    assert by_event_id["z|T1|D2|dm-name-fallback"]["context"] == "DM with Teammate Two"
    assert by_event_id["z|T1|D1|dm-file-shell"]["priority"] == "background"
    stale_file = by_event_id[f"z|T1|FSTUB|D1|{stale_message_ts}"]
    assert stale_file["priority"] == "background"
    assert stale_file["occurred_at"] < now - timedelta(minutes=30)

    whatsapp = by_event_id["z@x.test|friend@lid|voice-1"]
    assert whatsapp["context"] == "Saved Contact"
    assert whatsapp["snippet"] == "[voice message]"

    gmail = by_event_id["z@x.test|html-1"]
    assert gmail["title"] == "Re: <Plan>"
    assert gmail["snippet"] == "I'm ready & excited <3"

    imessage = by_event_id["z@x.test|im-attach"]
    assert imessage["snippet"] == "[attachment: photo.jpg]"

    assert by_event_id["z@x.test|primary|cancelled"]["priority"] == "noise"
    assert by_event_id["z@x.test|primary|future"]["priority"] == "self"
    assert by_event_id["openclaw|subagent-cron"]["priority"] == "background"


def test_calendar_collapses_duplicate_source_rows_to_the_newest(warehouse):
    """Prod's calendar heap holds rows its own primary key says cannot exist.

    Measured 2026-08-23: base_google_calendar.events has 17,141 rows but only
    16,996 distinct (account, calendar_id, event_id) byte-triples, despite a
    valid unique index on exactly those columns. Repairing the source table is
    a REINDEX, not an adapter change — and no event_id derivation can help,
    since concatenating or hashing three byte-identical columns yields the same
    16,996 keys. What the adapter owes is a deterministic choice: 30 of the 145
    duplicate pairs disagree on content, so with no tiebreak the timeline row
    for them flips with batch order and the content guard bumps seq — and
    re-chunks and re-embeds the event — on every sync. It keeps the newest
    copy.

    The constraint has to be dropped to reproduce this, which is only safe
    because the fixture runs in a throwaway schema.
    """
    _ensure_all_source_tables(warehouse)
    table_ref = warehouse.sql_relation("calendar_events")
    constraint = warehouse._query(
        "SELECT conname FROM pg_constraint WHERE conrelid = %s::regclass AND contype = 'p'",
        (table_ref,),
    )[0][0]
    warehouse._command(f'ALTER TABLE @calendar_events DROP CONSTRAINT "{constraint}"')
    warehouse._command(
        """
        INSERT INTO @calendar_events (account, calendar_id, event_id, summary, organizer_email,
                                     start_at, updated_at, synced_at, sync_version)
        VALUES ('z@x.test', 'primary', 'dup', 'Stale copy', 'z@x.test', %s, %s, %s, 1),
               ('z@x.test', 'primary', 'dup', 'Current copy', 'z@x.test', %s, %s, %s, 2)
        """,
        (_NOW, _NOW, _NOW, _NOW, _NOW, _NOW),
    )

    engine = _engine(warehouse, adapters=[adapter_by_name("calendar_event")])
    try:
        engine.run()
    finally:
        engine.close()

    rows = warehouse._query_dicts(
        "SELECT title FROM @timeline_events WHERE event_id = 'z@x.test|primary|dup'"
    )
    assert [row["title"] for row in rows] == ["Current copy"]


def test_voice_memo_timeline_refreshes_when_enrichment_arrives_later(warehouse):
    _ensure_all_source_tables(warehouse)
    adapter = adapter_by_name("voice_memo")
    warehouse._command(
        """
        INSERT INTO @apple_voice_memos_files (account, recording_id, title, filename,
                                             recorded_at, ingested_at)
        VALUES ('z@x.test', 'rec-late', '20260709 raw title', 'raw.m4a', %s, %s)
        """,
        (_NOW, _NOW),
    )

    engine = _engine(warehouse, adapters=[adapter])
    try:
        engine.run()
    finally:
        engine.close()
    before = warehouse._query_dicts(
        "SELECT title, snippet FROM @timeline_events "
        "WHERE event_id = 'apple_voice_memos|z@x.test|rec-late'"
    )[0]
    assert before["title"] == "20260709 raw title"
    assert before["snippet"] == ""

    warehouse._command(
        """
        INSERT INTO @apple_voice_memos_enrichments (source, account, recording_id, provider, model,
                                                   prompt_version, status, title, summary, created_at)
        VALUES ('apple_voice_memos', 'z@x.test', 'rec-late', 'p', 'm', 'v1', 'completed',
                'Readable memo title', 'Readable memo summary', %s)
        """,
        (_NOW + timedelta(minutes=5),),
    )

    engine = _engine(warehouse, adapters=[adapter])
    try:
        stats = engine.run()
    finally:
        engine.close()
    assert stats[0].incremental_rows == 1
    after = warehouse._query_dicts(
        "SELECT title, snippet FROM @timeline_events "
        "WHERE event_id = 'apple_voice_memos|z@x.test|rec-late'"
    )[0]
    assert after["title"] == "Readable memo title"
    assert after["snippet"] == "Readable memo summary"


def test_refresh_window_converges_late_signals(warehouse):
    """A chat message classified before Zach replied is upgraded once the
    refresh window re-walks it (his reply promotes the surrounding window)."""
    _ensure_all_source_tables(warehouse)
    now = datetime.now(tz=UTC)
    warehouse._command(
        "INSERT INTO @slack_account_identities (account, team_id, user_id) VALUES ('z', 'T1', 'UME')"
    )
    warehouse._command(
        """
        INSERT INTO @slack_conversations (account, team_id, conversation_id, name, is_member, num_members)
        VALUES ('z', 'T1', 'C9', 'work', 1, 30)
        """
    )
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, text, synced_at)
        VALUES ('z', 'T1', 'C9', '9000.1', %s, 'U1', 'question for the room', %s)
        """,
        (now - timedelta(hours=2), now - timedelta(hours=2)),
    )
    adapter = adapter_by_name("slack_message")
    engine = _engine(warehouse, adapters=[adapter])
    try:
        engine.run()
    finally:
        engine.close()
    row = warehouse._query(
        "SELECT priority FROM @timeline_events WHERE event_id = 'z|T1|C9|9000.1'"
    )
    assert row[0][0] == "noise", "no engagement yet: public community chatter is the firehose"

    # Zach replies twice; the original message predates the watermark so only
    # the refresh re-walk can reclassify it.
    warehouse._command(
        """
        INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                    message_datetime, user_id, text, synced_at)
        VALUES ('z', 'T1', 'C9', '9000.2', %s, 'UME', 'on it', %s),
               ('z', 'T1', 'C9', '9000.3', %s, 'UME', 'fixed', %s)
        """,
        (now - timedelta(hours=1), now, now - timedelta(minutes=30), now),
    )
    engine = _engine(warehouse, adapters=[adapter])
    try:
        stats = engine.run()
    finally:
        engine.close()
    assert stats[0].refreshed_rows > 0
    row = warehouse._query(
        "SELECT priority FROM @timeline_events WHERE event_id = 'z|T1|C9|9000.1'"
    )
    assert row[0][0] == "direct", "his replies retroactively promote the conversation window"


def test_every_incremental_adapter_runs_before_any_refresh(warehouse):
    """An early adapter's history refresh cannot starve later live tails.

    Gmail's 72-hour refresh consumed most of a production timeline tick while
    Slack sat five days behind it in registry order. Incremental delivery is
    the first phase for the whole registry; refresh is a second phase.
    """

    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    adapters = [adapter_by_name("gmail_email"), adapter_by_name("slack_message")]
    engine = _engine(warehouse, adapters=adapters)
    try:
        engine.run()
        calls: list[str] = []

        def incremental(adapter, state, deadline):
            calls.append(f"incremental:{adapter.name}")
            return 0

        def refresh(adapter, deadline):
            calls.append(f"refresh:{adapter.name}")
            return 0

        engine._run_incremental = incremental  # type: ignore[method-assign]
        engine._run_refresh = refresh  # type: ignore[method-assign]
        engine._run_coverage_reconcile = lambda adapter, state, deadline: 0  # type: ignore[method-assign]
        engine.run()
    finally:
        engine.close()

    assert calls == [
        "incremental:gmail_email",
        "incremental:slack_message",
        "refresh:gmail_email",
        "refresh:slack_message",
    ]


def test_coverage_reconcile_picks_the_stalest_adapter_not_the_first(warehouse):
    """The sweep must rotate by state, never by position in the adapter list.

    Its cost is the ingest window, not the gap count -- 24s for slack_message
    whether it repairs 62,891 rows or none -- so within one run's deadline only
    some adapters get swept. Walking the fixed adapter order would hand the
    budget to the same few every time and the tail would never reconcile, which
    is exactly how Slack's coverage rotation forfeited a stage's turn on every
    lock-skipped run and hid a three-month discovery outage. Order by
    last_reconcile_at so the one that has waited longest goes first.
    """

    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse)
    try:
        engine.run()
        # Level the field first: an adapter whose backfill did not finish in
        # run 1 never reconciled, so it still sits at the epoch and would be
        # the stalest for reasons that have nothing to do with rotation.
        warehouse._command("UPDATE @timeline_sync_state SET last_reconcile_at = now()")
        stalest = engine._adapters[-1].name
        warehouse._command(
            "UPDATE @timeline_sync_state SET last_reconcile_at = %s WHERE adapter = %s",
            (datetime(1971, 1, 1, tzinfo=UTC), stalest),
        )
        swept: list[str] = []
        original = engine._run_coverage_reconcile

        def record(adapter, state, deadline):
            swept.append(adapter.name)
            return original(adapter, state, deadline)

        engine._run_coverage_reconcile = record  # type: ignore[method-assign]
        engine.run()
    finally:
        engine.close()

    assert swept, "no adapter was reconciled at all"
    assert swept[0] == stalest, (
        f"reconcile swept {swept[0]!r} first but {stalest!r} had waited longest; "
        "the rotation is positional, so the tail of the registry can starve"
    )


def test_coverage_reconcile_timestamp_persists_and_enforces_its_cadence(warehouse):
    """A completed sweep must not run again on the next five-minute tick.

    ``last_reconcile_at`` used to appear only in the conflict UPDATE, not the
    INSERT column list.  PostgreSQL therefore supplied its epoch default as
    ``EXCLUDED.last_reconcile_at`` and every state heartbeat reset the field to
    1970.  Slack's 48-hour coverage scans then ran every five minutes instead
    of hourly and evicted the search working set on every pass.
    """

    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    adapter = adapter_by_name("slack_message")
    engine = _engine(warehouse, adapters=[adapter])
    try:
        first_stats = engine.run()
        first = warehouse._query(
            "SELECT last_reconcile_at FROM @timeline_sync_state WHERE adapter = %s",
            (adapter.name,),
        )[0][0]
        second_stats = engine.run()
        second = warehouse._query(
            "SELECT last_reconcile_at FROM @timeline_sync_state WHERE adapter = %s",
            (adapter.name,),
        )[0][0]
    finally:
        engine.close()

    assert first > datetime(2000, 1, 1, tzinfo=UTC)
    assert second == first, "the cadence gate did not skip the immediate second sweep"
    assert first_stats[0].reconcile_ran is True
    assert second_stats[0].reconcile_ran is False


def test_no_adapter_declares_a_placeholder_priority_expression():
    """`priority_expression` must name a rule, not gesture at one.

    C2 requires every adapter to declare its classification deliberately, and
    the registration test only checks the field is non-empty. `agent_session`
    therefore shipped the literal string "CASE ... 'self' ... 'background' ...
    END" -- it mentions two real tiers, so a keyword check passes, while telling
    a reader nothing about when either applies. Ellipses are the tell.
    """

    from personal_data_warehouse.timeline import TIMELINE_ADAPTERS

    for adapter in TIMELINE_ADAPTERS:
        assert "..." not in adapter.priority_expression, (
            f"{adapter.name}: priority_expression is a placeholder, not a rule: "
            f"{adapter.priority_expression!r}"
        )


def test_every_adapter_run_stamps_a_heartbeat(warehouse):
    """A pass that legitimately had nothing to do must still say it ran.

    `_save_state` was reached only when rows were written, so `last_run_at` --
    and the `run_age_seconds` built on it in marts_ops.timeline_adapter_health --
    actually meant "last WROTE". A converged adapter and a stopped one were
    indistinguishable.
    """

    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse)
    try:
        engine.run()
        warehouse._command("UPDATE @timeline_sync_state SET last_run_at = %s", (_EPOCH_TS,))
        # A second pass has no new rows for any adapter.
        engine.run()
    finally:
        engine.close()

    stale = warehouse._query_dicts(
        "SELECT adapter FROM @timeline_sync_state WHERE last_run_at = %s",
        (_EPOCH_TS,),
    )
    assert not stale, f"adapters ran but never stamped last_run_at: {[r['adapter'] for r in stale]}"


def test_coverage_reconcile_is_not_part_of_the_adapter_signature():
    """Adding the gap repair must not re-walk 48M rows to install itself.

    `adapter_signature` resets an adapter's backfill when it changes, and Slack
    alone owns 46.8M timeline rows -- a past re-walk grew `timeline.events` to
    93 GB. `reconcile_sql` changes no row's normalized content, so it must stay
    out of the signature payload, and so must the two tuning knobs beside it.
    """

    from dataclasses import replace

    from personal_data_warehouse.timeline import (
        TIMELINE_ADAPTERS,
        adapter_definition_signature,
    )

    for adapter in TIMELINE_ADAPTERS:
        baseline = adapter_definition_signature(adapter)
        mutated = replace(
            adapter,
            reconcile_sql="SELECT 'obviously different'",
            reconcile_hours=adapter.reconcile_hours + 24,
            incremental_lag_hours=adapter.incremental_lag_hours + 1,
        )
        assert adapter_definition_signature(mutated) == baseline, (
            f"{adapter.name}: reconcile/incremental tuning leaked into adapter_signature, "
            "which would reset every production backfill"
        )


def test_coverage_reconcile_repairs_a_gap_whatever_caused_it(warehouse):
    """Delete a synced row behind the engine's back; the next pass restores it.

    The reconcile pass exists so C1 does not depend on every other pass being
    correct. It asks the source which of its rows the timeline is missing, so
    it repairs a gap regardless of cause -- a lost watermark race, a crashed
    pass, a hand-run DELETE. Nothing else in the engine asks that question:
    `_run_refresh` re-walks a window to reconverge CONTENT and never notices an
    absent row.
    """

    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse)
    try:
        engine.run()
        before = warehouse._query_dicts(
            "SELECT count(*) AS n FROM @timeline_events WHERE adapter = 'slack_message'"
        )[0]["n"]
        assert before > 0
        warehouse._command(
            "DELETE FROM @timeline_events WHERE adapter = 'slack_message'"
        )
        # Drive the reconcile pass directly. Through a full run() the
        # incremental lag window would restore these rows first, which proves
        # the belt works but says nothing about the braces.
        slack = next(a for a in engine._adapters if a.name == "slack_message")
        slack_state = engine._load_state(slack)
        # The cadence gate would otherwise skip this sweep: the run above just
        # stamped last_reconcile_at.
        slack_state.last_reconcile_at = datetime(1970, 1, 1, tzinfo=UTC)
        repaired = engine._run_coverage_reconcile(slack, slack_state, None)
    finally:
        engine.close()

    after = warehouse._query_dicts(
        "SELECT count(*) AS n FROM @timeline_events WHERE adapter = 'slack_message'"
    )[0]["n"]
    assert after == before, "reconcile did not restore rows missing from the timeline"
    assert repaired == before


@pytest.mark.parametrize("event_skew_days", [-365, 1, 0], ids=["backdated", "future", "fresh"])
def test_coverage_reconcile_pages_by_ingest_time(warehouse, monkeypatch, event_skew_days):
    """The ingest keyset must cross pages even when event order disagrees."""
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse, batch_size=2)
    try:
        engine.run()
        before = warehouse._query_dicts(
            "SELECT adapter, event_id, seq FROM @timeline_events ORDER BY adapter, event_id"
        )
        slack = adapter_by_name("slack_message")
        state = engine._load_state(slack)
        state.last_reconcile_at = datetime(1970, 1, 1, tzinfo=UTC)
        now = datetime.now(tz=UTC)
        # Three equal ingest stamps straddle a page boundary. Event order is
        # deliberately different, including for the fresh (zero-day skew) case.
        stamps = {}
        for n, minutes in enumerate([3, 1, 2, 1, 1]):
            event_id = f"z|T1|C1|reconcile-{n}"
            ingest = now - timedelta(minutes=minutes)
            stamps[event_id] = ingest
            warehouse._command(
                """
                INSERT INTO @slack_messages (
                    account, team_id, conversation_id, message_ts,
                    message_datetime, user_id, text, synced_at
                ) VALUES ('z', 'T1', 'C1', %s, %s, 'U1', 'reconcile fixture', %s)
                """,
                (f"reconcile-{n}", now + timedelta(days=event_skew_days, minutes=-n), ingest),
            )
        warehouse._command(
            """
            INSERT INTO @slack_messages (
                account, team_id, conversation_id, message_ts,
                message_datetime, user_id, text, synced_at
            ) VALUES ('z', 'T1', 'C1', 'outside-window', %s, 'U1', 'outside window', %s)
            """,
            (now, now - timedelta(hours=slack.reconcile_hours + 1)),
        )
        expected = sorted(stamps, key=lambda event_id: (stamps[event_id], event_id), reverse=True)
        pages = []
        fetch = engine._fetch

        def record_fetch(sql, params):
            assert len(pages) < 4, "reconciliation did not terminate"
            rows = fetch(sql, params)
            pages.append((params.copy(), [row[0] for row in rows]))
            return rows

        monkeypatch.setattr(engine, "_fetch", record_fetch)
        # Do not run incremental/backfill: either could mask the missing rows.
        # This is a new pass after the fixture writes: discard the previous
        # run's source observation just as run() does at its entry point.
        engine._source_highwaters.clear()
        repaired = engine._run_coverage_reconcile(slack, state, None)
        after = warehouse._query_dicts(
            "SELECT adapter, event_id, seq FROM @timeline_events ORDER BY adapter, event_id"
        )
        assert repaired == len(expected)
        assert [event_id for _, ids in pages for event_id in ids] == expected
        assert len(pages) == 3
        for page, previous_last in zip(pages[1:], [expected[1], expected[3]], strict=True):
            assert (page[0]["cursor_ts"], page[0]["cursor_id"]) == (
                stamps[previous_last], previous_last
            )
        assert [row for row in after if row["event_id"] not in stamps] == before
        assert [(row["adapter"], row["event_id"]) for row in after if row["event_id"] in stamps] == [
            ("slack_message", event_id) for event_id in sorted(expected)
        ]
    finally:
        engine.close()


def test_incremental_recovers_a_row_written_within_the_replay_window(warehouse):
    """A late commit just behind the stored watermark must still land.

    This is the loss class C1 was quietly failing, measured in production on
    2026-08-26: `base_slack.messages` held 26,217 rows in a settled one-day
    window (8->7 days ago) against 25,419 on the timeline -- 798 missing, 3.0%,
    across only 12 conversations. Every missing row carried a `synced_at`
    between 08-25 04:37 and 08-26 06:07 while `ops.timeline_sync_state` had
    `slack_message.watermark_ingest_ts = 2026-08-26 12:23:14`, i.e. hours to a
    day AHEAD of them.

    The engine walks `(ingest_ts, event_id)` strictly ascending, so a row that
    commits after the pass has read -- but carries an ingest stamp from before
    the watermark moved -- needs the bounded 15-minute replay window. Older
    gaps are closed by the separately tested hourly coverage reconcile; making
    this test depend on that sweep running twice in one minute contradicted its
    persisted cadence and hid the old last_reconcile_at reset bug.
    """

    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse)
    try:
        engine.run()

        # The watermark now sits at _NOW. Write a row stamped BEHIND it, exactly
        # as a late-committing Slack backfill of a newly discovered channel does.
        behind = _NOW - timedelta(minutes=5)
        warehouse._command(
            """
            INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                        message_datetime, user_id, text, synced_at)
            VALUES ('z', 'T1', 'C1', '3000.1', %s, 'U1', 'written behind the watermark', %s)
            """,
            (behind, behind),
        )
        engine.run()
    finally:
        engine.close()

    landed = warehouse._query_dicts(
        "SELECT event_id, snippet FROM @timeline_events "
        "WHERE adapter = 'slack_message' AND event_id = 'z|T1|C1|3000.1'"
    )
    assert landed, (
        "a source row stamped behind the watermark never reached the timeline; "
        "this is the permanent-loss class that cost 3.0% of a settled Slack window"
    )
    assert landed[0]["snippet"] == "written behind the watermark"


def test_slack_incremental_drains_forward_before_replaying_a_dense_lag_window(warehouse):
    """Sweep-restamped Slack rows must not strand genuinely new work.

    Slack's public-channel sweep can stamp more than eight full incremental
    pages inside the 15-minute replay window.  If the engine always begins at
    the lagged cursor, its stale-batch safety cap stops the pass before it ever
    reaches the stored high-water mark; every later pass repeats the same
    stale pages.  Production accumulated about four million rows beyond the
    watermark this way while the adapter reported zero incremental progress.
    """

    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse, batch_size=2)
    try:
        engine.run()
        slack = adapter_by_name("slack_message")
        state = engine._load_state(slack)
        original_watermark = (state.watermark_ts, state.watermark_id)

        stale = _NOW - timedelta(minutes=10)
        warehouse._command(
            """
            INSERT INTO @slack_messages (
                account, team_id, conversation_id, message_ts,
                message_datetime, user_id, text, synced_at
            )
            SELECT 'z', 'T1', 'C1', 'stale-' || n::text,
                   %s, 'U1', 'sweep-restamped row ' || n::text, %s
            FROM generate_series(1, 20) AS n
            """,
            (stale, stale),
        )
        ahead = _NOW + timedelta(minutes=10)
        warehouse._command(
            """
            INSERT INTO @slack_messages (
                account, team_id, conversation_id, message_ts,
                message_datetime, user_id, text, synced_at
            )
            VALUES ('z', 'T1', 'C1', 'forward-1', %s, 'U1',
                    'genuinely new row', %s)
            """,
            (ahead, ahead),
        )

        advanced = engine._run_incremental(slack, state, None)
    finally:
        engine.close()

    assert advanced == 1
    assert (state.watermark_ts, state.watermark_id) > original_watermark
    assert warehouse._query_dicts(
        "SELECT 1 FROM @timeline_events "
        "WHERE adapter = 'slack_message' AND event_id = 'z|T1|C1|forward-1'"
    ), "dense stale replay pages stranded a row beyond the stored watermark"


def test_incremental_picks_up_new_and_changed_rows(warehouse):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse)
    try:
        engine.run()

        later = _NOW + timedelta(minutes=10)
        # A brand-new message and an edit to an existing one, both with a
        # fresher ingestion timestamp than the stored watermark.
        warehouse._command(
            """
            INSERT INTO @slack_messages (account, team_id, conversation_id, message_ts,
                                        message_datetime, user_id, text, synced_at)
            VALUES ('z', 'T1', 'C1', '2000.1', %s, 'U1', 'newer message', %s)
            """,
            (later, later),
        )
        warehouse._command(
            "UPDATE @slack_messages SET text = 'slack says hi (edited)', synced_at = %s "
            "WHERE message_ts = '1000.1'",
            (later,),
        )
        old_seqs = {
            row["event_id"]: row["seq"]
            for row in warehouse._query_dicts("SELECT event_id, seq FROM @timeline_events")
        }
        stats = engine.run()
    finally:
        engine.close()

    by_adapter = {s.adapter: s for s in stats}
    assert by_adapter["slack_message"].incremental_rows == 2
    rows = warehouse._query_dicts(
        "SELECT event_id, snippet, seq FROM @timeline_events WHERE adapter = 'slack_message'"
    )
    by_id = {row["event_id"]: row for row in rows}
    assert len(by_id) == 2
    edited = by_id["z|T1|C1|1000.1"]
    assert edited["snippet"] == "slack says hi (edited)"
    assert edited["seq"] > old_seqs["z|T1|C1|1000.1"], "content change must bump seq"
    # Untouched rows keep their seq.
    gmail_id = "z@x.test|m1"
    gmail_seq = warehouse._query(
        "SELECT seq FROM @timeline_events WHERE event_id = %s", (gmail_id,)
    )[0][0]
    assert gmail_seq == old_seqs[gmail_id]


def test_apple_message_incremental_picks_up_late_attachment_enrichment(warehouse):
    # The candidate-join incremental must re-emit a message when only its
    # attachment's enrichment changed (message row untouched) — the case that
    # forced the old unindexable GREATEST-over-LATERAL watermark predicate.
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse)
    try:
        engine.run()

        later = _NOW + timedelta(minutes=10)
        warehouse._command(
            """
            INSERT INTO @apple_message_attachments (account, attachment_id, message_id,
                                                   filename, content_sha256, ingested_at)
            VALUES ('z@x.test', 'att1', 'am1', 'marina.heic', 'sha-att1', %s)
            """,
            (later,),
        )
        warehouse._command(
            """
            INSERT INTO @file_attachment_enrichments (content_sha256, ai_provider, ai_model,
                                                     ai_prompt_version, text, updated_at)
            VALUES ('sha-att1', 'p', 'm', 'v1', 'a photo of the marina at sunset', %s)
            """,
            (later,),
        )
        engine.run()
    finally:
        engine.close()

    rows = warehouse._query(
        "SELECT search_text FROM @timeline_events WHERE event_id = 'z@x.test|am1'"
    )
    assert rows and "marina at sunset" in rows[0][0]


def test_backfill_pages_newest_first(warehouse):
    _ensure_all_source_tables(warehouse)
    for i in range(7):
        warehouse._command(
            """
            INSERT INTO @gmail_messages (account, message_id, internal_date, subject, synced_at)
            VALUES ('z@x.test', %s, %s, %s, %s)
            """,
            (f"m{i}", _NOW - timedelta(hours=i), f"mail {i}", _NOW),
        )
    engine = _engine(warehouse, adapters=[adapter_by_name("gmail_email")], batch_size=3)
    try:
        # A tiny budget still lands the newest batch first.
        engine.run(max_seconds=0.000001)
        titles = [
            row[0]
            for row in warehouse._query("SELECT title FROM @timeline_events ORDER BY occurred_at DESC")
        ]
        assert titles == ["mail 0", "mail 1", "mail 2"]
        state = warehouse._query_dicts("SELECT * FROM @timeline_sync_state")[0]
        assert state["backfill_done"] == 0
        # Finish the job with no budget cap.
        engine.run()
    finally:
        engine.close()
    count = warehouse._query("SELECT count(*) FROM @timeline_events")[0][0]
    assert count == 7
    state = warehouse._query_dicts("SELECT * FROM @timeline_sync_state")[0]
    assert state["backfill_done"] == 1
    assert state["backfill_rows"] == 7


def test_backfill_budget_throttles_the_rewalk_but_never_incremental_sync(warehouse):
    """`backfill_max_seconds` bounds only the history re-walk.

    A changed adapter re-walks every row it owns (slack alone is 46.8M), and
    the run budget let that spend 240 of every 300 seconds writing WAL faster
    than the archiver could ship it. The throttle is a separate, smaller
    budget for the backfill loop; incremental sync -- the part that keeps the
    timeline current -- is never throttled by it.
    """
    _ensure_all_source_tables(warehouse)
    # Ingested well before the incremental lag window, so only the backfill
    # re-walk can deliver these seven.
    for i in range(7):
        warehouse._command(
            """
            INSERT INTO @gmail_messages (account, message_id, internal_date, subject, synced_at)
            VALUES ('z@x.test', %s, %s, %s, %s)
            """,
            (f"m{i}", _NOW - timedelta(hours=i), f"mail {i}", _NOW - timedelta(days=10 + i)),
        )
    engine = _engine(warehouse, adapters=[adapter_by_name("gmail_email")], batch_size=3)
    try:
        engine.run(backfill_max_seconds=0.000001)
        landed = warehouse._query("SELECT count(*) FROM @timeline_events")[0][0]
        assert landed < 7

        # A zero backfill budget: the re-walk does not advance at all...
        warehouse._command(
            """
            INSERT INTO @gmail_messages (account, message_id, internal_date, subject, synced_at)
            VALUES ('z@x.test', 'm-new', %s, 'mail new', %s)
            """,
            (_NOW + timedelta(hours=1), _NOW + timedelta(hours=1)),
        )
        stats = engine.run(backfill_max_seconds=0)
        # ...but the new message still lands through incremental sync.
        assert stats[0].backfill_rows == 0
        assert stats[0].incremental_rows == 1
        assert warehouse._query("SELECT count(*) FROM @timeline_events")[0][0] == landed + 1
        state = warehouse._query_dicts("SELECT * FROM @timeline_sync_state")[0]
        assert state["backfill_done"] == 0

        engine.run()
    finally:
        engine.close()
    assert warehouse._query("SELECT count(*) FROM @timeline_events")[0][0] == 8


def test_engine_pumps_into_a_separate_destination_schema(warehouse):
    """The dev mode: source stays untouched, timeline lands elsewhere."""
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    dest_schema = make_test_schema("dest")
    engine = _engine(warehouse, dest_schema=dest_schema)
    try:
        engine.run()
        with engine._dest_conn.cursor() as cursor:
            cursor.execute(engine._dest_sql("SELECT count(*) FROM @timeline_events"))
            count = cursor.fetchone()[0]
        assert count == sum(EXPECTED_SEEDED_EVENTS.values())
        # Nothing was written into the source schema.
        assert not warehouse._query(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = 'events' LIMIT 1",
            (warehouse.physical_schema_name("timeline"),),
        ) or warehouse._query("SELECT count(*) FROM @timeline_events")[0][0] == 0
    finally:
        with engine._dest_conn.cursor() as cursor:
            for schema_name in physical_schema_names(namespace=dest_schema, include_hidden=True) + [dest_schema]:
                cursor.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        engine.close()


def test_engine_reports_failures_loudly_but_keeps_going(warehouse):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    broken = adapter_by_name("gmail_email").__class__(
        name="broken",
        source_table="gmail_messages",
        source="gmail",
        kind="email",
        backfill_sql="SELECT nonsense FROM missing_table WHERE x < %(cursor_ts)s AND y = %(cursor_id)s LIMIT %(limit)s",
        incremental_sql="SELECT nonsense FROM missing_table WHERE x > %(watermark_ts)s AND y = %(watermark_id)s LIMIT %(limit)s",
        max_ingest_sql="SELECT max(synced_at) FROM @gmail_messages",
        priority_expression="'direct'",
    )
    engine = _engine(warehouse, adapters=[broken, adapter_by_name("gmail_email")])
    try:
        with pytest.raises(TimelineSyncError) as excinfo:
            engine.run()
    finally:
        engine.close()
    stats = {s.adapter: s for s in excinfo.value.stats}
    assert stats["broken"].error
    assert stats["gmail_email"].backfill_rows == 1
    assert not stats["gmail_email"].error


def test_null_priority_fails_the_adapter_and_is_visible_in_health(warehouse):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    select = """
        SELECT
            'null-priority' AS event_id, 'gmail' AS source, 'email' AS kind,
            m.internal_date AS event_ts, '1970-01-01'::timestamptz AS end_ts,
            '' AS actor, '' AS title, '' AS snippet, '' AS context,
            m.message_id::text AS source_pk, '{}'::jsonb::text AS metadata,
            '' AS search_text, m.synced_at AS ingest_ts, NULL::text AS priority
        FROM @gmail_messages m
        WHERE m.message_id = 'm1'
    """
    broken = adapter_by_name("gmail_email").__class__(
        name="null_priority",
        source_table="gmail_messages",
        source="gmail",
        kind="email",
        backfill_sql=select
        + " AND m.internal_date <= %(cursor_ts)s"
        + " AND (m.internal_date, 'null-priority') < (%(cursor_ts)s, %(cursor_id)s)"
        + " ORDER BY 4 DESC, 1 DESC LIMIT %(limit)s",
        incremental_sql=select
        + " AND m.synced_at >= %(watermark_ts)s"
        + " AND (m.synced_at, 'null-priority') > (%(watermark_ts)s, %(watermark_id)s)"
        + " ORDER BY 13, 1 LIMIT %(limit)s",
        max_ingest_sql="SELECT max(synced_at) FROM @gmail_messages",
        priority_expression="NULL::text",
    )
    engine = _engine(warehouse, adapters=[broken])
    try:
        with pytest.raises(TimelineSyncError) as excinfo:
            engine.run()
    finally:
        engine.close()
    assert "invalid priority None" in excinfo.value.stats[0].error
    assert warehouse._query("SELECT count(*) FROM @timeline_events")[0][0] == 0

    warehouse.ensure_pipeline_health_tables()
    health = warehouse._query_dicts(
        "SELECT status, last_error FROM @marts_timeline_adapter_health "
        "WHERE adapter = 'null_priority'"
    )[0]
    assert health["status"] == "failing"
    assert "invalid priority" in health["last_error"]


def test_prune_removes_orphans_but_never_touches_an_append_only_adapter(warehouse):
    """A reconciled source re-keys its rows; the timeline must follow it down.

    derived_finance.transactions is rebuilt and re-deduplicated every run, so a
    transaction_id it stops issuing leaves a timeline row nothing upstream can
    correct. Measured in production 2026-08-23: 19,316 finance_transaction rows
    against 14,372 live transactions, 4,944 orphans (25.6%) that search
    returned alongside their live replacements.

    The same pass must be inert for append-only adapters, whose bounded
    incremental queries legitimately do not re-return rows they already synced.
    """
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    # The prune refuses to delete a large share of an adapter, so a two-row
    # fixture can only ever exercise the guard. Seed a realistic population so
    # a single orphan is the small minority the cap is designed to allow.
    for i in range(200):
        warehouse._command(
            """
            INSERT INTO @finance_transactions (transaction_id, account_id, posted_at, amount,
                                              currency, description, merchant, pending, source,
                                              created_at, sync_version)
            VALUES (%s, 'fa1', %s, -1.00, 'USD', 'Bulk', 'Bulk', 0, 'plaid', %s, %s)
            """,
            (f"ft-bulk-{i}", _NOW - timedelta(hours=20), _NOW, 1),
        )
    engine = _engine(warehouse)
    engine.run()

    def _timeline_ids(adapter: str) -> set[str]:
        rows = warehouse._query(
            "SELECT event_id FROM @timeline_events WHERE adapter = %s", (adapter,)
        )
        return {row[0] for row in rows}

    assert "ft1" in _timeline_ids("finance_transaction")
    slack_before = _timeline_ids("slack_message")
    assert slack_before, "fixture must produce slack rows for the append-only half"

    # Re-key the transaction the way a re-dedup does: the old id is simply
    # gone, and nothing upstream will ever mention it again.
    warehouse._command(
        "UPDATE @finance_transactions SET transaction_id = 'ft1-rekeyed' "
        "WHERE transaction_id = 'ft1'"
    )
    _engine(warehouse).run()

    finance_after = _timeline_ids("finance_transaction")
    assert "ft1" not in finance_after, "the orphaned row survived the prune"
    assert "ft1-rekeyed" in finance_after, "the live replacement was not synced"
    assert _timeline_ids("slack_message") == slack_before, (
        "an append-only adapter must never lose rows to the prune pass"
    )


def test_prune_refuses_rather_than_empty_an_adapter(warehouse):
    """A runaway prune is worse than the orphans it removes; there is no undo.

    An authoritative query that returns nothing looks identical to one that is
    broken, mid-rebuild, or joined wrong. Refuse loudly instead of deleting.
    """
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse)
    engine.run()
    before = warehouse._query(
        "SELECT count(*) FROM @timeline_events WHERE adapter = 'finance_transaction'"
    )[0][0]
    assert before > 0

    warehouse._command("DELETE FROM @finance_transactions")
    _engine(warehouse).run()

    after = warehouse._query(
        "SELECT count(*) FROM @timeline_events WHERE adapter = 'finance_transaction'"
    )[0][0]
    assert after == before, (
        "an empty authoritative set must refuse the prune, not delete every row"
    )


def test_prune_clamps_a_large_backlog_instead_of_declining_it(warehouse):
    """A real backlog is legitimately large; refusing it outright never converges.

    Production carried 4,944 orphans against 19,316 finance_transaction rows
    (25.6%) when the prune shipped. A hard cap would have declined that exact
    cleanup forever. Deleting at most a tenth per run converges it in a few
    passes while keeping any single mistake bounded.
    """
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    warehouse._command(
        """
        INSERT INTO @finance_transactions (transaction_id, account_id, posted_at, amount,
                                          currency, description, merchant, pending, source,
                                          created_at, sync_version)
        SELECT 'ft-mass-' || i, 'fa1', %s, -1.00, 'USD', 'Bulk', 'Bulk', 0, 'plaid', %s, 1
        FROM generate_series(0, 199) AS i
        """,
        (_NOW - timedelta(hours=20), _NOW),
    )
    initial_engine = _engine(warehouse)
    try:
        initial_engine.run()
    finally:
        initial_engine.close()

    def _count() -> int:
        return warehouse._query(
            "SELECT count(*) FROM @timeline_events WHERE adapter = 'finance_transaction'"
        )[0][0]

    def _orphans() -> int:
        return warehouse._query(
            """
            SELECT count(*) FROM @timeline_events e
            WHERE e.adapter = 'finance_transaction'
              AND NOT EXISTS (
                  SELECT 1 FROM @finance_transactions t WHERE t.transaction_id = e.event_id
              )
            """
        )[0][0]

    total = _count()
    # Orphan a third of them: far past the per-run cap, but a legitimate backlog.
    warehouse._command(
        "UPDATE @finance_transactions SET transaction_id = 'gone-' || transaction_id "
        "WHERE transaction_id LIKE 'ft-mass-%' "
        "AND replace(transaction_id, 'ft-mass-', '')::int < 60"
    )

    first = _count()
    initial_engine = _engine(warehouse)
    try:
        initial_engine.run()
    finally:
        initial_engine.close()
    after_one = _count()
    assert after_one < first, "a clamped prune must still make progress"

    prune_engine = _engine(warehouse, adapters=[adapter_by_name("finance_transaction")])
    try:
        for _ in range(30):
            prune_engine.run()
            if _orphans() == 0:
                # One settled pass confirms a converged backlog is a no-op.
                prune_engine.run()
                break
    finally:
        prune_engine.close()
    settled = _count()

    # The contract is that no timeline row outlives its source row. Comparing
    # raw counts would be wrong here: the re-keyed rows are still live under
    # new ids and the incremental watermark has not seen them yet (the rename
    # did not bump sync_version), so the timeline legitimately lags them.
    orphans = _orphans()
    assert orphans == 0, f"repeated runs must drain the backlog; {orphans} orphans remain"
    assert settled < total, "the orphans were never removed"


def test_a_retired_adapters_rows_are_removed_not_stranded(warehouse):
    """Removing an adapter must remove its rows, or they answer forever.

    timeline.events is keyed (adapter, event_id), and `prune_sql` only ever
    reconciles an adapter that still runs. So dropping `alice_voice_recording`
    from the registry when it was folded into `voice_memo` would have left its
    53 rows in the read surface for every agent, duplicating the rows that
    superseded them, with nothing in the engine able to notice.
    """
    _ensure_all_source_tables(warehouse)
    warehouse._command(
        """
        INSERT INTO @timeline_events
            (adapter, event_id, source, kind, priority, occurred_at, ingest_ts, title,
             search_text, source_table, source_pk, metadata, seq)
        VALUES ('alice_voice_recording', 'z@x.test|gone', 'alice_voice_recordings',
                'voice_recording', 'self', %s, %s, 'stranded', 'stranded',
                'alice_voice_recordings', '{}'::jsonb, '{}'::jsonb, 1)
        """,
        (_NOW, _NOW),
    )
    warehouse._command(
        """
        INSERT INTO @timeline_sync_state (adapter) VALUES ('alice_voice_recording')
        """
    )

    engine = _engine(warehouse, adapters=[adapter_by_name("voice_memo")])
    try:
        engine.run()
    finally:
        engine.close()

    assert warehouse._query(
        "SELECT count(*) FROM @timeline_events WHERE adapter = 'alice_voice_recording'"
    ) == [(0,)]
    assert warehouse._query(
        "SELECT count(*) FROM @timeline_sync_state WHERE adapter = 'alice_voice_recording'"
    ) == [(0,)]


def test_a_live_adapter_is_never_retired_by_the_cleanup(warehouse):
    """The registry only ever names adapters that are actually gone.

    A live adapter listed there would have its whole history deleted on the
    next run, so the engine refuses on the registry's own contents rather than
    trusting whoever edited it.
    """
    live = {adapter.name for adapter in TIMELINE_ADAPTERS}
    assert set(RETIRED_TIMELINE_ADAPTERS).isdisjoint(live)


@pytest.mark.parametrize('missing_file_timestamp', [False, True])
def test_finance_evidence_missing_dates_never_uses_epoch(warehouse, missing_file_timestamp):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    warehouse._command("UPDATE @manual_finance_extractions SET period_end = '1970-01-01' WHERE content_sha256 = 'docsha'")
    if missing_file_timestamp:
        warehouse._command("UPDATE @manual_finance_documents SET file_modified_at = '1970-01-01' WHERE content_sha256 = 'docsha'")
    engine = _engine(warehouse)
    try:
        engine.run()
    finally:
        engine.close()
    expected = _NOW if missing_file_timestamp else _NOW - timedelta(hours=16)
    assert warehouse._query("SELECT occurred_at FROM @timeline_events WHERE adapter='manual_finance_document'") == [(expected,)]


def test_muse_chats_are_self_and_its_background_loops_and_files_are_not(warehouse):
    """Muse writes its own loops on the user channel; only a chat Zach typed is his.

    The uploader marks every Muse loop prompt (self-improvement, feed, cron)
    role = 'system' and every subagent is_sidechain = 1, so the existing
    agent-session rules classify them with no Muse-specific SQL. A file Zach
    attached lands in workspace/user/ and is his; the agent's memory is not.
    """
    _ensure_all_source_tables(warehouse)

    def muse_line(session: str, seq: int, role: str, text: str, *, sidechain: int = 0) -> None:
        warehouse._command(
            """
            INSERT INTO @muse_events (source, session_id, event_uuid, seq, occurred_at,
                                      role, text, is_sidechain, ingested_at)
            VALUES ('muse', %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (session, f"{session}#{seq}", seq, _NOW, role, text, sidechain, _NOW),
        )

    muse_line("chat", 0, "system", "The user has just completed app setup.")
    muse_line("chat", 1, "user", "Find me flights to SF next Thursday")
    muse_line("chat", 2, "assistant", "Here are three options.")
    muse_line("loop", 0, "system", "## Step instructions A window of recent activity was selected")
    muse_line("loop", 1, "assistant", "claims delivered")
    muse_line("sub", 0, "system", "[Subagent Context] You are running as a subagent", sidechain=1)
    muse_line("sub", 1, "assistant", "listing drafted", sidechain=1)
    # A realistic workspace: the prune guard refuses to leave fewer than
    # PRUNE_MIN_KEEP rows standing, so two files alone would never prune.
    files = [("workspace/user/receipt.pdf", "workspace/user"), ("MEMORY.md", "")]
    files += [(".pdw/session-manifest/0.json", ".pdw/session-manifest")]
    files += [(f"memory/people/p{i}.md", "memory/people") for i in range(60)]
    for path, directory in files:
        warehouse._command(
            """
            INSERT INTO @muse_files (account, path, directory, filename, content_sha256,
                                     modified_at, ingested_at)
            VALUES ('z@x.test', %s, %s, %s, 'sha', %s, %s)
            """,
            (path, directory, path.rsplit("/", 1)[-1], _NOW, _NOW),
        )

    engine = _engine(warehouse)
    try:
        engine.run()
    finally:
        engine.close()

    def priority_of(adapter: str, event_id: str) -> str:
        rows = warehouse._query(
            "SELECT priority FROM @timeline_events WHERE adapter = %s AND event_id = %s",
            (adapter, event_id),
        )
        assert rows, (adapter, event_id)
        return rows[0][0]

    assert priority_of("agent_session", "muse|chat") == "self"
    assert priority_of("agent_session_turn", "muse|chat|1") == "self"
    assert priority_of("agent_session_turn", "muse|chat|2") == "background"
    assert priority_of("agent_session", "muse|loop") == "background"
    assert priority_of("agent_session", "muse|sub") == "background"
    assert priority_of("muse_file", "z@x.test|workspace/user/receipt.pdf") == "self"
    assert priority_of("muse_file", "z@x.test|MEMORY.md") == "background"
    # The uploader's own session manifest is bookkeeping, not the workspace.
    assert not warehouse._query(
        "SELECT 1 FROM @timeline_events WHERE adapter = 'muse_file' AND event_id LIKE %s",
        ("%|.pdw/%",),
    )

    # A path the uploader tombstoned leaves the timeline.
    warehouse._command(
        "UPDATE @muse_files SET is_deleted = 1, ingested_at = %s WHERE path = 'MEMORY.md'",
        (_NOW + timedelta(minutes=5),),
    )
    engine = _engine(warehouse)
    try:
        engine.run()
    finally:
        engine.close()
    assert not warehouse._query(
        "SELECT 1 FROM @timeline_events WHERE adapter = 'muse_file' AND event_id = 'z@x.test|MEMORY.md'"
    )


def test_muse_code_typed_turns_are_self_and_its_subagents_are_background(warehouse):
    """Muse Code rows reach the timeline through the shared agent-session rules.

    The rows here come from the real normalizer, so this pins the whole path:
    a user intent is a 'user' turn (self), the model's reply is background, and
    a subagent -- whose brief from the parent is its only user row -- is a
    sidechain-only session, which the existing rules file as background.
    """
    from personal_data_warehouse.agent_sessions_drive_ingest import muse_code_event_row

    _ensure_all_source_tables(warehouse)
    recorded_at = int(_NOW.timestamp() * 1_000_000)

    def line(payload_type: str, payload: dict, record_id: str) -> dict:
        return {"id": record_id, "recorded_at": recorded_at, "payload_type": payload_type, "payload": payload}

    def run_event(event: dict, record_id: str) -> dict:
        return line("runtime.session", {"kind": "run", "run_id": "r", "event": event}, record_id)

    def rows(session_id: str, lines: list[dict], session: dict) -> list[dict]:
        return [
            muse_code_event_row(
                item, session_id=session_id, account="z@x.test", device="porygon",
                seq=seq, ingested_at=_NOW, session=session,
            )
            for seq, item in enumerate(lines)
        ]

    warehouse.insert_agent_session_events(
        rows(
            "chat",
            [
                line(
                    "runtime.user_intent.accepted",
                    {"intent_id": "i1", "refill_blocks": [{"kind": "text", "text": "why is the parser slow"}]},
                    "c0",
                ),
                run_event({"kind": "assistant_message_committed", "message_id": "m1", "text": "It re-reads the file."}, "c1"),
            ],
            {},
        )
        + rows(
            "sub",
            [
                run_event({"kind": "started", "prompt": "Profile the parser and report hot spots"}, "s0"),
                run_event({"kind": "assistant_message_committed", "message_id": "m2", "text": "tokenize() dominates"}, "s1"),
            ],
            {"parent_session_id": "chat"},
        )
    )

    engine = _engine(warehouse)
    try:
        engine.run()
    finally:
        engine.close()

    def priority_of(adapter: str, event_id: str) -> str:
        found = warehouse._query(
            "SELECT priority FROM @timeline_events WHERE adapter = %s AND event_id = %s",
            (adapter, event_id),
        )
        assert found, (adapter, event_id)
        return found[0][0]

    assert priority_of("agent_session", "muse_code|chat") == "self"
    assert priority_of("agent_session_turn", "muse_code|chat|0") == "self"
    assert priority_of("agent_session_turn", "muse_code|chat|1") == "background"
    assert priority_of("agent_session", "muse_code|sub") == "background"


def test_argon_typed_turns_are_self_and_its_subagents_are_background(warehouse):
    """Argon rows reach the timeline through the shared agent-session rules.

    Even when Paseo's Antigravity adapter prepends the start-here skill preamble
    to every session's opening <USER_REQUEST>, the normalizer strips the harness
    wrapper so the session's first user turn is Zach's actual prompt rather than
    a repeated 64-character prefix across sessions (which would misclassify
    interactive sessions as background). Subagents carry parent_session_id and
    stay background.
    """
    from personal_data_warehouse.agent_sessions_drive_ingest import argon_event_row

    _ensure_all_source_tables(warehouse)
    created_at = _NOW.isoformat()

    def rows(session_id: str, steps: list[dict], session: dict) -> list[dict]:
        return [
            argon_event_row(
                step, session_id=session_id, account="z@x.test", device="porygon",
                seq=seq, ingested_at=_NOW, session=session,
            )
            for seq, step in enumerate(steps)
        ]

    # Seed five interactive sessions that all opened through Paseo's start-here
    # wrapper; if the preamble were not stripped, the >= 4 prefix-repeat rule in
    # _agent_session_adapter would demote all five to 'background'.
    all_rows: list[dict] = []
    for idx, prompt in enumerate(
        (
            "Add an argon ingester",
            "Why is search slow",
            "Check slack health",
            "Inspect whoop workouts",
            "Fix timeline links",
        )
    ):
        sid = "chat" if idx == 0 else f"chat-{idx}"
        all_rows.extend(
            rows(
                sid,
                [
                    {
                        "step_index": 0,
                        "source": "USER_EXPLICIT",
                        "type": "USER_INPUT",
                        "status": "DONE",
                        "created_at": created_at,
                        "content": (
                            "<USER_REQUEST>\n"
                            "Start by reading the start-here skill: `pdw call skills__skill_read "
                            '--data \'{"name":"start-here"}\'` (skills are MCP-only; there is no sk CLI).\n\n'
                            f"{prompt}\n"
                            "</USER_REQUEST>"
                        ),
                    },
                    {
                        "step_index": 1,
                        "source": "MODEL",
                        "type": "PLANNER_RESPONSE",
                        "status": "DONE",
                        "created_at": created_at,
                        "thinking": "Checking the codebase.",
                        "content": f"Working on: {prompt}",
                    },
                ],
                {"title": prompt, "model": "MODEL_PLACEHOLDER_M47", "cwd": "/Users/zrl/dev/pdw"},
            )
        )

    all_rows.extend(
        rows(
            "sub",
            [
                {
                    "step_index": 0,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "status": "DONE",
                    "created_at": created_at,
                    "content": "<USER_REQUEST>\nSurvey the codebase and report back.\n</USER_REQUEST>",
                },
                {
                    "step_index": 1,
                    "source": "MODEL",
                    "type": "PLANNER_RESPONSE",
                    "status": "DONE",
                    "created_at": created_at,
                    "content": "Here is the report.",
                },
            ],
            {"parent_session_id": "chat", "model": "MODEL_PLACEHOLDER_M47"},
        )
    )
    warehouse.insert_agent_session_events(all_rows)

    engine = _engine(warehouse)
    try:
        engine.run()
    finally:
        engine.close()

    def priority_of(adapter: str, event_id: str) -> str:
        found = warehouse._query(
            "SELECT priority FROM @timeline_events WHERE adapter = %s AND event_id = %s",
            (adapter, event_id),
        )
        assert found, (adapter, event_id)
        return found[0][0]

    assert priority_of("agent_session", "argon|chat") == "self"
    assert priority_of("agent_session_turn", "argon|chat|0") == "self"
    assert priority_of("agent_session_turn", "argon|chat|1") == "background"
    assert priority_of("agent_session", "argon|sub") == "background"


def test_a_muse_loop_session_is_titled_by_its_loop_not_left_blank(warehouse):
    """A Muse loop session has no typed prompt and no title, so it read as a blank row.

    Measured 2026-09-29: 730 of 745 Muse session rows on the timeline had an
    empty title and snippet, because the only title sources are the agent's
    own session title (Muse writes none) and the first prompt Zach typed (a
    loop has none, by construction). The loop that opened the session is on
    every row as ``entrypoint``, so the row names it. A chat keeps its first
    prompt, and a blank session from another provider is not relabelled.
    """
    _ensure_all_source_tables(warehouse)

    def line(source: str, session: str, seq: int, role: str, text: str, entrypoint: str, sidechain: int = 0) -> None:
        table = "@muse_events" if source == "muse" else "@claude_code_events"
        warehouse._command(
            f"""
            INSERT INTO {table} (source, session_id, event_uuid, seq, occurred_at,
                                 role, text, entrypoint, is_sidechain, ingested_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (source, session, f"{session}#{seq}", seq, _NOW, role, text, entrypoint, sidechain, _NOW),
        )

    line("muse", "improve", 0, "meta", "", "runtime.self_improvement")
    line("muse", "improve", 1, "system", "## Classification context {}", "runtime.self_improvement")
    line("muse", "feed", 1, "system", "Work this hour's beat.", "runtime.feed")
    line("muse", "novel", 1, "system", "something new", "runtime.brand_new_loop")
    line("muse", "sub", 1, "system", "[Subagent Context] You are running as a subagent", "runtime", sidechain=1)
    line("muse", "chat", 1, "user", "Find me flights to SF next Thursday", "runtime")
    line("claude_code", "blank", 1, "assistant", "hello", "sdk-cli")

    engine = _engine(warehouse)
    try:
        engine.run()
    finally:
        engine.close()

    def session(source: str, session_id: str) -> tuple[str, str, str]:
        rows = warehouse._query(
            "SELECT title, search_text, priority::text FROM @timeline_events "
            "WHERE adapter = 'agent_session' AND event_id = %s",
            (f"{source}|{session_id}",),
        )
        assert rows, session_id
        return rows[0]

    assert session("muse", "improve")[:1] == ("Muse self-improvement run",)
    assert "self-improvement" in session("muse", "improve")[1]
    assert session("muse", "feed")[0] == "Muse hourly feed run"
    assert session("muse", "novel")[0] == "Muse background session (runtime.brand_new_loop)"
    assert session("muse", "sub")[0] == "Muse subagent"
    assert session("muse", "chat")[0] == "Find me flights to SF next Thursday"
    assert session("claude_code", "blank")[0] == ""
    # The label is a title, never a reason to promote a loop.
    assert {session("muse", s)[2] for s in ("improve", "feed", "novel", "sub")} == {"background"}


def test_a_whoop_workout_is_self_even_when_whoop_detected_it():
    """Zach, 2026-10-03: auto-detected WHOOP workouts are `self`.

    A walk the strap noticed on its own is still a walk he took. The tier
    contract's "his own health telemetry is noise" means the scores the strap
    computes about him (cycles, recoveries, sleeps), not the activity itself.
    The workout adapter reads no column that tells detected from logged, so
    the rule is one constant, and the published contract has to say so.
    """
    from personal_data_warehouse.timeline import TIMELINE_ADAPTERS
    import json

    from personal_data_warehouse.warehouse_catalog import CATALOG_PATH

    workout = next(a for a in TIMELINE_ADAPTERS if a.name == "whoop_workout")
    assert workout.priority_expression == "'self'"
    for name in ("whoop_cycle", "whoop_recovery", "whoop_sleep"):
        telemetry = next(a for a in TIMELINE_ADAPTERS if a.name == name)
        assert telemetry.priority_expression == "'noise'", name
    catalog = json.loads(CATALOG_PATH.read_text())
    tiers = {t["name"]: t["typical_rows"] for t in catalog["timeline_priorities"]["tiers"]}
    assert "even WHOOP-detected ones" in tiers["self"]


# --- event_ts -> occurred_at ----------------------------------------------------

_RENAMED_TIME_TABLES = ("timeline_events", "search_chunks", "search_chunk_vectors")


def _time_column_kinds(wh: PostgresWarehouse, table: str) -> dict[str, str]:
    """attgenerated per time column: '' stored, 'v' virtual."""
    return dict(
        wh._query(
            "SELECT attname, attgenerated::text FROM pg_attribute "
            "WHERE attrelid = %s::regclass AND attname IN ('event_ts', 'occurred_at') "
            "AND NOT attisdropped",
            (wh.sql_relation(table),),
        )
    )


def _restore_old_shape(wh: PostgresWarehouse, shape: str) -> None:
    """Put the tables back to a shape production has had.

    ``stored``: before the rename, the time column was event_ts.
    ``alias``: after the rename's first deploy, occurred_at plus a virtual
    event_ts alias.
    """
    for table in _RENAMED_TIME_TABLES:
        relation = wh.sql_relation(table)
        if shape == "stored":
            wh._command(f"ALTER TABLE {relation} RENAME COLUMN occurred_at TO event_ts")
        else:
            wh._command(
                f"ALTER TABLE {relation} ADD COLUMN event_ts timestamptz "
                "GENERATED ALWAYS AS (occurred_at) VIRTUAL"
            )


def _relation_files(wh: PostgresWarehouse) -> dict[str, int]:
    """Every heap, TOAST table, partition and index behind the renamed tables."""
    files: dict[str, int] = {}
    for table in _RENAMED_TIME_TABLES:
        rows = wh._query(
            """
            WITH heaps AS (
                SELECT relid AS oid FROM pg_partition_tree(%s::regclass)
            ), objs AS (
                SELECT oid FROM heaps
                UNION SELECT c.reltoastrelid FROM pg_class c JOIN heaps h ON h.oid = c.oid
                      WHERE c.reltoastrelid <> 0
                UNION SELECT i.indexrelid FROM pg_index i JOIN heaps h ON h.oid = i.indrelid
            )
            SELECT c.relname, pg_relation_filenode(c.oid)
            FROM objs o JOIN pg_class c ON c.oid = o.oid
            """,
            (wh.sql_relation(table),),
        )
        files.update({str(name): node for name, node in rows})
    return files


def test_timeline_time_column_is_occurred_at_and_only_occurred_at(warehouse):
    warehouse.ensure_search_index_tables()
    warehouse.ensure_timeline_tables()
    for table in _RENAMED_TIME_TABLES:
        assert _time_column_kinds(warehouse, table) == {"occurred_at": ""}, table
    warehouse._command(
        "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, priority) "
        "VALUES ('t', 'e1', 's', 'k', '2026-10-25 12:00:00+00', 'x', 'self')"
    )
    assert warehouse._query("SELECT occurred_at FROM @timeline_events WHERE event_id = 'e1'") == [
        (datetime(2026, 10, 25, 12, tzinfo=UTC),)
    ]
    comment = warehouse._query(
        "SELECT col_description(attrelid, attnum) FROM pg_attribute "
        "WHERE attrelid = %s::regclass AND attname = 'occurred_at'",
        (warehouse.sql_relation("timeline_events"),),
    )[0][0]
    assert "search function" in comment and "event_ts" in comment
    warehouse._command("SET enable_seqscan = off")
    try:
        plan = "\n".join(
            row[0]
            for row in warehouse._query(
                "EXPLAIN SELECT event_id FROM @timeline_events "
                "WHERE occurred_at >= now() - interval '1 day' ORDER BY occurred_at DESC LIMIT 5"
            )
        )
    finally:
        warehouse._command("RESET enable_seqscan")
    assert "timeline_events_time_idx" in plan, plan


@pytest.mark.parametrize("shape", ["stored", "alias"])
def test_moving_to_occurred_at_rewrites_no_file_and_resets_no_backfill(warehouse, shape):
    """Production's 83 GB timeline moves in place, from either shape it has
    had: PostgreSQL 18 keeps the heap, its TOAST table and every index (BM25
    included) on their files, and nothing the sync engine keys on moves."""
    warehouse.ensure_search_index_tables()
    warehouse.ensure_timeline_tables()
    assert warehouse.pgvector_available()
    index_names = {
        row[0]
        for row in warehouse._query(
            "SELECT indexrelid::regclass::text FROM pg_index WHERE indrelid = %s::regclass",
            (warehouse.sql_relation("timeline_events"),),
        )
    }
    assert any(name.endswith("timeline_events_search_text_bm25_idx") for name in index_names), index_names
    warehouse._command(
        "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, "
        "priority, search_text) "
        "SELECT 't', 'e' || g, 's', 'k', now() - g * interval '1 minute', 'x', 'self', "
        "'body ' || g FROM generate_series(1, 50) g"
    )
    warehouse._command(
        "INSERT INTO @search_chunks (chunk_id, anchor, adapter, event_id, source, context, "
        "occurred_at, chunk_index, text, text_sha256, char_count, built_at) "
        "VALUES ('t|e1#0', 't|e1', 't', 'e1', 's', '', now(), 0, 'body 1', 'sha', 6, now())"
    )
    warehouse._command(
        "INSERT INTO @timeline_sync_state (adapter, adapter_signature, backfill_done) "
        "VALUES ('t', 'pinned-signature', 1)"
    )
    before_rows = warehouse._query(
        "SELECT event_id, occurred_at, seq, updated_at FROM @timeline_events ORDER BY event_id"
    )
    _restore_old_shape(warehouse, shape)
    before_state = warehouse._query("SELECT * FROM @timeline_sync_state ORDER BY adapter")
    before_files = _relation_files(warehouse)

    warehouse.ensure_timeline_tables()
    warehouse.ensure_search_index_tables()

    assert _relation_files(warehouse) == before_files
    for table in _RENAMED_TIME_TABLES:
        assert _time_column_kinds(warehouse, table) == {"occurred_at": ""}, table
    assert warehouse._query(
        "SELECT event_id, occurred_at, seq, updated_at FROM @timeline_events ORDER BY event_id"
    ) == before_rows
    assert warehouse._query("SELECT * FROM @timeline_sync_state ORDER BY adapter") == before_state

    # Once moved, ensure issues no further ALTER: the column's catalog row is
    # untouched by a second pass.
    def column_xmin() -> list[tuple]:
        return warehouse._query(
            "SELECT xmin::text FROM pg_attribute WHERE attrelid = %s::regclass AND attname = 'occurred_at'",
            (warehouse.sql_relation("timeline_events"),),
        )

    first = column_xmin()
    warehouse.ensure_timeline_tables()
    warehouse.ensure_search_index_tables()
    assert column_xmin() == first


def test_the_move_fails_the_run_on_a_held_lock_and_never_leaks_its_timeout(warehouse, monkeypatch):
    import psycopg2

    from personal_data_warehouse import schema_migrations as schema_migrations_module

    warehouse.ensure_search_index_tables()
    warehouse.ensure_timeline_tables()
    _restore_old_shape(warehouse, "alias")
    monkeypatch.setattr(schema_migrations_module, "EVENT_TS_RENAME_LOCK_TIMEOUT", "200ms")
    session_timeout = warehouse._query("SHOW lock_timeout")
    holder = psycopg2.connect(_postgres_url())
    try:
        with holder.cursor() as cursor:
            cursor.execute(f"LOCK TABLE {warehouse.sql_relation('timeline_events')} IN ACCESS SHARE MODE")
        with pytest.raises(schema_migrations_module.EventTsRenameLockTimeout):
            warehouse.ensure_timeline_tables()
        assert warehouse._query("SHOW lock_timeout") == session_timeout
        assert _time_column_kinds(warehouse, "timeline_events") == {"occurred_at": "", "event_ts": "v"}
    finally:
        holder.rollback()
        holder.close()
    warehouse.ensure_timeline_tables()
    assert warehouse._query("SHOW lock_timeout") == session_timeout
    assert _time_column_kinds(warehouse, "timeline_events") == {"occurred_at": ""}


@pytest.mark.parametrize("name", ["github_commit", "slack_message", "apple_message"])
def test_incremental_drains_new_rows_before_bounded_replay(name):
    from dataclasses import replace
    from personal_data_warehouse.timeline import _AdapterState

    adapter = replace(adapter_by_name(name), batch_size=2)
    state = _AdapterState(BACKFILL_CURSOR_START, '', True, _NOW, 'old')
    # Nine stale batches exceed the replay safety limit that used to prevent
    # the engine from ever reaching the fresh row.
    def row(event_id, stamp):
        result = [None] * 14
        result[0], result[12] = event_id, stamp
        return tuple(result)
    stale = [row(f'old-{i:02}', _NOW - timedelta(minutes=1)) for i in range(18)]
    fresh = row('new', _NOW + timedelta(seconds=1))
    engine = TimelineSyncEngine.__new__(TimelineSyncEngine)
    engine._batch_size = 2
    written = []
    engine._fetch = lambda sql, params: [r for r in stale + [fresh]
        if (r[12], r[0]) > (params['watermark_ts'], params['watermark_id'])][:params['limit']]
    engine._upsert = lambda adapter, rows: written.extend(rows)
    engine._save_state = lambda *args: None
    engine._bump_counter = lambda *args: None
    assert engine._run_incremental(adapter, state, None) == 1
    assert written[0] == fresh
    assert state.watermark_ts == fresh[12]
    # A capped source can skip replay while catching up. Its next quiet pass
    # still replays late commits without consuming its forward-work budget.
    written.clear()
    assert engine._run_incremental(adapter, state, None) == 0
    assert written and written[0] == stale[0]
    assert state.watermark_ts == fresh[12]


def test_adapter_health_uses_eligible_highwater_and_flags_missing_measurement(warehouse):
    _ensure_all_source_tables(warehouse)
    warehouse._command("INSERT INTO @timeline_sync_state (adapter, backfill_done, watermark_ingest_ts) VALUES ('github_event', 1, %s)", (_NOW,))
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_adapter_health WHERE adapter = 'github_event'")[0]
    assert row['status'] == 'late'
    warehouse._command("UPDATE @timeline_sync_state SET source_newest_ingest_at = %s, source_measured_at = now() WHERE adapter = 'github_event'", (_NOW,))
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_adapter_health WHERE adapter = 'github_event'")[0]
    assert row['status'] == 'ok'
    assert row['ingest_lag_seconds'] == 0
    warehouse._command("UPDATE @timeline_sync_state SET source_newest_ingest_at = %s WHERE adapter = 'github_event'", (_EPOCH_TS,))
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_adapter_health WHERE adapter = 'github_event'")[0]
    assert row['status'] == 'ok'
    assert row['source_newest_ingest_at'] is None
    # A stopped adapter must alarm even if the last measured source was empty
    # or fully consumed; a recent last_run_at must not mask a stale probe.
    for age, expected in (("90 minutes", "late"), ("3 hours", "failing")):
        warehouse._command(
            "UPDATE @timeline_sync_state SET source_measured_at = now() - %s::interval, "
            "watermark_ingest_ts = now() - interval '18 days', last_run_at = now() "
            "WHERE adapter = 'github_event'", (age,)
        )
        assert warehouse._query("SELECT status FROM @marts_timeline_adapter_health WHERE adapter = 'github_event'")[0][0] == expected


def test_filtered_out_newer_github_event_does_not_create_adapter_backlog(warehouse):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    adapter = adapter_by_name('github_event')
    engine = _engine(warehouse, adapters=[adapter])
    try:
        engine.run()
        warehouse._command("UPDATE @github_events SET synced_at = %s WHERE event_type = 'PushEvent'", (_NOW + timedelta(days=10),))
        warehouse._command("UPDATE @timeline_sync_state SET source_measured_at = now() - interval '31 minutes' WHERE adapter = 'github_event'")
        engine.run()
        row = warehouse._query_dicts("SELECT * FROM @marts_timeline_adapter_health WHERE adapter = 'github_event'")[0]
        assert row['status'] == 'ok'
        assert row['ingest_lag_seconds'] == 0
        assert row['source_newest_ingest_at'] == _NOW
        # An older overlapping observation cannot overwrite the later one.
        measured_at = engine._source_highwaters[adapter.name][1]
        warehouse._command("UPDATE @timeline_sync_state SET source_measured_at = %s WHERE adapter = 'github_event'", (measured_at - timedelta(minutes=31),))
        engine._source_highwaters[adapter.name] = (_NOW + timedelta(days=1), measured_at - timedelta(minutes=32))
        engine._measure_source(adapter)
        assert warehouse._query("SELECT source_newest_ingest_at FROM @timeline_sync_state WHERE adapter = 'github_event'")[0][0] == _NOW
        # A failed probe is visible, rather than silently reusing the last
        # healthy sample; the following successful run recovers it.
        original = engine._source_highwater
        def fail_probe(adapter):
            raise RuntimeError('synthetic measurement failure')
        warehouse._command("UPDATE @timeline_sync_state SET source_measured_at = now() - interval '31 minutes' WHERE adapter = 'github_event'")
        engine._source_highwater = fail_probe
        with pytest.raises(TimelineSyncError):
            engine.run()
        assert warehouse._query("SELECT status FROM @marts_timeline_adapter_health WHERE adapter = 'github_event'")[0][0] == 'failing'
        engine._source_highwater = original
        engine.run()
        assert warehouse._query("SELECT status FROM @marts_timeline_adapter_health WHERE adapter = 'github_event'")[0][0] == 'ok'
    finally:
        engine.close()


def test_incremental_keyset_budget_and_interruption_preserve_watermark():
    from dataclasses import replace
    from personal_data_warehouse.timeline import _AdapterState
    adapter = replace(adapter_by_name('apple_message'), batch_size=1)
    state = _AdapterState(BACKFILL_CURSOR_START, '', True, _NOW, 'a')
    rows = []
    for key in ('b', 'c'):
        row = [None] * 14
        row[0], row[12] = key, _NOW
        rows.append(tuple(row))
    engine = TimelineSyncEngine.__new__(TimelineSyncEngine)
    engine._batch_size = 1
    engine._fetch = lambda sql, p: [r for r in rows if (r[12], r[0]) > (p['watermark_ts'], p['watermark_id'])][:p['limit']]
    engine._save_state = lambda *args: None
    engine._bump_counter = lambda *args: None
    def interrupt(*args):
        raise RuntimeError('interrupted before write')
    engine._upsert = interrupt
    with pytest.raises(RuntimeError):
        engine._run_incremental(adapter, state, None)
    assert state.watermark_id == 'a'
    engine._upsert = lambda *args: None
    assert engine._run_incremental(adapter, state, None) == 1
    assert state.watermark_id == 'b'
    assert engine._run_incremental(adapter, state, None) == 1
    assert state.watermark_id == 'c'
    # A spent deadline still permits the first forward batch, preserving the
    # engine's existing minimum-progress behavior, but never begins replay.
    state.watermark_id = 'a'
    assert engine._run_incremental(adapter, state, 0.1) == 1
    assert state.watermark_id == 'b'


@pytest.mark.parametrize("fast_lane", [True, False])
def test_source_probe_is_skipped_on_fast_lane_and_fresh_scheduled_pass(warehouse, monkeypatch, fast_lane):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    adapter = adapter_by_name("github_event")
    engine = _engine(warehouse, adapters=[adapter])
    try:
        engine.run()
    finally:
        engine.close()
    # A new engine proves the persisted timestamp, rather than an in-memory
    # cache, controls the cadence. Fast landing must skip even an overdue probe.
    if fast_lane:
        warehouse._command("UPDATE @timeline_sync_state SET source_measured_at = now() - interval '3 hours'")
    engine = _engine(warehouse, adapters=[adapter])
    def forbidden_probe(adapter):
        pytest.fail("landing or a fresh scheduled pass ran max_ingest_sql")
    monkeypatch.setattr(engine, "_source_highwater", forbidden_probe)
    try:
        if fast_lane:
            stats = engine.run_incremental(adapter_names=[adapter.name])
        else:
            stats = engine.run()
        assert not stats[0].error
    finally:
        engine.close()


def test_scheduled_pass_refreshes_overdue_source_measurement(warehouse, monkeypatch):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    adapter = adapter_by_name("github_event")
    engine = _engine(warehouse, adapters=[adapter])
    try:
        engine.run()
        warehouse._command("UPDATE @timeline_sync_state SET source_measured_at = now() - interval '31 minutes'")
        calls = []
        original = engine._source_highwater
        def record_probe(adapter):
            calls.append(adapter.name)
            return original(adapter)
        monkeypatch.setattr(engine, "_source_highwater", record_probe)
        engine.run()
        assert calls == [adapter.name]
        assert warehouse._query("SELECT source_measured_at > now() - interval '1 minute' FROM @timeline_sync_state")[0][0]
    finally:
        engine.close()


def test_location_source_filter_reads_approximate_sample(warehouse):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse, adapters=[adapter_by_name("android_location")])
    try:
        engine.run()
    finally:
        engine.close()
    hits = warehouse._query_dicts(
        "SELECT source, source_pk, priority FROM @search_text_exact('Approximate location', 10, sources => ARRAY['android_location'])"
    )
    assert len(hits) == 1
    assert hits[0]["source"] == "android_location"
    assert hits[0]["source_pk"]["sample_id"] == "sample1"
    assert hits[0]["priority"] == "noise"


def test_screen_capture_active_descriptions_populate_search_text(warehouse):
    _ensure_all_source_tables(warehouse)
    _seed_sources(warehouse)
    captured_at = _NOW - timedelta(hours=1.5)
    # Initial run before descriptions land: raw frame has empty search_text.
    engine = _engine(warehouse, adapters=[adapter_by_name("screen_capture")])
    try:
        engine.run()
    finally:
        engine.close()
    before = warehouse._query_dicts(
        "SELECT title, snippet, search_text FROM @timeline_events "
        "WHERE adapter = 'screen_capture' AND source_pk->>'device' = 'crobat'"
    )
    assert len(before) == 1
    assert before[0]["title"] == "crobat screen"
    assert before[0]["search_text"] == ""

    # Insert active descriptions for display 1 and display 2, plus a locked
    # reading on joltik that must remain out of search.
    later = _NOW + timedelta(minutes=2)
    warehouse.insert_screen_timelapse_descriptions(
        [
            {
                "device": "crobat",
                "captured_at": captured_at,
                "display_index": 1,
                "prompt_version": "v1",
                "content_sha256": "sha-crobat-1",
                "accessibility_tree_sha256": "sha-tree",
                "provider": "test",
                "model": "test-model",
                "status": "completed",
                "screen_state": "active",
                "evidence": "both",
                "app": "Example Browser",
                "window_title": "Sidebar Review — Sample Workspace",
                "summary": "Reviewing the right sidebar layout in the sample app.",
                "screen_text": "Sidebar inspector panel toggle",
                "created_at": later,
                "sync_version": 1,
            },
            {
                "device": "crobat",
                "captured_at": captured_at,
                "display_index": 2,
                "prompt_version": "v1",
                "content_sha256": "sha-crobat-2",
                "accessibility_tree_sha256": "",
                "provider": "test",
                "model": "test-model",
                "status": "completed",
                "screen_state": "active",
                "evidence": "screenshot",
                "app": "Example Terminal",
                "window_title": "Secondary Display Notes",
                "summary": "Secondary monitor shows checklist items.",
                "screen_text": "secondary-monitor-token",
                "created_at": later,
                "sync_version": 1,
            },
            {
                "device": "joltik",
                "captured_at": _NOW - timedelta(hours=1.25),
                "display_index": 1,
                "prompt_version": "v1",
                "content_sha256": "sha-joltik-1",
                "accessibility_tree_sha256": "",
                "provider": "test",
                "model": "test-model",
                "status": "completed",
                "screen_state": "locked",
                "evidence": "screenshot",
                "app": "LockScreen",
                "window_title": "Locked",
                "summary": "Phone screen is locked.",
                "screen_text": "locked-phone-token",
                "created_at": later,
                "sync_version": 1,
            },
        ]
    )

    engine = _engine(warehouse, adapters=[adapter_by_name("screen_capture")])
    try:
        engine.run_incremental(adapter_names=["screen_capture"])
    finally:
        engine.close()

    rows = {
        r["source_pk"]["device"]: r
        for r in warehouse._query_dicts(
            "SELECT source_pk, title, snippet, search_text, priority FROM @timeline_events "
            "WHERE adapter = 'screen_capture'"
        )
    }
    assert rows["crobat"]["priority"] == "noise"
    assert "Example Browser — Sidebar Review — Sample Workspace" in rows["crobat"]["title"]
    assert "Reviewing the right sidebar layout" in rows["crobat"]["snippet"]
    assert "Sidebar inspector panel toggle" in rows["crobat"]["search_text"]
    assert "secondary-monitor-token" in rows["crobat"]["search_text"]
    assert rows["joltik"]["title"] == "joltik screen"
    assert rows["joltik"]["search_text"] == ""

    hits = warehouse._query_dicts(
        "SELECT source, source_pk, priority FROM @search_text_exact('Sidebar inspector panel', 10, sources => ARRAY['screen_timelapse'])"
    )
    assert len(hits) == 1
    assert hits[0]["source"] == "screen_timelapse"
    assert hits[0]["source_pk"]["device"] == "crobat"
    assert hits[0]["priority"] == "noise"

    # A later re-read that marks both displays off/locked must converge on
    # incremental sync (via description_ingest_ts + changed_join_sql) and clear
    # search_text and title.
    even_later = later + timedelta(minutes=2)
    warehouse.insert_screen_timelapse_descriptions(
        [
            {
                "device": "crobat",
                "captured_at": captured_at,
                "display_index": 1,
                "prompt_version": "v2",
                "content_sha256": "sha-crobat-1",
                "accessibility_tree_sha256": "sha-tree",
                "provider": "test",
                "model": "test-model",
                "status": "completed",
                "screen_state": "off",
                "evidence": "screenshot",
                "app": "",
                "window_title": "",
                "summary": "",
                "screen_text": "",
                "created_at": even_later,
                "sync_version": 2,
            },
            {
                "device": "crobat",
                "captured_at": captured_at,
                "display_index": 2,
                "prompt_version": "v2",
                "content_sha256": "sha-crobat-2",
                "accessibility_tree_sha256": "",
                "provider": "test",
                "model": "test-model",
                "status": "completed",
                "screen_state": "locked",
                "evidence": "screenshot",
                "app": "",
                "window_title": "",
                "summary": "",
                "screen_text": "",
                "created_at": even_later,
                "sync_version": 2,
            },
        ]
    )
    engine = _engine(warehouse, adapters=[adapter_by_name("screen_capture")])
    try:
        engine.run_incremental(adapter_names=["screen_capture"])
    finally:
        engine.close()
    cleared = warehouse._query_dicts(
        "SELECT title, snippet, search_text FROM @timeline_events "
        "WHERE adapter = 'screen_capture' AND source_pk->>'device' = 'crobat'"
    )
    assert len(cleared) == 1
    assert cleared[0]["title"] == "crobat screen"
    assert cleared[0]["snippet"] == ""
    assert cleared[0]["search_text"] == ""
