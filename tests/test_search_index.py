from __future__ import annotations

import json
import os
import random
import re
import threading
import time
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

import pytest
from dotenv import load_dotenv

from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.lock_waits import waits_for_a_lock
from tests.local_test_runtime import provisions_template, reserved_parallel_workers

from personal_data_warehouse.pipeline_health_views import TIMELINE_HEAP_RESIDENCY_FLOOR
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.search_functions import SEARCH_EMBEDDING_DIMENSIONS
from personal_data_warehouse.search_index import (
    EMBED_BATCH_SIZE,
    EMBED_REQUEST_MAX_CHARS,
    CHUNK_MAX_CHARS,
    EmbedStats,
    EmbeddingClient,
    SearchChunkBuilder,
    SearchEmbeddingRunner,
    _EmbedBudget,
    _embed_requests,
    record_search_cache_residency,
    rewarm_search_indexes_if_cold,
    should_rewarm_search_indexes,
    split_text,
    vector_literal,
    window_start,
)
from personal_data_warehouse.timeline import TimelineSyncEngine, adapter_by_name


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


def _pgvector_usable(wh: PostgresWarehouse) -> bool:
    return wh.pgvector_available()


@provisions_template
def _provision(wh: PostgresWarehouse) -> None:
    # The timeline engine runs every adapter, so every source table must
    # exist; borrow the exhaustive helper the search_text tests use.
    _ensure_all_table_groups.__wrapped__(wh)
    wh.ensure_search_index_tables()


def _sync_timeline(wh: PostgresWarehouse, *, adapters=None) -> None:
    engine = TimelineSyncEngine(
        source_url=_postgres_url(),
        source_schema=wh._schema,
        dest_schema=wh._schema,
        **({"adapters": adapters} if adapters is not None else {}),
    )
    try:
        engine.run()
    finally:
        engine.close()


# --- pure chunking ------------------------------------------------------------


def test_split_text_small_document_is_one_chunk() -> None:
    assert split_text("hello world") == ["hello world"]
    assert split_text("  ") == []
    assert split_text("ab") == []  # below the minimum


def test_split_text_large_document_splits_on_line_boundaries() -> None:
    lines = [f"line {i} " + "x" * 80 for i in range(100)]
    doc = "\n".join(lines)
    chunks = split_text(doc)
    assert len(chunks) > 1
    assert all(len(chunk) <= CHUNK_MAX_CHARS for chunk in chunks)
    # Nothing is lost: every line's marker appears in some chunk.
    joined = "\n".join(chunks)
    for i in range(100):
        assert f"line {i} " in joined
    # Deterministic: identical input yields identical chunks (stable shas so
    # rebuilds never re-embed unchanged text).
    assert chunks == split_text(doc)


def test_window_start_floors_to_the_hour() -> None:
    ts = datetime(2026, 5, 19, 12, 42, 31, tzinfo=UTC)
    assert window_start(ts) == datetime(2026, 5, 19, 12, tzinfo=UTC)


def test_vector_literal_shape() -> None:
    literal = vector_literal([0.5, -1.0, 0.25])
    assert literal == "[0.500000,-1.000000,0.250000]"


def test_search_health_distinguishes_fresh_work_from_convergence(
    warehouse: PostgresWarehouse,
) -> None:
    """A fresh heartbeat with backlog must never present as green."""
    warehouse.ensure_pipeline_health_tables()
    warehouse.write_search_health(
        "chunks",
        timeline_max_seq=120,
        chunk_cursor_seq=100,
        caught_up=0,
        processed_rows=50,
        pending_count=-1,
        last_success_at=datetime.now(tz=UTC),
    )
    row = warehouse._query_dicts("SELECT * FROM @marts_search_health WHERE component = 'chunks'")[0]
    assert row["status"] == "backfilling"
    assert row["seq_lag"] == 20
    assert row["pending_count"] is None
    assert row["pending_age_seconds"] is None

    # A backlog is only "backfilling" while the oldest unprocessed timeline
    # row is recent. Once it has waited longer than SEARCH_HEALTH_LATE_AFTER
    # the semantic corpus is materially behind the timeline and the row says
    # so, instead of reporting a heartbeat that looks like progress forever.
    warehouse.write_search_health(
        "chunks",
        timeline_max_seq=120,
        chunk_cursor_seq=100,
        caught_up=0,
        processed_rows=50,
        pending_count=-1,
        oldest_pending_at=datetime.now(tz=UTC) - timedelta(hours=2),
        last_success_at=datetime.now(tz=UTC),
    )
    row = warehouse._query_dicts("SELECT * FROM @marts_search_health WHERE component = 'chunks'")[0]
    assert row["status"] == "late"
    assert row["pending_age_seconds"] >= 7000

    warehouse.write_search_health(
        "chunks",
        oldest_pending_at=datetime.now(tz=UTC) - timedelta(minutes=5),
        last_success_at=datetime.now(tz=UTC),
    )
    row = warehouse._query_dicts("SELECT * FROM @marts_search_health WHERE component = 'chunks'")[0]
    assert row["status"] == "backfilling"

    warehouse.write_search_health(
        "chunks",
        timeline_max_seq=120,
        chunk_cursor_seq=120,
        caught_up=1,
        processed_rows=20,
        pending_count=0,
        last_success_at=datetime.now(tz=UTC),
    )
    row = warehouse._query_dicts("SELECT * FROM @marts_search_health WHERE component = 'chunks'")[0]
    assert row["status"] == "ok"
    assert row["pending_count"] == 0

    success_at = row["last_success_at"]
    warehouse.write_search_health("chunks", last_error="worker failed")
    row = warehouse._query_dicts(
        "SELECT * FROM @marts_search_health WHERE component = 'chunks'"
    )[0]
    assert row["status"] == "failing"
    assert row["last_success_at"] == success_at


def test_a_failed_run_does_not_inherit_the_last_good_run_s_caught_up(
    warehouse: PostgresWarehouse,
) -> None:
    """From 2026-10-01 every embeddings run died on a corrupt HNSW page, and
    the failure write kept the last good run's `caught_up = 1, pending = 0`, so
    marts_ops.search_health said `failing` and "caught up, nothing pending"
    in the same row while two days of chunks had no vector."""
    warehouse.ensure_pipeline_health_tables()
    warehouse.write_search_health(
        "embeddings", caught_up=1, pending_count=0, last_success_at=datetime.now(tz=UTC)
    )
    warehouse.write_search_health(
        "embeddings", last_error='invalid page in block 963680 of relation "base/5/49520807"'
    )
    row = warehouse._query_dicts("SELECT * FROM @marts_search_health WHERE component = 'embeddings'")[0]
    assert row["status"] == "failing"
    assert row["caught_up"] == 0
    assert row["pending_count"] is None


def test_oldest_pending_timeline_write_is_the_epoch_when_nothing_is_pending(
    warehouse: PostgresWarehouse,
) -> None:
    from personal_data_warehouse.defs.search_index import _oldest_pending_timeline_write

    warehouse.ensure_timeline_tables()
    assert _oldest_pending_timeline_write(warehouse, 0) == datetime.fromtimestamp(0, tz=UTC)


# --- chunk builder (live) -----------------------------------------------------

from tests.test_postgres_warehouse import (  # noqa: E402 - shared fixtures
    _ensure_all_table_groups,
    _message_row,
    _slack_conversation_row,
    _slack_message_row,
)


def _seed_slack(wh: PostgresWarehouse, texts: list[str], *, start_minute: int = 0) -> None:
    base = datetime(2026, 5, 19, 12, tzinfo=UTC)
    wh.insert_slack_conversations(
        [_slack_conversation_row(conversation_id="C1", conversation_type="private_channel", sync_version=1)]
    )
    wh.insert_slack_messages(
        [
            _slack_message_row(
                conversation_id="C1",
                message_ts=f"{100 + start_minute}.{i}",
                message_datetime=base + timedelta(minutes=start_minute + i),
                text=text,
            )
            for i, text in enumerate(texts)
        ]
    )


def test_chunk_builder_windows_chat_and_chunks_documents(warehouse: PostgresWarehouse) -> None:
    _provision(warehouse)
    warehouse._set_search_path()
    _seed_slack(warehouse, ["morning standup notes", "the quokka budget is approved", "lunch plans"])
    warehouse.insert_messages(
        [_message_row(message_id="m1", subject="quarterly xylophone report", labels=["INBOX"], sync_version=1)]
    )
    _sync_timeline(warehouse)

    stats = SearchChunkBuilder(warehouse).run()
    assert stats.caught_up
    assert stats.chunks_written > 0

    rows = warehouse._query_dicts(
        "SELECT chunk_id, anchor, adapter, source, context, text FROM @search_chunks ORDER BY chunk_id"
    )
    by_adapter: dict[str, list[dict]] = {}
    for row in rows:
        by_adapter.setdefault(row["adapter"], []).append(row)

    # Chat messages collapse into one conversation-window chunk, not three
    # tiny per-message chunks.
    slack_chunks = by_adapter.get("slack_message", [])
    assert len(slack_chunks) == 1
    assert "quokka budget" in slack_chunks[0]["text"]
    assert "standup" in slack_chunks[0]["text"]
    assert slack_chunks[0]["anchor"].startswith("slack_message|w|")

    # Gmail is chunked per event.
    gmail_chunks = by_adapter.get("gmail_email", [])
    assert len(gmail_chunks) == 1
    assert "xylophone" in gmail_chunks[0]["text"]

    # Incremental: a new message in the same window rebuilds that window's
    # chunk in place (same anchor, no duplicate windows).
    _seed_slack(warehouse, ["one more thing: ship the zeppelin"], start_minute=10)
    _sync_timeline(warehouse)
    stats2 = SearchChunkBuilder(warehouse).run()
    assert stats2.caught_up
    slack_rows = warehouse._query_dicts("SELECT anchor, text FROM @search_chunks WHERE adapter = 'slack_message'")
    assert len(slack_rows) == 1
    assert "zeppelin" in slack_rows[0]["text"]
    assert "quokka budget" in slack_rows[0]["text"]

    # A caught-up second run is a no-op.
    stats3 = SearchChunkBuilder(warehouse).run()
    assert stats3.processed_events == 0 and stats3.caught_up


def test_chunk_builder_skips_machinery_adapters(warehouse: PostgresWarehouse) -> None:
    _provision(warehouse)
    warehouse.ensure_agent_tables()
    warehouse._set_search_path()
    from personal_data_warehouse.schema import AGENT_RUN_COLUMNS

    created_at = datetime(2026, 5, 19, 12, tzinfo=UTC)
    run_row = {column: "" for column in AGENT_RUN_COLUMNS}
    run_row.update(
        run_id="agent-zzz",
        task_type="test",
        status="succeeded",
        exit_code=0,
        started_at=created_at,
        completed_at=created_at,
        sync_version=1,
    )
    warehouse.insert_agent_runs([run_row])
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    rows = warehouse._query("SELECT count(*) FROM @search_chunks WHERE adapter = 'enrichment_run'")
    assert rows[0][0] == 0


# --- embeddings (live, requires pgvector) ------------------------------------


class _FakeEmbeddingClient(EmbeddingClient):
    """Deterministic offline embedder: hash-bucket one-hot-ish vectors."""

    def __init__(self) -> None:
        super().__init__(
            base_url="http://fake", api_key="fake", model="fake-model", dimensions=SEARCH_EMBEDDING_DIMENSIONS
        )
        self.calls = 0

    def embed(self, texts: list[str]) -> list[list[float]]:
        self.calls += 1
        vectors = []
        for text in texts:
            vector = [0.0] * self.dimensions
            for token in text.lower().split():
                vector[hash(token) % self.dimensions] += 1.0
            norm = sum(v * v for v in vector) ** 0.5 or 1.0
            vectors.append([v / norm for v in vector])
        return vectors


def test_embedding_backfill_keeps_interactive_embedding_latency_bounded(
    warehouse: PostgresWarehouse,
) -> None:
    """Bulk embedding must leave the shared TEI endpoint responsive.

    Production measurement with Qwen3-Embedding-4B showed a 128-text request
    taking 11.7 seconds. Two such requests in flight made an interactive
    hybrid search wait 23 seconds during a catch-up run. Thirty-two texts took
    1.2 seconds *and had higher throughput*, so the background drain must send
    bounded batches serially instead of continuously occupying both TEI lanes.
    """

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")

    class TrackingClient(_FakeEmbeddingClient):
        def __init__(self) -> None:
            super().__init__()
            self.active = 0
            self.max_active = 0
            self.batch_sizes: list[int] = []
            self.lock = threading.Lock()

        def embed(self, texts: list[str]) -> list[list[float]]:
            with self.lock:
                self.active += 1
                self.max_active = max(self.max_active, self.active)
                self.batch_sizes.append(len(texts))
            try:
                time.sleep(0.01)
                return [[0.0] * self.dimensions for _ in texts]
            finally:
                with self.lock:
                    self.active -= 1

    client = TrackingClient()
    runner = SearchEmbeddingRunner(warehouse, client)
    stats = EmbedStats()
    pending = [(f"sha-{i}", f"background embedding text {i}") for i in range(257)]
    runner._embed_batches(
        client,
        pending,
        stats,
        _EmbedBudget(remaining=len(pending), deadline=None),
    )

    assert client.max_active == 1, "bulk embedding occupied every TEI request lane"
    assert max(client.batch_sizes) <= 32, "one bulk request can block search for >2 seconds"
    assert stats.embedded == len(pending)


def test_an_embedding_request_is_bounded_by_its_size_not_only_its_count() -> None:
    """The endpoint answers in arrival order, so a search waits for the whole
    request ahead of it: 32 long chunks held one for seconds."""
    pending = [
        *((f"long-{i}", "x" * 5_000) for i in range(4)),
        *((f"short-{i}", "y" * 10) for i in range(70)),
        ("oversize", "z" * (EMBED_REQUEST_MAX_CHARS + 1)),
        ("last", "w"),
    ]
    requests = _embed_requests(pending)

    assert [item for request in requests for item in request] == pending
    for request in requests:
        assert len(request) <= EMBED_BATCH_SIZE
        # A text longer than the bound cannot be split, so it goes alone.
        assert len(request) == 1 or sum(len(text) for _, text in request) <= EMBED_REQUEST_MAX_CHARS
    assert _embed_requests([]) == []


def test_embedding_runner_reports_unconfigured(warehouse: PostgresWarehouse) -> None:
    _provision(warehouse)
    for var in ("SEARCH_EMBEDDINGS_API_KEY", "SEARCH_EMBEDDINGS_BASE_URL"):
        assert not os.environ.get(var), f"{var} set in test env; unset to run this test"
    stats = SearchEmbeddingRunner(warehouse).run()
    assert "unconfigured" in stats.skipped_reason


def test_embedding_runner_embeds_each_distinct_text_once(warehouse: PostgresWarehouse) -> None:
    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    warehouse._set_search_path()
    _seed_slack(warehouse, ["alpha bravo charlie", "delta echo foxtrot"])
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()

    client = _FakeEmbeddingClient()
    stats = SearchEmbeddingRunner(warehouse, client).run()
    assert stats.embedded > 0 and stats.caught_up

    rows = warehouse._query(
        "SELECT count(*), count(embedding) FROM @search_chunk_embeddings WHERE model = 'fake-model'"
    )
    total, with_vectors = rows[0]
    assert total == with_vectors == stats.embedded

    # Re-run: nothing new to embed, and the client is not called again.
    calls_before = client.calls
    stats2 = SearchEmbeddingRunner(warehouse, client).run()
    assert stats2.embedded == 0 and stats2.caught_up
    assert client.calls == calls_before


def test_search_hybrid_fuses_semantic_and_keyword_ranks(warehouse: PostgresWarehouse) -> None:
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    rows = warehouse._query(
        "SELECT 1 FROM pg_available_extensions WHERE name = 'pg_textsearch'"
        " AND current_setting('shared_preload_libraries') LIKE '%pg_textsearch%'"
    )
    if not rows:
        pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")

    _provision(warehouse)
    warehouse._set_search_path()
    _seed_slack(
        warehouse,
        [
            "the marmoset enclosure needs cleaning",
            "totally unrelated coffee chatter",
        ],
    )
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    client = _FakeEmbeddingClient()
    SearchEmbeddingRunner(warehouse, client).run()
    # ensure again so the signature guard sees chunks+vector and creates
    # search_hybrid (provisioning order in this test built tables first).
    warehouse._command("DELETE FROM @search_schema_state")
    warehouse._ensure_search_views_if_possible()

    # Query vector: embed the query text with the same fake embedder, so the
    # window chunk containing the marmoset line is the nearest neighbor.
    [query_vector] = client.embed(["marmoset enclosure"])
    hits = warehouse._query_dicts(
        "SELECT source, ref, text, score, occurred_at, source_table FROM @search_hybrid(%s, %s, 'fake-model', 10)",
        ("marmoset enclosure", vector_literal(query_vector)),
    )
    assert hits, "expected hybrid hits"
    assert all(h["score"] < 0 for h in hits), "hybrid scores are negative RRF (lower = better)"
    top = hits[0]
    assert "marmoset" in top["text"]
    assert top["source"] == "slack"
    assert top["ref"].startswith("slack_message:")
    assert top["occurred_at"] is not None

    # sources filter + aliases work on the semantic branch too.
    scoped = warehouse._query_dicts(
        "SELECT ref FROM @search_hybrid(%s, %s, 'fake-model', 10, ARRAY['gmail'])",
        ("marmoset enclosure", vector_literal(query_vector)),
    )
    assert scoped == []

    with pytest.raises(Exception, match="query_embedding is required"):
        warehouse._query("SELECT * FROM @search_hybrid('x', '')")


_FUSE_SQL = (
    "SELECT ref, score, priority FROM @search_hybrid_fuse("
    "%s, %s, %s::text[], %s::jsonb, %s::text[], %s::text[])"
)


def _seed_fuse_events(wh: PostgresWarehouse, events: list[tuple[str, int, str]]) -> None:
    """(event_id, minutes after a fixed time, priority) rows on the timeline."""
    for event_id, minute, priority in events:
        wh._command(
            "INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table, "
            "search_text, priority, actor, title, snippet, context) VALUES "
            "('slack_message', %s, 'slack', 'message', %s, 'slack_messages', 'fuse probe', %s, "
            "'a', 't', 's', 'c')",
            (event_id, datetime(2020, 1, 1, tzinfo=UTC) + timedelta(minutes=minute), priority),
        )


def _expected_fuse(
    events: list[tuple[str, int, str]],
    lexical: list[str],
    semantic: list[str],
    exact: list[str],
    priorities: list[str] | None,
    limit: int,
) -> list[str]:
    """The fused order worked out from the documented rule, not from the SQL.

    Postgres rounds each quotient to 20 places, and only the ranked leg divides
    its weight, so 3/61 there and 3 * 1/61 in the literal leg are not a tie.
    """
    from personal_data_warehouse import search_functions

    def quotient(weight: float, rank: int) -> Decimal:
        exact_value = Decimal(str(weight)) / (search_functions.SEARCH_HYBRID_RRF_K + rank)
        return exact_value.quantize(Decimal(1).scaleb(-20), ROUND_HALF_UP)

    scores: dict[str, Decimal] = {}
    for leg, weight in (
        (lexical, 1),
        (semantic, search_functions.SEARCH_HYBRID_SEMANTIC_WEIGHT),
        (exact, search_functions.SEARCH_HYBRID_EXACT_WEIGHT),
    ):
        for rank, ref in enumerate(leg, start=1):
            head = leg is lexical and rank <= search_functions.SEARCH_HYBRID_LEXICAL_HEAD_RANKS
            if leg is lexical:
                points = quotient(search_functions.SEARCH_HYBRID_LEXICAL_HEAD_WEIGHT if head else weight, rank)
            else:
                points = Decimal(str(weight)) * quotient(1.0, rank)
            scores[ref] = scores.get(ref, Decimal(0)) + points
    by_ref = {f"slack_message:{event_id}": (minute, tier) for event_id, minute, tier in events}
    kept = [
        ref
        for ref in scores
        if ref in by_ref and (priorities is None or by_ref[ref][1] in priorities)
    ]
    return sorted(kept, key=lambda ref: (-scores[ref], -by_ref[ref][0], ref))[:limit]


def _semantic_json(refs: list[str]) -> str:
    return json.dumps(
        [{"ref": ref, "best": n, "fuse": 1 / (60 + n), "chunk_id": None} for n, ref in enumerate(refs, start=1)]
    )


def test_search_hybrid_fuse_settles_a_tie_at_the_cut_by_the_newest_event(warehouse: PostgresWarehouse) -> None:
    """Rank n of the ranked leg and rank n of the vector leg score the same.

    The cut falls inside such a pair at every odd limit, and the older event is
    the one the walk meets first, so stopping at the limit without reading the
    rest of the tie returns the wrong event.
    """
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    _provision(warehouse)
    ranks = range(1, 13)
    events = [(f"a-old{n:02d}", n, "direct") for n in ranks]
    events += [(f"b-new{n:02d}", 100 + n, "direct") for n in ranks]
    _seed_fuse_events(warehouse, events)
    lexical = [f"slack_message:a-old{n:02d}" for n in ranks]
    semantic = [f"slack_message:b-new{n:02d}" for n in ranks]
    for limit in range(1, 25):
        expected = _expected_fuse(events, lexical, semantic, [], None, limit)
        rows = warehouse._query(
            _FUSE_SQL, ("probe", limit, lexical, _semantic_json(semantic), [], None)
        )
        assert [row[0] for row in rows] == expected, limit
    # The last case really had ties, newest first.
    assert expected[4:6] == ["slack_message:b-new03", "slack_message:a-old03"]


@pytest.mark.parametrize("plan_cache_mode", ["force_custom_plan", "force_generic_plan"])
def test_search_hybrid_fuse_ranks_filters_and_cuts_like_the_documented_rule(
    warehouse: PostgresWarehouse, plan_cache_mode: str
) -> None:
    """Random evidence, with refs that left the timeline and many equal scores."""
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    _provision(warehouse)
    rng = random.Random(20200101)
    tiers = ["self", "direct", "cc", "noise", "background"]
    # Few distinct times, so events also share a time.
    events = [(f"e{n:03d}", rng.randrange(8), rng.choice(tiers)) for n in range(60)]
    _seed_fuse_events(warehouse, events)
    refs = [f"slack_message:{event_id}" for event_id, _, _ in events]
    refs += [f"slack_message:gone{n}" for n in range(6)]
    warehouse._command(f"SET plan_cache_mode = {plan_cache_mode}")
    try:
        for case in range(40):
            lexical, semantic, exact = (rng.sample(refs, rng.randrange(size)) for size in (30, 40, 12))
            priorities = rng.choice([None, [], ["self"], ["self", "direct", "cc"], ["noise", "background"]])
            limit = rng.choice([1, 3, 10, 50])
            rows = warehouse._query(
                _FUSE_SQL, ("probe", limit, lexical, _semantic_json(semantic), exact, priorities)
            )
            assert [row[0] for row in rows] == _expected_fuse(
                events, lexical, semantic, exact, priorities or None, limit
            ), case
            assert priorities in (None, []) or {row[2] for row in rows} <= set(priorities)
            assert [row[1] for row in rows] == sorted(row[1] for row in rows)
    finally:
        warehouse._command("RESET plan_cache_mode")


@pytest.mark.parametrize("plan_cache_mode", ["force_custom_plan", "force_generic_plan"])
def test_search_hybrid_fuse_stops_reading_once_enough_candidates_survive(
    warehouse: PostgresWarehouse, plan_cache_mode: str
) -> None:
    """Contract C6: each candidate costs a heap visit, a cold one a disk read."""
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    _provision(warehouse)
    events = [(f"w{n:03d}", n, "noise" if n % 2 else "direct") for n in range(200)]
    _seed_fuse_events(warehouse, events)
    refs = [f"slack_message:{event_id}" for event_id, _, _ in events]

    def probes(limit: int, priorities: list[str] | None) -> int:
        connection = warehouse._connection
        for setting in (
            "LOAD 'auto_explain'",
            "SET auto_explain.log_min_duration = 0",
            "SET auto_explain.log_analyze = on",
            "SET auto_explain.log_nested_statements = on",
            "SET client_min_messages = log",
            f"SET plan_cache_mode = {plan_cache_mode}",
        ):
            warehouse._command(setting)
        del connection.notices[:]
        try:
            rows = warehouse._query(_FUSE_SQL, ("probe", limit, refs, "[]", [], priorities))
            plans = "".join(connection.notices)
        finally:
            for setting in ("client_min_messages", "auto_explain.log_min_duration", "plan_cache_mode"):
                warehouse._command(f"RESET {setting}")
        assert len(rows) == limit
        loops = re.findall(r"Scan using events_pkey[^\n]*loops=(\d+)", plans)
        assert len(loops) == 1, plans
        return int(loops[0])

    # The walk reads one candidate past the cut to see that the tie is over.
    assert probes(10, None) == 11
    # Half the candidates fail the filter, so it reads twice as many.
    assert 20 <= probes(10, ["direct"]) <= 22


def test_voice_memo_slack_identity_hints_read_timeline_search_on_a_real_warehouse(
    warehouse: PostgresWarehouse,
) -> None:
    """The voice-memo Slack hint lookup runs against the real search_text().

    It replaced a 104-day ILIKE scan of base_slack.messages (144 GB of reads in
    19 hours on production, 2026-10-27), so the call shape -- positional
    arguments, the 'slack' token, the window start as since -- is proven here
    against the function itself rather than a fake.
    """
    from personal_data_warehouse.apple_voice_memos_enrichment import load_slack_event_identity_snippets

    _provision(warehouse)
    warehouse._set_search_path()
    _seed_slack(
        warehouse,
        ["Quill is helping staff the zebrafest dinner", "zebrafest is next month", "lunch plans with Quill"],
    )
    _sync_timeline(warehouse)

    snippets = load_slack_event_identity_snippets(
        warehouse,
        {"recorded_at": datetime(2026, 5, 20, tzinfo=UTC)},
        ["zebrafest"],
        ["Quill"],
    )
    # The search document carries the channel ahead of the message text.
    assert len(snippets) == 1, snippets
    assert snippets[0]["snippet"].endswith("Quill is helping staff the zebrafest dinner")
    assert snippets[0]["source"] == "slack_messages"

    too_late = load_slack_event_identity_snippets(
        warehouse,
        {"recorded_at": datetime(2026, 12, 1, tzinfo=UTC)},
        ["zebrafest"],
        ["Quill"],
    )
    assert too_late == [], "messages before the 90-day window are not hints"


def test_hybrid_literal_leg_returns_the_chat_member_that_holds_the_literal(
    warehouse: PostgresWarehouse,
) -> None:
    """A conversation-window chunk carries its LAST member's id; the literal
    leg must answer with the member whose text actually contains the needle,
    and honour the priority scope while doing it."""
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    _provision(warehouse)
    warehouse._set_search_path()
    _seed_slack(warehouse, ["morning standup", "the zq9token budget is approved", "lunch plans"])
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    SearchEmbeddingRunner(warehouse, _FakeEmbeddingClient()).run()
    warehouse._command("DELETE FROM @search_schema_state")
    warehouse._ensure_search_views_if_possible()

    window = warehouse._query(
        "SELECT event_id FROM @search_chunks WHERE anchor LIKE 'slack_message|w|%%'"
    )
    assert window and window[0][0].endswith("|100.2"), "the window is keyed by its last member"

    before = warehouse._query("SELECT current_setting('parallel_setup_cost'), current_setting('cpu_operator_cost')")
    refs = [r[0] for r in warehouse._query("SELECT ref FROM @search_hybrid_exact('zq9token', 10)")]
    assert len(refs) == 1 and refs[0].endswith("|100.1"), refs
    after = warehouse._query("SELECT current_setting('parallel_setup_cost'), current_setting('cpu_operator_cost')")
    assert after == before, "the probe's planner hints must not outlive it"
    assert warehouse._query("SELECT ref FROM @search_hybrid_exact('zq9absent', 10)") == []

    priority = warehouse._query(
        "SELECT priority::text FROM @timeline_events WHERE event_id LIKE '%%|100.1'"
    )[0][0]
    other = "noise" if priority != "noise" else "self"
    scoped = warehouse._query(
        "SELECT ref FROM @search_hybrid_exact('zq9token', 10, NULL, NULL, ARRAY[%s])", (other,)
    )
    assert scoped == []


def test_hybrid_literal_leg_stays_on_a_literal_plan_past_the_fifth_call(
    warehouse: PostgresWarehouse,
) -> None:
    """Repeated calls on one connection keep the leg's patterns as literals.

    Under a generic plan the chunk-count probe was a Seq Scan over the whole
    chunk heap on production (2026-10-26). The plans are read through
    auto_explain with force_generic_plan set, because the test corpus is too
    small for that plan to be slow.
    """
    from tests.test_postgres_warehouse import _capture_nested_plans, _release_nested_plans

    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    _provision(warehouse)
    warehouse._set_search_path()
    _seed_slack(warehouse, ["morning standup", "the zq9token budget is approved", "lunch plans"])
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    SearchEmbeddingRunner(warehouse, _FakeEmbeddingClient()).run()
    warehouse._command("DELETE FROM @search_schema_state")
    warehouse._ensure_search_views_if_possible()

    notices = _capture_nested_plans(warehouse)
    try:
        for attempt in range(8):
            needle = f"qzvxk{attempt}"
            notices.clear()
            started = time.monotonic()
            assert warehouse._query("SELECT ref FROM @search_hybrid_exact(%s, 10)", (needle,)) == []
            assert time.monotonic() - started < 5
            plans = "".join(notices)
            assert "WARNING" not in plans, plans
            assert f"'%{needle}%'" in plans, plans
            assert "~~* $" not in plans and "like_escape($" not in plans, plans
        refs = [r[0] for r in warehouse._query("SELECT ref FROM @search_hybrid_exact('zq9token', 10)")]
        assert len(refs) == 1 and refs[0].endswith("|100.1"), refs
    finally:
        _release_nested_plans(warehouse)


def _embed_state(wh: PostgresWarehouse) -> tuple:
    rows = wh._query(
        "SELECT embed_fresh_built_at, embed_fresh_chunk_id, embed_cursor_ts,"
        " embed_cursor_id, embed_backfill_status"
        " FROM @search_chunk_sync_state WHERE id = 'embeddings'"
    )
    return rows[0] if rows else None


def test_embedding_runner_persists_its_cursors_and_reads_only_new_chunks(
    warehouse: PostgresWarehouse,
) -> None:
    """A run over a caught-up corpus must not restart the walk from the top.

    The drain used to re-scan the whole chunk heap on every run because its
    keyset cursor lived in a local variable; the state row is what makes the
    second run cheap. Observable contract: after the first run the row
    exists with the backfill marked done; a chunk built afterwards is
    embedded by the next run; a run with nothing new makes no embedding
    calls and stays caught up.
    """

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    warehouse._set_search_path()
    _seed_slack(warehouse, ["alpha bravo charlie", "delta echo foxtrot"])
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()

    client = _FakeEmbeddingClient()
    stats = SearchEmbeddingRunner(warehouse, client).run()
    assert stats.embedded > 0 and stats.caught_up
    fresh_at, fresh_chunk_id, cursor_ts, cursor_id, status = _embed_state(warehouse)
    assert status == "done"
    assert fresh_at.year >= 2026
    assert isinstance(fresh_chunk_id, str)

    # New chunk after the watermark: only it is embedded next run.
    _seed_slack(warehouse, ["golf hotel india"], start_minute=120)
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    calls_before = client.calls
    stats2 = SearchEmbeddingRunner(warehouse, client).run()
    assert stats2.embedded == 1 and stats2.caught_up
    assert client.calls == calls_before + 1
    assert _embed_state(warehouse)[4] == "done"

    # Nothing new: no embedding request at all.
    calls_before = client.calls
    stats3 = SearchEmbeddingRunner(warehouse, client).run()
    assert stats3.embedded == 0 and stats3.caught_up
    assert client.calls == calls_before


def test_embedding_fresh_cursor_does_not_skip_chunks_with_the_same_built_at(
    warehouse: PostgresWarehouse,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The fresh cursor is the complete ``(built_at, chunk_id)`` keyset.

    A chunk-build transaction gives every row the same ``built_at``. The old
    timestamp-only cursor advanced after the first 5,000-row slab and made the
    rest of that transaction permanently invisible to the embedder.
    """

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    warehouse._set_search_path()
    for i in range(3):
        _seed_slack(warehouse, [f"same timestamp chunk {i}"], start_minute=120 * i)
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    built_at = datetime(2026, 8, 28, 12, tzinfo=UTC)
    warehouse._command("UPDATE @search_chunks SET built_at = %s", (built_at,))
    warehouse._command("DELETE FROM @search_chunk_embeddings")
    warehouse._command(
        "INSERT INTO @search_chunk_sync_state"
        " (id, last_seq, updated_at, embed_fresh_built_at, embed_fresh_chunk_id,"
        "  embed_cursor_ts, embed_cursor_id, embed_backfill_status)"
        " VALUES ('embeddings', 0, now(), %s, '', %s, '', 'done')"
        " ON CONFLICT (id) DO UPDATE SET"
        " embed_fresh_built_at = EXCLUDED.embed_fresh_built_at,"
        " embed_fresh_chunk_id = '', embed_backfill_status = 'done'",
        (built_at - timedelta(seconds=1), datetime(1970, 1, 1, tzinfo=UTC)),
    )
    monkeypatch.setattr("personal_data_warehouse.search_index.EMBED_SLAB_SIZE", 2)

    stats = SearchEmbeddingRunner(warehouse, _FakeEmbeddingClient()).run()

    expected = warehouse._query("SELECT count(DISTINCT text_sha256) FROM @search_chunks")[0][0]
    embedded = warehouse._query(
        "SELECT count(*) FROM @search_chunk_embeddings WHERE model = 'fake-model'"
    )[0][0]
    assert expected >= 3
    assert stats.caught_up
    assert embedded == expected


def test_embedding_runner_repairs_orphans_behind_both_cursors(
    warehouse: PostgresWarehouse,
) -> None:
    """Cursor convergence is not proof that every chunk has a vector."""

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    warehouse._set_search_path()
    _seed_slack(warehouse, ["orphan repair alpha", "orphan repair bravo"])
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    client = _FakeEmbeddingClient()
    assert SearchEmbeddingRunner(warehouse, client).run().caught_up
    warehouse._command(
        "UPDATE @search_chunks SET built_at = now() - interval '3 days'"
    )

    orphan_sha = warehouse._query(
        "SELECT text_sha256 FROM @search_chunk_embeddings"
        " WHERE model = 'fake-model' ORDER BY text_sha256 LIMIT 1"
    )[0][0]
    warehouse._command(
        "DELETE FROM @search_chunk_embeddings WHERE model = 'fake-model' AND text_sha256 = %s",
        (orphan_sha,),
    )
    # Force the periodic completeness proof due without moving either normal
    # cursor. This is the production shape: both cursor passes said done while
    # a timestamp tie had stranded rows behind them.
    warehouse._command(
        "UPDATE @search_chunk_sync_state"
        " SET embed_orphan_checked_at = TIMESTAMPTZ '1970-01-01 00:00:00+00',"
        "     embed_orphan_status = 'done' WHERE id = 'embeddings'"
    )

    stats = SearchEmbeddingRunner(warehouse, client).run()

    assert stats.orphaned_found == 1
    assert stats.orphaned_repaired == 1
    assert stats.orphans_caught_up
    assert stats.caught_up
    assert warehouse._query(
        "SELECT count(*) FROM @search_chunk_embeddings"
        " WHERE model = 'fake-model' AND text_sha256 = %s",
        (orphan_sha,),
    )[0][0] == 1


def test_the_orphan_probe_cannot_be_planned_as_a_parallel_hash_join(
    warehouse: PostgresWarehouse,
) -> None:
    """The daily completeness proof must stay an ordered index-only anti-join.

    From 2026-10-04 17:44Z every production embeddings run failed with
    ``could not resize shared memory segment ... No space left on device``:
    with ``chunk_embeddings`` never analyzed after its rebuild, the planner
    turned this probe into a four-worker Parallel Hash Anti Join over 9.3M
    chunks, each worker asking for a 256 MB DSM segment against the warehouse
    container's 1 GB /dev/shm. The probe is now planned with hash joins and
    parallel workers disabled for its statement only, whatever the statistics
    say.
    """

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    warehouse._set_search_path()
    _seed_slack(warehouse, ["orphan probe plan alpha"])
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    client = _FakeEmbeddingClient()
    assert SearchEmbeddingRunner(warehouse, client).run().caught_up
    warehouse._command(
        "UPDATE @search_chunk_sync_state"
        " SET embed_orphan_checked_at = TIMESTAMPTZ '1970-01-01 00:00:00+00',"
        "     embed_orphan_status = 'done' WHERE id = 'embeddings'"
    )

    observed: list[tuple[str, str]] = []
    real_query = warehouse._query

    def spying_query(sql, params=None):
        if "NOT EXISTS" in sql and "@search_chunk_embeddings" in sql:
            observed.append(
                real_query(
                    "SELECT current_setting('max_parallel_workers_per_gather'),"
                    " current_setting('enable_hashjoin')"
                )[0]
            )
        return real_query(sql, params)

    warehouse._query = spying_query
    try:
        stats = SearchEmbeddingRunner(warehouse, client).run()
    finally:
        del warehouse._query

    assert observed == [("0", "off")]
    assert stats.orphans_caught_up
    # Scoped to the probe: the session's own settings are untouched afterwards.
    assert warehouse._query(
        "SELECT current_setting('max_parallel_workers_per_gather') <> '0'"
        " OR current_setting('enable_hashjoin') = 'on'"
    )[0][0]


def test_orphaned_chunks_is_a_first_class_search_health_component(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_pipeline_health_tables()
    warehouse.write_search_health(
        "orphaned_chunks",
        model="fake-model",
        caught_up=0,
        pending_count=-1,
        processed_rows=12,
        last_success_at=datetime.now(tz=UTC),
    )
    row = warehouse._query_dicts(
        "SELECT * FROM @marts_search_health WHERE component = 'orphaned_chunks'"
    )[0]
    assert row["status"] == "backfilling"
    assert row["pending_count"] is None


def test_cache_residency_is_visible_and_zero_is_attention(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_pipeline_health_tables()
    warehouse.write_search_health(
        "cache_residency",
        caught_up=1,
        pending_count=0,
        processed_rows=5,
        resident_bytes=0,
        total_bytes=10_000,
        resident_fraction=0.0,
        last_success_at=datetime.now(tz=UTC),
    )
    row = warehouse._query_dicts(
        "SELECT * FROM @marts_search_health WHERE component = 'cache_residency'"
    )[0]
    assert row["status"] == "attention"
    assert row["resident_bytes"] == 0
    assert row["total_bytes"] == 10_000
    assert float(row["resident_fraction"]) == 0.0

    warehouse.write_search_health(
        "cache_residency",
        resident_bytes=2_500,
        resident_fraction=0.25,
        last_success_at=datetime.now(tz=UTC),
        last_error="",
    )
    row = warehouse._query_dicts(
        "SELECT * FROM @marts_search_health WHERE component = 'cache_residency'"
    )[0]
    assert row["status"] == "ok"
    assert float(row["resident_fraction"]) == 0.25


@pytest.mark.parametrize(
    ("component", "fraction", "expected"),
    [
        # 2026-11-23: 40% of real searches over 2 s while both gauges read ok
        # at 9.9% and 1.9% resident. 2026-11-05..07 (p90 3.4 s) read 0.21-0.51.
        ("cache_residency", 0.10, "attention"),
        ("cache_residency", 0.21, "ok"),
        ("timeline_heap_residency", 0.019, "attention"),
        ("timeline_heap_residency", 0.15, "ok"),
    ],
)
def test_search_residency_below_its_floor_reads_attention(
    warehouse: PostgresWarehouse, component: str, fraction: float, expected: str
) -> None:
    warehouse.ensure_pipeline_health_tables()
    warehouse.write_search_health(
        component,
        caught_up=1,
        pending_count=0,
        processed_rows=1,
        resident_bytes=int(fraction * 10_000),
        total_bytes=10_000,
        resident_fraction=fraction,
        last_success_at=datetime.now(tz=UTC),
    )
    row = warehouse._query_dicts(
        "SELECT * FROM @marts_search_health WHERE component = %s", (component,)
    )[0]
    assert row["status"] == expected


def test_record_search_cache_residency_refreshes_the_living_health_row() -> None:
    class Warehouse:
        def __init__(self) -> None:
            self.writes = []
            self.measurements = 0

        def measure_search_residency(self):
            self.measurements += 1
            return {
                "indexes": {
                    "target_count": 5,
                    "resident_bytes": 2_500,
                    "total_bytes": 10_000,
                    "resident_fraction": 0.25,
                },
                "timeline_heap": {"resident_bytes": 800, "total_bytes": 8_000, "resident_fraction": 0.1},
            }

        def write_search_health(self, component, **facts):
            self.writes.append((component, facts))

    warehouse = Warehouse()
    measured = record_search_cache_residency(warehouse)

    # One pg_buffercache snapshot per five-minute pass, not one per gauge.
    assert warehouse.measurements == 1
    assert measured["resident_fraction"] == 0.25
    component, facts = warehouse.writes[0]
    assert component == "cache_residency"
    assert facts["processed_rows"] == 5
    assert facts["caught_up"] == 1
    assert facts["last_error"] == ""
    assert facts["last_success_at"].tzinfo is UTC
    # 86% of a cold scoped lexical leg's reads are timeline heap pages
    # (2026-11-11), so the heap's residency is published beside the indexes'.
    component, facts = warehouse.writes[1]
    assert component == "timeline_heap_residency"
    assert facts["resident_bytes"] == 800 and facts["total_bytes"] == 8_000
    assert facts["resident_fraction"] == 0.1
    assert facts["last_error"] == ""


def test_a_failed_residency_snapshot_marks_the_heap_gauge_and_raises_for_the_index_gauge() -> None:
    """One snapshot feeds both gauges, so a failure must reach both rows.

    The callers record the index row's error from the raised exception; the
    heap row is marked here so neither gauge keeps a stale success.
    """

    class Warehouse:
        def __init__(self) -> None:
            self.writes = []

        def measure_search_residency(self):
            raise RuntimeError("pg_buffercache extension is not installed")

        def write_search_health(self, component, **facts):
            self.writes.append((component, facts))

    warehouse = Warehouse()
    with pytest.raises(RuntimeError, match="pg_buffercache"):
        record_search_cache_residency(warehouse)

    assert [component for component, _ in warehouse.writes] == ["timeline_heap_residency"]
    assert "pg_buffercache" in warehouse.writes[0][1]["last_error"]


def test_timeline_heap_residency_is_measured_and_shown_beside_the_indexes(
    warehouse: PostgresWarehouse,
) -> None:
    _provision(warehouse)
    warehouse.ensure_pipeline_health_tables()
    measured = warehouse.measure_search_residency()["timeline_heap"]
    assert measured["total_bytes"] >= 0
    assert 0.0 <= measured["resident_fraction"] <= 1.0
    warehouse.write_search_health(
        "timeline_heap_residency",
        caught_up=1,
        pending_count=0,
        processed_rows=1,
        resident_bytes=measured["resident_bytes"],
        total_bytes=measured["total_bytes"],
        resident_fraction=measured["resident_fraction"],
        last_success_at=datetime.now(tz=UTC),
        last_error="",
    )
    row = warehouse._query_dicts(
        "SELECT * FROM @marts_search_health WHERE component = 'timeline_heap_residency'"
    )[0]
    # The test heap is whatever the cache holds: the view judges the floor.
    floor = TIMELINE_HEAP_RESIDENCY_FLOOR
    assert row["status"] == ("ok" if measured["resident_fraction"] >= floor else "attention")


def test_should_rewarm_only_when_cold_and_not_recently_warmed() -> None:
    # After the 2026-09-14..16 index-definition flap thrashed ~57 TB through
    # the page cache, residency sat at 10% for three days with nothing to
    # restore it: prewarm fires only on a signature / restart / relfilenode
    # change, and none of those had happened. A cold cache with no identity
    # change is exactly the case this guard exists for.
    now = datetime(2026, 9, 19, 12, 0, tzinfo=UTC)
    long_ago = now - timedelta(days=3)
    assert should_rewarm_search_indexes(resident_fraction=0.10, last_prewarmed_at=long_ago, now=now)
    # Warm enough: leave it alone.
    assert not should_rewarm_search_indexes(resident_fraction=0.40, last_prewarmed_at=long_ago, now=now)
    # Cold but warmed recently: a forced warm that did not stick is not
    # repeated every five minutes -- the cache is being evicted by
    # something else, and re-reading 20 GB on each tick would be that thing.
    assert not should_rewarm_search_indexes(
        resident_fraction=0.10, last_prewarmed_at=now - timedelta(hours=2), now=now
    )
    # Unmeasured residency (no pg_buffercache) never triggers a warm.
    assert not should_rewarm_search_indexes(resident_fraction=-1, last_prewarmed_at=long_ago, now=now)


def test_a_cold_cache_is_rewarmed_within_the_working_day() -> None:
    # 2026-11-11: the warm at 07:52 had decayed to 13% residency by 19:12,
    # and searches spent the afternoon at p50 4-9 s on read wait while the
    # 24-hour guard waited for the next morning. The largest evictor (the
    # timeline sidebar's 37 GB scan, ~95 GB a day) is gone; four ~20 GB warms
    # a day cost less than it did, and restore the cache the same day.
    now = datetime(2026, 11, 11, 19, 12, tzinfo=UTC)
    assert should_rewarm_search_indexes(
        resident_fraction=0.13, last_prewarmed_at=now - timedelta(hours=7), now=now
    )
    assert not should_rewarm_search_indexes(
        resident_fraction=0.13, last_prewarmed_at=now - timedelta(hours=5), now=now
    )


def test_the_heap_warm_runs_only_inside_the_full_search_cache_warm() -> None:
    """No separate heap re-warm: under search load it held ~10 minutes.

    Production 2026-11-12: the attention heap read 16.5% of the timeline
    heap in shared buffers right after a warm at 02:46Z, and 3.4% at
    02:55:51Z, after an agent's ~30 scoped searches pulled the index
    residency from 0.117 to 0.494. HNSW pages with higher usage counts
    displaced the heap pages the warm had loaded once. An hourly heap warm
    would buy about ten warm minutes an hour for up to 134 GB/day of reads,
    so the heap is warmed only with the indexes (deploy, restart, REINDEX,
    the six-hourly cold-index guard). Memory is the fix for the rest.
    """
    import inspect

    import personal_data_warehouse.defs.search_index as search_index_defs
    import personal_data_warehouse.search_index as search_index_module

    assert "warm_attention_heap" not in inspect.getsource(search_index_defs)
    assert "warm_attention_heap" not in inspect.getsource(search_index_module)
    assert "self.warm_attention_heap()" in inspect.getsource(
        PostgresWarehouse.prewarm_search_indexes_if_needed
    )


def test_rewarm_forces_a_prewarm_when_cold_and_records_why() -> None:
    class Warehouse:
        def __init__(self, prewarmed_at):
            self.prewarmed_at = prewarmed_at
            self.forced = []

        def search_prewarmed_at(self):
            return self.prewarmed_at

        def prewarm_search_indexes_if_needed(self, *, force=False):
            self.forced.append(force)
            return {"warmed": True, "reason": "forced", "blocks": 123}

    now = datetime(2026, 9, 19, 12, 0, tzinfo=UTC)
    cold = Warehouse(now - timedelta(days=3))
    result = rewarm_search_indexes_if_cold(cold, {"resident_fraction": 0.10}, now=now)
    assert cold.forced == [True]
    assert result["warmed"] is True and result["blocks"] == 123

    warm = Warehouse(now - timedelta(days=3))
    result = rewarm_search_indexes_if_cold(warm, {"resident_fraction": 0.5}, now=now)
    assert warm.forced == []
    assert result["warmed"] is False and "resident" in result["reason"]

    recent = Warehouse(now - timedelta(hours=1))
    result = rewarm_search_indexes_if_cold(recent, {"resident_fraction": 0.10}, now=now)
    assert recent.forced == []
    assert "recently" in result["reason"]


def test_search_prewarmed_at_is_the_epoch_until_a_warm_is_recorded(warehouse: PostgresWarehouse) -> None:
    _provision(warehouse)
    first = warehouse.search_prewarmed_at()
    assert first.tzinfo is not None
    assert first.year == 1970
    warehouse._command("UPDATE @search_schema_state SET prewarmed_at = now() WHERE id = 1")
    assert warehouse.search_prewarmed_at().year >= 2026


def test_embedding_runner_resumes_a_bounded_backfill_across_runs(
    warehouse: PostgresWarehouse,
) -> None:
    """A run that stops at its limit leaves a cursor the next run continues from."""

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    warehouse._set_search_path()
    # One chat window per hour, so four texts two hours apart are four
    # distinct chunks rather than one window holding all of them.
    for i in range(4):
        _seed_slack(warehouse, [f"token{i} unique text number {i}"], start_minute=120 * i)
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    # Age every chunk out of the fresh window so the backfill has to do it.
    warehouse._command(
        "UPDATE @search_chunks SET built_at = now() - interval '3 days'"
    )
    client = _FakeEmbeddingClient()
    runner = SearchEmbeddingRunner(warehouse, client)
    total = warehouse._query("SELECT count(DISTINCT text_sha256) FROM @search_chunks")[0][0]
    assert total >= 2

    first = runner.run(limit=1)
    assert first.embedded == 1 and not first.caught_up
    assert _embed_state(warehouse)[4] == "running"

    embedded = first.embedded
    for _ in range(total + 2):
        stats = runner.run(limit=1)
        embedded += stats.embedded
        if stats.caught_up:
            break
    assert stats.caught_up
    assert embedded == total
    assert _embed_state(warehouse)[4] == "done"
    rows = warehouse._query(
        "SELECT count(*) FROM @search_chunk_embeddings WHERE model = 'fake-model'"
    )
    assert rows[0][0] == total


def test_bm25_index_probe_covers_every_timeline_bm25_index(warehouse: PostgresWarehouse) -> None:
    """A corrupt BM25 index must show up as a health fact, so the probe has
    to read every index the search functions pin by name."""

    from personal_data_warehouse.postgres import POSTGRES_INDEXES

    declared = {
        spec.name for spec in POSTGRES_INDEXES
        if spec.table == "timeline_events" and spec.requires_pg_textsearch
    }
    assert set(warehouse.bm25_timeline_index_names()) == declared
    assert len(declared) >= 4

    _provision(warehouse)
    warehouse.ensure_pipeline_health_tables()
    warehouse._set_search_path()
    _seed_slack(warehouse, ["alpha bravo charlie"])
    _sync_timeline(warehouse)
    probe = warehouse.probe_bm25_indexes()
    assert probe, "no BM25 index existed to probe"
    assert all(err == "" for err in probe.values()), probe
    warehouse.write_search_health("bm25_indexes", caught_up=1, processed_rows=len(probe))
    rows = warehouse._query("SELECT status FROM @marts_search_health WHERE component = 'bm25_indexes'")
    assert rows and rows[0][0] == "ok"


def test_bm25_index_probe_reads_every_bm25_index_in_the_warehouse(warehouse: PostgresWarehouse) -> None:
    """Not just the timeline's. On 2026-10-06 a retired BM25 index on
    ops.upstream_mutation_requests had been corrupt for a day (every
    autovacuum of the table failed) while the probe, which only knew the
    timeline's four, read `ok`. Any BM25 index that exists is maintained on
    every write and can break the table it sits on, so every one is read."""

    _provision(warehouse)
    warehouse._set_search_path()
    _seed_slack(warehouse, ["alpha bravo charlie"])
    _sync_timeline(warehouse, adapters=[adapter_by_name("slack_message")])
    warehouse._command(
        "INSERT INTO @upstream_mutation_requests (id, title) VALUES ('r1', 'order the budget meeting')"
    )
    warehouse._command(
        "CREATE INDEX stray_requests_title_bm25_idx ON @upstream_mutation_requests "
        "USING bm25 (title) WITH (text_config='english')"
    )

    probe = warehouse.probe_bm25_indexes()

    assert "stray_requests_title_bm25_idx" in probe
    assert set(warehouse.bm25_timeline_index_names()) <= set(probe)
    assert all(err == "" for err in probe.values()), probe


def test_parse_bm25_index_summary_reads_live_pages_and_segments() -> None:
    """The live bytes of a pg_textsearch index are in its segment summary.

    ``pg_relation_size`` is not: on 2026-09-20 the global BM25 index was
    13.4 GB on disk with 6.4 GB of live segments, a day after a plain REINDEX
    had left it at 6.36 GB -- spill and merge park displaced pages for
    deferred reclaim and never truncate the file, and every prewarm read all
    13.4 GB. The summary is the only place the live size is stated.
    """
    from personal_data_warehouse.postgres import parse_bm25_index_summary

    summary = (
        "Index: timeline.timeline_events_search_text_bm25_idx\n\n"
        "Segments:\n"
        "  L0 Segment 1: block=1488, pages=54, size=0.4MB, terms=5824, docs=1284\n"
        "  L2 Segment 3: block=957, pages=816577, size=6379.5MB, terms=20586157, docs=61465415\n"
        "  Total: 12 segments, 820723 pages (6411.9MB), 20850186 terms, 61519180 docs\n\n"
        "Index Size:\n  on-disk: 13429399552 bytes\n"
    )
    parsed = parse_bm25_index_summary(summary)
    assert parsed == {"segments": 12, "live_pages": 820723, "live_bytes": 820723 * 8192}
    assert parse_bm25_index_summary("garbage") is None
    # Everything still in the memtable: a summary, but nothing displaced yet.
    assert parse_bm25_index_summary("Index: x\n\nSegments:\n") == {
        "segments": 0, "live_pages": None, "live_bytes": None,
    }


def test_bm25_index_bloat_is_a_search_health_row(warehouse: PostgresWarehouse) -> None:
    from personal_data_warehouse.search_index import record_bm25_index_bloat

    _provision(warehouse)
    warehouse.ensure_pipeline_health_tables()
    warehouse._set_search_path()
    _seed_slack(warehouse, ["alpha bravo charlie"])
    _sync_timeline(warehouse, adapters=[adapter_by_name("slack_message")])

    measured = record_bm25_index_bloat(warehouse)
    assert measured["index_count"] >= 4
    assert measured["on_disk_bytes"] > 0
    assert 0 < measured["live_fraction"] <= 1.0
    rows = warehouse._query(
        "SELECT status, total_bytes, resident_bytes, resident_fraction "
        "FROM @marts_search_health WHERE component = 'bm25_index_bloat'"
    )
    assert rows and rows[0][0] == "ok"
    assert rows[0][1] == measured["on_disk_bytes"]
    assert rows[0][2] == measured["live_bytes"]

    # More than a third of the file dead is the 2026-09-20 shape and reads attention.
    warehouse.write_search_health(
        "bm25_index_bloat",
        caught_up=1,
        processed_rows=4,
        resident_bytes=6_400_000_000,
        total_bytes=13_400_000_000,
        resident_fraction=6.4 / 13.4,
        last_success_at=datetime.now(tz=UTC),
    )
    rows = warehouse._query("SELECT status FROM @marts_search_health WHERE component = 'bm25_index_bloat'")
    assert rows[0][0] == "attention"




def test_ensure_takes_no_exclusive_lock_once_the_columns_exist(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`ADD COLUMN IF NOT EXISTS` still queues for an ACCESS EXCLUSIVE lock when
    the column exists. On 2026-10-03 a REINDEX CONCURRENTLY of the HNSW index
    held SHARE UPDATE EXCLUSIVE on chunk_embeddings; the embeddings worker's
    every-ten-minutes ensure queued its no-op ALTER behind it, every reader of
    the table queued behind the ALTER, and the hybrid search semantic leg timed
    out for ~19 minutes. An ensure that changes nothing must issue no ALTER."""
    warehouse.ensure_search_index_tables()
    statements: list[str] = []
    original = warehouse._command

    def record(sql, *args, **kwargs):
        statements.append(str(sql))
        return original(sql, *args, **kwargs)

    monkeypatch.setattr(warehouse, "_command", record)
    warehouse.ensure_search_index_tables()
    alters = [s for s in statements if "ALTER TABLE" in s.upper()]
    assert alters == [], alters


# --- per-chunk search vectors (the semantic leg's read surface) --------------


def _vector_rows(wh: PostgresWarehouse) -> dict[str, tuple]:
    return {
        row[0]: tuple(row[1:])
        for row in wh._query(
            "SELECT v.chunk_id, v.tableoid::regclass::text, v.adapter, v.event_id,"
            " v.occurred_at, v.model"
            " FROM @search_chunk_vectors v ORDER BY v.chunk_id"
        )
    }


def _insert_chunk(
    wh: PostgresWarehouse, chunk_id: str, adapter: str, sha: str, occurred_at: datetime
) -> None:
    wh._command(
        "INSERT INTO @search_chunks (chunk_id, anchor, adapter, event_id, source, context,"
        " occurred_at, chunk_index, text, text_sha256, char_count, built_at)"
        " VALUES (%s, %s, %s, %s, 'x', '', %s, 0, 'text', %s, 4, now())",
        (chunk_id, chunk_id, adapter, f"{chunk_id}-event", occurred_at, sha),
    )


def _insert_embedding(
    wh: PostgresWarehouse, sha: str, model: str = "fake-model", *, axis: float = 0.0
) -> None:
    vector = vector_literal([1.0, axis] + [0.0] * (SEARCH_EMBEDDING_DIMENSIONS - 2))
    wh._command(
        "INSERT INTO @search_chunk_embeddings (text_sha256, model, token_count, embedded_at, embedding)"
        f" VALUES (%s, %s, 1, now(), %s::public.halfvec({SEARCH_EMBEDDING_DIMENSIONS}))",
        (sha, model, vector),
    )


def test_chunk_vectors_follow_chunk_and_embedding_writes(warehouse: PostgresWarehouse) -> None:
    """Every (chunk, vector) pair has exactly one row, in its adapter's partition.

    The semantic leg filters on adapter and occurred_at while it scans vectors,
    so those columns must be on the vector row and must follow the chunk.
    """

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    ts = datetime(2026, 6, 2, 12, tzinfo=UTC)

    _insert_chunk(warehouse, "gmail_email|a#0", "gmail_email", "sha-1", ts)
    assert _vector_rows(warehouse) == {}, "no vector exists for the text yet"

    _insert_embedding(warehouse, "sha-1")
    rows = _vector_rows(warehouse)
    assert set(rows) == {"gmail_email|a#0"}
    partition, adapter, event_id, occurred_at, model = rows["gmail_email|a#0"]
    assert partition.endswith("chunk_vectors_gmail")
    assert (adapter, event_id, occurred_at, model) == (
        "gmail_email", "gmail_email|a#0-event", ts, "fake-model"
    )

    # A chunk whose text is already embedded gets its vector immediately.
    _insert_chunk(warehouse, "slack_file|b#0", "slack_file", "sha-1", ts)
    _insert_chunk(warehouse, "voice_memo|c#0", "voice_memo", "sha-1", ts)
    rows = _vector_rows(warehouse)
    assert rows["slack_file|b#0"][0].endswith("chunk_vectors_slack_file")
    assert rows["voice_memo|c#0"][0].endswith("chunk_vectors_other")

    # A moved event time follows; changed text drops the stale vector until
    # the new text is embedded.
    later = ts + timedelta(days=3)
    warehouse._command(
        "UPDATE @search_chunks SET occurred_at = %s WHERE chunk_id = 'voice_memo|c#0'", (later,)
    )
    assert _vector_rows(warehouse)["voice_memo|c#0"][3] == later
    warehouse._command(
        "UPDATE @search_chunks SET text_sha256 = 'sha-2' WHERE chunk_id = 'gmail_email|a#0'"
    )
    assert "gmail_email|a#0" not in _vector_rows(warehouse)
    _insert_embedding(warehouse, "sha-2")
    assert "gmail_email|a#0" in _vector_rows(warehouse)

    warehouse._command("DELETE FROM @search_chunks WHERE chunk_id = 'slack_file|b#0'")
    assert set(_vector_rows(warehouse)) == {"gmail_email|a#0", "voice_memo|c#0"}

    warehouse._command("DELETE FROM @search_chunk_embeddings WHERE text_sha256 = 'sha-1'")
    assert set(_vector_rows(warehouse)) == {"gmail_email|a#0"}


def test_rebuilding_an_unchanged_anchor_does_not_rewrite_its_vectors(
    warehouse: PostgresWarehouse,
) -> None:
    """A timeline re-walk re-chunks millions of unchanged events.

    Each rewritten vector row is an HNSW insert, so an anchor whose chunks
    come back identical must leave its vector rows physically untouched.
    """

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    warehouse._set_search_path()
    _seed_slack(warehouse, ["rewalk alpha", "rewalk bravo"])
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    SearchEmbeddingRunner(warehouse, _FakeEmbeddingClient()).run()
    before = warehouse._query("SELECT chunk_id, ctid::text FROM @search_chunk_vectors ORDER BY 1")
    assert before

    warehouse._command("UPDATE @search_chunk_sync_state SET last_seq = 0 WHERE id = 'timeline'")
    assert SearchChunkBuilder(warehouse).run().rebuilt_anchors > 0

    after = warehouse._query("SELECT chunk_id, ctid::text FROM @search_chunk_vectors ORDER BY 1")
    assert after == before


def test_the_weekly_reconcile_repairs_missing_and_stale_vector_rows(
    warehouse: PostgresWarehouse,
) -> None:
    """A deployment that creates the table finds history already there, and
    a write can bypass triggers. The weekly completeness pass makes the table
    whole without rereading 9.4M chunks every day."""

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    warehouse._set_search_path()
    _seed_slack(warehouse, ["reconcile alpha", "reconcile bravo"])
    _sync_timeline(warehouse)
    SearchChunkBuilder(warehouse).run()
    client = _FakeEmbeddingClient()
    assert SearchEmbeddingRunner(warehouse, client).run().caught_up
    expected = _vector_rows(warehouse)
    assert expected

    missing = next(iter(expected))
    warehouse._command(
        "INSERT INTO @search_chunk_vectors (adapter, chunk_id, model, event_id, occurred_at, embedding)"
        " SELECT 'gmail_email', 'gmail_email|gone#0', model, 'gone', occurred_at, embedding"
        " FROM @search_chunk_vectors LIMIT 1"
    )
    warehouse._command("DELETE FROM @search_chunk_vectors WHERE chunk_id = %s", (missing,))
    rerun = SearchEmbeddingRunner(warehouse, client).run()
    assert rerun.vectors_restored == 0 and rerun.caught_up, "the proof is weekly, not every run"

    warehouse._command(
        "UPDATE @search_chunk_sync_state"
        " SET embed_vectors_checked_at = now() - interval '8 days' WHERE id = 'embeddings'"
    )
    observed: list[tuple[str, str]] = []
    real_query = warehouse._query

    def spying_query(sql, params=None):
        if "@search_chunk_vectors" in sql and "NOT EXISTS" in sql:
            observed.append(
                real_query(
                    "SELECT current_setting('max_parallel_workers_per_gather'),"
                    " current_setting('enable_hashjoin')"
                )[0]
            )
        return real_query(sql, params)

    warehouse._query = spying_query
    try:
        stats = SearchEmbeddingRunner(warehouse, client).run()
    finally:
        del warehouse._query

    # Planned like the orphan probe: no parallel hash join against /dev/shm.
    assert observed == [("0", "off")] * 2
    assert stats.vectors_restored == 1
    assert stats.vectors_removed == 1
    assert stats.caught_up
    assert _vector_rows(warehouse) == expected


@pytest.mark.parametrize("exact_slice_rows", [1_000_000, 0], ids=["exact-route", "hnsw-route"])
def test_semantic_leg_scopes_by_source_and_time_on_both_routes(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch, exact_slice_rows: int
) -> None:
    """A scoped semantic search returns only in-scope chunks, nearest first,
    whether the router scans the slice exactly or walks the partition graphs."""

    from personal_data_warehouse import search_functions

    monkeypatch.setattr(search_functions, "SEARCH_VECTOR_EXACT_SLICE_ROWS", exact_slice_rows)
    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    old = datetime(2026, 1, 5, tzinfo=UTC)
    new = datetime(2026, 7, 5, tzinfo=UTC)
    chunks = [
        ("gmail_email|near-old#0", "gmail_email", old, 0.0),
        ("gmail_email|near-new#0", "gmail_email", new, 0.1),
        ("gmail_email|far-new#0", "gmail_email", new, 3.0),
        ("slack_file|near-new#0", "slack_file", new, 0.0),
        ("voice_memo|near-new#0", "voice_memo", new, 0.0),
    ]
    for chunk_id, adapter, ts, axis in chunks:
        _insert_chunk(warehouse, chunk_id, adapter, f"sha-{chunk_id}", ts)
        _insert_embedding(warehouse, f"sha-{chunk_id}", axis=axis)
    warehouse._command("DELETE FROM @search_schema_state")
    warehouse._ensure_search_views_if_possible()
    query = vector_literal([1.0] + [0.0] * (SEARCH_EMBEDDING_DIMENSIONS - 1))

    def refs(sources: list[str] | None, since: datetime | None) -> list[str]:
        return [
            row[0]
            for row in warehouse._query(
                "SELECT ref FROM @search_hybrid_semantic(%s, 'fake-model', 10, %s, %s)"
                " ORDER BY best",
                (query, sources, since),
            )
        ]

    assert refs(["gmail"], None) == [
        "gmail_email:gmail_email|near-old#0-event",
        "gmail_email:gmail_email|near-new#0-event",
        "gmail_email:gmail_email|far-new#0-event",
    ]
    assert refs(["gmail"], new) == [
        "gmail_email:gmail_email|near-new#0-event",
        "gmail_email:gmail_email|far-new#0-event",
    ]
    assert refs(["slack_file"], new) == ["slack_file:slack_file|near-new#0-event"]
    assert refs(None, new) and all(
        not ref.endswith("near-old#0-event") for ref in refs(None, new)
    )
    assert len(refs(None, None)) == len(chunks)
    # gmail is wholly in scope (a graph walk), the default partition only in
    # part (an exact scan of voice memos): both branches merge by distance.
    mixed = refs(["gmail", "transcript"], None)
    assert set(mixed[:2]) == {  # both at distance 0
        "gmail_email:gmail_email|near-old#0-event",
        "voice_memo:voice_memo|near-new#0-event",
    }
    assert mixed[2:] == [
        "gmail_email:gmail_email|near-new#0-event",
        "gmail_email:gmail_email|far-new#0-event",
    ]


def test_the_semantic_leg_walks_its_partition_graphs_on_parallel_workers(
    warehouse: PostgresWarehouse,
) -> None:
    """Contract C6: a graph walk is a chain of synchronous page reads, and
    walking four of them one after another in one backend made the unscoped
    semantic leg cost their sum (6.47 s cold on production, 2026-11-11, with
    27 idle cores). The walks must run as the children of one Parallel Append,
    each on its own process, and return exactly what the serial walks did.

    Every partition holds more rows than pgvector's default hnsw.ef_search
    (40), so a worker that did not inherit the leg's hnsw.* settings would cut
    its walk short; all of them must come back."""

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    ts = datetime(2026, 7, 5, tzinfo=UTC)
    per_partition = 45
    chunks = [
        (f"{adapter}|{'near' if i == 0 else f'n{i}'}#0", adapter, 0.05 * i)
        for adapter in ("gmail_email", "slack_message", "slack_file", "voice_memo")
        for i in range(per_partition)
    ]
    for chunk_id, adapter, axis in chunks:
        _insert_chunk(warehouse, chunk_id, adapter, f"sha-{chunk_id}", ts)
        _insert_embedding(warehouse, f"sha-{chunk_id}", axis=axis)
    warehouse._command("DELETE FROM @search_schema_state")
    warehouse._ensure_search_views_if_possible()
    query = vector_literal([1.0] + [0.0] * (SEARCH_EMBEDDING_DIMENSIONS - 1))

    connection = warehouse._connection
    warehouse._command("LOAD 'auto_explain'")
    warehouse._command("SET auto_explain.log_min_duration = 0")
    warehouse._command("SET auto_explain.log_analyze = on")
    warehouse._command("SET auto_explain.log_nested_statements = on")
    warehouse._command("SET client_min_messages = log")
    del connection.notices[:]
    try:
        with connection.cursor() as session, reserved_parallel_workers(session):
            rows = warehouse._query(
                "SELECT ref, best FROM @search_hybrid_semantic(%s, 'fake-model', 10, NULL, NULL)"
                " ORDER BY best",
                (query,),
            )
        plans = "".join(connection.notices)
    finally:
        warehouse._command("RESET client_min_messages")
        warehouse._command("RESET auto_explain.log_min_duration")

    assert "Parallel Append" in plans, plans
    assert plans.count("Function Scan on search_hybrid_semantic_walk") == 4, plans
    launched = [int(n) for n in re.findall(r"Workers Launched: (\d+)", plans)]
    assert launched and max(launched) >= 1, plans

    warehouse._command("SET hnsw.ef_search = 400")
    try:
        serial = warehouse._query(
            " UNION ALL ".join(
                f"SELECT * FROM @search_hybrid_semantic_walk({part}, 'fake-model', NULL, NULL,"
                " %s::public.halfvec, 400)"
                for part in range(1, 5)
            ),
            (query,) * 4,
        )
    finally:
        warehouse._command("RESET hnsw.ef_search")
    assert len(serial) == len(chunks)
    assert len(rows) == len(chunks), "a walk on a worker stopped at the default ef_search"
    nearest_first = [f"{adapter}:{chunk_id}-event" for chunk_id, adapter, _ in chunks]
    assert {ref for ref, _ in rows} == set(nearest_first)
    assert {ref for ref, best in rows if best <= 4} == {
        ref for ref in nearest_first if "|near#" in ref
    }


def test_a_chunk_and_its_first_vector_committing_together_still_meet(
    warehouse: PostgresWarehouse,
) -> None:
    """Without serialization each trigger misses the other's uncommitted row
    and the chunk never gets a vector row until the weekly reconcile."""

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    other = PostgresWarehouse(_postgres_url(), schema=warehouse._schema)
    try:
        warehouse._command("BEGIN")
        _insert_chunk(
            warehouse, "gmail_email|race#0", "gmail_email", "sha-race", datetime(2026, 6, 1, tzinfo=UTC)
        )
        writer = threading.Thread(target=_insert_embedding, args=(other, "sha-race"))
        writer.start()
        assert waits_for_a_lock(writer), "the embedding trigger must wait for the open chunk write"
        warehouse._command("COMMIT")
        writer.join(timeout=30)
        assert not writer.is_alive()
    finally:
        other.close()
    assert "gmail_email|race#0" in _vector_rows(warehouse)


def test_the_retired_global_graph_is_dropped_only_after_the_semantic_function_moves(
    warehouse: PostgresWarehouse,
) -> None:
    """Dropping the old HNSW first would leave the previous semantic function
    sorting every embedding without an index until the new one is created."""

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    warehouse._command(
        "CREATE INDEX search_chunk_embeddings_hnsw_idx ON @search_chunk_embeddings"
        " USING hnsw (embedding public.halfvec_cosine_ops)"
    )
    warehouse._command("DELETE FROM @search_schema_state")
    statements: list[str] = []
    real_command = warehouse._command
    real_raw = warehouse._raw_command

    def spy(sql, params=None):
        statements.append(sql)
        return real_command(sql, params)

    def raw_spy(sql, *args, **kwargs):
        statements.append(sql)
        return real_raw(sql, *args, **kwargs)

    warehouse._command = spy
    warehouse._raw_command = raw_spy
    try:
        warehouse.ensure_search_index_tables()
    finally:
        del warehouse._command
        del warehouse._raw_command

    created = next(
        i for i, sql in enumerate(statements)
        if "CREATE OR REPLACE FUNCTION @search_hybrid_semantic(" in sql
    )
    dropped = next(
        i for i, sql in enumerate(statements)
        if "DROP INDEX" in sql and "search_chunk_embeddings_hnsw_idx" in sql
    )
    assert created < dropped
    assert not warehouse._index_exists("search_chunk_embeddings_hnsw_idx")


def test_vector_partitions_carry_no_parallel_workers_reloption(
    warehouse: PostgresWarehouse,
) -> None:
    """CREATE INDEX honours a table's parallel_workers, and a parallel HNSW
    build asks for maintenance_work_mem of /dev/shm: with it set to 8, CI's
    64 MB /dev/shm ran out under the suite and production's 2 GB builds
    would exceed its 1 GB. Worker counts belong to the search statement."""

    _provision(warehouse)
    if not _pgvector_usable(warehouse):
        pytest.skip("pgvector is not installed on this Postgres host")
    rows = warehouse._query(
        "SELECT c.relname, c.reloptions FROM pg_inherits i"
        " JOIN pg_class c ON c.oid = i.inhrelid"
        " WHERE i.inhparent = %s::regclass",
        (warehouse.sql_relation("search_chunk_vectors"),),
    )
    assert len(rows) == 4
    assert all(not options for _, options in rows), rows
