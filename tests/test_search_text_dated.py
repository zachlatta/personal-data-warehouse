"""timeline.search_text() with a short date filter.

A date filter that keeps few rows is answered by reading and scoring those
rows, not by walking the BM25 index through the whole history and throwing
nearly every row away. The hits and their scores must be the ones the
index-ordered path returns; that path still runs when the filter keeps more
than the SEARCH_TEXT_DATED_SLICE_* ceilings allow. The order is that of the
reported scores, checked against the ranking rule computed in the test.
"""

from __future__ import annotations

import json
import re
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import pytest

from personal_data_warehouse import search_functions
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.timeline import TIMELINE_ADAPTERS
from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.local_test_runtime import provisions_template
from tests.test_postgres_warehouse import _pg_textsearch_usable, _postgres_url
from tests.warehouse_setup import provision_every_table

NOW = datetime(2026, 5, 20, 12, tzinfo=UTC)
SHORT = NOW - timedelta(days=2)
WIDE = NOW - timedelta(days=400)
SCORED_CHARS = search_functions.SEARCH_TEXT_SCORE_SCAN_CHARS
GIANT = SCORED_CHARS + 5_000
OLD_ROWS = 3_000


@dataclass
class Doc:
    adapter: str
    source: str
    text: str
    priority: str
    age: timedelta = timedelta(hours=1)
    metadata: dict = field(default_factory=dict)
    event_id: str = ""


def _words(hits: int, length: int) -> str:
    return " ".join(["quokka"] * hits + ["filler"] * (length - hits))


def _giant(size: int, head: str = "", tail: str = "") -> str:
    # Long numbers: the size is what counts, and Postgres takes in a few long
    # tokens, with no word to stem, several times faster than many short words.
    word = "7" * 200 + " "
    return head + " " + word * (size // len(word)) + " " + tail


def _recent_docs(giant: int = GIANT) -> dict[str, Doc]:
    """Rows inside the short filter, by event id."""
    docs: dict[str, Doc] = {}
    tiers = ("self", "direct", "cc", "noise", "background")
    streams = (
        ("slack_message", "slack"),
        ("gmail_email", "gmail"),
        ("agent_session_turn", "claude_code"),
        ("agent_session_turn", "muse"),
        ("muse_file", "muse"),
        ("apple_note_revision", "apple_notes"),
    )
    # Every stream in every tier. Lengths are all different, so no two scores tie.
    length = 20
    for stream, (adapter, source) in enumerate(streams):
        for tier, priority in enumerate(tiers):
            for copy in range(3):
                length += 1
                docs[f"r{stream}-{tier}-{copy}"] = Doc(adapter, source, _words(1 + copy, length), priority)
    for tier, priority in enumerate(tiers):
        docs[f"miss-{tier}"] = Doc("slack_message", "slack", "wombat only", priority)
        docs[f"deleted-{tier}"] = Doc("slack_message", "slack", _words(9, 12), priority, metadata={"deleted": True})
        for adapter, source in (("slack_message", "slack"), ("apple_note_revision", "apple_notes")):
            docs[f"giant-head-{adapter}-{tier}"] = Doc(
                adapter, source, _giant(giant, head=_words(5 + tier, 40)), priority
            )
            docs[f"giant-tail-{adapter}-{tier}"] = Doc(adapter, source, _giant(giant, tail="quokka"), priority)
            docs[f"giant-miss-{adapter}-{tier}"] = Doc(adapter, source, _giant(giant, tail="wombat"), priority)
    docs["drive-kept"] = Doc("drive_file", "google_drive", _words(4, 200), "cc")
    docs["drive-trashed"] = Doc("drive_file", "google_drive", _words(4, 201), "cc", metadata={"trashed": True})
    docs["drive-excluded"] = Doc("drive_file", "google_drive", _words(4, 202), "cc", metadata={"excluded": True})
    docs["edge-in"] = Doc("slack_message", "slack", _words(1, 300), "direct", age=NOW - SHORT)
    docs["edge-out"] = Doc(
        "slack_message", "slack", _words(1, 301), "direct", age=NOW - SHORT + timedelta(microseconds=1)
    )
    for event_id, doc in docs.items():
        doc.event_id = event_id
    return docs


def _insert(warehouse: PostgresWarehouse, docs: list[Doc]) -> None:
    warehouse._command(
        """
        INSERT INTO @timeline_events (adapter, event_id, source, kind, occurred_at, source_table,
                                     search_text, priority, metadata, actor, title, snippet, context)
        SELECT u.adapter, u.event_id, u.source, 'k', u.occurred_at, 'x', u.text,
               u.priority::@timeline_priority, u.metadata::jsonb, 'a', 't', 's', 'c'
        FROM unnest(%s::text[], %s::text[], %s::text[], %s::timestamptz[], %s::text[], %s::text[], %s::text[])
             AS u(adapter, event_id, source, occurred_at, text, priority, metadata)
        """,
        (
            [d.adapter for d in docs],
            [d.event_id for d in docs],
            [d.source for d in docs],
            [NOW - d.age for d in docs],
            [d.text for d in docs],
            [d.priority for d in docs],
            [json.dumps(d.metadata) for d in docs],
        ),
    )


@pytest.fixture()
def warehouse():
    wh = open_test_warehouse(_postgres_url())
    try:
        if not _pg_textsearch_usable(wh):
            pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")
        provision_every_table(wh)
        wh._set_search_path()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


@pytest.fixture()
def seeded():
    """A database cloned with _provision_history's rows in it."""
    wh = open_test_warehouse(_postgres_url())
    try:
        if not _pg_textsearch_usable(wh):
            pytest.skip("pg_textsearch is not installed/preloaded on this Postgres host")
        _provision_history(wh)
        wh._set_search_path()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


@provisions_template
def _provision_history(warehouse: PostgresWarehouse) -> None:
    """Every table, a long history that matches better than anything recent, and a short recent slice.

    The rows come from this module's constants alone, so a clone of them is as
    good as a fresh build (docs/agents/test-runner.md).
    """
    provision_every_table(warehouse)
    warehouse._set_search_path()
    old = [
        Doc(
            *(("slack_message", "slack") if n % 2 else ("gmail_email", "gmail")),
            text=_words(3, 4 + n % 9),
            priority=("self", "direct", "cc", "noise", "background")[n % 5],
            age=timedelta(days=30, minutes=n),
            event_id=f"old-{n}",
        )
        for n in range(OLD_ROWS)
    ]
    old += [
        Doc(
            "apple_note_revision",
            "apple_notes",
            _words(3, 4 + n % 9),
            "self",
            age=timedelta(days=30, minutes=n),
            event_id=f"oldnote-{n}",
        )
        for n in range(200)
    ]
    _insert(warehouse, old)
    _insert(warehouse, list(_recent_docs().values()))


def _set_cap(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch, cap: int, text_bytes: int = 1_000_000_000
) -> None:
    """Rebuild search_text() with these ceilings. Cap 0 sends every dated search down the index-ordered path."""
    monkeypatch.setattr(search_functions, "SEARCH_TEXT_DATED_SLICE_CAP", cap)
    monkeypatch.setattr(search_functions, "SEARCH_TEXT_DATED_SLICE_BYTES", text_bytes)
    warehouse._ensure_search_text_function()
    warehouse._set_search_path()


def _search(
    warehouse: PostgresWarehouse,
    since: datetime | None,
    *,
    query: str = "quokka",
    limit: int = 200,
    sources: list[str] | None = None,
    priorities: list[str] | None = None,
) -> list[tuple]:
    """Whole hits in the order returned: ref, score, tier, source, subsource and the preview."""
    return warehouse._query(
        "SELECT ref, score, priority, source, subsource, occurred_at, md5(text) "
        "FROM @search_text(%s, %s, %s::text[], %s::timestamptz, %s::text[])",
        (query, limit, sources, since, priorities),
    )


SCOPES = {
    "all": None,
    "attention": ["self", "direct", "cc"],
    "one-attention-tier": ["direct"],
    "agent-work": ["self", "background"],
    "one-agent-work-tier": ["background"],
    "custom-mix": ["self", "noise"],
}
# Case name -> the `sources` tokens it searches; TOKEN_ADAPTERS is the seeded adapter of each.
SOURCES = {
    "any-source": None,
    "gmail": ["gmail"],
    "slack": ["slack"],
    "agent-sessions": ["agent_session"],
    "muse-files": ["muse_file"],
    "notes": ["note"],
    "drive": ["google_drive"],
    "two-sources": ["slack", "note"],
}
TOKEN_ADAPTERS = {
    "gmail": "gmail_email",
    "slack": "slack_message",
    "agent_session": "agent_session_turn",
    "muse_file": "muse_file",
    "note": "apple_note_revision",
    "google_drive": "drive_file",
}


def _expected_refs(sources: list[str] | None, priorities: list[str] | None, since: datetime = SHORT) -> set[str]:
    adapters = None if sources is None else {TOKEN_ADAPTERS[token] for token in sources}
    return {
        f"{doc.adapter}:{doc.event_id}"
        for doc in _recent_docs().values()
        if "quokka" in doc.text
        and not doc.metadata
        and doc.age <= NOW - since
        and (adapters is None or doc.adapter in adapters)
        and (priorities is None or doc.priority in priorities)
    }


@dataclass(frozen=True)
class Scored:
    """One matching row of the slice, scored by the test and not by search_text()."""

    ref: str
    token: str
    part: int
    score: float
    priority: str


ADAPTER_TOKENS = {adapter: token for token, adapters, _ in search_functions.SEARCH_SOURCE_DEFS for adapter in adapters}
FLOOR = search_functions.SEARCH_TEXT_SOURCE_FLOOR


def _index_set(priorities: list[str] | None) -> list[tuple[str, str]]:
    """(index, predicate) of each partition this tier scope reads; the low-volume one is last."""
    tiers = set(priorities or ["every tier"])
    attention, agent_work = {"self", "direct", "cc"}, {"self", "background"}
    if tiers <= attention:
        name, literal = "attention_", f" AND t.priority IN ({search_functions.SEARCH_TEXT_ATTENTION_PRIORITIES_SQL})"
    elif tiers <= agent_work:
        name, literal = "agent_work_", f" AND t.priority IN ({search_functions.SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL})"
    else:
        name, literal = "", ""
    low = f"t.adapter IN ({search_functions.SEARCH_TEXT_LOW_VOLUME_ADAPTERS_SQL})"
    shards = [
        (
            f"timeline_events_search_text_bm25_{name}shard{shard}_idx",
            f"NOT {low} AND {search_functions.search_text_pool_shard_sql('t.event_id', shard)}{literal}",
        )
        for shard in range(search_functions.SEARCH_TEXT_POOL_SHARDS)
    ]
    return [*shards, (f"timeline_events_search_text_bm25_{name}lowvol_idx", low + literal)]


def _in_scope(since: datetime, priorities: list[str] | None, tokens: list[str] | None) -> str:
    where = (
        f"t.occurred_at >= '{since.isoformat()}' AND t.search_text != '' "
        "AND NOT COALESCE((t.metadata->>'deleted')::boolean, false) "
        f"AND {search_functions.SEARCH_DRIVE_EXCLUSION_SQL}"
    )
    if priorities is not None:
        where += f" AND t.priority::text = ANY ('{{{','.join(priorities)}}}')"
    if tokens is not None:
        adapters = ", ".join(f"'{adapter}'" for adapter, token in ADAPTER_TOKENS.items() if token in tokens)
        where += f" AND t.adapter IN ({adapters})"
    return where


def _score_slice(
    warehouse: PostgresWarehouse, since: datetime, priorities: list[str] | None, query: str
) -> list[Scored]:
    """Every match in scope, best first and then by key, from the bare operator over each row."""
    chars = search_functions.SEARCH_TEXT_SCORE_SCAN_CHARS
    rows: list[tuple] = []
    for part, (index, predicate) in enumerate(_index_set(priorities)):
        operator = f"<@> to_bm25query('{query}', '{index}')"
        for adapter, event_id, priority, big, prefix, whole in warehouse._query(
            f"SELECT t.adapter, t.event_id, t.priority::text, octet_length(t.search_text) > {chars}, "
            f"(left(t.search_text, {chars}) {operator})::real, (t.search_text {operator})::real "
            f"FROM @timeline_events t WHERE {_in_scope(since, priorities, None)} AND {predicate}"
        ):
            score = prefix if big else whole
            if big and prefix == 0 and whole < 0:
                score = -1e-9
            if score < 0:
                rows.append((score, adapter, event_id, part, priority))
    return [
        Scored(f"{adapter}:{event_id}", ADAPTER_TOKENS[adapter], part, score, priority)
        for score, adapter, event_id, part, priority in sorted(rows)
    ]


def _floor_then_fill(rows: list[Scored], limit: int) -> list[Scored]:
    """Each source's best rows first, then the best of the rest. `rows` is best first."""
    seen: Counter[str] = Counter()
    floor, fill = [], []
    for row in rows:
        seen[row.token] += 1
        (floor if seen[row.token] <= FLOOR else fill).append(row)
    return (floor + fill)[:limit]


def _index_scan(
    warehouse: PostgresWarehouse,
    since: datetime,
    priorities: list[str] | None,
    tokens: list[str] | None,
    query: str,
    part: int,
    limit: int,
) -> list[str]:
    """The refs one partition's BM25 index scan returns, in the order it returns them."""
    index, predicate = _index_set(priorities)[part]
    return [
        ref
        for (ref,) in warehouse._query(
            "SELECT t.adapter || ':' || t.event_id FROM @timeline_events t "
            f"WHERE {_in_scope(since, priorities, tokens)} AND {predicate} "
            f"ORDER BY t.search_text <@> to_bm25query('{query}', '{index}') LIMIT {limit}"
        )
    ]


def _index_ordered_result(
    scans: dict[tuple[str | None, int], list[str]], by_ref: dict[str, Scored], limit: int
) -> list[Scored]:
    """What the index-ordered path makes of its scans: candidates by scan order, then the score."""

    def best_first(refs: list[str]) -> list[Scored]:
        return sorted((by_ref[ref] for ref in refs), key=lambda row: row.score)

    if None not in {token for token, _ in scans}:
        return _floor_then_fill(best_first([ref for refs in scans.values() for ref in refs]), limit)
    # Unscoped: floor candidates are each part's first rows of a source, fill
    # candidates each part's first other rows, both counted in scan order.
    sizes = Counter(by_ref[ref].token for refs in scans.values() for ref in refs)
    room = max(limit - sum(min(FLOOR, size) for size in sizes.values()), 0)
    floor_candidates: list[str] = []
    fill_candidates: list[str] = []
    for refs in scans.values():
        seen: Counter[str] = Counter()
        rest = []
        for ref in refs:
            seen[by_ref[ref].token] += 1
            (floor_candidates if seen[by_ref[ref].token] <= FLOOR else rest).append(ref)
        fill_candidates += rest[:room]
    floor = _floor_then_fill(best_first(floor_candidates), len(floor_candidates))
    counts: Counter[str] = Counter()
    kept = []
    for row in floor:
        counts[row.token] += 1
        (kept.append(row) if counts[row.token] <= FLOOR else fill_candidates.append(row.ref))
    return (sorted(kept, key=lambda row: row.score) + best_first(fill_candidates))[:limit]


def _unexplained(
    dated: list[Scored], indexed: list[Scored], scans: dict[tuple[str | None, int], list[str]]
) -> list[tuple]:
    """Pairs of one source and one index that the two results order differently for no known reason.

    A row outside a result counts as behind every row in it. Two reasons are
    known: the scores are equal, or the index scan returned the pair against
    the score the operator reports for it.
    """
    end = 1_000_000
    place = {row.ref: at for at, row in enumerate(dated)}
    indexed_place = {row.ref: at for at, row in enumerate(indexed)}
    scan_place = {ref: at for refs in scans.values() for at, ref in enumerate(refs)}
    rows = {row.ref: row for row in dated + indexed}.values()
    bad = []
    for a in rows:
        for b in rows:
            if (a.token, a.part) != (b.token, b.part) or a.score == b.score:
                continue
            swapped = place.get(a.ref, end) < place.get(b.ref, end) and indexed_place.get(
                b.ref, end
            ) < indexed_place.get(a.ref, end)
            scan_disagrees = scan_place.get(b.ref, end) < scan_place.get(a.ref, end)
            if swapped and not (a.score < b.score and scan_disagrees):
                bad.append((a, b))
    return bad


PARITY_SCOPES = (("all", "attention", "one-attention-tier"), ("agent-work", "one-agent-work-tier", "custom-mix"))


def test_the_parity_cases_cover_every_tier_scope() -> None:
    assert sorted(scope for scopes in PARITY_SCOPES for scope in scopes) == sorted(SCOPES)


@pytest.mark.parametrize("scopes", PARITY_SCOPES, ids=["attention-scopes", "other-scopes"])
@pytest.mark.parametrize("query", ["quokka", "quokka filler"])
@pytest.mark.parametrize("since", [SHORT, NOW - timedelta(hours=2)], ids=["two-days", "two-hours"])
def test_a_short_date_filter_returns_the_hits_order_and_scores_of_the_scoring_rule(
    seeded: PostgresWarehouse,
    monkeypatch: pytest.MonkeyPatch,
    since: datetime,
    query: str,
    scopes: tuple[str, ...],
) -> None:
    """Every tier scope with every source scope, against the rule and against the index-ordered path.

    The index-ordered path picks its rows by the index scan's own order, which
    is not always the order of the scores the operator reports, and leaves rows
    of equal score in any order. A dated slice is ranked by the reported score.
    So above the match count both return the same rows, scores and tiers; below
    it the dated path must equal the rule, computed here row by row, and every
    difference between the two paths must be one of those two causes.
    """
    # The rules for huge documents and long previews, scaled down together so
    # that some 860 searches stay quick: a huge document is still longer than
    # the scored prefix, that prefix longer than the preview, and every ordinary
    # document shorter than the prefix. The next test holds the real sizes.
    monkeypatch.setattr(search_functions, "SEARCH_TEXT_SCORE_SCAN_CHARS", 2_500)
    monkeypatch.setattr(search_functions, "SEARCH_TEXT_PREVIEW_CHARS", 2_000)
    recent = _recent_docs(3_000).values()
    small = [doc for doc in recent if doc.event_id.startswith("giant-")]
    assert min(len(doc.text) for doc in small) > 2_500 > max(len(doc.text) for doc in recent if doc not in small)
    seeded._command("DELETE FROM @timeline_events WHERE event_id LIKE 'giant-%%'", ())
    _insert(seeded, small)
    limits = (3, 10, 200)
    cases = [(scope, source, limit) for scope in scopes for source in SOURCES for limit in limits]

    def run() -> dict[tuple, list[tuple]]:
        return {
            (scope, source, limit): _search(
                seeded, since, priorities=SCOPES[scope], sources=SOURCES[source], limit=limit, query=query
            )
            for scope, source, limit in cases
        }

    _set_cap(seeded, monkeypatch, 0)
    indexed_hits = run()
    _set_cap(seeded, monkeypatch, 100_000)
    dated_hits = run()
    assert run() == dated_hits, "the same dated search must return the same order"

    seeded._command("SET enable_sort = off")
    # A row's score does not depend on the source filter, so each tier scope is
    # scored once and every source scope takes its rows from it.
    scored = {scope: _score_slice(seeded, since, SCOPES[scope], query) for scope in scopes}
    tied, reordered = 0, 0
    for scope, source, limit in cases:
        case = (scope, source, limit)
        priorities, tokens = SCOPES[scope], SOURCES[source]
        rows = [row for row in scored[scope] if tokens is None or row.token in tokens]
        by_ref = {row.ref: row for row in rows}
        assert len(rows) < 200
        dated = [by_ref[hit[0]] for hit in dated_hits[case]]
        indexed = [by_ref[hit[0]] for hit in indexed_hits[case]]
        for hits, placed in ((dated_hits[case], dated), (indexed_hits[case], indexed)):
            assert [(hit[1], hit[2]) for hit in hits] == [(row.score, row.priority) for row in placed], case

        # The rule itself: the exact rows in the exact order, ties by key.
        assert dated == _floor_then_fill(rows, limit), case
        # Said again without the reference's order: nothing better was left out.
        for token in {row.token for row in dated}:
            shown = [row for row in dated if row.token == token]
            left_out = [row for row in rows if row.token == token and row not in dated]
            assert not left_out or min(r.score for r in left_out) >= max(r.score for r in shown), case

        if limit == 200:
            # Every hit whole: ref, score, tier, source, subsource, time and preview.
            assert sorted(dated_hits[case]) == sorted(indexed_hits[case]), case
            if query == "quokka":
                assert {row.ref for row in dated} == _expected_refs(tokens, priorities, since), case
            continue
        if dated == indexed:
            continue
        if [row.score for row in dated] == [row.score for row in indexed]:
            tied += 1
        else:
            reordered += 1
        parts = range(len(_index_set(priorities)))
        depth = (*[search_functions.SEARCH_TEXT_POOL_SHARD_DEPTH] * 3, search_functions.SEARCH_TEXT_BROAD_SMALL_POOL)
        scans = {
            (token, part): _index_scan(
                seeded, since, priorities, token and [token], query, part, limit if token else depth[part]
            )
            for token in tokens or [None]
            for part in parts
        }
        # The scans' order, and nothing else, turns the rule into the indexed
        # result. Only rows of equal score may stand in for one another.
        replayed = _index_ordered_result(scans, by_ref, limit)
        assert [row.score for row in replayed] == [row.score for row in indexed], (case, replayed, indexed)
        assert not _unexplained(dated, indexed, scans), (case, _unexplained(dated, indexed, scans))
    # This corpus holds ties and out-of-order scans, so the checks above did run.
    assert tied + reordered
    if query == "quokka" and "agent-work" in scopes:
        assert tied and reordered


def _write_segment(warehouse: PostgresWarehouse, *indexes: str) -> None:
    """Move these indexes' newest rows to a segment, as a full memtable or a killed session does."""
    for index in indexes:
        ((moved,),) = warehouse._query(
            "SELECT bm25_spill_index(c.oid::regclass::text) FROM pg_class AS c WHERE c.relname = %s", (index,)
        )
        assert moved, index


PLANNER_STATES = {
    # The planner reads an index's row count from its segments, and guesses while there are none.
    "whole-index-in-a-segment": lambda wh: _write_segment(wh, "timeline_events_search_text_bm25_idx"),
    "shards-in-segments": lambda wh: _write_segment(
        wh, *search_functions.SEARCH_TEXT_GLOBAL_SHARD_INDEXES, "timeline_events_search_text_bm25_lowvol_idx"
    ),
    "analyzed": lambda wh: wh._command("ANALYZE @timeline_events"),
}


@pytest.mark.parametrize("state", PLANNER_STATES)
def test_every_scope_scans_the_index_it_names_whatever_the_planner_thinks_it_costs(
    seeded: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """Which index looks cheapest changes with the statistics; which one is scanned must not.

    pg_textsearch raises when a scan ran on another index than the one named.
    """
    _set_cap(seeded, monkeypatch, 0)

    def run() -> dict[tuple, list[tuple]]:
        # Every match is inside the limit, so rows of equal score cannot trade places over its edge.
        return {
            (scope, source): sorted(_search(seeded, SHORT, priorities=priorities, sources=sources))
            for scope, priorities in SCOPES.items()
            for source, sources in SOURCES.items()
        }

    before = run()
    PLANNER_STATES[state](seeded)
    assert run() == before
    for sources in SOURCES.values():
        assert _search(seeded, None, sources=sources, limit=10)


@pytest.mark.parametrize("sources", [None, ["slack", "note"]], ids=["broad", "two-sources"])
def test_a_huge_document_in_a_short_slice_is_a_hit_only_when_it_matches(
    seeded: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch, sources: list[str] | None
) -> None:
    """The last-place score stands for "matched past the scored prefix", never for "is big"."""
    _set_cap(seeded, monkeypatch, 100_000)
    for priorities in SCOPES.values():
        hits = {row[0]: row[1] for row in _search(seeded, SHORT, sources=sources, priorities=priorities)}
        assert not [ref for ref in hits if "giant-miss" in ref]
        tails = {ref: score for ref, score in hits.items() if "giant-tail" in ref}
        heads = {ref: score for ref, score in hits.items() if "giant-head" in ref}
        assert len(tails) == len(heads) == 2 * len(priorities or ["any"] * 5)
        assert {round(score, 12) for score in tails.values()} == {-1e-9}
        assert all(score < -1e-9 for score in heads.values())


def test_the_per_source_floor_survives_a_short_date_filter(
    seeded: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_cap(seeded, monkeypatch, 100_000)
    hits = _search(seeded, SHORT, limit=6 * FLOOR)
    counts = {source: sum(row[3] == source for row in hits) for source in {row[3] for row in hits}}
    for source in ("slack", "gmail", "agent_session", "muse_file", "note"):
        assert counts.get(source, 0) >= FLOOR, counts


def _plans(warehouse: PostgresWarehouse, since: datetime | None, **scope) -> str:
    """Every plan the search ran in its own backend."""
    connection = warehouse._connection
    warehouse._command("LOAD 'auto_explain'")
    warehouse._command("SET auto_explain.log_min_duration = 0")
    warehouse._command("SET auto_explain.log_nested_statements = on")
    warehouse._command("SET client_min_messages = log")
    # psycopg2 trims a plain list to its last 50 notices, fewer than one search logs.
    connection.notices = deque()
    try:
        # The limit does not choose the path, and every hit's preview is logged too.
        _search(warehouse, since, **{"limit": 10, **scope})
        # Only plan lines name an index after "using" or "on"; a query's text does not.
        return "".join(connection.notices)
    finally:
        connection.notices = []
        warehouse._command("RESET client_min_messages")
        warehouse._command("RESET auto_explain.log_min_duration")


def _walked_history(plans: str) -> bool:
    return bool(
        re.search(r"Function Scan on search_text_pool\b", plans)
        or re.search(r"Index Scan using timeline_events_search_text_bm25", plans)
    )


@pytest.mark.parametrize("sources", [None, ["gmail"]], ids=["broad", "one-source"])
@pytest.mark.parametrize("scope", ["all", "attention", "agent-work"])
def test_a_short_date_filter_reads_its_rows_by_time_and_never_walks_the_history(
    seeded: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch, sources: list[str] | None, scope: str
) -> None:
    priorities = SCOPES[scope]
    _set_cap(seeded, monkeypatch, 300)
    plans = _plans(seeded, SHORT, sources=sources, priorities=priorities)
    assert not _walked_history(plans)
    index = (
        "timeline_events_source_time_idx"
        if sources
        else "timeline_events_priority_time_idx"
        if priorities
        else "timeline_events_time_idx"
    )
    assert re.search(rf"(?:using|on) {index}", plans), index


@pytest.mark.parametrize("sources", [None, ["gmail"]], ids=["broad", "one-source"])
@pytest.mark.parametrize("since", [WIDE, None], ids=["over-the-cap", "undated"])
def test_a_wide_or_absent_date_filter_keeps_the_index_ordered_path(
    seeded: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch, sources: list[str] | None, since: datetime | None
) -> None:
    _set_cap(seeded, monkeypatch, 300)
    assert _walked_history(_plans(seeded, since, sources=sources))
    capped = _search(seeded, since, sources=sources)
    _set_cap(seeded, monkeypatch, 0)
    assert capped == _search(seeded, since, sources=sources)
    assert len(capped) == 200


def test_the_cap_counts_the_rows_in_scope(seeded: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch) -> None:
    """At the cap the slice is scored directly; one row over it, the index-ordered path runs."""
    ((rows,),) = seeded._query("SELECT count(*) FROM @timeline_events WHERE occurred_at >= %s", (SHORT,))
    _set_cap(seeded, monkeypatch, rows)
    assert not _walked_history(_plans(seeded, SHORT))
    _set_cap(seeded, monkeypatch, rows - 1)
    assert _walked_history(_plans(seeded, SHORT))


def test_a_short_slice_of_too_much_text_keeps_the_index_ordered_path(
    seeded: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Scoring costs by the megabyte, so few rows can still be too much to score directly."""
    ((text_bytes,),) = seeded._query(
        # A document past the scored prefix can be read twice: the prefix, then all of it.
        "SELECT sum(octet_length(search_text) "
        f"+ CASE WHEN octet_length(search_text) > {SCORED_CHARS} THEN {SCORED_CHARS} ELSE 0 END) "
        "FROM @timeline_events "
        "WHERE occurred_at >= %s AND source = 'slack' "
        "AND NOT COALESCE((metadata->>'deleted')::boolean, false)",
        (SHORT,),
    )
    _set_cap(seeded, monkeypatch, 300, text_bytes)
    assert not _walked_history(_plans(seeded, SHORT, sources=["slack"]))
    _set_cap(seeded, monkeypatch, 300, text_bytes - 1)
    assert _walked_history(_plans(seeded, SHORT, sources=["slack"]))


def test_a_scope_with_two_filters_is_short_when_either_one_is(
    seeded: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A busy source inside a quiet tier: the tier's few rows are the slice."""
    ((slack_rows,), (direct_rows,)) = seeded._query(
        "SELECT count(*) FROM @timeline_events WHERE occurred_at >= %s AND source = 'slack' "
        "UNION ALL SELECT count(*) FROM @timeline_events WHERE occurred_at >= %s AND priority = 'direct'",
        (SHORT, SHORT),
    )
    assert slack_rows != direct_rows
    _set_cap(seeded, monkeypatch, min(slack_rows, direct_rows))
    hits = _search(seeded, SHORT, sources=["slack"], priorities=["direct"])
    assert {row[0] for row in hits} == _expected_refs(["slack"], ["direct"])
    assert not _walked_history(_plans(seeded, SHORT, sources=["slack"], priorities=["direct"]))


def test_a_dated_slice_keeps_the_floor_of_a_source_the_pool_would_cut(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The one case where a dated search returns more: a pool holds only its first rows.

    More matching low-volume rows than the pool is deep push another small
    source out of it, floor and all. A slice holds every row, so the floor
    promise is kept.
    """
    depth = search_functions.SEARCH_TEXT_BROAD_SMALL_POOL
    _insert(
        warehouse,
        [
            Doc("apple_note_revision", "apple_notes", _words(3, 6 + n % 5), "self", event_id=f"note-{n}")
            for n in range(depth + 100)
        ]
        + [Doc("whoop_cycle", "whoop", _words(1, 300 + n), "self", event_id=f"cycle-{n}") for n in range(3)],
    )
    for sources in (None, ["whoop", "note"]):
        _set_cap(warehouse, monkeypatch, depth + 200)
        assert not _walked_history(_plans(warehouse, SHORT, sources=sources, limit=10))
        dated = _search(warehouse, SHORT, sources=sources, limit=10)
        assert Counter(row[3] for row in dated) == {"note": 7, "whoop": 3}
    _set_cap(warehouse, monkeypatch, 0)
    assert {row[3] for row in _search(warehouse, SHORT, limit=10)} == {"note"}


def test_a_dated_search_loses_no_row_of_a_source_that_adapters_share(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sessions sit under the agent that ran them, and Muse's files share `muse` with its sessions."""
    docs = [
        # Under a hundred newer files, so not among the newest rows of `muse`.
        Doc("agent_session_turn", "muse", _words(2, 30), "background", timedelta(hours=9), event_id="muse|turn"),
        Doc("agent_session", "muse", _words(2, 31), "self", timedelta(hours=9), event_id="muse|session"),
        Doc("agent_session_turn", "an_agent_not_listed_anywhere", _words(2, 32), "background", event_id="x1"),
        Doc("muse_file", "muse", _words(2, 33), "background", timedelta(hours=10), event_id="oldest-file"),
        *(Doc("muse_file", "muse", "wombat", "background", event_id=f"file-{n}") for n in range(100)),
    ]
    _insert(warehouse, docs)
    _set_cap(warehouse, monkeypatch, 300)
    sessions = {"agent_session_turn:muse|turn", "agent_session:muse|session", "agent_session_turn:x1"}
    for sources, expected in (
        (["agent_session"], sessions),
        (["muse_file"], {"muse_file:oldest-file"}),
        (["agent_session", "muse_file"], sessions | {"muse_file:oldest-file"}),
    ):
        assert not _walked_history(_plans(warehouse, SHORT, sources=sources))
        assert {row[0] for row in _search(warehouse, SHORT, sources=sources)} == expected


def test_an_adapter_whose_source_is_not_looked_up_writes_it_as_a_literal() -> None:
    """A dated search reads these adapters' source from the registry; a computed one would lose rows."""
    adapters = {adapter.name: adapter for adapter in TIMELINE_ADAPTERS}
    looked_up = set(search_functions.SEARCH_TEXT_LOOKED_UP_SOURCE_ADAPTERS)
    assert looked_up <= set(ADAPTER_TOKENS)
    for name in set(ADAPTER_TOKENS) - looked_up:
        adapter = adapters[name]
        for sql in (adapter.backfill_sql, adapter.incremental_sql):
            assert f"'{adapter.source}' AS source" in sql, name


@pytest.mark.parametrize("ceiling", ["SEARCH_TEXT_DATED_SLICE_CAP", "SEARCH_TEXT_DATED_SLICE_BYTES"])
def test_the_dated_ceilings_are_in_the_search_signature(monkeypatch: pytest.MonkeyPatch, ceiling: str) -> None:
    """Retuning a ceiling must rebuild the deployed function."""
    warehouse = object.__new__(PostgresWarehouse)
    monkeypatch.setattr(warehouse, "pgvector_available", lambda: False, raising=False)
    before = warehouse._search_schema_signature()
    monkeypatch.setattr(search_functions, ceiling, 7)
    assert warehouse._search_schema_signature() != before


def test_the_scan_separator_is_in_the_search_signature(monkeypatch: pytest.MonkeyPatch) -> None:
    """The deployed function splits its branches on it."""
    warehouse = object.__new__(PostgresWarehouse)
    monkeypatch.setattr(warehouse, "pgvector_available", lambda: False, raising=False)
    before = warehouse._search_schema_signature()
    monkeypatch.setattr(search_functions, "SEARCH_TEXT_SCAN_SEPARATOR", "/* other */")
    assert warehouse._search_schema_signature() != before
