"""The search functions: everything ``timeline.search_text()`` and its siblings are generated from.

``PostgresWarehouse`` (``postgres.py``) inherits ``SearchFunctions``, so the two
methods here are its own. ``_ensure_search_text_function`` writes the SQL of
``search_text``, ``search_text_exact``, ``search_hybrid`` and
``timeline.context()``. ``_search_schema_signature`` hashes that method's source and
the settings it lists, and a changed signature rebuilds the deployed functions once.
A setting it does not list can change the SQL without a rebuild. When to rebuild,
the prewarm and the indexes stay in ``postgres.py``.

**Patch a setting here, never on ``postgres.py``.** Both methods read these names
from this module. Import them from here too: the same names in ``postgres.py`` are
copies, and setting one there changes neither the SQL nor the signature.
``tests/test_search_functions.py`` checks that.

This module never imports ``postgres.py``, not even for a type: that would be a
cycle. The same test file checks it.
"""

from __future__ import annotations

import hashlib
import inspect
from collections.abc import Callable
from typing import Any, NamedTuple

from personal_data_warehouse.relations import CATALOG
from personal_data_warehouse.timeline import (
    TIMELINE_ADAPTERS,
    timeline_context_branch_sql,
    timeline_old_ref_sql,
)

# A search_text() hit's `text` is a relevance PREVIEW, not the full document.
# Timeline search documents can include multi-megabyte source/detail text
# (Google Drive docs, transcripts, email bodies, attachment enrichments).
# search_text() array_agg's each source branch's top-k text into an intermediate
# plpgsql array before the final cross-source rank+limit, so carrying untrimmed
# text can move tens of MB through that array. Capping each branch's contributed
# text keeps the array small while preserving a generous preview; the caller
# fetches full content via the returned timeline `ref`.
SEARCH_TEXT_PREVIEW_CHARS = 8000
# How much of a document the preview windowing scans for the first match.
# Unbounded scanning meant lower()+strpos over ENTIRE multi-MB TOASTed
# documents per returned hit — measured at ~7s and 4M buffer reads for one
# broad search_text() call. Beyond this prefix the preview falls back to the
# head cut, which is what it would have shown anyway before windowing.
SEARCH_TEXT_PREVIEW_SCAN_CHARS = 200_000
#: The broad path ranks its floor and fill candidates with the bm25 operator,
#: which re-tokenizes the document it is given. A 5 MB Drive file cost 620ms
#: to score (measured 2026-09-30, production), and a one-word search spent
#: 1.86s of a 3.8s leg scoring three of them that did not make the top 10. A
#: candidate larger than this many bytes is scored on its first this-many
#: characters: the same prefix the retrieval chunks embed and the preview
#: windows, so no part of search reads past it except the BM25 index itself.
SEARCH_TEXT_SCORE_SCAN_CHARS = SEARCH_TEXT_PREVIEW_SCAN_CHARS
# search_text() still runs one timeline branch per coarse source. Even though
# those branches share one BM25 corpus, a single flat `ORDER BY score LIMIT n`
# would let high-volume sources (gmail/slack) crowd out one matching contact card
# or Drive doc. The merge guarantees each source's top-SEARCH_TEXT_SOURCE_FLOOR
# hits survive the cut, then fills the remaining slots by score.
SEARCH_TEXT_SOURCE_FLOOR = 3
# Per-branch top-k cap for a BROAD (unscoped) search_text() call. The score
# column recomputes the bm25 operator per returned row, whose cost is
# rows x tokenize(text); on huge timeline documents (Drive docs, transcripts,
# attachment/media enrichments) scoring 50 multi-kB docs dominates latency. A
# broad search never needs that depth -- the cross-source merge keeps only each
# source's top-SEARCH_TEXT_SOURCE_FLOOR hits plus a global score fill -- so capping each
# branch to this many rows bounds the recompute with no change to the merged
# output. A scoped search (sources => ARRAY[...]) bypasses the cap and uses the
# full max_results so a single-source deep search still returns everything.
SEARCH_TEXT_BROAD_PER_BRANCH_CAP = 12
# A BROAD (unscoped) search_text() call does not fan out over per-source
# branches at all: it pools candidates from index-ordered scans of the same
# BM25 index and applies the per-source floor to that pool. The fan-out was
# eighteen EXECUTEs in a strictly serial plpgsql loop, so its wall clock was
# the SUM of every branch -- 6.9s warm and 21.7s cold on the production corpus,
# while one index-ordered scan returns the global top 200 in 36ms. Two
# partitions, not one: a single flat scan is dominated by the high-volume
# sources, and the floor cannot promote a low-volume hit the pool never
# contained. The low-volume partition costs ~143ms and replaces ~4.8s of
# branch scans.
# Pool depth is a measured trade, not a guess. On the labeled benchmark,
# 2000/300 scored MRR 0.278, and 5000/800 scored 0.292 with hit@5 11 -> 12 and
# hit@10 12 -> 13: a deeper pool gives the per-source floor more to promote.
# 10000/1500 scored the same as 5000/800 on every hit@k (it answers one more
# query somewhere inside the top 50) for twice the added latency -- serial p50
# 0.46s at 2000, 0.63s at 5000, 1.15s at 10000 -- so 5000 is where the curve
# flattens. Re-measure with search_benchmark before moving it.
SEARCH_TEXT_BROAD_POOL = 5000
SEARCH_TEXT_BROAD_SMALL_POOL = 800
#: A date filter that keeps few rows is answered from those rows: an
#: index-ordered BM25 scan applies the filter only after visiting each matching
#: row's heap page, so for a short window it walks the matches of the whole
#: history and discards nearly all of them. Scoring the slice costs what the
#: slice holds: about 0.07 ms a row and 125 ms a megabyte of text on a first
#: read (measured on production with the full scoring expression). Both ceilings
#: together keep it near one second, half the C6 budget. Rows alone cannot
#: bound it: a mail row holds far more text than a chat message.
#: Over either one, the index-ordered path runs. See docs/agents/search.md.
SEARCH_TEXT_DATED_SLICE_CAP = 3_000
SEARCH_TEXT_DATED_SLICE_BYTES = 6_000_000
#: The adapters whose timeline.events.source is not theirs alone: an agent
#: session is stored under the agent that ran it, and Muse's files share `muse`
#: with Muse's sessions. Which values they cover is looked up in the table.
#: Every other adapter writes its registered source as a literal, so a dated
#: search reads it from the registry.
SEARCH_TEXT_LOOKED_UP_SOURCE_ADAPTERS: tuple[str, ...] = (
    "agent_session",
    "agent_session_turn",
    "muse_file",
)
# Which BM25 index a pooled row was scanned through, carried on the row so the
# ranking stage can score a candidate against the same corpus statistics the
# merge was built on. Two partitions means two bm25 corpora, and a low-volume
# row scored against the global index is a different number.
SEARCH_TEXT_POOL_PART_HIGH_VOLUME = 0
SEARCH_TEXT_POOL_PART_LOW_VOLUME = 1
# The scoped pools' HIGH-VOLUME partitions are SHARDED by a hash of the event
# id, one partial BM25 index per shard, one shard per parallel worker
# (contract C6). An index-ordered BM25 scan fetches its heap rows one at a
# time -- pg_textsearch has no bitmap scan and no returnable column, and
# PostgreSQL 18 prefetches neither for a plain index scan -- and nothing can
# split one ordered scan, because every filter applies after the heap visit.
# So the 5,000-row pool was ONE serial chain of random reads: 4,448 reads,
# 719 ms of read wait for one cold scoped pool on production 2026-12-02 UTC, and
# p50 5.3 s for the scoped lexical leg of real idle-host searches over 2 s
# (2026-11-25..12-02). Measured the same night, 4,000 random timeline heap
# reads took 1.32 s as one chain and 0.39 s as four concurrent chains of
# 1,000. A random hash split keeps each shard a uniform sample, so its term
# statistics match the unsharded corpus (closely: the shards are ~830k
# documents each) and its first depth/N rows are close to the unsharded first
# depth rows that hash there.
#
# Three shards, because PostgreSQL gives a Parallel Append of non-partial
# children fls(children) workers plus the leader: three shards and the
# low-volume partition are four children on four processes, and a fourth
# shard would make five children on still four processes.
SEARCH_TEXT_POOL_SHARDS = 3
SEARCH_TEXT_POOL_SHARD_DEPTH = -(-SEARCH_TEXT_BROAD_POOL // SEARCH_TEXT_POOL_SHARDS)
# The two partitions, scanned through the ATTENTION indexes instead of the
# general ones. Separate part numbers because they are separate BM25 corpora:
# a row scored against the attention index's term statistics is a different
# number than the same row scored against the global index's. Each shard is a
# corpus of its own, so each has its own part number.
SEARCH_TEXT_POOL_PART_ATTENTION_HIGH_VOLUME_SHARDS: tuple[int, ...] = tuple(
    10 + shard for shard in range(SEARCH_TEXT_POOL_SHARDS)
)
SEARCH_TEXT_POOL_PART_ATTENTION_LOW_VOLUME = 3
# And once more for the AGENT-WORK indexes (`self,background`).
SEARCH_TEXT_POOL_PART_AGENT_WORK_HIGH_VOLUME_SHARDS: tuple[int, ...] = tuple(
    20 + shard for shard in range(SEARCH_TEXT_POOL_SHARDS)
)
SEARCH_TEXT_POOL_PART_AGENT_WORK_LOW_VOLUME = 5
# And once more for the GLOBAL (unscoped) pool, so unscoped broad searches run
# on one worker per shard instead of one serial 5,000-row chain on the 8.9 GB
# global BM25 index (measured 2026-12-11: 1.6-2.5s serial vs 0.39-1.1s sharded).
SEARCH_TEXT_POOL_PART_GLOBAL_HIGH_VOLUME_SHARDS: tuple[int, ...] = tuple(
    30 + shard for shard in range(SEARCH_TEXT_POOL_SHARDS)
)
# Between the scans of one source branch, which run as separate statements.
# to_bm25query() names an index, but pg_textsearch makes the planner use it only
# for a scan in the statement's own ORDER BY. For a scan inside a subquery it
# only checks the finished plan, and raises "query specifies index X but planner
# chose index Y" when another index covering the rows looked cheaper. That
# depends on page counts, on statistics and on which indexes have written their
# newest rows to a segment, so the same search passes one minute and fails the
# next. No BM25 scan here may be a subquery or an arm of a UNION.
SEARCH_TEXT_SCAN_SEPARATOR = "\n/* next scan */\n"
SEARCH_TEXT_GLOBAL_SHARD_INDEXES: tuple[str, ...] = tuple(
    f"timeline_events_search_text_bm25_shard{shard}_idx"
    for shard in range(SEARCH_TEXT_POOL_SHARDS)
)
SEARCH_TEXT_ATTENTION_SHARD_INDEXES: tuple[str, ...] = tuple(
    f"timeline_events_search_text_bm25_attention_shard{shard}_idx"
    for shard in range(SEARCH_TEXT_POOL_SHARDS)
)
SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES: tuple[str, ...] = tuple(
    f"timeline_events_search_text_bm25_agent_work_shard{shard}_idx"
    for shard in range(SEARCH_TEXT_POOL_SHARDS)
)


def search_text_pool_shard_sql(event_id_sql: str, shard: int) -> str:
    """The shard predicate: identical text in the index and in the scan.

    The planner uses a partial index only when it can prove the query implies
    the predicate, so the scan repeats it literally. The sign bit is masked
    rather than abs()'d: abs(-2147483648) raises, and hashtext() can return it.
    mod(), not `%`: the pool scans are format() templates.
    """
    return f"mod(hashtext({event_id_sql}) & 2147483647, {SEARCH_TEXT_POOL_SHARDS}) = {shard}"
# The tiers the partial "attention" BM25 indexes contain.
#
# `priorities => ARRAY['self']` is the single most important query an agent
# makes -- it is what contract C3 ("agents start at the timeline and can filter
# by priority") is for -- and it was the slowest thing in the search layer.
# Measured on production 2026-08-26: `self` is 496,049 of 49,010,739 rows
# (1.01%) and `self` + `direct` is 1,333,799 (2.72%). A broad pool wants 5,000
# candidates, so filling it from the global index walks ~500k score-ordered
# documents and pays a RANDOM HEAP VISIT on each one to read the tier -- 15-20s
# cold on a novel query, and past the app's 60s statement ceiling through the
# multi-leg hybrid. The same pool taken from an index that contains only those
# tiers is a shallow scan of a small corpus.
#
# Why these three tiers and no more: they are the attention scope every
# surface recommends (`self,direct,cc`), and together 2.5M of 59M rows. The
# pair originally held only `self` and `direct`, when `cc` was 6.9M rows; the
# 2026-08-26 re-tiering shrank `cc` to 1.18M, and the recommended scope was
# then the one shape the partial pair could NOT serve: a `self,direct,cc`
# search fell back to the global index and walked ~500k score-ordered
# documents with a heap visit each -- measured 2026-09-09 at p50 9-11s against
# 1.4-1.9s unscoped and ~1s for `self,direct`. The index the advice points at
# has to be the index the advice is fast on.
SEARCH_TEXT_ATTENTION_PRIORITIES: tuple[str, ...] = (
    CATALOG.timeline_priorities.optimized_bm25_priorities
)
SEARCH_TEXT_ATTENTION_PRIORITIES_SQL = ", ".join(
    f"'{priority}'" for priority in SEARCH_TEXT_ATTENTION_PRIORITIES
)
# The OTHER scope every surface recommends: `self,background` for prior agent
# conclusions (the catalog's selection guide, which the guidance, the CLI and
# start-here all repeat). The attention pair cannot hold it -- `background` is
# not an attention tier -- so until 2026-11-26 it was served by the global
# index, the exact shape the attention comment above warns about. `self` +
# `background` are ~2.5M of 66.6M rows (3.7%), so the pool's 5,000 candidates
# cost ~53,000 score-ordered heap visits, one at a time, in one backend.
# Measured on production 2026-11-26, cold: 14.1 s for that partition (13.5 s
# of it read wait, 27,487 blocks at 0.49 ms, on an otherwise idle 28-vCPU
# host), against 0.27 s warm and 0.49 s cold for an attention-scoped pool from
# its partial index. Searches whose slowest leg was the scoped lexical one
# were the largest class of slow searches on an idle host
# (marts_ops.search_request_latency, contract C6). Same rule as
# above: the index the advice points at has to be the index the advice is fast on.
SEARCH_TEXT_AGENT_WORK_PRIORITIES: tuple[str, ...] = next(
    selection.priorities
    for selection in CATALOG.timeline_priorities.selection_guide
    if selection.intent == "prior agent conclusions"
)
SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL = ", ".join(
    f"'{priority}'" for priority in SEARCH_TEXT_AGENT_WORK_PRIORITIES
)
# Sources whose documents dominate the corpus, and therefore the global BM25
# ordering. Everything else is scanned as the second pool partition.
SEARCH_TEXT_HIGH_VOLUME_SOURCES: tuple[str, ...] = (
    "agent_session",
    "gmail",
    "google_drive",
    "imessage",
    "slack",
    "whatsapp",
)
# Hard ceiling on max_results for both search functions. Production logs showed
# broad overfetch (max_results 500-1000, then client-side filtering) as a
# dominant slow-query family; no legitimate agent flow reads deeper than this,
# and callers needing exhaustive results should scope by sources/since instead.
SEARCH_TEXT_MAX_RESULTS_CAP = 200
# search_text_exact() first collects up to this many matches through the
# trigram index, unordered. A needle with no more matches than this is then
# read back by ctid and sorted; only a denser one takes the newest-first walk
# of timeline_events_time_idx, where matches turn up early. Measured
# 2026-10-26 on production: an order number (10 matches among 883 trigram
# candidates) timed out at 60s on the walk and took 2.3s probed; 'Hack Club'
# reached this cap in 0.9s.
SEARCH_TEXT_EXACT_PROBE_CAP = 2000
# Before that probe it reads this many of the newest rows in scope: a needle
# whose newest matches are all among them (a common name, a word) has its
# answer there. 50ms for 'Hack Club'; 94ms wasted on a needle with no match.
SEARCH_TEXT_EXACT_RECENT_ROWS = 5000


class SearchTrigramShard(NamedTuple):
    """One partial trigram index over a slice of timeline.events.

    ``adapter`` is None for the shard of every adapter without its own, so a
    new adapter lands there and no predicate moves when the registry does.
    """

    index_name: str
    adapter: str | None
    shard: int = 0
    shards: int = 1

    def predicate(self, prefix: str) -> str:
        """The index predicate, repeated word for word by the scan.

        One expression compared with `<`, because the planner has no statistics
        on it and then assumes a third of the table, which gives every shard's
        scan the workers a large scan needs. Written as `adapter = '...'` it
        expected a few rows and ran a Gmail-only search in one process; `mod(...)
        = k` would assume 1 row in 200. It also keeps the adapter out of reach
        of timeline_events_pkey, which the planner would otherwise read as well.
        The 30-bit mask keeps the sum inside int4.

        Rewording it needs new index names: an existing shard is never rebuilt,
        and a scan cannot use one whose predicate reads differently.
        """
        if self.adapter is None:
            return f"(CASE WHEN {prefix}adapter IN ({SEARCH_TEXT_EXACT_TRGM_OWN_ADAPTERS_SQL}) THEN 1 ELSE 0 END) < 1"
        return (
            f"(CASE WHEN {prefix}adapter = '{self.adapter}' "
            f"THEN mod((hashtext({prefix}event_id) & 1073741823) + {self.shard}, {self.shards}) ELSE 1 END) < 1"
        )

    @staticmethod
    def text(prefix: str) -> str:
        """The text a shard indexes, spelled so that only a shard matches it.

        The same value for every row the probe wants, and free: neither the
        comparison nor NULLIF reads a long document. Written as the bare
        column, the planner may take the whole index for a shard's branch, and
        does: the probe raises cpu_operator_cost, which adds about 51 to a scan
        for each page of new rows waiting in a GIN index, so a shard with more
        of them than the whole index lost its branch, and one search read the
        whole index up to six times.
        """
        return f"NULLIF({prefix}search_text, '')"

    def in_scope(self, adapters_sql: str) -> str:
        """SQL: can a search over these adapters match a row of this shard?"""
        if self.adapter is None:
            return f"NOT {adapters_sql} <@ ARRAY[{SEARCH_TEXT_EXACT_TRGM_OWN_ADAPTERS_SQL}]"
        return f"'{self.adapter}' = ANY ({adapters_sql})"


# The probe's trigram index, split so several processes read it (contract C6).
# PostgreSQL scans one GIN index in one process and reads its pages one at a
# time, and nothing splits that scan. Measured on production 2026-12-23, cold:
# a two-word needle read 6,000-12,000 pages of the 14 GB index in 2.0-5.0 s of
# a 5.2-8.5 s exact search while the eight workers of the plan waited for it.
#
# The two largest adapters get shards of their own, in proportion to their text,
# so that no one scan is much longer than the others. Splitting by adapter first
# also means a search scoped to one source reads only that source's shards.
SEARCH_TEXT_EXACT_TRGM_OWN_ADAPTERS: tuple[tuple[str, str, int], ...] = (
    ("slack", "slack_message", 3),
    ("gmail", "gmail_email", 2),
)
SEARCH_TEXT_EXACT_TRGM_OWN_ADAPTERS_SQL = ", ".join(
    f"'{adapter}'" for _, adapter, _ in SEARCH_TEXT_EXACT_TRGM_OWN_ADAPTERS
)
SEARCH_TEXT_EXACT_TRGM_SHARDS: tuple[SearchTrigramShard, ...] = (
    *(
        SearchTrigramShard(
            f"timeline_events_search_text_trgm_{label}_shard{shard}_idx", adapter, shard, shards
        )
        for label, adapter, shards in SEARCH_TEXT_EXACT_TRGM_OWN_ADAPTERS
        for shard in range(shards)
    ),
    SearchTrigramShard("timeline_events_search_text_trgm_rest_idx", None),
)
# The declarative source map both search functions are generated from: one
# entry per coarse source token as (token, timeline adapters, subsource
# expression). Keeping this the single source of truth guarantees ranked and
# exact search accept the same `sources` vocabulary.
SEARCH_SOURCE_DEFS: tuple[tuple[str, tuple[str, ...], str], ...] = (
    ("android_location", ("android_location",), "t.kind"),
    ("agent_session", ("agent_session", "agent_session_turn"), "t.source"),
    ("calendar", ("calendar_event",), "t.kind"),
    ("contact", ("contact_update", "apple_contact_update"), "t.kind"),
    ("gmail", ("gmail_email",), "t.kind"),
    ("google_drive", ("drive_file",), "t.kind"),
    ("imessage", ("apple_message",), "t.kind"),
    # The Muse agent's workspace files; its transcripts are agent sessions.
    ("muse_file", ("muse_file",), "t.kind"),
    (
        "finance",
        ("finance_transaction", "finance_observation", "manual_finance_document"),
        "t.kind",
    ),
    ("mutation", ("mutation",), "COALESCE(t.metadata->>'status', t.kind)"),
    ("mutation_request", ("mutation_request",), "COALESCE(t.metadata->>'status', t.kind)"),
    ("note", ("apple_note_revision",), "t.kind"),
    ("photo", ("photo",), "t.kind"),
    ("slack", ("slack_message",), "t.kind"),
    ("slack_file", ("slack_file",), "t.kind"),
    # ONE adapter covers every voice source (it reads
    # marts_voice_memos.recordings), so `transcript` scopes all of them. The
    # retired per-source token survives as an alias below, so a scoped call
    # written against the old registry still resolves.
    ("transcript", ("voice_memo",), "t.kind"),
    ("warehouse", ("enrichment_run",), "t.kind"),
    ("whatsapp", ("whatsapp_message",), "t.kind"),
    ("resideo", ("resideo_thermostat_reading",), "t.kind"),
    ("comma", ("comma_drive",), "t.kind"),
    ("whoop", ("whoop_cycle", "whoop_recovery", "whoop_sleep", "whoop_workout"), "t.kind"),
    # The private (app) API contributes only events the public API has no
    # equivalent of: the journal, the weekly Healthspan update and WHOOP Coach
    # messages. Its cycles/sleeps/recoveries/workouts are the same real-world
    # events the public API already puts on the timeline, so re-emitting them
    # would double every health event.
    (
        "whoop_private",
        ("whoop_private_journal", "whoop_private_healthspan", "whoop_private_coach"),
        "t.kind",
    ),
    # Stories and comments share one adapter; the subsource is the item type
    # (story / comment / job / poll) from metadata.
    ("hacker_news", ("hacker_news_item",), "COALESCE(t.metadata->>'item_type', t.kind)"),
    # Commits, issues/PRs, comments/reviews and feed events; the subsource is
    # the subtype (commit / issue / pull_request / review / WatchEvent ...).
    (
        "github",
        ("github_commit", "github_issue", "github_comment", "github_event"),
        "COALESCE(t.metadata->>'subtype', t.kind)",
    ),
    ("intelligence", ("intelligence_bot_message", "intelligence_comms_message"), "t.kind"),
    # Page views and web searches from the Mac's browsers; the subsource is
    # the browser (chrome / brave / safari).
    (
        "browser_history",
        ("browser_visit", "browser_search"),
        "COALESCE(t.metadata->>'browser', t.kind)",
    ),
    # Zach's X account: his posts, likes, bookmarks, mentions, notifications,
    # and follow/unfollow events.
    (
        "x",
        ("x_post", "x_notification", "x_follower_event", "x_post_engagement"),
        "COALESCE(t.metadata->>'post_kind', t.metadata->>'engagement_type', t.metadata->>'interaction_type', t.metadata->>'event_type', t.kind)",
    ),
    # Texts on the Android phone since the switch; the subsource is the
    # protocol (sms, mms, rcs).
    (
        "android_messages",
        ("android_message",),
        "COALESCE(t.metadata->>'protocol', t.kind)",
    ),
    # Notifications the Android phone received, and the ones Zach opened; the
    # subsource is the app's package.
    (
        "android_notifications",
        ("android_notification", "android_notification_opened", "android_notification_action"),
        "COALESCE(t.metadata->>'package_name', t.kind)",
    ),
    # Periodic whole-screen frames; the subsource is the device. Active frames
    # carry their app, window title, summary and screen text in search_text.
    (
        "screen_timelapse",
        ("screen_capture",),
        "COALESCE(t.metadata->>'device', t.kind)",
    ),
    # Documents scanned from the scanner's panel; the subsource is the
    # color mode (color / grayscale / black_and_white).
    (
        "scans",
        ("scan_document",),
        "COALESCE(t.metadata->>'color_mode', t.kind)",
    ),
    # Feed tab acts (open / like / dismiss); the subsource is the act.
    (
        "feed",
        ("feed_engagement",),
        "COALESCE(t.metadata->>'event_type', t.kind)",
    ),
)
# The adapters the broad-search pool scans through the low-volume partial BM25
# index, derived from the source map so a new source cannot be forgotten.
SEARCH_TEXT_LOW_VOLUME_ADAPTERS: tuple[str, ...] = tuple(
    sorted(
        adapter
        for source, adapters, _ in SEARCH_SOURCE_DEFS
        if source not in SEARCH_TEXT_HIGH_VOLUME_SOURCES
        for adapter in adapters
    )
)
SEARCH_TEXT_LOW_VOLUME_ADAPTERS_SQL = ", ".join(
    f"'{adapter}'" for adapter in SEARCH_TEXT_LOW_VOLUME_ADAPTERS
)
# Familiar-name aliases the search functions accept for `sources` tokens. The
# canonical tokens are terse and diverge from every other name in the warehouse
# ('imessage' not 'apple_messages', 'note' not 'apple_notes', 'transcript' not
# 'voice_memos'), and production agent sessions show the same wrong guesses
# recurring for months. An alias resolves to its canonical token before
# validation; anything not in this map and not a canonical token still raises.
# Every key must stay disjoint from the canonical token set (test-enforced).
SEARCH_SOURCE_ALIASES: dict[str, str] = {
    "agent_sessions": "agent_session",
    "alice": "transcript",
    "alice_voice_recording": "transcript",
    "alice_voice_recordings": "transcript",
    "apple_message": "imessage",
    "apple_messages": "imessage",
    "apple_note": "note",
    "apple_notes": "note",
    "calendar_event": "calendar",
    "calendar_events": "calendar",
    "contacts": "contact",
    "drive": "google_drive",
    "email": "gmail",
    "emails": "gmail",
    "gdrive": "google_drive",
    "google_recorder": "transcript",
    "android_call_recordings": "transcript",
    "android_voicemails": "transcript",
    "voicemail": "transcript",
    "voicemails": "transcript",
    "imessages": "imessage",
    "mutation_requests": "mutation_request",
    "mutations": "mutation",
    "notes": "note",
    "photos": "photo",
    "pixel_recorder": "transcript",
    "recorder": "transcript",
    "slack_files": "slack_file",
    "transcripts": "transcript",
    "voice_memo": "transcript",
    "voice_memos": "transcript",
    "whatsapp_media": "whatsapp",
    "whoop_cycle": "whoop",
    "whoop_recovery": "whoop",
    "whoop_sleep": "whoop",
    "whoop_workout": "whoop",
    "whoop_journal": "whoop_private",
    "whoop_private_journal": "whoop_private",
    "whoop_private_healthspan": "whoop_private",
    "whoop_private_coach": "whoop_private",
}
# Hybrid retrieval (search_hybrid): reciprocal-rank-fusion constant. Rank-based
# fusion sidesteps the cross-corpus score-comparability problem entirely — BM25
# scores and cosine distances never meet, only ranks do. 60 is the standard
# RRF k from the literature; it dampens the head so one branch's #1 cannot
# drown the other branch's top few.
SEARCH_HYBRID_RRF_K = 60
# The literal leg now protects exact lexical answers that an earlier 1.5x
# experiment drowned. Re-measured against the independent 26-label benchmark,
# 1.5 improved three ranks across all three query strata with zero regressions
# (MRR 0.429 -> 0.446); 1.7 crossed the safe boundary and regressed two labels.
SEARCH_HYBRID_SEMANTIC_WEIGHT = 1.0
# The BM25 head bonus for a query that is NOT sentence-shaped (a term bag or
# identifier). Re-measured 2026-09-01 after adding recent live-agent queries
# and source/time/priority scopes: one instructed ANN leg plus a 3x top-two
# lexical head raised the 73-case offline fusion score from MRR 0.342 to 0.399,
# hit@1 16 -> 22, hit@5 33 -> 38, and found@50 55 -> 56. The narrower head
# avoids promoting middling lexical rows; sentence queries retain flat lexical
# weight because their BM25 head is often the wrong answer.
SEARCH_HYBRID_LEXICAL_HEAD_WEIGHT = 3.0
# The function words the app's sentence detector counts (searchSentenceWords in
# app/internal/query/search.go); the fuse repeats the test in SQL so the
# direct-SQL wrapper and the app agree on which queries get the head bonus.
SEARCH_SENTENCE_WORDS = (
    "a", "an", "the", "my", "our", "your", "their", "is", "are", "was", "were", "will",
    "would", "can", "of", "for", "with", "that", "this", "at", "on", "in", "to", "from",
    "and", "or", "by", "about", "how", "what", "when", "where", "why", "who", "which",
    "did", "does", "do", "should", "could", "me", "i",
)
SEARCH_SENTENCE_WORDS_SQL = ", ".join("'" + w + "'" for w in SEARCH_SENTENCE_WORDS)
SEARCH_HYBRID_LEXICAL_HEAD_RANKS = 2
# Filtered ANN recall depends on asking the iterative scan for a deep enough
# qualifying pool. The former four-vector fusion needed 1,000-2,000 rows per
# leg. With one instructed leg, re-collecting all semantic evidence at 400 rows
# on the expanded 73-case benchmark slightly improved MRR (0.399 -> 0.400) and
# hit@5 (38 -> 39), with hit@1, hit@10, and found@50 unchanged. This formula is
# 400 rows at benchmark depth 50 and grows to 800 for deep recall calls.
# Hybrid retrieval also runs a LITERAL-SUBSTRING leg, but only for a short
# query. Identifier-shaped questions ("admin/api-keys", a Drive file id, a
# person's name) are exactly where BM25 tokenization and embeddings both fail
# and literal matching wins: on the labeled benchmark the exact MODE scores MRR
# 0.518 on that stratum against hybrid's 0.245. Folding it in as a third fused
# leg took hybrid from MRR 0.292 to 0.403, hit@5 12 -> 15, and answered three
# queries that previously had nothing in the top 50.
#
# It is gated on query length because literal matching is not free, and a
# natural-language question gains nothing from it -- ungated it scored *worse*
# (0.374) while making every long query pay. Machine tokens search the bounded
# retrieval chunks; ordinary names retain the full-document exact path because
# chunk anchoring regressed one proper-name label. Weight 3 because a literal
# match on a short query is strong evidence, where a rank-1 BM25 hit on two
# common words is not.
SEARCH_HYBRID_EXACT_WEIGHT = 3.0
SEARCH_HYBRID_EXACT_MAX_WORDS = 3
# A literal match is evidence only while it is rare. A needle found in more
# chunks than this (one name matched 113,227, grouped for 7.4s) is a
# word every BM25 hit already contains, so the literal leg returns nothing for
# it. Only one of the 74 labeled needles exceeds it, and the leg never ranked
# that one's answer.
SEARCH_HYBRID_EXACT_MAX_CHUNK_MATCHES = 5000
# Planner row-estimate gate for search_hybrid_exact: common words spend 1.2-1.6s
# scanning search_chunks_text_trgm_idx only to exceed LIMIT 5001 and return 0
# rows. A ~1ms EXPLAIN (FORMAT JSON) skips scans whose planner estimate is
# already >4x the cap (giving 4x headroom against planner overestimates while
# skipping hopeless common needles like "meeting", "invoice", or common phrases).
SEARCH_HYBRID_EXACT_PLANNER_MAX_ROWS = SEARCH_HYBRID_EXACT_MAX_CHUNK_MATCHES * 4
# search_text_exact() raises below this needle length, so the leg must not be
# attempted for a shorter query.
SEARCH_HYBRID_EXACT_MIN_CHARS = 3
SEARCH_HYBRID_CANDIDATE_MULTIPLIER = 8
# Measured 2026-12-11 on cold production vectors: 250 matches 400's top-20
# 20/20 while cutting HNSW buffer touches by ~38% (1.16-1.56s -> 0.26-0.59s),
# staying above the 150 floor where voice-memo recall dropped on 2026-10-14.
SEARCH_HYBRID_MIN_CANDIDATES = 250
SEARCH_HYBRID_MAX_CANDIDATES = 800
# Agent-session chunks are only 3.05% of the global HNSW. Asking that index for
# 1000 qualifying rows made each query-vector leg scan ~97k embeddings and take
# 31.2s; two legs time out before fusion. LIMIT 40 took 2.25s. Agent sessions
# have p95 three chunks/event, so a 4x pool with a 40-row floor still gives a
# depth-10 search enough distinct event candidates. Drive keeps the deeper pool
# but obtains it with the source-first exact path below; every other scope uses
# the global HNSW until it gets its own evidence.
SEARCH_HYBRID_AGENT_CANDIDATE_MULTIPLIER = 4
SEARCH_HYBRID_AGENT_MIN_CANDIDATES = 40
SEARCH_HYBRID_AGENT_MAX_CANDIDATES = 200
# Embedding space for the semantic branch. 512-dim halfvec keeps ~10M chunks
# around 10 GB of vectors; models are OpenAI-compatible `/v1/embeddings`
# (cloud OpenAI, Gemini's compat endpoint, or a self-hosted server), requested
# with dimensions=512 (Matryoshka truncation).
SEARCH_EMBEDDING_DIMENSIONS = 512
SEARCH_EMBEDDING_DEFAULT_MODEL = "text-embedding-3-small"
# The semantic leg reads derived_search.chunk_vectors: one row per (chunk,
# model) carrying the vector AND its filter columns (adapter, occurred_at), so a
# scoped ANN scan filters on the row it is already reading. The old layout
# kept vectors per content sha and joined chunks for the filter: a scoped
# search walked the global HNSW graph probing a join for survivors, 10-20 s
# cold on 2026-10-14 for slack since a date. The three adapters that are 92%
# of chunks get a partition (heap + HNSW) each; everything else shares the
# default one. (catalog id, adapters); an empty tuple is the DEFAULT partition.
#: The semantic leg's router: a scoped slice up to this many vector rows is
#: scanned exactly; a larger one walks its partitions' HNSW graphs.
SEARCH_VECTOR_EXACT_SLICE_ROWS = 1_000_000
#: Worker cap for that exact scan. The function raises
#: max_parallel_workers_per_gather to it and lowers the parallel size
#: thresholds for its own statement: the slice is read through the small
#: occurred_at index, which on default thresholds sizes the scan at 3 workers.
SEARCH_VECTOR_EXACT_SCAN_WORKERS = 8
SEARCH_VECTOR_PARTITIONS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("search_chunk_vectors_gmail", ("gmail_email",)),
    ("search_chunk_vectors_slack", ("slack_message",)),
    ("search_chunk_vectors_slack_file", ("slack_file",)),
    ("search_chunk_vectors_other", ()),
)
# Timeline rows every search must exclude, beyond the per-row deleted flag.
SEARCH_DRIVE_EXCLUSION_SQL = (
    "NOT (t.adapter = 'drive_file' "
    "AND (COALESCE((t.metadata->>'trashed')::boolean, false) "
    "OR COALESCE((t.metadata->>'excluded')::boolean, false)))"
)

#: One partition's graph walk: the rows of its HNSW top-$5 for vector $4.
#: search_hybrid_semantic inlines it for a lone walk; the walk function runs
#: it per partition so several walks can share a Parallel Append. Both format
#: it with (relation, scope) from _semantic_partition_scope_sql.
SEMANTIC_ANN_BRANCH_SQL = """(SELECT v.adapter, v.event_id, v.chunk_id,
                        v.embedding OPERATOR(public.<=>) $4 AS distance
                    FROM %s v WHERE v.model = $1%s
                    ORDER BY v.embedding OPERATOR(public.<=>) $4 LIMIT $5)"""


def _semantic_partition_scope_sql(adapters: tuple[str, ...]) -> str:
    """The plpgsql expression for one partition's WHERE suffix.

    A dedicated partition holds one adapter, so only ``since`` narrows it; the
    default partition also filters ``sem_adapters``. Reads the plpgsql
    variables ``sem_adapters`` and ``since`` and emits ``$2``/``$3``.
    """
    if adapters:
        return "CASE WHEN since IS NULL THEN '' ELSE ' AND v.occurred_at >= $3' END"
    return (
        "CASE WHEN sem_adapters IS NULL THEN '' ELSE ' AND v.adapter = ANY ($2)' END"
        " || CASE WHEN since IS NULL THEN '' ELSE ' AND v.occurred_at >= $3' END"
    )


def _semantic_walk_function_sql() -> str:
    """search_hybrid_semantic_walk: one partition's graph walk as a function.

    PARALLEL SAFE so the semantic leg can hand each walk to its own worker
    (a LIMIT subquery is never planned on a worker). ``part`` is the
    1-based position in SEARCH_VECTOR_PARTITIONS.
    """
    whens = "\n                        ".join(
        f"WHEN {position} THEN $q$@{table}$q$"
        for position, (table, _) in enumerate(SEARCH_VECTOR_PARTITIONS, start=1)
    )
    scopes = "\n                        ".join(
        f"WHEN {position} THEN {_semantic_partition_scope_sql(adapters)}"
        for position, (_, adapters) in enumerate(SEARCH_VECTOR_PARTITIONS, start=1)
    )
    return f"""
            CREATE OR REPLACE FUNCTION @search_hybrid_semantic_walk(
                part integer,
                embedding_model text,
                sem_adapters text[],
                since timestamptz,
                qvec public.halfvec({SEARCH_EMBEDDING_DIMENSIONS}),
                lim integer
            )
            RETURNS TABLE (adapter text, event_id text, chunk_id text, distance double precision)
            LANGUAGE plpgsql
            SET jit = off
            STABLE
            -- Reads only and sets nothing (the caller sets hnsw.* before the
            -- walks start; workers inherit it), so a worker may run it.
            PARALLEL SAFE
            -- A walk reads thousands of pages cold; the cost makes the
            -- planner hand two or more of them to workers.
            COST 1000000
            ROWS {SEARCH_HYBRID_MAX_CANDIDATES}
            AS $walk$
            DECLARE
                relation text := CASE part
                        {whens}
                    END;
            BEGIN
                IF relation IS NULL THEN
                    RAISE EXCEPTION 'search_hybrid_semantic_walk: no partition %', part;
                END IF;
                RETURN QUERY EXECUTE format(
                    $q${SEMANTIC_ANN_BRANCH_SQL}$q$,
                    relation,
                    CASE part
                        {scopes}
                    END
                ) USING embedding_model, sem_adapters, since, qvec, lim;
            END;
            $walk$;
            """


def _semantic_partition_branches_sql() -> str:
    """search_hybrid_semantic's per-partition routing, one IF block each.

    A partition wholly in scope gets an unfiltered graph walk; otherwise its
    slice is sized by estimate and either joins the one combined exact scan
    (``exact_scans``) or gets a filtered graph walk of its own. A dedicated
    partition holds one adapter, so its adapter filter is a no-op and only
    ``since`` narrows it.
    """
    listed = [adapter for _, adapters in SEARCH_VECTOR_PARTITIONS for adapter in adapters]
    listed_array = "ARRAY[" + ", ".join(f"'{a}'" for a in listed) + "]::text[]"
    blocks = []
    for position, (table, adapters) in enumerate(SEARCH_VECTOR_PARTITIONS, start=1):
        scope = _semantic_partition_scope_sql(adapters)
        if adapters:
            in_scope = (
                "sem_adapters IS NULL OR sem_adapters && ARRAY["
                + ", ".join(f"'{a}'" for a in adapters)
                + "]::text[]"
            )
            whole = "since IS NULL"
        else:
            in_scope = (
                "sem_adapters IS NULL OR EXISTS (SELECT 1 FROM unnest(sem_adapters) a"
                f" WHERE a <> ALL ({listed_array}))"
            )
            whole = "sem_adapters IS NULL AND since IS NULL"
        blocks.append(
            f"""IF {in_scope} THEN
                    part_scope := {scope};
                    part_whole := {whole};
                    part_exact := false;
                    IF NOT part_whole THEN
                        EXECUTE format(
                            'EXPLAIN (FORMAT JSON) SELECT 1 FROM %s v WHERE TRUE%s',
                            $q$@{table}$q$,
                            replace(replace(part_scope,
                                '$2', format('%L::text[]', sem_adapters)),
                                '$3', format('%L::timestamptz', since))
                        ) INTO slice_plan;
                        part_exact := (slice_plan -> 0 -> 'Plan' ->> 'Plan Rows')::numeric
                            <= {SEARCH_VECTOR_EXACT_SLICE_ROWS};
                    END IF;
                    IF part_exact THEN
                        exact_scans := exact_scans || format(exact_scan, $q$@{table}$q$, part_scope);
                    ELSE
                        ann_branches := ann_branches || format(ann_branch, $q$@{table}$q$, part_scope);
                        walk_parts := walk_parts || {position};
                        has_filtered_walk := has_filtered_walk OR NOT part_whole;
                    END IF;
                END IF;"""
        )
    return "\n                ".join(blocks)


class SearchFunctions:
    """``PostgresWarehouse``'s generated search SQL, and the signature that says when it changed."""

    #: What these methods need from the warehouse that inherits them.
    _SEARCHABLE_TEXT_TABLES: tuple[str, ...]
    _SEARCH_PRIORITY_TOKENS: tuple[str, ...]
    _command: Callable[..., Any]
    _raw_command: Callable[..., Any]
    _object_schema: Callable[[str], str]
    _relation_exists: Callable[[str], bool]
    _search_text_alter_sql: Callable[[], str]
    pgvector_available: Callable[[], bool]
    sql_relation: Callable[[str], str]

    def _search_schema_signature(self) -> str:
        """Signature of everything that determines the generated search DDL.

        Derived from the source code of the generator method plus the searched
        table set and the source floor, so edits to search_text() DDL, adding a
        source, or changing the source floor force a one-time rebuild. If source
        introspection is unavailable, return an empty signature so the guard
        never matches and safely degrades to the old always-rebuild behavior.

        Anything the generator INTERPOLATES has to be in here too, or a
        deployment keeps serving the old function forever with no symptom.
        timeline.context()'s per-adapter branches come from
        TIMELINE_CONTEXT_STREAMS in timeline.py, so a registry edit that never
        touches this module would otherwise leave production on the previous
        conversation shapes.
        """
        try:
            source = inspect.getsource(type(self)._ensure_search_text_function)
        except (OSError, TypeError):
            return ""
        try:
            # Flipping pgvector availability (or the chunk tables appearing)
            # changes what the generator emits (search_hybrid), so it is part
            # of the signature: rolling the postgres image to one with pgvector
            # triggers exactly one rebuild that creates the hybrid function.
            hybrid_state = (
                f"{self.pgvector_available()}:{self._relation_exists('search_chunk_vectors')}"
            )
        except Exception:  # noqa: BLE001 - degrade to always-rebuild
            hybrid_state = "unknown"
        payload = "\n".join(
            [
                source,
                repr(SEARCH_SOURCE_DEFS),
                repr(sorted(SEARCH_SOURCE_ALIASES.items())),
                SEARCH_DRIVE_EXCLUSION_SQL,
                ",".join(sorted(self._SEARCHABLE_TEXT_TABLES)),
                str(SEARCH_TEXT_SOURCE_FLOOR),
                str(SEARCH_TEXT_MAX_RESULTS_CAP),
                str(SEARCH_TEXT_PREVIEW_CHARS),
                str(SEARCH_TEXT_BROAD_PER_BRANCH_CAP),
                str(SEARCH_TEXT_BROAD_POOL),
                str(SEARCH_TEXT_BROAD_SMALL_POOL),
                SEARCH_TEXT_SCAN_SEPARATOR,
                str(SEARCH_TEXT_DATED_SLICE_CAP),
                str(SEARCH_TEXT_DATED_SLICE_BYTES),
                repr(SEARCH_TEXT_LOOKED_UP_SOURCE_ADAPTERS),
                SEARCH_TEXT_LOW_VOLUME_ADAPTERS_SQL,
                SEARCH_TEXT_ATTENTION_PRIORITIES_SQL,
                timeline_context_branch_sql(),
                timeline_old_ref_sql(),
                ",".join(self._SEARCH_PRIORITY_TOKENS),
                str(SEARCH_TEXT_EXACT_PROBE_CAP),
                str(SEARCH_TEXT_EXACT_RECENT_ROWS),
                repr(SEARCH_TEXT_EXACT_TRGM_SHARDS),
                # repr() has the shard's fields and not the SQL they turn into.
                *(
                    f"{shard.in_scope('scope_adapters')} {shard.text('t.')} {shard.predicate('t.')}"
                    for shard in SEARCH_TEXT_EXACT_TRGM_SHARDS
                ),
                str(SEARCH_HYBRID_RRF_K),
                str(SEARCH_HYBRID_SEMANTIC_WEIGHT),
                str(SEARCH_HYBRID_CANDIDATE_MULTIPLIER),
                str(SEARCH_HYBRID_EXACT_WEIGHT),
                str(SEARCH_HYBRID_LEXICAL_HEAD_WEIGHT),
                str(SEARCH_HYBRID_LEXICAL_HEAD_RANKS),
                str(SEARCH_HYBRID_EXACT_MAX_WORDS),
                str(SEARCH_HYBRID_EXACT_MAX_CHUNK_MATCHES),
                str(SEARCH_HYBRID_EXACT_PLANNER_MAX_ROWS),
                str(SEARCH_HYBRID_MIN_CANDIDATES),
                str(SEARCH_HYBRID_MAX_CANDIDATES),
                str(SEARCH_HYBRID_AGENT_CANDIDATE_MULTIPLIER),
                str(SEARCH_HYBRID_AGENT_MIN_CANDIDATES),
                str(SEARCH_HYBRID_AGENT_MAX_CANDIDATES),
                str(SEARCH_EMBEDDING_DIMENSIONS),
                str(SEARCH_VECTOR_EXACT_SLICE_ROWS),
                str(SEARCH_VECTOR_EXACT_SCAN_WORKERS),
                repr(SEARCH_VECTOR_PARTITIONS),
                _semantic_partition_branches_sql(),
                _semantic_walk_function_sql(),
                hybrid_state,
            ]
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def _ensure_search_text_function(self) -> None:
        # search_text() is the default RANKED cross-source search path and
        # search_text_exact() is its literal-substring sibling; both read the
        # unified timeline's `search_text` document, rather than fanning out
        # over source-specific tables. Timeline adapters own the hard
        # normalization work: they pick the event timestamp, actor, context,
        # priority, stable ref, and full text document (including detail text
        # like Drive extracts, transcripts, and media enrichments).
        #
        # Output is (source, subsource, context, who, occurred_at, account,
        # ref, text, score) for both. `ref` is a timeline ref of the form
        # `<adapter>:<event_id>`; drill into timeline.events by adapter/event_id
        # (or use source_table/source_pk from that row) for source-specific rows.
        #
        # search_text() executes one BM25 top-k branch per coarse source so
        # broad searches cannot starve low-volume sources. All branches read the
        # same timeline_events_search_text_bm25_idx index and differ only in the
        # adapter filter and source label they return. search_text_exact() is a
        # regex match over the same document, newest first, served by the time
        # indexes and the trigram indexes (SEARCH_TEXT_EXACT_TRGM_SHARDS).

        def adapter_filter(adapters: tuple[str, ...]) -> str:
            if len(adapters) == 1:
                return f"t.adapter = '{adapters[0]}'"
            adapter_list = ", ".join(f"'{adapter}'" for adapter in adapters)
            return f"t.adapter IN ({adapter_list})"

        def branch(
            source: str,
            adapters: tuple[str, ...],
            subsource: str,
            *,
            high_volume_indexes: tuple[str, ...] = ("timeline_events_search_text_bm25_idx",),
            low_volume_index: str = "timeline_events_search_text_bm25_lowvol_idx",
            extra_where: str = "",
        ) -> tuple[str, str]:
            # Score through the index that COVERS this branch's adapters.
            # vchord-bm25 raises when the named index is not the one the plan
            # used, and a low-volume branch's adapter filter is fully covered by
            # the partial index -- so naming the global index there is a branch
            # failure waiting for a plan flip. It is also the fast plan.
            def _single_scan(index_name: str, shard_where: str = "") -> str:
                rank = f"t.search_text <@> to_bm25query(%1$L, '{index_name}')"
                scored_text = (
                    f"(CASE WHEN octet_length(t.search_text) > {SEARCH_TEXT_SCORE_SCAN_CHARS} "
                    f"THEN left(t.search_text, {SEARCH_TEXT_SCORE_SCAN_CHARS}) "
                    "ELSE t.search_text END)"
                )
                # The size test comes first: it is free, and it keeps a document
                # of ordinary size from being scored twice.
                score_expr = (
                    f"(CASE WHEN octet_length(t.search_text) > {SEARCH_TEXT_SCORE_SCAN_CHARS} "
                    f"AND ({scored_text} <@> to_bm25query(%1$L, '{index_name}')) = 0 "
                    f"THEN (-1e-9)::real "
                    f"ELSE ({scored_text} <@> to_bm25query(%1$L, '{index_name}'))::real END)"
                )
                # The priority filter is pushed into the branch WHERE, not
                # applied to the branch's results: filtering after a top-k scan
                # returns the top-k of the WHOLE corpus intersected with the
                # tier, which for 'self' (503k of 48M rows) is almost always
                # empty. Served by timeline_events_priority_time_idx.
                where_sql = (
                    f"({adapter_filter(adapters)}) "
                    "AND t.search_text != '' "
                    "AND NOT COALESCE((t.metadata->>'deleted')::boolean, false) "
                    "AND (%3$L::timestamptz IS NULL OR t.occurred_at >= %3$L::timestamptz) "
                    "AND (%4$L::text[] IS NULL OR t.priority::text = ANY (%4$L::text[]))"
                    f"{extra_where}{shard_where}"
                )
                if source == "google_drive":
                    where_sql += f" AND {SEARCH_DRIVE_EXCLUSION_SQL}"
                return (
                    f"SELECT '{source}'::text AS source, {subsource} AS subsource, "
                    "t.context AS context, t.actor AS who, t.occurred_at AS occurred_at, "
                    "COALESCE(t.source_pk->>'account', t.metadata->>'account', '') AS account, "
                    "t.adapter || ':' || t.event_id AS ref, @search_text_preview(t.search_text, %1$L) AS text, "
                    f"{score_expr} AS score, t.title AS title, "
                    "t.source_table AS source_table, t.source_pk AS source_pk, "
                    "t.priority::text AS priority "
                    "FROM @timeline_events t "
                    f"WHERE {where_sql} ORDER BY {rank} LIMIT %2$s"
                )

            if source in SEARCH_TEXT_HIGH_VOLUME_SOURCES:
                if len(high_volume_indexes) == 1:
                    return (source, _single_scan(high_volume_indexes[0]))
                shard_scans = [
                    _single_scan(
                        index_name,
                        f" AND {search_text_pool_shard_sql('t.event_id', shard)}",
                    )
                    for shard, index_name in enumerate(high_volume_indexes)
                ]
                return (source, SEARCH_TEXT_SCAN_SEPARATOR.join(shard_scans))
            return (source, _single_scan(low_volume_index))

        branches = [branch(*definition) for definition in SEARCH_SOURCE_DEFS]
        global_sharded_branches = [
            branch(
                *definition,
                high_volume_indexes=SEARCH_TEXT_GLOBAL_SHARD_INDEXES,
                low_volume_index="timeline_events_search_text_bm25_lowvol_idx",
            )
            for definition in SEARCH_SOURCE_DEFS
        ]
        attention_branches = [
            branch(
                *definition,
                high_volume_indexes=SEARCH_TEXT_ATTENTION_SHARD_INDEXES,
                low_volume_index="timeline_events_search_text_bm25_attention_lowvol_idx",
                extra_where=f" AND t.priority IN ({SEARCH_TEXT_ATTENTION_PRIORITIES_SQL})",
            )
            for definition in SEARCH_SOURCE_DEFS
        ]
        agent_work_branches = [
            branch(
                *definition,
                high_volume_indexes=SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES,
                low_volume_index="timeline_events_search_text_bm25_agent_work_lowvol_idx",
                extra_where=f" AND t.priority IN ({SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL})",
            )
            for definition in SEARCH_SOURCE_DEFS
        ]

        # The BROAD (unscoped) path. It does not touch the branch array at all:
        # both partitions are index-ordered scans of a BM25 index, the pool
        # carries only ranking keys (never the multi-MB document), and the
        # surviving rows are hydrated by primary key afterwards.
        low_volume_list = SEARCH_TEXT_LOW_VOLUME_ADAPTERS_SQL
        pool_source_case = (
            "CASE t.adapter "
            + " ".join(
                f"WHEN '{adapter}' THEN '{source}'"
                for source, adapters, _ in SEARCH_SOURCE_DEFS
                for adapter in adapters
            )
            + " END"
        )
        pool_subsource_case = (
            "CASE "
            + " ".join(
                f"WHEN {adapter_filter(adapters)} THEN {subsource}"
                for source, adapters, subsource in SEARCH_SOURCE_DEFS
            )
            + " ELSE t.kind END"
        )
        pool_where = (
            "t.search_text != '' "
            "AND NOT COALESCE((t.metadata->>'deleted')::boolean, false) "
            "AND (since IS NULL OR t.occurred_at >= since) "
            "AND (priorities IS NULL OR t.priority::text = ANY (priorities)) "
            f"AND {SEARCH_DRIVE_EXCLUSION_SQL}"
        )

        # The pool carries the scan's ORDINAL, not its score. Each partition is
        # `ORDER BY <bm25 operator> LIMIT n`, so its rows already emerge in
        # exact descending relevance order and the ordinal IS the rank -- while
        # the score column re-runs the operator over every pooled document.
        # Measured on the production corpus 2026-08-26, collecting the pool the
        # way the function actually collects it (one array_agg statement, not
        # `count(*)`, which lets the planner delete the unused expression and
        # made an earlier measurement of this read as free): 5000 high-volume
        # rows cost 350ms with the score column and 108ms without; a broad
        # search's two partitions cost 575ms with and 85ms without; and with
        # `priorities => ARRAY['self']`, where every surviving document is one
        # of Zach's own large ones, 11.5s with and 0.47s without.
        # The ordinal is safe where `bm25_get_current_score()` is not: it is
        # assigned AFTER an explicit ORDER BY, so it is right whatever plan the
        # planner picked, including the seq-scan-and-sort plan a small or new
        # table gets. The helper returns a garbage constant on exactly that
        # plan, which is why tests/test_postgres_warehouse.py bans it.
        # search_text_pool_partition() counts the rows as the scan returns them.
        # A row_number() around the scan would make the scan a subquery, whose
        # index the planner is free to change (SEARCH_TEXT_SCAN_SEPARATOR).
        def pool_partition(
            adapter_sql: str,
            index_name: str,
            limit: int,
            part: int,
            extra_where: str = "",
        ) -> str:
            rank = f"t.search_text <@> to_bm25query(query, '{index_name}')"
            return (
                "SELECT t.adapter, t.event_id, "
                f"{pool_source_case} AS source, {part} AS part "
                "FROM @timeline_events t "
                f"WHERE {pool_where} AND {adapter_sql}{extra_where} "
                f"ORDER BY {rank} LIMIT {limit}"
            )

        def two_partition_pool(
            high_index: str, low_index: str, high_part: int, low_part: int, extra_where: str = ""
        ) -> list[tuple[int, str]]:
            return [
                (
                    high_part,
                    pool_partition(
                        f"t.adapter NOT IN ({low_volume_list})",
                        high_index,
                        SEARCH_TEXT_BROAD_POOL,
                        high_part,
                        extra_where,
                    ),
                ),
                (
                    low_part,
                    pool_partition(
                        f"t.adapter IN ({low_volume_list})",
                        low_index,
                        SEARCH_TEXT_BROAD_SMALL_POOL,
                        low_part,
                        extra_where,
                    ),
                ),
            ]

        broad_pool_parts = two_partition_pool(
            "timeline_events_search_text_bm25_idx",
            "timeline_events_search_text_bm25_lowvol_idx",
            SEARCH_TEXT_POOL_PART_HIGH_VOLUME,
            SEARCH_TEXT_POOL_PART_LOW_VOLUME,
        )
        # The pool is issued as ONE-SHOT dynamic SQL with the query text
        # inlined as a literal, never as a cached plan with the query as a
        # parameter. Measured 2026-09-19 on production, same words, same
        # session: the pool as a static plpgsql statement (an SPI cached plan)
        # took 14-28s on queries whose matches include a few multi-megabyte
        # `self`-tier documents, while the identical statement issued with the
        # query as a literal took 4-190ms -- and a PREPAREd statement was slow
        # under force_custom_plan too, so it is the cached-plan path itself,
        # not generic-vs-custom. Only the query needs to be a literal;
        # `priorities` and `since` are ordinary parameters passed with USING.
        def one_shot_pool(pool_sql: str) -> str:
            return (
                pool_sql.replace("to_bm25query(query,", "to_bm25query(%1$L,")
                .replace("(since IS NULL OR t.occurred_at >= since)", "($2 IS NULL OR t.occurred_at >= $2)")
                .replace(
                    "(priorities IS NULL OR t.priority::text = ANY (priorities))",
                    "($1 IS NULL OR t.priority::text = ANY ($1))",
                )
            )

        # The literal-substring statements -- search_text_exact()'s scan and
        # search_hybrid_exact()'s literal leg -- are one-shot dynamic SQL too,
        # with the needles and ILIKE patterns inlined, for a different reason:
        # here it IS generic-vs-custom. Measured 2026-10-26 on production with
        # plan_cache_mode = force_generic_plan: the generic plan for the
        # timeline scan walks timeline_events_time_idx backwards and filters
        # every row (a no-match needle hit the 60s timeout, 'Zorbin Hall' took
        # 25.7s), and the chunk-count probe became a Seq Scan over the whole
        # chunk heap. With the pattern as a literal, the planner can see its
        # trigrams and both use their trigram index. plpgsql switches a static
        # statement to that cached generic plan after its fifth call on a
        # connection whenever the generic plan does not look more expensive,
        # so pooled connections hit it while a fresh psql session did not.
        # This escapes a fragment spliced into a format() template, so
        # format() reads only the %N$L codes written beside it.
        def exact_one_shot(fragment: str) -> str:
            return fragment.replace("%", "%%")

        # search_text_exact()'s eligibility and scope, shared across its stages;
        # $1-$6 are sources, since, priorities, the row limit, the probe's
        # matched ctids, and the resolved adapter list (scope_adapters).
        # Concatenating '' to t.adapter keeps the filter in memory on the
        # trigram/time/source/priority scan instead of diverting a mid-size
        # adapter (like apple_message, 185k rows) into a serial BitmapAnd or
        # full-adapter scan+sort on timeline_events_pkey (adapter, event_id).
        exact_table_scope_filters = (
            "NOT COALESCE((t.metadata->>'deleted')::boolean, false)\n"
            "                          AND " + SEARCH_DRIVE_EXCLUSION_SQL + "\n"
            "                          AND ($6 IS NULL OR (t.adapter || '') = ANY ($6))\n"
            "                          AND ($2 IS NULL OR t.occurred_at >= $2)\n"
            "                          AND ($3 IS NULL OR t.priority::text = ANY ($3))"
        )
        exact_scope_filters = (
            exact_table_scope_filters
            + "\n                          AND ($1 IS NULL OR map.source = ANY ($1))"
        )

        # The ATTENTION pool: the identical two-partition shape, taken from the
        # partial indexes that contain only the attention tiers
        # (SEARCH_TEXT_ATTENTION_PRIORITIES). Used only when
        # the requested tiers are a SUBSET of those -- a call for `noise` or an
        # unscoped call cannot be answered from an index that does not hold
        # those rows, and answering it from there would return silently empty
        # results, the worst failure mode this layer has.
        #
        # The literal tier predicate is REQUIRED, not belt-and-braces. A
        # partial index is usable only when the planner can prove the query
        # implies its predicate, and `priorities` is a runtime array parameter
        # it can prove nothing about. Without the literal the planner falls
        # back to the global index and vchord-bm25 raises, because
        # to_bm25query() pins an index by name and checks the plan used it.
        # The runtime `priorities` filter in pool_where still does the actual
        # selection (a call for just `self` must not return `direct`).
        # The scoped pools take their high-volume partition from hash shards
        # (SEARCH_TEXT_POOL_SHARDS), each a partial index whose predicate the
        # scan repeats literally, SEARCH_TEXT_POOL_SHARD_DEPTH rows each, so
        # the heap visits run on one worker per shard. The low-volume
        # partition stays one index: its sources live there whole.
        def sharded_pool(
            shard_indexes: tuple[str, ...],
            low_index: str,
            shard_parts: tuple[int, ...],
            low_part: int,
            extra_where: str,
        ) -> list[tuple[int, str]]:
            return [
                (
                    part,
                    pool_partition(
                        f"t.adapter NOT IN ({low_volume_list})",
                        index_name,
                        SEARCH_TEXT_POOL_SHARD_DEPTH,
                        part,
                        f"{extra_where} AND {search_text_pool_shard_sql('t.event_id', shard)}",
                    ),
                )
                for shard, (index_name, part) in enumerate(
                    zip(shard_indexes, shard_parts, strict=True)
                )
            ] + [
                (
                    low_part,
                    pool_partition(
                        f"t.adapter IN ({low_volume_list})",
                        low_index,
                        SEARCH_TEXT_BROAD_SMALL_POOL,
                        low_part,
                        extra_where,
                    ),
                )
            ]

        global_sharded_pool_parts = sharded_pool(
            SEARCH_TEXT_GLOBAL_SHARD_INDEXES,
            "timeline_events_search_text_bm25_lowvol_idx",
            SEARCH_TEXT_POOL_PART_GLOBAL_HIGH_VOLUME_SHARDS,
            SEARCH_TEXT_POOL_PART_LOW_VOLUME,
            "",
        )
        attention_pool_parts = sharded_pool(
            SEARCH_TEXT_ATTENTION_SHARD_INDEXES,
            "timeline_events_search_text_bm25_attention_lowvol_idx",
            SEARCH_TEXT_POOL_PART_ATTENTION_HIGH_VOLUME_SHARDS,
            SEARCH_TEXT_POOL_PART_ATTENTION_LOW_VOLUME,
            f" AND t.priority IN ({SEARCH_TEXT_ATTENTION_PRIORITIES_SQL})",
        )
        # The AGENT-WORK pool: the same shape again over the partial indexes
        # that hold only `self` and `background`, for the prior-agent-work
        # scope the attention pair cannot serve. Same literal-predicate rule,
        # same subset rule (chosen in search_text_pool, after attention).
        agent_work_pool_parts = sharded_pool(
            SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES,
            "timeline_events_search_text_bm25_agent_work_lowvol_idx",
            SEARCH_TEXT_POOL_PART_AGENT_WORK_HIGH_VOLUME_SHARDS,
            SEARCH_TEXT_POOL_PART_AGENT_WORK_LOW_VOLUME,
            f" AND t.priority IN ({SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL})",
        )
        # The pool's partitions run side by side, one per worker. Each is an
        # index-ordered BM25 scan that fetches its heap rows one at a time,
        # so in one backend the pool cost the SUM of its partitions (prod,
        # 2026-11-11, cold, 'contract renewal' scoped to self/direct/cc:
        # 13.1 s for the 5,000-row partition, then 1.65 s for the 800-row
        # one). A LIMIT subquery is never planned on a worker and plpgsql's
        # SELECT INTO never runs a parallel plan, so each partition is a
        # PARALLEL SAFE function and the pool function returns their Parallel
        # Append through RETURN QUERY EXECUTE. Rows are the partitions' rows.
        pool_partition_whens = "\n                        ".join(
            f"WHEN {part} THEN $part${one_shot_pool(sql)}$part$"
            for part, sql in (
                broad_pool_parts
                + global_sharded_pool_parts[:-1]
                + attention_pool_parts
                + agent_work_pool_parts
            )
        )

        def pool_indexes_ready(names: tuple[str, ...]) -> str:
            regclasses = ",\n".join(
                f"                                to_regclass('{name}')" for name in names
            )
            return (
                "(\n"
                "                          SELECT count(*) FROM pg_catalog.pg_index i\n"
                "                          WHERE i.indisvalid AND i.indisready\n"
                "                            AND i.indexrelid IN (\n"
                f"{regclasses}\n"
                "                            )\n"
                f"                      ) = {len(names)}"
            )

        def pool_union(parts: list[tuple[int, str]]) -> str:
            return " UNION ALL ".join(
                f"SELECT * FROM @search_text_pool_partition($1, {part}, $2, $3)"
                for part, _ in parts
            )

        search_text_pool_functions_sql = (
            r"""
            CREATE OR REPLACE FUNCTION @search_text_pool_partition(
                query text,
                partition_number integer,
                priorities text[],
                since timestamptz
            )
            RETURNS TABLE (adapter text, event_id text, source text, part integer, pool_rank bigint)
            LANGUAGE plpgsql
            SET jit = off
            STABLE
            -- Reads only and sets nothing (the caller pins enable_sort off
            -- before the workers start; they inherit it), so a worker may run it.
            PARALLEL SAFE
            COST 10000000
            ROWS """
            + str(SEARCH_TEXT_BROAD_POOL)
            + r"""
            AS $partition$
            DECLARE
                partition_sql text := CASE partition_number
                        """
            + pool_partition_whens
            + r"""
                    END;
            BEGIN
                IF partition_sql IS NULL THEN
                    RAISE EXCEPTION 'search_text_pool_partition: no partition %', partition_number;
                END IF;
                -- One-shot: the query reaches the planner as a literal.
                pool_rank := 0;
                FOR adapter, event_id, source, part IN
                    EXECUTE format(partition_sql, query) USING priorities, since
                LOOP
                    pool_rank := pool_rank + 1;
                    RETURN NEXT;
                END LOOP;
            END;
            $partition$;
            CREATE OR REPLACE FUNCTION @search_text_pool(
                query text,
                attention boolean,
                priorities text[],
                since timestamptz
            )
            RETURNS TABLE (adapter text, event_id text, source text, part integer, pool_rank bigint)
            LANGUAGE plpgsql
            SET jit = off
            VOLATILE
            AS $pool$
            DECLARE
                saved_workers text := current_setting('max_parallel_workers_per_gather');
            BEGIN
                -- A scoped pool is one shard per process: its Parallel Append
                -- needs a worker for every child but the one the leader runs.
                -- set_config(..., true) is transaction-local, so an error
                -- before the restore below cannot leak the setting.
                IF saved_workers::integer < """ + str(SEARCH_TEXT_POOL_SHARDS) + r""" THEN
                    PERFORM set_config('max_parallel_workers_per_gather', '""" + str(SEARCH_TEXT_POOL_SHARDS) + r"""', true);
                END IF;
                -- A scoped pool needs every one of its indexes built and
                -- valid: the shards are CONCURRENTLY builds a deploy may not
                -- have finished, to_bm25query() raises on an index that is not
                -- there, and the shards that do exist hold only part of the
                -- scope. Until then the scope keeps the slower general pool.
                IF attention AND """ + pool_indexes_ready(
                    (*SEARCH_TEXT_ATTENTION_SHARD_INDEXES, "timeline_events_search_text_bm25_attention_lowvol_idx")
                ) + r""" THEN
                    RETURN QUERY EXECUTE $q$"""
            + pool_union(attention_pool_parts)
            + r"""$q$ USING query, priorities, since;
                -- Agent work: only when every requested tier is in the
                -- agent-work indexes (anything else would come back silently
                -- empty), and only once all of them are built and valid.
                ELSIF priorities IS NOT NULL
                      AND priorities <@ ARRAY["""
            + SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL
            + r"""]
                      AND """ + pool_indexes_ready(
                    (*SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES, "timeline_events_search_text_bm25_agent_work_lowvol_idx")
                ) + r""" THEN
                    RETURN QUERY EXECUTE $q$"""
            + pool_union(agent_work_pool_parts)
            + r"""$q$ USING query, priorities, since;
                -- Global sharded pool: once all three global shards are valid,
                -- unscoped broad searches run across 4 parallel workers (3
                -- shards + lowvol) instead of one serial 5,000-row scan.
                ELSIF """ + pool_indexes_ready(
                    (*SEARCH_TEXT_GLOBAL_SHARD_INDEXES, "timeline_events_search_text_bm25_lowvol_idx")
                ) + r""" THEN
                    RETURN QUERY EXECUTE $q$"""
            + pool_union(global_sharded_pool_parts)
            + r"""$q$ USING query, priorities, since;
                ELSE
                    RETURN QUERY EXECUTE $q$"""
            + pool_union(broad_pool_parts)
            + r"""$q$ USING query, priorities, since;
                END IF;
                PERFORM set_config('max_parallel_workers_per_gather', saved_workers, true);
            END;
            $pool$;
            """
        )
        # Scoring a candidate needs the index its partition was scanned
        # through: the two partitions are two BM25 corpora with their own
        # statistics, so a low-volume row scored against the global index is
        # not the number the merge was built on.
        # octet_length reads the stored size without detoasting; left() of a
        # compressed value decompresses only the slice it returns.
        broad_candidate_prefix_scored_sql = (
            f"(octet_length(t.search_text) > {SEARCH_TEXT_SCORE_SCAN_CHARS})"
        )
        broad_candidate_scored_text_sql = (
            f"(CASE WHEN {broad_candidate_prefix_scored_sql} "
            f"THEN left(t.search_text, {SEARCH_TEXT_SCORE_SCAN_CHARS}) "
            "ELSE t.search_text END)"
        )
        broad_candidate_score_sql = (
            f"CASE WHEN c.part = {SEARCH_TEXT_POOL_PART_HIGH_VOLUME} "
            f"THEN ({broad_candidate_scored_text_sql} <@> "
            "to_bm25query(query, 'timeline_events_search_text_bm25_idx'))::real "
            f"WHEN c.part = {SEARCH_TEXT_POOL_PART_LOW_VOLUME} "
            f"THEN ({broad_candidate_scored_text_sql} <@> "
            "to_bm25query(query, 'timeline_events_search_text_bm25_lowvol_idx'))::real "
            + "".join(
                f"WHEN c.part = {part} "
                f"THEN ({broad_candidate_scored_text_sql} <@> "
                f"to_bm25query(query, (SELECT '{name}'::text)))::real "
                for part, name in zip(
                    SEARCH_TEXT_POOL_PART_GLOBAL_HIGH_VOLUME_SHARDS,
                    SEARCH_TEXT_GLOBAL_SHARD_INDEXES,
                    strict=True,
                )
            )
            + "".join(
                # Shards are CONCURRENTLY builds: a sub-SELECT name, see below.
                f"WHEN c.part = {part} "
                f"THEN ({broad_candidate_scored_text_sql} <@> "
                f"to_bm25query(query, (SELECT '{name}'::text)))::real "
                for part, name in zip(
                    SEARCH_TEXT_POOL_PART_ATTENTION_HIGH_VOLUME_SHARDS,
                    SEARCH_TEXT_ATTENTION_SHARD_INDEXES,
                    strict=True,
                )
            )
            + f"WHEN c.part = {SEARCH_TEXT_POOL_PART_ATTENTION_LOW_VOLUME} "
            f"THEN ({broad_candidate_scored_text_sql} <@> "
            "to_bm25query(query, "
            "'timeline_events_search_text_bm25_attention_lowvol_idx'))::real "
            # The shard and agent-work index names are scalar sub-SELECTs, not
            # literals. to_bm25query() is IMMUTABLE, so with both arguments
            # constant the planner folds it while planning -- in every arm,
            # reached or not -- and it raises when the index is missing.
            # search_text_pool only uses an index once it is built, but the
            # fold would still fail every broad search during the deploy that
            # builds it. An InitPlan is evaluated only when its arm is reached.
            + "".join(
                f"WHEN c.part = {part} "
                f"THEN ({broad_candidate_scored_text_sql} <@> "
                f"to_bm25query(query, (SELECT '{name}'::text)))::real "
                for part, name in zip(
                    SEARCH_TEXT_POOL_PART_AGENT_WORK_HIGH_VOLUME_SHARDS,
                    SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES,
                    strict=True,
                )
            )
            + f"WHEN c.part = {SEARCH_TEXT_POOL_PART_AGENT_WORK_LOW_VOLUME} "
            f"THEN ({broad_candidate_scored_text_sql} <@> "
            "to_bm25query(query, "
            "(SELECT 'timeline_events_search_text_bm25_agent_work_lowvol_idx'::text)))::real "
            # Deliberately no ELSE: every partition names itself. A catch-all
            # would score a future partition's rows against whichever corpus
            # happened to be last, which is a WRONG number rather than a
            # missing one. An unscored partition yields NULL and is dropped by
            # the `score < 0` guard below, and
            # test_search_text_broad_candidates_are_scored_through_their_own_partition_index
            # fails the moment a declared part has no branch here.
            "END"
        )

        # The dated slice scored directly: the pool's columns, for the rows whose
        # ctids are $1. Each row is scored through the index the pool would have
        # scanned it with, on the same bounded prefix. A row only counts when it
        # matches: an index scan emits nothing else, but here a huge document
        # whose prefix scores zero may hold no query word at all, so it is
        # scored whole before it gets the last-place score.
        def dated_slice_pool(
            shard_indexes: tuple[str, ...],
            low_index: str,
            shard_parts: tuple[int, ...],
            low_part: int,
        ) -> str:
            shards = list(enumerate(zip(shard_indexes, shard_parts, strict=True)))
            part_case = (
                f"CASE WHEN t.adapter IN ({low_volume_list}) THEN {low_part} "
                + " ".join(
                    f"WHEN {search_text_pool_shard_sql('t.event_id', shard)} THEN {part}"
                    for shard, (_, part) in shards
                )
                + " END"
            )

            def score_case(text_sql: str) -> str:
                scored = [(low_part, low_index), *((part, name) for _, (name, part) in shards)]
                return (
                    "CASE c.part "
                    + " ".join(
                        f"WHEN {part} THEN ({text_sql} <@> to_bm25query(%1$L, '{name}'))::real"
                        for part, name in scored
                    )
                    + " END"
                )

            # nullif() scores the prefix once, and only a zero there reads the
            # whole document: SEARCH_TEXT_DATED_SLICE_BYTES counts those two.
            return (
                "WITH scored AS MATERIALIZED ( "
                "SELECT t.adapter, t.event_id, "
                f"{pool_source_case} AS source, c.part, "
                f"CASE WHEN NOT {broad_candidate_prefix_scored_sql} "
                f"THEN {score_case('t.search_text')} "
                f"ELSE coalesce(nullif({score_case(broad_candidate_scored_text_sql)}, 0), "
                f"CASE WHEN {score_case('t.search_text')} < 0 THEN (-1e-9)::real ELSE 0::real END) "
                "END AS score "
                "FROM @timeline_events t "
                f"CROSS JOIN LATERAL (SELECT {part_case} AS part) c "
                "WHERE t.ctid = ANY ($1) ), "
                "ranked AS ( SELECT s.*, row_number() OVER ( "
                "PARTITION BY s.part ORDER BY s.score, s.adapter, s.event_id ) AS pool_rank "
                "FROM scored s WHERE s.score < 0 ) "
                "SELECT array_agg(r.adapter), array_agg(r.event_id), array_agg(r.source), "
                "array_agg(r.part), array_agg(r.pool_rank), array_agg(r.score) FROM ranked r"
            )

        dated_global_pool_sql = dated_slice_pool(
            SEARCH_TEXT_GLOBAL_SHARD_INDEXES,
            "timeline_events_search_text_bm25_lowvol_idx",
            SEARCH_TEXT_POOL_PART_GLOBAL_HIGH_VOLUME_SHARDS,
            SEARCH_TEXT_POOL_PART_LOW_VOLUME,
        )
        dated_attention_pool_sql = dated_slice_pool(
            SEARCH_TEXT_ATTENTION_SHARD_INDEXES,
            "timeline_events_search_text_bm25_attention_lowvol_idx",
            SEARCH_TEXT_POOL_PART_ATTENTION_HIGH_VOLUME_SHARDS,
            SEARCH_TEXT_POOL_PART_ATTENTION_LOW_VOLUME,
        )
        dated_agent_work_pool_sql = dated_slice_pool(
            SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES,
            "timeline_events_search_text_bm25_agent_work_lowvol_idx",
            SEARCH_TEXT_POOL_PART_AGENT_WORK_HIGH_VOLUME_SHARDS,
            SEARCH_TEXT_POOL_PART_AGENT_WORK_LOW_VOLUME,
        )

        # Run each source branch independently so a missing/unusable BM25 index
        # (for example during a deploy before the timeline index finishes) drops
        # search results rather than making the read-only query surface error.
        branch_sources_array = ", ".join(f"'{source}'" for source, _ in branches)
        branch_sql_array = ",\n                        ".join(f"$b${sql}$b$" for _, sql in branches)
        global_sharded_branch_sql_array = ",\n                        ".join(
            f"$b${sql}$b$" for _, sql in global_sharded_branches
        )
        attention_branch_sql_array = ",\n                        ".join(
            f"$b${sql}$b$" for _, sql in attention_branches
        )
        agent_work_branch_sql_array = ",\n                        ".join(
            f"$b${sql}$b$" for _, sql in agent_work_branches
        )
        distinct_sources = sorted({source for source, _ in branches})
        search_text_sources_values = ", ".join(f"('{source}')" for source in distinct_sources)
        # search_text_exact() runs as ONE scan over the timeline document, so
        # its source filter is an adapter -> token map and its subsource is a
        # CASE over the same defs the ranked branches are generated from.
        adapter_timeline_sources = {
            adapter.name: adapter.source for adapter in TIMELINE_ADAPTERS
        }
        adapter_source_values = ", ".join(
            f"('{adapter}', '{source}')"
            for source, adapters, _ in SEARCH_SOURCE_DEFS
            for adapter in adapters
        )
        adapter_timeline_source_values = ", ".join(
            f"('{adapter}', '{adapter_timeline_sources.get(adapter, source)}')"
            for source, adapters, _ in SEARCH_SOURCE_DEFS
            for adapter in adapters
        )
        subsource_whens = "\n                    ".join(
            f"WHEN {adapter_filter(adapters)} THEN {subsource}"
            for source, adapters, subsource in SEARCH_SOURCE_DEFS
            if subsource != "t.kind"
        )
        exact_subsource_case = (
            "CASE\n                    "
            + subsource_whens
            + "\n                    ELSE t.kind\n                END"
        )
        # Familiar-name aliases resolve to canonical tokens before validation,
        # in both functions, so 'apple_messages' works instead of round-tripping
        # a RAISE at the caller. Generated as a CASE from SEARCH_SOURCE_ALIASES.
        alias_whens = "\n                            ".join(
            f"WHEN '{alias}' THEN '{token}'"
            for alias, token in sorted(SEARCH_SOURCE_ALIASES.items())
        )
        alias_case = (
            "CASE s.token\n                            "
            + alias_whens
            + "\n                            ELSE s.token\n                        END"
        )
        sources_alias_sql = (
            "IF sources IS NOT NULL THEN\n"
            "                    sources := ARRAY(\n"
            "                        SELECT " + alias_case + "\n"
            "                        FROM unnest(sources) AS s(token)\n"
            "                    );\n"
            "                END IF;"
        )
        # Resolves `sources` tokens to the adapters they cover, and then to the
        # timeline.events.source values those adapters write, so a scan can use
        # the (source, occurred_at) index. Shared by both search functions: one
        # source value can hold several adapters' rows (`muse`), and one adapter
        # can write several source values (agent sessions).
        scope_adapters_sql = (
            r"""SELECT array_agg(DISTINCT map.adapter)
                      INTO scope_adapters
                      FROM (VALUES """
            + adapter_source_values
            + r""") AS map(adapter, source)
                     WHERE map.source = ANY (sources);"""
        )
        scope_timeline_sources_sql = (
            r"""WITH RECURSIVE distinct_sources AS (
                        (SELECT t.source, t.adapter
                         FROM @timeline_events t
                         WHERE t.source IS NOT NULL
                         ORDER BY t.source ASC, t.occurred_at DESC
                         LIMIT 1)
                        UNION ALL
                        SELECT next_row.source, next_row.adapter
                        FROM distinct_sources s
                        CROSS JOIN LATERAL (
                            SELECT t.source, t.adapter
                            FROM @timeline_events t
                            WHERE t.source > s.source
                            ORDER BY t.source ASC, t.occurred_at DESC
                            LIMIT 1
                        ) next_row
                    )
                    SELECT coalesce(array_agg(DISTINCT u.source), '{}'::text[])
                      INTO scope_timeline_sources
                      FROM (
                          SELECT ts.timeline_source AS source
                          FROM (VALUES """
            + adapter_timeline_source_values
            + r""") AS ts(adapter, timeline_source)
                          WHERE ts.adapter = ANY (scope_adapters)
                          UNION ALL
                          -- Keep a shared timeline source (such as 'muse',
                          -- written by both muse_file and agent_session*) even
                          -- when another adapter owns its newest row: probe
                          -- timeline_events_pkey for the '<source>|...' event_id
                          -- prefix agent_session* uses, and fall back to the 32
                          -- newest rows of that source for any other event_id shape.
                          SELECT d.source
                          FROM distinct_sources d
                          WHERE d.adapter = ANY (scope_adapters)
                             OR EXISTS (
                                 SELECT 1
                                 FROM @timeline_events t
                                 WHERE t.adapter = ANY (scope_adapters)
                                   AND t.event_id >= d.source || '|'
                                   AND t.event_id <= d.source || '|zzzzzzzz'
                                   AND t.source = d.source
                             )
                             OR EXISTS (
                                 SELECT 1
                                 FROM (
                                     SELECT t.adapter
                                     FROM @timeline_events t
                                     WHERE t.source = d.source
                                     ORDER BY t.occurred_at DESC
                                     LIMIT 32
                                 ) recent_src
                                 WHERE recent_src.adapter = ANY (scope_adapters)
                             )
                      ) u;"""
        )
        # `priorities` normalization + validation, shared verbatim by all three
        # entry points so a tier token means the same thing everywhere.
        priority_tokens_sql = ", ".join(f"'{token}'" for token in self._SEARCH_PRIORITY_TOKENS)
        priority_tokens_hint = ", ".join(self._SEARCH_PRIORITY_TOKENS)

        def priorities_guard_sql(function_name: str) -> str:
            return (
                # An EMPTY array must mean "every tier", exactly like omitting
                # the parameter. Callers build this array from an optional tool
                # field, and treating [] as "match nothing" turns a caller's
                # unset filter into a silently empty result set.
                "IF priorities IS NOT NULL AND coalesce(array_length(priorities, 1), 0) = 0 THEN\n"
                "                    priorities := NULL;\n"
                "                END IF;\n"
                "                IF priorities IS NOT NULL THEN\n"
                "                    FOREACH requested_priority IN ARRAY priorities LOOP\n"
                "                        IF NOT requested_priority = ANY (ARRAY["
                + priority_tokens_sql
                + "]) THEN\n"
                f"                            RAISE EXCEPTION '{function_name}: unknown priority %', requested_priority\n"
                "                                USING HINT = 'valid priorities are "
                + priority_tokens_hint
                + "';\n"
                "                        END IF;\n"
                "                    END LOOP;\n"
                "                END IF;"
            )
        # The per-branch row cast below lives inside a SQL string literal, which
        # relation expansion deliberately leaves alone, so it has to be written
        # schema-qualified here. An unqualified `::text_hit` resolved — through
        # the function's own pinned search_path, whose last entry is public — to
        # the pre-reorganization public.search_text_hit type. Every branch then
        # depended on a legacy leftover, and dropping it silently emptied all of
        # them (the per-branch guard swallows the type lookup error).
        hit_type_sql = self.sql_relation("search_text_hit")
        hit_type_literal = hit_type_sql.replace("'", "''")
        preview_fn_sql = self.sql_relation("search_text_preview")
        # The pool's ranking statement. A dated slice uses it too, whatever its
        # sources: these floor and fill rules are the scoped merge's own. A slice
        # was scored to be found, so its scores are read back, not worked out
        # again, and the row's key is the last sort key, so that rows of equal
        # score come back in one fixed order.
        def pool_ranking_sql(*, dated_slice: bool = False) -> str:
            def tie(alias: str) -> str:
                return f", {alias}.adapter, {alias}.event_id" if dated_slice else ""

            score_sql, prefix_scored_sql, scored_rows = (
                (
                    "t.score",
                    "false",
                    "unnest(pool_adapter, pool_event_id, slice_score) AS t(adapter, event_id, score)",
                )
                if dated_slice
                else (broad_candidate_score_sql, broad_candidate_prefix_scored_sql, "@timeline_events t")
            )

            return (
                r"""                    RETURN QUERY
                        -- The per-source floor needs a RANK, not a score, and
                        -- inside one partition the scan ordinal IS the score
                        -- order. The high- and low-volume partitions split by
                        -- adapter and every source's adapters live entirely in
                        -- one of them
                        -- (test_the_two_bm25_pool_partitions_cover_every_adapter_exactly_once),
                        -- but a scoped pool's high-volume partition is hash
                        -- SHARDED, so a source's rows can sit in every shard.
                        -- src_rank is therefore the ordinal within the source's
                        -- rows of ONE part: each part's first floor rows of a
                        -- source are floor CANDIDATES, and since a source's
                        -- best floor rows are among the union of every part's
                        -- first floor rows, scoring the candidates and keeping
                        -- each source's best floor (in_floor, below) is exact.
                        -- src_slot interleaves the shards' ordinals only to
                        -- count how many rows the floor will hold.
                        WITH broad_ranked AS (
                            SELECT u.adapter, u.event_id, u.source, u.part, u.pool_rank,
                                   row_number() OVER (
                                       PARTITION BY u.source, u.part ORDER BY u.pool_rank
                                   ) AS src_rank,
                                   row_number() OVER (
                                       PARTITION BY u.source ORDER BY u.pool_rank, u.part
                                   ) AS src_slot
                            FROM unnest(pool_adapter, pool_event_id, pool_source,
                                        pool_part, pool_rank)
                                 AS u(adapter, event_id, source, part, pool_rank)
                        ),
                        broad_floor AS (
                            SELECT * FROM broad_ranked
                            WHERE src_rank <= """ + str(SEARCH_TEXT_SOURCE_FLOOR) + r"""
                        ),
                        -- Only the CROSS-partition fill needs comparable score
                        -- VALUES, and the top-k of two score-sorted lists is
                        -- contained in each list's own first k. So the fill
                        -- candidates are the first (per_source - floor rows)
                        -- by ordinal from each partition -- at most a couple
                        -- hundred documents to score, against the ~5,800 the
                        -- pool used to score.
                        broad_fill AS (
                            SELECT f.adapter, f.event_id, f.source, f.part,
                                   f.pool_rank, f.src_rank
                            FROM (
                                SELECT r.*, row_number() OVER (
                                           PARTITION BY r.part ORDER BY r.pool_rank
                                       ) AS fill_rank
                                FROM broad_ranked r
                                WHERE r.src_rank > """ + str(SEARCH_TEXT_SOURCE_FLOOR) + r"""
                            ) f
                            WHERE f.fill_rank <= greatest(
                                per_source - (
                                    SELECT count(*) FROM broad_ranked
                                    WHERE src_slot <= """ + str(SEARCH_TEXT_SOURCE_FLOOR) + r"""
                                ), 0)
                        ),
                        broad_candidates AS (
                            SELECT adapter, event_id, source, part, src_rank FROM broad_floor
                            UNION ALL
                            SELECT adapter, event_id, source, part, src_rank FROM broad_fill
                        ),
                        -- A pooled row always carries a matching (negative)
                        -- score -- a BM25 index scan only emits documents that
                        -- contain a query term -- so `score < 0` is a guard,
                        -- not the merge. The one exception is a document too
                        -- big to score whole: its prefix can miss a match the
                        -- index saw, and it is kept, ranked after every scored
                        -- candidate, rather than silently dropped.
                        -- MATERIALIZED so each candidate is scored once: inlined,
                        -- every later use of the score ran the operator again
                        -- (1,058 ms against 331 ms on production 2026-12-23).
                        broad_scored AS MATERIALIZED (
                            SELECT c.adapter, c.event_id, c.source,
                                   """ + score_sql + r""" AS score,
                                   """ + prefix_scored_sql + r""" AS prefix_scored,
                                   c.src_rank AS src_rank
                            FROM broad_candidates c
                            JOIN """ + scored_rows + r"""
                              ON t.adapter = c.adapter AND t.event_id = c.event_id
                        ),
                        -- A source's floor is its best floor candidates by
                        -- score. Unsharded, a source has at most floor
                        -- candidates, so all of them are its floor.
                        broad_top AS (
                            SELECT f.* FROM (
                                SELECT s.*,
                                       s.src_rank <= """ + str(SEARCH_TEXT_SOURCE_FLOOR) + r"""
                                       AND row_number() OVER (
                                           PARTITION BY s.source, (s.src_rank <= """ + str(SEARCH_TEXT_SOURCE_FLOOR) + r""")
                                           ORDER BY (s.score = 0) ASC, s.score ASC""" + tie("s") + r"""
                                       ) <= """ + str(SEARCH_TEXT_SOURCE_FLOOR) + r""" AS in_floor
                                FROM broad_scored s
                                WHERE s.score < 0 OR (s.prefix_scored AND s.score = 0)
                            ) f
                            ORDER BY f.in_floor DESC, (f.score = 0) ASC, f.score ASC""" + tie("f") + r"""
                            LIMIT per_source
                        )
                        -- The preview is windowed only for the rows returned:
                        -- one more heap visit per returned row, against a
                        -- multi-megabyte window for every candidate.
                        SELECT c.source,
                               """ + pool_subsource_case + r""" AS subsource,
                               t.context, t.actor, t.occurred_at,
                               COALESCE(t.source_pk->>'account',
                                        t.metadata->>'account', ''),
                               t.adapter || ':' || t.event_id,
                               """ + preview_fn_sql + r"""(t.search_text, query),
                               CASE WHEN c.score = 0 THEN (-1e-9)::real ELSE c.score END,
                               t.title, t.source_table, t.source_pk, t.priority::text
                        FROM broad_top c
                        JOIN @timeline_events t
                          ON t.adapter = c.adapter AND t.event_id = c.event_id
                        ORDER BY c.in_floor DESC, (c.score = 0) ASC, c.score ASC""" + tie("c") + r""";
"""
            )

        # The hit type carries drill-down columns (title/source_table/source_pk
        # make a hit one hop from its source row). Its time column is
        # occurred_at, the same name timeline.events uses; the event_ts mirror
        # it carried until 2026-10 is gone with the column it mirrored.
        # Reshaping a composite type in place is impossible, so a shape change
        # drops it WITH CASCADE (the only dependents are the search functions,
        # recreated immediately below) and recreates.
        # `priority` is on the hit because a hit that does not say which tier it
        # came from cannot be triaged: an agent filtering to 'direct' has no way
        # to show its work, and an unfiltered search cannot tell a real person's
        # message from bulk traffic without a second query per hit.
        hit_type_columns_sql = (
            "source text, subsource text, context text, who text, "
            "occurred_at timestamptz, account text, ref text, "
            "text text, score real, title text, "
            "source_table text, source_pk jsonb, priority text"
        )
        hit_type_attr_count = len(hit_type_columns_sql.split(","))
        self._command(
            r"""
            DO $do$
            DECLARE
                hit_attr_count integer;
            BEGIN
                IF to_regtype('"""
            + hit_type_literal
            + r"""') IS NULL THEN
                    CREATE TYPE """
            + hit_type_sql
            + r""" AS (
                        """
            + hit_type_columns_sql
            + r"""
                    );
                ELSE
                    SELECT count(*) INTO hit_attr_count
                    FROM pg_attribute
                    WHERE attrelid = to_regclass('"""
            + hit_type_literal
            + r"""')
                      AND attnum > 0 AND NOT attisdropped;
                    IF hit_attr_count IS DISTINCT FROM """
            + str(hit_type_attr_count)
            + r""" THEN
                        DROP TYPE """
            + hit_type_sql
            + r""" CASCADE;
                        CREATE TYPE """
            + hit_type_sql
            + r""" AS (
                            """
            + hit_type_columns_sql
            + r"""
                        );
                    END IF;
                END IF;
            END
            $do$;
            -- CREATE OR REPLACE with a new parameter OVERLOADS rather than
            -- replaces. Leaving the four-argument signature in place would make
            -- every existing positional call ambiguous (both candidates match)
            -- and, worse, would let a caller that omits `priorities` keep
            -- reaching an implementation that cannot filter. Drop them first.
            -- (The type rebuild above already CASCADEs them away when the hit
            -- shape changed; these make the transition explicit either way.)
            DROP FUNCTION IF EXISTS @search_text(text, integer, text[], timestamptz);
            DROP FUNCTION IF EXISTS @search_text_exact(text, integer, text[], timestamptz);
            -- Relevance preview: window the returned text around the first
            -- occurrence of any query term instead of cutting the head of the
            -- document. A head cut routinely misses the matched span in large
            -- documents (Drive extracts, transcripts), which made true hits
            -- read as false positives and pushed agents back to raw-table
            -- scans. Terms the tokenizer stemmed away simply fall back to the
            -- head cut. IMMUTABLE PARALLEL SAFE so the planner can pre-evaluate
            -- and parallelize freely.
            CREATE OR REPLACE FUNCTION @search_text_preview(doc text, query text)
            RETURNS text
            LANGUAGE sql
            IMMUTABLE
            PARALLEL SAFE
            AS $preview$
                -- The windowed text is cleaned AFTER windowing, so the regexes
                -- only ever run over SEARCH_TEXT_PREVIEW_CHARS: tracking URLs
                -- (a newsletter hit's whole preview was squarespace-mail.com
                -- redirect links), markdown-table scaffolding (`| | --- |`)
                -- and the zero-width/format characters bulk mail pads its
                -- preheader with. Windowing runs on the raw text so a URL-
                -- shaped query term still finds its match.
                SELECT nullif(btrim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
                    (SELECT CASE
                    WHEN doc IS NULL OR length(doc) <= """
            + str(SEARCH_TEXT_PREVIEW_CHARS)
            + r""" THEN doc
                    ELSE COALESCE(
                        (
                            SELECT substring(
                                doc
                                FROM greatest(min(strpos(lowdoc.d, term.t)) - """
            + str(SEARCH_TEXT_PREVIEW_CHARS // 2)
            + r""", 1)
                                FOR """
            + str(SEARCH_TEXT_PREVIEW_CHARS)
            + r""")
                            FROM (SELECT lower(left(doc, """
            + str(SEARCH_TEXT_PREVIEW_SCAN_CHARS)
            + r""")) AS d) lowdoc
                            CROSS JOIN (
                                SELECT DISTINCT lower(m[1]) AS t
                                FROM regexp_matches(coalesce(query, ''), '[[:alnum:]][[:alnum:]@._+-]*', 'g') AS m
                                WHERE length(m[1]) >= 3
                                LIMIT 8
                            ) term
                            WHERE strpos(lowdoc.d, term.t) > 0
                        ),
                        left(doc, """
            + str(SEARCH_TEXT_PREVIEW_CHARS)
            + r""")
                    )
                END),
                    'https?://[^[:space:]<>)\]"'']+', '', 'g'),
                    '[\u200B\u200C\u200D\u2060\u034F\uFEFF]+', '', 'g'),
                    '(\|[[:space:]]*|-{3,}[[:space:]]*)+(\||$)', ' ', 'g'),
                    '[[:space:]]{2,}', ' ', 'g')), '')
            $preview$;
            """
            + search_text_pool_functions_sql
            + r"""
            CREATE OR REPLACE FUNCTION @search_text(
                query text,
                max_results integer DEFAULT 50,
                sources text[] DEFAULT NULL,
                since timestamptz DEFAULT NULL,
                priorities text[] DEFAULT NULL
            )
            RETURNS SETOF @search_text_hit
            LANGUAGE plpgsql
            SET jit = off
            STABLE
            -- Deliberately NOT parallel safe/restricted: this function calls
            -- set_config() below, and set_config raises "cannot set parameters
            -- during a parallel operation" whenever IsInParallelMode() is true
            -- -- which includes the LEADER of a parallel plan, so PARALLEL
            -- RESTRICTED would not save it either. The marking costs nothing:
            -- it only governs whether a CALLER's plan may parallelize, and
            -- measurement shows the parallelism that matters here is inside the
            -- body (a plpgsql RETURN QUERY plans and parallelizes on its own,
            -- regardless of the enclosing function's label).
            AS $fn$
            DECLARE
                per_source integer := least(greatest(coalesce(max_results, 50), 1), """
            + str(SEARCH_TEXT_MAX_RESULTS_CAP)
            + r""");
                per_branch_limit integer := CASE
                    WHEN sources IS NULL THEN least(per_source, """
            + str(SEARCH_TEXT_BROAD_PER_BRANCH_CAP)
            + r""")
                    ELSE per_source
                END;
                branch_sources text[] := ARRAY[
                        """
            + branch_sources_array
            + r"""
                ];
                branch_sqls text[] := ARRAY[
                        """
            + branch_sql_array
            + r"""
                ];
                global_sharded_branch_sqls text[] := ARRAY[
                        """
            + global_sharded_branch_sql_array
            + r"""
                ];
                attention_branch_sqls text[] := ARRAY[
                        """
            + attention_branch_sql_array
            + r"""
                ];
                agent_work_branch_sqls text[] := ARRAY[
                        """
            + agent_work_branch_sql_array
            + r"""
                ];
                active_branch_sqls text[];
                branch_source text;
                requested_priority text;
                branch text;
                scan_sql text;
                scan_hit @search_text_hit;
                branch_idx integer;
                hits @search_text_hit[] := '{}';
                -- Broad-path pool, carried as parallel arrays: the scans need
                -- enable_sort off to stay on the BM25 index, but the ranking
                -- above them needs a real sort. Collecting the pool in its own
                -- statement scopes the hint to the scans; leaving it over the
                -- whole plan cost a five-MINUTE query at a 10k pool, because
                -- the planner then had no sane way to feed the window.
                pool_adapter text[];
                pool_event_id text[];
                pool_source text[];
                pool_part integer[];
                pool_rank bigint[];
                branch_hits @search_text_hit[];
                scope_adapters text[];
                scope_timeline_sources text[];
                slice_scopes text[];
                slice_scope text;
                slice_rows bigint;
                slice_bytes bigint;
                slice_ids tid[];
                slice_pool_sql text;
                slice_score real[];
                executed_branches integer := 0;
                failed_sources text[] := '{}';
                first_branch_error text;
            BEGIN
                """
            + sources_alias_sql
            + r"""
                IF sources IS NOT NULL THEN
                    FOREACH branch_source IN ARRAY sources LOOP
                        IF NOT branch_source = ANY (branch_sources) THEN
                            RAISE EXCEPTION 'search_text: unknown source %', branch_source
                                USING HINT = 'call search_text_sources() to list the valid source tokens';
                        END IF;
                    END LOOP;
                END IF;
                """
            + priorities_guard_sql("search_text")
            + r"""
                -- SHORT DATE FILTER: read and score only the rows inside it.
                -- Counting the scope stops one row past the cap and reads one
                -- index in time order, so a search that turns out to be over
                -- the cap pays milliseconds for having asked. With both a
                -- source and a priority filter, either one may be the short one.
                IF since IS NOT NULL THEN
                    IF sources IS NOT NULL THEN
                    """
            + scope_adapters_sql
            + r"""
                        -- Looking the sources up reads every source's newest
                        -- rows; most adapters write one known value.
                        IF scope_adapters && ARRAY[""" + ", ".join(f"'{adapter}'" for adapter in SEARCH_TEXT_LOOKED_UP_SOURCE_ADAPTERS) + r"""] THEN
                    """
            + scope_timeline_sources_sql
            + r"""
                        ELSE
                            SELECT array_agg(DISTINCT ts.timeline_source)
                              INTO scope_timeline_sources
                              FROM (VALUES """
            + adapter_timeline_source_values
            + r""") AS ts(adapter, timeline_source)
                             WHERE ts.adapter = ANY (scope_adapters);
                        END IF;
                        slice_scopes := ARRAY[format('t.source = ANY (%L::text[])', scope_timeline_sources)];
                    END IF;
                    IF priorities IS NOT NULL THEN
                        slice_scopes := slice_scopes
                            || format($s$t.priority = ANY (%L::@timeline_priority[])$s$, priorities);
                    END IF;
                    FOREACH slice_scope IN ARRAY coalesce(slice_scopes, ARRAY['true']) LOOP
                        EXECUTE format(
                            $s$SELECT count(*) FROM (
                                SELECT 1 FROM @timeline_events t
                                WHERE %s AND t.occurred_at >= %L::timestamptz %s LIMIT %s
                            ) c$s$,
                            slice_scope, since,
                            CASE WHEN slice_scope = 'true' THEN 'ORDER BY t.occurred_at DESC' ELSE '' END,
                            """ + str(SEARCH_TEXT_DATED_SLICE_CAP + 1) + r"""
                        ) INTO slice_rows;
                        EXIT WHEN slice_rows <= """ + str(SEARCH_TEXT_DATED_SLICE_CAP) + r""";
                    END LOOP;
                    IF slice_rows <= """ + str(SEARCH_TEXT_DATED_SLICE_CAP) + r""" THEN
                        -- The index set this scope would scan, chosen exactly as
                        -- below and in search_text_pool: its statistics are the
                        -- scores. No set fully built means no slice, and the
                        -- ordinary path decides what a half-built one can answer.
                        slice_pool_sql := CASE
                            WHEN priorities <@ ARRAY[""" + SEARCH_TEXT_ATTENTION_PRIORITIES_SQL + r"""]
                                 AND """ + pool_indexes_ready(
                    (*SEARCH_TEXT_ATTENTION_SHARD_INDEXES, "timeline_events_search_text_bm25_attention_lowvol_idx")
                ) + r"""
                                THEN $slice$""" + dated_attention_pool_sql + r"""$slice$
                            WHEN priorities <@ ARRAY[""" + SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL + r"""]
                                 AND """ + pool_indexes_ready(
                    (*SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES, "timeline_events_search_text_bm25_agent_work_lowvol_idx")
                ) + r"""
                                THEN $slice$""" + dated_agent_work_pool_sql + r"""$slice$
                            WHEN """ + pool_indexes_ready(
                    (*SEARCH_TEXT_GLOBAL_SHARD_INDEXES, "timeline_events_search_text_bm25_lowvol_idx")
                ) + r"""
                                THEN $slice$""" + dated_global_pool_sql + r"""$slice$
                        END;
                    END IF;
                    IF slice_pool_sql IS NOT NULL THEN
                        -- octet_length reads the stored size, never the text. A
                        -- huge document counts its prefix too: when the prefix
                        -- misses, the whole document is read after it.
                        EXECUTE format(
                            $s$
                            SELECT coalesce(array_agg(t.ctid), '{}'),
                                   coalesce(sum(octet_length(t.search_text)
                                       + CASE WHEN octet_length(t.search_text) > """ + str(SEARCH_TEXT_SCORE_SCAN_CHARS) + r"""
                                              THEN """ + str(SEARCH_TEXT_SCORE_SCAN_CHARS) + r""" ELSE 0 END), 0)
                            FROM @timeline_events t
                            WHERE %s AND t.occurred_at >= %L::timestamptz
                              AND ($1 IS NULL OR t.adapter = ANY ($1))
                              AND ($2 IS NULL OR t.priority::text = ANY ($2))
                              AND t.search_text != ''
                              AND NOT COALESCE((t.metadata->>'deleted')::boolean, false)
                              AND """ + SEARCH_DRIVE_EXCLUSION_SQL + r"""
                            $s$,
                            slice_scope, since
                        ) INTO slice_ids, slice_bytes USING scope_adapters, priorities;
                        IF slice_bytes > """ + str(SEARCH_TEXT_DATED_SLICE_BYTES) + r""" THEN
                            slice_ids := NULL;
                        END IF;
                    END IF;
                END IF;
                IF slice_ids IS NOT NULL THEN
                    -- One-shot, with the query as a literal: see one_shot_pool.
                    EXECUTE format(slice_pool_sql, query)
                       INTO pool_adapter, pool_event_id, pool_source, pool_part, pool_rank, slice_score
                      USING slice_ids;
"""
            + pool_ranking_sql(dated_slice=True)
            + r"""                    RETURN;
                END IF;
                -- BROAD SEARCH: one pooled scan, not eighteen branches.
                -- Both partitions are index-ordered scans of a BM25 index, so
                -- the pool costs tens of milliseconds where the serial branch
                -- loop cost seconds.  enable_sort is pinned off for the scans
                -- because the planner has no cost model for the bm25 operator
                -- and otherwise reads every row of a selective adapter filter
                -- and re-scores it (~5.6ms per document); it is restored
                -- immediately so the hint cannot leak into the caller's query.
                IF sources IS NULL THEN
                    PERFORM set_config('enable_sort', 'off', true);
                    -- Three pools, one shape. The ATTENTION pool reads the
                    -- partial indexes that contain only """ + SEARCH_TEXT_ATTENTION_PRIORITIES_SQL + r""",
                    -- so it is usable ONLY when every requested tier is one of
                    -- them; anything else (including no filter at all) has to
                    -- read the general indexes or it returns silently empty.
                    -- `priorities` is NULL-normalized to "all tiers" above, so
                    -- an unscoped call correctly fails this test.
                    -- search_text_pool applies the same subset rule to the
                    -- AGENT-WORK pool (""" + SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL + r""") when this
                    -- test fails, and uses the general pool otherwise.
                    -- search_text_pool runs a pool's two partitions on parallel
                    -- workers, each as one-shot dynamic SQL: a cached plan for
                    -- this scan re-scores every returned document (14-28s when
                    -- a few are multi-megabyte), so the query text reaches the
                    -- planner as a literal there. See one_shot_pool.
                    SELECT array_agg(p.adapter), array_agg(p.event_id),
                           array_agg(p.source), array_agg(p.part), array_agg(p.pool_rank)
                      INTO pool_adapter, pool_event_id, pool_source, pool_part, pool_rank
                      FROM @search_text_pool(
                          query,
                          priorities IS NOT NULL
                              AND priorities <@ ARRAY[""" + SEARCH_TEXT_ATTENTION_PRIORITIES_SQL + r"""],
                          priorities,
                          since
                      ) p;
                    PERFORM set_config('enable_sort', 'on', true);
"""
            + pool_ranking_sql()
            + r"""                    RETURN;
                END IF;
"""
            + r"""
                -- Same argument as the broad pool: the planner has no cost
                -- model for the bm25 operator and otherwise re-scores every row
                -- of a selective adapter filter (~5.6ms per document, 3.5s for
                -- one small branch). Restored right after the loop, because the
                -- merge below needs a real sort.
                -- Source-scoped calls also use the attention or agent-work
                -- partial BM25 indexes whenever every requested priority fits
                -- inside them and all shards are valid. Scanning the 8.9 GB
                -- global index for gmail + self/direct/cc touched 202k buffers
                -- and took 3.5s on an idle host (2026-12-10).
                IF priorities IS NOT NULL
                   AND priorities <@ ARRAY["""
            + SEARCH_TEXT_ATTENTION_PRIORITIES_SQL
            + r"""]
                   AND """ + pool_indexes_ready(
                    (*SEARCH_TEXT_ATTENTION_SHARD_INDEXES, "timeline_events_search_text_bm25_attention_lowvol_idx")
                ) + r""" THEN
                    active_branch_sqls := attention_branch_sqls;
                ELSIF priorities IS NOT NULL
                      AND priorities <@ ARRAY["""
            + SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL
            + r"""]
                      AND """ + pool_indexes_ready(
                    (*SEARCH_TEXT_AGENT_WORK_SHARD_INDEXES, "timeline_events_search_text_bm25_agent_work_lowvol_idx")
                ) + r""" THEN
                    active_branch_sqls := agent_work_branch_sqls;
                ELSIF """ + pool_indexes_ready(
                    (*SEARCH_TEXT_GLOBAL_SHARD_INDEXES, "timeline_events_search_text_bm25_lowvol_idx")
                ) + r""" THEN
                    active_branch_sqls := global_sharded_branch_sqls;
                ELSE
                    active_branch_sqls := branch_sqls;
                END IF;
                PERFORM set_config('enable_sort', 'off', true);
                FOR branch_idx IN 1..coalesce(array_length(active_branch_sqls, 1), 0) LOOP
                    branch_source := branch_sources[branch_idx];
                    IF sources IS NOT NULL AND NOT branch_source = ANY (sources) THEN
                        CONTINUE;
                    END IF;
                    branch := active_branch_sqls[branch_idx];
                    executed_branches := executed_branches + 1;
                    BEGIN
                        branch_hits := '{}';
                        FOREACH scan_sql IN ARRAY string_to_array(branch, $sep$"""
            + SEARCH_TEXT_SCAN_SEPARATOR
            + r"""$sep$) LOOP
                            FOR scan_hit IN
                                EXECUTE format(scan_sql, query, per_branch_limit, since, priorities)
                            LOOP
                                branch_hits := branch_hits || scan_hit;
                            END LOOP;
                        END LOOP;
                        hits := hits || branch_hits;
                    EXCEPTION WHEN OTHERS THEN
                        -- A branch failure must never be silent: an empty
                        -- result that is really a broken branch reads as "no
                        -- matches" and has caused multi-day silent outages.
                        -- Degrade with a WARNING while other branches still
                        -- work (mid-deploy index builds), but if every branch
                        -- failed the search layer itself is broken — raise.
                        failed_sources := failed_sources || branch_source;
                        IF first_branch_error IS NULL THEN
                            first_branch_error := SQLERRM;
                        END IF;
                    END;
                END LOOP;
                PERFORM set_config('enable_sort', 'on', true);
                IF coalesce(array_length(failed_sources, 1), 0) > 0 THEN
                    IF array_length(failed_sources, 1) = executed_branches THEN
                        RAISE EXCEPTION 'search_text: every source branch failed; first error: %', first_branch_error
                            USING HINT = 'the timeline search layer is broken or mid-deploy — this is NOT an empty result';
                    END IF;
                    RAISE WARNING 'search_text: % source branch(es) failed (%) and are missing from results; first error: %',
                        array_length(failed_sources, 1),
                        array_to_string(failed_sources, ', '),
                        first_branch_error;
                END IF;
                RETURN QUERY
                    WITH ranked AS (
                        SELECT h.source, h.subsource, h.context, h.who, h.occurred_at,
                               h.account, h.ref, h.text, h.score,
                               h.title, h.source_table, h.source_pk,
                               h.priority,
                               row_number() OVER (
                                   PARTITION BY h.source ORDER BY h.score ASC NULLS LAST
                               ) AS src_rank
                        FROM unnest(hits) AS h
                        WHERE (sources IS NULL OR h.source = ANY (sources))
                          AND (since IS NULL OR h.occurred_at >= since)
                          AND h.score < 0
                    )
                    SELECT r.source, r.subsource, r.context, r.who, r.occurred_at,
                           r.account, r.ref, r.text, r.score,
                           r.title, r.source_table, r.source_pk,
                           r.priority
                    FROM ranked r
                    ORDER BY (r.src_rank > """
            + str(SEARCH_TEXT_SOURCE_FLOOR)
            + r""") ASC, r.score ASC NULLS LAST
                    LIMIT per_source;
            END;
            $fn$;
            CREATE OR REPLACE FUNCTION @search_text_exact(
                query text,
                max_results integer DEFAULT 50,
                sources text[] DEFAULT NULL,
                since timestamptz DEFAULT NULL,
                priorities text[] DEFAULT NULL
            )
            RETURNS SETOF @search_text_hit
            LANGUAGE plpgsql
            SET jit = off
            STABLE
            -- Same reason as search_text: this body calls set_config(), which
            -- raises under IsInParallelMode() in the leader as well as in a
            -- worker, so PARALLEL UNSAFE is the only correct label. It costs
            -- nothing -- the parallelism this function needs is INSIDE it.
            AS $fn$
            DECLARE
                per_source integer := least(greatest(coalesce(max_results, 50), 1), """
            + str(SEARCH_TEXT_MAX_RESULTS_CAP)
            + r""");
                needle text := trim(coalesce(query, ''));
                -- Machine-token variants. Agents paste amounts/phone numbers in
                -- whatever formatting the copy source used, then probe format
                -- variants by hand ('1,234.56' vs '1234.56'). Match a small set
                -- of deterministic variants of the needle in one call instead:
                -- needle_b strips thousands separators; needle_c inserts them
                -- (plain >=4-digit numbers) or strips phone punctuation.
                needle_b text;
                needle_c text;
                grouped text;
                esc_a text;
                esc_b text;
                esc_c text;
                needle_regex text;
                scope_adapters text[];
                scope_timeline_sources text[];
                recent_slice_sql text;
                requested_source text;
                requested_priority text;
                -- Saved so the parallel hints below are RESTORED to whatever
                -- this deployment actually configures, not to the shipped
                -- defaults: the hint must not leak past the one statement it
                -- exists for, exactly like search_text's enable_sort scoping.
                saved_parallel_setup_cost text;
                saved_min_parallel_scan text;
                saved_parallel_tuple_cost text;
                saved_cpu_operator_cost text;
                saved_enable_indexscan text;
                saved_enable_seqscan text;
                saved_enable_bitmapscan text;
                -- The probe's matches, or NULL when there are more than
                -- the probe cap and the scan walks the time index instead.
                matched tid[];
                match_clause text;
                recent_rows bigint;
                recent_cutoff timestamptz;
                recent_scope text := 'true';
                -- One index predicate per trigram index the probe scans; ''
                -- is the whole index.
                probe_scopes text[] := ARRAY[''];
                probe_text text := 't.search_text';
                -- Read here, before the planner hints below: under them this
                -- catalog lookup starts parallel workers of its own.
                trgm_shards_ready boolean := """
            + pool_indexes_ready(tuple(shard.index_name for shard in SEARCH_TEXT_EXACT_TRGM_SHARDS))
            + r""";
            BEGIN
                IF length(needle) < 3 THEN
                    RAISE EXCEPTION 'search_text_exact: query must be at least 3 characters'
                        USING HINT = 'substring search needs >= 3 characters for the trigram index; use search_text() for ranked keyword search';
                END IF;
                """
            + sources_alias_sql
            + r"""
                IF sources IS NOT NULL THEN
                    FOREACH requested_source IN ARRAY sources LOOP
                        IF NOT requested_source = ANY (ARRAY[
                        """
            + branch_sources_array
            + r"""
                        ]) THEN
                            RAISE EXCEPTION 'search_text_exact: unknown source %', requested_source
                                USING HINT = 'call search_text_sources() to list the valid source tokens';
                        END IF;
                    END LOOP;
                    """
            + scope_adapters_sql
            + r"""
                    """
            + scope_timeline_sources_sql
            + r"""
                END IF;
                """
            + priorities_guard_sql("search_text_exact")
            + r"""
                needle_b := regexp_replace(needle, '([0-9]),([0-9])', '\1\2', 'g');
                IF length(needle_b) < 3 THEN
                    needle_b := needle;
                END IF;
                needle_c := needle;
                IF needle ~ '^[0-9]{4,}([.][0-9]+)?$' THEN
                    LOOP
                        grouped := regexp_replace(needle_c, '([0-9])([0-9]{3})([.,]|$)', '\1,\2\3');
                        EXIT WHEN grouped = needle_c;
                        needle_c := grouped;
                    END LOOP;
                ELSIF needle ~ '^\+?[0-9() .-]{7,}$' THEN
                    needle_c := regexp_replace(needle, '[^0-9]', '', 'g');
                    IF length(needle_c) < 3 THEN
                        needle_c := needle;
                    END IF;
                END IF;
                -- Escape POSIX ERE metacharacters and combine distinct variants
                -- into one case-insensitive regex (~*). A 3-branch ILIKE ran
                -- 2-3 Bitmap Index Scans, detoasted every multi-megabyte
                -- false-positive row 2-3 times (9.6s on '53845', 10.8s on an
                -- order number), and walked every trigram posting list on long
                -- phrases (11-25s vs 1.2s with ~*, where pg_trgm picks the
                -- rarest trigrams). Plain needles stay in %1$L-%3$L of the
                -- final query so position() windows the preview around the
                -- literal match even when the needle contains metacharacters.
                esc_a := regexp_replace(needle, '([\\^$.*+?()\[\]{}|])', '\\\&', 'g');
                esc_b := regexp_replace(needle_b, '([\\^$.*+?()\[\]{}|])', '\\\&', 'g');
                esc_c := regexp_replace(needle_c, '([\\^$.*+?()\[\]{}|])', '\\\&', 'g');
                needle_regex := esc_a;
                IF esc_b <> esc_a THEN
                    needle_regex := needle_regex || '|' || esc_b;
                END IF;
                IF esc_c <> esc_a AND esc_c <> esc_b THEN
                    needle_regex := needle_regex || '|' || esc_c;
                END IF;
                -- The trigram index answers in ~170ms; the ~* RECHECK then
                -- detoasts every candidate document and that is where the
                -- seconds go -- pure single-core CPU (measured on prod:
                -- shared hit=50871, zero reads) while a 28-vCPU box sat 90%+
                -- idle. The planner never chooses a parallel plan for it
                -- because it costs a bitmap heap scan by ROWS, and has no idea
                -- a row here can be a multi-megabyte TOASTed document.
                -- Telling it that setup is free, for this ONE statement, moved
                -- the identifier query from 4143ms serial to 782ms on 8
                -- workers with identical buffers and identical rows.
                -- Scoped exactly like enable_sort in search_text(): a hint left
                -- over the whole plan is how a query once ran for five MINUTES.
                saved_parallel_setup_cost := current_setting('parallel_setup_cost');
                saved_min_parallel_scan := current_setting('min_parallel_table_scan_size');
                PERFORM set_config('parallel_setup_cost', '0', true);
                PERFORM set_config('min_parallel_table_scan_size', '0', true);
                -- Three stages pick how the scan finds its rows. Ordered by
                -- time, the planner walks timeline_events_time_idx
                -- newest-first and filters each row, because it expects
                -- thousands of matches for any needle of digits and
                -- punctuation. An order number has about ten, so that walk
                -- read the whole timeline and hit the 60s statement timeout
                -- (2026-10-26, an Amazon order number; '53845' took 108s).
                --
                -- 1. The newest rows in scope. A needle that fills per_source
                -- from them has its answer: every other match is older. The
                -- slice is bounded BEFORE the other filters, through the
                -- index of the scope it has (source, priority or time), so a
                -- narrow scope never walks 64M timeline rows looking for 5,000
                -- matching rows.
                --
                -- The slice is found in the index alone and read by a bitmap
                -- heap scan over its time range: PostgreSQL reads ahead for
                -- that, and never for an index walk. As a walk, these rows
                -- were one chain of up to ~1,800 random reads, 0.8-1.6 s cold
                -- on production 2026-12-23.
                IF sources IS NOT NULL THEN
                    recent_scope := format(
                        't.source = ANY (%L::text[])', coalesce(scope_timeline_sources, '{}'::text[])
                    );
                    recent_slice_sql := format($s$
                        SELECT e.occurred_at
                        FROM unnest(%L::text[]) AS s(source)
                        CROSS JOIN LATERAL (
                            SELECT t.occurred_at
                            FROM @timeline_events t
                            WHERE t.source = s.source
                              AND ($2 IS NULL OR t.occurred_at >= $2)
                            ORDER BY t.occurred_at DESC
                            LIMIT %s
                        ) e
                        ORDER BY e.occurred_at DESC
                        LIMIT %s
                    $s$, coalesce(scope_timeline_sources, '{}'::text[]), """
            + str(SEARCH_TEXT_EXACT_RECENT_ROWS)
            + r""", """
            + str(SEARCH_TEXT_EXACT_RECENT_ROWS)
            + r""");
                ELSIF priorities IS NOT NULL THEN
                    recent_scope := $s$t.priority = ANY ($3::@timeline_priority[])$s$;
                    recent_slice_sql := format($s$
                        SELECT e.occurred_at
                        FROM unnest($3::@timeline_priority[]) AS p(priority)
                        CROSS JOIN LATERAL (
                            SELECT t.occurred_at
                            FROM @timeline_events t
                            WHERE t.priority = p.priority
                              AND ($2 IS NULL OR t.occurred_at >= $2)
                            ORDER BY t.occurred_at DESC
                            LIMIT %s
                        ) e
                        ORDER BY e.occurred_at DESC
                        LIMIT %s
                    $s$, """
            + str(SEARCH_TEXT_EXACT_RECENT_ROWS)
            + r""", """
            + str(SEARCH_TEXT_EXACT_RECENT_ROWS)
            + r""");
                ELSE
                    recent_slice_sql := format($s$
                        SELECT t.occurred_at
                        FROM @timeline_events t
                        WHERE ($2 IS NULL OR t.occurred_at >= $2)
                        ORDER BY t.occurred_at DESC
                        LIMIT %s
                    $s$, """
            + str(SEARCH_TEXT_EXACT_RECENT_ROWS)
            + r""");
                END IF;
                EXECUTE format(
                    'SELECT count(*), min(o.occurred_at) FROM (%s) o', recent_slice_sql
                )
                INTO recent_rows, recent_cutoff
                USING sources, since, priorities;
                -- Stages 1 and 2 are bitmap scans: seq and plain index scans
                -- are off. The operator cost makes the planner pay for the
                -- regex, which is the real cost (multi-megabyte documents):
                -- otherwise it keeps a LIMIT plan serial (8.9s against 2.3s
                -- on 4 workers).
                saved_parallel_tuple_cost := current_setting('parallel_tuple_cost');
                saved_cpu_operator_cost := current_setting('cpu_operator_cost');
                saved_enable_indexscan := current_setting('enable_indexscan');
                saved_enable_seqscan := current_setting('enable_seqscan');
                PERFORM set_config('parallel_tuple_cost', '0', true);
                PERFORM set_config('cpu_operator_cost', '1', true);
                PERFORM set_config('enable_indexscan', 'off', true);
                PERFORM set_config('enable_seqscan', 'off', true);
                IF recent_rows > 0 THEN
                    -- texticregexeq() is ~* as a function, which no index
                    -- matches: this scan must read its time range, not the
                    -- trigram index. A full slice stops short of its oldest
                    -- timestamp, so a batch import that put a million rows at
                    -- that one instant is left to the next stage; every row
                    -- left out is still no newer than every row read.
                    EXECUTE format($lit$
                        SELECT array_agg(w.ctid) FROM (
                            SELECT t.ctid
                            FROM @timeline_events t
                            WHERE %2$s
                              AND t.occurred_at %3$s $7
                              AND t.search_text != ''
                              AND """
            + exact_one_shot(exact_table_scope_filters)
            + r"""
                              AND pg_catalog.texticregexeq(t.search_text, %1$L)
                            ORDER BY t.occurred_at DESC
                            LIMIT $4
                        ) w
                    $lit$, needle_regex, recent_scope,
                           CASE WHEN recent_rows >= """
            + str(SEARCH_TEXT_EXACT_RECENT_ROWS)
            + r""" THEN '>' ELSE '>=' END)
                    INTO matched
                    USING sources, since, priorities, per_source, matched, scope_adapters, recent_cutoff;
                END IF;
                IF coalesce(cardinality(matched), 0) < per_source THEN
                    -- 2. The probe: every match up to the probe cap, unordered,
                    -- from the trigram indexes.
                    --
                    -- Add the literal tier predicate when the requested
                    -- priorities fit inside one of the partial trigram indexes
                    -- (attention or agent_work). The planner requires a literal
                    -- predicate to prove partial-index eligibility; the runtime
                    -- `t.priority::text = ANY ($3)` filter still selects the
                    -- exact requested subset (e.g. 'self' alone).
                    IF priorities IS NOT NULL AND priorities <@ ARRAY["""
            + SEARCH_TEXT_ATTENTION_PRIORITIES_SQL
            + r"""] THEN
                        probe_scopes := ARRAY[$p$ AND t.priority IN ("""
            + SEARCH_TEXT_ATTENTION_PRIORITIES_SQL
            + r""")$p$];
                    ELSIF priorities IS NOT NULL AND priorities <@ ARRAY["""
            + SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL
            + r"""] THEN
                        probe_scopes := ARRAY[$p$ AND t.priority IN ("""
            + SEARCH_TEXT_AGENT_WORK_PRIORITIES_SQL
            + r""")$p$];
                    -- Otherwise one branch per shard of the whole index that
                    -- the sources can match, scanned side by side. Only once
                    -- every shard is valid: they are CONCURRENTLY builds a
                    -- deploy may not have finished, and the ones that exist
                    -- hold only part of the corpus.
                    ELSIF trgm_shards_ready THEN
                        probe_text := $p$"""
            + SearchTrigramShard.text("t.")
            + r"""$p$;
                        probe_scopes := array_remove(ARRAY[
                            """
            + ",\n                            ".join(
                f"CASE WHEN scope_adapters IS NULL OR {shard.in_scope('scope_adapters')} "
                f"THEN $p$ AND {shard.predicate('t.')}$p$ END"
                for shard in SEARCH_TEXT_EXACT_TRGM_SHARDS
            )
            + r"""
                        ]::text[], NULL);
                    END IF;
                    EXECUTE (
                        SELECT 'SELECT array_agg(m.ctid) FROM (' || string_agg(format($lit$
                            SELECT t.ctid
                            FROM @timeline_events t
                            WHERE %3$s ~* %1$L
                              AND t.search_text != ''%2$s
                              AND """
            + exact_one_shot(exact_table_scope_filters)
            + r"""
                        $lit$, needle_regex, scope.predicate, probe_text), ' UNION ALL ') || ' LIMIT $4) m'
                        FROM unnest(probe_scopes) AS scope(predicate)
                    )
                    INTO matched
                    USING sources, since, priorities, """
            + str(SEARCH_TEXT_EXACT_PROBE_CAP + 1)
            + r""", matched, scope_adapters;
                END IF;
                PERFORM set_config('parallel_tuple_cost', saved_parallel_tuple_cost, true);
                PERFORM set_config('cpu_operator_cost', saved_cpu_operator_cost, true);
                PERFORM set_config('enable_indexscan', saved_enable_indexscan, true);
                PERFORM set_config('enable_seqscan', saved_enable_seqscan, true);
                IF matched IS NULL THEN
                    PERFORM set_config('parallel_setup_cost', saved_parallel_setup_cost, true);
                    PERFORM set_config('min_parallel_table_scan_size', saved_min_parallel_scan, true);
                    RETURN;
                END IF;
                IF cardinality(matched) > """
            + str(SEARCH_TEXT_EXACT_PROBE_CAP)
            + r""" THEN
                    -- 3. A needle denser than the probe cap whose newest
                    -- matches are not in the recent slice: turn off bitmap
                    -- scans so the planner does not re-scan the overflowing
                    -- trigram bitmap serially, and walk the source, priority,
                    -- or global time index newest-first.
                    saved_enable_bitmapscan := current_setting('enable_bitmapscan');
                    PERFORM set_config('enable_bitmapscan', 'off', true);
                    IF sources IS NOT NULL THEN
                        EXECUTE format($lit$
                            SELECT array_agg(w.ctid) FROM (
                                SELECT e.ctid, e.occurred_at
                                FROM unnest(%2$L::text[]) AS s(source)
                                CROSS JOIN LATERAL (
                                    SELECT t.ctid, t.occurred_at
                                    FROM @timeline_events t
                                    WHERE t.source = s.source
                                      AND t.search_text ~* %1$L
                                      AND t.search_text != ''
                                      AND """
            + exact_one_shot(exact_table_scope_filters)
            + r"""
                                    ORDER BY t.occurred_at DESC
                                    LIMIT $4
                                ) e
                                ORDER BY e.occurred_at DESC
                                LIMIT $4
                            ) w
                        $lit$, needle_regex, coalesce(scope_timeline_sources, '{}'::text[]))
                        INTO matched
                        USING sources, since, priorities, per_source, matched, scope_adapters;
                        match_clause := 't.ctid = ANY ($5)';
                    ELSIF priorities IS NOT NULL THEN
                        EXECUTE format($lit$
                            SELECT array_agg(w.ctid) FROM (
                                SELECT e.ctid, e.occurred_at
                                FROM unnest($3::@timeline_priority[]) AS p(priority)
                                CROSS JOIN LATERAL (
                                    SELECT t.ctid, t.occurred_at
                                    FROM @timeline_events t
                                    WHERE t.priority = p.priority
                                      AND t.search_text ~* %1$L
                                      AND t.search_text != ''
                                      AND """
            + exact_one_shot(exact_table_scope_filters)
            + r"""
                                    ORDER BY t.occurred_at DESC
                                    LIMIT $4
                                ) e
                                ORDER BY e.occurred_at DESC
                                LIMIT $4
                            ) w
                        $lit$, needle_regex)
                        INTO matched
                        USING sources, since, priorities, per_source, matched, scope_adapters;
                        match_clause := 't.ctid = ANY ($5)';
                    ELSE
                        matched := NULL;
                        match_clause := format('t.search_text ~* %L', needle_regex);
                    END IF;
                ELSE
                    -- Every match the scan needs is in hand: read those rows.
                    match_clause := 't.ctid = ANY ($5)';
                END IF;
                -- EXECUTE format(...), not a static statement: see
                -- exact_one_shot. The plain needles (%1$L-%3$L, for preview
                -- windowing) and match_clause (%4$s) are literals; $1-$6 are
                -- sources, since, priorities, per_source, matched and
                -- scope_adapters.
                RETURN QUERY EXECUTE format($lit$
                    SELECT hit.source, hit.subsource, hit.context, hit.who,
                           hit.occurred_at, hit.account, hit.ref,
                           -- Window the preview around the first match: a
                           -- head-of-document cut routinely misses the matched
                           -- text in large documents (transcripts, Drive docs).
                           CASE
                               WHEN length(hit.text) <= """
            + str(SEARCH_TEXT_PREVIEW_CHARS)
            + r""" THEN hit.text
                               ELSE substring(
                                   hit.text
                                   FROM greatest(COALESCE(
                                       NULLIF(position(lower(%1$L) IN ld.lowdoc), 0),
                                       NULLIF(position(lower(%2$L) IN ld.lowdoc), 0),
                                       NULLIF(position(lower(%3$L) IN ld.lowdoc), 0),
                                       1) - """
            + str(SEARCH_TEXT_PREVIEW_CHARS // 2)
            + r""", 1)
                                   FOR """
            + str(SEARCH_TEXT_PREVIEW_CHARS)
            + r""")
                           END AS text,
                           hit.score,
                           hit.title,
                           hit.source_table, hit.source_pk, hit.priority
                    FROM (
                        SELECT map.source AS source,
                               """
            + exact_one_shot(exact_subsource_case)
            + r""" AS subsource,
                               t.context AS context, t.actor AS who,
                               t.occurred_at AS occurred_at,
                               COALESCE(t.source_pk->>'account', t.metadata->>'account', '') AS account,
                               t.adapter || ':' || t.event_id AS ref,
                               t.search_text AS text,
                               NULL::real AS score,
                               t.title AS title, t.source_table AS source_table,
                               t.source_pk AS source_pk,
                               t.priority::text AS priority
                        FROM @timeline_events t
                        JOIN (VALUES """
            + exact_one_shot(adapter_source_values)
            + r""") AS map(adapter, source) ON map.adapter = t.adapter
                        WHERE %4$s
                          AND t.search_text != ''
                          AND """
            + exact_one_shot(exact_scope_filters)
            + r"""
                        ORDER BY t.occurred_at DESC
                        LIMIT $4
                    ) hit
                    CROSS JOIN LATERAL (
                        SELECT CASE
                            WHEN length(hit.text) <= """
            + str(SEARCH_TEXT_PREVIEW_CHARS)
            + r""" THEN ''
                            ELSE lower(left(hit.text, """
            + str(SEARCH_TEXT_PREVIEW_SCAN_CHARS)
            + r"""))
                        END AS lowdoc
                    ) ld
                    ORDER BY hit.occurred_at DESC
                $lit$, needle, needle_b, needle_c, match_clause)
                USING sources, since, priorities, per_source, matched, scope_adapters;
                IF saved_enable_bitmapscan IS NOT NULL THEN
                    PERFORM set_config('enable_bitmapscan', saved_enable_bitmapscan, true);
                END IF;
                PERFORM set_config('parallel_setup_cost', saved_parallel_setup_cost, true);
                PERFORM set_config('min_parallel_table_scan_size', saved_min_parallel_scan, true);
            END;
            $fn$;
            CREATE OR REPLACE FUNCTION @search_text_sources()
            RETURNS TABLE (source text)
            LANGUAGE sql
            IMMUTABLE
            PARALLEL SAFE
            AS $sources$
                SELECT s.source
                FROM (VALUES """
            + search_text_sources_values
            + r""") AS s(source)
                ORDER BY s.source
            $sources$;
            -- timeline.context(ref, before, after): the conversation around
            -- one timeline row — the rest of the email thread, the replies in
            -- the Slack thread or the messages around it in its channel, the
            -- neighbouring messages of the same iMessage/WhatsApp chat. `ref`
            -- is exactly what search_text()/search_text_exact() return
            -- ('<adapter>:<event_id>'), so a hit terminates in one hop instead
            -- of a raw-table drill.
            --
            -- Conversational sources resolve their neighbours in the SOURCE
            -- table, whose indexes already express the real conversation, and
            -- join the resolved ids back by timeline.events' primary key.
            -- `context` is a DISPLAY string and cannot carry that identity:
            -- gmail stores the mailbox account (1,187 emails over 472 threads
            -- in one account-week) and slack stores the literal 'group DM'
            -- for every mpim (65 conversations interleaved over 30 days), so
            -- the generic walk answered those two with strangers. Every other
            -- adapter keeps that generic (source, context) walk below, served
            -- by timeline_events_context_time_idx; which adapters do is
            -- declared in TIMELINE_CONTEXT_STREAMS /
            -- TIMELINE_CONTEXT_GENERIC_ADAPTERS, never inferred.
            CREATE OR REPLACE FUNCTION @timeline_context(
                ref text,
                before integer DEFAULT 5,
                after integer DEFAULT 5
            )
            RETURNS SETOF @timeline_events
            LANGUAGE plpgsql
            STABLE
            -- Unlike its search siblings this body only reads: no set_config,
            -- no SET clause, nothing that touches session state. Marking it
            -- PARALLEL SAFE lets a caller that joins context() to anything else
            -- keep a parallel plan instead of being forced serial by the call.
            PARALLEL SAFE
            AS $ctx$
            DECLARE
                anchor @timeline_events%ROWTYPE;
                ref_adapter text := split_part(coalesce(ref, ''), ':', 1);
                ref_event_id text;
                n_before integer := least(greatest(coalesce(before, 5), 0), 50);
                n_after integer := least(greatest(coalesce(after, 5), 0), 50);
                anchor_pk jsonb;
                -- The anchor's own SOURCE row, read once per call into a
                -- plpgsql record so every ordering bound below is a parameter
                -- the source index can use. Joining it in as a CTE instead
                -- made the same walk time out; see _context_stream_sql.
                src record;
                matched integer := 0;
            BEGIN
                IF position(':' IN coalesce(ref, '')) = 0 THEN
                    RAISE EXCEPTION 'context: ref must look like <adapter>:<event_id>, got %', ref
                        USING HINT = 'pass the ref column returned by search_text()/search_text_exact()';
                END IF;
                ref_event_id := substring(ref FROM length(ref_adapter) + 2);
                SELECT * INTO anchor FROM @timeline_events t
                WHERE t.adapter = ref_adapter AND t.event_id = ref_event_id;
                IF NOT FOUND THEN"""
            + timeline_old_ref_sql()
            + r"""
                END IF;
                IF anchor.event_id IS NULL THEN
                    RAISE EXCEPTION 'context: no timeline event for ref %', ref
                        USING HINT = 'refs come from search_text()/search_text_exact() as <adapter>:<event_id>';
                END IF;
                anchor_pk := anchor.source_pk;
"""
            + timeline_context_branch_sql()
            + r"""
                -- The generic walk: neighbours in time within the same
                -- (source, context) stream.
                RETURN QUERY
                    SELECT w.* FROM (
                        (
                            SELECT t.* FROM @timeline_events t
                            WHERE t.source = anchor.source
                              AND t.context = anchor.context
                              AND (t.occurred_at, t.seq) < (anchor.occurred_at, anchor.seq)
                            ORDER BY t.occurred_at DESC, t.seq DESC
                            LIMIT n_before
                        )
                        UNION ALL
                        (
                            SELECT t.* FROM @timeline_events t
                            WHERE t.source = anchor.source
                              AND t.context = anchor.context
                              AND (t.occurred_at, t.seq) >= (anchor.occurred_at, anchor.seq)
                            ORDER BY t.occurred_at ASC, t.seq ASC
                            LIMIT n_after + 1
                        )
                    ) w
                    ORDER BY w.occurred_at ASC, w.seq ASC;
            END;
            $ctx$;
            """
        )
        if self.pgvector_available() and self._relation_exists("search_chunk_vectors"):
            # Hybrid retrieval: BM25 (search_text) + ANN over chunk embeddings,
            # merged by reciprocal rank fusion. Only created where pgvector and
            # the chunk tables exist; the app's `search` tool falls back to
            # search_text() when this function is absent. Every vector type and
            # operator is schema-qualified (public.halfvec / OPERATOR(public.<=>))
            # so resolution never depends on the caller's search_path — the
            # exact failure class behind the 16-day silent-zero outage.
            chunk_index_regclass = (
                f"{self._object_schema('search_chunks')}.search_chunks_text_trgm_idx"
            ).replace("'", "''")
            # Each expensive hybrid leg is independently callable. The app fans
            # them out over separate pooled Postgres connections so ANN, BM25,
            # and literal retrieval use several host cores instead of adding
            # their wall times inside one backend. search_hybrid() below remains
            # the direct-SQL compatibility entry point and composes these same
            # helpers -- there is no second legacy ranking flow to drift.
            self._command(_semantic_walk_function_sql())
            self._command(
                r"""
            -- CREATE OR REPLACE with a new parameter OVERLOADS rather than
            -- replaces, so obsolete public signatures have to go explicitly.
            DROP FUNCTION IF EXISTS @search_hybrid(text, text, text, integer, text[], timestamptz);
            DROP FUNCTION IF EXISTS @search_hybrid(text, text, text, integer, text[], timestamptz, text);
            DROP FUNCTION IF EXISTS @search_hybrid(text, text, text, integer, text[], timestamptz, text, text[]);
            DROP FUNCTION IF EXISTS @search_hybrid_semantic(text, text, integer, text[], timestamptz);
            CREATE OR REPLACE FUNCTION @search_hybrid_semantic(
                query_embedding text,
                embedding_model text DEFAULT '"""
                + SEARCH_EMBEDDING_DEFAULT_MODEL
                + r"""',
                max_results integer DEFAULT 50,
                sources text[] DEFAULT NULL,
                since timestamptz DEFAULT NULL,
                candidate_limit integer DEFAULT NULL
            )
            RETURNS TABLE (ref text, best bigint, fuse double precision, chunk_id text)
            LANGUAGE plpgsql
            SET jit = off
            -- VOLATILE only because the router EXPLAINs the scoped slice,
            -- which Postgres refuses inside a STABLE function. It reads only.
            VOLATILE
            AS $semantic$
            DECLARE
                per_source integer := least(greatest(coalesce(max_results, 50), 1), """
                + str(SEARCH_TEXT_MAX_RESULTS_CAP)
                + r""");
                requested_candidates integer;
                sem_adapters text[];
                candidate_sql text;
                slice_plan json;
                part_scope text;
                part_whole boolean;
                part_exact boolean;
                has_filtered_walk boolean := false;
                branches text[] := '{}';
                exact_scans text[] := '{}';
                ann_branches text[] := '{}';
                walk_parts integer[] := '{}';
                -- "+ 0" is the exact scan's plan barrier: the sort key no
                -- longer matches the HNSW ordering operator, so the planner
                -- cannot turn it back into an ANN scan. An OFFSET 0 subquery
                -- barrier also did that but forbids parallel workers: 880 ms
                -- serial vs 270-310 ms with three workers for 642k gmail rows.
                exact_scan constant text := $q$SELECT v.adapter, v.event_id, v.chunk_id,
                        (v.embedding OPERATOR(public.<=>) $4) + 0 AS distance
                    FROM %s v WHERE v.model = $1%s$q$;
                ann_branch constant text := $q$""" + SEMANTIC_ANN_BRANCH_SQL + r"""$q$;
                qvec public.halfvec("""
                + str(SEARCH_EMBEDDING_DIMENSIONS)
                + r""");
            BEGIN
                IF query_embedding IS NULL OR trim(query_embedding) = '' THEN
                    RAISE EXCEPTION 'search_hybrid_semantic: query_embedding is required'
                        USING HINT = 'pass one query embedding as a vector literal';
                END IF;
                qvec := query_embedding::public.halfvec("""
                + str(SEARCH_EMBEDDING_DIMENSIONS)
                + r""");
                -- Each invocation owns exactly one vector. The app now sends
                -- only the measured-best instructed form, so this is also the
                -- only ANN scan in a normal hybrid request.
                """
                + sources_alias_sql
                + r"""
                IF sources IS NOT NULL THEN
                    sem_adapters := ARRAY(
                        SELECT map.adapter
                        FROM (VALUES """ + adapter_source_values + r""") AS map(adapter, source)
                        WHERE map.source = ANY (sources)
                    );
                    IF coalesce(array_length(sem_adapters, 1), 0) = 0 THEN
                        RAISE EXCEPTION 'search_hybrid_semantic: unknown source filter %', sources
                            USING HINT = 'use timeline.search_text_sources() to list accepted source tokens';
                    END IF;
                END IF;
                requested_candidates := CASE
                    WHEN candidate_limit IS NOT NULL THEN least(
                        greatest(candidate_limit, per_source),
                        CASE WHEN sem_adapters <@ ARRAY[
                            'agent_session', 'agent_session_turn'
                        ]::text[] THEN """
                + str(SEARCH_HYBRID_AGENT_MAX_CANDIDATES)
                + r""" ELSE """
                + str(SEARCH_HYBRID_MAX_CANDIDATES)
                + r""" END
                    )
                    WHEN sem_adapters <@ ARRAY[
                        'agent_session', 'agent_session_turn'
                    ]::text[] THEN least(greatest(per_source * """
                + str(SEARCH_HYBRID_AGENT_CANDIDATE_MULTIPLIER)
                + ", "
                + str(SEARCH_HYBRID_AGENT_MIN_CANDIDATES)
                + "), "
                + str(SEARCH_HYBRID_AGENT_MAX_CANDIDATES)
                + r""")
                    ELSE least(greatest(per_source * """
                + str(SEARCH_HYBRID_CANDIDATE_MULTIPLIER)
                + ", "
                + str(SEARCH_HYBRID_MIN_CANDIDATES)
                + "), "
                + str(SEARCH_HYBRID_MAX_CANDIDATES)
                + r""")
                END;
                -- Route per partition. chunk_vectors carries adapter and
                -- occurred_at on the vector row and is LIST-partitioned by
                -- adapter, so each branch scans one partition and filters
                -- the row it reads. A partition wholly in scope walks its
                -- HNSW graph unfiltered. A partial slice of at most
                -- """ + f"{SEARCH_VECTOR_EXACT_SLICE_ROWS:,}" + r""" rows is scanned exactly, in
                -- parallel, over the time-ordered heap: measured 2026-10-14,
                -- 805k slack_file rows took 461 ms cold and 401 ms warm, and
                -- the result is exact. Filtered HNSW lost on every slice that
                -- size: at 4% of a partition it took 581 ms p50 / 7.8 s max
                -- and missed a quarter of the true top-400. A larger partial
                -- slice keeps most of its partition, where the graph wins.
                -- The planner's estimate sizes a slice in ~2 ms from
                -- per-partition occurred_at statistics (648,951 estimated vs
                -- 642,249 real for gmail since 2025-06-01); counting it
                -- instead cost up to 1.4 s at this threshold.
                """ + _semantic_partition_branches_sql() + r"""
                -- Every exact slice is one scan: a flattened UNION ALL with no
                -- per-partition LIMIT plans as a Parallel Append whose workers
                -- share all the partitions. 1.4M rows since 2026-06-01 across
                -- all four took ~800 ms as per-partition branches, 550 ms as
                -- one scan on the default 3 workers, and 383-430 ms on the 6
                -- these thresholds plan (contract C6: an idle 28-core host is
                -- the budget). The setup cost still keeps a small slice serial.
                IF coalesce(array_length(exact_scans, 1), 0) > 0 THEN
                    PERFORM set_config(
                        'max_parallel_workers_per_gather', '""" + str(SEARCH_VECTOR_EXACT_SCAN_WORKERS) + r"""', true
                    );
                    PERFORM set_config('min_parallel_index_scan_size', '8kB', true);
                    PERFORM set_config('min_parallel_table_scan_size', '8kB', true);
                    branches := branches || format(
                        '(SELECT e.* FROM (%s) e ORDER BY e.distance LIMIT $5)',
                        array_to_string(exact_scans, ' UNION ALL ')
                    );
                END IF;
                -- Graph walks run side by side, one per worker. A walk is a
                -- chain of synchronous random page reads, so walked one after
                -- another in a single backend the leg cost the SUM of the
                -- walks: production, 2026-11-11, unscoped, 6.47 s of which
                -- 6.08 s was read wait (walks of 1.45 + 2.98 + 1.81 + 0.23 s)
                -- on a host whose other 27 cores sat idle. Postgres will not
                -- plan a LIMIT subquery on a worker, so each walk is a
                -- PARALLEL SAFE function scan and the walks are the
                -- non-partial children of one Parallel Append: the leg costs
                -- the slowest walk. Rows are exactly the inline branches'.
                IF coalesce(array_length(walk_parts, 1), 0) = 1 THEN
                    branches := ann_branches || branches;
                ELSIF coalesce(array_length(walk_parts, 1), 0) > 1 THEN
                    IF current_setting('max_parallel_workers_per_gather')::integer
                            < array_length(walk_parts, 1) THEN
                        PERFORM set_config(
                            'max_parallel_workers_per_gather',
                            array_length(walk_parts, 1)::text, true
                        );
                    END IF;
                    branches := ARRAY[format(
                        '(SELECT w.* FROM (%s) w ORDER BY w.distance LIMIT $5)',
                        (SELECT string_agg(
                                    format($q$SELECT * FROM @search_hybrid_semantic_walk(%s, $1, $2, $3, $4, $5)$q$, p),
                                    ' UNION ALL ' ORDER BY o)
                           FROM unnest(walk_parts) WITH ORDINALITY AS u(p, o))
                    )] || branches;
                END IF;
                IF coalesce(array_length(branches, 1), 0) = 0 THEN
                    RETURN;
                END IF;
                -- A walk of whole partitions only (unscoped, or sources whose
                -- partitions are wholly in scope with no since) runs with
                -- ef_search at the pool size: it has no filter to starve it.
                -- 150 per graph touched 11.2k pages per query against 19.9k at
                -- 400 (the old global graph: 7.6k), but on the labeled
                -- benchmark it lost two voice-memo answers that exact search
                -- ranks first and 400 ranks 1-2 (2026-10-14); 250 matched
                -- 400's top-20 (SEARCH_HYBRID_MIN_CANDIDATES, 2026-12-11).
                -- Any FILTERED walk (has_filtered_walk) keeps 1,000: on one
                -- partition's graph a 400-row filtered walk can settle in the
                -- wrong neighbourhood entirely (two of twelve slack_file
                -- queries found none of the true top-50; 1,000 found 39-46).
                -- Both stay inside pgvector's 1,000 cap.
                PERFORM set_config(
                    'hnsw.ef_search',
                    CASE
                        WHEN NOT has_filtered_walk
                            THEN least(1000, greatest(requested_candidates, 100))
                        ELSE 1000
                    END::text,
                    true
                );
                PERFORM set_config('hnsw.iterative_scan', 'relaxed_order', true);
                PERFORM set_config('hnsw.max_scan_tuples', '100000', true);
                PERFORM set_config('hnsw.scan_mem_multiplier', '4', true);
                candidate_sql := format(
                    'SELECT u.* FROM (%s) u ORDER BY u.distance LIMIT $5',
                    array_to_string(branches, ' UNION ALL ')
                );
                -- Text is deferred all the way to final fusion: the vector
                -- row has none, so not even the top-k is detoasted here.
                RETURN QUERY EXECUTE format(
                    $q$SELECT c.adapter || ':' || c.event_id AS ref,
                              min(c.rnk)::bigint AS best,
                              sum(1.0 / (""" + str(SEARCH_HYBRID_RRF_K) + r""" + c.rnk))::double precision AS fuse,
                              (array_agg(c.chunk_id ORDER BY c.rnk))[1] AS chunk_id
                       FROM (
                           SELECT x.adapter, x.event_id, x.chunk_id,
                                  row_number() OVER (ORDER BY x.distance) AS rnk
                           FROM (%s) x
                       ) c
                       GROUP BY 1$q$,
                    candidate_sql
                ) USING embedding_model, sem_adapters, since, qvec, requested_candidates;
            END;
            $semantic$;
            """
            )
            self._command(
                r"""
            CREATE OR REPLACE FUNCTION @search_hybrid_exact(
                query text,
                max_results integer DEFAULT 50,
                sources text[] DEFAULT NULL,
                since timestamptz DEFAULT NULL,
                priorities text[] DEFAULT NULL
            )
            RETURNS TABLE (ref text, rnk bigint)
            LANGUAGE plpgsql
            SET jit = off
            -- VOLATILE only because the planner gate EXPLAINs the chunk probe,
            -- which Postgres refuses inside a STABLE function. It reads only.
            VOLATILE
            AS $exact$
            DECLARE
                per_source integer := least(greatest(coalesce(max_results, 50), 1), """
                + str(SEARCH_TEXT_MAX_RESULTS_CAP)
                + r""");
                exact_refs text[];
                chat_exact_refs text[];
                matched_chunks tid[];
                exact_plan json;
                exact_plan_where text;
                exact_est_rows numeric;
                saved_parallel_setup_cost text;
                saved_parallel_tuple_cost text;
                saved_min_parallel_scan text;
                saved_cpu_operator_cost text;
                exact_needle text := btrim(coalesce(query, ''));
                exact_needle_b text;
                exact_needle_c text;
                exact_grouped text;
                exact_pattern text;
                exact_pattern_b text;
                exact_pattern_c text;
                requested_priority text;
                sem_adapters text[];
            BEGIN
                """
                + sources_alias_sql
                + r"""
                """
                + priorities_guard_sql("search_hybrid_exact")
                + r"""
                IF sources IS NOT NULL THEN
                    sem_adapters := ARRAY(
                        SELECT map.adapter
                        FROM (VALUES """ + adapter_source_values + r""") AS map(adapter, source)
                        WHERE map.source = ANY (sources)
                    );
                    IF coalesce(array_length(sem_adapters, 1), 0) = 0 THEN
                        RAISE EXCEPTION 'search_hybrid_exact: unknown source filter %', sources
                            USING HINT = 'use timeline.search_text_sources() to list accepted source tokens';
                    END IF;
                END IF;
                -- The literal-substring leg. Gated on a short query: it is where
                -- BM25 tokenization and embeddings both fail (identifiers,
                -- names, paths) and literal matching wins. Plain-document
                -- machine tokens use the bounded chunk index below. Ordinary
                -- names and matching conversation windows keep the full exact
                -- path for quality and correct event identity. A natural-
                -- language question gains nothing from either one.
                -- The length floor matters: search_text_exact RAISES below it,
                -- which would take the whole hybrid search down.
                IF length(btrim(query)) >= """ + str(SEARCH_HYBRID_EXACT_MIN_CHARS) + r""" AND coalesce(
                       array_length(regexp_split_to_array(btrim(query), '\s+'), 1), 0
                   ) <= """ + str(SEARCH_HYBRID_EXACT_MAX_WORDS) + r""" THEN
                    BEGIN
                        -- search_text_exact() has to search the full timeline
                        -- document because exact mode promises whole-corpus
                        -- literal lookup. Hybrid only needs a cheap recall leg
                        -- for short identifiers. Retrieval chunks cover the
                        -- first 200k characters in bounded 2-6k rows, avoiding
                        -- the multi-megabyte TOAST recheck that dominated every
                        -- short hybrid query. Keep exact mode itself unchanged.
                        -- Match the exact function's deterministic amount and
                        -- phone variants so moving the leg does not narrow it.
                        -- Every short needle takes the bounded chunk path,
                        -- alphabetic names included. Until 2026-09-19 names
                        -- kept the full-document path because chunk anchoring
                        -- had moved one labeled proper name from rank 1 to 2;
                        -- the price, measured that day, was ~1 GB of heap read
                        -- and ~2s per two-word search -- the single largest
                        -- evictor of the search working set on the host
                        -- (6.4 GB across six probes) and the difference between
                        -- keyword at 0.9s and hybrid at 3.7-5.2s. The chat-
                        -- window recovery below still runs the full path for
                        -- conversations, where the chunk cannot name the member.
                        IF EXISTS (
                               SELECT 1
                               FROM pg_catalog.pg_index i
                               WHERE i.indexrelid = pg_catalog.to_regclass('"""
                + chunk_index_regclass
                + r"""')
                                 AND i.indisvalid
                                 AND i.indisready
                           ) THEN
                            exact_needle_b := regexp_replace(
                                exact_needle, '([0-9]),([0-9])', '\1\2', 'g'
                            );
                            IF length(exact_needle_b) < 3 THEN
                                exact_needle_b := exact_needle;
                            END IF;
                            exact_needle_c := exact_needle;
                            IF exact_needle ~ '^[0-9]{4,}([.][0-9]+)?$' THEN
                                LOOP
                                    exact_grouped := regexp_replace(
                                        exact_needle_c,
                                        '([0-9])([0-9]{3})([.,]|$)',
                                        '\1,\2\3'
                                    );
                                    EXIT WHEN exact_grouped = exact_needle_c;
                                    exact_needle_c := exact_grouped;
                                END LOOP;
                            ELSIF exact_needle ~ '^\+?[0-9() .-]{7,}$' THEN
                                exact_needle_c := regexp_replace(
                                    exact_needle, '[^0-9]', '', 'g'
                                );
                                IF length(exact_needle_c) < 3 THEN
                                    exact_needle_c := exact_needle;
                                END IF;
                            END IF;
                            exact_pattern := '%' || replace(replace(replace(
                                exact_needle, '\', '\\'), '%', '\%'), '_', '\_') || '%';
                            exact_pattern_b := '%' || replace(replace(replace(
                                exact_needle_b, '\', '\\'), '%', '\%'), '_', '\_') || '%';
                            exact_pattern_c := '%' || replace(replace(replace(
                                exact_needle_c, '\', '\\'), '%', '\%'), '_', '\_') || '%';
                            -- Planner row-estimate gate (~1ms): skip hopeless
                            -- common-word trigram scans that would spend >1s
                            -- only to hit LIMIT 5001 and return 0 rows.
                            -- Deduplicate identical pattern variants so the
                            -- planner does not triple-count the same ILIKE, and
                            -- keep c.occurred_at bare on the left so Postgres
                            -- uses its occurred_at histogram for scoped queries.
                            exact_plan_where := format('c.text ILIKE %L ESCAPE ''\''', exact_pattern);
                            IF exact_pattern_b IS DISTINCT FROM exact_pattern THEN
                                exact_plan_where := exact_plan_where
                                    || format(' OR c.text ILIKE %L ESCAPE ''\''', exact_pattern_b);
                            END IF;
                            IF exact_pattern_c IS DISTINCT FROM exact_pattern
                               AND exact_pattern_c IS DISTINCT FROM exact_pattern_b THEN
                                exact_plan_where := exact_plan_where
                                    || format(' OR c.text ILIKE %L ESCAPE ''\''', exact_pattern_c);
                            END IF;
                            exact_plan_where := '(' || exact_plan_where || ')';
                            IF sem_adapters IS NOT NULL THEN
                                exact_plan_where := exact_plan_where
                                    || format(' AND c.adapter = ANY (%L::text[])', sem_adapters);
                            END IF;
                            IF since IS NOT NULL THEN
                                exact_plan_where := exact_plan_where
                                    || format(
                                        ' AND c.occurred_at > %L::timestamptz - interval ''1 hour''',
                                        since
                                    );
                            END IF;
                            EXECUTE $q$EXPLAIN (FORMAT JSON) SELECT 1 FROM @search_chunks c WHERE $q$
                                || exact_plan_where
                              INTO exact_plan;
                            exact_est_rows := COALESCE(
                                (exact_plan -> 0 -> 'Plan' ->> 'Plan Rows')::numeric,
                                0
                            );
                            IF exact_est_rows > """ + str(SEARCH_HYBRID_EXACT_PLANNER_MAX_ROWS) + r""" THEN
                                exact_refs := NULL;
                            ELSE
                            -- One trigram recheck, not three. Until 2026-10-27
                            -- a count gate, the plain-document refs and the
                            -- conversation-window refs each re-ran the same
                            -- ILIKE over the chunk heap. A needle whose
                            -- trigrams are everywhere ("zach@hackclub.com Zach
                            -- Latta": 437,728 candidate chunks, 49 matches)
                            -- spent 7.5-8.5s per pass on one core, 22-29s in
                            -- all, and was the slowest leg of 21 of the 49 real
                            -- searches over 10s that day. Collect the matching
                            -- chunks' ctids once, capped like the old gate, and
                            -- read only those rows afterwards.
                            --
                            -- The planner costs the bitmap heap scan by the
                            -- trigram estimate (871 rows for that needle) and
                            -- keeps it serial; the recheck is the real cost.
                            -- The same scoped hints search_text_exact uses put
                            -- it on parallel workers: 2.9s on 4 workers against
                            -- 8.5s serial, measured on production that day.
                            saved_parallel_setup_cost := current_setting('parallel_setup_cost');
                            saved_parallel_tuple_cost := current_setting('parallel_tuple_cost');
                            saved_min_parallel_scan := current_setting('min_parallel_table_scan_size');
                            saved_cpu_operator_cost := current_setting('cpu_operator_cost');
                            PERFORM set_config('parallel_setup_cost', '0', true);
                            PERFORM set_config('parallel_tuple_cost', '0', true);
                            PERFORM set_config('min_parallel_table_scan_size', '0', true);
                            PERFORM set_config('cpu_operator_cost', '1', true);
                            -- EXECUTE format(...), not static statements: see
                            -- exact_one_shot. %1$L is the needle, %2$L-%4$L its
                            -- patterns; $1-$5 are sem_adapters, since,
                            -- priorities, per_source and the matched ctids.
                            EXECUTE format($lit$
                            SELECT array_agg(m.ctid)
                              FROM (
                                SELECT c.ctid
                                FROM @search_chunks c
                                WHERE (c.text ILIKE %2$L ESCAPE '\'
                                       OR c.text ILIKE %3$L ESCAPE '\'
                                       OR c.text ILIKE %4$L ESCAPE '\')
                                  AND (
                                      $1 IS NULL
                                      OR c.adapter = ANY ($1)
                                  )
                                  -- since, applied in the probe so an old
                                  -- match cannot use up the cap. A window
                                  -- chunk starts up to an hour before its
                                  -- events, as in the window join below.
                                  AND (
                                      $2 IS NULL
                                      OR c.occurred_at + interval '1 hour' > $2
                                  )
                                LIMIT """ + str(SEARCH_HYBRID_EXACT_MAX_CHUNK_MATCHES + 1) + r"""
                              ) m
                            $lit$, exact_needle, exact_pattern, exact_pattern_b, exact_pattern_c)
                              INTO matched_chunks
                              USING sem_adapters, since, priorities, per_source;
                            PERFORM set_config('parallel_setup_cost', saved_parallel_setup_cost, true);
                            PERFORM set_config('parallel_tuple_cost', saved_parallel_tuple_cost, true);
                            PERFORM set_config('min_parallel_table_scan_size', saved_min_parallel_scan, true);
                            PERFORM set_config('cpu_operator_cost', saved_cpu_operator_cost, true);
                            IF matched_chunks IS NULL
                               OR cardinality(matched_chunks) > """ + str(SEARCH_HYBRID_EXACT_MAX_CHUNK_MATCHES) + r""" THEN
                                exact_refs := NULL;
                            ELSE
                            EXECUTE format($lit$
                            SELECT array_agg(
                                       x.ref
                                       ORDER BY x.match_chunk ASC NULLS LAST,
                                                x.match_pos ASC NULLS LAST,
                                                x.occurred_at DESC
                                   )
                              FROM (
                                -- Plain document chunks retain the source event
                                -- id. Join back to timeline both to validate that
                                -- ref and to apply exact's deleted/Drive filters.
                                SELECT t.adapter || ':' || t.event_id AS ref,
                                       max(t.occurred_at) AS occurred_at,
                                       CASE
                                           WHEN %1$L ~ '[0-9]' THEN NULL
                                           ELSE min(c.chunk_index)
                                       END AS match_chunk,
                                       CASE
                                           -- Symbolic identifiers prefer their
                                           -- earliest chunk and position. Opaque
                                           -- numeric ids preserve recency.
                                           WHEN %1$L ~ '[0-9]' THEN NULL
                                           ELSE (array_agg(
                                               strpos(lower(c.text), lower(%1$L))
                                               ORDER BY c.chunk_index,
                                                        strpos(
                                                            lower(c.text),
                                                            lower(%1$L)
                                                        )
                                           ))[1]
                                       END AS match_pos
                                FROM @search_chunks c
                                JOIN @timeline_events t
                                  ON t.adapter = c.adapter
                                 AND t.event_id = c.event_id
                                WHERE c.ctid = ANY ($5)
                                  AND c.anchor NOT LIKE c.adapter || '|w|%%'
                                  AND t.search_text != ''
                                  AND NOT COALESCE(
                                      (t.metadata->>'deleted')::boolean, false
                                  )
                                  AND """
            + exact_one_shot(SEARCH_DRIVE_EXCLUSION_SQL)
            + r"""
                                  AND (
                                      $1 IS NULL
                                      OR t.adapter = ANY ($1)
                                  )
                                  AND ($2 IS NULL OR t.occurred_at >= $2)
                                  AND (
                                      $3 IS NULL
                                      OR t.priority::text = ANY ($3)
                                  )
                                GROUP BY t.adapter, t.event_id
                                ORDER BY match_chunk ASC NULLS LAST,
                                         match_pos ASC NULLS LAST,
                                         occurred_at DESC
                                LIMIT $4
                              ) x
                            $lit$, exact_needle, exact_pattern, exact_pattern_b, exact_pattern_c)
                              INTO exact_refs
                              USING sem_adapters, since, priorities, per_source, matched_chunks;

                            -- A conversation-window chunk represents the last
                            -- event in its (context, hour), not necessarily the
                            -- member that contains the literal. The chunk knows
                            -- its conversation and hour, so the member is found
                            -- by re-reading only those events -- through
                            -- timeline_events_context_time_idx -- for the most
                            -- recent matching windows. Until 2026-09-30 this ran
                            -- search_text_exact over every chat event instead: a
                            -- trigram scan of the 45 GB timeline heap that took
                            -- 1.6-11s ("Zorbin Hall" 7.3s, an amount 10.7s, a
                            -- phone number 8.9s) and was the slowest leg of
                            -- every short hybrid search that touched a chat.
                            EXECUTE format($lit$
                            SELECT array_agg(m.ref ORDER BY m.occurred_at DESC)
                              FROM (
                                SELECT t.adapter || ':' || t.event_id AS ref,
                                       t.occurred_at
                                FROM (
                                    SELECT c.source, c.context, c.adapter,
                                           c.occurred_at AS window_start
                                    FROM @search_chunks c
                                    WHERE c.ctid = ANY ($5)
                                      AND c.anchor LIKE c.adapter || '|w|%%'
                                      AND (
                                          $1 IS NULL
                                          OR c.adapter = ANY ($1)
                                      )
                                      AND (
                                          $2 IS NULL
                                          OR c.occurred_at + interval '1 hour' > $2
                                      )
                                    GROUP BY c.source, c.context, c.adapter, c.occurred_at
                                    ORDER BY c.occurred_at DESC
                                    LIMIT $4 * 2
                                ) w
                                JOIN @timeline_events t
                                  ON t.source = w.source
                                 AND t.context = w.context
                                 AND t.occurred_at >= w.window_start
                                 AND t.occurred_at < w.window_start + interval '1 hour'
                                 AND t.adapter = w.adapter
                                WHERE (t.search_text ILIKE %2$L ESCAPE '\'
                                       OR t.search_text ILIKE %3$L ESCAPE '\'
                                       OR t.search_text ILIKE %4$L ESCAPE '\')
                                  AND t.search_text != ''
                                  AND NOT COALESCE(
                                      (t.metadata->>'deleted')::boolean, false
                                  )
                                  AND ($2 IS NULL OR t.occurred_at >= $2)
                                  AND (
                                      $3 IS NULL
                                      OR t.priority::text = ANY ($3)
                                  )
                                ORDER BY t.occurred_at DESC
                                LIMIT $4
                              ) m
                            $lit$, exact_needle, exact_pattern, exact_pattern_b, exact_pattern_c)
                              INTO chat_exact_refs
                              USING sem_adapters, since, priorities, per_source, matched_chunks;
                            exact_refs := (
                                coalesce(exact_refs, ARRAY[]::text[])
                                || coalesce(chat_exact_refs, ARRAY[]::text[])
                            )[1:per_source];
                            END IF;
                            END IF;
                        ELSE
                            SELECT array_agg(x.ref)
                              INTO exact_refs
                              FROM (
                                SELECT h.ref
                                FROM @search_text_exact(
                                    query, per_source, sources, since, priorities
                                ) AS h
                              ) x;
                        END IF;
                    EXCEPTION WHEN OTHERS THEN
                        -- The literal leg is an enhancement; losing the whole
                        -- search because it failed would be worse than
                        -- returning the other two legs. Loud, though: a silent
                        -- drop is how a degraded search layer goes unnoticed
                        -- for weeks. Same contract as search_text's per-branch
                        -- guard.
                        RAISE WARNING 'search_hybrid_exact: literal leg failed (%); returning no literal evidence', SQLERRM;
                        exact_refs := NULL;
                    END;
                END IF;
                RETURN QUERY
                SELECT u.ref, u.ordinality::bigint AS rnk
                FROM unnest(coalesce(exact_refs, '{}'::text[]))
                     WITH ORDINALITY AS u(ref, ordinality);
            END;
            $exact$;
            """
            )
            self._command(
                r"""
            CREATE OR REPLACE FUNCTION @search_hybrid_fuse(
                query text,
                max_results integer DEFAULT 50,
                lexical_refs text[] DEFAULT NULL,
                semantic_legs jsonb DEFAULT '[]'::jsonb,
                exact_refs text[] DEFAULT NULL,
                priorities text[] DEFAULT NULL
            )
            RETURNS SETOF @search_text_hit
            LANGUAGE plpgsql
            SET jit = off
            -- Keeps the walk below lazy: with a full sort disabled the planner
            -- always takes the incremental one, whatever it estimates.
            SET enable_sort = off
            SET enable_incremental_sort = on
            STABLE
            AS $fuse$
            DECLARE
                per_source integer := least(greatest(coalesce(max_results, 50), 1), """
                + str(SEARCH_TEXT_MAX_RESULTS_CAP)
                + r""");
                requested_priority text;
                -- The app's sentence detector, mirrored: five or more words
                -- of which at least two are function words. A sentence keeps
                -- flat lexical weight; a term bag or identifier gets the
                -- BM25 head bonus below.
                query_words text[] := regexp_split_to_array(lower(btrim(coalesce(query, ''))), '\s+');
                query_is_sentence boolean;
            BEGIN
                """
                + priorities_guard_sql("search_hybrid_fuse")
                + r"""
                query_is_sentence := coalesce(array_length(query_words, 1), 0) >= 5 AND (
                    SELECT count(*) FROM unnest(query_words) AS w(word)
                    WHERE btrim(w.word, '.,!?;:''"') = ANY (ARRAY["""
                + SEARCH_SENTENCE_WORDS_SQL
                + r"""])
                ) >= 2;
                RETURN QUERY
                WITH lex AS (
                    SELECT u.ref, u.ordinality AS rnk
                    FROM unnest(coalesce(lexical_refs, '{}'::text[]))
                         WITH ORDINALITY AS u(ref, ordinality)
                ),
                sem_input AS (
                    SELECT j.ref, j.best, j.fuse, j.chunk_id
                    FROM jsonb_to_recordset(coalesce(semantic_legs, '[]'::jsonb))
                         AS j(ref text, best bigint, fuse double precision, chunk_id text)
                ),
                sem_ranked AS (
                    SELECT g.ref, g.chunk_id,
                           row_number() OVER (ORDER BY g.fuse DESC, g.best ASC) AS rnk
                    FROM (
                        SELECT j.ref,
                               min(j.best) AS best,
                               sum(j.fuse) AS fuse,
                               (array_agg(j.chunk_id ORDER BY j.best))[1] AS chunk_id
                        FROM sem_input j
                        GROUP BY j.ref
                    ) g
                ),
                exact_ranked AS (
                    SELECT u.ref, u.ordinality AS rnk
                    FROM unnest(coalesce(exact_refs, '{}'::text[]))
                         WITH ORDINALITY AS u(ref, ordinality)
                ),
                merged AS (
                    SELECT COALESCE(l.ref, s.ref, x.ref) AS ref,
                           s.chunk_id,
                           (COALESCE(
                                CASE WHEN NOT query_is_sentence AND l.rnk <= """
                + str(SEARCH_HYBRID_LEXICAL_HEAD_RANKS)
                + r""" THEN """
                + str(SEARCH_HYBRID_LEXICAL_HEAD_WEIGHT)
                + r""" ELSE 1.0 END / ("""
                + str(SEARCH_HYBRID_RRF_K)
                + r""" + l.rnk), 0) + """
                + str(SEARCH_HYBRID_SEMANTIC_WEIGHT)
                + r""" * COALESCE(1.0 / ("""
                + str(SEARCH_HYBRID_RRF_K)
                + r""" + s.rnk), 0) + """
                + str(SEARCH_HYBRID_EXACT_WEIGHT)
                + r""" * COALESCE(1.0 / ("""
                + str(SEARCH_HYBRID_RRF_K)
                + r""" + x.rnk), 0)) AS rrf
                    FROM lex l
                    FULL OUTER JOIN sem_ranked s ON s.ref = l.ref
                    FULL OUTER JOIN exact_ranked x ON x.ref = COALESCE(l.ref, s.ref)
                ),
                -- Walk the candidates best score first and stop once enough
                -- have passed the filter. The input arrives in score order, so
                -- an Incremental Sort reads whole groups of equal score: a tie
                -- at the cut is still settled by the newest event. The ref only
                -- settles events of one score and one time, which had no order.
                winners AS MATERIALIZED (
                    SELECT m.ref, m.chunk_id, m.rrf,
                           t.adapter, t.source, t.kind, t.context, t.actor, t.occurred_at,
                           t.source_pk, t.metadata, t.search_text, t.title, t.source_table,
                           t.priority
                    FROM (SELECT * FROM merged ORDER BY merged.rrf DESC) m
                    -- Per-result primary-key probes avoid a 47M-row hash join.
                    CROSS JOIN LATERAL (
                        SELECT t.* FROM @timeline_events t
                        WHERE t.adapter = split_part(m.ref, ':', 1)
                          AND t.event_id = substring(m.ref FROM length(split_part(m.ref, ':', 1)) + 2)
                          AND (priorities IS NULL OR t.priority::text = ANY (priorities))
                        LIMIT 1
                    ) t
                    ORDER BY m.rrf DESC, t.occurred_at DESC, m.ref
                    LIMIT per_source
                )
                SELECT COALESCE(tmap.source, t.source) AS source,
                       """ + exact_subsource_case + r""" AS subsource,
                       t.context,
                       COALESCE(t.actor, '') AS who,
                       t.occurred_at AS occurred_at,
                       COALESCE(t.source_pk->>'account', t.metadata->>'account', '') AS account,
                       t.ref,
                       COALESCE(c.text, """ + preview_fn_sql + r"""(t.search_text, query)) AS text,
                       (-t.rrf)::real AS score,
                       COALESCE(t.title, '') AS title,
                       COALESCE(t.source_table, '') AS source_table,
                       t.source_pk,
                       t.priority::text AS priority
                FROM winners t
                LEFT JOIN @search_chunks c ON c.chunk_id = t.chunk_id
                LEFT JOIN (VALUES """
                + adapter_source_values
                + r""") AS tmap(adapter, source) ON tmap.adapter = t.adapter
                ORDER BY t.rrf DESC, t.occurred_at DESC, t.ref;
            END;
            $fuse$;
            """
            )
            self._command(
                r"""
            CREATE OR REPLACE FUNCTION @search_hybrid(
                query text,
                query_embedding text,
                embedding_model text DEFAULT '"""
                + SEARCH_EMBEDDING_DEFAULT_MODEL
                + r"""',
                max_results integer DEFAULT 50,
                sources text[] DEFAULT NULL,
                since timestamptz DEFAULT NULL,
                priorities text[] DEFAULT NULL
            )
            RETURNS SETOF @search_text_hit
            LANGUAGE plpgsql
            SET jit = off
            STABLE
            AS $hybrid$
            DECLARE
                per_source integer := least(greatest(coalesce(max_results, 50), 1), """
                + str(SEARCH_TEXT_MAX_RESULTS_CAP)
                + r""");
                lexical_refs text[];
                semantic_legs jsonb := '[]'::jsonb;
                exact_refs text[];
                requested_priority text;
            BEGIN
                """
                + priorities_guard_sql("search_hybrid")
                + r"""
                IF query_embedding IS NULL OR trim(query_embedding) = '' THEN
                    RAISE EXCEPTION 'search_hybrid: query_embedding is required'
                        USING HINT = 'pass the query embedding as a vector literal; use search_text() for keyword-only search';
                END IF;
                SELECT array_agg(x.ref ORDER BY x.rnk)
                  INTO lexical_refs
                  FROM (
                    SELECT h.ref, row_number() OVER () AS rnk
                    FROM @search_text(query, per_source, sources, since, priorities) h
                  ) x;
                SELECT coalesce(jsonb_agg(to_jsonb(s)), '[]'::jsonb)
                  INTO semantic_legs
                  FROM @search_hybrid_semantic(
                      query_embedding, embedding_model, per_source, sources, since
                  ) s;
                SELECT array_agg(x.ref ORDER BY x.rnk)
                  INTO exact_refs
                  FROM @search_hybrid_exact(
                      query, per_source, sources, since, priorities
                  ) x;
                RETURN QUERY
                SELECT * FROM @search_hybrid_fuse(
                    query, per_source, lexical_refs, semantic_legs, exact_refs, priorities
                );
            END;
            $hybrid$;
            """
            )
            # The catalog cannot comment a function, and this one is a trap
            # from `pdw schema`: agents found it, called search_hybrid('terms',
            # 20) and got 42883. The comment travels with the function so any
            # \df / describe surface says so before the call is made.
            self._command(
                "COMMENT ON FUNCTION @search_hybrid(text, text, text, integer, text[], timestamptz, text[]) "
                "IS $c$INTERNAL IMPLEMENTATION FUNCTION; not a second search entry point and not callable "
                "from plain SQL: it takes a precomputed query embedding only the app can produce, so "
                "search_hybrid('terms', 20) fails with 42883. Hybrid retrieval is the search tool "
                "/ pdw search; from SQL use timeline.search_text (BM25) or timeline.search_text_exact.$c$"
            )
        # to_bm25query() resolves the timeline BM25 index by NAME, and the
        # EXECUTE'd branch SQL resolves the search_text_hit row type, both
        # through the CALLER's search_path. App/API query sessions run with
        # the default path ('"$user", public'), which stopped covering those
        # objects when the schema reorganization moved them out of public —
        # the per-branch exception guard then swallowed the lookup errors and
        # every search through the app silently returned zero rows. Pin the
        # function's own search_path so resolution never depends on the
        # session.
        #
        # Executed RAW: this statement quotes schema names, and in the public
        # namespace several of them ("apple_notes", "apple_messages", ...) are
        # ALSO canonical logical relation names, which _command's qualifier
        # would rewrite into schema.table references mid-list (a syntax
        # error). Everything here is already physical, so qualification is
        # both unnecessary and harmful.
        self._raw_command(self._search_text_alter_sql())
