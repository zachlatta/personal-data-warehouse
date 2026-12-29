# Timeline search and hybrid retrieval

Part of [search.md](../search.md). Start at [AGENTS.md](../../../AGENTS.md).

## Timeline search and hybrid retrieval

Text search runs through three timeline functions plus one app tool:

- `timeline.search_text(query, max_results, sources, since, priorities)` — ranked BM25. Hits carry
  `occurred_at` (the same name as `timeline.events`'), `title`, `source_table`, `source_pk` for one-hop
  drill-down; the `text` preview is windowed around the first matched term; `sources`
  accepts familiar aliases (`apple_messages`, `voice_memos`, `drive`, ...); a partially
  failed fan-out WARNs and a fully failed one raises — an empty result is never a broken
  search layer in disguise.
- `timeline.search_text_exact(...)` — literal substring, recency-ordered, and it also
  matches number-format variants of the needle (thousands separators both ways, phone
  punctuation stripped).
- `timeline.context(ref, before, after)` — the **conversation** around a hit, chosen per
  source: a Gmail hit returns its thread, a Slack hit returns its thread when it is in one
  and otherwise the messages around it in its channel, an iMessage/WhatsApp hit returns the
  rest of that chat, and an agent-session turn returns the neighbouring turns of the same
  session. Everything else returns the neighbouring events of the hit's `(source, context)`
  stream. See [Conversation context](#conversation-context-what-timelinecontext-returns).

The named parameters are exactly `max_results`, `sources`, `since` and `priorities`; anything
else is an invented name and raises. `priorities` is the attention filter documented under
[Timeline priority tiers](../../../AGENTS.md#timeline-priority-tiers) — `priorities => ARRAY['self','direct']`
in SQL, `--priority self,direct` on the CLI, `"priorities": [...]` on the tool.

### Where the search SQL is written

`src/personal_data_warehouse/search_functions.py` generates `search_text`, `search_text_exact`,
`search_hybrid` and `timeline.context()`. It holds the generator
(`_ensure_search_text_function`), every setting and helper the generator puts in the SQL
(`SEARCH_TEXT_*`, `SEARCH_HYBRID_*`, `SEARCH_VECTOR_*`, `SEARCH_SOURCE_DEFS`, the shards) and
`_search_schema_signature`. `PostgresWarehouse` inherits its class. When to rebuild, the prewarm
and the index definitions are still in `postgres.py`.

- **The signature decides whether a deploy rebuilds the functions.** It hashes the generator
  method's source text and the values listed in `_search_schema_signature`. An edit inside the
  generator, even to a comment or its indentation, rebuilds once. A setting that is not listed
  (`SEARCH_TEXT_SCORE_SCAN_CHARS` is one) changes the SQL but not the signature, so a deployment
  keeps the old function: list a setting there before you add or retune it.
- **To change a setting in a running process or a test, set it on `search_functions`.**
  Import a setting from there too. The same names in `postgres.py` are copies: setting one there
  changes neither the SQL nor the signature.

To run the tests of this area:

```bash
uv run pytest tests/test_search_functions.py tests/test_search_text_dated.py \
  tests/test_postgres_warehouse.py tests/test_search_index.py tests/test_timeline.py
```

### A BM25 scan is a statement of its own

`to_bm25query(query, index)` names an index, but pg_textsearch holds the planner to that
name only for a scan in the statement's own `ORDER BY`. For a scan inside a subquery or a
`UNION` arm it checks the finished plan and raises *"query specifies index X but planner
chose index Y"* if another index covering the rows looked cheaper. Which one looks cheaper
moves with page counts, `ANALYZE`, and which indexes have written their newest rows to a
segment. A session that ends by being terminated writes such segments, so a test database
could differ from run to run with the same code and the same rows.

So `search_text_pool_partition()` and the per-source branches run each scan with its own
`EXECUTE` and count or collect its rows in a loop. Do not wrap one to number or join its
rows (`test_every_bm25_scan_in_search_text_is_a_statement_of_its_own`,
`test_every_scope_scans_the_index_it_names_whatever_the_planner_thinks_it_costs`).

### Conversation context: what `timeline.context()` returns

A hit is one line. What makes it readable is the conversation it was said in — and for the
sources people actually ask about, that is **not** the rows sharing its `context` column.
`context` is a DISPLAY label, and two of them are actively misleading:

| source | what `context` stores | what the generic walk returned |
| --- | --- | --- |
| `gmail` | the mailbox account | 1,187 emails across 472 threads in one account-week (2026-08-27), so a 15-a-side window was thirty strangers and never the reply |
| `slack` (mpim) | the literal string `group DM` | 65 distinct group DMs and 635 events interleaved over 30 days |
| `slack` (channel) | `#name` | the channel, but a threaded reply read as bare channel chatter |

So a conversational source resolves its neighbours in the **source table**, whose indexes
already express the real conversation, and joins the resolved ids back to `timeline.events`
by its primary key:

| adapter | the conversation | index that serves it |
| --- | --- | --- |
| `gmail_email` | the thread | `base_gmail.messages (account, thread_id, internal_date DESC)` |
| `slack_message` | the thread when Slack says the row is a reply or a parent with replies, else the conversation | `base_slack.messages (account, team_id, conversation_id, thread_ts)` / `(…, message_datetime DESC)` |
| `apple_message` | the chat | `base_apple_messages.chat_messages (account, chat_id, message_date DESC)` |
| `whatsapp_message` | the chat | `base_whatsapp.messages (account, chat_id, message_at DESC)` |
| `intelligence_comms_message` | the Channels topic, by its id (two may share a title) | `base_intelligence.comms_messages (account, topic_id, created_at, message_id)` |

Every other adapter keeps the generic `(source, context)` walk, which is the right answer
where `context` IS the identity (an agent session's `<source>|<session_id>`, a calendar id,
a folder path) or where the events are not a conversation at all (photos, health, finance).
Which adapters do is **declared**, in `TIMELINE_CONTEXT_STREAMS` /
`TIMELINE_CONTEXT_GENERIC_ADAPTERS`, never inferred — `test_every_adapter_declares_how_its_conversation_is_read`
fails a new adapter that made no decision, the same hole `TIMELINE_TABLE_COVERAGE` closes
for C1.

Four things here are load-bearing and each was paid for:

- **Nothing about `timeline.events` changed.** Not the stored `context`, so no
  `adapter_signature` change and no 46.8M-row Slack re-walk; and no new index on the 45 GB
  heap, because the source tables already had the right ones.
- **The anchor is a plpgsql record, not a joined CTE.** Putting it in a `WITH` makes it
  referenced twice, so Postgres materializes it and every ordering bound becomes a join
  qual against an opaque CTE scan instead of an index qual. Measured 2026-08-27 on the
  busiest Slack channel: each leg alone ran 183ms (one reference, so the CTE inlined) and
  the two together **timed out past the 60s budget**. As a record it is 162-295ms for 31
  rows; the Gmail thread walk is 165-212ms.
- **The walk goes outward from the anchor in both directions**, rather than materializing
  the conversation and slicing it — production Gmail threads run past 60 messages and a
  Slack channel past a million.
- **A stream that resolves nothing falls through to the generic walk**, never to an empty
  transcript. An iMessage with no chat row, or a source row deleted out from under its
  timeline event, gets neighbours-in-time rather than silence.

**Known gap:** the stored Slack `context` is still `group DM` for every mpim, and that
column also keys the semantic chunk windows in `derived_search.chunks`, so all 65 group DMs
are still embedded as one hourly conversation. Fixing it is an adapter edit that re-walks
every Slack row — batch it with the next one, and read
[What a classification change costs](priority-and-rewalks.md#what-a-classification-change-costs) first.

A **broad** (unscoped) `search_text` call does not fan out per source: it pools candidates
from two index-ordered BM25 scans — the global index for the high-volume adapters, a partial
index (`timeline_events_search_text_bm25_lowvol_idx`) for the low-volume tail — and applies
the per-source floor to that pool. The old per-source fan-out ran eighteen branches serially
in one plpgsql loop, so its wall clock was the SUM of every branch (6.9s warm, 21.7s cold on
the production corpus) while one index-ordered scan of the same index is tens of
milliseconds. A **scoped** call (`sources => ARRAY[...]`) still runs the per-source
branches. Several things there are load-bearing and easy to undo by accident.

**The pool carries the scan's ORDINAL, not a score.** Each partition is
`ORDER BY <bm25 operator> LIMIT n`, so its rows already emerge in exact relevance order and
the ordinal IS the rank; naming the operator in the pool's SELECT list as well re-tokenizes
every pooled document to recover a number the ordering already encoded. Because the two
partitions split by adapter and every source's adapters live entirely in one of them, the
per-source floor needs no score at all — only the cross-partition fill does, and the top-k
of two score-sorted lists is contained in each list's own first k, so at most a couple of
hundred candidates are ever scored instead of ~5,800. Measured on production 2026-08-26,
end to end through the two-statement shape the function actually uses: a broad pool went
575ms → 85ms warm and 1.1-2.2s → 0.3-1.2s cold, and with `priorities => ARRAY['self']`,
where every surviving document is one of Zach's own large ones, 11.5s → 0.47s warm and
13.6-37.3s → 1.5-7.6s cold (p50 2.4s). The score *vectors* of the top 50 are
byte-identical before and after on every query tested; only ties reorder.
**Measure this the way the function does it** — one `array_agg` statement — because
`SELECT count(*) FROM (…)` lets the planner delete the unused score expression, which made
an early measurement of this read the whole cost as free.

The ordinal is honest where `bm25_get_current_score()` is not: it is assigned
after an explicit ORDER BY, so it is right on the seq-scan-and-sort plan a small or new
table gets, which is exactly where that helper returns a garbage constant. It stays banned
(`test_search_text_scores_with_the_bm25_operator_not_the_scan_helper`).

The pool pins `enable_sort = off` for the scans (the planner has no cost model for the bm25
operator and otherwise re-scores every row of a selective adapter filter, ~5.6ms per
document) — but **only** for the scans: the pool is collected into arrays in its own
statement and the hint is restored before the ranking runs, because leaving it over the
whole plan left the planner no sane way to feed the window function and one query then ran
for five MINUTES. No window runs under the hint: `search_text_pool_partition()` counts the
ordinal in its loop ([why](#a-bm25-scan-is-a-statement-of-its-own)).
The low-volume partition needs its OWN index — scanning those adapters through the global
index walks past millions of gmail/slack documents and took 15-16s on an unlucky query.
And the pool depth is a measured trade (`SEARCH_TEXT_BROAD_POOL`): deeper gives the
per-source floor more to promote, up to a point where latency grows and scores do not.

**The pooled scan is one-shot dynamic SQL with the query text inlined, and that is
the difference between 190ms and 28 seconds.** Measured 2026-09-19 on production, same
words, same session: the pool as a static plpgsql statement — an SPI cached plan with
`query` as a parameter to `to_bm25query()` — took 14–28s on queries whose matches
include a few multi-megabyte `self`-tier documents (77 Drive files for one two-word
probe), while the identical statement with the query as a literal took 4–190ms, and a
`PREPARE`d statement was just as slow under `force_custom_plan`, so it is the
cached-plan path itself that makes pg_textsearch re-score every returned document
rather than trust the index order. The scoped branches always inlined the query
(`%1$L`); the two pools now do too, with `priorities` and `since` passed through
`USING`, and `test_search_text_pool_is_one_shot_dynamic_sql_with_the_query_inlined`
refuses a static `to_bm25query(query, …)` inside the pool. The symptom to recognise:
`auto_explain` shows the index scan returning a few hundred rows with ~20k buffers and
~130ms of I/O, and the statement still takes 25 seconds — the time is in the per-row
re-scoring, which no node attributes. A related trap found the same day: a plain
`REINDEX` of a BM25 index wrote `pg_class.reltuples = 212,042` for the 61M-row
timeline heap (a 280x under-estimate); `ANALYZE timeline.events` repaired it in 19s.
Check `reltuples` after any index rebuild on that table.

**An attention-scoped broad call reads its own pair of indexes, and the literal tier
predicate beside them is load-bearing.** `priorities => ARRAY['self']` is the query C3
exists for, and it was the slowest thing in the layer: `self` is 1.01% of 49M rows and
`self` + `direct` is 2.72%, so filling a 5,000-row pool from the global index walks ~500k
score-ordered documents and pays a *random heap visit* on each one to read the tier —
measured 2026-08-26 on novel queries, cold 15-20s, and through the app's multi-leg hybrid
past the 60s statement ceiling twice. When every requested tier is one the partial
`..._bm25_attention_idx` / `..._bm25_attention_lowvol_idx` pair contains, the same
two-partition pool is taken from them instead. Three things there are easy to get wrong:

- **The subset test is the whole safety argument.** Those indexes hold only `self` and
  `direct`, so a call for `noise` (82% of the corpus), for `cc`, or with no filter at all
  must fall back to the general pair. Serving it from the attention pair would return
  *silently empty*, which is the worst failure this layer has.
- **The scan repeats `priority IN ('self','direct')` as a LITERAL**, beside the runtime
  `priorities` filter that does the actual selecting. A partial index is only usable when
  the planner can prove the query implies its predicate, and `priorities` is a runtime
  array it can prove nothing about. Drop the literal and the planner picks the global index
  — and vchord-bm25 then RAISES, because `to_bm25query()` pins an index by name and checks.
- **The big attention index deliberately carries no adapter list.** Its predicate is the
  tier alone and the high-volume partition adds `adapter NOT IN (...)` as an ordinary
  filter, because a predicate derived from the adapter registry needs
  `rebuild_on_definition_change`, and that rebuild is a non-concurrent DROP+CREATE — minutes
  of exclusive lock on the 45 GB timeline heap.
  **Only the Dagster image performs that rebuild** (`PDW_INDEX_DEFINITION_OWNER=1`, set in
  the `Dockerfile`; every other process logs the drift and leaves the index alone). Every
  client that opens the warehouse runs `ensure_*` — the Mac uploaders and resident mutation
  workers carry the production URL — and a checkout one deploy behind reads the CURRENT
  index as drifted: from 2026-09-14 to 09-16 porygon (on the pre-Hacker-News commit) and
  Dagster rebuilt both low-volume BM25 indexes to each other's definition ~16 times an
  hour each, 30-45s of exclusive lock on `timeline.events` per rebuild, and every Slack
  freshness pass sat minutes behind that lock (DM landing p95 ~30 min). `git pull` on the
  Mac is the immediate repair; the ownership flag is what keeps it from recurring. The low-volume attention index must carry
  the list to be the low-volume partition at all, and at 90k documents it rebuilds in 59s.

**The pair holds `cc` too since 2026-09-10, because the scope the advice recommends has
to be the scope the index serves.** Every surface says "attention = `self,direct,cc`", and
the pair held only `self` and `direct` — the original argument being that `cc` was 6.9M
rows. The 2026-08-26 re-tiering shrank `cc` to 1.18M (self 524k, direct 830k, cc 1.18M,
background 1.18M, noise 55.4M on 2026-09-10), and from then on the recommended scope was
the one shape the subset test rejected: a `self,direct,cc` search fell through to the
global pair and walked the corpus with a heap visit per document. Measured 2026-09-09 on
novel queries: unscoped hybrid p50 1.4–1.9s, `self,direct,cc` **9.2 / 10.2 / 10.0s**, and
the weekly benchmark row read 11.2s for the same scope beside 5.3s unscoped. The
optimized set is `optimized_bm25_priorities` in the catalog (2.5M of 59M rows) and the
production pair was rebuilt in the same maintenance window as the plain REINDEX below.
Measured 2026-09-10 02:23Z, novel queries, thirty minutes after the window and with the
startup prewarm's I/O settled (`io some avg60` 2.7%): unscoped hybrid 1.29 / 1.27 / 1.57s,
`self,direct,cc` **1.5 / 1.3 / 4.9 / 1.5 / 4.1s** (p50 1.5s, from 10s). The window itself:
attention pair rebuilt with `cc` in 4m26s (944 MB + 17 MB), plain `REINDEX` of the global
index in 13m51s (**12 GB → 6.2 GB**) and of the low-volume one in 1m29s (235 → 117 MB);
`cache_residency` went from 9.5% to 38% of a working set that shrank from 23.8 to 17.6 GB.
Two things to know before repeating it: a plain `REINDEX` of the global index blocks
timeline writes and global searches for the whole fourteen minutes, and the deploy that
follows (a changed index fingerprint) runs its own 26 GB prewarm at startup — the first
searches after it read 16s / 45s, which is the prewarm's I/O, not the rebuild.

**The prior-agent-work scope (`self,background`) has its own pair since 2026-11-26**, for
the same reason. It is the other scope every surface recommends (the catalog's selection
guide), and the attention pair cannot hold it, so it walked the global index: about 2.5M
of 66.6M rows, so a 5,000-row pool paid ~53,000 one-at-a-time heap visits. Measured on
production 2026-11-26, cold: **14.1 s** for that partition, 13.5 s of it read wait (27,487
blocks at 0.49 ms) on an otherwise idle 28-vCPU host — against 0.27 s warm, and 0.49 s cold
for an attention-scoped pool from its partial index. Slow searches whose
slowest leg was the scoped lexical one were the largest group of C6's idle-host slow
searches. `..._bm25_agent_work_idx` / `..._bm25_agent_work_lowvol_idx` follow the attention
pair's rules (literal tier predicate, subset test, no adapter list on the big one).
`search_text_pool` tries attention first. Since 2026-12-01 both scopes' big index is three
hash shards (see the performance contract below), and each scope takes its indexes only
when every shard and its low-volume partner are valid, because the deploy that adds them
builds them `CONCURRENTLY` and the shards that exist hold only part of the scope. Until
then the scope keeps the general pair. The shards' scoring arms name the index through a
scalar sub-SELECT: the `IMMUTABLE` `to_bm25query()` is folded at plan time even in a CASE
arm no row reaches, and it raises on a missing index.

**A mix of the two scopes has no index of its own, and reading both sets was tried and left
out.** `self,direct,cc,background` is a subset of neither, so it uses the global shards. Pooling
from both sets halves the pages and is faster cold. But each set orders rows by its own
statistics, so staying close to the global ranking means scoring more whole documents: with the
pages in memory that was slower than the global shards, also with the scoring on the workers,
and scoring fewer changed the results.

**No index build runs under the search-schema lock (since 2026-11-27).** The
first deploy of this pair built it inside `_ensure_search_views_if_possible`, which held
`SEARCH_SCHEMA_REFRESH_LOCK_ID` while every other ensure call queued in a blocking
`pg_advisory_lock`. A concurrent build waits for every older snapshot, and each queued
statement is one, so Postgres killed the build as a deadlock four times in 15 minutes and
the queue filled `max_connections`. The deploy was reverted. Now the timeline index pass
runs before that lock is taken, under `_ensure_indexes`' own try-lock. Waiters poll
`pg_try_advisory_lock` between statements, so they hold no snapshot. After
`_SEARCH_SCHEMA_LOCK_WAIT_SECONDS` they skip, because the holder runs the same DDL. A
leftover invalid index from an interrupted build is dropped `CONCURRENTLY` and rebuilt by
the next index pass. The earlier attention pair never met this, because it was built by
hand on production before its code deployed.

Repeated 2026-09-19 14:27–14:49Z after the 09-14..16 index-definition flap had doubled
every BM25 index again: plain `REINDEX` of the global index in 15m50s (**12 GB → 6.36 GB**),
the attention index in 4m41s (1.9 GB → 968 MB), the low-volume pair in 47s + 30s
(298 → 148 MB, 41 → 39 MB), each with `lock_timeout = 90s` and a retry loop so the
rebuild queues behind readers instead of wedging them; no lock waiters were seen. All
four passed the cold probe after `pg_buffercache_evict_relation` + `drop_caches`, the
Dagster prewarm fired by itself on the relfilenode change, and `cache_residency` read
**35.9%** of an 18.1 GB working set (from 10.3% of 25.7 GB) within ten minutes.

The pair cost 14 MB + 533 MB against the global index's 10.2 GB and took 59s + 4m35s to
build `CONCURRENTLY` on production (1,333,278 documents). Measured there the same day on
twelve novel term-bag queries per tier, **alternating which implementation ran first** so
neither one gets the other's warmed cache — an unbalanced order is worth 5-10x here and
will tell you whatever you want to hear:

| call | before (p50 / p90) | after (p50 / p90) |
| --- | --- | --- |
| `priorities => ARRAY['self']` cold | 13.7s / 24.2s | **2.3s / 8.7s** |
| `priorities => ARRAY['self']` warm | 10.7s / 20.8s | **1.7s / 1.9s** |
| `priorities => ARRAY['self','direct']` cold | 8.7s / 15.4s | **1.1s / 1.5s** |
| `priorities => ARRAY['self','direct']` warm | 7.1s / 16.5s | **1.0s / 1.4s** |
| unscoped (must not regress) cold | 1.7s / 3.3s | 2.0s / 3.7s |
| unscoped warm | 0.19s / 0.79s | 0.21s / 0.70s |
| `ARRAY['noise']` (must not regress) cold | 1.8s / 2.5s | 2.0s / 2.9s |
| `ARRAY['noise']` warm | 1.9s / 2.3s | 2.0s / 2.2s |

The unscoped and `noise` rows run byte-identical SQL before and after — verified by
comparing `(ref, score)` for the whole top 50, which matched 50/50 on both — so their
difference is measurement noise, and it is the honest scale for reading the tier rows.

**The attention path returns a DIFFERENT ranking, and that is not a bug to fix.** On three
common-term queries the top 50 overlapped the old path's by 30, 25 and 34 of 50, with an
identical source mix (same twelve sources, same per-source counts) — so the divergence is
*within* each source. It is the IDF: BM25 statistics come from the index being scanned, and
an index over `self` + `direct` has different term frequencies than one over all 49M rows.
That is textbook — the collection you compute IDF over should be the collection you retrieve
from — and it is the same property the low-volume partition has had all along. Scored back
on the global scale the new top 50 averages -12.7 against the old -13.5 with an identical
best hit, and re-scoring the attention pool globally instead did **not** restore the old
ranking (31/25/35 overlap), which is what proves the shift comes from the deeper candidate
pool and the sub-corpus statistics rather than from the score column. There is currently no
labelled benchmark to put an MRR on this (`.search-eval/ground_truth.json` is gone), so it
is stated rather than quantified.

A **scoped** call needs none of this and does not get it: its branch limit is `max_results`,
not the pool depth, so it stops after ~20 matching rows rather than 5,000. Measured the same
day, `sources => ARRAY['gmail'], priorities => ARRAY['self']` was 275ms before the index
existed. The depth of the pool, not the tier filter, is what made the broad path expensive
— and that is also why a *rare* term never showed the problem: for a query only a few
thousand documents match, the global scan exhausts the postings before the tier filter can
make it walk. Benchmark this with common words, or you will measure nothing.

**A scoped search still pays the operator per returned row, and for Google Drive that is
the whole cost.** Measured 2026-08-26, `sources => ARRAY['google_drive']` at depth 50 takes
5.1-8.6s, and the decomposition is 161ms to find the rows, 441ms to window their previews,
and **2.7s to score them** — ~53ms per multi-megabyte Drive document. Moving the score off
the discarded rows cannot help there, because a scoped single-source search discards
nothing: the 50 rows it scores are the 50 it returns. Lowering the depth or scoping by
`since` is the lever an agent has today.

**Fusion weights are conditional on query shape, and they were measured offline.**
The current rule triples the weight of the first two BM25 hits for term bags and
identifiers. The measurements below describe the earlier four-vector experiment.
`scripts/search_fusion_lab.py collect` gathers each hybrid leg's raw evidence once per
labeled query (the same SQL helpers and single instructed vector the app uses) and
`score` re-fuses it under a weight grid in seconds, so a fusion change is measured before
it is written into `search_hybrid_fuse`. Measured 2026-08-26 on 67 scored queries: four
ANN legs return hundreds of candidates each, and at the old 1.5 semantic weight semantic
ranks 1-16 outvoted a correct BM25 #1 on every term bag (keyword alone hit@1 7/20, hybrid
2/20). The experiment set semantic weight to 1.0 and literal to 3.0. For queries that
were not sentence-shaped (the function-word test in SQL), BM25 ranks 1-5 counted
double: MRR 0.339 -> 0.394, hit@1 15 -> 20, hit@10 40 -> 44, found@50 unchanged at 51.
Flat lexical 2.0 / semantic 0.5 scored MRR 0.400 but lost seven found@50 -- a head
bonus, not a flat weight, is what keeps semantic recall. Re-run the lab before touching
`SEARCH_HYBRID_*_WEIGHT`. Confirmed end to end through the deployed `search` tool on
2026-08-27, same 57 queries before and after: hybrid MRR 0.408 -> 0.489, hit@1 18 -> 24,
hit@10 33 -> 37, found@50 44 -> 43 (the one loss a statement timeout), while keyword mode --
the control, untouched by the change -- moved 0.362 -> 0.352. Term bags gained most
("acme 20k blue samples order" 33 -> 1, "example magazine order quote" 17 -> 3); the
regressions are long term bags where BM25's head was wrong ("DDP duties customs prepaid
shipment Example Fulfillment" 21 -> 40).

**A Drive file id finds the file itself.** The `drive_file` search document carries
`file_id` (since 2026-08-26), because an agent holding an id from a URL or an email
searched for it verbatim and got only the emails that mentioned the file -- the id had
lived solely in `event_id`/`source_pk`, which no search reads.

**The fuse walks its candidates in score order and stops at the limit.** It used to fetch every
merged candidate's timeline row and chunk, a heap visit each, and then keep the first ten.
An Incremental Sort now reads whole groups of equal score, so a tie at the cut is still settled
by the newest event, and the chunk text is read for the returned rows only. The function pins
`enable_sort = off` so the planner cannot go back to sorting everything
(`test_search_hybrid_fuse_stops_reading_once_enough_candidates_survive`). A narrow priority
filter walks further, because the semantic leg is not filtered by tier.

**The label file rots with the adapters, and the harness now says so instead of scoring
it.** On 2026-08-26 the voice-memo adapter's event ids changed shape (`apple_voice_memos|`
prefix, from the mart rewrite) and twelve labels went stale in one day; scored as misses
they read as a 0.15 MRR regression. `search_benchmark run` now sets aside a case whose every
ref has left the timeline and lists it under "NOT SCORED"; refs are still stamped as
`adapter:event_id`, so re-resolve them after any adapter id change. The benchmark set is
73 cases as of 2026-08-26, 28 of them the exact queries live agents issued that week
(`origin: live-agent-2026-08-26`), kept off-repo at `~/.config/pdw/search-eval/`.

**Search with the fewest, most distinctive words the answering record would contain — not
the question, and not a long bag of generic terms.** Re-measured 2026-08-27 on the labeled
benchmark (68 cases, hybrid, depth 50): bare identifiers score MRR 0.675 (hit@10 19/20),
term bags 0.417 (23/30), sentence-shaped questions 0.290 (8/18). Rewording the nine
questions that returned nothing useful — "how long our money lasts at the current pace of
expenses" → "runway burn rate months of cash remaining" — recovered five of them, from
nothing in the top 50 to ranks 10, 10, 12, 15 and 48. But the sharper finding is inside the
term-bag stratum: **adding generic words to a distinctive anchor hurts.** "Zorbin Hall" ranks
#1 while "Casey Zorbin Hall cancelled postponed weather" is absent from the top 50; "Quorvel
Tunic" #5 against "refund notice for an example order Quorvel" #41; the
term bags that miss are the ones with no name, number or identifier in them ("meeting recording NASA", "DDP duties customs
prepaid shipment Example Fulfillment" #45). Each generic term dilutes both the BM25 score and the
embedding neighbourhood, and rank fusion then averages the anchor away. So: search an
identifier alone; anchor on a name, a product, an amount or a subject-line phrase; prefer
several short searches over one long one; and on a miss drop words rather than add them.
The `search` tool says this in its description and attaches a `hint` to a sentence-shaped
query and to a long query with no anchor, because the caller is itself a model and can act
on it; that is why query rewriting is guidance here rather than another model in the
search path. Natural-language questions at 0.29 remain a retrieval-side problem — an agent
will always sometimes pass a user's question through — and are not fixed by guidance.

- The app's `search` tool — hybrid retrieval over **three** legs fused by reciprocal rank:
  BM25, pgvector ANN over one query vector, and — for a query of
  at most `SEARCH_HYBRID_EXACT_MAX_WORDS` words — literal substring. The literal leg is
  what makes identifier-shaped questions work ("admin/api-keys", a Drive file id, a
  person's name), where BM25 tokenization and embeddings both fail: adding it took the
  labeled benchmark from MRR 0.292 to 0.403 and answered three queries that previously
  had nothing in the top 50. It stays gated because ungated it scored *worse*. Machine
  tokens (digits or identifier punctuation) search bounded plain-document retrieval chunks
  through `search_chunks_text_trgm_idx`, not multi-megabyte timeline documents; symbolic
  tokens rank an earlier chunk occurrence ahead of a late mention, while opaque ids containing
  digits preserve recency. A conversation window's `event_id` is its last member, not
  necessarily the member containing the literal, so a matching window is resolved to its
  member by re-reading only that window's events (same `source`, `context` and hour, through
  `timeline_events_context_time_idx`) for the newest matching windows. Until 2026-10-01 this
  ran `search_text_exact` over every chat event instead -- a trigram scan of the 45 GB heap
  that took 1.6-11s ("Zorbin Hall" 7.3s, an amount 10.7s) and was, with the chunk part, the
  host's largest block reader (155 GB in three days). A needle found in more than
  `SEARCH_HYBRID_EXACT_MAX_CHUNK_MATCHES` (5,000) chunks is a word every BM25 hit already
  contains, and the leg returns nothing for it (one name matched 113,227 chunks, grouped for
  7.4s). Since 2026-12-14 a ~1 ms `EXPLAIN (FORMAT JSON)` planner row-estimate gate skips
  common-word scans estimated above `SEARCH_HYBRID_EXACT_PLANNER_MAX_ROWS` (20,000, 4× the
  5,000 cap) before touching the trigram index, while keeping rare tokens and narrowly
  scoped (`sources`/`since`) queries on the exact leg. Measured against the live function over the 25 short labeled needles: identical
  refs and MRR, p50 1.29s -> 0.30s, p90 4.4s -> 1.1s. Since
  2026-09-19 ordinary alphabetic names take the chunk path too: keeping them on the
  full-document recheck cost ~1 GB of heap read and ~2s per two-word search (6.4 GB across
  six probes, the host's largest search-cache evictor) for one labeled proper name at rank 1
  instead of 2.
- **The broad BM25 leg scores a bounded prefix of a huge candidate and previews only what it
  returns.** Its floor and fill candidates are ranked with the bm25 operator, which
  re-tokenizes the document it is given: on 2026-09-30 a one-word search ("Sonoma") spent
  1.86s scoring three 5 MB Drive candidates that did not make the top 10, and 170ms more
  windowing their previews. A candidate over `SEARCH_TEXT_SCORE_SCAN_CHARS` (200k, the same
  prefix chunks and previews read) is scored on that prefix -- kept and ranked last if the
  prefix scores zero, never dropped -- and previews are windowed after `LIMIT`. Keyword MRR
  was identical over the 74 labels (0.3016) and one-word searches went 3.8s -> 0.3s with the
  same top 10.
- **Every hybrid search logs where its time went.** `search completed` carries
  `embed_ms`/`lexical_ms`/`exact_ms`/`semantic_ms`/`fuse_ms` and the slowest leg; a search
  over two seconds also logs `slow search` with the host's CPU and I/O pressure, load and
  CPU count, which is how C6's "is the host saturated" question is answered per request, and
  with the ranked leg's disk reading (`lexical_blocks_read`, `lexical_read_wait_ms`).
- Hybrid falls back to keyword with an explicit `fallback_reason` when embeddings or
  pgvector are unavailable. Agent sessions are indexed per turn (`kind = 'agent_turn'`); the
  session roll-up row carries headline fields only.

The semantic layer (`src/personal_data_warehouse/search_index.py`): `derived_search.chunks`
is derived from `timeline.events` by the `search_chunks` asset (cursor =
`timeline.events.seq`, so it converges whenever the timeline does — timeline sync also
resets a source adapter's backfill whenever that adapter's SQL changes, via
`adapter_signature` in `ops.timeline_sync_state`). Chat sources chunk as per-(context,
hour) conversation windows; other sources chunk per event with big documents split.
`derived_search.chunk_embeddings` holds one 512-dim halfvec per distinct chunk text per
model (content-sha keyed: the embedding cache, so repeated text is paid for once), filled by
the `search_chunk_embeddings` asset through any OpenAI-compatible `/v1/embeddings` endpoint
(`SEARCH_EMBEDDINGS_BASE_URL` / `_API_KEY` / `_MODEL` / `_DIMENSIONS` on the Dagster AND app
deployments). Unconfigured or pre-pgvector hosts skip loudly, never red.

**The semantic leg reads `derived_search.chunk_vectors`, not the cache.** One row per
(chunk, model) carrying the vector *and* its filter columns (`adapter`, `occurred_at`,
`event_id`), LIST-partitioned by adapter: `chunk_vectors_gmail`, `_slack`, `_slack_file`
(92% of chunks between them) and `_other` (the default partition). Row triggers on
`chunks` and `chunk_embeddings` keep it exact, serialized by one transaction-scoped
advisory lock so a chunk and the first vector for its text cannot miss each other; a weekly
full reconcile in the embeddings runner is the independent proof (213 s over 9.4M chunks,
too heavy for the daily orphan pass). The chunk builder only deletes chunks a rebuild no
longer produces, so an unchanged chunk keeps its vector row: each rewritten row is an HNSW
insert.

`timeline.search_hybrid_semantic` routes **per partition**:

- a partition wholly in scope walks its HNSW graph unfiltered;
- a partial slice of at most 1M rows (sized from the planner's estimate, ~2 ms) joins one
  combined exact scan: a flattened `UNION ALL` that plans as a Parallel Append on 8 workers
  over the time-ordered heap, sorted on `(distance) + 0` so it cannot become an ANN scan;
- a larger partial slice walks its graph with the filter on the same row.

Why, measured 2026-10-14: the old layout kept vectors per sha and joined `chunks` for the
filter, so a scoped search walked the global graph probing the join for survivors —
`slack since 2026-06-01` took 10-20 s cold, and narrow scopes also came back short
(`slack_file` since June returned 14 refs from a 400-row pool). Exact scans of a
time-clustered slice are cheap even cold (805k rows: 461 ms cold, 401 ms warm), while a
filtered graph walk at 4% of a partition took 581 ms p50 / 7.8 s max and missed a quarter of
the true top-400. Counting a slice instead of estimating it cost up to 1.4 s. A scoped
graph walk keeps `ef_search` 1,000 (at 400, two of twelve slack_file queries settled in the
wrong neighbourhood entirely); a walk of whole partitions only (an unscoped search, or a
sources scope with no `since`) walks at the pool size (`SEARCH_HYBRID_MIN_CANDIDATES`, 250
since 2026-12-11, which matched 400's top-20 with ~38% fewer HNSW reads). Cheaper
settings lost labeled answers: at 150 per graph two voice-memo cases that exact search ranks
first fell out of the leg. Before and
after numbers are in the "Scoped semantic search" table below.

**The production embedding server runs on `mew` (the GPU box, `ssh mew`) and is managed
by Coolify** as the `personal-data-warehouse-embeddings` application. Coolify targets the
physical `mew` server directly; the GPU is deliberately not passed through to the
`mew-coolify` VM. Its Git-backed deployment definition is
`embeddings/docker-compose.yaml`, the HF cache persists at
`/opt/pdw-embeddings/hf-cache`, and it serves `Qwen/Qwen3-Embedding-4B` on the RTX 3080 Ti,
bound to the tailnet at `http://100.104.110.27:8485/v1`. 4B was chosen
over 0.6B off the 2026 MTEB standings (multilingual 69.45 vs 64.33; the 8B leader does
not fit 12 GB) — the family tops open self-hosted models and the GPU is otherwise idle.
Queries (the app's Go client only, never the Python document indexer) are wrapped in the
instruction prefix from `SEARCH_EMBEDDINGS_QUERY_PREFIX`, per Qwen3-Embedding's
instruction-asymmetric training. The app requests **one instructed vector**, even for a
sentence. The single vector beat the earlier mix of raw and instructed forms on the
expanded benchmark (see `EmbeddingsClient.Embed`). BM25 and literal retrieval overlap
with embedding once the helper probe confirms hybrid is installed. The ANN leg starts
when the vector arrives. `timeline.search_hybrid_fuse` combines the legs' evidence, and
`timeline.search_hybrid` is the direct-SQL wrapper over the same helpers.

The wording of the instruction affects retrieval quality,
so re-measure with `search_benchmark` before changing it. Write the instruction's newline as
the two characters `\n`, which the app decodes: Coolify truncates an environment value at a
real newline, and production silently ran with the instruction's second half missing. `SEARCH_EMBEDDINGS_QUERY_RAW_WEIGHT`
is removed; the app logs a warning if it is still set. None of this changes document
embeddings. Find and inspect the live Coolify-managed container with
`ssh mew 'docker ps --filter label=coolify.resourceName=personal-data-warehouse-embeddings'`;
deploy changes through Coolify rather than running a replacement container by hand.

**The embedding server answers in arrival order.** For a late query embedding, read
`queue_time` beside `inference_time` in the server log. The indexer sends one request at
a time with at most 32 texts (`EMBED_BATCH_SIZE`) and 6,000 characters in total
(`EMBED_REQUEST_MAX_CHARS`). A single oversized text goes alone to keep its vector intact.

If the first request is still pending after `embeddingsHedgeDelay` (250 ms), the app
sends the same input again, uses the first valid vector and cancels the other request.
This helps with a lost request or a dead connection. Both requests still queue behind
earlier work. An early transport error, HTTP 429 or 5xx uses the same retry after a
500 ms pause. The app sends at most two requests per search.

The compose definition pins `--auto-truncate` because the model's 32k context exceeds
TEI's batch limit. Its `--max-client-batch-size 256` sets the server's ceiling. The
default of 32 rejected the indexer's former 128-text batches with HTTP 413.
Wider-than-512 vectors are MRL-truncated + renormalized client-side on both the Python
and Go sides, so the server honoring the `dimensions` parameter is optional. pgvector
ships in the warehouse postgres image; a host that predates it degrades (no embedding
column, no HNSW, no `search_hybrid`) until the DB container is rolled onto the current
image.
