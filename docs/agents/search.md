# Search: hybrid retrieval, landing latency and the performance contract

Moved out of AGENTS.md on 2026-10-01 so the file every session loads holds only the
contracts and the rules every change needs. Start at [AGENTS.md](../../AGENTS.md).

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
[Timeline priority tiers](../../AGENTS.md#timeline-priority-tiers) — `priorities => ARRAY['self','direct']`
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
  `postgres.py` re-exports the names other modules import from it, and those are copies: setting
  one there changes neither the SQL nor the signature.

To run the tests of this area:

```bash
uv run pytest tests/test_search_functions.py tests/test_search_text_dated.py \
  tests/test_postgres_warehouse.py tests/test_search_index.py tests/test_timeline.py
```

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
[What a classification change costs](#what-a-classification-change-costs) first.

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
for five MINUTES. The only window allowed under the hint is the bare `row_number() OVER ()`
that captures the ordinal, which needs no sort.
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
Tunic" #5 against "store credit issued for a returned shirt Quorvel" #41; the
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
  contains, and the leg returns nothing for it ("Robinhood": 113,227 chunks, grouped for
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

## Performance contract

PDW is supposed to answer fast, and **before anyone optimizes further, confirm we are
actually using the host.** C6 is graded by the real-traffic latency view, the weekly
benchmark, and the contract audit. Both p50 and p90 have a 2-second target.

**The budget hierarchy, innermost first.** Each layer's budget must sit *below* the next one
out, so the innermost timer fires first and the failure carries a useful message:

| budget | value | where |
| --- | --- | --- |
| Postgres statement timeout, per user query | 60s | `config.QueryTimeout` (`PDW_QUERY_TIMEOUT`), applied as `SET LOCAL statement_timeout` |
| Python read-only runner | 30s | `postgres.py`, `-c statement_timeout=30000` on the read-only connection |
| `pdw sql` client wait | 75s | `defaultSQLTimeout` — deliberately *above* the server budget |
| Public edge cutoff | ~100s | Cloudflare in front of the app; not configurable from here |

The ordering is the whole point. The CLI waits longer than the server so a slow query comes
back as the server's SQL timeout error — which carries a rewrite hint — instead of a
client-side abort that leaves the statement burning server-side and invites a blind retry.
The incident that produced this table was the opposite arrangement: a 10s client wait, a
~100s edge cutoff and a 300s server budget, so every slow query was abandoned by its caller
while the database kept working on it. If you change one of these numbers, change it knowing
which of the others it must stay under.

**Saturate the host before optimizing.** Measured 2026-08-23: a warm identifier search burned
3.9s on **one** core while the 28-vCPU box sat 90-96% idle and `parallel_workers_launched`
came back **0**. An unparallelized plan on an idle 28-vCPU host is not a query that needs a
cleverer algorithm; it is a query that has not been allowed to use the machine. Check
`EXPLAIN (ANALYZE, BUFFERS)` for `Workers Launched`, and check the box's actual utilization,
*before* reaching for a new index, a narrower scan, or a rewrite. The measured wins in the
search layer came from exactly this discipline in reverse — the pooled two-partition BM25
scan replaced eighteen serial per-source branches whose wall clock was the SUM of every
branch (6.9s warm, 21.7s cold) with two index-ordered scans.

**The first measured verdict says the opposite of the 2026-08-23 one, and that is the point
of measuring it.** `marts_ops.search_benchmark` carries the host's own pressure beside the
latency (C6), and the first run to write it — 2026-08-28 15:45 — read **`io_bound`**: I/O
pressure `full avg10` 11.4%, CPU pressure `some avg10` **0.04%**, load **3.12 on 28 cores**,
with hybrid p50 2.59s. So the machine is not short of CPU and the query is not short of
workers; it is waiting on pages, exactly as the working-set section below describes. Read
`saturation` before deciding what kind of problem a slow search is: `cpu_bound` and `idle`
call for a better plan or more parallelism, `io_bound` calls for keeping the index resident.

**Every real search is recorded, not only the probes.** Since 2026-10-26 the app writes one
row per search it answers to `ops.search_request_timings`: `occurred_at`, `surface` (`mcp`
or `api`, the latter being the pdw CLI, web and phone app), `client` (the authenticated client
label such as `pdw`, `web` or `search-benchmark`, never a token), the resolved `mode`, `status`
(`error` for a search that failed, so a timeout counts as the slow search it was),
`has_priorities` / `has_sources`, `result_rows`, `duration_ms`, the hybrid leg timings
(`embed_ms`, `lexical_ms`, `exact_ms`, `semantic_ms`, `fuse_ms`, `slowest_leg`; a keyword
search is its one `lexical` leg and an exact search its one `exact` leg, since 2026-11-23,
and the legs it did not run are -1) and the host's `io_pressure_full_avg10`, `cpu_pressure_some_avg10`,
`load_1m` and `cpu_count` sampled for **every** search, so a fast one is the baseline a slow one
is compared against (-1 when unreadable: 0 would read as an idle host). It never stores the
query text, the priority or source values, or the error text: a query can be private, and the
timing is what C6 needs. The write is off the request path (`app/internal/server/search_timings.go`):
the search queues the timing without blocking, a full queue drops it, and one goroutine inserts
with a 5 s timeout, so a broken writer can never slow or fail a search. The writer's single
heartbeat row, `ops.search_request_timing_state`, is refreshed every ten minutes whatever the
traffic and is the `search_requests` pipeline's run heartbeat on `/pipelines`: `failing` when
an insert or its DDL failed, `attention` when timings were dropped, late when it stopped. Rows
older than 30 days are pruned by the ten-minute `pipeline_health` asset. Probe searches are
labelled (`search-benchmark` for the benchmark, `contract-audit` for `scripts/contract_audit.py`)
so a real-traffic grade can leave them out. The app's log lines keep to the same rule: `search
completed` / `slow search` carry the timings and the query's length (`query_chars`), and why
a search fell back as one of a few fixed words (`fallback_reason`, with `fallback_error_class` when an
error caused it; the caller's own `fallback_reason` holds the full text), a SQL line
carries the statement's length and a fingerprint (`sql_sha256`, the first 12 hex digits of its
SHA-256), a failure carries an `error_class` (`internal/logsafe`), and a tool call's line says which
tool, who called, `duration`, `size_bytes` and `is_error`. A tool's output is logged only if the
tool sets `LogOutputField`; none does.
Since 2026-10-27 each row also carries `degraded_legs`: the legs the fused answer went
without (`exact` when the literal leg was cut, or any leg that hit the statement timeout),
empty when all three answered; the log lines carry the same field.

For hybrid searches, `slowest_leg` names the longest of `embed`, `lexical`, `exact` and
`semantic`. Only this comparison caps the literal leg at `exactLegDeadline`. Its grace
period starts when the other legs answer, so a cut can make it appear to be the slowest.
Older rows never say `embed` and can say `exact` in that case. The stored durations still
include the full elapsed time.

`lexical_blocks_read` counts 8 kB blocks read from outside `shared_buffers` by the ranked
leg. `lexical_read_wait_ms` sums read time across its parallel processes, so it can exceed
`lexical_ms`. The wait is in whole milliseconds, rounded down, so 0 beside blocks is a
measured wait under 1 ms. That fits pages the operating system had cached, or a few fast
reads, and proves neither. Blocks with no recorded wait give -1 for the wait, as when
`track_io_timing` is off.

The app reads the ranked statement's counters in `pg_stat_statements` when a hybrid
search reaches two seconds with the leg still running. The statement updates its row
when it ends. A second read then runs asynchronously (`app/internal/query/search_ranked_reads.go`).
Both reads look only at the executing role's row in this database. The app records the
difference only if the first read returned before the leg ended, both reads saw the same
`queryid` and `stats_since`, the call count rose by exactly one, and neither blocks nor
wait went down. Anything else is ambiguous and stored as -1, as are a failed read, a
missing extension and a statement text that has more than one row (possible after
`timeline.search_text` is dropped and recreated, until the old row is evicted or the
counters are reset).
Fast searches and keyword and exact modes issue no counter queries. **Script searches
(`pdw run`, the `run` tool) also skip the counters** because the script runner wraps the
leg in a different statement. Their leg times are recorded as usual.

A search over two seconds samples host pressure once, when it ends, before any wait for
the counters. The `slow search` line and the timing row both carry that sample, however
late they are written. The writer samples for a faster search, off its path. The query
role cannot read the timing table. Use the log line or read the table as superuser.

**Real traffic and probes both count.** `marts_ops.search_request_latency` always returns
one row per `rolling_24h` and `rolling_7d` window, excluding clients `search-benchmark`
and `contract-audit`. Requests and latency percentiles include errors and timeouts.
`requests`, `errors`, `p50_ms`, `p90_ms` and `share_over_2s` describe all real traffic.
`slowest_leg_mix` and `saturation_mix` are JSON objects of counts **among requests over
2 seconds**; divide by `slow_requests` for shares. A missing leg is `unmeasured`.
Saturation uses each search's own pressure: `unmeasured` if any required gauge is -1,
then `io_bound` at I/O full avg10 >=10%, then `cpu_bound` at CPU some avg10 >=50% or
load >= CPU count, and `idle` otherwise. The I/O condition takes precedence over CPU.

Fewer than 20 requests reads `no_data`; otherwise `status` is `attention` when p50 >2000 ms,
p90 >`LATENCY_P90_TARGET_MS` (2000 ms, chosen 2026-10-26), or at least five slow searches
used an idle host and those searches are >=10% of all slow searches (`idle_slow_share`).
It is also `attention` when at least 20 of the window's requests were hybrid and at least 15%
of those went without the literal leg: `hybrid_requests`, `exact_cut_requests` (hybrid
requests whose `degraded_legs` names `exact`, alone or beside another leg) and
`exact_cut_share`, NULL with no hybrid requests. A cut keeps a search fast by dropping
literal matches, so latency alone could not show it: the share went from about 5% to 30-40%
on 2026-12-11 with nothing reading it. `/pipelines` and the C6 audit evidence show it; they
read the columns through `to_jsonb` because the app deploys before the view gains them.
With no requests the percentiles and shares are NULL; with no slow requests the mixes are
empty and `idle_slow_share` is NULL. The writer's health remains the separate
`search_requests` pipeline heartbeat, so a quiet window is distinguishable from a broken
recorder. Both windows appear beside the benchmark on `/pipelines`.

The weekly `marts_ops.search_benchmark` now grades p90 as well as p50 and MRR; a p90 over
target on a quiet host also reads `saturation = 'idle'`. `scripts/contract_audit.py` C6 takes
the worse of its probe verdict and both real-traffic windows: real p50 >=2000 ms is RED,
p90 over target or the idle-slow condition is YELLOW, and unavailable/unknown/insufficient
traffic is YELLOW. Its real-traffic evidence reports the per-search pressure mixes;
historical benchmark pressure cannot establish saturation during a different request.
Even `--skip-latency` reads the traffic grade, while marking the skipped probes YELLOW.

**A documented performance number that silently regressed is itself a bug, so re-measure
before you quote one — and prefer the living number.** Since 2026-08-27 the weekly
`search_benchmark` asset writes p50/p90 hybrid latency and labeled MRR into
`marts_ops.search_benchmark` (on `/pipelines`), and `scripts/contract_audit.py` times three
novel searches on demand; the tables below are the history of how each fix was measured,
not a promise the current deployment keeps. Measured 2026-08-26 through the CLI on the
audit day, before the host-saturation fixes in this section landed, hybrid search ran
4.7-13.9s (median ~9.5s) with a 28-core VM at load 19.7 and 29% iowait — the point of the
benchmark row is that the next such regression is a red row, not a doc line. This section claimed the pooled scan returned the global top 200 in
36ms until 2026-08-26, when it was actually 2.9s — the pool had grown a per-row bm25 score
in its SELECT list, which re-tokenizes every pooled document. Re-measured 2026-08-26 on the
production corpus, novel queries every time (a repeated query is ~3x faster and will tell
you what you want to hear), and through the two-statement shape the function really uses:

| path | before | after |
| --- | --- | --- |
| broad `search_text`, warm | 0.58-0.93s | 0.08-0.17s |
| broad `search_text`, cold | 1.1-2.2s | 0.3-1.2s |
| `priorities => ARRAY['self']`, warm | 9.3-12.1s | 0.45-0.58s |
| `priorities => ARRAY['self']`, cold | 13.6-37.3s | 1.5-7.6s (p50 2.4s) |
| scoped `sources => ARRAY['google_drive']` | 5.1-8.6s | unchanged — see the search section |
| `search_text_exact`, novel needle | 1.3-3.7s | unchanged |
| `search_text_exact` on a pooled connection, no-match needle (2026-10-26) | 51.6s to 60s timeout | 0.5-2.2s |
| `search_text_exact` on a pooled connection, `Zorbin Hall` (2026-10-26) | 22.8-25.7s | 4.8s |
| `search_hybrid_exact` literal leg, generic plan (2026-10-26) | 0.74-2.1s | 0.24-0.49s |

**Exact-mode measurements before bf2d0ad (2026-10-26) describe the old exact function.**
The historical numbers above are not measurements of the current exact path.

**The real-traffic tail, 2026-10-27: two causes, neither one the host being short of CPU.**
The first day of `ops.search_request_timings` (532 real searches) read p50 2,148 ms and p90
8,888 ms; with a priority filter p90 was 15,693 ms, while the serial probes read 1.7 s. Of
the 49 real searches over 10 s, the literal leg was the slowest leg in 21 and the lexical
leg in most of the rest.

- *The literal leg rechecked one trigram bitmap three times.* `search_hybrid_exact` ran a
  count gate, the document refs and the conversation-window refs as three statements, each
  ILIKE-rechecking the same chunks. "zach@hackclub.com Zach Latta" has 437,728 trigram
  candidate chunks and 49 matches; each pass took 7.5-8.5 s on one core, all of it in shared
  buffers, 22-29 s a search, warm and on an idle host. The probe now collects the matching
  chunks' ctids once (same 5,000-match cap) and the two ranking statements read only those
  rows by ctid. It runs under the scoped planner hints `search_text_exact` uses, because the
  trigram estimate (871 rows) kept it serial: 2.9 s on 4 workers against 8.5 s serial.
- *The app cuts the literal leg once the others have answered.* `runHybridSearch` lets it run
  until the later of `exactLegGrace` (350 ms since 2026-12-11, 750 ms before) after the
  lexical and semantic legs both return and `exactLegDeadline` (1,500 ms since 2026-12-21)
  after the search started, then cancels its
  statement and fuses the two answering legs; the response's `fallback_reason` says the
  literal leg was left out and to search again in exact mode, and the timing row records
  `degraded_legs = 'exact'`. A rare identifier, the case the leg exists for, answers in
  milliseconds and is never cut. The grace alone, measured from when the others answer,
  cut 30-40% of real hybrid searches a day after 2026-12-11 (about 5% before): 1,160 of
  3,575 in the week to 2026-12-21, with the others answering at p50 428 ms. Short phrases
  with a few hundred matching chunks, whose scan needs ~1.2 s, were cut every time while
  most of the two seconds were unspent. The deadline was chosen from that table: over
  2026-11-25..12-10, under the 750 ms grace, 88% of the literal legs that answered did so
  within 1,500 ms (81% within 1,200 ms), and the fuse after the legs is p90 162 ms, so a
  leg cut at the deadline still answers inside 2 s. Replaying the week with every cut leg
  running to the deadline leaves p90 at 2,445-2,448 ms and moves the real-traffic p50 from
  861 ms to at most 1,259 ms (1,071 ms at a 1,000 ms deadline): that is the price of the
  literal matches, and it is an upper bound, since a leg that answers sooner stops sooner.
  **The cut lives in the app only:** an agent calling
  `timeline.search_hybrid()` or `timeline.search_hybrid_exact()` in SQL gets the single
  recheck but no time limit, so a common needle there can still take several seconds.
- *Voice-memo enrichment evicted the search indexes.* Its Slack identity-hint lookup
  ILIKE-scanned `base_slack.messages` across a 104-day window: 32 calls read 144 GB in 19 hours,
  20-48 s each, 20.5% of every block the database read (searches themselves were 28.8%).
  The job ran during 365 of the 547 real searches; p90 was 9,970 ms with it running and 5,776 ms
  without, and every cluster of 30-60 s lexical-leg timeouts sat inside one of its runs.
  The lookup now goes through `timeline.search_text(..., ARRAY['slack'], since)` and applies
  the event-and-person rule to the candidates (`docs/agents/voice.md`).

What stays: the search set (20.9 GB of chunk text, BM25, HNSW and vectors) was 5.7%
resident in shared buffers and barely more in the page cache 9 hours after a full warm, and
the semantic leg's time was all read wait. The median is a residency question; read
`cache_residency` beside the latency before deciding what a slow median needs.

**2026-11-11: the legs ran on one core each, and JIT taxed every scoped search.** Real
traffic read 24h p50 5.4 s / p90 16.2 s, and 45% of slow requests were on a host the
guest saw as idle. Three plan faults, fixed in the functions themselves, and a cache gap:

- *The semantic leg walked its four HNSW graphs one after another.* Unscoped,
  `EXPLAIN (ANALYZE, BUFFERS)` read 12,456 pages in 6.47 s, 6.08 s of it read wait, as a
  Merge Append whose walks took 1.45 + 2.98 + 1.81 + 0.23 s in one backend. Postgres never
  plans a LIMIT subquery on a worker (`set_rel_consider_parallel`), so each walk is now
  `internal.search_hybrid_semantic_walk(part, ...)`, a PARALLEL SAFE function, and two or more
  walks are the non-partial children of one Gather → Parallel Append: the leg costs its
  slowest walk. The same four walks from four sessions against one session: median 4.6 s
  against 9.9 s over five fresh vectors, on a disk saturated by a neighbour (see below).
  The rows are the inline walks' rows, so ranking and MRR do not move.
- *JIT compiled the priority-scoped lexical pool on every call.* That plan is costed at
  5.5M, past `jit_above_cost`, so it paid ~600 ms of inlining and optimization (22
  functions) for a scan that runs in ~200 ms warm: 811-868 ms with JIT against 185-215 ms
  without. Every `timeline.search*` plpgsql function now carries `SET jit = off`
  (`test_every_search_function_runs_with_jit_off`). That is the warm case only. Cold, the
  same leg is read wait: `search_text('contract renewal', 20, priorities =>
  ARRAY['self','direct','cc'])` with JIT off took 14.8 s, 14.1 s of it waiting on 5,784
  reads. The 5,000-row `bm25_attention_idx` partition fetched its heap rows one at a time
  in 13.1 s (2.28 s to its first row), and the 800-row low-volume partition then took
  another 1.65 s. Ten fresh scoped queries ran 2.6-5.0 s cold for both partitions.
- *The lexical pool ran its partitions one after another.* Each partition is now
  `internal.search_text_pool_partition(query, part, ...)`, a PARALLEL SAFE function, and
  `internal.search_text_pool` returns their Parallel Append through `RETURN QUERY
  EXECUTE`, so the low-volume partition no longer adds to the cold pool
  (`test_search_text_runs_its_pool_partitions_on_parallel_workers`). plpgsql never runs a
  parallel plan for `SELECT ... INTO`, which is why the pool is a function of its own.
  This is the smaller half: the 5,000-row partition stays one serial chain of heap reads,
  and running the two partitions from two sessions gave 3.4-4.2 s against 2.6-5.0 s
  serial. Three things kept that chain serial (the first until
  [BM25 heap read-ahead](#bm25-heap-read-ahead)), and each was checked:
  - pg_textsearch 1.5.1's `bm25` access method has no bitmap scan and no returnable
    column (`pg_index_has_property(..., 'bitmap_scan')` and `'returnable'` are false), so
    every pooled row is a heap visit. PostgreSQL 18 prefetches heap pages for bitmap heap
    scans and sequential scans, not for plain index scans, so `effective_io_concurrency`
    and `io_workers` do not reach these reads.
  - One index-ordered scan cannot be split across workers. A filter on a hash or a ctid
    is applied after the heap visit, so each worker would fetch as many rows as the whole
    scan. Splitting by adapter would need comparable scores, which the pool deliberately
    does not compute.
  - The pool's depth is a measured ranking trade (2000/300 scored MRR 0.278 against
    0.292 at 5000/800; see `SEARCH_TEXT_BROAD_POOL`), so it is not shrunk to save reads.

  So the cold lexical leg costs about one random read per pooled row, and those reads
  are the timeline heap, not the index: of the 1,529 reads a cold
  `search_text('boiler inspection', 20, self/direct/cc)` made, 1,309 (86%) were
  `timeline.events` heap pages and 171 the attention BM25 index. Keeping the BM25 indexes
  resident therefore barely moves it.
- *Since 2026-12-01 the scoped pools' high-volume partition is split by the index, not
  by a filter.* The second point above is why the split has to live in the index: the
  attention and agent-work high-volume partitions are each three partial BM25 indexes,
  `..._attention_shard{0,1,2}_idx` / `..._agent_work_shard{0,1,2}_idx`, whose predicate
  adds `mod(hashtext(event_id) & 2147483647, 3) = k` (`search_text_pool_shard_sql`), and
  each shard scan takes `SEARCH_TEXT_POOL_SHARD_DEPTH` (1,667) rows. The heap visits then
  run as three chains on three processes, and the low-volume partition on the fourth:
  PostgreSQL gives a Parallel Append of non-partial children fls(children) workers plus
  the leader, so three shards is the most that still gets a process each
  (`test_the_scoped_pool_shards_fit_one_parallel_append`). Measured on production
  2026-12-02 UTC (the evening of 2026-12-01 Eastern): real searches over 2 s on an idle host had a scoped lexical leg of p50
  5.3 s, one cold attention pool made 4,448 reads (719 ms of read wait at that hour), and
  4,000 random `timeline.events` heap reads took 1.32 s as one chain against 0.39 s as
  four concurrent chains of 1,000. A hash split keeps every shard a uniform sample, so
  each shard's term statistics match the unsharded corpus closely and a candidate is
  still scored through the index it was scanned through. The merge treats every shard
  as its own part: each part's first `SEARCH_TEXT_SOURCE_FLOOR` rows of a source are floor
  candidates, and the source's floor is its best of them by score (`in_floor`), which is
  exact because a source's best rows are among the union of every shard's first rows.
  `test_a_sharded_scope_ranks_and_floors_like_one_unsharded_corpus` holds the order and
  the floor to the unsharded general pool's. Since 2026-12-11 the broad (unscoped) pool
  and the source-scoped `search_text` branches are sharded the same way: three
  `timeline_events_search_text_bm25_shard{0,1,2}_idx` over every row, used once all three
  are valid (unscoped lexical 1.6-2.5 s serial against 0.39-1.1 s sharded, measured that
  day); until then, and whenever one is invalid, the unsharded global index serves. A
  source-scoped call whose priorities fit the attention or agent-work tiers scans those
  shards instead of the global ones (gmail scoped to self/direct/cc read 202k buffers in
  3.5 s on the global index, 2026-12-10). The unsharded global index (about 9 GB) is
  still built and warmed as that fallback; retiring it is an open decision.
  **The unsharded indexes are retired after the function refresh, not by the index
  pass.** The pre-shard `search_text()` names the unsharded attention index as a literal
  the planner folds on every call, and the generic obsolete-index drop runs inside
  `_ensure_indexes`, before `CREATE OR REPLACE`: dropping it there fails every search
  until the new function lands. `POSTGRES_INDEXES_RETIRED_BY_SEARCH_FUNCTIONS` are
  dropped by `_drop_indexes_retired_by_search_functions`, under the search-schema lock,
  only once no function body in the warehouse names them and every shard is valid
  (`test_a_retired_search_index_outlives_every_function_that_names_it`).
- *The cache warm now reads the attention-tier heap.* `warm_attention_heap()` runs last in
  `prewarm_search_indexes_if_needed`, so on every deploy, restart, REINDEX and six-hourly
  cold-cache re-warm, after the indexes. It visits every `self`/`direct`/`cc` row through
  a bitmap heap scan over `timeline_events_priority_time_idx`, which PostgreSQL 18
  prefetches and parallelizes, unlike the pool's index walk, under a 180 s statement
  budget (`ATTENTION_HEAP_WARM_SETTINGS`); a timeout is a partial warm, not a failure.
  Those rows sit on ~14% of the heap's pages, ~5.6 GB. Measured on production
  2026-11-11 with the same read-only SELECT: a Parallel Bitmap Heap Scan on 4 workers
  read 2.69M rows in 61 s, and the heap's shared-buffer residency went from 5.0% to 18.1%.
  Six fresh scoped searches took 2.6-3.8 s before it (median 3.1 s) and six others
  0.38-0.72 s after (median 0.43 s). `marts_ops.search_health` carries the heap's
  residency as `timeline_heap_residency` beside `cache_residency`; the attention rows are
  ~14% of the heap, so ~15-20% there means they are warm. An unscoped search pools from
  the whole heap, which does not fit in memory; it still pays the disk read latency
  below.
- *Under search load the heap warm lasts minutes, so it is not repeated on a clock.* The
  bitmap scan fills both cache layers (16.5% of the heap in shared buffers and 16.4% in
  the page cache right after a warm at 02:46Z on 2026-11-12). By 02:55:51Z it read 3.4%,
  and 2.5% at 02:57:31Z: an agent's ~30 scoped searches between 02:47 and 02:50 pulled
  the index `cache_residency` from 0.117 to 0.494, and HNSW pages, touched again and
  again, displaced heap pages the warm had touched once. Two hours after the first warm
  the heap read 3.2% in shared buffers and 0.7% (0.3 of 41.3 GB) in the page cache, with
  fresh scoped searches back at 1.3-8.0 s. An hourly heap re-warm was built and removed
  the same day: it would have bought about ten warm minutes an hour for up to ~134 GB a
  day of reads. The heap warm therefore runs only inside the full warm (deploy, database
  restart, REINDEX, and the six-hourly cold-index guard), and `timeline_heap_residency`
  stays as the gauge. A smaller warm set does not help either: on six scoped queries only
  3-41% of the 5,000 pooled rows were from the last 12 months (attention rows overall:
  ~31%). The cause is memory: `shared_buffers` (20 GB) is smaller than the index set
  plus this heap (~21.9 + 5.6 GB), and the guest has 52 GiB. Until that changes, a
  scoped search is fast after a warm and while the cache holds, and pays one disk read
  per pooled row after that. The warm's statement budget is 180 s, inside the five-minute
  `search_chunks` tick after a chunk build of up to 240 s, and `search_chunks_job`
  carries a 30-minute `dagster/max_runtime`.
  **Since 2026-11-23 both gauges read `attention` below a floor**, not only at zero
  (`SEARCH_CACHE_RESIDENCY_FLOOR` 0.20, `TIMELINE_HEAP_RESIDENCY_FLOOR` 0.10 in
  `pipeline_health_views.py`): on 2026-11-23 40% of real searches took over 2 s while `cache_residency`
  read `ok` at 9.9% and the heap at 1.9%. The index floor is the low end of the
  2026-11-05..07 readings (0.21-0.51, real p90 3.4 s), and the cold-cache re-warm uses it.

What it did not fix is the read wait itself. Cold reads ran 0.5-0.7 ms each because the
guest's disk is a qcow2 on mew's `md0` RAID1 (a Samsung 970 EVO Plus and a Viper VPN100),
which it shares with `mew-dev`: in a 10 s sample `md0` was 98.5% busy, mew-dev read
262 MB/s and wrote 53 MB/s against production's 27 MB/s, and the Viper's reads waited
1.9 ms. A guest-side `idle` reading does not mean the disk was idle. Check the hypervisor
(`iostat -x` and `virsh domblkstat` on mew) before reading a slow idle-host search as a
plan problem.

**The query tool warns before the timeout, not after.** A statement that pattern-matches
(`ILIKE`, `LIKE`, `~`, `regexp_*`, `position()`) over a raw `base_*` table with no `timeline.`
reference gets a `hint` attached to its result before it runs — that shape was every
statement timeout in 14 days of agent sessions (324 such calls), and the timeout hint
arrived ten seconds too late. The statement still executes; `pdw sql` prints the hint on
stderr so scripted `--output` consumers keep clean rows on stdout.

**Exact search ran into the cached-plan trap anyway, through a different cause (2026-10-26).**
Its ILIKE patterns were plpgsql variables, and plpgsql switches a static statement to a
cached generic plan after its fifth call on a connection when that plan does not look more
expensive. On the app's pooled connections it did not: the generic plan walked
`timeline_events_time_idx` backwards and filtered every row, so `pdw search --mode exact`
timed out at 60s on order numbers and took 51.6s on a word with no match. The hybrid leg's
chunk-count probe became a Seq Scan over the whole chunk heap. A fresh psql session never
showed it; `SET plan_cache_mode = force_generic_plan` reproduces it. Both now run
`EXECUTE format(...)` with the needles and patterns inlined as `%L` literals, and the
filters (`sources`, `since`, `priorities`, the limit) passed with `USING` (see
`exact_one_shot` in `search_functions.py`). The rows in the table above were timed on production with
generic plans forced. The custom plan still walked the time index for needles of digits and
punctuation: the planner estimated 8,798 matches for an Amazon order number that has 11, so
it walked `timeline_events_time_idx` newest-first and filtered every row. Agents hit this
for order numbers, amounts and addresses, the needles the guide sends to exact search.

**Since 2026-10-26 exact search chooses its scan in three stages, not by the planner's
estimate** (`SEARCH_TEXT_EXACT_RECENT_ROWS`, `SEARCH_TEXT_EXACT_PROBE_CAP`), and matches a
single regex-escaped `~*` pattern (`needle_regex`) across all three stages while keeping the
plain unescaped needles (`%1$L`–`%3$L`) in the final query for `position()` preview
windowing:

1. Read the newest 5,000 rows in scope and filter them. A needle that fills the limit there
   is answered: every other match is older. The slice is bounded *before* the other filters, in
   the index of its scope: `timeline_events_source_time_idx (source, occurred_at DESC, seq DESC)`
   when `sources` is set (resolving `scope_timeline_sources` via a 3.7ms recursive skip-scan on
   that index plus `TIMELINE_ADAPTERS`), `timeline_events_priority_time_idx` when only
   `priorities` is, and `timeline_events_time_idx` otherwise. So a narrow scope (`sources =>
   ['transcript']` with 1,180 rows in 64.1M, or `priorities => ['self']`) never walks 64M
   timeline rows looking for 5,000 matching rows. Since 2026-12-23 the index gives only the
   slice's time range, and a [bitmap heap scan](#exact-search-reads-its-indexes-and-rows-in-parallel)
   reads the rows.
2. Otherwise probe the trigram index, unordered (since 2026-12-23
   [in shards](#exact-search-reads-its-indexes-and-rows-in-parallel)), for up to 2,001
   matches (`WHERE t.search_text ~* %1$L`). Seq and plain index scans are off,
   `cpu_operator_cost` is raised so the planner pays for the recheck and runs the probe on
   parallel workers (a LIMIT plan stays serial otherwise: 8.9s against 2.3s), and the adapter
   filter is written `($6 IS NULL OR (t.adapter || '') = ANY ($6))` so a mid-size adapter
   (`apple_message`, 185k rows) does not divert into a serial `BitmapAnd` on
   `timeline_events_pkey`. Combining the distinct number-format variants into one
   regex-escaped `~*` clause (`53845|53,845`) instead of 3× `ILIKE` avoids running 2–3
   `Bitmap Index Scan`s and detoasting every multi-megabyte false-positive row 2–3 times
   (785 MB–1.25 GB of TOAST blocks per variant on 5-digit numbers), and on a 189-character
   phrase lets `pg_trgm` pick the rarest trigrams (`28,142` index buffers, 313ms index scan,
   **1.21s** total) instead of intersecting all ~160 `ILIKE` trigrams (`392,231` index
   buffers, 10.05s index scan, >25s for 3× `ILIKE`). If there are no more matches than the
   cap, the scan reads those rows by `ctid` (`$5`) and sorts them.
3. When a denser needle overflows the 2,000-match cap, disable `enable_bitmapscan` (saved and
   restored) so `pg_trgm`'s row underestimate (`59` est vs `10,579` actual on `'invoice'`
   under `self,direct`) cannot trigger a serial 48k-row `Bitmap Heap Scan` (5.25s), and walk
   `timeline_events_source_time_idx` per source via `LATERAL` when `sources` is set (3–126ms),
   `timeline_events_priority_time_idx (priority, occurred_at DESC, seq DESC)` per priority via
   `LATERAL` when `priorities` is set (28–126ms), or `timeline_events_time_idx` when unscoped.

Production, 2026-10-26, across the 1-stage `ILIKE` function (`474aa01`), the initial 3-stage
`ILIKE` function (`1946882`), and the scope-bounded `~*` 3-stage function:

| needle / scope | `474aa01` (1-stage `ILIKE`) | `1946882` (3-stage `ILIKE`) | after (3-stage `~*`) |
| --- | --- | --- | --- |
| an Amazon order number (19 hits) | 10.8s (60s before `474aa01`) | 2.25–4.41s | **0.60–1.15s** |
| `53845` (unscoped, 20 hits) | 9.6s (108s before `474aa01`) | 2.81–9.57s | **0.86–1.60s** |
| `Zorbin Hall` (unscoped, 20 hits) | 1.8s | 1.8–5.86s | **1.03–1.16s** (warm) |
| `53845`, `priorities => ['self']` | — | 4.25s | **0.88–0.93s** |
| `53845`, `sources => ['transcript']` | — | 60s timeout | **0.10–1.08s** |
| `invoice`, `priorities => ['self','direct']` | 2.6s | 3.51–5.08s | **0.93–1.48s** |
| `invoice`, `priorities => ['self']` | — | 4.17s | **0.99–1.74s** |
| `meeting`, `sources => ['transcript']` | — | 23.86s | **0.07–0.10s** |
| `meeting`, `sources => ['imessage']` | — | 2.88s | **0.39s** (Stage 3 walk: **6ms**) |
| `meeting`, `sources => ['calendar']` | — | 0.02s | **0.07s** (Stage 3 walk: **3ms**) |
| `invoice`, `sources => ['gmail']` | — | 0.58s | **1.17s** (Stage 3 walk: **126ms**) |
| 189-char phrase (unscoped) | >11s | >25s | **1.21s** |
| `1,234.56` | past 120s | 3.8s | **~1.0s** |
| `zach@hackclub.com`, 50 hits | 8.0s | 0.05s | **0.05s** |
| `receipt`, gmail, last 30 days | 2.7s | 0.27s | **0.27s** |
| no match | 1.8s | 0.7s | **0.5–0.7s** |
| `Hack Club` / scoped to imessage | 0.05s / 0.92s | 0.03s / 0.52s | **0.03s / 0.39s** |

Apart from that, `search_text_exact` is a different shape and is **not** the same defect: it already launches
parallel workers and its cost is the 7 GB trigram index plus the recheck's heap
I/O. It is not comparable to hybrid's `search_hybrid_exact` leg (0.32s) either — that leg
stays on inlined `ILIKE` because it is gated to short queries (`<= 3` words) over the bounded
2–6 KB `derived_search.chunks` documents (with an unordered `LIMIT 401` count gate and 1-hour
chat-window recovery via `timeline_events_context_time_idx`), not multi-megabyte timeline ones.

**Priority-scoped `search_text_exact` uses partial trigram indexes (2026-12-14).** By December
2026 `timeline.events` held 68.5M rows (92.8% `noise`, 4.0% attention `self/direct/cc`, 4.15%
`self/background`), and `timeline_events_search_text_trgm_idx` had grown to 13 GB. In PostgreSQL
a `Bitmap Heap Scan` always evaluates `Recheck Cond` (`search_text ~* ...`) before `Filter`
(`priority = ANY(...)`), so a priority-scoped exact search scanned the 13 GB global trigram index
and detoasted thousands of `noise` rows before discarding them. Measured on production 2026-12-14
with `EXPLAIN (ANALYZE, BUFFERS)` under `priorities => ARRAY['self','direct','cc']`:

- Stage 2 on a common domain needle (`example.org`): 25.8 s, 24,568 global trigram candidates,
  118,689 shared block reads (15.96 s I/O wait), 24,156 removed by recheck, 93 removed by priority
  filter -> 19 hits (warm repeat through `search_text_exact`: 1.38 s, 207,561 hits).
- Generic email needle (`noreply@github.com`): 6.62 s, 379,569 buffers (136,885 reads).
- URL-prefix needle (`docs.google.com/document/d/`): 3.23 s, 98,841 buffers (20,794 reads).
- Rare token (`pgbackrest`): 2.57 s, 82,522 buffers (36,638 reads).
- Synthetic zero-hit id (`ORD-987654`): 0.94 s, 35,296 buffers (3,091 reads).

`timeline_events_search_text_trgm_attention_idx` (`WHERE priority IN ('self','direct','cc')`) and
`timeline_events_search_text_trgm_agent_work_idx` (`WHERE priority IN ('self','background')`) are
built `CONCURRENTLY`, and Stage 2 of `search_text_exact` emits the matching literal `t.priority IN (...)`
predicate whenever `priorities` is a subset of that scope (and Stage 1 walks
`timeline_events_priority_time_idx` when `sources IS NULL AND priorities IS NOT NULL`). Because
the literal predicate is always implied by the runtime `priorities` filter, it is safe before the
concurrent build finishes and switches automatically to the ~4% partial trigram index once valid.

### Ranked search with a short date filter

An index-ordered BM25 scan applies the date filter only after it visits a matching row, so
for a short window `timeline.search_text()` walked the matches of the whole history and threw
nearly all of them away. When `since` is set it now counts the rows in scope first, through the
source, priority or time index, stopping one row past `SEARCH_TEXT_DATED_SLICE_CAP`. Under that
cap, and under `SEARCH_TEXT_DATED_SLICE_BYTES` of text, it reads and scores only those rows and
gives them to the same floor and fill ranking as the pool. Over either ceiling, without a date,
or while the scope's BM25 indexes are not all built, the index-ordered path runs.

- **Two ceilings, because scoring costs by the megabyte.** With the full scoring expression a
  first read cost about 0.07 ms a row plus 125 ms a megabyte. Together they allow about one
  second. A document past the scored prefix counts its prefix and its full size.
- **Each row is scored through the index the pool would have scanned it with** (attention,
  agent-work or global shard, or that set's low-volume index).
- **A huge document whose prefix scores zero is scored whole.** An index scan emits only
  matches; a slice does not, so the last-place `-1e-9` is given only after a real match.
- **Ordered by the reported score, ties by row key.** Above the match count both paths return
  the same rows, scores and tiers. At a small limit they can differ for two reasons: rows of
  equal score, and rows the index scan returns against the score `<@>` reports for them.
  `tests/test_search_text_dated.py` computes the ranking rule itself and fails on any third.
- **A slice keeps a floor the pool can lose.** The low-volume pool holds only its first
  `SEARCH_TEXT_BROAD_SMALL_POOL` rows, so more matches than that can push a small source out of
  it. A slice holds every row, so that source's best hits are returned.
- **Over either ceiling nothing got faster.** A window too long, or with too much text, still
  walks the history's matches and can still take many seconds; a couple of weeks of one busy
  mail source is enough.
- **Two kinds of search are slower this way, within the ceilings.** With very rare words the
  index-ordered path has few matches to walk, while a slice is scored whatever the words. And a
  slice made mostly of huge documents reads each whole to learn that it does not match.
- **Most sources are read from the registry.** Only the adapters in
  `SEARCH_TEXT_LOOKED_UP_SOURCE_ADAPTERS` (agent sessions, and Muse's files, which share a
  source with them) need the table to say which `timeline.events.source` values they cover.

To undo it, revert the commit: the search DDL signature changes and the next ensure run puts the
old function back. No table, index or data changes with it.

### BM25 heap read-ahead

Since 2026-12-23 the database image builds pg_textsearch from its pinned source commit with one
patch (`docker/postgres-pgbackrest/pg_textsearch-heap-read-ahead.patch`), because the serial
chain above cannot be fixed from SQL. A BM25 scan holds its whole ordered result before it
returns the first row; the patch reads those heap pages in batches (16 results, doubling to
1,024) through a PostgreSQL 18 read stream, so up to `effective_io_concurrency` of them are read
at once by the I/O workers instead of one per fetched row. Rows, scores and order do not change,
and a scan stopped early reads only a few pages it did not need. Upstream 1.6.1 has no equivalent.

- Measured on production 2026-12-23, before it: a cold attention pool made ~900 heap reads in each
  of its three shards and spent 80-90% of its time waiting on them, ~0.3-0.5 ms each, with the CPU
  and the disk idle. The same disk served reads at a median of 33 µs each through the I/O workers
  against 276 µs one at a time. `posix_fadvise` gained nothing there, so `pg_prewarm`-style
  prefetch hints are not a substitute.
- A source-scoped search gains the most: its filter is applied after the row is fetched, so
  `sources => ARRAY['gmail']` made up to 11,400 such reads in one process (2.9-3.1 s cold,
  0.3-0.5 s warm, the same day).
- Every batch is read to its end, so nothing stays pinned between two rows. The first version kept
  one stream open per scan, and a scan that stops at its `LIMIT` stays open until the query ends:
  its look-ahead held the backend's share of pins, and the second and third shard of a one-source
  search read one page at a time again (2.7 s and 2.0 s cold where the first took 0.4 s,
  synthetic corpus, `shared_buffers` 128 MB). A one-scan `EXPLAIN` does not show this.
- A batch is never larger than one backend's share of `shared_buffers` (`GetPinLimit()`), because
  pages read ahead can be evicted before their rows are fetched. Without that limit, 12 ranked
  searches at once on a 128 MB cache read 8% more table pages with read-ahead than without, and
  took longer. Production's 20 GB gives a share above 1,024 pages, so the limit does not bind there.
- It reads ahead only while pages come from disk. A page that the operating system has cached costs
  2-10 µs more through an I/O worker than read directly (synthetic corpus), and with 12 ranked
  searches at once on 4 CPUs that made them slower than without read-ahead. So a scan times 8 of
  its own reads every 512 results and leaves the reading to the executor while they average under
  `pg_textsearch.heap_read_ahead_min_latency` (50 µs; production's disk takes 276; 0 = always).
- Re-scoring the candidates is not a read and stays in one process, because the extension marks
  its operator parallel unsafe. Each candidate is now scored once: `broad_scored` is
  `MATERIALIZED`, since inlined, every use of the score ran the operator again. Eight invented
  searches spent 0.23-1.00 s there before and 0.14-0.33 s after, with the same rows, order and
  scores in one snapshot. What is left is ~35 ms for each document over
  `SEARCH_TEXT_SCORE_SCAN_CHARS`.
- `SET pg_textsearch.heap_read_ahead = off` turns it off, per session or in the config, with no
  new image.
- The image build runs `check-heap-read-ahead.sh` and fails when any query returns other rows, or
  another order, with it on, when a waiting scan keeps look-ahead pages pinned, or when a scan
  reads further ahead than its share or while its reads count as cached. Until the database
  container runs that image, searches work as before.

### Exact search reads its indexes and rows in parallel

Two serial reads in `search_text_exact` left the host idle while a cold search took 5-8 s
(production, 2026-12-23, invented needles):

- **The trigram index scan.** PostgreSQL reads one GIN index in one process, a page at a time. A
  cold two-word needle read 6,000-12,000 pages of the 14 GB index in 2.0-5.0 s while the plan's
  workers waited for it. `SEARCH_TEXT_EXACT_TRGM_SHARDS` holds the same rows in six partial
  indexes (three Slack, two Gmail, one for every other adapter), and stage 2 is a `UNION ALL`
  over the shards the `sources` can match, which PostgreSQL scans side by side. It is used only
  when all six are valid; until then, and for ad hoc `search_text ILIKE`, the whole index serves.
  The attention and agent-work scopes keep their own small indexes.
- **The newest 5,000 rows of stage 1**, one chain of up to 1,800 random reads (0.8-1.6 s cold).
  Stage 1 now finds the slice's oldest time in the index alone and reads that time range with a
  bitmap heap scan, which PostgreSQL reads ahead. A full slice stops just after its oldest
  timestamp, so a batch import at that instant cannot make it huge; stage 2 covers those rows.

**The shards index `NULLIF(search_text, '')`, not `search_text`,** and a shard's branch searches the
same expression, so the whole index cannot serve it. It used to: the probe sets
`cpu_operator_cost = 1`, and at that price the planner charges about 51 for each page of new rows
waiting in a GIN index (up to 512 pages), more than the size of the index changes the cost. A shard
with more of them than the whole index lost its branch, and one search could read the 14 GB index
six times. Do not cure that with `fastupdate = off`: a normal 300-row batch then took 5.3 s instead
of 0.8 s in the median of three pairs (synthetic corpus, 2026-12-24).

The shard predicate is one `(CASE ...) < 1` expression on purpose. The planner cannot estimate it
and assumes a third of the table, so each shard gets the workers of a large scan. With a plain
`adapter = 'gmail_email'` it expected a few rows, and a Gmail-only search went back to one process
(1.9 s warm against 0.9 s on the whole index, synthetic corpus). What stays: rechecking a
candidate detoasts its document, up to 5 MB each, so a needle whose trigrams are common still
pays CPU for it.

**The search working set does not fit in RAM, so what evicts it decides the latency.**
Measured 2026-08-26 on `mew-coolify` (28 vCPU, 26 GB; `shared_buffers` was then 10 GB,
and is **8 GB as of 2026-09-01**): the HNSW index was 8.5 GB, the global BM25 index
10.7 GB, the chunk heap 7.4 GB, the chunk
embeddings 8.6 GB. `fincore` on the data files found the HNSW index **2% resident** in the
page cache and the BM25 index 34%, and `pg_stat_statements` put the semantic leg at
**93% I/O wait** (2.5s of a 2.7s mean, ~12,400 blocks read per call). The same leg is
100ms when its pages are cached: a broad ANN scan `EXPLAIN (ANALYZE, BUFFERS)`'d cold at
17.3s (14,125 reads) and 0.1s warm on the very next run, and the BM25 pool scan 6.1s
cold / 0.15s warm. Nothing about the queries was wrong; the pages were simply gone every
time. `/proc/pressure/io` read `full avg10=32%` -- the disk was the saturated resource,
not the CPU -- and three jobs were the reason:

| job | reads per run | cadence | what it was doing |
| --- | --- | --- | --- |
| `search_chunk_embeddings` drain | 8.2 GB + 6.7 GB per slab | every 10 min | anti-joined the whole 7.9M-row chunk heap against the embeddings from the newest chunk down, **every run**, because its keyset cursor was a local variable |
| Slack thread backfill (`missing_replies_only`) | 8.0 GB | every ~5 min | walked all 1.2M thread parents to find the ones with no fetched replies -- and found **zero**, the backlog having drained weeks earlier |
| a leaked `pdw_test_*` schema probe | 28 GB | ~17 min, for a day | a test run pointed at the production URL left a full `base_slack` copy behind, and the freshness collector kept `max()`-ing it |

Together that was on the order of 150 GB of reads an hour against a 12 GB page cache.
The fixes are structural, not tuning: the drain now keeps **two persisted keysets** in
`ops.search_chunk_sync_state` (row `embeddings`) -- `(built_at, chunk_id)` for freshly
built chunks and `(occurred_at, chunk_id)` for the resumable one-time historical walk -- and
both walks are index-only over `search_chunks_built_at_sha_idx` /
`search_chunks_ts_chunk_sha_idx`, bounded to 500k / 250k index rows per run. The thread
backfill remembers each drained lane (`ops.slack_sync_state` rows
`thread_backfill_walk/<lane>`) and checks only the last 30 days, index-bounded, for six
hours before walking everything again. The semantic leg's chunk join reads
`search_chunks_sha_cover_idx` and never touches the chunk heap. **Before optimizing a
search query on this host, run `fincore` on its index files and read
`shared_blk_read_time / total_exec_time` for its statement in `pg_stat_statements`**; a
leg that is 90% I/O wait needs its pages kept, not a better plan. The A/B that says so:
`hnsw.ef_search` 1000 -> 300 at the same 1,000-candidate pool kept a 9.2/10 top-10
overlap and changed warm latency by 4ms, so shrinking the scan buys almost nothing once
the index is resident.

**The warmer was the evictor, and a forced warm is never free.** Measured 2026-09-20 on
production: `timeline_sync` forced a full search-index warm after every hourly reconcile of
`gmail_email`, `slack_message` and `slack_file` — three independent hourly clocks, so 63
BM25 warms and 17 HNSW loads in 24 hours, ~1.5 TB pushed through an 18 GB cache, with
`pg_prewarm` the largest block reader in `pg_stat_statements` (31 TB since 09-02) and
residency at 19.6% while cold novel searches took 5–8 s. Two things made it worse than
the sum: the HNSW `buffer` pass loaded a 10.3 GB graph into 8 GB of `shared_buffers`, so
every warm evicted every other page Postgres held; and the global BM25 index was
**13.4 GB on disk with 6.4 GB of live segments** — pg_textsearch spills and merges park
displaced pages for deferred reclaim and never truncate the file, so a day after a plain
REINDEX to 6.36 GB the warm was reading 7 GB of dead pages every time. Now the
post-reconcile repair measures residency and goes through the same floor and
interval as the cold-cache guard (`restore_search_cache_after_reconcile`), and
`marts_ops.search_health` carries a `bm25_index_bloat` row
(`resident_bytes` = live segment bytes, `total_bytes` = file bytes, `attention` below
60% live) so the 2x file is a number. Since 2026-12-14 (with `shared_buffers = 20 GB`),
`prewarm_search_indexes_if_needed` budgets `buffer` mode dynamically up to
`SEARCH_PREWARM_BUFFER_BUDGET_FRACTION` (75%) of `current_setting('shared_buffers')` in
priority order (HNSW graphs, then attention/low-volume/agent-work BM25) and runs overflow
global BM25 indexes in synchronous `read` mode first — so prewarm populates
`pg_buffercache` above the 20% `SEARCH_RESIDENCY_REWARM_FLOOR` instead of warming only OS
page cache and re-triggering every six hours. The repair for the file is a plain `REINDEX` in a
maintenance window; pg_textsearch 1.4.0 adds `bm25_compact()` for keeping it there.
The RAM question this answered: mew has 2×16 GB DDR4 in A2/B2 with A1/B1 free (128 GB
max) — but do not buy sticks to hold a cache the warmer is flushing.

**`pg_prewarm` in `prefetch` mode is a hint, not a warm, and it lied once.** On
2026-09-19 a forced warm reported 3.46M blocks in 26 seconds and `fincore` on the index
files found **1% of HNSW and 10% of the global BM25 index** resident afterwards:
`prefetch` is an asynchronous `posix_fadvise(WILLNEED)` that the kernel dropped under
memory pressure, and the state row recorded a success. The warm modes are now `read`
(synchronous, 10 GB of HNSW in 9.6s and 6.7 GB of BM25 in 4.4s on the same host) then
`buffer` for HNSW. Verify a warm with `fincore` inside the Postgres container
(`docker exec <pg> fincore -b <relfilepath>*`), never with the log line — and subtract
`Shmem` (the 8 GB of shared buffers) from `/proc/meminfo`'s `Cached` before reading it
as file cache: the host's real page cache is ~10 GB, which is why a 10 GB HNSW graph
cannot stay resident there while the sync workload runs beside it.

**A cold cache with no index-identity change is re-warmed by the five-minute search
health pass, at most every six hours.** `prewarm_search_indexes_if_needed` fires on a schema
signature, a database restart, or a REINDEX (the relfilenode fingerprint) — and none of
those happened between 2026-09-16 and 09-19, while the 09-14..16 index-definition flap
(`bm25_attention_lowvol_idx` rebuilt 1,705 times, ~57 TB through the page cache in nine
days) had left residency at 10% for three days with unscoped hybrid at 3-4s. The
`search_chunks` asset now calls `rewarm_search_indexes_if_cold` after it records
`cache_residency`: below `SEARCH_RESIDENCY_REWARM_FLOOR` (20%) and more than
`SEARCH_RESIDENCY_REWARM_MIN_INTERVAL` (6h) since the last warm, it forces one. The
interval is the point: a forced warm that did not stick means something else is evicting
the cache, and the answer to that is `pg_stat_statements ORDER BY shared_blks_read DESC`,
not another 20 GB read every five minutes. It was 24h until 2026-11-11, when a 07:52 warm
had decayed to 13% by 19:12 while searches waited on reads. That day the evictor search
found was the timeline sidebar's `GROUP BY source, kind`: 37 GB of heap per call,
332 GB in 3.5 days, the largest reader in the database. It now reads `pg_stats` and bound
index counts instead, and four ~20 GB warms a day read less than it did.

The second coordinate on the fresh keyset is non-negotiable: one chunk-builder batch
stamps thousands of rows with the same `built_at`. A timestamp-only cursor once stopped in
the middle of such a group and permanently skipped 2,525 chunks while every scheduled run
reported green. After both cursors converge, a daily covering-index anti-join independently
proves there are no chunk SHAs without an embedding and repairs any it finds; its own
`orphaned_chunks` health row means cursor convergence can no longer hide that class of loss.

**The 2026-09-01 recurrence had a different pair of evictors and is why the gauges and
keysets are now stricter.** Both HNSW (then 9.2 GB) and BM25 (global 11 GB) were 0%
resident in shared buffers *and* the OS cache. A Slack adapter watermark probe wrapped
`max(synced_at)` around its full user/conversation joins every five minutes (~13 TB/day),
although the bare indexed max takes about 0.15 ms; the adapter now uses the bare probe
while retaining the old joined SQL only for signature compatibility, so deployment does
not reset a 47M-row backfill. The unbounded missing-replies walk contributed another
~16 TB/day: a public sweep kept discovering parents, so its drained cooldown never held.
That walk now persists and resumes the full `(message_datetime, message_ts,
conversation_id)` keyset on every bounded page. Slack upserts also refuse to update when
only the local `synced_at`/`sync_version` observation changed, so a sweep does not keep
feeding old rows back into either the thread walk or timeline adapter. Read the
`cache_residency` row in `marts_ops.search_health` for the current **shared-buffer** fact;
use `fincore`/`mincore` separately when the OS page-cache distinction matters.

**A BM25 index can be corrupt while `indisvalid` says true, and only a scan finds out.**
The OOM kill on 2026-08-27 (a backend at 6.5 GB anon RSS during a deploy build) took the
cluster through crash recovery and left `..._bm25_lowvol_idx` and `..._bm25_attention_idx`
with bad pages (`invalid page index at block N, SQLSTATE XX001`), plus a half-built
`_ccnew` from a `REINDEX CONCURRENTLY` the crash interrupted. Every low-volume source then
failed keyword AND hybrid search, and no health surface moved: `amcheck` does not cover
pg_textsearch, and nothing read the indexes. `marts_ops.search_health` now carries a
`bm25_indexes` row, written by the chunk builder every five minutes from a one-row scan
through each timeline BM25 index (`probe_bm25_indexes`); a corrupt index is `failing`
with the index name and error in `last_error`. Repair is `REINDEX`; the CONCURRENTLY form
deadlocks readily against the timeline sync's `ShareUpdateExclusiveLock` (retry rather
than diagnose, and drop the `_ccnew` leftover first) and, measured 2026-08-27 on all
three rebuilt indexes, **produces an index about twice the size of a plain build** (lowvol
198 MB vs 96 MB, attention 1.2 GB vs 527 MB, global 11 GB vs 5.5 GB) -- bloat that is
paid straight out of the page cache the search working set needs. The three indexes
rebuilt CONCURRENTLY that night all read `invalid page index` again after the next clean
restart, so a rebuild is not done until it has been **validated cold**: evict it from
`shared_buffers` (`pg_buffercache_evict_relation`), `echo 3 > /proc/sys/vm/drop_caches`
on the guest, then scan it with a multi-term `to_bm25query` (with the partial index's
predicate in the WHERE clause, or the planner picks the global index and the query raises
for an unrelated reason). Every index passing that scan was also the state left behind
for the next restart to test. `search_benchmark.py smoke` is the manual check: one call
per source token, failing sources named.

**Why the indexes kept breaking after a crash: pg_textsearch 1.3.x was not crash-safe
(2026-10-06).** At 10:23Z an autovacuum `ANALYZE base_slack.users` segfaulted (the heap
was clean under `verify_heapam`; the cause of the segfault itself is not established),
the postmaster reinitialized, and crash recovery finished in seven seconds. Four minutes
later every search failed: the global and attention indexes read `Invalid logical page
360303464 (max 452)` / `corrupt segment: term length ... exceeds maximum`, and
`marts_ops.search_health` turned `bm25_indexes` red. That is upstream pg_textsearch
#430, word for word: 1.3.x claimed new pages from the index FSM, which Postgres does not
make crash-safe, and re-initialized whatever block it was handed, so after recovery it
overwrote pages a live segment (#430), memtable chain (#426) or tombstone chain (#427)
still owned. Fixed upstream by #429 in 1.4.0; production ran 1.3.0. The 08-27 OOM
episode above has the same shape (crash, recovery, unreadable BM25 pages) and was very
likely the same bug. The image now pins 1.5.1
(`test_pg_textsearch_is_pinned_past_the_crash_unsafe_page_reuse` refuses anything below
1.4.0), and the ensure path runs `ALTER EXTENSION pg_textsearch UPDATE` whenever the
installed version trails the binary. The fix prevents new damage; an index damaged
before the upgrade still needs a `REINDEX`.

The same day showed why the probe reads **every** BM25 index in the warehouse, not only
the four on the timeline: the three retired `ops.upstream_mutation*_bm25_idx` indexes
were still in production, because the mutation tables declare their indexes inline and
never reached the obsolete-index drop. One had been corrupt since 10-05, and every
autovacuum of `ops.upstream_mutation_requests` failed on it (`memtable marking dead chain
page ... has invalid magic`) with nothing on `/pipelines` saying so.
`ensure_upstream_mutation_tables` now drops them itself.

**What warm actually costs, measured 2026-08-27 after the rebuilds** (serial, depth 10,
eight labeled queries, host quiet): hybrid p50 **3.2s**, p90 5.0s; keyword p50 0.56s.
The same sample taken on the cold cache earlier that night was hybrid p50 26s with six of
eight calls past the 60s budget. The BM25 global index is 5.5 GB **immediately after a
plain rebuild**; that is a rebuild target, not a current-size promise. On 2026-09-01 the
global/attention indexes were back at the concurrent-build sizes (about 11 GB / 1.08 GB,
versus 5.5 GB / 527 MB after plain rebuild), which the living residency + latency rows now
make visible. After a safe plain-`REINDEX` window, prewarm BM25 and then HNSW with
`pg_prewarm`; the extension is provisioned with the health layer, but warming is an
operator action rather than a startup scan that can fight recovery. Thus
"HNSW and BM25 cannot both be resident" is no longer true as stated: 8.6 + 5.5 GB against
~11 GB of usable page cache plus 8 GB of shared buffers, warm BM25 first and HNSW last.

**Large rewrites are their own budget.** The `timeline.events` priority column change from
`bigint` to the enum failed twice before it worked: the table is 43M rows and the rewrite
drags every index with it. Dropping the indexes first and rebuilding them after brought it
down to ~50 minutes and shrank the table from 63 GB to 45 GB. Assume any `ALTER TYPE` on a
table that size is an outage-shaped operation and plan it as one.

A source-scoped agent-session search uses a deliberately smaller candidate pool
(`4 * max_results`, bounded to 40-200). Agent-session chunks were 3.05% of the old global
HNSW: asking it for 1,000 qualifying rows scanned 97,245 embeddings and took 31.2 s. Under
per-partition routing an agent-session scope is an exact scan of a ~320k-row slice of
`chunk_vectors_other` (~130 ms warm), and Drive (245k chunks, formerly its own `OFFSET 0`
special case at 7.0 s cold) is the same path at ~105 ms.

### Scoped semantic search, before and after (2026-10-14)

Semantic leg alone (`timeline.search_hybrid_semantic`), twelve fresh queries per scope, p50
ms, production, both paths warm (second pass):

| scope | old p50 | new p50 | old p90 | new p90 |
| --- | --- | --- | --- | --- |
| unscoped | 11 | 16 | 14 | 18 |
| gmail | 21 | 32 | 30 | 48 |
| gmail since 2026-06-01 | 282 | 83 | 421 | 85 |
| slack | 66 | 21 | 169 | 27 |
| slack since 2026-06-01 | 386 | 173 | 535 | 176 |
| slack since 2026-10-01 | 1,573 | 60 | 3,111 | 67 |
| slack_file | 1,102 | 39 | 1,437 | 222 |
| slack_file since 2026-06-01 | 5,321 | 97 | 6,801 | 103 |
| google_drive | 870 | 103 | 921 | 118 |
| agent_session | 703 | 130 | 2,297 | 145 |
| all sources since 2026-06-01 | 90 | 314 | 257 | 344 |

The last row is the one trade: an exact 1.4M-row scan instead of a lossy graph walk (the old
one found 0.93 of the exact top-50; the new one is exact). Cold first queries on the old path
were the 10-20 s reports (up to 8.6 s in these runs); on the new path the worst cold query,
straight after the build and before any prewarm, took 1.9 s.

## Landing latency: how long a source takes to reach the timeline

**Measure it from `timeline.events.first_seen_at - occurred_at`, never from a `base_*`
table's `ingested_at`/`synced_at`.** Those columns are re-stamped by every rescan and
upsert: `base_apple_messages.messages.ingested_at` read 5-20 *hours* behind on 2026-09-25
for messages the timeline had held within five minutes, because the nightly full rescan
rewrote the column. `first_seen_at` is the first time the row existed in PDW.

```sql
SELECT source, count(*) AS n,
  round(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM first_seen_at - occurred_at))/60) AS p50_min,
  round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM first_seen_at - occurred_at))/60) AS p95_min
FROM timeline.events
WHERE first_seen_at >= now() - interval '24 hours' AND occurred_at >= now() - interval '3 days'
  AND first_seen_at >= occurred_at
GROUP BY 1 ORDER BY p50_min;
```

Measured 2026-09-25 before the fast lane below: WhatsApp p50 4 min / p95 6, Slack DMs
4 / 9, iMessage 5 / 9, Gmail 3 / 6, agent sessions 6-7 / 9, Apple Notes 8 / 11, Drive
17 / 30 (its 30-minute cron), Contacts 47 (hourly), Slack public channels ~3 h / ~6 h
(the non-member sweep rotation, by design), voice memos ~4 h (transcription), WHOOP ~8 h
(the cycle's own clock), Hacker News ~7 days (a comment's `occurred_at` is when it was
posted; the frontier walk finds it later). **The chat sources were fast at the source and
slow on the schedule**: every one was two serial five-minute clocks -- the source's own
poll or upload, then the `timeline_sync` tick -- and two uniform 0-5 minute waits is ~5 min
expected, ~10 min worst, which is exactly what the tiers read. Two things in the 7-day
window were outages, not cadence: WhatsApp read ~7 days for 09-11..09-18 (the device was
unpaired until 09-19 and the backlog landed at once) and OpenClaw the same shape until the
SQLite-store fix on 09-20.

**The fast lane removes the second clock.** An ingest asset that just wrote rows --
`whatsapp_drive_ingest`, `apple_messages_drive_ingest`, `agent_sessions_drive_ingest`,
`gmail_mailbox_sync` and the Slack *freshness* stage (`slack_workspace_sync`; coverage,
sweeps and metadata are history and stay on the scheduled pass) -- calls
`land_sources_on_timeline` (`timeline_fast_lane.py`) before it returns, which runs
`TimelineSyncEngine.run_incremental` for that source's adapters only, in the same run: no
queue slot, no subprocess start, no wait for `*/5`. It is **incremental only** and never a
correctness dependency: backfill, refresh, prune, reconcile, retire and first contact stay
with the five-minute `timeline_sync`, which is unchanged and is still what makes the
timeline converge (C1). Three rules keep the two from fighting:

- **Each adapter's incremental pass holds a per-adapter advisory lock**
  (`hashtext('<schema>|timeline_incremental|<adapter>')`), taken by both the fast lane and
  the scheduled pass, and both *skip* rather than wait -- the scheduled pass still loads the
  state row so refresh/backfill/reconcile keep their turn.
- **The stored watermark only ever moves forward**, enforced in `_save_state` itself
  (row-comparison `CASE` in the upsert), so a scheduled pass that saves a stale in-memory
  copy after the fast lane advanced the watermark cannot rewind it.
- **The fast lane only touches an adapter the scheduled pass has initialized**
  (`backfill_done` with a matching `adapter_signature`); first contact and a definition
  reset are the scheduled pass's decisions.

It never raises into the ingest run (a failure is a warning plus an `errors` entry in the
asset's `timeline_fast_lane` metadata), it runs only when the ingest wrote rows, and
`TIMELINE_FAST_LANE_ENABLED=0` on the Dagster deployment turns it off with no other effect.

The client side moved too: the iMessage and Apple Notes LaunchAgents carry `WatchPaths`
on the store's SQLite WAL (`chat.db-wal`, `NoteStore.sqlite-wal`) with a 60-second
`ThrottleInterval`, so an upload fires seconds after the app writes rather than at the next
five-minute tick (the tick stays as the floor); and the WhatsApp client flushes every 20 s
instead of 60 (`WHATSAPP_FLUSH_INTERVAL_SECONDS`), snapshotting its session only when a
flush actually shipped something. The remaining floor for WhatsApp and iMessage is the
Drive inbox sensor's 60-second minimum interval plus one Dagster run start; for Slack DMs it
is the freshness cron itself. Expected after all of it: WhatsApp and iMessage ~1-2 min,
Slack DMs ~3 min, Gmail ~3 min. Re-measure with the query above rather than quoting these.

## What a classification change costs

**Changing a high-volume adapter's classification SQL is not a cheap edit.** `priority` is
part of the normalized content, so it participates in the content guard (`seq` bumps when it
changes) and it is part of `adapter_signature` in `ops.timeline_sync_state`. Changing the SQL
changes the signature, which resets that adapter's backfill and re-walks **every row it
owns** — slack alone is 46.8M rows, and a past re-walk grew `timeline.events` to 93 GB before
it settled. Batch the change with any other adapter edit you were going to make, expect the
table to bloat while it runs, and plan the vacuum. **The re-walk also writes WAL faster
than the archiver can ship it**: measured 2026-08-26, the slack/gmail re-walk generated
~19 GB/h against pgBackRest pushing ~2 GB/h to the HDD-backed Garage, so the unarchived
backlog grew ~15 GB/h and `pg_wal` passed 62 GB. Throttle it by setting
`TIMELINE_SYNC_BACKFILL_BUDGET_SECONDS` (seconds of each 5-minute run the backfill may
use; unset = the whole 240s budget, `0` = pause the re-walk) on the Dagster deployment
until `pg_stat_archiver` catches up, then unset it. Incremental sync is never throttled
by it, so the timeline stays current while history waits. There is no fallback tier: every adapter
must declare a priority expression, and a NULL or unknown result fails that adapter before
the batch is written. The error is persisted in `ops.timeline_sync_state` and surfaces as
`failing` in `marts_ops.timeline_adapter_health`. The fail-loud engine rollout deliberately
preserves the legacy generated SQL only for signature calculation, so removing the old
`COALESCE(..., 'cc')` wrapper itself does **not** reset all adapter backfills; changing an
adapter's actual classification expression still resets that adapter normally. The one
exception is `targeted_rewalk_from_signatures`: a change proven to move only some stored rows
re-walks just those, from the exact listed signature. Its page has to name every row the
change can move: replay the rows it leaves out, read-only, before listing a signature. It
keeps its cursor under `targeted:<signature>`, so an interrupted walk resumes. The budget is
only checked between pages, so each page has its own row limit (`targeted_rewalk_batch_size`)
and Postgres ends any that runs past `TARGETED_PAGE_MAX_SECONDS` or the end of the run. A page
cut short moves neither the cursor nor `backfill_done`: the next run reads it again. One that
had its full time and failed is the adapter's `last_error`. To make a query faster without
walking again, keep the text the signature was taken from in `signature_backfill_sql` and
`signature_incremental_sql` and prove both return the same rows; an unfinished targeted walk
loses its cursor, and walks everything, if the signature moves. Before starting a walk, time a
full page of its row query read-only, not a small sample. Rolling the
SQL back does not walk back by itself, because the older code does not list the newer
signature: it would re-walk the adapter's whole history unless the revert lists it too.

## Timeline priority tier history

Moved out of [AGENTS.md](../../AGENTS.md#timeline-priority-tiers). Two of the tier lines
were redrawn on 2026-08-27 after grading twenty random rows per tier, and each is a *why*,
not a mechanism. **A big group chat is one tier for the week**: the old rule promoted a
message to `direct` when Zach had posted within six hours, so a 23-person event-ops
WhatsApp group read 140 `cc` / 3 `direct` in one week — the same people, the same
conversation, split by the clock. It is `direct` now when at least two of the group's
messages within ±7 days are his and at least one in ten is (`_group_week_engaged`); his
share in that group is 0.4%, in the groups he actually talks in 10–55%. **The words Zach
typed into an agent session are `self`**: turn rows were uniformly `background`, so
`priorities => ARRAY['self']` could reach a session's title and never a sentence he wrote;
the model's replies and every harness-injected user turn stay `background`. **A card
purchase stays `self`**: it was moved to `background` the same day on the argument that
nobody reads one, and moved back within the hour — a swipe, a bill payment, a Venmo with a
memo are all actions Zach took, and `self` is "Zach did it", not "Zach would want to read
it". Only the sweeps, interest, autopay and payroll a machine moved are `noise`.
