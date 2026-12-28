# Search performance contract and incidents

Part of [search.md](../search.md). Start at [AGENTS.md](../../../AGENTS.md).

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
