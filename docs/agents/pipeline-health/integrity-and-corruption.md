# Collation drift, checksums and index corruption

Part of [pipeline-health.md](../pipeline-health.md). Start at [AGENTS.md](../../../AGENTS.md).

## Collation drift and index corruption

**This database cannot warn you about collation changes, and one has already happened.**
`pg_database.datcollversion` is **NULL** while `pg_database_collation_actual_version()`
reports glibc **2.36**. Postgres only raises its "collation version mismatch" warning when
it has a recorded baseline to compare against, and `ALTER DATABASE ... REFRESH COLLATION
VERSION` refuses to create one from NULL (`ERROR: invalid collation version change`,
`AlterDatabaseRefreshColl`). So the `en_US.utf8` sort order changed underneath the data
silently, and the next change will be silent too.

What that did, found and repaired 2026-08-23: seven btree indexes failed
`bt_index_check` with `item order invariant violated`, and four UNIQUE indexes were
admitting duplicate rows — a `ON CONFLICT` lookup missed the existing row through the
mis-ordered index and INSERTed a second one instead of upserting. 36,825 duplicate rows
had accumulated: `base_apple_messages.chat_messages` 30,043, `base_slack.message_reactions`
6,622, `base_google_calendar.events` 145, `base_apple_notes.notes` 15. Every duplicate group
differed in `sync_version` and `ingested_at`, which is the upsert-became-insert signature.

**There is now a detector, because Postgres will never be one here.** The `collation_health`
Dagster asset (daily 09:41 UTC) writes `ops.collation_health`, read through
`marts_ops.collation_health` and rendered on `/pipelines`. It is detector-only — no `REINDEX`,
no `CREATE EXTENSION`, no DDL (`test_the_detector_issues_no_ddl_and_no_repair` pins that), and
a finding keeps the run green so the one signal that matters does not become a permanently red
asset everyone ignores. Four things about it are load-bearing:

- **`datcollversion IS NULL` beside a real actual version IS the finding**, reported as
  `no_baseline`, worded as *"this database cannot detect collation drift; text index ordering
  is unverified"*. Written the obvious way — `recorded <> actual` — the comparison evaluates
  to NULL rather than true and reports CLEAN on exactly the database that has the problem.
- **The observed library version is stored as a fact** every run. With no baseline in
  `pg_database`, the snapshot's own history is the only baseline that will ever exist, so the
  next glibc change is visible as `actual_version` moving.
- **Only collations something actually uses are reported.** All 188 collatable indexes here
  ride the database default and **zero** use ICU, yet **871** ICU collations report drift;
  surfacing those buries the signal on day one, so the query joins through
  `pg_index`/`pg_attribute.attcollation` and reports only collations with a dependent index.
- **`unavailable` describes the extension, not the index.** An index whose last recorded
  amcheck verdict is `unavailable` is restored as `never_checked` (view status `unmeasured`)
  once `amcheck` is installed, and the daily rotation reaches it. Production carried 114 such
  rows as `attention` for weeks after the extension existed — a measurement gap presented as
  a finding, which is the permanently-red-row pattern that buries real ones. `unavailable`
  still reads `attention` while the extension is genuinely missing.
- **The duplicate-key probe applies each index's partial predicate** and skips expression
  indexes (`indkey` containing 0) and heaps over `DIVERGENCE_MAX_HEAP_BYTES` (2 GiB, which
  still covers both tables that actually accumulated duplicates). It is corroboration only:
  it detects duplicate *keys*, and three of the seven damaged indexes had none — they were
  merely mis-ordered. `amcheck` is the rigorous tool for that class, and the published view's
  comment says so.
- **Corruption is classified by SQLSTATE (`XX001`/`XX002`), and partitioned parent indexes
  (`relkind = 'I'`) are excluded.** `bt_index_check` raises on corruption with `XX002`
  (`index_corrupted`) or `XX001` (`data_corrupted`), including messages such as
  `index tuple size does not equal lp_len ... torn page` (2026-10-25 on
  `timeline_events_priority_time_idx` of `timeline.events`) that contain neither `'invariant'`
  nor `'corrupt'`. Those record `amcheck_status = 'failed'` and read `status = 'failing'` on
  `marts_ops.collation_health` (with `'invariant'`/`'corrupt'` kept only as a backstop, and
  as an exception backstop beside `verify_heapam`'s normal row-returned corruption reports),
  while operational errors stay `error` (`attention`). Both `_amcheck_candidates` and
  `_unique_index_candidates` require `ic.relkind = 'i'`: `amcheck` refuses partitioned parent
  indexes (`chunk_vectors_pkey` on `derived_search.chunk_vectors`), `pg_relation_size` on the
  partitioned parent table is `0` so the heap-size ceiling never skipped the parent probe
  (timing out after 60 s scanning every partition), and each leaf partition index is already
  covered individually.

**How to check by hand, and the two traps.** `amcheck` is the reliable tool
(`SELECT bt_index_check('schema.index'::regclass)`; it raises rather than returning a
value, so check for an exception, not a result):

- **Do not conclude "no duplicates" from a query the planner can answer with the index.**
  A corrupt unique index reports exactly what it believes. `SELECT DISTINCT`, `GROUP BY`
  and `count(DISTINCT ...)` can each read either the heap or the index depending on plan
  shape, and they disagreed by 145 rows on one table here. Force the heap:
  `SET LOCAL enable_indexscan=off; SET LOCAL enable_indexonlyscan=off; SET LOCAL enable_bitmapscan=off;`
- **A duplicate-count sweep is not sufficient.** Three of the seven damaged indexes had
  **no** duplicates — they were merely mis-ordered, which makes an index *miss rows that
  exist* and surfaces as quietly wrong query results, never as a count. Only `amcheck`
  catches that class.
- Any home-grown divergence probe must apply the index's partial predicate
  (`pg_index.indpred`). Ignoring it made one clean partial unique index report 53,035
  phantom excess rows.

Repair order matters: dedupe first (`REINDEX` on a UNIQUE index fails while the heap holds
duplicates), keeping the highest `sync_version` per key because that is what a working
upsert would have left, then `REINDEX INDEX CONCURRENTLY`, then re-verify with `amcheck`.
All 220 btree indexes were swept; the large ones (`base_gmail.messages`,
`base_slack.messages`, `timeline.events`) were clean. All 178 collatable indexes use the
database default collation — the 871 drifted `*-x-icu` collations have no dependent index
and are noise.

## Damage written with a valid checksum (2026-10-05)

**A page checksum proves the page was written as it was in memory, not that memory was right.**
After the 10-03 checksum incident was repaired, one bit flipped in shared-buffers RAM on mew
moved line pointer 1 of `base_gmail.messages` block 50651 from offset 6984 to 6986. At
10:32Z a hint-bit write logged a full-page image *already carrying the flip* (the page's
previous LSN was months old) and the page then reached disk with a fresh, valid checksum.
`pg_stat_database.checksum_failures` never moved; every read of `marts_inbox.gmail_threads`
failed with `array size exceeds the maximum allowed` or `compressed pglz data is corrupt`.
A whole-row sweep (`md5(t::text)` over every TID range) read that table without an error
while `cardinality(label_ids)` over the same rows failed, so a read sweep is not the
detector for this class; `verify_heapam` is (`line pointer ... is not maximally aligned`).

The `collation_health` asset therefore rotates amcheck's `verify_heapam` (with
`check_toast`) across every heap as `heap:<schema>.<table>` rows, under the same rules as the
btree rotation (`HEAPCHECK_MAX_PER_RUN`, a separate 45-minute budget, `failed` reads
`failing`). Repair recipe, used that day: decode the misplaced tuple from
`get_raw_page` with `tuple_data_split`, cross-check it against its own `payload_json`,
`heap_force_kill` the damaged item and re-insert the decoded row in one transaction.

## A torn index tuple after the mew RAM swap (2026-10-25)

**A green checksum row does not clear an amcheck error; rebuild the index.** The 03:47Z
collector run on 2026-10-25 failed `bt_index_check` on `timeline_events_priority_time_idx`
over `timeline.events` (`btree (priority, occurred_at DESC, seq DESC)`, the index behind every
`priority IN (...) ORDER BY occurred_at` read; the column was still `event_ts` that morning)
with `index tuple size does not equal lp_len ... tid=(427572,118) tuple size=0 lp_len=32 page
lsn=61B/63457570 ... This could be a torn page problem`, while the
`data_checksums` row read clean. That is the 2026-10-05 class above: the page was damaged in
memory and then written with a valid checksum. The row read `attention`, not `failing`, until
the SQLSTATE classification above landed the same evening.

**Date a damaged page from its LSN.** `pgbackrest info` gives each backup's start/stop LSN, and
`61B/63…` falls between the 2026-10-23 03:01Z (`61B/47…`) and 12:38Z (`61E/4F…`) backups. So
the page was last written during the mew RAM work and hard reboots of 2026-10-23/24.

The repair, 22:44Z the same day. The error reproduced first, in both modes, failing within
seconds at the same tid. Then the headroom checks: 523 GB of disk free, `pg_wal` at 8 GB of a
32 GB `max_wal_size`, archiver current, no replication slots, no transaction older than five
minutes. Then `REINDEX INDEX CONCURRENTLY` with `maintenance_work_mem = '2GB'`. It took
**1 m 59 s** for 63.4M rows and wrote about 1.2 GB of WAL, the index went from 3,375 MB to
2,479 MB, and no `_ccnew` copy was left behind. Never use plain `REINDEX` here: its lock
blocks timeline writes. The re-verification afterwards was clean in every check:

- `bt_index_check(..., heapallindexed => true)` on all six btree indexes of `timeline.events`,
  with `checkunique` on the pkey (10 m 45 s, the longest).
- amcheck 1.5's `gin_index_check` on the trigram index (6 m 13 s).
- `verify_heapam(on_error_stop => false, check_toast => true)` over the 38 GB heap in ten
  500,000-block ranges (56 s, 0 problems).
- `bt_index_check` on all 27 btree indexes of `base_slack.messages` and `derived_search`, with
  `heapallindexed` on the 16 smaller than 1.5 GB.

Two gaps remain. amcheck cannot check the four bm25 indexes. `chunk_vectors_pkey` in
`derived_search` is a partitioned parent that `bt_index_check` refuses (the collector now skips it, see above),
so its four partition pkeys were checked directly instead. A hand-launched `collation_health_job` re-checks a failed index first, and it
graded the row `ok` at 23:39Z. **Expect a hand-launched run to die on a deploy**: two died
that evening ("Marked canceled during Dagster boot cleanup") before the third finished.

**The same run then caught a transient bad read.** At 23:36:06Z, Postgres logged
`page verification failed, calculated checksum 20573 but expected 22123` for block 28727 of
`base_slack.files`, and `pg_stat_database.checksum_failures` went from 0 to 1. Minutes later the
on-disk page computed to 22123 again, its LSN (`48E/…`) was older than the oldest backup, and
`verify_heapam` over the whole table found nothing. So the bytes read at that moment were not
the bytes on disk, and mew's dmesg showed no MCE or EDAC event. Nothing was repaired. Treat a
repeat on any table as a hardware signal, not as a page to fix.

Timeline adapter lag uses the eligible source high-water measured with that adapter's
existing filtered probe, rather than the raw table's most recent write. The sync state
stores `source_newest_ingest_at` and `source_measured_at`; an empty measured source
has no backlog. A missing measurement reads `late`; a measurement older than one
hour reads `late`, escalating to `failing` after two hours. These existing statuses
are counted by the C1 audit and the health page attention filter. A failed
probe records the adapter error. Scheduled passes refresh the persisted measurement
only after 30 minutes; initialization and hourly reconciliation reuse the same
probe within a pass. The fast lane never probes: it only tails initialized
adapters, keeping source scans out of message landing. Incremental sync drains new
rows before replaying its bounded lag window, so a busy replay window cannot
indefinitely hide new work.
A source's forward batch cap can defer replay until its next quiet pass; the coverage
reconcile remains the independent repair path for late commits.
