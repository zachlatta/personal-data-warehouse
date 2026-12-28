# Pipeline freshness and health

Part of [pipeline-health.md](../pipeline-health.md). Start at [AGENTS.md](../../../AGENTS.md).

## Pipeline Freshness and Health

Every warehouse table also has to declare **which pipeline feeds it and how freshness is
measured**, in `src/personal_data_warehouse/pipeline_health.py`:

- `PIPELINES` — one entry per pipeline (source poller, uploader, enrichment pass, derived
  builder) with its cadence, transport, expected data/run/event intervals, and the sync-state
  table that carries its heartbeat and errors.
- `TABLE_PIPELINES` — one entry per table: its pipeline, its `role`
  (`data` payload / `support` dimension / `state` cursor), the column the pipeline stamps on
  write, and the column holding the row's real-world event time.

The `marts_ops` views that judge those facts are in
`src/personal_data_warehouse/pipeline_health_views.py`, with the thresholds only they use.
`PostgresWarehouse` inherits its class, so `ensure_pipeline_health_tables` in `postgres.py`
still creates the snapshot tables and then calls it for the views. A view whose method also
creates tables, or waits for them, is still in `postgres.py`: `browser_change_health` and
`source_upstream_health` (its SQL is in `source_sla.py`), and so is `mcp_connection_health`,
which is written inside that ensure method. The module never imports `postgres.py`. Tests that
read the warehouse's code as text read every such file through `tests/warehouse_source.py`. To run
the tests of these views:

```bash
uv run pytest tests/test_pipeline_health*.py tests/test_pgbackrest_image.py \
  tests/test_collation_health.py tests/test_search_index.py tests/test_search_request_latency.py \
  tests/test_search_benchmark_runner.py tests/test_answer_benchmark.py tests/test_agent_usage.py \
  tests/test_screen_self_audit.py tests/test_script_runs_integration.py \
  tests/test_uploader_run_failure_health.py tests/test_android_call_recordings_pipeline.py \
  tests/test_android_voicemails_pipeline.py tests/test_google_reconciliation.py \
  tests/test_timeline.py::test_null_priority_fails_the_adapter_and_is_visible_in_health \
  tests/test_timeline.py::test_adapter_health_uses_eligible_highwater_and_flags_missing_measurement \
  tests/test_timeline.py::test_filtered_out_newer_github_event_does_not_create_adapter_backlog
```

**Three intervals, and collapsing them is how a monitor ends up unable to catch anything.**
`expected_run_interval` is how often the pipeline *runs*; `expected_data_interval` is how
often *data legitimately arrives*; `expected_event_interval` is how far behind *the newest
real-world event* may fall. Until 2026-08-23 seven pipelines carried a blunt
`expected_data_interval = 30 days`, so with the ladder's 2x/6x multipliers `pi` — an uploader
that runs every five minutes — could not reach `late` until sixty days, and sat quiet for
five weeks under a green dot. The cadence is not the answer either: a person does not record
a voice memo hourly. Each of those numbers is now set from the source's **own measured gap
distribution** over 730 days (the query is in `pipeline_health.py`), and any interval of a
week or more must carry a `data_basis` saying where it came from
(`test_a_long_data_sla_says_where_its_number_came_from`). `google_contacts` is the instructive
exception: measurement says contact edits really do go 51 days quiet, so its data SLA is
deliberately loose and its **hourly run heartbeat** is what catches it breaking (past the
interval it reads `quiet` while its upstream detector agrees; see the contact-book paragraph below).

**Measure the gap between USES, not between rows** — and check the pipeline has a heartbeat
before you loosen anything. Two pipelines were re-set on 2026-08-27 and each had made the
opposite half of the mistake:

- `pi` carried a 3-day SLA whose basis read "168 gaps, p95 0.06d, max 2.86d". Those are gaps
  between consecutive *events*, and an agent session emits events seconds apart — the number
  described how talkative a session is, never how often Zach opens the tool. Measured over
  distinct days of use, pi has **8 days in its whole life and a longest gap of 40 days**, so
  a 3-day SLA was alarming on Zach not using pi. It is 45 days now, and the uploader
  heartbeat is what says the uploader is alive.
- `alice_voice_recordings` had no run state **at all** — its own registry entry said "a daily
  poller with no heartbeat, so data freshness is the only signal there is." Measured over 17
  months, Zach records on 34 days with a longest gap of **223 days**, so no data SLA can both
  catch the poller dying and stay quiet while he is not recording. It sat `stale`, dragging
  four `marts_voice_memos`/`marts_calendar` views down with it, while the daily poll ran and
  succeeded every day. The poll now stamps `ops.alice_voice_recordings_sync_state` (status,
  error, `last_success_at`) and its data interval is 240 days, which is honestly close to
  mute — the heartbeat is the detector.

Even a far-out late point still alarms on disuse once the disuse is long enough: on
2026-10-25 pi read `late` (last use 2026-07-16, 90 days past at 2x45d) with its heartbeat
minutes old, and `marts_ai_conversations.sessions` / `.events` read `late` with
`cause_pipelines = {pi}`. So a **usage-driven** source declares `freshness_escalates=False`:
past its interval its `data_status` / `event_status` read `quiet` — observed, never
colouring `status`, a mart, or `stalest_pipeline` — and the run heartbeat alone escalates.
That is pi, `muse_code`, `argon`, `alice_voice_recordings`, `apple_voice_memos` (since the
Pixel replaced the iPhone on 2026-10-23 a Mac memo is occasional), `voice_memo_continuity`
(it writes only when two memos sit back to back; its Dagster run posts a heartbeat to
`ops.uploader_heartbeats` under device `dagster`, see [voice.md](../voice.md)) and
`search_requests` (searches stop when nobody searches; the app's timing writer beats every
ten minutes), pinned by `test_exactly_the_usage_driven_sources_skip_freshness_escalation`,
which also requires each to declare a heartbeat. `data=None` is not the same thing: it reads
`manual`, a claim that no cadence exists at all. Sources with a real data SLA (browser
history) keep escalating.

**A contact book goes quiet because nobody edited a contact, and its own detector can say
so.** On 2026-12-19 `apple_contacts` read `late` (last edit 2026-10-26, late at 42 days),
and `marts_contacts.contacts`, `marts_contacts.contact_points` and
`marts_messages.apple_messages` read `late` behind it, while the uploader's heartbeat was
minutes old, the Mac's AddressBook in `marts_ops.source_upstream_health` named the card PDW
already held, and the timeline adapter lag was zero. `apple_contacts` and `google_contacts`
declare `quiet_when_upstream_agrees=True`: past the interval their `data_status` /
`event_status` read `quiet` only while `sla_detector_status` is healthy **and**
`run_status` is `ok`. `last_write_at` and `newest_event_at` still show the last edit. Every
broken shape still escalates: a detector reading `late`/`failing` (a card the source has
and PDW lacks) colours `status` even when the last landed edit is recent; a detector that
has gone blind (`unknown`) leaves the data age escalating; a failing run is `failing`; a
stopped run is `stale`. Pinned by `test_a_quiet_contact_book_reads_quiet_and_keeps_its_last_edit_visible`,
`test_a_broken_contact_sync_stays_actionable` and
`test_a_contact_sync_that_stopped_running_reads_stale_not_quiet` (`tests/test_source_sla.py`).

**A device that refuses a `pdw` release shows on the `uploader_heartbeats` row.** The
background updater is detached and silent, so it posts a refusal as pipeline `pdw_update` in
`ops.uploader_heartbeats`, and that row reads `failing` with the reason in `last_error`
(`test_a_device_that_refuses_a_pdw_release_fails_the_heartbeat_row`). The device repeats it
daily while it still refuses, so a report over three days old is a retired device and stops
counting. See [the trial run](../../../app/README.md#the-trial-run).

The rule both cases point at: **a loose data SLA is only honest when something else is
tight.** Loosening one without a heartbeat is how `manual_finance` (`data=None`) made its own
pipeline stopping in March 2026 "by construction not a detectable event".

`tests/test_pipeline_health.py` enforces this against `POSTGRES_TABLES`, the raw-DDL tables,
and the live schema — the same contract `TIMELINE_TABLE_COVERAGE` has, and the tests also
assert the two registries cover exactly the same tables. **Adding a warehouse table means
adding it to both.**

Data freshness is measured only from `data` tables, deliberately: Slack refreshing its user
directory daily must not make Slack look healthy while message ingestion is frozen. Run
freshness comes from the `state` tables. **Remote-device uploaders report their runs too**:
after every run, `bin/_pdw-upload-lib.sh` (`pdw_post_heartbeat`) posts the wrapper's observed
exit code, duration and error to `POST /ingest/heartbeat`, which upserts one row per
(pipeline, device) into `ops.uploader_heartbeats`. Each uploader pipeline
(`apple_notes`, `apple_messages`, `apple_contacts`, `apple_voice_memos`, `apple_photos`,
`claude_code`, `codex`, `pi`, `openclaw`) declares that table as its `StateSource` with a
`scope_column`/`scope_value` filter, so a LaunchAgent that fires and fails reads `failing`
on `/pipelines` instead of merely `late` — until 2026-08-27 `apple_voice_memos` sat `late`
for fifteen days with no way to say whether the uploader was healthy or the source quiet.
The five-minute uploaders must report within `UPLOADER_RUN_INTERVAL` (30 min: late at 1h,
stale at 3h); the heartbeat is best-effort and never changes the uploader's own exit code.
The `uploader_heartbeats` pipeline row says whether ANY device is reporting at all.

**A failing uploader names what is stuck, and a long streak pushes.** Until 2026-09-30 the
wrappers posted only the exit code, so a 625 MiB voice memo failed 37 runs in a row while
`apple_voice_memos` read `status = failing`, `data_status = ok` (smaller memos kept landing)
and `last_error` NULL — nothing said which file, or for how long. Now the wrapper passes its
run log to `pdw_post_heartbeat`, which sends the run's last `error:` line as `--error`
(`pdw_run_error`, scoped to lines after the run's own `starting` marker); the voice-memos
uploader keeps a per-file failure streak in its state file, so that line reads
`<file> has failed N consecutive run(s) since <T>: <cause>`. The app keeps a per
(pipeline, device) streak on the row (`consecutive_failures`, `failing_since`, computed in the
upsert) and sends one push on the sixth failed run in a row (`uploaderFailureAlertRuns`); a
success resets it.

**The heartbeat post is `pdw heartbeat`, and it resolves credentials the way every other
pdw command does.** `pdw_post_heartbeat` in `bin/_pdw-upload-lib.sh` runs
`pdw heartbeat --pipeline a,b --exit-code N --duration-seconds F --ran-at ISO` (native Go,
`app/cmd/pdw-cli/heartbeat.go`), which reads `pdw login`'s config like `pdw ingest` does.
The history that shaped it: when the post was a `uv run python -m …` DIRECTLY outside the
CLI, it inherited none of the URL/token `pdw ingest` resolved for the uploader beside it. The
five Apple wrappers each happened to export `PDW_API_URL`/`PDW_SECRET_TOKEN` from
`~/.config/pdw/config.json` for their own uploaders; the two agent-sessions wrappers ran
*through* `pdw` and so never did — and their heartbeat therefore failed on **every** run from
the day it shipped, ~288 times a day per Mac, into a launchd error log nobody reads.
`claude_code`, `codex`, `pi` and `openclaw` all sat at `last_run_at` NULL, so for those four
"the uploader died" and "Zach is not using this tool" were indistinguishable — the exact gap
the heartbeat exists to close, open on the four pipelines with no other signal. Credential
resolution lives once in `pdw_export_app_credentials` in the lib and every wrapper inherits it
by sourcing the lib; `tests/test_upload_heartbeat_lib.py` fails if a wrapper hand-rolls the
config read again, or posts a heartbeat without sourcing the lib, and
`tests/test_device_wrappers.py` fails if any wrapper runs anything but `pdw`.

- Collector: the `pipeline_health` Dagster asset (`*/10 * * * *`) probes `max(<column>)` per
  table and writes `ops.pipeline_health` + `ops.pipeline_table_freshness`. It only probes a
  column an index leads with or a table under `PROBE_MAX_UNINDEXED_BYTES`, and records
  `probe_status = 'skipped_unindexed'` otherwise — `timeline.events` (43M rows, 50 GB) is
  monitored through `ops.timeline_sync_state` instead of a full-heap `max(updated_at)`.
- Read surfaces: `marts_ops.pipeline_health` and `marts_ops.table_freshness` compute
  `status` at **read** time (`ok`/`late`/`stale`/`failing`/`attention`/`manual`/`no_data`/
  `unknown`) against each pipeline's own expected interval, so a snapshot older than
  `COLLECTOR_STALE_SECONDS` reports `unknown` rather than presenting stale facts as current.
  Store facts, derive status — the same rule the finance ledger follows.
- UI: the app serves `/pipelines` (linked from the `/timeline` topbar) over
  `GET /api/pipelines`; worst status first, per-table detail behind a click.

### The four levels, and what each one can and cannot see

| level | relation | answers |
| --- | --- | --- |
| 1 — pipelines | `marts_ops.pipeline_health` (+ `marts_ops.table_freshness`) | is this feed still delivering |
| 2 — marts | `marts_ops.mart_view_health` | is the read interface built on anything current |
| 3 — timeline adapters | `marts_ops.timeline_adapter_health` | is THIS kind of data reaching `timeline.events`, including source-cadence-judged ingest watermark lag |
| 3b — priority tiers | `marts_ops.timeline_priority_mix` | how each source's last seven days split across the five tiers; an `unclassified` row is `failing` |
| 3c — agent usage | `marts_ops.agent_usage` | are agents starting at the timeline and scoping by tier (C3), measured daily from their own sessions |
| 3c — agent usage by day | `marts_ops.agent_usage_daily` | the same counts per UTC day a session began, so a fix shows before the 14-day window turns over |
| 3c — browser changes | `marts_ops.browser_change_health` | did each agent browser session of the last seven days record what it changed and the permission behind it; read live, not a snapshot ([detail](../mutations-and-app/policies-tokens-and-browser-changes.md#account-changes-made-in-a-browser)) |
| 3d — search benchmark | `marts_ops.search_benchmark` + `search_benchmark_history` | weekly p50/p90 search latency and labeled MRR through the search tool, with retained trend (C8) |
| 3d — real search latency | `marts_ops.search_request_latency` | rolling 24-hour and 7-day real-traffic p50/p90, errors, slow legs, per-search saturation and the hybrid literal-leg cut share (C6) |
| 3e — search internals | `marts_ops.search_health` | chunk/vector convergence, orphan completeness, BM25 integrity, and shared-buffer residency |
| 3f — Google's own counts | `marts_ops.google_reconciliation` | weekly: does `base_gmail` / `base_google_calendar` / `base_google_drive` hold what Google lists, by count, oldest date and stable id ([detail](google-reconciliation.md#google-counts-against-pdw)) |
| 4 — integrity | `marts_ops.collation_health` | did the sort order move under us, and did anything break |

**A mart row names the input that coloured it.** `marts_ops.mart_view_health.cause_pipelines`
lists the declared inputs whose status IS the mart's `input_status`; `stalest_pipeline` is
only the oldest input relative to its SLA and says nothing about the verdict (on 2026-09-30
it named `pi`, ok, beside two agent-session marts in attention because of chatgpt).
`/pipelines` renders it as "attention because of chatgpt".

**No pipeline may declare an interval the collector cannot observe.** The collector runs
every ten minutes and the view judges its snapshot against `now()`, so a snapshot ages by up
to one collector interval. A one-minute run SLA made `timeline_notifications` flap
late/stale between nearly every pair of snapshots while its worker stamped every five
seconds; `test_no_pipeline_declares_an_interval_the_collector_cannot_observe` now refuses
any interval whose late threshold fits inside ten minutes.

**Level 2 exists because a view cannot be probed like a table.** `TABLE_PIPELINES` measures
`max(<written_at>)` over a heap; a view has no stamped column to take a max of and no
`relpages` for the cheapness guard to consult, so the table probe genuinely cannot be pointed
at one. What is cheap and true about a view is measured instead: the freshness of the
**stalest pipeline feeding it**, a **bounded `SELECT 1 FROM <view> LIMIT 1`**, and the
**sha256 of `pg_get_viewdef()`** so a redefinition that silently drops a source table is
visible even though it changes no rows. Views too expensive to probe every ten minutes are
*declared* in `EXPENSIVE_MART_VIEWS` and recorded as `probe_status = 'skipped_expensive'`,
the same honest-skip contract as `skipped_unindexed`.

Two details of the input roll-up are load-bearing, both settled by measuring against
production rather than by argument:

- **Inputs come from `pg_depend`/`pg_rewrite`, closed transitively to base tables** — never a
  hand-written map, which would rot the first time a view was redefined. Both the tables and
  the pipelines they belong to are stored: the tables are the evidence, the pipelines are what
  gets judged.
- **Judged per pipeline, not per table, and ranked by age relative to SLA rather than raw
  age.** A pipeline's own freshness is already a `max()` over its data tables, deliberately;
  applying its interval to one *individual* table breaks that symmetry. Measured 2026-08-23,
  doing so reported four marts `stale` because `derived_finance.transactions` was 1.1 days old
  against `finance_ledger`'s three-hour interval, while the ledger was writing balance
  observations every half hour exactly as designed. So **a mart is never more broken than the
  pipelines feeding it**, and `marts_ops.table_freshness` remains the place to look for a quiet
  table inside a healthy pipeline. Ranking by SLA-relative age matters for the same reason:
  `marts_ai_conversations.events` unions six agent sources whose expectations differ tenfold,
  and raw age would permanently nominate whichever is legitimately the quietest.

**Slack's generic `fatal_error` on `conversations.history` is a page too large to
serve, and the page is retried smaller.** The channel behind the 2026-09-19 red row held
dictionary-dump messages: Slack answered `fatal_error` at any page size of 50 or more and
served the same page at `limit=1`. `iter_cursor_pages_with_cursor` halves the page size
from the same cursor down to 1 before giving up, so a channel with one oversized message
is read past it instead of re-erroring on every sweep forever.

**An errored scope is `failing` only when it is at least 1% of the state table's
scopes; otherwise `attention`.** On a one-row state table (gmail, a transcription run) or
a four-row one (whoop) that is still the very first error, so nothing there changed. On
Slack's ~24k conversation rows, one public channel answering `conversations.history` with
Slack's generic `fatal_error` on every sweep read the whole pipeline `failing` on
2026-09-19 — messages ten minutes fresh, 288/288 runs green — and eleven marts red behind
it. The row is still counted in `state_error_rows` and named in `last_error`; it is the
colour that is proportionate now.

**`newest_event_at` is judged, and `unmeasured` is not `no_data`.** Event lateness escalates
the pipeline's status exactly like write lateness. Two failure modes are deliberately kept
apart from it: `unmonitored` (no data table declares an event column) and `unmeasured` (the
column exists but sits on a large heap with no leading index, so the collector skipped it by
design — `google_drive.modified_time`, `file_attachment_enrichments.ai_processed_at`).
Neither ever colours a pipeline red: a gap in the measurement is not evidence about the data.

**A multi-device pipeline cannot let one device mask another.** On 2026-10-25..27 `pichu`
stopped delivering `screen_timelapse` frames for 39 hours while on cellular, yet
`screen_timelapse` stayed green on `/pipelines` because `crobat` kept uploading every minute
and aggregate `max(captured_at)` / `max(ingested_at)` saw only the freshest device.
`_apply_screen_timelapse_device_freshness` in `pipeline_health.py` now checks each non-retired
device (`SCREEN_TIMELAPSE_RETIRED_DEVICES = ('joltik',)`): an Android device with interactive
usage events (`SCREEN_INTERACTIVE`, `KEYGUARD_HIDDEN`, `ACTIVITY_RESUMED`) in
`base_android_screen_time.events` within the last 6 hours
(`SCREEN_TIMELAPSE_DEVICE_ATTENTION_AFTER`) and no frames for 6 hours, or an active non-retired,
non-intermittent device (frames in the last 7 days, such as `crobat`) with no frames for 4 days
(`SCREEN_TIMELAPSE_DEVICE_SILENT_AFTER`, matching the 2-day data interval's late-at-4-days
threshold so a weekend away stays `ok`), increments `state_attention_rows` (`status =
'attention'`) and names the silent device and its last frame timestamp in `last_error`.
Intermittent devices (`SCREEN_TIMELAPSE_INTERMITTENT_DEVICES = ('kindle',)`) are exempt from
the 4-day silence rule so going unread for days or weeks does not turn `screen_timelapse` to
`attention`.

The same idea covers one device's two writers: `_apply_android_system_log_silence` fails
`android_notifications` when the phone's system-log reader sends nothing for 5 hours while the
uploader runs, although the notification listener's rows keep the source fresh
([Android notifications](../other-sources.md#android-notifications)).

Quick check without the UI:

```bash
pdw sql -q "which pipelines are unhealthy" "SELECT pipeline, status, last_write_at, last_error
  FROM marts_ops.pipeline_health WHERE status NOT IN ('ok','manual') ORDER BY status"

pdw sql -q "which marts read something stale" "SELECT view_schema, view_name, status,
  stalest_pipeline, stalest_pipeline_at FROM marts_ops.mart_view_health
  WHERE status NOT IN ('ok') ORDER BY status"

pdw sql -q "collation and index integrity" "SELECT scope, object_name, status, finding, detail
  FROM marts_ops.collation_health WHERE status NOT IN ('ok') ORDER BY status"
```

**Adding a column to a `marts_ops` snapshot table needs no migration line, and that is
new.** `CREATE TABLE IF NOT EXISTS` never revisits an existing table, so until 2026-08-28 a
column added to one of these `TableSpec`s reached every fresh database — and every test, and
CI — while production kept the old shape, and everything naming the column failed on every
run with the suite fully green. It happened three times (`pipeline_health` 2026-08-23,
`pgbackrest_health` 2026-08-27, `agent_usage` 2026-08-28), each repaired by hand-writing one
more `ADD COLUMN IF NOT EXISTS` beside the last — which is the bug, because the author who
adds a column is exactly the author who does not know a migration line is also required.
The opt-in fix (reconcile these tables only) recurred on `resideo_thermostats` 2026-11-06,
so every `TableSpec` table now gets it: `_ensure_table` adds each spec column an existing
table lacks (constant defaults, so catalog-only; under a 2 s `lock_timeout`, so a table
held by a long lock is widened by a later run instead of queueing every reader), and
`test_every_ensure_path_adds_a_column_its_spec_gained_to_a_table_that_already_exists`
drops a column from every table, provisions again and expects them all back. Deriving the DDL from the spec also exposed a disagreement it had been hiding — the
hand-written migration gave the host-saturation gauges the `-1` "unmeasured" default while a
freshly created table gave them `0`, which the view reads as an **idle host**, the one
verdict C6 acts on. `UNMEASURED_SENTINEL_COLUMNS_BY_TABLE` is now the single source for both.
