# Pipeline health and database integrity

Moved out of AGENTS.md on 2026-10-01 so the file every session loads holds only the
contracts and the rules every change needs. Start at [AGENTS.md](../../AGENTS.md).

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
`ops.uploader_heartbeats` under device `dagster`, see [voice.md](voice.md)) and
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
counting. See [the trial run](../../app/README.md#the-trial-run).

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
| 3c — browser changes | `marts_ops.browser_change_health` | did each agent browser session of the last seven days record what it changed and the permission behind it; read live, not a snapshot ([detail](mutations-and-app.md#account-changes-made-in-a-browser)) |
| 3d — search benchmark | `marts_ops.search_benchmark` + `search_benchmark_history` | weekly p50/p90 search latency and labeled MRR through the search tool, with retained trend (C8) |
| 3d — real search latency | `marts_ops.search_request_latency` | rolling 24-hour and 7-day real-traffic p50/p90, errors, slow legs, per-search saturation and the hybrid literal-leg cut share (C6) |
| 3e — search internals | `marts_ops.search_health` | chunk/vector convergence, orphan completeness, BM25 integrity, and shared-buffer residency |
| 3f — Google's own counts | `marts_ops.google_reconciliation` | weekly: does `base_gmail` / `base_google_calendar` / `base_google_drive` hold what Google lists, by count, oldest date and stable id ([detail](#google-counts-against-pdw)) |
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
([Android notifications](other-sources.md#android-notifications)).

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

## A source's own SLA (C11)

A green pipeline row says the pipeline **ran and wrote**. It cannot say that PDW holds what
the source holds: a history cursor that skips a change, a Drive changes feed capped behind a
backlog, a WhatsApp batch stuck between the linked device and the Drive inbox all leave the
row green. Until 2026-11-11 only Slack, Plaid, SimpleFIN and voice memos had a detector of
their own, and 16 of 41 sources did not even state where their interval came from.

Every `kind="source"` entry in `PIPELINES` now carries three things, enforced by
`tests/test_source_sla.py`:

- `data_basis` — the stated SLA: a measurement (the gap query in `pipeline_health.py`,
  re-run 2026-11-11 for the sources that had none) or the reason there is no cadence.
- `detector` — the catalog id of the `marts_ops` view that compares PDW with the source
  itself; **or** `sla_exemption`, which says why no comparison can exist: PDW is the source
  (feed, scans, screen_timelapse, android_location, manual_finance), nothing upstream keeps
  history (android_notifications), the source is retired (apple_photos), or every run is
  already the whole comparison (gmail_settings, hacker_news, resideo). Exactly one; the test
  pins which ten sources may be exempt, so "not built yet" is never an exemption.

The collector reads each detector view once per collection (filtered to the pipeline by its
`pipeline` or `source` column, `DETECTOR_SCOPE_COLUMNS`) and writes its worst row into
`marts_ops.pipeline_health.sla_detector_status`; a detector with no row for the pipeline is
`unknown`, because silence is not health. An `unknown`, `away` or `ended` detector whose pipeline's
own state reports an error or an `action_required` credential at the same time reads
`failing` (`blind_detector_status`): an expired session or a denied macOS permission stops
the observations themselves, and on 2026-11-29 `unknown` hid a 6-week browser history gap
(Full Disk Access refused) and a 10-day ChatGPT gap (session expired) beside a laptop that
was merely asleep. `sla_detector_reason` carries the deciding rows' own reasons. It does
**not** colour `status` — that stays C7's claim about the pipeline; C11 grades
`sla_detector_status` (`scripts/contract_audit.py`).

**`marts_ops.source_upstream_health`** is the detector for every source below. Each
collector, or device uploader through `POST /ingest/source-observation`, records what the
provider or the device's own store says is its newest item in
`ops.source_upstream_observations` (one row per pipeline and scope), before writing what it
fetched:

| source | upstream evidence | compared with |
| --- | --- | --- |
| `gmail` | `messages.list` first id + `messages.get(format=minimal)` `internalDate`, every reconcile pass (10 min) | `base_gmail.messages.internal_date` per account |
| `google_calendar` | the top-level `updated` of the sync's own `events.list` response (present even on an empty incremental page; checked 2026-11-11), every run; when it is more than 10 s ahead of PDW's newest event, instead the newest event `events.list(updatedMin=<PDW's newest>)` lists, asked without the sync token (the stamp also moves with no event changing: 2026-11-27..29 it read two days ahead of a calendar PDW held in full); a calendar with no events at all, which still has a stamp, is recorded as nothing to land | `base_google_calendar.events.updated_at` per account/calendar |
| `google_drive` | `files.list(orderBy='modifiedTime desc', pageSize=1)` over the files the sync crawls, every run | `base_google_drive.files.modified_time`, plus that file by id (it may be excluded) |
| `whatsapp` | the linked-device client's newest delivered message, every 5 min while connected | `base_whatsapp.messages.message_at` |
| `apple_messages` | `pdw ingest apple-messages` posts the newest message in the chat.db snapshot it just read to `/ingest/source-observation` | `base_apple_messages.messages.message_at` |
| `google_contacts` | `connections.list(personFields=metadata)`, every page: the newest CONTACT-source `updateTime` (the API's own last-modified order ranks PROFILE churn first) | `base_google_contacts.cards.source_updated_at` |
| `whoop` / `whoop_private` | `GET /v2/cycle?limit=1` with no window / `cycles/details` over three days: the newest cycle's start | `base_whoop.cycles` / `base_whoop_private.cycles` `start_at` |
| `github` | page one of the newest-first `/users/<login>/events` feed, per credential | `base_github.events.created_at` |
| `chatgpt` | the first conversation of `order=updated` | the poller's per-conversation `update_time`, stored after its events land |
| `claude_desktop` | the first conversation of claude.ai's newest-updated list | that conversation's header row (`seq = 0`) `updated_at` in `base_claude_desktop.events` |
| `comma` | the newest route in the retained `routes_segments` window | `base_comma.routes.start_at` |
| `alice_voice_recordings` | the newest `created_at` in the daily listing | `base_alice_voice_recordings.recordings.recorded_at` |
| `claude_code`, `codex`, `openclaw`, `pi`, `muse_code`, `argon`, `muse` | `pdw ingest agent-sessions` / `muse` read the end of every transcript modified within a day of the tool's newest (and the OpenClaw store; Codex's zstd-compressed and archived rollouts included): the newest event time, in the field the ingest reads as `occurred_at`, and its session | the newest `occurred_at` PDW holds for that session (`(session_id, seq)` index) |
| `apple_contacts` / `apple_notes` | the Mac's AddressBook / NoteStore: the newest modification | `base_apple_contacts.cards.source_updated_at` / `base_apple_notes.notes.modified_at` |
| `browser_history` | the Mac's History databases: the newest visit across profiles | `base_browser_history.visits.visited_at` per device |
| `android_photos` | MediaStore: the newest gallery file by `date_added`, with its relative path | that exact file by `source_native_id` in `base_android_photos.files` |
| `mac_screenshots` | each Mac's screenshot folders: the newest file the app has not refused, with its path; a folder, file mark or save-folder setting it could not read is a `read_error` | that exact file by `source_native_id` in `base_mac_screenshots.files`, per device |
| `android_messages` / `android_screen_time` | bugle_db's newest `received_timestamp` / UsageStatsManager's newest event | `base_android_messages.messages.message_at` / `base_android_screen_time.events.event_at` per device |
| `openwhoop` | open_whoop.db's newest `hr_samples.timestampMs` (tolerance 20 min, so `failing` after 2 h) | `base_openwhoop.hr_samples.sample_at` per device |

The view is live: a row is `ok` once PDW's newest is at least the source's newest (1 s
slack), `late` when the **oldest** item PDW has not caught up with has been missing for
longer than the check's `tolerance` (`SOURCE_UPSTREAM_CHECKS` in `source_sla.py`), `failing`
past six times that, and `unknown` once the observation is older than the collector's own
interval — a detector that stopped looking is not evidence. A laptop's device scope
(`LAPTOP_DEVICES`, and for Claude Code, Codex and Argon any host Intelligence marks
intermittent) gets six hours, as argon has, because it observes only while awake; servers
keep the check's own window. Past it a laptop reads `away`, below. `muse` gets 26 hours,
because its VM can sleep for a whole day (`muse_code` runs on Zach's own hosts, not that
VM). `claude_desktop` checks only the account observed last
(`single_scope`), because its poller follows whichever session was pushed last; an account
it left keeps its row in `ops` and is not checked. The oldest, not the newest: on a busy
source every look names a fresher newest item, so judging the newest read a three-day Gmail
stall as `ok` (`missing_seconds = 120`). The pipeline_health collector carries
`pending_since`, the first upstream item PDW did not catch up with, until PDW passes it
(`advance_source_upstream_pending`); writers never set it, and the app's DDL for the table
is checked line by line against a golden file the Python TableSpec generates. Each
comparison is one indexed lookup. On 2026-11-11 the Calendar API's `updated` matched
`max(updated_at)` exactly on both calendars and the Gmail API's newest message matched
`max(internal_date)` to the second on both mailboxes.

**A look that could not read all of the source is `failing`, whatever it did read.** A device
uploader posts `read_error` (`ingestclient.ObservePartial`) with the newest item of the part it
could read; `status_reason` then says what could not be read and what it needs, and
`sla_detector_reason` repeats it. Before, a browser macOS refused left no newest visit, and "no
newest item" reads as "nothing to land", so a source nobody could see read `ok`. The next look that
reads everything clears it; silence, asleep or not, does not. Browser history, the agent session
tools, the Macs' screenshots and Android screen time post it. It is about reading the source only:
a failed upload fails the run and is not a `read_error`. A folder or setting counts as absent only
when the system says it does not exist; any other answer is a failed read. A store that is read whole or not at all (Apple Messages,
Notes, Contacts) posts nothing when refused and ages to `unknown`, `failing` beside its failed run.
An empty answer that a refusal also gives (X's first page, MediaStore) is not posted either, and
neither is a newest item without a time.

**A calendar is observed once per sync, after the check and before the write.** The calendar's raw
`updated` stamp is never stored while it is ahead of PDW: it used to be, for the length of one
Google request, and a health read in that moment said `failing` over a calendar with nothing
missing. The observation still comes before the events are written, so a sync that dies in between
leaves the missing event on record. If the check itself fails, nothing is stored, the events are
still written, and the run fails.

**Newest against newest cannot see a hole behind a fresh row.** Where a second source
witnesses the same days, a check also compares day by day over a bounded window
(`UpstreamCheck.missing_days_sql`): any missing day reads `failing`, whatever the newest
item says, and `status_reason` names the days. `whoop_private` against the public WHOOP feed
is the one that does ([health sources](health-sources.md)).

### Devices that have never reported

For Claude Code, Codex and Argon, Intelligence must show agent output in a transcript
or a provider session in a container. Listing a tool or sending a prompt does not count.
`base_intelligence.hosts` keeps the earliest evidence even if a transcript disappears.
The uploader has 15 minutes from the first local output or the first container
file copied to the host, whichever comes first. A container can run until a
checkpoint or teardown before it exports anything. Match `run_agent_transcripts.first_copied_at`
to the session by run, host, provider and session ID (including `client_session`).
While the only evidence is a running container with no copy, the row reads `ok`
and says it is waiting for the copy, for at most `FIRST_CONTAINER_COPY_LIMIT`
(6 hours) from the first container output; then it reads `unknown`. The first copy
waits for the run's first step to end, so the limit is over twice the longest such
wait measured. A run that cannot be verified reads `unknown` too. The reason names
the host each time.

During the 15 minutes the row reads `ok` with a reason, then `unknown`. If an
intermittent host was last seen within that window, it can instead read `away`
for up to four days from first file availability. Before the first report the
clock uses Intelligence's last ping or report. After a gap over an hour, the
start of a new connection (`online_since`) gives the laptop 15 minutes to report
while it still reads `away`. This never extends the four-day limit. A laptop seen
awake past its deadline stays `unknown` even if it later sleeps or reconnects.
Once the uploader reports, the laptop rules below use its observation history.

**A container session that is never copied out.** Each read of the host list records in
`base_intelligence.hosts.uncopied_sessions` every container session with no copy on any
host: `waiting`, `lost` once its run finished more than `CONTAINER_COPY_SETTLE` (15
minutes) ago, or `unverified` when its run is gone from Intelligence. The last
copy is made as the container is removed, seconds after the finish; the rest covers a
slow removal and a failed read. From `lost` or `unverified` on, the host's row for that
tool reads `unknown`, whether or not the uploader reports, with the finish time in
`status_reason` and `uncopied_since`. `failing` and `late` outrank it.

- Only a copy, on any host, takes a session off the list. A run that moved is copied on
  its new host, and the old one then expects nothing of it. A run that opens again puts
  its session back to `waiting`. A pruned run proves nothing: `lost` stays `lost`.
- The sessions outlive the host's row, so they are judged after the host is removed or
  the box is wiped too, with or without a removal record. Only a host that came and went
  between two reads is never seen.
- A session whose agent never called a model wrote no file, so it is not expected. The
  gateway's requests say so, by session id. A model answer the gateway could not name may
  be any session's, so it counts for every uncopied session of that run and tool.
- A session still uncopied in an open run is not a fault: on a long run its first copy can
  take days. It is judged when the run finishes.
- An archived, retired, removed or wiped host with any session on the list reads
  `unknown`, never `ended`, a `waiting` one included.

**Reading the host list.** Intelligence stops a query after 5 seconds. Looking up the first
output of every transcript was nearly all of the cost, so `hosts_sql` looks only at
transcripts synced since the last good read (an hour of overlap), and whole at a host PDW
does not know yet. A failed read logs the error's text, masked, and is tried once more.
Intelligence also refuses a request over 64 KB, so a read asks about at most
`MAX_UNCOPIED_ASKED` uncopied sessions, the newest, and logs a warning when there are more.
An older one keeps reading `lost` or `unverified` after its copy arrives, until the list is
short enough to ask about it.

A missing first report has `landed = 0` and NULL `observed_at` and
`missing_seconds`. The view adds these rows without writing observations. A real
report replaces the extra row for that account, device and tool. The same check
covers [Mac screenshots](local-uploaders.md#mac-screenshots-mac_screenshots) immediately.

An account-only row on each of the three agent pipelines means the host list is
unavailable. A refused, malformed, empty or truncated read makes it `unknown`
immediately. A successful read expires after 30 minutes, six scheduled passes.
The previous list stays visible. Silence or disappearance never retires a host.
A completed `host.remove` audit record closes a previously seen host only when
the name is absent and the removal does not predate its last live inventory.
For archive or retirement (first seen), `ended` requires a final look covering
the earlier of the last host ping and the closure. A machine can shut down before
it is archived. Removal deletes the host row, so the last ping PDW saw can be
stale. The final look must cover removal unless the last inventory with the host
present explicitly showed it offline (`host_status.online = false`) after its
last ping and before removal. In that case the look only needs to cover that ping.
Later syncs of the removal preserve this evidence in `offline_observed_at`.
The look must also cover the first file's arrival, and the
newest reported session item must fall between first use and closure and be in PDW.
An empty report cannot establish that. Burst boxes still require the wipe check below.

**A laptop that is asleep is `away`, not `unknown`.** One sleeping laptop used to turn every
pipeline it shares with servers `unknown` while the servers went on reporting. A laptop's
scope past its interval now reads `away`, with `away_since` and `status_reason`, and
`worst_detector_status` leaves it out while the pipeline has any other row. `away` is never
healthy: a pipeline with only `away` rows reads `away` itself and its `sla_detector_reason`
opens with "nothing is being observed". A scope that names no device (`x`, per account) is a
laptop's only when every host with a heartbeat for that pipeline in the last 30 days is one;
wherever a server feeds it, its silence stays `unknown`.
Four things keep `away` from hiding a fault, all in `source_upstream_health_view_sql`:

- **Never back.** Past `LAPTOP_MAX_AWAY`, four days, the scope reads `unknown` and colours the
  pipeline. The limit is above the longest real stretch in which all of the laptop's evidence
  was quiet at once. Measure it with screenshots, agent sessions and browsing together:
  each tool alone has gaps of several days while the laptop was in use.
- **Awake but silent.** Every uploader heartbeat (`ops.uploader_heartbeat_history`) and
  screenshot after the scope's last look is a sign of life. From the first one the scope's own
  uploader has one run of its schedule plus ten minutes, by the clock, to look again
  (`UpstreamCheck.laptop_grace`: 15 minutes for agent sessions, 25 for browser history). After
  that the scope reads `unknown`, however few signs followed, and names when the laptop woke
  and its last sign. With no history to say when it woke, one other uploader seen later than
  that is enough. The one exception is a wake that ended inside the grace and has been quiet
  for an hour since (`LAPTOP_WAKE_GAP`): most long sleeps contain one, with the lid closed, in
  which one uploader runs and another does not. An awake laptop cannot pass for one, because
  its uploaders run every 5 to 15 minutes and its screenshots every minute.
- **Already late.** An item past its tolerance when the laptop last looked stays `late` or
  `failing`.
- **Already failing.** An uploader whose last heartbeat was an error fails the pipeline's own
  `status`, and an `away` verdict beside it reads `failing` (`blind_detector_status`).

**A burst dev box that was wiped is `ended`, not `unknown`.** Intelligence makes short-lived
boxes, each uploading agent sessions under its own host name. A wiped one never reports again,
and used to leave its pipelines `unknown` for good. Nothing tells PDW that a box ended, so the
intelligence sync asks: it copies `devbox_instances` into `base_intelligence.devboxes` every
five minutes, and the view joins a scope's account and device to it. No name pattern and no
length of silence is ever enough. A row reads `ended`, with `ended_at` and `status_reason`,
only when all three hold:

- Intelligence has the box `deleted` with its disk wipe verified, and the box named no item
  newer than that.
- Its newest known item has landed. If not, the row goes `late`, then `failing`, as for any
  host, but does not turn `unknown` when the box goes silent.
- Its last look came after its agents could still write: after its last activity for a box
  wiped for being idle, else after its final upload (or, with none, its wipe) began. If not,
  the row reads `unknown` and says sessions may be missing. A copy of its disk uploaded later
  under the same device name is a new look, and settles it.

`worst_detector_status` leaves `ended` out as it does `away`; a pipeline with only `ended`
rows reads `ended`, and its reason opens with "nothing is being observed". A box Intelligence
has not wiped is judged like a server, and its reason names the state Intelligence gave. If the
box records cannot be read, a silent box stays `unknown`. A tool used only outside
Intelligence needs a first report to be visible. Comparing the newest item cannot
find an older session that failed to upload.

Adding a source-side check for another source: record an observation from the collector
(Python: `source_sla.record_upstream_observation`; a device uploader: `POST
/ingest/source-observation` through `ingestclient.Observe`, or `ObservePartial` when part of the
store can be refused while the rest is read), add an
`UpstreamCheck`, and point the pipeline's `detector` at
`SOURCE_UPSTREAM_HEALTH_VIEW`. Each exemption in `PIPELINES` already says which evidence
that source would need.

### A failed uploader run and the recording detectors

Android calls and voicemails, Google Recorder and Apple Voice Memos post no observation. Their
detectors (`marts_ops.android_call_recordings_health`, `marts_ops.android_voicemails_health` and
`marts_ops.voice_memo_landing_health`) compare what a run saw with what landed, and a run that
was refused saw nothing, which looks like an empty device or a quiet week. So each reads the
latest run too (`ops.uploader_heartbeats`): while it is a failed one, the row is `failing`,
whatever was seen before it.

- `status_reason` (`sla_detector_reason` on the pipeline) names the device and the kind of
  failure: refused, not found, out of time, or an exit code. It never quotes the uploader's own
  text, which can hold a path; that stays in `last_error`.
- Each device is judged alone, so a working phone does not hide a refused one. In
  `voice_memo_landing_health`, which has one row per source, any failed device fails the row.
- The device's next successful run clears it, and the comparison with what landed then speaks
  for itself. Silence does not clear it. A device asleep after a good run, one that never
  reported, a run that put its uploads off and a week without recordings are not failures.
- Audio that is listed and cannot be looked at fails the run after the rest is sent. Audio that
  can be looked at and not opened fails it before anything is sent. Only audio that does not
  exist is passed over.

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

## A hung run holds a queue slot

Eight slots is one bad deploy away from starving the five-minute syncs. At 14:00Z on
2026-09-09, right after a deploy, seven short jobs
(gmail, contacts, plaid, drive, `pipeline_health`, slack coverage, whatsapp) started
together and hung in their step subprocess without logging a line for 3.5 hours, until the
next deploy cancelled them. `max_concurrent_runs` was 8, so the five-minute Slack freshness
and timeline syncs were created on schedule and then sat `QUEUED` for up to 46 minutes each
(create 14:20, start 14:58) — a DM landing-latency spike with every Slack health number
green, and the second such spike that day after an earlier change-feed episode. Two things
now hold it: the frequent jobs carry `dagster/max_runtime` tags well under the global
four-hour run-monitoring cap (`tests/test_dagster_job_runtime_caps.py`; the cap itself
stays for the WhatsApp windows and the multi-hour user sync), and the queue allows 12
concurrent runs on a 28-core host at load 2. Diagnose this shape from the Dagster
Postgres, not from `marts_ops.*`: `runs.create_timestamp` far behind `to_timestamp(start_time)`
is a starved queue, and a run whose event log stops at `STEP_WORKER_STARTED` is a hung
step, not a slow one.

## Google counts against PDW

`marts_ops.source_upstream_health` compares each source's *newest* item, so a hole behind an
item that landed is invisible to it. `google_reconciliation`
(`src/personal_data_warehouse/google_reconciliation.py`) lists everything Google holds once a
week and matches it with `base_*` by stable id. `ops.google_reconciliation` keeps one row per
run and mailbox, owned calendar or Drive account, with counts and dates only.

- **Same basis on both sides.** Mail: every live message, spam and trash included, dated by
  `internalDate`. Calendar: the sync's own unexpanded listing, so series and their exceptions,
  dated by start; cancelled events are counted apart, and so are the instances the sync
  expanded (`pdw_expanded_left_out`). An instance nobody edited has its series' `updated`, time
  slot and content; any other event of a series that only PDW holds is looked up at Google.
  When a series is cancelled, the sync marks its instances only inside its lookback window, so
  older ones stay live in PDW as history. They are `pdw_cancelled_series_copies`, not gaps, when
  Google does not have the instance or cancelled it with its series, both sides say the series
  is cancelled and when, the instance ended before the window at that time, and it is an unedited
  copy from before then (its series' slot, length and content, and the `updated` of another such
  instance). An occurrence cancelled by itself, edited or moved, one without such a twin and one
  with a missing date stay gaps. Drive: the sync's own file query, so files the account owns,
  without folders or trash, dated by `createdTime`.
- **A gap at Google says why, and only proof takes one out.** `gap_reasons` counts what Google
  answered for each item of `missing_at_google` (never `missing_in_pdw`) and what was not shown
  (`google_404:not_spam_or_trash`, `google_404:series_404`, `not_looked_up`). `explained` counts
  the differences proven harmless: `cancelled_series_copies` (above); `forgotten_series_copies`,
  the same when Google answers 404 or 410 for both series and instance, but the series event it
  sent before (`raw_json`) says cancelled and when, which a row the sync marked itself does not
  (a series restored and removed again looks the same if PDW missed both); and `purged_spam_trash`,
  mail Google answers 404 for that PDW last stored in spam or trash over 30 days ago. The 404 is
  the proof: Google may keep such mail longer. Those leave both totals and the status `ok`. No id
  and no allowed number is written down, and a lookup that fails leaves the listing incomplete.
- **A gap at Google is looked up, up to 1,000 a comparison.** One that Google listed as
  cancelled needs no look and takes no place. The rest still count in `missing_at_google`, and
  `missing_at_google_unchecked` says how many they are.
- **The oldest mail date costs a few calls.** `messages.list` returns ids without dates, so
  `before:<epoch seconds>` searches find the first second that holds a message, and the date is
  read from every message of that second.
- **In flight is not a gap.** PDW is read before and after each listing, and Google is asked
  what changed since the comparison began (Gmail history, Drive changes, an event's `created`
  and `updated`). Items gained or lost in that time are `added_in_flight` / `removed_in_flight`.
  After every listing is done, the remaining differences are checked against PDW once more,
  which takes out what a sync a few minutes behind has landed since.
- **An incomplete listing is not a total.** On `quota:<class>`, `runtime_cap`,
  `incomplete_search` (Drive's `incompleteSearch`), `google_http_<status>` or `error_<class>`,
  the counts, gaps and dates are NULL. `pages_read` and `google_items_read` say how far it got.
  The quota classes are a fixed list: `user_rate_limit`, `rate_limit`, `concurrent_requests`,
  `daily_limit`, `quota_exceeded`, `resource_exhausted`, `unspecified`. Google's own text is
  never stored or logged: its client's own log lines are dropped during each call.
- **It cannot disturb a sync.** It has its own lock and starts at most one Google call a
  second, for mail one every two. Calendar and Drive stop at the first quota error; the
  service's other accounts get a row with the same reason. Mail that meets a short limit (one
  of the first three classes, or a refusal with `Retry-After`) makes no call for 15 minutes,
  or as long as `Retry-After` says, then goes on from the same page at half the pace. It does
  that at most twice a run and only when the run-time cap leaves room; after that, and on any
  other class, it stops too. The wait is the longest that the header or the error's text asks
  for, a server error's `Retry-After` is kept too, and no call starts after the cap. The run's
  `quota_pauses` metadata counts the pauses by class. It may only `list` and `get`
  (`ReadOnlyGoogle`), and it writes no sync state and no `base_*` row. Gaps are reported,
  never repaired.
- **A full mail load looks for deletions itself** (`GmailSyncRunner._full_sync`: a new mailbox,
  a history cursor Gmail dropped, or `GMAIL_FORCE_FULL_SYNC`). Its first pass's history id is kept
  over retries, as `full_from:<id>` in `ops.gmail_sync_state.last_sync_type`, `last_history_id` 0. After a
  whole, unfiltered listing it looks up the mail PDW holds and the listing lacks, and marks the
  404s deleted, which blanks their text like any deletion. Over 2,000 of them, or a login that
  names another mailbox, marks nothing: the log and the run's `deletions_not_checked` say so.

`google_reconciliation_weekly` runs `google_reconciliation_job` on Sundays at 10:23 UTC; a run
stops listing after three hours. To start one by hand, launch that job in Dagster. To turn it
off, stop the schedule in Dagster or set `GOOGLE_RECONCILIATION_ENABLED=0`. A deploy during a
run ends it: the rows already stored stay, and the rest wait for the next run.

```sql
SELECT source, account, calendar_id, status, status_reason, google_count, pdw_count,
       google_oldest_at, pdw_oldest_at
FROM marts_ops.google_reconciliation WHERE is_latest = 1 ORDER BY source, account, calendar_id;
```
