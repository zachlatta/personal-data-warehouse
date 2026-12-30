# Health: WHOOP and OpenWhoop

Moved out of AGENTS.md on 2026-10-01 so the file every session loads holds only the
contracts and the rules every change needs. Start at [AGENTS.md](../../AGENTS.md).

## Health (two WHOOP sources, one read interface)

**Start at `marts_health`, not at either `base_whoop*` schema.** WHOOP arrives twice — the
public developer API (`base_whoop`, summary grain) and the app API (`base_whoop_private`,
high resolution) — and reading either alone is wrong in a different direction. The public
source has no time series, no strain components, no sleep debt and no sport catalog; the
private source is missing rows the public one has (measured: a few percent of the sleeps
and workouts). `marts_health.{cycles,sleeps,recoveries,workouts}`
conforms them, LEFT-joined from the public row outward, with `has_private_detail` saying
whether the higher-resolution row existed.

```sql
SELECT start_at, strain, sleep_need_seconds, has_private_detail
FROM marts_health.cycles ORDER BY start_at DESC LIMIT 7;
```

Two conforming rules are the reason the mart exists, and both are silent 1000x errors
without it:

- **`hrv_rmssd_milli` is the only HRV column.** `base_whoop_private.recoveries` records it
  in **seconds**; `base_whoop.recoveries` in milliseconds. The mart publishes one column,
  in milliseconds.
- **Every duration is `*_seconds`.** Both sources record sleep durations in
  **milliseconds**: public stage totals (`total_rem_sleep_time_milli`) and the private
  `debt_pre`, `debt_post`, `habitual_sleep_need`, `need_from_strain`, `latency`,
  `arousal_time` and stage durations alike (each private value equals the public one
  exactly). Only private `hrv_rmssd` is seconds. The mart divides every duration by 1000
  and exposes no `*_milli` duration at all. Until 2026-11-29 the five private sleep-need
  columns passed milliseconds through under `*_seconds` names.
- **`marts_health.cycles.sleep_need_seconds` comes from the public sleep.** The private
  cycle's `sleep_need` is null upstream on every cycle (the sync stores it as 0), so the
  mart sums the cycle's opening non-nap sleep's `sleep_needed_json` (baseline + debt +
  strain + the negative nap term) and is NULL when the cycle has no such sleep.

The epoch sentinel is translated on **every** exposed timestamp, which is what makes
`marts_health.cycles.end_at` NULL for the cycle still running instead of sorting oldest.
`test_health_mart_translates_every_exposed_timestamp_or_none` seeds an all-sentinel row and
checks the whole column list, per view, because translating some columns and not their
siblings manufactures an inconsistency the sources do not have.

The four WHOOP timeline adapters still read `base_whoop` directly and are unchanged:
repointing them would change `adapter_signature` and re-walk those adapters for no
behavioural gain, and the private tables are deliberately classified `detail` so the same
health events are not emitted twice.

## WHOOP (health)

Read-only OAuth sync against the WHOOP v2 API, running as the `whoop_sync` Dagster asset on
`whoop_sync_every_five_minutes`. Six source-owned tables — `base_whoop.profiles`,
`base_whoop.body_measurements`, `base_whoop.cycles`, `base_whoop.recoveries`,
`base_whoop.sleeps`, `base_whoop.workouts` — plus `ops.whoop_sync_state` (per-collection
watermark and status) and `private.whoop_oauth_tokens` (the credential). Cycles, recoveries,
sleeps and workouts each get a timeline adapter; profile and body measurements stay source
entities rather than repeated events.

```sql
SELECT start_at, strain, average_heart_rate FROM base_whoop.cycles ORDER BY start_at DESC LIMIT 30;
SELECT start_at, sleep_performance_percentage FROM base_whoop.sleeps WHERE nap = 0 ORDER BY start_at DESC LIMIT 30;
```

**A cycle is not its start date.** It runs sleep-onset to next sleep-onset, so the day it
reports is the day it is *awake* for: an onset at 11:30 PM Friday ending 12:30 AM Sunday is
the **Saturday** cycle. The in-progress cycle stores `end_at = 1970-01-01T00:00Z` — the
warehouse-wide "absent" sentinel, not NULL — so `ORDER BY end_at DESC` ranks the running
cycle *oldest*; bound on `start_at` instead.

**The credential rotates on every refresh, and that is the whole operational story.** WHOOP
refresh tokens are single-use: a successful refresh invalidates the pair that produced it, so
two concurrent refreshes have one winner and one permanently dead loser. Three production
incidents in 2026-07/08 came from exactly that. The repaired design has one authority —
`private.whoop_oauth_tokens` — and a `WHOOP_TOKEN_JSON_B64` env value may populate an *absent*
row once and can never replace an existing one. Every credential mutation (bootstrap,
scheduled refresh, direct CLI refresh, explicit reauthorization) takes the same Postgres
advisory lock, and refresh additionally holds the account row lock from the provider call
through the commit; a racer with the pre-rotation token waits and adopts the winner rather
than spending a consumed token.

A dead refresh token — the token endpoint answering 400/401/403, which no retry can clear —
records `status = 'action_required'` for every collection, fails the first no-progress run,
and then *skips* later ticks for that same rejected fingerprint so one dead credential cannot
generate hundreds of identical red runs. It stays `attention` on `/pipelines` until a real
success clears it, so an unchanged `action_required` row is an active incident, not a quiet
pipeline:

```bash
pdw sql -q "is WHOOP authentication healthy" \
  "SELECT pipeline, status, last_write_at, last_run_at, last_error
   FROM marts_ops.pipeline_health WHERE pipeline = 'whoop'"
```

Repair it by re-running the OAuth flow from a terminal with production database access:
`uv run personal-data-warehouse-whoop-auth --install` (add `--manual --no-browser` when the
browser is on another machine). The next tick sees the new fingerprint and self-heals with no
deployment restart. Never paste the callback URL, authorization code, or token into chat,
logs, or a commit. Full runbook, including the cross-host reverse-tunnel procedure:
[`docs/whoop-oauth-operations.md`](docs/whoop-oauth-operations.md).

## WHOOP private API (health, high resolution)

`base_whoop` is the *public* developer API, and it is summary-grain: one row per cycle,
sleep, recovery and workout, with **no time series at all**. Per-6-second heart rate, the
sleep hypnogram, the journal, and the trend metrics (VO2 max, weight, body composition,
steps) have no public endpoint whatsoever. Source `whoop_private` is the second WHOOP
source that fills that in by calling the endpoints `app.whoop.com` itself calls. Full
reconnaissance, including the dead ends nobody should re-walk:
[`docs/whoop-private-api.md`](docs/whoop-private-api.md).

**It is a separate pipeline from `whoop`, on purpose.** It has its own credential and its
own cadence, so `marts_ops.pipeline_health` reports `whoop` and `whoop_private`
independently and one of them dying is never hidden by the other still writing.

### SQL starting points

```sql
-- one heart rate per second, the strap's first and WHOOP's where it has none
SELECT sample_at, heart_rate, source FROM marts_health.heart_rate_seconds
WHERE sample_at >= now() - interval '1 day' ORDER BY sample_at;

-- WHOOP's own series, one reading every six seconds
SELECT sample_at, heart_rate FROM base_whoop_private.heart_rate_samples
WHERE sample_at >= now() - interval '1 day' ORDER BY sample_at;

-- the readings inside one workout, offset from its start
SELECT elapsed_seconds, heart_rate FROM marts_health.workout_heart_rate_samples
WHERE workout_id = '<id>' ORDER BY sample_at;

-- last night's hypnogram
SELECT stage, started_at, ended_at FROM base_whoop_private.sleep_events
ORDER BY started_at DESC LIMIT 50;
```

| relation | what it holds |
| --- | --- |
| `base_whoop_private.heart_rate_samples` | continuous heart rate at 6s, every hour of every day (`step` 6/60/600 are the only values the API accepts; 6 is the only one stored) |
| `marts_health.workout_heart_rate_samples` | that same series (`source = 'whoop_cloud'`) and OpenWhoop's 1 Hz series (`'openwhoop'`) joined to each workout's own bounds, with `elapsed_seconds` |
| `marts_health.heart_rate_samples` | both heart-rate series, one row per reading per `source`, never merged (see [OpenWhoop](#openwhoop-the-phones-own-strap-readings-a-third-source)) |
| `marts_health.heart_rate_seconds` | one row and one value per second: the strap's reading, else WHOOP's (see [One-second heart rate](#one-second-heart-rate)) |
| `base_whoop_private.heart_rate_seconds`, `.heart_rate_second_hours` | WHOOP's one-second readings where the strap has none, and the ledger of hours asked for |
| `base_whoop_private.sleep_events` | the hypnogram: one row per LIGHT / REM / SWS / DISTURBANCES stage. A nap's `activity_id` is in `base_whoop.sleeps` only |
| `base_whoop_private.journal_entries` | the journal answers Zach typed (timeline adapter `whoop_private_journal`) |
| `base_whoop_private.healthspan_weeks` | one row per weekly Healthspan update: WHOOP Age, chronological age, Pace of Aging (adapter `whoop_private_healthspan`) |
| `base_whoop_private.healthspan_contributors` | per week, each contributor's 6-month and 30-day value, years of impact, range bar, younger threshold and WHOOP's guidance |
| `base_whoop_private.lab_results` | Advanced Labs, one row per (test, biomarker), with range bands and WHOOP's explanation |
| `base_whoop_private.coach_messages` | every WHOOP Coach chat message (adapter `whoop_private_coach`) |
| `base_whoop_private.cycles`, `.sleeps`, `.recoveries`, `.workouts` | high-resolution copies of the public rows (strain components, sleep debt, HRV/RHR components, zone durations, GPS) |
| `base_whoop_private.sports` | the 204-sport catalog resolving a workout's `sport_id` |
| `base_whoop_private.documents` | Tier-2 raw UI payloads kept as `raw_json`, keyed `(kind, doc_key)`: `trend`, `stress`, `cardio_details`, `sleep_deep_dive`, `strain_deep_dive`, `behavior_impact`, `health_monitor`, `health_tab`, plus the raw screens behind the Healthspan, labs and coach tables (`healthspan`, `healthspan_bloodwork_insights`, `achievements`, `weekly_plan`, `advanced_labs*`) |
| `marts_health.strain_contributors` | steps, HR-zone hours (1-3, 4-5) and strength hours per day since the first cycle, each with WHOOP's 30-day average, read from `strain_deep_dive`. `trend_points` has steps too, but starts later until its backfill has run |
| `marts_health.behavior_impacts`, `.behavior_impact_days` | WHOOP's impact of each journal behavior on recovery (daily snapshots of kind `behavior_impact_summary`), and the behaviors named on each day's card |
| `marts_health.heart_rate_zones` | bpm limits of zones 0-5, daily snapshots |
| `base_whoop_private.stress_samples` | per-minute Stress Monitor series (`0.0`–`3.0`, `LOW`/`MEDIUM`/`HIGH`) materialized from `documents` (`kind = 'stress'`) with reconstructed UTC timestamps; read `marts_health.stress_samples` |
| `ops.whoop_private_sync_state` | per-collection watermark, status and error, one `early_refresh:` row per published login, and `last_renewal` |
| `private.whoop_private_sessions` | the credential |

**The Strain Coach target lives in `documents`, and it is not in strain units.**
`kind = 'strain_deep_dive'` (one row per day) carries WHOOP's recommended strain in its
`SCORE_GAUGE` item as `score_target`, with the optimal band as
`lower_optimal_percentage` / `higher_optimal_percentage`. All three are **gauge
fractions: multiply by 21**. The scale is linear, so `gauge_fill_percentage * 21`
reproduces the displayed strain and is the check that the fields still mean what they
did. Two sibling kinds landed with it: `behavior_impact` (one row per day — WHOOP's own
attribution of yesterday's journal behaviors to today's recovery, which nothing else in
the warehouse can reconstruct) and `health_tab` (one current row under
`doc_key = 'current'` — WHOOP Age, Pace of Aging, Health Monitor statuses). Every day-keyed
kind — those two plus `stress` and `sleep_deep_dive` — is walked backwards to the
account's first cycle, bounded by `WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN`;
**the documents table is the cursor**, so an interrupted backfill resumes with no
watermark to repair. A stored day counts once it is settled, meaning last fetched on or
after its final day in the `WHOOP_PRIVATE_DOCUMENTS_LOOKBACK_DAYS` window; the days an
outage froze half-finished are read once more. An empty answer (`{}`, null, or nothing but
nulls) never replaces a stored day document; the stored one is kept under the new
`synced_at`, so the day counts as asked. With nothing stored yet, the empty answer is
stored for the same reason. That budget is set by bytes, not by the rate limit: a recent
`stress` day is ~1.7 MB and `sleep_deep_dive` ~935 KB, against ~5 KB and 326 bytes for
the other two, so lower it (not the kind list) if the pull ever needs to be lighter. Those
are *wire* bytes and they overstate the disk by ~13x: the walk finished at the
first cycle with every day of each kind stored in a 75 MB table.

**Added 2026-12-24**, after an audit of everything WHOOP's cloud serves (results and dead
ends in [`docs/whoop-private-api.md`](../whoop-private-api.md#what-else-was-tested-on-2026-12-24)):

- Three daily snapshots, stored after the older kinds so a retired endpoint costs none of them:
  `behavior_impact_summary`, `heart_rate_zones` and `coach_context` (what WHOOP's coach
  remembers; raw only). WHOOP serves no past copy, so their history starts here.
- `nap_sleep_events`: the stages of naps that only the public feed has, written to
  `sleep_events`. The document is the cursor; each nap is asked once.
- Older trend charts, one five-month step per metric and run, until they reach the first cycle.
- `document_substance` ranks a `behavior_impact` card without behaviors below one that has
  them, because WHOOP empties yesterday's card.

**The GPS route is `cardio_details`, keyed by workout, and its sweep is cursored by the
same table.** `kind = 'cardio_details'` (one row per `activity_id`) carries the workout's
`map` — `gps_coordinates` as a lat/lng point list (a short run is over a thousand points), plus
display-string `gps_metrics` — and `base_whoop_private.workouts.gps_data_json` carries only
the distance/elevation summary. Most workouts have no `map` because WHOOP had no phone GPS
for them, not because the pull skipped
them. Each run asks for the workouts it just pulled first and then spends what is left of
`WHOOP_PRIVATE_MAX_WORKOUT_REQUESTS` (25) on stored workouts with no document at all,
newest first. Until 2026-08-27 only the run's own newest-25 window was ever asked, so a
workout that landed late — backdated, edited, or restated by a later cycles pull — fell
out of the window and was never fetched.

**Heart rate is one series at one grain, and it covers every hour, not just
workouts.** Until 2026-08-26 it was minute-grain all day plus a six-second copy
scoped to workouts, in a second table. The private API in fact serves true
six-second heart rate for **any** window — verified against the live API that day
at one, sixty and two hundred and forty days back — so the workout scoping was
buying nothing but a duplicate of the same readings, and that
workout-scoped table was retired (dropped in place by `ensure_whoop_private_tables`;
`marts_health.workout_heart_rate_samples` is the replacement, and it is a view). It is 14,400 rows a
day and ~5.2M a year, which is the trade that was made deliberately: storage is
recoverable, an unrecorded resolution is not.

**Changing the grain re-walks the history, by itself.**
`ops.whoop_private_sync_state.collection_signature` records what a collection's
rows depend on beyond the window they cover, exactly as `adapter_signature` does
for a timeline adapter. A cursor alone cannot express this: heart rate had
already walked back past the account's first cycle, so it was *finished*, and
resuming it would have left every historic row at the old grain forever. A run
that reads a different signature starts that collection's backfill again from
now — no `force_full_sync`, no operator who has to know. The walk is bounded by
`WHOOP_PRIVATE_HEART_RATE_CHUNKS_PER_RUN` (48 six-hour chunks, twelve days a
run), so a year of history is ~30 runs. Because `metrics-service` aligns its 6s
grid phase to each request's `start` timestamp, overlapping incremental fetches
return phase-shifted timestamps that do not collide on `(account, sample_at)`.
Each non-empty slice therefore deletes all stored rows in `[slice.start,
slice.end)` and inserts the new rows (clamped to `[slice.start, slice.end)`) in
one transaction: only one grid ever survives in the slice, PostgreSQL MVCC
keeps concurrent readers from seeing an intermediate empty state before commit,
and an empty or failed API response skips the replace so stored readings are
never wiped.

**The backfill floor is the account's first cycle, not `full_sync_start`.** A
member has no heart rate before they had a WHOOP. Left at the configured floor
the walk spends ten years of runs asking for windows that cannot contain a
reading — production had walked months past the account's first cycle.

**After an outage, each collection goes back for what it missed.** A regular run reads only
the last hours or days, so an outage longer than that used to leave a permanent hole.
`ops.whoop_private_sync_state.covered_until` is how far forward a collection has been read
(`watermark_updated_at` is the other end, how far back the history walk has come). Only a
run that read its whole window moves it; a failed, rejected or rate-limited run keeps the
old value. When it is more than an hour old (`WHOOP_PRIVATE_OUTAGE_AFTER`), the run also
reads a catch-up step (`plan_catch_up`): from the mark less the normal lookback, oldest
first, at most one backfill budget a run (twelve days of heart rate, fourteen of cycles,
seven of journal). A run that dies repeats at most its own step. Each step is read once,
empty or not, so days with the strap off are not asked for again. A run inside the hour
makes no extra request. Sleep events follow the cycles' mark, because a hypnogram can only
be asked for a sleep that is stored. Per-workout documents need no mark: they are asked
for every stored workout that has none.

A database from before the column gets its mark once, from the data: the last heart-rate
reading before the first gap of a day or more in the last sixty days, or the newest reading
(`_seed_whoop_private_covered_until`). **What an outage does lose** is the snapshot kinds
WHOOP serves no past copy of: `health_tab`, `strength_prs`, `weekly_plan` and
`achievements` have no row for those days.

**A hole is reported by day, not only by the newest row.** The `whoop_private` row of
`marts_ops.source_upstream_health` also compares the last sixty days with the public feed:
every UTC day with a scored cycle in `base_whoop.cycles` needs a private cycle and heart
rate, and every night in `base_whoop.sleeps` a private night (naps are left out, because the
private feed never carried them all). A missing day reads `failing` once it is a day old, and
`status_reason` names the kind and the days. A day with the strap off has no scored cycle in
the public feed either, so it is not a gap. A day WHOOP answered with nothing when the
catch-up asked again is recorded in `ops.whoop_private_unserved_days` (account, kind, day,
`asked_at`): it no longer colours the status and stays named in `status_reason`. Any other
gap stops being reported when it leaves the sixty days.

**Only tables with no public equivalent reach `timeline.events`**, all under source
`whoop_private`. They are the journal (`whoop_private_journal`, priority `self`, because
Zach opened the app and answered the question himself) and the weekly Healthspan update
(`whoop_private_healthspan`, `noise`, health telemetry like the cycle scores). WHOOP Coach
messages are the third (`whoop_private_coach`): what Zach typed is `self`, the coach's
replies are `background`, as in agent sessions. The private
cycles/sleeps/recoveries/workouts are classified `detail` of the `base_whoop` row they
duplicate: those events are already on the timeline through the four public adapters, and
an adapter over the private copies would emit a duplicate of every health event onto a
43M-row table. Read a health *event* from `timeline.events`, then
drill into `base_whoop_private.*` for the resolution the public row does not carry.

### One-second heart rate

Added 2026-12-24. WHOOP stores a reading a second and its `step=6` endpoint can be made to
give all of them ([how](../whoop-private-api.md#real-one-second-heart-rate)). `_sync_heart_rate_seconds`
rebuilds them for every hour the strap's own series does not hold: the whole history before
the strap feed, and since then the hours with holes.

- **Which hours.** One rule for both: an hour is due once it is 24 h old (the strap delivers
  late after a disconnection) and the strap lacks any of its 3,600 seconds.
  Newest first, down to the first cycle. There is no standing one-second sync.
- **The ledger is the cursor.** `base_whoop_private.heart_rate_second_hours` gets a row, in the
  same transaction as the hour's readings. `complete = 1` means every absent second is proven
  to be WHOOP's own hole; `requests = 0` beside it means the strap held all 3,600 seconds. An hour that
  could not be proven, or that came back empty although the six-second series has readings, is
  asked for again eight days later. To fetch an hour again, delete its ledger row.
- **It cannot hurt the regular sync.** It runs after every collection succeeded, in the same
  run and with the same login. It sends one request a second (300 in five minutes, and it waits
  while the run's own total is at 450), stops two minutes before the next quarter-hour tick,
  and never refreshes the login: a token due for refresh ends it until the next run.
- **It stops by itself.** A 401 or 429 sets its `ops.whoop_private_sync_state` row
  (`heart_rate_seconds`) to `paused` and it asks for nothing for six hours. Another failure
  reads `retrying`: after a failed answer the hour is recorded as not proven and the next run
  goes on behind it; after a database error nothing of the hour is stored and it stays due.
  Neither fails the run or colours the pipeline; `error` says what happened.
- **Pause it** with `WHOOP_PRIVATE_HEART_RATE_SECONDS_REQUESTS_PER_RUN=0` on the Dagster
  deployment (default 600). Unset it to resume where it stopped.
- **Storage.** `heart_rate_seconds` is three columns and one index led by the time, about 120
  bytes a second against 246 for the six-second table's shape, which carries a JSON copy and
  two more indexes. An array per hour is 100 times smaller, but Postgres cannot turn a filter on
  the second into one on the hour, so every ordinary time-range query would unpack all history.
- **Existing readers are unchanged.** `base_whoop_private.heart_rate_samples`,
  `marts_health.heart_rate_samples` and `marts_health.workout_heart_rate_samples` still hold the
  six-second series under `source = 'whoop_cloud'` with `step_seconds = 6`.

```sql
-- how far the backfill has come, and hours it could not prove
SELECT count(*) AS hours, min(hour_at), sum(seconds), sum(requests),
       count(*) FILTER (WHERE complete = 0) AS unproven
FROM base_whoop_private.heart_rate_second_hours;
```

### Auth: a captured browser session, not OAuth

MFA is mandatory on this account, so there is no unattended password grant and no login to
implement. The web app's session is captured from ordinary Chrome cookies on `.whoop.com`
(the same Safe Storage keychain machinery the ChatGPT capture uses,
`app/internal/browsersessions/chromium`) and published to the
warehouse, exactly like the ChatGPT session:

- `whoop-auth-token` — the bearer, an AWS Cognito JWT, **24 hours**.
- `whoop-auth-refresh-token` — opaque, **30 days**. A refresh may return a new one;
  when it does not, the old one keeps its expiry.

The refresh goes to `POST /auth-service/v3/whoop/` as an AWS Cognito `InitiateAuth` call,
with the body WHOOP's web login library sends ([request shape](../whoop-private-api.md)). Rotations are persisted
under the same advisory lock the public WHOOP credential uses; three production incidents
came from treating a rotating credential casually.

PDW moves `refresh_expires_at` to 30 days ahead on each new refresh token, but Cognito's
rotation does not extend the original window, so the login can end before that date.

**Whether a new login can be renewed shows on `/pipelines` within 30 minutes.** The first
sync tries one early refresh. If WHOOP refuses it, `whoop_private` reads `attention` with the
time the feed will stop, and once it has stopped the row says so. The exact check, how the row is judged
and what WHOOP's own web login does: [renewing the private WHOOP login](../whoop-login-renewal.md).

The try's row in `ops.whoop_private_sync_state` has an empty `account` and the collection
`early_refresh:<sha256 of the refresh token>`, and is written before the request. So a
crash, a retry or a publish of the same login under another account label never causes a
second one. `status` says how it went: `ok` (`last_sync_type` says whether a new refresh
token came back), `refused_while_fresh` (`error` holds WHOOP's answer), `unanswered`, or
`started` when the run died in it. After a refusal the sync goes on with the access token
until its normal refresh time, and only a refusal then ends the feed. The one
exception is WHOOP answering 401 to that access token before it expires.

A rejected login leaves `ops.whoop_private_sync_state` in `action_required`. Repair it from
the Mac whose Chrome holds the whoop.com login:

```bash
pdw whoop publish-session          # add --dry-run to verify cookie decryption first
```

### Unit traps

- **`hrv_rmssd` is in SECONDS here.** The public API's `base_whoop.recoveries.hrv_rmssd_milli`
  is milliseconds. Mixing the two is a 1000x error, so the private table stores
  `hrv_rmssd_seconds` *and* a derived milliseconds column rather than one ambiguous name.
- **`during`, `days` and `optimal_sleep_times` are PostgreSQL range notation**
  (`['start','end')`). Parse the bounds; do not cast the string to a timestamp.
- Day boundaries are user-local — take `timezone_offset` from the bootstrap response first.
  It arrives as `-0400`, **without a colon**; until 2026-10-11 the parser accepted only
  `-04:00`, so every "local" day in this source was really the UTC day and coach chats
  landed four hours early. Coach conversations are re-dated from the list every run,
  which corrected the stored ones.
- The cycle carries `predicted_end` + `data_state`, which is a cleaner in-progress signal
  than the warehouse's epoch sentinel.
- Rate limits are 2,000 per 5 minutes and 144,000 per day (~20x the public API), so a
  backfill is not limit-constrained.

### Healthspan, Advanced Labs and the WHOOP Coach

Added 2026-10-11, so an agent can answer "how do I reduce my WHOOP Age?" and
other detailed Healthspan questions. Before this, the warehouse held only the Health tab's
current hero number. None of these screens exists in the web app. The paths came from the
Android app's string table, and each was confirmed with a read-only GET (full list in
[`docs/whoop-private-api.md`](../whoop-private-api.md#healthspan-labs-and-the-coach)).
Three collections in `ops.whoop_private_sync_state` carry them, so a restyle fails one of
them by name on `/pipelines` without stopping the rest.

- **`healthspan`** fetches the current week every run. It then walks history newest-first
  along WHOOP's own chain: each week's payload names the previous week, and the first week
  (when calibration ended) need not start on a Sunday. The
  limit is 12 weeks a run. `healthspan_weeks` is the cursor, and every week is kept, not
  just "current". It also stores the three "Dive into the impact" screens, the Healthspan
  achievements hub and the weekly plan as raw documents.
- **`labs`** runs at most once a day (~50 requests). It fetches every test, every
  biomarker's detail (range bands, explanation) and its full recording history. The
  `advanced_labs_tests` document is written last and is the daily cursor.
- **`coach`** reads the chat history. Every page runs from its offset to the END, so page
  one is the whole list; the walk stops when a page brings no new ids. The five newest
  conversations are re-read every run, and up to 50 never-stored ones are fetched per run.
  Messages carry no timestamp. `conversation_started_at` comes from the list's day header,
  which has no year (the year is inferred from the weekday), plus the clock time in an
  untitled chat's title. `started_at_precision` says which.
- **`health_monitor`** is a day-keyed document, backfilled to the first cycle like the
  others.

**These are typed tables over UI payloads, against this source's usual rule.** The
questions need numbers an agent can sort, so the parsers (`whoop_private_healthspan.py`)
raise `HealthspanShapeError` on a payload they cannot read. A week that parses to zero
contributors fails the collection; it is never written empty. The raw payload is always
stored beside the typed rows.

Traps the marts translate:

- `years_difference` is WHOOP's sign: **negative is younger**. The mart exposes
  `years_younger` (positive is younger).
- `7:30` with unit `h` is 7 h 30 min. It is stored as 7.5 hours, not 7.30.
- A contributor with no data (lean body mass with no scan) and a biomarker with no optimal
  band are stored as 0 beside a `has_*` flag, because warehouse floats are NOT NULL. The
  marts turn them into NULL.
- `younger_threshold` is read from WHOOP's ten-division range bar, as the boundary between
  its OLDER and YOUNGER divisions. RHR's bar runs the other way (lower is younger). The bar
  is drawn evenly across its labels, so the threshold is approximate.
- WHOOP scores the **6-month** average. The 30-day value shows direction only.

Worked queries are in the agent guide (`pdw readme health`, "Healthspan").

### Strength Trainer, day-keyed snapshots, and the document views

Added 2026-10-14, at Zach's request ("build 1 to 3" in the zrl-bot WHOOP thread).

- **Strength Trainer** (`weightlifting-service`, see
  [`docs/whoop-private-api.md`](../whoop-private-api.md#strength-trainer)). Every workout
  is asked once for `strength_workout`, by the same rule and per-run budget as
  `cardio_details` (`WORKOUT_DOCUMENT_KINDS`): a strength log can be linked to a cardio
  workout, so sport is not a filter. A 404 is stored as `{}` and never re-asked. PRs are
  `strength_prs`, one per day.
- **Snapshots keep history.** `health_tab`, `weekly_plan`, `achievements`
  (`HEALTHSPAN:<day>`) and `strength_prs` are kept once per local day; `trend` once per
  local month (`<metric>:<YYYY-MM>`), because a trend payload is ~130 KB and already holds
  six months of points. Until then each was one row overwritten every run.
  `_rekey_whoop_private_snapshot_documents` moved the old rows onto the new keys; the labs
  `current` rows are cursors, not snapshots, and keep their key.
- **Views over the documents**, so nobody walks the JSON: `marts_health.strength_sets`
  (with the workout's cardio and muscular strain, their percent shares and the muscular
  intensity; WHOOP's rest and active seconds are always 0, so they stay raw),
  `strength_prs`, `strain_targets`, `health_monitor`, `stress_days`, `stress_samples`,
  `trend_points`, `workout_routes`, `weekly_plan` and `weekly_plan_results`
  (`_ensure_whoop_document_marts_views`). Most are plain
  views over `base_whoop_private.documents` so a restyle makes a column NULL instead of
  failing the sync, and every array goes through a type guard so a reshaped payload yields
  no rows rather than an error. `trend_points` infers each point's year from its snapshot
  date (labels are `TUE, OCT 13`) and prefers the newest snapshot for a day. Measured on
  production 2026-10-14, the heaviest plain view (`stress_days`, hundreds of 1.6 MB payloads)
  reads in about a second.
- **The Weekly Plan (`marts_health.weekly_plan`, `marts_health.weekly_plan_results`).**
  Added 2026-12-01. The plan is a weekly set of goals: hours of sleep a night, minutes in HR
  zones 4-5 a week, and days of strain and recovery activities. Each day's
  `weekly_plan` document is the plan screen as of that day; weeks run Monday to Sunday
  (`date_trunc('week', doc_key::date)` matched `plan.date_picker.current_date_range_display`
  on every doc checked). The layout the views read:
  - `plan.goal_section[]` has one section per goal (`id` `SLEEP_HOURS`,
    `HR_ZONES_FOUR_TO_FIVE`, `ACTIVITIES`), each with `goal_cards[].content`. The activities
    section holds two cards, `content.id` `ACTIVITIES_ANY_STRAIN` and
    `ACTIVITIES_ANY_RECOVERY`, so `goal_id` is the card `id` when present, else the section's.
  - Sleep: the card `title` is the target (`H:MM+ Hours`), `progress_display` this week's
    average per night (`h:mm`). Per-night bars are under `graph.plots[].plot.bar_groups[]`,
    not in the view.
  - HR zones 4-5: `progress_breakdown.total_progress_steps` is the target in **ms**, and
    `current_progress_steps` is **capped at the target** (it equals
    `total_progress_steps` on any week over 100%). `progress_seconds` is the uncapped
    `progress_display` percent (`NNN%`, floored) times the target, so it can sit up to 1% of
    the target below the true time. `upper_left_display` (`h:mm:ss`) is WHOOP's exact
    uncapped elapsed time and is exposed as `elapsed_seconds` (NULL for other goals); compare
    against it when seconds matter, and `progress_seconds` falls back to it when the percent
    does not parse.
    `circular_progress_indicator.current_progress_percentage.percentage` is capped at 100
    too.
  - Activities: `progress_display` is `done/target` (`n/m`, never capped), `goal_days` the
    target, `days[].style` the per-day state.
  - `checkmark_style = 'ENABLED'` is `goal_met`. Sleep is only checked on the week's last
    day, when the average is final; HR and activities check as soon as they pass.
  - `plan.header_items[]` (`CURRENT_PLAN_TILE`) carries the plan's name and `plan_id`. The
    `plan_id` is **per week** (a new id every week as of 2026-12-01).
  - `summary` is WHOOP's verdict on the **previous** week, present on Monday to Thursday
    docs only and a JSON `null` (not an absent key) otherwise. Its `plan_id` is the judged
    week's, and its three items (`H:MM+ Hours of Sleep`, `N Minutes in HR Zones 4-5`,
    `Activity Goals`) carry `progress_display` and `style` `COMPLETE`/`MISSED`. The HR item
    is `h:mm`, truncated to the minute; `Activity Goals` is activity goals met of goals
    (`n/2`), not days. `weekly_plan_results` takes the newest doc of the following week with
    items, and maps titles to `goal_id` (`ACTIVITIES` for the combined item; NULL for a title
    it does not know).
  - **Checked against production 2026-12-01** (every `weekly_plan` doc since the
    2026-10-14 rekey): every judged week with snapshots (all but the first verdict, which
    judges the week before the rekey) agrees with that week's latest snapshot: sleep
    seconds equal, HR `elapsed_seconds` equal to the minute, the HR status equal to `goal_met`, the
    sleep status equal to average >= target, and `Activity Goals` equal to the count of activity goals met. The
    summary never changed between the Monday and Thursday docs of a week. Both views read
    in under 0.1 s.
- **Per-minute stress (`marts_health.stress_samples` over `base_whoop_private.stress_samples`).**
  Unnesting `extended24_hour_graph` across hundreds of ~1.7 MB `stress` documents hits the
  read statement timeout, so `base_whoop_private.stress_samples` materializes the per-minute
  series (`whoop_private_stress.py`) in the same transaction whenever a `stress` document with
  a readable graph is stored (`DELETE` for `(account, doc_key)` then `INSERT ... ON CONFLICT DO
  NOTHING`, so an in-progress day's rolling 24-hour overlap never steals yesterday's rows).
  An answer without a readable graph replaces neither the samples nor a stored document that
  has one;
  `uv run personal-data-warehouse-whoop-stress-backfill` (or
  `uv run python -m personal_data_warehouse.whoop_private_stress`) rebuilds it idempotently
  from stored documents with zero API calls.
  - **Timestamp reconstruction:** each point carries only a local clock label (`"3:27 PM"`,
    no date) and a normalized `position_x` in `[0, 1]`. The anchor is the
    `stressScoreTimestamp` query parameter on top-level `typeform_url`, parsed as UTC and
    truncated to the minute (matching the last point's minute). Per-document
    `utc_offset_minutes` is `last_label - anchor_utc` wrapped modulo 24 h into
    `(-11 h, +13 h]` (keeping Hawaii `-10 h` and New Zealand summer `+13 h`; a 24 h clock
    modulo cannot distinguish a 26 h `-12..+14 h` span). Points are sorted by `position_x` and walked backwards from the
    anchor, subtracting `(next_label - curr_label) mod 1440` minutes; on DST transitions
    (`1:59 AM -> 3:00 AM` or `1:59 AM -> 1:00 AM`) or mid-day timezone shifts,
    `minutes_per_px` (median 1-minute `dx`) adjusts `delta_min` by the nearest multiple of
    60 minutes so the span matches true elapsed UTC time. Repeated minute labels (~135/day)
    keep the minute-truncated `sample_at` and are ordered by `point_index` (`0, 1, ...`).
    Docs missing `typeform_url`/anchor, `extended24_hour_graph`, or with unparseable labels
    yield zero rows and log a warning rather than guessing. The per-minute series starts
    after the account's first cycle because the earliest stored stress documents
    have empty graphs (`no_points`).
  - **Agreement with `marts_health.stress_days`:** total covered hours match within minutes,
    but `extended24_hour_graph` smooths the plotted line slightly toward `MEDIUM` (and
    occasionally labels `2.0` as `MEDIUM`), so a completed day's `level = 'HIGH'` sum can
    sit ~0.1–0.4 h below `stress_days.high_hours`; on an in-progress day,
    `extended24_hour_graph` is a rolling ~24 h window while `stress_days` (`TOTAL DAY`)
    covers only the current cycle so far.

## OpenWhoop (the phone's own strap readings, a third source)

`base_openwhoop` is a third WHOOP source, beside the two cloud APIs above. The OpenWhoop app
on the Pixel (`com.zachlatta.whoop`, built from the sysadmin repo's `scripts/pixel-whoop`)
reads the strap over Bluetooth itself, so it has what WHOOP's cloud never exposes: heart rate
about once a second and every beat-to-beat (RR) interval the strap sends. Its day and
activity numbers are the **app's own local estimates**, computed on the phone from that
heart rate. They are not WHOOP's strain, recovery or sleep scores and have not been checked
against them, so they are **not** conformed into `marts_health`. That waits on a validation
against WHOOP. The heart rate itself was checked (below) and **is** conformed. `base_whoop`
and `base_whoop_private` are unchanged by this source.

| relation | grain | notes |
| --- | --- | --- |
| `base_openwhoop.hr_samples` | one row per sample, PK `(account, device, sample_at)` | `bpm`, `rr_intervals_ms` (`double precision[]`, ms, in the order the strap sent them: the app's `rrIntervalsCsv`, else its single `rrMs`, else empty), `source` (`ble`; `ble_v0` = pre-2026-11-30 decoder, invalid) |
| `base_openwhoop.daily_cycles` | one row per day the app scored, PK `(account, device, cycle_id)` | strain, recovery, RHR (`resting_heart_rate_bpm`), `hrv_ms`, sleep stage minutes, SpO2, skin temperature, kJ; `source = 'pdw'` is a WHOOP cloud row the app copied from PDW, not an estimate |
| `base_openwhoop.activities` | one row per activity, PK `(account, device, activity_id)` | detected (`source = 'local'`, id `auto-<startMs>`), logged (`manual`) or copied from WHOOP (`pdw`); minutes per HR zone `zone0_minutes`..`zone5_minutes` |
| `base_openwhoop.raw_ble_frames` | one row per strap frame the app did not turn into heart rate, PK `(account, device, received_at, phone_row_id)` | `received_at` (phone clock), `strap_time` (strap clock, **NULL** unless `parsed_as = 'historical'`), `characteristic` (first 8 hex of the GATT UUID, `fd4b0005`), `packet_type`, `command_or_event`, `parsed_as`, `payload` (`bytea`, the frame's inner payload, raw), `payload_bytes`. From app Room schema 4 (2026-12-02) |
| `base_openwhoop.strap_events` | one row per strap or link event, PK `(account, device, event_at, phone_row_id)` | `type`: `wrist_on`, `wrist_off`, `battery` (`value` = percent, `detail` = `strap_event`, `command_response` or `battery_service`), `connected` / `disconnected` (`detail` = strap address or reason), `gatt_op_timeout`, `bt_off`, `bt_on`; `value` **NULL** when the event has no number |

### Raw frames and strap events (Room schema 4)

App v4 keeps every frame the strap sends that it does not turn into heart rate, so the
sensor data is not thrown away. `marts_health.strap_sensor_samples` decodes the proven fields
of the history records ([below](#the-straps-history-record-field-by-field)); the rest stays
raw. `parsed_as` is the app's routing of the frame:

- `historical` — a history record (on `fd4b0005`, packet type 47, 112 bytes): one per second,
  carrying its own timestamp in `strap_time`. After a history pull, `strap_time` can be hours
  older than `received_at`.
- `unknown` — any other frame ([what each one is](#the-other-frames)), and the few history
  records whose heart-rate byte the app refused, in the first seconds back on the wrist.
- `event` — a strap event frame. (`realtime` is reserved by the app and not written.)

**The phone keeps raw frames for 14 days** (`StrapDataRecorder.kt` prunes older ones at most
hourly); PDW is the only long-term copy, so an uploader outage longer than that loses frames
for good. That is about 110k frames and 12 MB of payload a day. `strap_events` is not pruned.

`strap_time` and `value` are the two **explicit exceptions** to "absence is the epoch, not
NULL" (AGENTS.md): a NULL `strap_time` means the frame is not a historical record, and a NULL
`value` means the event carries no number. The epoch or 0 would read as a real strap time or
a 0% battery. They are listed in `NULLABLE_COLUMNS_BY_TABLE` in `postgres.py`, the only
TableSpec columns that may be NULL. The key leads with the time, not the phone's row id,
because Room's autoincrement restarts if the app's database is ever recreated.

**Rows before 2026-11-30 are not heart rate.** The app's WHOOP 5.0 decoder read the wrong
bytes until sysadmin commit `f960484` (2026-11-30): realtime `bpm` was a byte of the packet's
timestamp (107 for most of 2026-11-28..30) and history drains were stamped with their arrival
time, so its strain, activities and cycles from then are wrong too. App v3 marks those rows
`source = 'ble_v0'` (`hr_samples`) and `'local_v0'` (`daily_cycles`, `activities`); skip both.
Only `source = 'ble'` rows written by the fixed app are 1 Hz heart rate (checked against
`base_whoop_private.heart_rate_samples`: MAE 0.5 bpm). See the sysadmin repo's
`pichu/2026-11-30-openwhoop-hr-decoding.md`.

### The strap's history record, field by field

Packet type 47 is a history record. **Byte 1 is the layout version, not a sequence number, and
byte 2 is flags, not a command** (`command_or_event` stores it under the app's name). Version
18 (112 bytes) is the once-a-second sensor record; version 26 (76 bytes) is an optical clip.
Offsets are into `payload`; multi-byte values are little-endian.

| offset | type | meaning | confidence |
| --- | --- | --- | --- |
| 0, 1, 2 | u8 | packet type 47; layout version; flags: bit 1 = on the battery pack, bit 7 always set | proven, except bit 7 |
| 3 | u32 | record counter, +1 per record | proven |
| 7, 11 | u32, u16 | Unix seconds; fraction of a second in 1/32768 | proven; likely |
| 14, 15, 16-23 | u8, u8, 4 x u16 | bpm, RR count, RR in ms (already in `hr_samples`) | proven |
| 29 | u8 | a second heart-rate estimate, nearly always within 2 bpm of byte 14 | likely |
| 33 | f32 | movement within the second: near 0 when still. Public decoders call it the largest change between adjacent accelerometer samples, in g | proven as a movement measure, likely as to unit |
| 37, 41, 45 | 3 x f32 | acceleration in g; length 1 at rest; x and y match the `acc_x` and `acc_y` the strap logs. Whether it is the second's average or one instant is not proven (public decoders say average) | proven in g |
| 49 | u16 | step counter: cumulative, restarts at 0 | proven against WHOOP's day totals, except in some high-motion activities that are not walking |
| 55 | u8 | activity class 0, 1, 2 (said to be none, walk, run) | likely |
| 61, 63 | i16 | two more temperatures, apparently tenths of a degree inside the strap | likely, not decoded |
| 65 | i16 | skin temperature in hundredths of a degree Celsius; matches the `skin_temp` the strap logs | proven |
| 67, 69, 71 | 3 x u16 | light-sensor channel settings | likely |
| 73 | u8 | bits 4-5: the strap's own state, 0 awake, 1 still, 2 asleep, 3 up, as its log names them (no sleep stages); other bits unknown | proven |
| 74 | u8 | SpO2 percent when 70-100; other nonzero values are status codes | proven |
| 98-101 | 4 x u8 | light-sensor level and signal strength; 128 at 100 and 101 means none, usual when moving | likely |
| 105 | f32 | signal noise: RR intervals get rarer as it rises | likely |
| 24-28, 32, 51, 53-54, 97 | | vary; meaning unknown | unknown |
| the rest | | constant | unknown |

No byte holds respiration: the ones that follow WHOOP's nightly rate are heart-rate bytes.

**`marts_health.strap_sensor_samples`** exposes the proven ones, one row per strap second:

- `accel_x_g`, `accel_y_g`, `accel_z_g`, `movement`. One reading a second separates rest from
  activity and shows wrist angle; it is too slow to count repetitions, and does not tell
  sleep stages apart.
- `skin_temp_celsius`. WHOOP's nightly figure is the **median** over the sleep, start to end.
  While `on_battery_pack = 1` the pack warms the strap, so leave those rows out.
- `spo2_percentage`. Measured in 30-second bursts while the strap thinks its wearer is asleep,
  otherwise NULL. WHOOP's nightly figure is close to the **mean** over the sleep.
- `step_counter`. Add up the positive differences: a fall is a restart. It counts some
  high-motion activities that are not walking, which WHOOP's day total leaves out.

It is a view, not a table: it takes no disk, has every stored day, and cannot fall behind. A
time range reads `openwhoop_raw_ble_frames_decode_idx`, so a night is quick, but every read
decodes, so **always filter on `sample_at`**. Off the wrist the strap records nothing: a gap is
missing data, not stillness. Only 112-byte version 18 records are decoded, so if a firmware
update changes the layout the view stops at that moment while `raw_ble_frames` keeps filling;
prove the new layout before adding it. This query shows it:

```sql
SELECT get_byte(payload, 1) AS version, payload_bytes, count(*), max(received_at)
FROM base_openwhoop.raw_ble_frames
WHERE packet_type = 47 AND received_at >= now() - interval '1 day' GROUP BY 1, 2;
```

### The other frames

| packet type | what it is |
| --- | --- |
| 47, version 26 | an optical (PPG) clip: 25 samples a second (i32 at 15, then 24 i16 differences from 19), in runs of 40 s about every 20 minutes. A real pulse wave; not decoded |
| 50 | the firmware's text log, cut into pieces of about 50 characters across frames; byte 1 is the sequence, shared with events. Mostly sync progress, with a few sensor readings ([below](#the-strap-log)) |
| 49 | history sync markers: command 1 start of a batch, 2 end, 3 all sent |
| 36 | replies to the commands both apps send: 23 batch confirmed, 22 send history, 34 stored range, 115-118 and 120 settings, 145 hello, 151 battery pack, 3 live heart rate, 10 set clock, 20 stop sync, 106 raw motion on / off, 14 heart-rate broadcast, 83 and 144 firmware image, 155-158 certificate; by public name only: 67 alarm, 141 name |
| 48 | events, Unix seconds at 4: 3 and 63 battery, 7 / 8 charging on / off, 9 / 10 wrist on / off, 14 double tap, 21 / 22 battery pack on / off, 33 / 34 live heart rate on / off, 11 / 12 Bluetooth link up / down, 16 clock set, 25 heart-rate broadcast off, 63 more battery detail, 109 battery pack details, 110 at the end of a sync, 120 wear-detector state report, 123 light-sensor settings changed; by public name only: 1 error, 15 restart, 18 pairing mode, 28 storage ready, 29 strap condition. 61, 62, 112 and 116 come only at a restart and 117 near charging changes; meaning unknown |
| 54 | the battery pack's own events |
| 40 | live heart rate the app refused, because it had no reading yet |

### The strap log

Type 50 frames hold the firmware's own text log. To read it, order the frames by
`received_at, phone_row_id`, take the text from byte 13 up to the closing zero, and join frames
whose byte 1 follows on (event frames use numbers from the same sequence). A line reads
`<boot>, <milliseconds since boot>: <module>: <message>`. **Time a line by its millisecond
clock, not by the frame**: the frame can be a minute later.

The sensor readings in it are the wear detector's diagnostics, printed when it reports its
state (often the same state again), about two in five within a minute of the strap going on
or off: skin temperature (`skin_temp`),
`acc_x` / `acc_y`, infrared and ambient light (`opt_ir_near_m`, `opt_amb_m`) and pulse-signal
figures (`lm_hr_pk_m`, `range_stab`, `hrc`). They are too sparse to be a data series, and
skin temperature and acceleration are already in the one-second records, so nothing reads
them. They are useful as a check of the decoder: `skin_temp`, `acc_x` and `acc_y` agree with
the record of the same second, except while the value is changing fast. The log also names
the sleep states (`SLEEPFLAG`), says when the night's SpO2 is ready, without the number, and
gives the motion sensor's internal rate (`change_apex_odr`).

### Which marts read it

Three `marts_health` views read `base_openwhoop.hr_samples`, all through one allow-list,
`OPENWHOOP_VALID_HR_SOURCES` in `postgres.py` (today `('ble')`). It is an allow-list, not
`source <> 'ble_v0'`, so a new marker an app version invents stays out until someone has
checked its `bpm` against WHOOP's series and added it there.

| view | what it adds |
| --- | --- |
| `marts_health.heart_rate_samples` | both series, `UNION ALL`, one row per reading per `source`: `whoop_cloud` (`step_seconds` 6, `device` and `rr_intervals_ms` NULL) and `openwhoop` (`step_seconds` NULL because the phone's spacing is irregular, ~1 s; `device`; `rr_intervals_ms`, empty when the strap sent no beat). Never deduplicated: the same second can appear once per source, so filter by `source` before averaging. `sample_at` is exposed raw (it is the key and never the epoch) so a time-range filter uses each side's index |
| `marts_health.rr_intervals` | one row per beat, `unnest(rr_intervals_ms) WITH ORDINALITY`: `sample_at` of the heart-rate sample it came with, `beat_index` 1..N in the strap's order, `rr_ms`. No artefact rejection in SQL; the reader judges ectopic beats and dropouts |
| `marts_health.workout_heart_rate_samples` | the phone's rows inside each workout window, beside the cloud rows, distinguished by the appended `source`, `device` and `rr_intervals_ms` columns. The cloud rows and the first nine columns are unchanged |

**`account` differs by source.** The phone uploads under its own configured account name
(`OPENWHOOP_ACCOUNT`), which is not the WHOOP account's string, and nothing in the data
links the two. So `heart_rate_samples` filtered by the WHOOP account sees only the cloud
series, and `workout_heart_rate_samples` joins the phone's rows to a workout **on time
alone**, reporting the workout's account. That is right for one wearer, which this warehouse
has; a second wearer would need an explicit account mapping first.

**Cost.** The workout join is two index range scans: the cloud side on its
`(account, sample_at)` primary key, the phone side on its `(account, device, sample_at)`
primary key, `hr_samples_pkey`, with the allow-list applied as a filter on the rows in the
window. Measured on production 2026-12-01 for one workout, a few milliseconds.

Every table carries `raw_json`: the app's columns the warehouse does not type, normally `{}`.
The uploader reads columns by name, so a column a later app version adds lands there instead
of breaking the read, and a table the app has not created yet is skipped. A column the app
left NULL is stored as 0 (or the epoch for a time), per the warehouse convention, except
`raw_ble_frames.strap_time` and `strap_events.value`, which stay NULL (below). Cycles and
activities change in place on the phone (a day recomputed, an activity relabelled); the
latest upload wins. A row the phone deletes stays in PDW, and so does the history the app
loses. Since sysadmin `cec19bc` (2026-11-29) Room has no destructive fallback: every schema
bump needs a migration, and an unmigrated bump fails instead of wiping the phone's database.

Not on the timeline (`TIMELINE_EXEMPT_BASE_SCHEMAS`): the samples are telemetry, and WHOOP's
own cycles, sleeps and workouts already reach `timeline.events` from `base_whoop`.

- **The uploader.** `pdw ingest openwhoop` (`app/internal/uploaders/openwhoop`), root on the
  phone. It opens `open_whoop.db` read-only (`common.OpenSQLiteReadOnly`) and skips the run
  while its `-wal`/`-shm` are absent, so root never creates them. `hr_samples` is
  incremental: the state file keeps the newest `timestampMs` sent and each run reads again
  from the start of the ten-minute bucket ten minutes before it. The app's "Pull History"
  writes the strap's stored history with its **original, older** timestamps, which no fixed
  overlap catches, so the state also keeps each ten-minute bucket's sample count for the last
  seven days; a bucket whose count changed is read and sent again. The first run (or a lost
  state file) sends the whole database in batches of 10,000 records, saving progress after
  each, so a large first run resumes after the 360 s timeout. `daily_cycles` and `activities`
  are read whole and sent when a row's content hash changed. `strap_events` and
  `raw_ble_frames` are append-only and read incrementally by `timestampMs` / `receivedAtMs`:
  the state keeps each table's newest time sent and each run reads again from ten minutes
  before it (the app writes every 10 s), paging by `(time, id)` so frames sharing a
  millisecond are never split. Their first run sends the whole table, `raw_ble_frames` last
  so its backlog never holds up the rest. A v3 database without them skips them. `payloadHex`
  is sent as the phone stored it and decoded to bytes by the reader. `--dry-run` sends and records
  nothing and prints `hr_samples_hour <UTC hour> <count>` for the last `--reconcile-hours`
  (48) closed hours, to reconcile against the warehouse.
- **The trigger.** The `pdw-openwhoop` Magisk module (`ops/android/pdw-openwhoop/service.sh`)
  runs `bin/openwhoop-upload-android` every 5 minutes after the first unlock. State is
  `/data/misc_ce/0/pdw-openwhoop` (`.env`: `OPENWHOOP_DEVICE`, `OPENWHOOP_ACCOUNT`; pdw's
  config under `config/pdw/`). Heartbeat `openwhoop`. It is assembled like
  `pdw-android-screen-time` (the module dir, the wrapper and `_pdw-upload-lib.sh` in `bin/`,
  a release linux/arm64 `pdw`, a generated `module.prop` and `skip_mount`), without the
  exporter APK.
- **The reader.** `/ingest/openwhoop/batch` writes the shared ingest Drive folder;
  `openwhoop_drive_inbox_sensor` (60 s) runs `openwhoop_drive_ingest`
  (`openwhoop_drive_ingest.py`), up to 50 batches a run.
- **Health.** Pipeline `openwhoop` in `marts_ops.pipeline_health`: the run heartbeat (late
  at 1 h, stale at 3 h) and C11's `marts_ops.source_upstream_health` row `openwhoop`, which
  compares the newest `timestampMs` in the phone's database (posted each run) with
  `max(sample_at)` per device: `late` once a sample the phone holds has been missing for
  20 min, `failing` after 2 h. The app writes samples only while the strap is connected, so
  a strap that is off or charging leaves nothing pending and reads `ok`. `raw_ble_frames`
  and `strap_events` are support tables of the same pipeline row and add no detector of
  their own: they arrive in the same uploader runs as the samples, so the samples' detector
  already catches a stalled uploader, and a second observation would need a second
  `(pipeline, scope)` row in `source_upstream_health`.

```sql
-- RR intervals over one night's sleep, in strap order
SELECT r.sample_at, r.beat_index, r.rr_ms
FROM marts_health.rr_intervals r
JOIN marts_health.sleeps s ON r.sample_at >= s.start_at AND r.sample_at < s.end_at
WHERE s.is_nap = 0 AND s.start_at >= now() - interval '1 day'
ORDER BY r.sample_at, r.beat_index;

-- each night's skin temperature and SpO2 from the strap, the way WHOOP sums them up
SELECT s.end_at, n.*
FROM marts_health.sleeps s
CROSS JOIN LATERAL (
    SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY m.skin_temp_celsius) AS skin_temp_celsius,
           avg(m.spo2_percentage) AS spo2_percentage
    FROM marts_health.strap_sensor_samples m
    WHERE m.sample_at >= s.start_at AND m.sample_at < s.end_at AND m.on_battery_pack = 0
) n
WHERE s.is_nap = 0 AND s.start_at >= now() - interval '7 days' ORDER BY s.end_at;

-- historical records of the last day, oldest strap time first, payload as hex
SELECT strap_time, received_at, payload_bytes, encode(payload, 'hex') AS payload_hex
FROM base_openwhoop.raw_ble_frames
WHERE parsed_as = 'historical' AND strap_time >= now() - interval '1 day'
ORDER BY strap_time LIMIT 100;

-- wear time: wrist on/off and battery over the last week
SELECT event_at, type, value, detail FROM base_openwhoop.strap_events
WHERE type IN ('wrist_on', 'wrist_off', 'battery') AND event_at >= now() - interval '7 days'
ORDER BY event_at;

-- the phone's closed-hour counts (pdw ingest openwhoop --dry-run) against PDW
SELECT date_trunc('hour', sample_at AT TIME ZONE 'UTC') AS hour_utc, count(*)
FROM base_openwhoop.hr_samples
WHERE device = 'pichu' AND sample_at >= now() - interval '48 hours'
GROUP BY 1 ORDER BY 1;
```
