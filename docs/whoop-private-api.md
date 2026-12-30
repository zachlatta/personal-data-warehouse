# The WHOOP private API (source `whoop_private`)

Reconnaissance performed 2026-08-23 against the live account. Everything here was
verified by request, not taken from third-party write-ups; where a public claim was
tested and turned out wrong, that is called out, because those wrong claims are what
a future reader will otherwise find first.

## Why this source exists

The public developer API (`base_whoop`) is summary-grain: one row per cycle, sleep,
recovery and workout. It has **no time series at all**. The private API — the one
`app.whoop.com` itself calls — adds per-6-second heart rate, the sleep hypnogram,
journal entries, and the trend metrics (VO2 max, weight, body composition, steps)
that have no public endpoint whatsoever.

## Authentication: capture the browser's session, never implement the login

MFA is mandatory on this account, so there is no unattended password grant. The web
app stores its session in ordinary Chrome cookies on `.whoop.com`:

| cookie | meaning |
| --- | --- |
| `whoop-auth-token` | the bearer, an AWS Cognito JWT (us-west-2), **24h** |
| `whoop-auth-refresh-token` | opaque, **30 days** |
| `whoop-auth-expiry` | expiry hint, non-numeric |

They decrypt with the same Safe Storage keychain machinery the ChatGPT capture
already uses (`app/internal/browsersessions/chromium`, native Go in the pdw CLI;
`pdw whoop publish-session`), so capture is a solved problem.

**Refresh — the load-bearing detail:**

```
POST https://api.prod.whoop.com/auth-service/v3/whoop/
content-type: application/x-amz-json-1.1
x-amz-target: AWSCognitoIdentityProviderService.InitiateAuth
body: {"AuthFlow": "REFRESH_TOKEN_AUTH",
       "AuthParameters": {"REFRESH_TOKEN": <refresh token>},
       "ClientId": <the web app's public client id>}
→ {"AuthenticationResult": {AccessToken, ExpiresIn, RefreshToken?}}
```

This is AWS Cognito's `InitiateAuth`, sent to WHOOP's own proxy: the request WHOOP's
web login library makes, read from that library's JavaScript. The body matches, and the headers
imitate the web page's script as an experiment. PDW has not yet had a renewal
accepted on v3. There is no `Authorization` header. The client id is in the same
JavaScript; it is not a secret. The comparison field by field, and how to test a new login:
[renewing the private WHOOP login](whoop-login-renewal.md).
When the answer has no `RefreshToken`, the old one stays in use and keeps its expiry;
when it has one, **the sync persists it** and uses it from then on. The sync sets
`refresh_expires_at` to 30 days from any refresh that returns a new token, but Cognito's
refresh-token rotation does not extend the original window: a rotated token lives only
for what is left of it. So the stored date can be too late, and a refusal can come
before it.

A refusal is stored in `ops.whoop_private_sync_state.error` and logged with the HTTP
status, `x-amzn-errortype`, `x-amzn-requestid`, `server`, `via` and a short body, with
tokens, cookies and account ids redacted. A refusal without the `x-amzn-*` headers
may come from a proxy in front of Cognito.

**A newly published login is refreshed once on its first sync**, so a refusal shows in
minutes, not a day later. See
[the rules](agents/health-sources.md#auth-a-captured-browser-session-not-oauth).

The sync first used `POST /auth-service/v2/whoop/refresh`, with the refresh token as the
`Authorization` bearer and `{}` as the body, until WHOOP answered it with 401. A session
that only v2 rejected gets one try on v3.

On v2 the old refresh token still worked immediately after a refresh. Others report that on
v3 it is dead after one use, so persist rotations under the same advisory lock the public
WHOOP credential uses anyway — three production incidents came from treating a
rotating credential casually.

Dead ends, so nobody re-walks them:

- `POST /api-server/oauth/token` — answers `404 api-server path is disabled`. The
  legacy Angular bundle still calls it; that code is dead. This is why published
  password-grant recipes fail.
- `api-7.whoop.com` — no longer resolves (DNS failure).
- Cognito `InitiateAuth` directly — the app client is configured with a secret, so
  `REFRESH_TOKEN_AUTH` fails with `SECRET_HASH was not received`. Refresh must go
  through WHOOP's own auth-service (the v3 path above), which holds that secret.
- `id.whoop.com` — behind a Cloudflare managed challenge (403 "Just a moment").
  `api.prod.whoop.com` is **not**: plain `requests` and Chrome-impersonated TLS
  behave identically there, so no fingerprint impersonation is required.

## Rate limits

`x-ratelimit-limit: 2000, 2000;window=300, 144000;window=86400` — 2,000 per 5
minutes and 144,000 per day, about 20x the public API's 100/min + 10k/day.
Backfill is not limit-constrained, except the one-second heart rate below.

## Two tiers of endpoint, and why the schema treats them differently

**Tier 1 — data APIs.** Stable, data-shaped, safe to map to typed columns.

| endpoint | returns |
| --- | --- |
| `GET /users-service/v2/bootstrap/?accountType=users` | `user_id` (at `$.profile.user_id`), `timezone_offset`, profile, bio_data, membership. Call first. |
| `GET /core-details-bff/v0/cycles/details?id=&startTime=&endTime=&limit=` | per cycle: `cycle`, `recovery`, `sleeps[]`, `workouts[]`, `v2_activities[]` |
| `GET /sleep-service/v1/sleep-events?activityId=` | the hypnogram: `{during, type}`, types `LIGHT`/`REM`/`SWS`/`DISTURBANCES` |
| `GET /metrics-service/v1/metrics/user/{id}?name=heart_rate&start=&end=&step=&order=t` | `{name, start, values:[{time (ms epoch), data (int)}]}` |
| `GET /activities-service/v1/sports/history?countryCode=US` | 204-sport catalog for `sport_id` resolution |
| `GET /journal-service/v2/journals/behaviors/user/{date}` | the behavior catalog (**not** the day's entries, despite the path) |
| `GET /journal-service/v3/journals/drafts/mobile/{date}` | the day's actual journal entries |
| `GET /users-service/v0/users/preference`, `GET /activities-service/v1/user-state` | settings; live sleep/workout state |

**`metrics-service` accepts only `step` = 6, 60, or 600.** 1, 10, 30 and 300 all
return HTTP 400. Verified: `step=6` yields 600 points/hour at exactly 6.0s spacing,
`step=60` at 60.0s.

**`step=6` works for ANY window, not only inside a workout.** Verified against the
live API on 2026-08-26 on quiet non-workout windows one day, sixty days and two
hundred and forty days back: 1,200 points per two hours at 6.0s spacing every
time, with values varying point to point rather than the endpoint padding a
coarser series. That is why the sync collects the whole history at 6 and keeps no
workout-scoped second copy — see the WHOOP private-API section of `AGENTS.md`.
A zero `data` value is a gap marker, not a reading, and is dropped.

**Grid phase follows the request window's `start`, and the server picks from a
finer series.** Requesting overlapping windows with different `start` timestamps
(for example, sliding incremental lookbacks) returns 6.0s grids at different
second/sub-second phases whose timestamps do not collide on `(account,
sample_at)`. A naive upsert therefore accumulates multiple interleaved grids in
the overlap; each fetched `[start, end)` slice must atomically replace all
existing rows in that interval. `heart_rate_samples` therefore stores a single
6s grid per slice. The phase-shifted grids carry distinct heart-rate values, which
is what makes the one-second series below possible; it has its own table,
`base_whoop_private.heart_rate_seconds`.

### Real one-second heart rate

Tested 2026-12-24. The server does not interpolate. `step=6` walks the stored samples: the
first one at or after `start`, then each time the first one at least 6.000 s after the one it
returned, with the sample's own timestamp. Six requests whose `start` moves by one second
carry six different sixths of the series.

- **It is real, in old data too.** In windows spread over the account's life, about a third or more of
  the in-between seconds of a waking hour do not lie on the line between their six-second
  neighbours, and many are outside both. The series equals the stored six-second rows
  everywhere, and equals the strap's independent Bluetooth series on every second compared.
  A straight line between the six-second points, checked in one 30-minute window, was off by
  about 1 bpm on average (MAE 0.92, RMSE 1.26) and right after rounding only 39% of the time.
- **Six requests do not return every second.** Samples are about, not exactly, a second apart.
  When the sixth arrives 5.99 s later the walk takes the seventh, and that request then returns
  the same samples as its neighbour until the window ends. Even 30-minute windows lost up to
  28% of their seconds this way, and longer windows lose more.
- **The repair** (`whoop_private_heart_rate.py`): ask again from 0.5 s after the last known
  sample before the first hole. The answer either fills the hole or proves it is real. Every
  hour tried this way came back proven complete, in 6 to 22 requests, about 10 on average.
- `start` honours milliseconds. Shifting `end` as well changes nothing. An hour without
  readings answers with an empty `values`.

**`heart_rate` is the only metric name.** `hrv`, `rmssd`, `spo2`, `skin_temp`,
`respiratory_rate` and `steps` all return 400 at a step that works for heart rate.
There is no continuous HRV series here, contrary to what the iOS write-ups imply —
HRV is per-cycle only, and it is already in the public API.

**Tier 2 — BFF (backend-for-frontend) endpoints.** These return *UI* payloads:
`education_carousel`, `design_items`, `onboarding_overlays`, `header_name_display`.
The data is in there, wrapped in presentation scaffolding that WHOOP can restyle at
any time without notice. Every `progression-service` trend returns an identical
top-level key set regardless of metric, because the top level is a template.

`/progression-service/v3/trends/{VO2_MAX|WEIGHT|BODY_COMPOSITION|STEPS|CALORIES|HRV|STRESS_DURING_SLEEP|WHOOP_AGE|PACE_OF_AGING}`,
`/health-service/v2/stress-bff/{date}`, `/health-tab-bff/v1/health-tab`,
`/home-service/v1/deep-dive/sleep/last-night?date=`,
`/home-service/v1/deep-dive/strain?date=`,
`/behavior-impact-service/v1/impact/summary-card/{date}`,
`/core-details-bff/v1/cardio-details?activityId=` (carries `map`, the GPS route).

`RESTING_HEART_RATE` is not a valid trend name (400); `/core-details-bff/v1/strength-details`
and `/activities-service/v1/blackouts/current` both 404.

### The Strain Coach target, and where it actually lives

`/home-service/v1/deep-dive/strain?date=` is the ONLY carrier of the Strain Coach
target. Twelve plausible names for a dedicated service were probed on 2026-08-23 --
`/coaching-service/*`, `/strain-coach-bff/*`, `/strain-coach-service/*`,
`/activities-service/v1/strain-target`, `/core-details-bff/v{1,2}/strain-coach` -- and
every one answered 404. Do not re-walk them.

Inside, the `SCORE_GAUGE` item carries `score_target`, `lower_optimal_percentage` and
`higher_optimal_percentage`. **They are gauge fractions, not strain units: multiply by
21.** So a `score_target` of 0.50 is a target strain of 10.5, and the optimal band is
roughly the target +/- 2.

Three properties were verified against the live account over ten sampled days, and each
one is worth re-checking if the payload is ever restyled:

- **The scale is linear.** `gauge_fill_percentage * 21` reproduced the displayed strain
  on every day sampled. That identity is the cheapest check that these fields still
  mean what they did.
- **The target rises and falls with recovery**, monotonically but not linearly, across
  the full range sampled.
- **It is stable per cycle, and independent of the strain actually achieved.** Two days
  with equal recovery returned bit-identical targets, and days where the achieved strain
  fell far short of the target did not move it. That is what makes it a fact worth
  storing rather than something recomputable.

### Which trends are worth storing, and which only look like it

The 400 from an invalid `graphKey` enumerates every valid name (36 at first, **37** on
2026-12-24). Most are not worth
collecting: `DAY_STRAIN`, `RECOVERY`, `HRV`, `RHR`, `RESPIRATORY_RATE`,
`SLEEP_PERFORMANCE`, `SLEEP_EFFICIENCY`, `TIME_IN_BED` and `AVERAGE_HR` are already
per-cycle columns, and `SLEEP_DEBT_POST` / `SLEEP_CONSISTENCY` are literally
`base_whoop_private.sleeps.debt_post` and `.sleep_consistency`. Each trend is ~120 KB of
chart scaffolding around a handful of numbers, so adding them costs megabytes per
snapshot to restate typed data. `WHOOP_AGE` and `PACE_OF_AGING` are the exceptions --
they have no other home, and one call carries the whole series (~6 months). `SAGE` and
`HOURS_OF_SLEEP_GOAL` are advertised as valid but return 500; the three
`EXERCISE_PROGRESS_BY_EXERCISE*` keys return 400.

**All 37 names the 400 listed on 2026-12-24 were asked again**: 31 answered 200, the
three `EXERCISE_PROGRESS_BY_EXERCISE*` 400, and `HOURS_OF_SLEEP_GOAL`, `SAGE` and
`RECOVERY_STRAIN` 500. None holds a measurement PDW lacks. `HR_ZONES_1_3`,
`HR_ZONES_4_5`, `HR_ZONES_ALL` and `STRENGTH_ACTIVITY_TIME` are the day's zone and
strength hours, which `strain_deep_dive` already carries for every day
(`marts_health.strain_contributors`); `STRESS*` is `stress_days`; `EXERCISE_PROGRESS`
and `TOTAL_VOLUME_LOAD` follow from the logged sets.

A chart is six months long, and `endDate` may be in the past. The sync steps back five
months at a time until the charts reach the first cycle. Points of another year than
today's are labelled with it (`TUE, NOV 25, 2025`).

### Payload sizes set the per-run budget, not what gets stored

Measured per day over the wire, 2026-08-23: `stress` ~1.7 MB, `sleep_deep_dive`
~935 KB, `strain_deep_dive` ~5 KB, `behavior_impact` 326 bytes. All four are backfilled
anyway -- storage is recoverable and an unpulled history is not. What those sizes govern
is the *rate*, not the disk: the per-run day budget is set by bytes rather than by the
rate limit (20 days is ~50 MB of payload; 1,220 requests for a year of all four is
nothing against 2,000 per five minutes), and documents are flushed per day rather than
accumulated so a run never holds a whole batch in memory.

**Sizing the stored table from the wire overestimates it by about 13x.** The finished
walk is the measurement to quote: it completed 2026-08-24, reaching the account's first
cycle, and stores every day of each day-keyed kind in a **75 MB** table
(`stress` 38 MB, `sleep_deep_dive` 19 MB, `cardio_details` 8.9 MB, `strain_deep_dive`
774 kB, `behavior_impact` 115 kB). These payloads are mostly repeated key names and
presentation scaffolding, so Postgres compresses them hard in TOAST: the 2026-08-23
`stress` document is 1,858,608 JSON characters stored in 144,434 bytes, and that day's
`sleep_deep_dive` is 843,694 characters in 59,351. A pre-walk estimate of "a few hundred
MB" was wrong by an order of magnitude in the cheap direction.

The early days are much smaller than the recent ones: `stress` was 94 KB at the account's
second week and 1.5 MB six months later, because the payload carries history up to its
date. Sizing a backfill from a recent day therefore overestimates it.

Every one of the four answers **200 on any date**, including years before the account
existed (an empty payload, not a 404), so a backfill needs no missing-day handling -- but
it also cannot detect its own floor, which is why the walk stops at the first cycle.

**`behavior_impact` names behaviors on today's card only.** Asked for yesterday or any
older day, WHOOP answers the same card with an empty `items` list. Until 2026-12-24 the
lookback re-read therefore erased each day's behaviors a day later; now a card without
behaviors never replaces one that has them. The days already erased cannot be fetched again.

### Stress Monitor (`/health-service/v2/stress-bff/{date}`)

Each `stress` document carries ~1,380–1,515 per-minute Stress Monitor points (0.0–3.0)
under `extended24_hour_graph.graph.plots[].plot.segments[].points[]` (typically one
`LINE_PLOT` with multiple `segments` separated by wear gaps, plus an `OVERLAY_PLOT` with
no `segments`). `stress_graph` (since wake) and `previous_stress_graph` are subsets of
`extended24_hour_graph`.

Each point has:
- `position_x`: normalized x-coordinate in `[0, 1]`, linear in elapsed UTC time across the
  graph window (even across DST transitions).
- `data_scrubber_details.value_display`: stress score string (e.g. `"1.0"`).
- `data_scrubber_details.primary_contextual_display`: local 12-hour clock label with no
  date (e.g. `"3:27 PM"`).
- `data_scrubber_details.secondary_contextual_display`: band label (`LOW`, `MEDIUM`, `HIGH`).

**Anchor:** top-level `typeform_url` carries `stressScoreTimestamp=<UTC ISO-8601>`
(URL-encoded colons). Truncated to the minute, it equals the last point's local minute;
per-document `utc_offset_minutes` is `last_label - anchor_utc` wrapped modulo 24 h into
`(-11 h, +13 h]` (keeping Hawaii `-10 h` and New Zealand summer `+13 h`). Walking backwards
from the anchor in `position_x` order (with `position_x`-based hour-jump correction on DST
days) reconstructs UTC `sample_at` for every point into `base_whoop_private.stress_samples`
/ `marts_health.stress_samples`.

**The sleep-stress graph in `sleep_deep_dive` is the same series, not a finer one**
(checked 2026-12-24 on every stored night). Its points are one minute apart. It holds more
points than the sleep has minutes for two reasons: the graph covers a wider window than the
sleep, and about one point in eleven repeats its neighbour's minute (at most 0.017 apart on
the 0-3 scale). Every minute that is also in `stress_samples` has the same value there.
Compare in UTC, because a graph's clock labels keep one offset across a trip or clock change.
What it does have is about 4 minutes a night that `stress_samples` lacks, at the seam
between two daily `stress` documents. The heart-rate graph beside it is one point a minute.

### Healthspan, labs and the coach

Found 2026-10-11. `app.whoop.com`'s bundle has no Healthspan at all, so guessing service
names (the 2026-08-23 method) found nothing. The paths came from the Android app's dex
string table (`com.whoop.android` 5.472.0); grep the strings for `-service/` and `-bff/`.
Every path below was confirmed with a GET. In a 404, `default backend - 404` means no such
service and `HTTP 404 Not Found` means the service exists but the path does not.

| path | what |
| --- | --- |
| `/healthspan-service/v1/healthspan/bff?date=` | the Healthspan week containing `date`; `unlocked_content.date_picker.previous_date_time` names the prior week. The bare path is a 404 |
| `/healthspan-service/v1/healthspan/bff/bloodwork-insights?healthspanPillar=SLEEP\|STRAIN\|FITNESS` | "Dive into the impact" |
| `/healthspan-service/v1/widget` | the hero numbers only |
| `/coaching-service/v1/health/bff/monitor?date=` | Health Monitor, per day |
| `/advanced-labs-service/v1/advanced-labs`, `.../biomarkers/summary`, `.../tests/history/paginated` | labs home, every biomarker's latest value, the test list |
| `/advanced-labs-service/v1/advanced-labs/tests/{testId}`, `/advanced-labs-service/v1/biomarker-tests/{testId}` | one test's results; its record (`test_date`, source) |
| `/advanced-labs-service/v1/advanced-labs/biomarkers/{id}`, `.../all_recordings/{id}` | range bands (the y-axis labels of the detail chart) and explanation; every recorded value |
| `/milestones-service/v1/bff/milestones/hub?selectedTab=HEALTHSPAN` | achievements |
| `/progression-service/v1/weekly-plan` | the Weekly Plan: `plan.goal_section[]` goal cards for this week so far, and `summary`, WHOOP's verdict on the previous week (Monday to Thursday only). Read through `marts_health.weekly_plan` and `marts_health.weekly_plan_results` |
| `/ai-conversation-service/v1/conversations?next_token=` | WHOOP Coach chat history (`nextToken` is ignored) |
| `/ai-conversation-service/v2/conversation/{id}` | one conversation's messages |

The `ai-conversation-bff` conversation and turn paths answer 405 to GET; they are POSTs
that write a turn, so the sync never calls them. Its list, `ai-conversation-bff/v1/conversations`,
has different ids that resolve to the service ids through `.../conversation/{fingerprint}/metadata`.
The service list already covers them. Trend keys that the Healthspan payload links to
(`SLEEP_HOURS`, `STRENGTH_TRAINING_TIME`, `BODY_COMPOSITION_LEAN`) are not valid
`progression-service` graph keys (400); `HR_ZONES_1_3` is.

### Strength Trainer

Found 2026-10-14 in the Android dex strings (`com.whoop.android` 5.472.0, from APKPure's
XAPK): the service is `weightlifting-service`, which is why the 2026-08-23 probe of
"strength" names found nothing.

| path | what |
| --- | --- |
| `GET /weightlifting-service/v2/weightlifting-workout/{activityId}` | one workout's log: `workout_groups[].workout_exercises[]` with `exercise_details` and `sets[]` (`number_of_reps`, `weight_kg`, `msk_total_volume_kg`, `during`, `complete`), plus workout-level MSK and cardio strain. **404 when the workout has no log** (any walk or run) |
| `GET /weightlifting-service/v3/prs` | personal records, `tiles[]` per exercise with `volume_input_value`/`_units` |
| `GET /weightlifting-service/v3/workout-library`, `/v2/exercise` | the template library and the ~390 KB exercise catalog; not collected |

`.../weightlifting-workout/activity` (405) and `/v3/workout-template` (405) are writes.

### Confirmed absent

No endpoint exists for the weekly Performance Assessment, blood pressure or hormonal
insights (service names probed, all 404). The Strength Trainer was on this list until
2026-10-14; it exists (above). WHOOP Coach chat
history was on this list until 2026-10-11; it exists (above). The three old leads
are closed (2026-12-24):

- `/sleep-service/v1/sleep-planner` and `/sleep-need` (405): the read form is
  `GET /coaching-service/v2/sleepneed` (200). It has tonight's need in ms (`total`,
  `baseline`, `naps`, `strain`, `debt`) and suggested bed times. The need WHOOP
  scored for each night is already in `sleep_needed_json`, so it is not collected.
- `/notification-service/v1/notifications` (401): the app has no read of a
  notification list; it only reads `.../notifications/user-settings/bff`, the
  on/off switches. Not collected.

### What else was tested on 2026-12-24

The path list is the Android app's string table (5.472.0) plus the published
endpoint table of the `totem` project (from the iOS app 5.78.0), with the promising
paths tried here by GET. Google Play listed Android 5.484.0 that day; **its strings
were not read**, because the public mirrors refused a scripted download. That gap is
accepted: a path new since 5.472.0 may be missing.

| path | answer | verdict |
| --- | --- | --- |
| `/behavior-impact-service/v1/impact` | 200 | every journal behavior's impact on recovery; yes/no answer counts only on some cards. **Collected daily** (`behavior_impact_summary`) |
| `/hr-zones-service/v1/bff/zones` | 200 | bpm limits of zones 0-5. **Collected daily** (`heart_rate_zones`); `/bff/settings` adds only the edit form |
| `/context-hub-bff/v1/context-hub/items` | 200 | what the coach remembers. **Collected daily, raw** (`coach_context`). Never open `context-detail/{id}`: it marks the item as seen |
| `/sleep-service/v1/sleep-events?activityId=` with a **public** nap id | 200 | stages of naps, which the private cycles leave out. **Collected** (`nap_sleep_events`) |
| `/progression-service/v3/trends/{name}?endDate=<past day>` | 200 | the chart as of that day, so old months can be read. **Backfilled** |
| `/behavior-impact-service/v2/impact/details/{uuid}` | 200 | one behavior's card again plus advice text |
| `/core-details-bff/v2/sleep-details/{id}` | 200 | ~590 KB of screen: a heart-rate graph and stage bars, both coarser than what is stored |
| `/core-details-bff/v2/recovery-details?activityId=` | 400 for a workout | only for recovery activities (sauna): minutes, lowest and average heart rate, all derivable |
| `/activities-service/v2/activities/{id}` | 200 | the bare record; no new measurement |
| `/home-service/v1/deep-dive/{sleep,recovery}`, `/deep-dive/{strain,sleep,recovery}/trends`, `/calendar/overview`, `/widget/overview` | 200 | screens over stored numbers |
| `/health-service/v2/stress-bff/{date}/calendar` | 200 | a state word per day |
| `/weightlifting-service/v3/exercise/{id}/exercise_history`, `/v3/one-rep-max/{id}/history`, `/progression-service/v3/exercise/{id}` | 200 | the stored sets again; the one-rep max is WHOOP's estimate from them |
| `/progression-service/v3/trends/WEIGHT/readings`, `/v3/vo2max/manual/readings` | 200 | readings typed in by hand |
| `/sleep-service/v1/heart-rate/baseline`, `/streaks-service/v1/streaks/data-streak`, `/smart-alarm-*`, `/integrations-bff/v1/integrations/discovery`, `/strap-location-service/v1/garment`, `/widget-service/v1/statistics/RECOVERY`, `/home-service/v1/home/activities/multi-modifications` | 200 | one number, settings or catalogs |
| `/sage-service/v1/sage/bff?date=` | 200, locked | blood pressure insights exist after all, for another strap and plan |
| `/arrhythmia-service/v2/afibhistory/screen` | 404 "No anf user" | needs irregular-rhythm notifications set up |
| `/ecg-service/v1/ecg/readings` | 405 | a write; the app has no read of ECG recordings |
| `/advanced-labs-service/v1/advanced-labs/{insights,insights/deep-dives,action-plan}`, `/core-details-bff/v1/live-activity-targets/bff/activity-details` | 404 | nothing served |
| `/journal-service/v2/journals/entries/user/date/{date}` | 401 | write only |
| `/advanced-labs-service/v2/advanced-labs/biomarkers/categories/{category}` | 200 | the stored biomarkers grouped by body system |

**No path serves motion (accelerometer), beat-to-beat intervals, or a skin
temperature, SpO2 or HRV series.** WHOOP's cloud API gives one nightly value for
each of the last three; the strap's own Bluetooth records are the only known source of more.

### WHOOP's own export and a privacy-law request

From WHOOP's public pages, read 2026-12-24. Neither was submitted.

- **App export** ([help page](https://support.whoop.com/s/article/How-to-Export-Your-Data?language=en_US),
  More > Data Export): CSV files by email within 24 hours; the link lasts 7 days.
  Physiological cycles, sleeps, workouts and journal entries, all summaries. No raw
  sensor file is listed. PDW already has more.
- **Privacy request** ([policy](https://www.whoop.com/us/en/full-privacy-policy/)),
  by privacy.whoop.com or privacy@whoop.com: "a copy of the Personal Data that we
  maintain about you", at most twice in 12 months, after an identity check. The policy
  lists **acceleration**, skin temperature and blood oxygen among the data WHOOP
  collects, so raw series could be included, but it does not say so and it states no
  delivery time.

**Store Tier 2 as faithful `raw_json` and promote typed columns only where the shape
proves stable.** A typed column over a UI payload is a silent-breakage machine: the
app gets restyled, the key moves, and the column quietly goes null.

## Unit traps

- Private `hrv_rmssd` is in **seconds**; the public API's `hrv_rmssd_milli` is
  milliseconds. Mixing them is a 1000x error.
- Every private sleep duration (`debt_pre`, `debt_post`, `habitual_sleep_need`,
  `need_from_strain`, `credit_from_naps`, `latency`, `arousal_time`, the stage durations,
  `time_in_bed`) is **milliseconds**, equal to the public API's `*_milli` values;
  `credit_from_naps` is the positive form of the public `need_from_recent_nap_milli`.
- The cycle's `sleep_need` arrives as null; the sync stores that as 0. Read the need from
  the sleep's public `sleep_needed_json` instead.
- `during`, `days` and `optimal_sleep_times` use PostgreSQL range notation
  `['start','end')` — parse them, do not cast.
- Day boundaries are user-local. Take `timezone_offset` from bootstrap first.
- The cycle carries `predicted_end` + `data_state`, a cleaner in-progress signal
  than the warehouse's epoch sentinel.
