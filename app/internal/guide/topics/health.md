# Health (WHOOP)

WHOOP arrives twice. `base_whoop.*` is the public developer API — summary grain, one row
per cycle, sleep, recovery and workout, **no time series at all**. `base_whoop_private.*`
is the app's own API, with everything the public one lacks: six-second heart rate, the
sleep hypnogram, the journal, sports, and the trend/coach documents. Neither alone is
right: the private source misses rows the public one has, and the public one has no
resolution. **Start at `marts_health`**, which conforms them, LEFT-joined from the public
row outward, with `has_private_detail` saying whether the richer row existed.

```sql
SELECT start_at, strain, sleep_need_seconds, has_private_detail
FROM marts_health.cycles ORDER BY start_at DESC LIMIT 7;
```

## The unit traps (1000x errors, all of them)

- **HRV:** `base_whoop_private.recoveries.hrv_rmssd_seconds` is SECONDS where the public
  `base_whoop.recoveries.hrv_rmssd_milli` is milliseconds. The mart publishes one column,
  `hrv_rmssd_milli`.
- **Durations:** both sources record sleep durations in milliseconds (public `*_milli`,
  and the private `debt_pre`, `habitual_sleep_need`, `latency`, ... columns). The mart
  converts every one to `*_seconds`; divide by 1000 only when reading a `base_*` table.
- **Sleep need:** `marts_health.cycles.sleep_need_seconds` is the need WHOOP scored for
  the cycle's opening sleep, NULL when there is none. The private cycle's `sleep_need` is
  0 on every row (null upstream); do not read it.
- **Strain:** the displayed 0–21 score is `base_whoop.cycles.strain` /
  `base_whoop_private.cycles.scaled_strain`. In the private table `day_strain` is the raw
  unscaled value (max ~0.024) and `intensity_score` is 0 on every row — either reads as
  zeros. The Strain Coach target and its optimal band are WHOOP gauge fractions;
  `marts_health.strain_targets` has them already multiplied into strain units.
- **Sleep performance** is slept ÷ (baseline need + need from strain) and excludes
  accrued sleep debt; including the debt gives a lower number than the app shows.

## Cycles are days, but not calendar days

A cycle runs sleep-onset to next sleep-onset, so it reports the day it is **awake** for:
an onset at 11:12 PM Friday that ends 12:07 AM Sunday is the Saturday cycle. Twelve
hours past local onset lands in the right day. The in-progress cycle stores
`end_at = 1970-01-01T00:00Z` (the warehouse absence sentinel, not NULL), so
`ORDER BY end_at DESC` ranks it oldest — bound on `start_at`. `marts_health.cycles.end_at`
is NULL for it.

## The private tables

| relation | what it holds |
| --- | --- |
| `marts_health.heart_rate_seconds` | **start here for heart rate:** one row and one value per second. `source = 'openwhoop'` is the strap's own reading, `source = 'whoop_cloud'` WHOOP's where the strap has none |
| `base_whoop_private.heart_rate_samples` | one series at one grain: a reading every six seconds, every hour of every day (~14,400 rows/day) |
| `marts_health.workout_heart_rate_samples` | each heart-rate series joined to each workout's bounds, keyed `workout_id`, with `elapsed_seconds`; `source = 'whoop_cloud'` (6 s) or `source = 'openwhoop'` (1 Hz, `rr_intervals_ms`) |
| `base_whoop_private.sleep_events` | the hypnogram: one row per LIGHT / REM / SWS / WAKE / LATENCY / DISTURBANCES stage, naps included; join `activity_id` to `base_whoop.sleeps.sleep_id` (the private `sleeps` has no naps) |
| `base_whoop_private.journal_entries` | the journal answers (on the timeline, `whoop_private`, priority `self`) |
| `base_whoop_private.cycles`, `.sleeps`, `.recoveries`, `.workouts` | high-resolution copies: strain components, sleep debt, HRV/RHR components, zone durations, GPS summary |
| `base_whoop_private.sports` | the sport catalog resolving a workout's `sport_id` |
| `base_whoop_private.documents` | raw `jsonb` UI payloads keyed `(kind, doc_key)`, behind the views below: `trend` (`<metric>:<YYYY-MM>`), `'stress'`, `cardio_details`, `strength_workout` (per workout; `{}` = nothing logged), `strength_prs`, `health_tab` and `weekly_plan` (one per day), `sleep_deep_dive`, `strain_deep_dive`, `behavior_impact`, `health_monitor`, `'coach_context'` (what WHOOP's coach remembers, one per day, no view), and the raw screens behind Healthspan, labs and coach |

Read these screens through their views, not the JSON:

| view | what it holds |
| --- | --- |
| `marts_health.strength_sets` | Strength Trainer, one row per set: exercise, muscle groups, reps, `weight_kg`/`weight_lb`, volume, the workout's muscular and cardio strain with each one's percent share, and muscular intensity; joins `workouts` on `workout_id` |
| `marts_health.strength_prs` | personal records per exercise, daily snapshots (`is_latest`) |
| `marts_health.strain_targets` | Strain Coach target and optimal band per day, in strain units, beside the strain reached |
| `marts_health.strain_contributors` | per day since the first cycle: `STEPS`, `HR_ZONES_1_3`, `HR_ZONES_4_5`, `STRENGTH_TRAINING_TIME` (hours), each with `average_30d` |
| `marts_health.behavior_impacts` | WHOOP's impact of each journal behavior on recovery in percent (yes/no counts only where WHOOP shows them), daily snapshots (`is_latest`); `behavior_impact_days` is what it named each day |
| `marts_health.heart_rate_zones` | the bpm limits of zones 0–5, daily snapshots (`is_latest`) |
| `marts_health.health_monitor` | per day and vital: value and Zach's own baseline (`baseline_low`/`high`, or `baseline_value` for "near 62"); `status = 'CONCERN_RANGE'` is outside it |
| `marts_health.stress_days` | Stress Monitor score and hours in low/medium/high stress, per day and scope |
| `marts_health.stress_samples` | per-minute Stress Monitor readings (`sample_at`, `stress` 0–3, `level` LOW/MEDIUM/HIGH) |
| `marts_health.trend_points` | one value per metric and day from WHOOP's trend charts (STEPS, CALORIES, HRV, VO2_MAX weekly, WEIGHT, WHOOP_AGE, ...) |
| `marts_health.workout_routes` | GPS points per workout, in `point_index` order |
| `marts_health.weekly_plan` | the WHOOP Weekly Plan per day and goal: sleep per night, HR zones 4-5 time (seconds, uncapped; exact in `elapsed_seconds`), activity days, `goal_met`; weeks start Monday, `is_latest_in_week` is the week's tally |
| `marts_health.weekly_plan_results` | WHOOP's end-of-week verdict per goal (`status` COMPLETE/MISSED), by the judged week's `week_start` |

```sql
-- the last 12 hours, second by second (always filter on sample_at)
SELECT sample_at, heart_rate, source FROM marts_health.heart_rate_seconds
WHERE sample_at >= now() - interval '12 hours' ORDER BY sample_at;

-- strength volume per exercise over the last 90 days
SELECT exercise_name, count(*) AS sets, sum(reps * weight_lb) AS lb_moved, max(weight_lb)
FROM marts_health.strength_sets
WHERE workout_start_at >= now() - interval '90 days' GROUP BY 1 ORDER BY 3 DESC;
```

`during`, `days` and `optimal_sleep_times` are Postgres range notation — read the bounds.
Day boundaries are user-local. Health telemetry is `noise` on the timeline; the journal
and what Zach typed to WHOOP Coach are `self`.

## Healthspan: WHOOP Age, what drives it, labs, and the coach

WHOOP updates Healthspan weekly. Every week is kept, back to the week calibration ended.

| relation | what it holds |
| --- | --- |
| `marts_health.healthspan_weeks` | one row per week: `whoop_age`, `chronological_age`, `years_younger` (positive = younger), `pace_of_aging` (1.0x = aging one year per year), and their change vs the prior week |
| `marts_health.healthspan_contributors` | per week and contributor: `six_month_value` (what WHOOP scores), `thirty_day_value` (where it is heading), `impact_years` (+ adds years to WHOOP Age), `younger_threshold` / `younger_direction` (the side that lowers it), `gap_to_younger`, and WHOOP's `guidance_title` / `guidance_text` |
| `marts_health.lab_results` | Advanced Labs biomarkers per test: value, unit, `status` (OPTIMAL / SUFFICIENT / OUT_OF_RANGE), `optimal_low`/`optimal_high`, `is_latest`, `how_to_improve` |
| `base_whoop_private.coach_messages` | every WHOOP Coach chat message, including the weekly Healthspan analysis; `role = 'user'` is Zach |

The contributors are sleep consistency, hours of sleep, weekly time in HR zones 1-3 and
4-5, weekly strength activity time, steps, VO2 max, RHR and lean body mass. Durations are
**hours** (`7:29` is 7.483), sleep consistency is percent, RHR is lower-is-younger.
WHOOP scores the **6-month average**; the 30-day value only shows the direction. So a
contributor moves WHOOP Age slowly, and `gap_to_younger` is distance on that 6-month value.
NULL means no data (lean body mass with no scan), not zero. `younger_threshold` is read
off WHOOP's ten-division bar, so treat it as approximate, not an exact cut-off.

```sql
-- what is driving WHOOP Age up, this week, worst first
SELECT pillar, title, six_month_display, thirty_day_display, impact_years,
       younger_threshold, gap_to_younger, unit, guidance_title
FROM marts_health.healthspan_contributors
WHERE week_start = (SELECT max(week_start) FROM marts_health.healthspan_weeks)
ORDER BY impact_years DESC NULLS LAST;

-- what moved it: per-contributor impact change over the last 8 weeks
SELECT week_start, title, impact_years, impact_years_change
FROM marts_health.healthspan_contributors
WHERE week_start >= (SELECT max(week_start) - 56 FROM marts_health.healthspan_weeks)
  AND impact_years_change <> 0
ORDER BY week_start DESC, abs(impact_years_change) DESC;

-- the trend
SELECT week_start, whoop_age, chronological_age, years_younger, pace_of_aging
FROM marts_health.healthspan_weeks ORDER BY week_start;
```

To answer "what should I change to lower my WHOOP Age": take the rows with
`impact_years > 0` (adding years) and the largest `gap_to_younger`, and check
`thirty_day_value` to see whether the 6-month value is already moving the right way. Then
check what WHOOP itself said: `guidance_text` for each row, and the coach's weekly analysis
(`coach_messages WHERE agent = 'healthspan-weekly-analysis'`). The behaviours behind a
contributor are in the base tables. Strength time is `marts_health.workouts` by sport
(Strength Trainer, Weightlifting); what was lifted is `marts_health.strength_sets`.
Zone time is `zone_durations_v2_json`. Sleep consistency and hours come from
`marts_health.sleeps`. For labs that affect Healthspan, use `marts_health.lab_results WHERE
is_latest = 1 AND status <> 'OPTIMAL'`. These are WHOOP's own models and wellness
guidance, not a diagnosis.

## OpenWhoop: the phone's own strap readings

`base_openwhoop` is a third WHOOP source, collected on the Pixel by the OpenWhoop app
(Bluetooth straight from the strap), keyed `(account, device)`:

- `base_openwhoop.hr_samples` — heart rate about **once a second** (`sample_at`, `bpm`)
  with each beat-to-beat interval in `rr_intervals_ms` (`double precision[]`, ms). The
  only source of RR intervals and of sub-6-second heart rate. Only `source = 'ble'` is
  heart rate (from 2026-11-30); `source = 'ble_v0'` rows are an old decoder's and wrong.
- `base_openwhoop.daily_cycles`, `base_openwhoop.activities` — the **app's own
  estimates** of strain, recovery, HRV, sleep and activities. They are not WHOOP's
  scores and are not validated against them: for WHOOP's numbers use `marts_health`.
  Rows with `source = 'pdw'` are WHOOP's cloud rows copied onto the phone. A value the app
  left empty reads 0 (the epoch for times).
- `marts_health.strap_sensor_samples` — **per-second motion, skin temperature and SpO2**
  (from 2026-12-02): `accel_x_g`/`accel_y_g`/`accel_z_g`, `movement` (near 0 when still),
  `skin_temp_celsius`, `spo2_percentage` (only in bursts asleep, else NULL), `step_counter`
  (cumulative, restarts at 0, counts some motion WHOOP leaves out). WHOOP's
  nightly figures are the median skin temperature and mean SpO2 over the sleep. Leave out
  `on_battery_pack = 1` for temperature. No rows off the wrist; too slow to count reps.
  Always filter on `sample_at`.
- `base_openwhoop.raw_ble_frames` — the raw bytes behind it (`payload`), and every other
  strap frame the app did not turn into heart rate. The phone keeps 14 days; PDW keeps all.
- `base_openwhoop.strap_events` — wear time (`type = 'wrist_on'` / 'wrist_off'),
  battery (`value` is the percent), link and Bluetooth events at `event_at`; `value` is
  NULL when there is no number.

Read the heart rate through `marts_health`, which keeps only valid rows.
`marts_health.heart_rate_seconds` merges the two into one value a second, safe to average.
An absent second has no reading; if its hour has no row in
`base_whoop_private.heart_rate_second_hours`, WHOOP was not asked for it yet (it is asked a
day later, and history is filled newest first), so use the six-second series there.
`marts_health.heart_rate_samples` lists both series, one row per reading per `source`
(`source = 'whoop_cloud'` every 6 s, `source = 'openwhoop'` ~1 Hz with `rr_intervals_ms`), never merged, so
filter by `source` before averaging; `account` differs by source.
`marts_health.rr_intervals` is one row per beat (`sample_at`, `beat_index`, `rr_ms`),
unfiltered: judge ectopic beats and dropouts before computing HRV. The app's estimates
are not in `marts_health`, and none of it is on the timeline.

```sql
-- heart rate around a moment, both resolutions
SELECT source, sample_at, heart_rate FROM marts_health.heart_rate_samples
WHERE sample_at BETWEEN '2026-12-01 03:00Z' AND '2026-12-01 03:05Z' ORDER BY source, sample_at;

-- every beat-to-beat interval of the last ten minutes, in order
SELECT sample_at, beat_index, rr_ms FROM marts_health.rr_intervals
WHERE sample_at >= now() - interval '10 minutes' ORDER BY sample_at, beat_index;
```

## When it stops

`whoop`, `whoop_private` and `openwhoop` are separate pipelines in `marts_ops.pipeline_health`, so one
dying is never hidden by the others. `action_required` on either is a credential that a
person must repair{{if .CLI}} (`pdw whoop publish-session` for the private source, the OAuth flow for the public one; topic `ingest`){{end}}, not a transient error.
