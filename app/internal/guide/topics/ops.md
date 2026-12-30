# Ops: is the data current?

A green pipeline is not the same as the right data, so health is inspectable at several
levels, each answering one question. All are plain views; the same facts render on the
app's `/pipelines` page.

| level | relation | answers |
| --- | --- | --- |
| pipelines | `marts_ops.pipeline_health` | is this feed still delivering: `status` (`ok`/`late`/`stale`/`failing`/`attention`/`manual`/`no_data`/`unknown`), `last_write_at`, `newest_event_at`, `last_run_at`, `last_error` |
| tables | `marts_ops.table_freshness` | the quiet table inside a healthy pipeline: `last_write_at`, `data_age_seconds` |
| marts | `marts_ops.mart_view_health` | is a read view built on anything current: `stalest_pipeline`, `stalest_pipeline_at` |
| timeline adapters | `marts_ops.timeline_adapter_health` | is THIS kind of data reaching `timeline.events`, and how far behind its source it is (`ingest_lag_seconds`) |
| priority mix | `marts_ops.timeline_priority_mix` | how each source's last seven days split across the tiers; an `unclassified` row is `failing` |
| notifications | `marts_ops.notification_health`, `marts_ops.notification_coverage` | is the push experiment paused, running, backlogged, failing or dropping phone alerts (`android_accepted_24h`, `android_posted_24h`, `android_missing_24h`), plus off-channel skips (`android_channel_disabled_24h`) and per-source coverage (`coverage_summary`, `source_coverage`) |
| agent usage | `marts_ops.agent_usage` | are agents starting at the timeline and scoping by tier, per agent source; `no_search_*`: why the rest did not search first |
| agent usage by day | `marts_ops.agent_usage_daily` | the same counts per day a session began, to see a change before the 14-day window does (`complete` days only) |
| browser changes | `marts_ops.browser_change_health` | did each agent browser session of the last seven days record what it changed and the permission behind it; how to record is in the mutations topic |
| search | `marts_ops.search_health`, `marts_ops.search_request_latency`, `marts_ops.search_benchmark`, `marts_ops.search_benchmark_history` | chunk/embedding convergence, BM25 index integrity, cache residency; real-traffic p50/p90 and slow-host mixes; weekly latency and MRR |
| answers | `marts_ops.answer_benchmark` | does a fresh agent with only PDW answer real past questions right, cite the right source, in few calls |
| per-source SLAs | `marts_ops.source_upstream_health`, `marts_ops.slack_conversation_health`, `marts_ops.plaid_item_health`, `marts_ops.simplefin_account_health`, `marts_ops.voice_memo_landing_health` | has what each source (or the device's own store) reports as newest landed in `base_*` (`missing_seconds` for the oldest item still missing); Slack per conversation type; each Plaid institution (a `duplicate` or dead Item is a named row); each SimpleFIN account and which ledger account it reconciled onto; how many seconds a voice memo takes to become a transcript, PDW's part apart from iCloud's |
| whole-source counts | `marts_ops.google_reconciliation` | does PDW hold everything Google does: weekly count, oldest date and items on one side only, per mailbox, owned calendar and Drive account (`is_latest = 1`); a listing that did not finish has NULL counts, never a partial total |
| integrity and backups | `marts_ops.collation_health`, `marts_ops.pgbackrest_health` | did a page fail its checksum (row `data_checksums`) or the sort order move under an index; is the database backed up, is the newest backup clean (`integrity_status`), has a restore been drilled |

{{if .CLI}}Run these with `pdw sql --output json -q '<why>' '<SQL>'`.{{else}}Run these through `query`.{{end}}

```sql
SELECT pipeline, status, last_write_at, last_error
FROM marts_ops.pipeline_health WHERE status NOT IN ('ok','manual') ORDER BY status;

-- every source's stated SLA and its detector's verdict, or why it has none
SELECT pipeline, data_basis, sla_detector, sla_detector_status, sla_detector_reason, sla_exemption
FROM marts_ops.pipeline_health WHERE kind = 'source' ORDER BY sla_detector_status NULLS LAST;

SELECT view_schema, view_name, status, stalest_pipeline, stalest_pipeline_at
FROM marts_ops.mart_view_health WHERE status <> 'ok' ORDER BY status;
```

## Reading a status honestly

- Status is computed at **read** time against each pipeline's own expected intervals
  (how often it runs, how often data legitimately arrives, how far behind the newest
  event may fall). A snapshot older than the collector's own window reads `unknown`
  rather than presenting stale facts as current.
- `unmeasured` and `unmonitored` are gaps in the measurement, not evidence about the
  data; they never colour a pipeline red.
- `action_required` is a credential or consent a person must repair (a dead WHOOP
  refresh token, an expired ChatGPT or Claude Desktop session, a Plaid Item needing
  re-consent). It stays until a real success clears it, so an unchanged row is an active
  incident.
- A `status_reason` that opens "could not be read" is an uploader refused part of its source:
  what it could read may be current, the rest is unseen. It names what to grant.
- `away` (`sla_detector_status`, and a row of `marts_ops.source_upstream_health`) is a
  laptop asleep or offline since `away_since`, for four days at most. Its pipeline is judged
  on its other hosts; a pipeline that itself reads `away` has none, so nothing is being
  observed: neither a fault nor health, and its newest items may still be on the laptop.
  Past four days, or once the laptop has woken and this uploader has missed its next run
  (15 to 40 minutes), it reads `unknown`. `sla_detector_reason` / `status_reason` say which.
- A missing first report has NULL `observed_at` and `landed = 0`. Check `status_reason`
  for the Mac or the first use of the agent tool. Screenshots read `unknown` immediately.
  Agents get 15 minutes from local output or the first container copy to the host.
  That copy may take 6 hours from the first container output, then the row reads `unknown`.
  A laptop that sleeps during grace can read `away`. An account-only row on an agent
  pipeline means Intelligence's host list could not be checked within 30 minutes.
- `uncopied_since` is set, and the row reads `unknown` even if the host reports, when a
  container session has no copy 15 minutes after its run finished, when the 6 hours passed,
  when its run is gone from Intelligence so the copy cannot be verified, or when its host
  went before the copy. See `uncopied_sessions` in `base_intelligence.hosts`; `waiting` is no fault.
- A positive `missing_run_transcripts` makes the scope `failing` even with `landed = 1`.
  These are nonempty files copied to the host without a matching PDW session an hour
  after both copy and run finish. Check `base_intelligence.run_agent_transcripts` by
  the run in `status_reason`. The account-only inventory warning covers this read too.
- `ended` (same columns) is a burst dev box Intelligence wiped or a host it archived, retired or removed, last known
  item in PDW. Its pipeline is judged on its other hosts; one that itself reads `ended` has
  none, so nothing is being observed. A box still alive but silent, or wiped before a last
  look, reads `unknown`; one whose last item never landed, `late` or `failing`.
- Some sources are legitimately quiet for weeks (voice memos, contacts); their run
  heartbeat is the detector, and a `late` data age alone is not an outage. Usage-driven
  sources (pi, muse_code, argon, Alice) read `data_status = 'quiet'` past their usual gap
  and stay `ok`: quiet there is Zach not using the tool. Contacts read `quiet` only while
  `sla_detector_status` agrees and the run is current; `last_write_at` is the last edit.
- The `ops.*` sync-state tables behind these views are mostly not readable by the query
  role (42501); the views are the interface.

Remote-device uploaders (the Apple sources, agent sessions) report a heartbeat per run,
so a LaunchAgent that fires and fails reads `failing` rather than merely `late`; the
`uploader_heartbeats` row says whether any device is reporting at all, and reads `failing`
while a device refuses a `pdw` release that does not start there.

## Notification experiment

`marts_ops.notifications` records newly landed `direct` and `scan_document` events captured while enabled (one per recurring calendar series);
`marts_ops.notification_deliveries` records each device's attempts and observed opens; `marts_ops.notification_health` reconciles 24h `provider_accepted` Android pushes on enabled channels against `base_android_notifications.events` (`android_accepted_24h`, `android_posted_24h`, `android_missing_24h`), and `marts_ops.notification_coverage` counts off-channel skips (`android_channel_disabled_24h`) and reports per-source coverage (`coverage_summary`, `source_coverage`: `pdw`, `original_app`, `muted`, or `none`, distinguishing phone-reported `reported_off` from listener-inferred `inferred_off`).
Join notification `id` to delivery `notification_id`. Use `/notifications` or the phone's
Alerts tab to start/pause; read-only SQL cannot change the switch. Existing history and
ordinary edits never replay. Device tokens and open capabilities are private.
Both Alerts surfaces list devices and offer stop/resume. `dormant` means 14 days
without a tap, foreground or registration refresh while another device has recent
taps; app activity reactivates it. A manual `stopped` device needs explicit resume.
Dormancy lifts each tick if no other active device has recent taps. If none can
receive a captured alert, `no_devices` makes health `attention`, including all stopped.
Delivery `suppressed` errors `device_dormant`/`device_stopped` are intentional skips,
not health failures. No device rows are deleted. Desktop Slack overlap is separate.

**Muting one source** (a vacation, a noisy week): `pdw notifications mute slack --until
2027-01-04T09:00:00-05:00` (or `--for 7d`, at most 90 days) stops that timeline source's
alerts and ends by itself; `pdw notifications mutes` lists mutes, `unmute` ends one early.
Its events read `status = 'muted'` in `marts_ops.notifications` and are never sent later;
queued deliveries skip as `suppressed` / `source_muted`. Mutation alerts are never muted.

**Acceptance is not display, and a tap is not a read.** `accepted_at` means push-service
acceptance; an Expo `provider_accepted` verdict means downstream handoff, not an OS
screen observation. `opened_at` is when the server first observed a tap upload;
offline uploads arrive later. Missing opens do not establish that a person ignored
anything. All absent timestamps in these marts are NULL.

Measure source sync delay separately from landing-to-push delay; a fast push worker
cannot compensate for a source polling slowly. Calendar event time is a scheduled
meeting time, not creation time. Unsupported native group-message links fall back to
the exact PDW event. iOS retains PDW's header identity and uses source artwork as a
thumbnail. See repository `docs/notifications.md` for rollout, limits and cohort SQL.

### Read/reply suppression

Before each send/retry, the worker checks synced source state. In
`marts_ops.notification_deliveries`, `status = 'suppressed'` is an intentional skip;
`error` is `already_read`, `already_replied`, `channel_disabled` (phone-reported off
Android channel), `channel_inferred_off` (listener-inferred off per-source Android
channel), or (Android deliveries only) `already_notified`: another app on the phone
already posted a notification for that event in `base_android_notifications.events`. None is a transport failure.
Gmail uses message labels/sent thread messages, Slack uses conversation or explicit
thread read cursors and same-thread replies, and Messages and Android Messages use
incoming read state and sent replies. Direct-chat later outgoing messages count as responses; unrelated
group posts do not. WhatsApp supports response evidence but not verified local read
state. Missing/unsynced evidence can still notify; a notification tap alone never
proves a source read. Existing accepted pushes cannot be recalled. The full source
rules and limits are in `docs/notifications.md`.
