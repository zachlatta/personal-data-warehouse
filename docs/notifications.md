# Timeline notification experiment

PDW captures **every newly inserted `direct` timeline event** and delivers eligible items to its
registered iPhone and Web Push devices. It captured `cc` as well until 2026-09-20: in the week
the experiment was on, Hacker News thread chatter (then `cc`) produced 17,908 pushes, Slack `cc`
1,136 at a 2% open rate with 651 of them over an hour old when sent, against 171 Slack `direct`
at 7% and 100 iMessages at 18%. `cc` is for reading, not paging. A recurring calendar invite
pages once per series, not once per expanded instance (one weekly team sync produced 53 pushes).
/notifications (the **alerts** tab) is
the control panel and recent delivery/open ledger; the phone app's Alerts tab
has the same global on/off switch and pages through the whole ledger. /pipelines shows the live notification health verdict.

This is an experiment, not yet a lossless or instant replacement for native
notifications. Leave original notifications available until you have tried the
sources that matter. The implementation does not change other apps' OS settings.

## Try it

1. Open the PDW phone app, apply the latest update in Settings, and allow
   notifications. Use **Send test push** to verify that installation's push setup.
   That existing manual test is not part of the timeline ledger.
2. On each computer, open /notifications in your usual browser and choose
   **Enable this browser**. Grant the browser and OS notification permissions.
   The page need not remain open, but the OS/browser must permit background push.
3. Choose **Start experiment** once. It affects all registered devices. Existing
   history is not replayed; a new device does not receive old queued alerts.
4. Tap real alerts. Check the ledger's observed opens. Try Slack threads, mail,
   calendar, and your actual message conversations before muting native apps.
5. **Pause all timeline notifications** stops capture and cancels queued work.
   An in-flight or already accepted push cannot be retracted. Paused arrivals
   are not replayed on resume. **Disable this browser** affects only that device.

Notification previews can expose message content on the lock screen and transmit
that content to the configured push provider. Set OS preview visibility to suit
your privacy preferences. The experiment deliberately includes CC, which can be
a high-volume tier.

## Device controls and automatic dormancy

`/notifications` and the phone Alerts tab list every registered device, including
its name, platform, app version, original registration, last observed tap and last
accepted send. **Stop alerts to this device** marks it `stopped`; **Resume this
device** marks it `active`. Rows are retained. Manual stops survive app opens and
registration refreshes; only an explicit resume clears them.

The single-account registry uses `DeviceDormancyDays` (14) as its inactivity window.
Before fanout, an active device becomes `dormant` only when its latest registration,
reported foreground, or observed notification tap is older than 14 days AND a
different active device has an observed tap within the last 14 days. A sole device,
or devices with no recent taps anywhere, stays active. Provider acceptance is not
activity. For pre-migration installs, original registration and existing tap history
are used; historical send timestamps cannot prove app use. Opening a dormant app
(foreground re-registration), re-registering it, tapping an alert, or choosing
resume activates it again. No history is replayed. A resume grants a fresh 14-day
grace period. A provider-invalid `disabled` device still needs registration or resume.
Dormancy is re-evaluated on every worker tick, including while paused. A dormant
device returns to active when no other active device has a tap within 14 days
(including when the witness is stopped, disabled, or its tap ages out). This
fallback does not count as app activity and never resumes a manually stopped device.

Each captured notification retains one compact `suppressed` delivery per dormant
or stopped device, with `error = device_dormant` or `device_stopped`. These rows omit
transport endpoints and alert payloads and do not attempt delivery. Individual
skips do not fail notification health, but if no device is active for a captured
notification, its event is `no_devices` and health reports `attention`, even when
suppressed skip rows exist (for example, all devices manually stopped).
This deliberately retains per-notification skip evidence at
the cost of one small ledger row per quiet device; it avoids duplicating content.
Already queued work checks device status again immediately before sending.
An in-flight provider request cannot be retracted. Registry changes log the safe
hashed device ID, never its push token. Other apps' notifications are unaffected.

Authenticated endpoints: `GET /api/notifications/devices` returns safe device
metadata; `POST /api/notifications/devices/status` takes `{id, status}` with
`status` equal to `stopped` or `active`. No endpoint deletes device rows. The app's
shared push-registry ensure runs once when the notification service starts,
adding `last_active_at` before requests or worker ticks. Python ensure uses the
same column definition. Reads rely on startup having completed; no status change
or dormancy transition runs DDL. No mart gains a required column.

## Muting one source

A source mute silences one timeline source's alerts (`slack`, `gmail`, ...: the
`source` column of `timeline.events` and `marts_ops.notifications`) until a stated
time, and then ends by itself. It is for a vacation or a noisy week: the mute
carries its own end, so nothing has to remember to turn alerts back on.

```bash
pdw notifications mute slack --until 2027-01-04T09:00:00-05:00 --reason vacation
pdw notifications mute gmail --for 36h      # or a duration, at most 90 days
pdw notifications mutes                      # every mute, active or ended
pdw notifications unmute slack               # end one early
```

The CLI calls the authenticated API: `GET /api/notifications/mutes`,
`POST /api/notifications/mutes` with `{source, until (RFC 3339), reason}`, and
`DELETE /api/notifications/mutes/{source}`. Rows live in `ops.notification_mutes`
(one per source; ending a mute sets `muted_until` to now and keeps the row).

- Only a source that has paged before can be muted, and the error lists the ones
  that have: a typo would otherwise mute nothing and look like it worked.
- While a mute holds, the worker fans the source's captured events out to no
  device and records them with `status = 'muted'`. A delivery queued before the
  mute (an Android hold, a retry) is skipped as `suppressed` / `source_muted`
  and its event reads `muted` too. Other sources keep paging.
- **Muted events are dropped, not delivered when the mute ends.** A week of
  Slack alerts arriving at once on the Monday back is not news, it is a flood
  that buries the first real message; the events themselves stay on the
  timeline and in Slack. Capture still records each one, so the ledger shows
  what the mute held back.
- Mutation alerts (`mutation_policy`) are not timeline notifications, and no
  mute holds them, the same as the global switch.
- The Go app creates the table at startup as well as the Python ensure path,
  because it deploys first and the worker reads the table every tick.

## What a tap can do

Both the phone and timeline use the same source-link builder, not competing URL
guesses. Navigation starts before telemetry networking.

| Source | Destination |
| --- | --- |
| Slack | Native workspace/channel/message link on iPhone, thread-aware web permalink on browsers |
| Gmail | Account-qualified web message link; no invented native Gmail message scheme |
| Calendar / Drive | Provider event/file URL; native handoff depends on the installed app and OS |
| Messages | Native one-to-one conversation when a usable phone/email handle exists |
| WhatsApp | Phone-number conversation when the JID contains a verified phone number |
| Unsupported/group/LID chat | Exact PDW timeline item, not a guessed person or unrelated conversation |

A conversation link is not an exact-message link. A successful URL launch is not
proof that the provider selected the expected message; test actual devices.
Browsers prefer HTTPS source links and otherwise open the exact PDW event.

iOS always retains **PDW's app name/icon in the notification header**. Source
artwork appears as a rich-content thumbnail through the existing notification
service extension. PDW cannot impersonate another app's notification identity.
Browsers likewise retain their own OS attribution. Icons are served by PDW;
source attribution/provenance is in the static notification-icons/README.txt.

## Already read or replied to

Immediately before **each device send and retry**, the worker checks current
synced source rows, not the captured timeline snapshot. A confirmed read or response
skips that delivery with status `suppressed` and `error = already_read` or
`already_replied` in marts_ops.notification_deliveries. These are intentional
skips, not failures. The web/mobile ledger shows separate read/reply skip counts.

- **Gmail:** no UNREAD label on that message, or a later SENT message in the same
  account/thread. Sending in another thread or account does not count.
- **Slack:** the conversation's read cursor covers a top-level message; a thread
  reply requires the parent thread's own explicit read cursor, never a channel
  cursor. A later message by the authenticated user in that exact thread counts
  as a response. In a one-to-one DM, a later top-level message also counts.
  Unrelated channel/group posts and other threads do not.
- **Messages:** an incoming message's is_read/date_read, or a later successfully
  sent message in the same one-to-one chat. A group response must explicitly
  quote the original message. Reactions and unsent messages do not count.
- **Android Messages (Google Messages on the phone):** an incoming text's `is_read`
  (the phone's own read state, uploaded again when it changes), or a later text Zach
  wrote in the same one-to-one chat. In a group it must reply to this text
  (`reply_to_message_key`). Reactions do not count. While Zach is in the conversation
  Google Messages posts no notification of its own, so the phone witness below has
  nothing to see; this check is what keeps a burst he was reading from paging him.
- **WhatsApp:** a later outgoing message in the same direct chat, or an explicit
  quoted response in a group. The synced data does not yet provide a verified
  local per-message read watermark, so read-only suppression is not claimed.
- Other sources and missing read/reply evidence still notify. Source query errors
  stop an unchecked send and surface through worker health.

A later direct-chat message is a conservative conversation-level response heuristic,
not proof that it answered each earlier question. Group suppression is narrower.
These checks use **synced evidence**: reading/replying in an app can still race its
next sync or the final provider request. Already accepted pushes cannot be recalled.
Notification taps alone are not proof that source content was read.

## Already shown on the Android phone

An **Android** delivery is also skipped, with `error = already_notified`, when another
app on **the recipient's own phone** already posted a notification for the same event
(`base_android_notifications.events`, from the phone's notification listener). iOS and
web deliveries are unaffected: the phone's evidence says nothing about them.

**Which phone.** The app stamps every alert it draws with its delivery id
(`pdw.delivery_id`, a string extra the listener uploads). A push device's phone is the
listener `account`/`device` that recorded PDW's own alert for an earlier delivery to that
push device, within the last seven days. A device with no such alert (an app build that
does not stamp, a phone without the listener, nothing shown lately) has no known phone and
gets every alert. Another phone's notifications never decide it. The stamp is native code
(`mobile/plugins/with-messaging-notifications.js`): it reaches a phone with a new native
build, not an OTA update, and until then that phone gets every alert.

**Which event.** It is the same event when either:

- the phone's notification is a MessagingStyle one carrying a message at the event's own
  millisecond (chat apps stamp each message with its send time) **and** that message's
  sender is the alert's actor or its text opens with the same 20 characters as the
  alert's snippet. The millisecond alone is not enough, since two apps' messages can
  share one; or
- the phone's notification carries a message within a minute of the event from the
  alert's actor whose text opens with the same 20 characters (at least 10 of them):
  sender and words together, for an app whose clock disagrees with the source's; or
- it was posted after the event, names the actor in its title and opens its text like
  the alert's snippet (at least 10 characters), MessagingStyle or not; or
- it shows the alert's title (an email app shows the subject) and the first 30
  characters of the alert's text, of which there must be at least 10; or
- it shows the alert's title (at least 8 characters) and nothing else, the way a mail
  app posts a message it has no preview for (or with the subject cut short, keeping at
  least 20 characters), under a title naming the sender: the actor's address, or a
  word of three or more characters from its local part. A bare subject from no named
  sender, or a subject above a different body, is not proof of the same email; or
- for a calendar invite (`source = 'calendar'`), it shows `"Invitation: <title>"` (or
  `"Updated invitation: <title>"`) either under a title naming the organizer, or (when
  the title is at least 8 characters) with the structured `" @ "` date suffix
  (`"Invitation: <title> @ ..."`), so calendar invite emails still match even when the
  organizer's email local part is initials rather than their display name.

Both sides are compared lower-cased, with whitespace folded and invisible format
characters (zero-width spaces, soft hyphens) dropped; chat text also drops a leading
list bullet.

Any package but PDW's own counts, and group summaries do not. The notification must be
posted between two minutes before the event (ten minutes before `landed_at` for
calendar invites, because calendar sync polls on a five-minute schedule while mail push
arrives in seconds) and ten minutes after it: a later one that repeats the subject and
body is another event, also when this alert is retried or recovered after it appeared.

Which app showed it is deliberately not checked. The question is whether the phone
already told Zach, not which sources have an app: an app can hold back some of its
source's messages (Slack, for one, while the desktop is active, and per channel), so a
per-source list would either drop messages nobody else showed or keep paging duplicates.
The per-event check needs no edit when an app is installed, muted or removed.

**Fail open.** If the phone's notifications cannot be read, the worker logs a warning
and sends, and the delivery's `error` reads `phone_witness_unchecked` (an accepted
delivery, not a failure; Expo's receipt keeps the note). Each phone lookup (which phone a
device is, and whether that phone showed the event) has its own short deadline
(`DefaultWitnessTimeout`), so a slow lookup ends as an unchecked send instead of spending
the worker pass's deadline. The read/reply checks above, by contrast, stop the attempt.

**Query shape.** The phone lookup (`phoneOfDevice`) reads PDW's own recent rows once,
extracts each stamp once, and probes the delivery's primary key per stamp through
`LATERAL ... LIMIT 1`. Joining the listener rows to the delivery table directly let the
planner rescan the deliveries for every PDW row, parsing `raw_json` on each pair, which is
slowest exactly when nothing is stamped yet. Check a change here with
`EXPLAIN (ANALYZE, BUFFERS)` against production-sized tables, with the parameters hidden
from the planner (`(SELECT 'value'::text)`), as a prepared statement's generic plan sees
them.

**The hold.** So the other app's notification can be posted and uploaded before the
check runs, an Android delivery **to a device whose phone is known** is created with
`next_attempt_at` 90 s after the event (`PhoneWitnessHold`), or 4 minutes after
`landed_at` for calendar invitations (`CalendarWitnessHold`, because mail invitation
alerts and phone notification listener uploads can lag several minutes behind calendar
sync), or after `landed_at` when that was earlier or the event has no time (a calendar
invite carries the meeting's start). A delivery fanned out later than that is not held,
and neither is a device with no known phone (or whose lookup failed): there is no
evidence to wait for, so it is sent as soon as it is fanned out. Both holds must stay
under the pending cap in `marts_ops.notification_health` (which flags a pending delivery
whose `next_attempt_at` passed more than two minutes ago, or any delivery still pending
after six minutes);
`test_the_phone_witness_hold_ends_before_health_calls_a_pending_delivery_stuck` pins
both. A witness that lands after the hold is missed, and the alert is sent.

## Disabled Android notification channels

If a user turns off one of PDW's per-source Android notification channels in OS Settings
(for example, leaving native apps to handle mail or messages), PDW stops sending to that
channel instead of pushing into OS silence:

- **Phone-reported off (`error = channel_disabled`).** On Android registration
  (`POST /api/push/register`), the mobile app inspects its channels via
  `Notifications.getNotificationChannelsAsync()` and reports any channel with
  `importance === 0` in `disabled_channels` (stored alongside `channels_updated_at` on
  `private.push_devices`; older builds that omit the field leave stored state intact,
  and an explicit empty list clears it). Deliveries targeting a listed channel are
  suppressed immediately with `status = 'suppressed', error = 'channel_disabled'` and
  no witness hold.
- **Listener-inferred off (`error = channel_inferred_off`).** For per-source channels
  only (`messages`, `mail`, `calendar`, `slack`, `whatsapp` — never `default` or
  `mutations`), when the app has not yet re-registered a channel toggle, the worker can
  infer that a channel is off if at least 2 of the newest 3 settled `provider_accepted`
  sends to that channel within the last 7 days (after `channels_updated_at`) never
  appeared on the phone, **and** all of these hold:
  1. **Per-send listener liveness:** for each of those missed sends, the phone's
     notification listener recorded at least one `posted` notification (from any app)
     within 15 minutes before AND within 15 minutes after the send — so a listener
     outage followed by recovery cannot falsely trigger suppression;
  2. **PDW push-path liveness:** no PDW alert posted on that channel since the oldest
     live miss, while another PDW channel posted on the same phone after the newest
     live miss; and
  3. **7-day expiry:** the look-back is bounded to 7 days, so an inferred-off state
     cannot stick indefinitely without either fresh confirmation or explicit
     device-reported `disabled_channels`. Re-opening the PDW app after toggling a
     channel advances `channels_updated_at` and clears inferred-off immediately.

Both `channel_disabled` and `channel_inferred_off` are intentional skips (counted under
`suppressed_channel` in `/api/notifications`), not transport failures.

## Capture, retry and evidence semantics

- An AFTER INSERT trigger captures the bounded source snapshot in the source
  transaction. A rollback produces no alert. Only `direct` inserts qualify:
  edits, enrichment, reclassification and update-only backfills never notify again.
  A genuinely new historical insertion **does** qualify while enabled.
- Installation starts paused. The state lock serializes capture/fanout with pause.
  Trigger installation uses a bounded DDL lock and does not re-lock the large
  timeline on every normal sync.
- The app worker drains every five seconds, atomically fixes the recipient set,
  and uses exclusive, expiring, fenced delivery leases. Six send attempts are
  allowed with bounded exponential delays. Invalid devices are retired.
- There is one outbox row per timeline key and one delivery row per device.
  Network ambiguity or a process crash can still cause an at-least-once resend.
  Stable collapse IDs/tags reduce duplicates; **exactly-once display is not
  promised**. Separate timeline rows for duplicate provider data remain separate.
- accepted_at means Expo/the Web Push service accepted the request. Expo
  receipts are checked after 15 minutes; provider_accepted means the provider
  accepted handoff, **not** that the screen displayed anything. Missing receipts
  become unknown after 23 hours. A final provider error is retained too.
- opened_at is the server's first observation of a tap, not a read receipt or
  the physical tap time. Offline uploads arrive later. Phone Keychain records
  have a replayable enqueue journal; browsers retain taps transactionally in
  IndexedDB. Phone uploads retry on PDW foreground; browsers retry on new pushes
  or focus/online events on the notification page. OS background limits still apply.
- Missing opens can mean ignored, dismissed, offline, an old app build, disabled
  background execution, lost local storage, or undelivered. Do not label them
  “ignored” without independent evidence.
- A delivery-specific HMAC capability authorizes only an idempotent open stamp.
  It cannot read content. Service workers never store the warehouse bearer.
  Rotating PDW_SECRET_TOKEN invalidates old pending open capabilities.
- Ledger history is retained, not automatically pruned. Device endpoints,
  subscriptions, capabilities and rendered private transport payloads are hidden
  from the read-only query role. Public marts expose safe outcome fields and
  translate every epoch timestamp to NULL.

## Measure and iterate

Use marts_ops.notifications, marts_ops.notification_deliveries,
marts_ops.notification_health, and marts_ops.notification_coverage. Notification
instrumentation is explicitly classified as state, not another real-world
timeline event; it must not create a notification feedback loop.

Start with health and coverage:

~~~sql
SELECT * FROM marts_ops.notification_health;
SELECT * FROM marts_ops.notification_coverage;
~~~

`marts_ops.notification_health` keeps its original 7 columns (for rollback-safe
`CREATE OR REPLACE VIEW`) and reconciles the last 24 hours of `provider_accepted`
Android pushes **on enabled channels** against `base_android_notifications.events`
(`android_accepted_24h`, `android_posted_24h`, `android_missing_24h`). Companion view
`marts_ops.notification_coverage` counts deliveries skipped or dropped on disabled
channels separately in `android_channel_disabled_24h` and summarizes per-source coverage
in `coverage_summary` and `source_coverage` (`covered_by`: `pdw`, `original_app`, `muted`,
or `none`, excluding Google Calendar `REMINDERS` as invitation coverage;
`pdw_channel_state`: `enabled`, `reported_off`, or `inferred_off` so inferred-off channels
stay plainly visible and distinct from phone-reported `disabled_channels`). Both views
mirror the worker's per-send listener-liveness guard and 7-day expiry so a listener outage
followed by recovery stays visible in `android_missing_24h` and flips `status` to
`attention` rather than being hidden as disabled. To avoid false alarms while the phone is
offline or between upload batches, only deliveries accepted more than 15 minutes ago and
at least 2 minutes before `LEAST(max(synced_at), max(event_at))` on
`base_android_notifications.events` are evaluated, matching phone events in
`[accepted_at - 10s, accepted_at + 12h)` (bounded by `event_at >= now() - interval '24 hours 10 seconds'`).
Chat pushes (`payload ? 'android_style'`) match by `pdw.delivery_id`, `pdw.event_ids` (newline-delimited
string extra), top-level `text`, or `messages[]` element text; non-chat pushes match on
`channel_id IN ('default', 'mail', 'calendar', 'mutations')` by `pdw.delivery_id` or `title` and `text`. When `android_missing_24h > 0`, `status`
becomes `attention` and `error` reports how many accepted Android alerts never appeared on
the phone. (In the 2026-10-28..11-06 audit of 861 chat and 715 non-chat Android pushes,
66 delayed chat alerts arrived on reconnect, 69 view-matched / 71 exact-timestamp chat
alerts and 234 non-chat alerts never reached the phone—64/62 chat and 215 non-chat inside
six windows where `com.zachlatta.pdw` hit Android's 50-notification per-package limit,
5–9 chat alerts in sub-second bursts, and 2 unexplained non-chat drops on
2026-11-02 20:01..20:05Z when ~5 notifications were active in the shade.)

Compare device-delivery cohorts by source and tier, allowing a day for opens:

~~~sql
SELECT n.source, n.priority, d.transport,
       count(*) AS attempts_to_devices,
       count(*) FILTER (WHERE d.accepted_at IS NOT NULL) AS accepted,
       count(*) FILTER (WHERE d.opened_at IS NOT NULL) AS observed_opens,
       count(*) FILTER (WHERE d.status IN ('failed','unknown')) AS failed_or_unknown,
       round(100.0 * count(*) FILTER (WHERE d.opened_at IS NOT NULL)
             / NULLIF(count(*) FILTER (WHERE d.accepted_at IS NOT NULL), 0), 1)
         AS observed_open_percent_of_accepted
FROM marts_ops.notifications n
JOIN marts_ops.notification_deliveries d ON d.notification_id = n.id
WHERE n.created_at >= now() - interval '8 days'
  AND n.created_at < now() - interval '1 day'
GROUP BY n.source, n.priority, d.transport;
~~~

The denominator is per device, not per unique event or person. An observed open
can arrive even when a provider acknowledgement was lost; investigate rather
than silently clamping a rate.

Separate warehouse-to-push delay from the source's upstream sync delay:

~~~sql
SELECT n.source,
       percentile_cont(0.5) WITHIN GROUP
         (ORDER BY extract(epoch FROM d.accepted_at - n.landed_at)) AS push_p50_seconds,
       percentile_cont(0.95) WITHIN GROUP
         (ORDER BY extract(epoch FROM d.accepted_at - n.landed_at)) AS push_p95_seconds
FROM marts_ops.notifications n
JOIN marts_ops.notification_deliveries d ON d.notification_id = n.id
WHERE n.created_at >= now() - interval '1 day'
  AND d.accepted_at IS NOT NULL
GROUP BY n.source;
~~~

For message sources, compare landed_at - occurred_at separately. Calendar
occurred_at is the scheduled meeting time, not creation time, so that subtraction
does **not** measure calendar sync latency.

A pre-rollout stratified sample of 44 direct/cc rows across six sources on
2026-09-09 found 34 source links and 10 honest PDW fallbacks (three Messages
groups and seven WhatsApp group/LID chats). All 10 Slack samples had native
message links. The largest rendered preview was 1,160 UTF-8 bytes before the
transport envelope. This is a small quality sample, not a coverage guarantee.
Past-day message activity also showed minutes of upstream landing delay and
hundreds of Slack CC events; a five-second push worker cannot erase that delay
or make CC quiet.

## Operator setup and verification

Python owns DDL through ensure_timeline_tables; the catalog is the sole schema
authority. The Go app runs delivery alongside HTTP and shuts down with it.
Deploy both app and Dagster revisions, and verify the trigger and live heartbeat
rather than assuming a webhook completed.

Native delivery uses the existing Expo credentials/token registration. For Web
Push, set a persistent matching P-256 VAPID pair in the **app's runtime env**:

- PDW_WEB_PUSH_PUBLIC_KEY: base64url unpadded uncompressed P-256 public point
- PDW_WEB_PUSH_PRIVATE_KEY: base64url unpadded 32-byte private scalar

Do not rotate VAPID keys casually: existing subscriptions are bound to them and
must re-register. Missing keys disable web registration; partial or mismatched
keys fail startup. Never put keys in git, a browser, or a test fixture.

The authenticated API is /api/notifications (newest first, `limit` up to 500,
`before=<next_cursor>` to page; the cursor is the `(created_at, id)` keyset so a
burst created in one instant is neither skipped nor repeated), with POST
/settings, /web/register, and /web/disable. Only /opened is capability-authenticated
instead of bearer-authenticated. Request bodies are bounded and strict.
Subscription destinations are allowlisted push services, with redirects refused.

Before landing changes:

~~~sh
uv run pytest
(cd app && go test ./...)
(cd mobile && npx tsc --noEmit && npx expo lint && npm test)
~~~

Also inspect desktop and phone-width layouts and test actual delivery, the
notification image, cold-start/background taps, and offline opens on hardware.
Automated transport tests and source-link sampling cannot prove OS display.
