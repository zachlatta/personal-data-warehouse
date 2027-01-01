# Sources: where each domain starts

Every source lands in `timeline.events` (search first), has a faithful `base_<source>`
copy, and — where several sources describe one thing — a conformed `marts_*` read view.
Start at the mart when one exists; drill to `base_*` from a hit's `source_table`/`source_pk`.
{{if .CLI}}Run `pdw columns <relation>`{{else}}Call `describe_table`{{end}} before writing SQL against any of these.

## Mail (Gmail)

- `base_gmail.messages` — one row per message; `from_address` is text,
  `to_addresses`/`cc_addresses`/`bcc_addresses` are `text[]`; bodies in `body_text`/`body_html`.
- `base_gmail.attachments` — attachment metadata with `storage_file_id` for the bytes.
- `marts_inbox.gmail_threads` — the inbox as threads, for triage.
- `base_gmail.labels` (`label_id` → `name`, so `messages.label_ids` reads as names) and
  `base_gmail.filters` (`criteria_json`, `action_json`, `add_label_ids`) — the mailbox's
  current labels and rules, snapshotted every 30 minutes; filter on `is_deleted = 0`.
- Search scope `gmail`. A Gmail hit's `timeline.context()` is its thread.

**Recent-email review:** pull a bounded local-time window of `timeline.events` with
`priority IN ('self','direct','cc')`, newest first; identify correspondence involving
Zach; narrow to `source = 'gmail'` for those threads; open a thread only to confirm
recipients and whether Zach already replied. Do not lead with automated mail unless asked,
and state the window and freshness.

## Chat (iMessage/SMS, WhatsApp, Slack)

- `marts_messages.messages` — iMessage, SMS and WhatsApp together, senders resolved
  through `marts_contacts.contact_points`; `marts_messages.apple_messages` and
  `marts_messages.whatsapp_messages` per source.
- `base_apple_messages.messages` (+ `chats`, `handles`, `chat_handles`, `chat_messages`,
  `attachments`); `base_whatsapp.messages` (+ `chats`, `chat_participants`, `contacts`,
  `media_items`).
- Slack: `base_slack.messages` (time column `message_datetime`), `conversations`, `users`,
  `files`, `message_reactions`, `teams`; `marts_inbox.slack_items` for what is unread or
  waiting; `marts_slack.huddles` for huddle metadata. Topic `slack`.
- Search scopes `apple_messages`, `whatsapp`, `slack`. A chat hit's `timeline.context()` is
  the rest of that chat; a Slack hit's is its thread or channel.

## Calendar and contacts

- `base_google_calendar.events` — every calendar Zach owns (not ones shared with him); expanded recurring instances.
- **Look someone up in `marts_contacts.people`**: every card in the Apple, personal Google and
  work Google books, grouped into `person_id` by email or phone, never by name. One value on
  cards whose names differ links nothing (it is in their `shared_identifiers`); differently
  named cards join only when they share two values. Read every card of a match, and the
  `is_preferred = 1` one first (personal Google, then Apple, then work Google). `match_status`
  is 'single'; 'copies' (one card per book, names agree); 'names_differ' (a corroborated
  variant: check `person_names`); 'duplicate_cards' (one book has several same-named cards); or
  'ambiguous' (conflicting names without corroboration: separate candidates, no preferred card).
  ```sql
  SELECT person_id, match_status, is_preferred, book, display_name, person_names, shared_identifiers
  FROM marts_contacts.people
  WHERE person_id IN (SELECT person_id FROM marts_contacts.people WHERE display_name ILIKE '%ada%')
  ORDER BY person_id, book_rank;
  ```
- `marts_contacts.person_points` — each person's emails and phones with every raw spelling, the
  `books` that hold them and `missing_from_books`, where the books disagree. Look up a number or
  email by `normalized_value`, the same key as `marts_contacts.contact_points` (lowercased
  email; phone digits with country code), to get every person holding it:
  `SELECT * FROM marts_contacts.person_points WHERE normalized_value = '15555550123'`.
  `point_status = 'shared_with_other_people'` (a card's shared_identifiers in the people view)
  is an office or family value: it links no cards, so never call it one person.
- `marts_contacts.contacts` — one row per card; `marts_contacts.contact_points` — one row per
  card and normalised phone or email (`point_labels`, `is_primary`), which other sources join
  through. Raw cards: `base_apple_contacts.cards`, `base_google_contacts.cards`.
- `marts_calendar.events_with_voice_memos` / `marts_calendar.unmatched_voice_memos` —
  meetings joined to the recordings made during them, from every voice source, one row each.

## Files, notes, photos

- `base_google_drive.files` with extracted text in `derived_documents.google_drive_file_texts`;
  search scope `drive`. A file id found in a URL or an email searches with `exact`. To upload,
  create a folder or change sharing, see `google_drive.*` in the mutations topic.
  Folder rows include My Drive and configured shared-drive roots, refresh every sync,
  and have `exclude_reason='folder_metadata'` (background, no extracted text).
  Filter out `mime_type='application/vnd.google-apps.folder'` to count content files.
  Files others shared with Zach, and files in shared drives, are not synced on purpose:
  they are other people's.
- `base_apple_notes.notes`, `.revisions`, `.attachments` (call recordings and voicemails are
  audio attachments and are transcribed through the voice pipeline).
- `marts_photos.photos` — one row per deduplicated logical photo with its AI caption;
  `marts_photos.files` every rendition; raw in `base_apple_photos.files` (iPhone, to
  2026-10-23), `base_android_photos.files` (the Pixel's camera, screenshots and saved
  images, from the phone) and `base_mac_screenshots.files` (the screenshots taken on the
  Macs). Search scope `photos` (`self`).
- `marts_files.attachments` — one conformed row per attachment from Gmail, WhatsApp,
  iMessage, Android texts, Apple Notes, Claude Duet and Slack, with `content_sha256`, `is_stored`,
  `not_stored_reason` and the `storage_*` columns; enrichment text in `derived_enrichment.file_attachment_enrichments`.
  Bytes: {{if .CLI}}`pdw call get_object --data '{"storage_file_id": "<id>"}'`{{else}}`get_object` with the `storage_file_id`{{end}} (a Slack `F…` file id works directly).
  Fetch the returned `download_url` with `curl`, the Python requests library or `wget`, not Python's
  `urllib`: the public edge rejects urllib's default User-Agent with a 403 that looks
  like an expired link. Verify the SHA-256 the response carries.

## Voice recordings and transcripts

- `marts_voice_memos.recordings` — one row per recording from every voice source (Apple
  Voice Memos, Google Recorder on the Pixel from 2026-10-23, a second recorder, Notes
  audio) with `title`, `summary`, `transcript`,
  `participants_json`, `action_items_json` and the calendar match; `marts_voice_memos.transcript_segments`
  the speaker-labelled utterances. Search scope `voice_memos`/`transcripts`. Both name the
  speech model that produced the transcript in `transcript_model`.
- `marts_voice_memos.sessions` — one row per event: back-to-back recordings that an agent
  judged to be one event (a memo stopped and restarted) merged into one `title`, `summary`,
  `transcript`, `participants_json` and `action_items_json`; `recording_ids` lists the members.
- `base_google_recorder.recordings` — the Pixel's Recorder rows, with Recorder's own place
  name in `location_name`; read transcripts through the mart (`source = 'google_recorder'`).
- `marts_voice_memos.start_screenshots` — the phone screen Zach was looking at as he
  started a Pixel memo (taken by the volume-up gesture; absent when the phone was locked):
  join on `(source, account, recording_id)`, open the image with `get_object(storage_file_id)`.
  It may be unrelated to the memo.
- `recorded_at` is when recording started, as an absolute time. Before 2026-10-16 Apple
  memos stored the phone's local clock as UTC (4-5 h early); memos still on the Mac were
  corrected, so an old memo that reads oddly early may be one that was not.
- The speech model sometimes mishears one organisation name ("Hack Club" as "HackPad");
  search both spellings when completeness matters.

## Home (thermostat)

`base_resideo.thermostats` is each thermostat now: temperature, setpoints, mode, polled every
five minutes (`last_polled_at`). `base_resideo.thermostat_readings` has one row per CHANGE, not
per poll, so the value at a moment is the newest row at or before it, and an average over rows
is wrong. `has_outdoor_reading = 0` means `outdoor_temperature` is absent, not zero degrees, and
`indoor_humidity = 0` means not reported (a T5 has no humidity sensor). On
the timeline these are source resideo events at `noise`. To change a setpoint, see
`resideo.set_thermostat` in the mutations topic.

## Driving (comma.ai)

`base_comma.routes` is one row per drive of the car's comma device: `start_at`, `end_at`,
`distance_miles` (miles), start and end coordinates. Kept from 2026-11-05 on; earlier drives are
gone, but `base_comma.devices` holds comma's lifetime and trailing-week totals. `has_gps = 0`
means the coordinates are absent, not 0,0. `base_comma.route_points` is each drive's GPS track
at 1 Hz (`recorded_at`, `latitude`, `longitude`, `speed_mps` in metres per second), joined on
`route_name`; where was the car at a time is the nearest point. On the timeline these are
source comma, kind drive, at `self`.

## Health (WHOOP)

Two sources for one wearable: `marts_health.cycles`, `.sleeps`, `.recoveries`, `.workouts`
conform them and translate every unit and sentinel; `base_whoop_private.*` holds the
six-second heart rate, hypnogram, journal and trend documents the public API lacks.
Healthspan (WHOOP Age, Pace of Aging, the contributors behind them, weekly), Advanced Labs
biomarkers and WHOOP Coach chats are `marts_health.healthspan_weeks`, `.healthspan_contributors`,
`.lab_results` and `base_whoop_private.coach_messages`.
Read topic `health` before quoting a number — the unit traps are 1000x errors.

## Finance

`marts_finance.net_worth` (with `staleness` per line), `net_worth_history`, `accounts`,
`transactions` (signed: positive = inflow), `commitments`, `security_transactions`,
`tax_lots`, `position_coverage`, `investment_holdings`, `liabilities`; the ledger facts in
`derived_finance.*`; raw Plaid in `base_plaid.*`, raw SimpleFIN in `base_simplefin.*` (the
same institutions, opposite sign conventions, reconciled by the ledger) and uploaded statements in
`base_manual_finance.documents` with agent extractions in `derived_finance.document_extractions`.
Read topic `finance` before quoting a total: several guards deliberately withhold a number.

## Hacker News

`base_hacker_news.items` is one row per archived item (story, comment, job, poll), keyed by
HN's `item_id`; `account` is the HN username. It holds Zach's own stories and comments,
everything he upvoted, favorited or hidden, and the **complete discussion** under every
one of those stories — not a mirror of all of HN, so absence here says nothing about HN.
`base_hacker_news.user_items` says WHY an item is archived (`relation` in `submitted`,
`favorited`, `upvoted`, `hidden`; `removed_at` is 1970 while live). `root_story_id` groups
a whole thread; `body_text` is the decoded body, `text` the raw HTML. Timeline source
`hacker_news`, search scope `hacker_news`: his items and anything he acted on are `self`,
replies to him `direct`, the rest of a thread `noise`; `timeline.context()` returns the thread.

## X (Twitter)

`base_x.posts` is one row per post archived for his account (`account` is his handle,
lowercased): `author_screen_name`, `created_at`, `text` (a repost carries `RT @handle: ` and
the whole reposted text), `conversation_id` (the thread), `in_reply_to_*`, `quoted_post_id`,
`retweeted_post_id`, `is_retweet`/`is_quote`/`mentions_account` (0/1) and the counts as last
read. `base_x.user_posts` says WHY (`relation` in `authored`, `liked`, `bookmarked`,
`mentioned`); X stamps no time on a like or bookmark, so `discovered_at` is when the uploader
first saw it and `sort_index` is X's own order (larger is newer). A post with no relation rode
along as context: the post he replied to, quoted or reposted. `base_x.notifications` records interactions with his account from the full notifications
timeline (`interaction_type` in `like`, `repost`, `reply`, `quote`, `mention`, `follow`,
`other`, with `primary_actor_*`, `actors_json`, `target_post_id`). Because X groups and truncates notification actors, `base_x.post_engagements` stores **one row
per `(post_id, actor_user_id, engagement_type)`** (`engagement_type` in `repost`, `quote`,
`reply`, `like`), expanding every grouped notification actor and reading `Retweeters`, quote
search, and `TweetDetail` directly (deduped across syncs; `occurred_at` is the
tweet/notification time or `first_seen_at` when X stamps none). Who reposted my posts:

```sql
SELECT e.occurred_at, e.actor_screen_name, e.actor_name, e.post_id, left(p.text, 100) AS post
FROM base_x.post_engagements e
LEFT JOIN base_x.posts p ON p.account = e.account AND p.post_id = e.post_id
WHERE e.engagement_type = 'repost'
ORDER BY e.occurred_at DESC
LIMIT 100;
```

Filter `e.engagement_type IN ('repost', 'quote', 'reply')` for all three, or add
`AND e.post_id = '<id>'` for one post. `base_x.posts` keeps only the newest counts; their
history is `base_x.post_metric_snapshots`, one row per read of his own post (posts, quotes,
replies; not reposts) whose counts moved, `observed_at` the read. A post's curve, for "why did
this do well":

```sql
SELECT observed_at, view_count, like_count, retweet_count, quote_count, reply_count, bookmark_count
FROM base_x.post_metric_snapshots
WHERE post_id = '<id>'
ORDER BY observed_at
LIMIT 500;
```

Only posts the uploader re-reads gain rows: its newest posts page, plus his posts embedded
in the quotes and notifications it reads. `marts_ops.x_post_engagement_coverage` compares each post's newest `retweet_count`/
`quote_count` with the reposters/quoters recorded (`repost_gap`, `quote_gap`,
`coverage_status`). `base_x.followers` tracks current and past followers
(`is_following = 1` active, `0` unfollowed with `unfollowed_at` when noticed; `first_seen_at`,
`last_seen_at`); `base_x.follower_events` logs every follow and unfollow transition over
time (`event_type` in `followed`, `unfollowed`; `is_initial_snapshot = 0` for post-baseline
events). Timeline source `x`, search scope `x`: his posts, replies, reposts, likes and
bookmarks are `self`, replies/mentions/quotes `direct`, per-person reposts (`kind = 'post_engagement'`),
likes/follows/unfollows `cc`, context and system notices `noise`; `timeline.context()` returns
the thread. No DMs. Likes or bookmarks he took back stay.

## GitHub

`base_github.issues` is one row per issue or PR (`is_pull_request = 1`) Zach is involved in
(opened, commented, mentioned, assigned, reviewed); `account` is his login and `repo` +
`issue_number` name it. `base_github.comments` is the whole thread by anyone (`comment_kind`
`issue_comment`, `review`, `review_comment`); `base_github.commits` his authored commits (default
branches); `base_github.events` his 90-day activity feed. Timeline source `github`, search scope
`github`, `context` = `repo#number`: his acts are `self`, a person on his issue or PR or
@-mentioning him `direct`, a thread he was active in that month `cc`, bots `noise`. Prefer these
rows over GitHub notification emails in Gmail, which are `noise`.

## Web browsing (Chrome, Brave, Safari)

`base_browser_history.visits` is one row per visit from the Mac's browsers, every profile:
`browser` (`chrome`/`brave`/`safari`), `profile`/`profile_name`, `device`, `url`, `host`,
`title`, `visited_at`, `transition` (Chromium's `typed`, `link`, `reload`, …; empty for
Safari), `search_term` (set on a web search). `is_redirect`/`is_synced` are 0/1; a synced
visit came from another device (Safari via iCloud includes the phone). Chrome keeps ~90
days, Safari ~a year, so older history never existed here. Clearing a browser's history keeps
its archived visits and restarts `visit_id`: name one visit by `visit_id` and `visited_at`. Timeline source
`browser_history`, search scope `browser_history`, all `self`: kind `search` for a search,
`visit` for a page view. The timeline skips redirect hops, subframes, reloads and
revisits of one page within 30 minutes; query `base_*` for every visit.

## Texts on the Android phone

`base_android_messages.messages` is one row per SMS, MMS or RCS message on the Android phone
(`device` `pichu`) from the switch on 2026-10-23 16:00 EDT; earlier texts are
`base_apple_messages`. Columns: `message_at`, `is_from_me`, `sender_address`, `sender_name`,
`chat_key` (the conversation), `chat_name`, `is_group`, `body_text`, `parts` (jsonb),
`protocol_name` (`sms`, `mms`, `rcs`), `message_kind` (`text`, `attachment`, `reaction`,
`system`), `reaction_emoji` + `reacted_message_key`, `reply_to_message_key`, `edited_at`,
`receipt_read_at`, `link_url`; the rest of Messages' detail (read receipts per recipient,
reaction tallies, link previews) is in `raw_json`. Files are `base_android_messages.attachments`
(`file_status`, `storage_file_id`) and `marts_files.attachments`. `marts_messages.messages`
includes the texts (source `android_messages`). Timeline source `android_messages`, kind `message`.

## Phone notifications (Android)

`base_android_notifications.events` is one row per notification event on the Android phone
(`device` `pichu`, from 2026-10-24): `event_type` `posted` (new, or an update whose text
changed), `removed` (with `removal_reason_name`: `click` is a tap, `cancel` a swipe,
`app_cancel` the app) or `active` (already showing when the listener connected). Rows with
`event_source` `system_log` are what happened on screen, keyed by `notification_key`:
`visibility`, `expansion`, `clicked`, `action_clicked`, `alert`, `canceled`, `heads_up`, plus
`shade_opened`/`shade_closed`, `screen`, `status_bar`; `exposure_ms` is time seen, details in
`raw_json`. `interruption_filter` is Do Not Disturb. Columns:
`package_name`, `app_label`, `title`, `text`, `big_text`, `messages` (jsonb thread:
sender, text), `category` (`msg`, `email`, `call`, …), `channel_name`, `is_ongoing`,
`posted_at`, `notification_key` (one notification across its events). Timeline source
`android_notifications`: kind `notification` is each notification's first appearance with
each text (a one-to-one message or call from a person `direct`, a group conversation `cc`,
ongoing and the PDW and Intelligence apps' own alerts `background`, the rest, including texts
from short codes, toll-free numbers and HCB's receipt bot, `noise`); kind `opened` is a tap and `notification_action` a button,
expansion, swipe or snooze, both `self`. Texts themselves are
`base_android_messages`. Android redacts one-time codes and other sensitive notifications for this listener.

An `alert` row's values are JSON numbers: `(raw_json->>'buzz')::numeric = 1` vibrated, `'beep'` made a
sound, `'blink'` lit the light; `'mute_reason'` is Android's code for why it was silent (0: not muted),
`'politeness'` how far it was quieting a busy app, and from 2026-11-20 there are
`'notification_light_reason'` and `'priority_light_reason'`. Alert rows from 2026-11-20 into December 2026
were stored with these shifted and are corrected from `raw_json->>'log_line'` (a corrected row has
`raw_json->'before_correction'`); one whose `notification_key` still ends `,<n>,<n>` is not corrected yet.
Repeated buzzes and beeps the phone dropped in that period, until the first alert with
`raw_json->>'listener_version'` 2, cannot be recovered: those counts are a minimum.

## Screen time (Android)

`marts_android_screen_time.daily_usage` is Android's own daily screen time, one row per device
(`device`, the Pixel is `pichu`), bucket and app or device-level counter: `usage_kind` `app`
has `package_name`, `app_label`, `total_time_in_foreground_ms`; `usage_kind` `device` has
`usage_event_type_name` `SCREEN_INTERACTIVE` (`total_time_ms` = screen-on time) and
`KEYGUARD_HIDDEN` (`total_time_ms` = unlocked time, `event_count` = unlocks). Buckets are
Android's rolling windows, `bucket_start_at` to `bucket_end_at` (about 24 h, not midnight to
midnight), so a total belongs to its bucket; for a calendar day, pair events. Never sum
`base_android_screen_time.daily_usage`: it stores one bucket again each time Android moves its start.
`base_android_screen_time.events` is every usage event (`usage_event_type_name`
`ACTIVITY_RESUMED`/`ACTIVITY_PAUSED` per `package_name`, `SCREEN_INTERACTIVE`,
`KEYGUARD_HIDDEN`, ...) at `event_at`. Android keeps about ten days, so a device's history
starts ten days before its first upload (`pichu`: from its setup on 2026-10-23). Not on the timeline.

## OpenWhoop (1 Hz heart rate and RR intervals)

`base_openwhoop.hr_samples` is the Pixel's OpenWhoop app's own strap readings: heart rate
about once a second at `sample_at` with beat-to-beat intervals in `rr_intervals_ms` (ms).
Read it through `marts_health.heart_rate_seconds` (one value a second, gaps filled from
WHOOP), `marts_health.heart_rate_samples` (beside WHOOP's six-second series),
`marts_health.rr_intervals` (one row per beat) and `marts_health.workout_heart_rate_samples`,
which keep only valid rows: `source = 'ble_v0'` (before 2026-11-30) is not heart rate.
`base_openwhoop.daily_cycles` and `.activities` are the app's estimates, not WHOOP's scores.
`marts_health.strap_sensor_samples` is motion, skin temperature and SpO2 per second, decoded
from `base_openwhoop.raw_ble_frames`, which holds the strap's other frames as raw bytes;
`.strap_events` has its wrist, battery and link events. Not on the timeline; see topic `health`.

## Scans (paper documents)

`base_scans.documents` is one row per document scanned from the scanner's panel (Scan > to PC >
File > PDW-Color, PDW-BW, PDW-DuplexColor or PDW-DuplexBW): `scanned_at`, `color_mode`
(`color`, `grayscale`), `page_count`, `is_duplex` and `duplex_status` (`paired`,
`mismatched`, `fronts_only`), and the PDF's `storage_file_id`.

Every scan is also a `self` timeline event titled like "Duplex color scan, 4 pages". Search
source `scans` scopes to them. Their words come from the vision pass over each PDF's first
page, so search finds a scan by what it says once that pass has run.

## Screen timelapse (screenshots: what was on a screen)

**Read screenshots through PDW, not over SSH to slowking:**
- **Screenshots he took**, on the Pixel (raw in `base_android_photos.files`) and on the
  Macs (the original `Screenshot *.png`, raw in `base_mac_screenshots.files`, with the
  computer in `raw_metadata_json->'mac_record'->>'device'`), land in `marts_photos.photos`,
  priority `self`, search scope `photos`. A Mac screenshot that shows a password, a token or
  a login code is refused and stays on that Mac: PDW has no row for it.
- **Periodic whole-screen captures** (about once a minute while unlocked and in use:
  Mac, Pixel, and historical iPhone) land in PDW within minutes.

**Exact short sequence for periodic screenshots:**
1. Find matching frames: {{if .CLI}}`pdw search --source screen_timelapse '<terms>'`{{else}}call the search tool with `{"query": "<terms>", "sources": ["screen_timelapse"]}`{{end}}
   (omit priority filter — frames are `noise`; active frames index their app, window title,
   summary and screen text on `timeline.events`), or query `marts_screen_timelapse.active_screens`
   (by `device`, `captured_at`, `app`, `window_title`, `summary`) to get `preview_storage_file_id`
   (1568 px JPEG preview) or `storage_file_id` (original).
   {{if .CLI}}`pdw context '<ref>'`{{else}}Calling the context tool on a hit{{end}} shows neighbouring frames on that device's day.
2. Fetch a viewable image directly:
   {{if .CLI}}`pdw call get_object --data '{"storage_file_id": "<id>"}' --save frame.png` (downloads, verifies SHA-256, and converts HEIC/WebP/AVIF to PNG/JPEG automatically; falls back to the real extension if no converter is installed).{{else}}`get_object` `{"storage_file_id": "<id>", "inline": true}` attaches the image directly as `ImageContent`, auto-downscaling PNG/JPEG larger than 1568 px or 4 MiB to JPEG. Pass `preview_storage_file_id` from `marts_screen_timelapse.active_screens` (so Mac HEIC and Pixel AVIF frames render inline) or `thumbnail_storage_file_id` from `marts_photos.photos`.{{end}}

**Raw tables & redaction:** `base_screen_timelapse.screenshots` (`device`, `captured_at`,
`display_index` — a two-display Mac writes two per moment — `mime_type`, `storage_file_id`)
and `base_screen_timelapse.accessibility_trees` (join on `(device, captured_at)`; text is
inline in `content_text`). Expect moments with only one of the two. A moment whose tree
shows a card number is redacted at the source (`[redacted card number]`, boxed in red,
other screens withheld). Undescribed, locked and off frames carry no search text and
are reached by device and time.

## Muse

Muse is Meta's hosted personal agent, running on its own VM. Its chats are agent sessions
(source `muse`, topic `agent-sessions`). `base_muse.files` is its persistent workspace as
it stands, one row per `path`: `MEMORY.md` and `memory/` (what it believes about Zach and
the people around him), `workspace/goals/`, feed research, podcasts, deliverables in
`workspace/your_files/`, and what Zach attached in a chat (`workspace/user/`, the only
`self` files). Text is in `content_text`; a binary's bytes are one `get_object` on
`storage_file_id`; `is_deleted = 1` marks a path that is gone. Search scope `muse_file`.
Muse's connectors, phone data and database are not in PDW — only what is on its disk.

## Prior agent sessions

`marts_ai_conversations.sessions` (one row per session across Claude Code, Codex, Claude
Desktop, Claude Duet, ChatGPT, OpenClaw, pi, Muse Code, Argon, Muse and Intelligence container/fallback
bot transcripts; tagged with `bot_id` and `bot_slug` for Intelligence bots),
`marts_ai_conversations.bot_turns` (one row per Intelligence bot turn joined to its PDW
session), `marts_ai_conversations.bot_session_coverage` (per-bot lag/coverage check), and
`marts_ai_conversations.events` (one row per turn or tool call). Raw Intelligence bot
metadata and thread messages live in `base_intelligence.bots`,
`base_intelligence.bot_turns` and `base_intelligence.bot_messages`.

For Claude Duet, filter the AI marts to `source = 'claude_duet'`. Channel posts and
standalone chats are searchable under `agent_session`. See `base_claude_duet.channels`,
`base_claude_duet.tasks`, `base_claude_duet.artifacts` and `base_claude_duet.sessions`
for channel details, task progress, artifact links and work sessions, and
`base_claude_duet.routines`, `base_claude_duet.versions` and `base_claude_duet.files` for
routines, earlier versions of anything editable, and files.

Channels, where Zach and the bots talk by topic, is `marts_ai_conversations.bot_channel_messages`
(posts) and `marts_ai_conversations.bot_channel_topics` (state and decision); raw
`base_intelligence.comms_channels`, `comms_topics`, `comms_messages`, `comms_reactions`,
`comms_reads` and `bot_comms_settings`. A post's reference is only what its sender claimed.

`base_intelligence.devboxes` is one row per burst dev box, from creation to wipe; its sessions
carry `device = host_name`.
`base_intelligence.hosts` records each host's lifecycle and first evidence of each coding
tool, and in `uncopied_sessions` the container sessions with no copy (waiting, lost or unverified).
Compare `host_name` with the device in `marts_ops.source_upstream_health` (topic `ops`).

`base_intelligence.run_agent_transcripts` lists copied container files. In
`marts_ai_conversations.sessions`, match the copy's `host` to `device`,
Claude's filename stem to the Claude Code session ID, Codex's `client_session`
to its rollout UUID, and Antigravity to the run-qualified Argon ID (topic `agent-sessions`).

Search scope `agent_session` (and `intelligence` for bot thread messages and Channels) with
priorities `self,background`. Topic `agent-sessions`.

## Timeline

`timeline.events` columns worth knowing: `occurred_at`, `priority`, `source`, `adapter`,
`kind`, `actor`, `title`, `snippet`, `context` (a display label — not the conversation
identity for Gmail or Slack group DMs), `source_table` + `source_pk` (the one-hop drill
down), `metadata` (per-source extras), `seq` (monotonic change order, for consuming the
timeline exactly once), `first_seen_at`. `search_text` is the indexed document: search it
through the functions, never scan it.

Android approximate location: start with timeline (`source = 'android_location'`, priority `noise`),
then drill into `base_android_location.samples`. `measured_at` is when the fix was taken;
`received_at` is server receipt, not evidence of a current fix. `accuracy_m` is the reported
radius in metres. A roughly 15 minute cadence is a target, not a guarantee; missing samples
and old measurements must not be treated as proof of presence or absence.

Android BCR calls: `base_android_call_recordings.recordings`; read enriched calls in
`marts_voice_memos.recordings` (`source = 'android_call_recordings'`). Search with
`transcript`, priority `self`. Call metadata supplies identity hints; a number alone is weak
evidence. Phone cleanup never deletes the warehouse copy. Check
`marts_ops.android_call_recordings_health` for source inventory gaps and failed runs.

Android voicemails (the phone dialer's visual voicemail): `base_android_voicemails.voicemails`
(caller number, cached contact name, read state); read transcripts and summaries in
`marts_voice_memos.recordings` (`source = 'android_voicemails'`). Search with source
`transcript`; a voicemail is priority `direct` and its actor is the caller.
`marts_ops.android_voicemails_health` compares the phone's newest voicemail with PDW's.

External consumers: the web app's `/external-feeds` page issues scoped voice-memo
keys. `GET /api/external-feeds/voice-memos` exposes only the last 48 hours after
transcription and current recording enrichment, including unmatched calendar outcomes.
A Google Recorder or Apple Voice Memos memo with exactly one speaker label does not wait:
it is listed once transcribed (raw transcript, source title, NULL enrichment fields),
then again when enriched, so keep one receipt per source, account and recording id.
Pass `next_cursor` as `?since=` to poll new arrivals. Session joining does not hold
memos back: parts of a stopped-and-restarted memo may arrive separately.
Feed keys cannot access warehouse tools.
