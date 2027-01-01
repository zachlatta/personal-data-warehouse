# WhatsApp, Hacker News, Android messages, notifications and screen time, and shared attachment enrichment

Moved out of AGENTS.md on 2026-10-01 so the file every session loads holds only the
contracts and the rules every change needs. Start at [AGENTS.md](../../AGENTS.md).

## WhatsApp Client (linked device)

WhatsApp syncs through a real WhatsApp Web multidevice client (neonize, Python bindings over
whatsmeow), not a local-store scanner. The client registers as a linked device on Zach's
WhatsApp account, holds a persistent connection, and receives live messages plus history sync.

It runs in-process with the production Dagster deployment; no separate image or service:

- Asset/job: `whatsapp_client` / `whatsapp_client_job` (`src/personal_data_warehouse/defs/whatsapp_client.py`)
- The client runs in bounded windows (`WHATSAPP_CLIENT_RUN_SECONDS`, default 10800s) so it
  never trips Dagster run monitoring (`max_runtime_seconds: 14400`); the
  `whatsapp_client_keepalive_sensor` relaunches it whenever no run is active. WhatsApp queues
  messages for offline linked devices, so the seconds between windows lose nothing.
- A Postgres advisory lock prevents two concurrent connections on one session, which would
  corrupt the device state.
- Records land in the same Drive layout as Apple Messages, but the WhatsApp client writes them
  **directly** (it holds the Drive credential), not through the app's ingest endpoints: it builds
  the same `ObjectStore` the reader uses (`google_drive_spec(..., source="whatsapp")`) and writes
  JSONL.gz envelope batches to `whatsapp/inbox/batches/` and media blobs to `whatsapp/inbox/media/`
  itself (kind `whatsapp_export_batch` / `whatsapp_media_item`, deduped by content sha). Because
  the write skips Cloudflare, large media (videos) over the 100 MiB public-body cap upload fine.
  The `whatsapp_drive_inbox_sensor` + `whatsapp_drive_ingest` asset consume and promote them
  unchanged. The batch/media object keys + `pdw_*` tags live in
  `src/personal_data_warehouse_whatsapp/batcher.py`.
- Session state is canonical in Postgres table `whatsapp_client_sessions` as a bytea SQLite
  snapshot keyed by `WHATSAPP_ACCOUNT` + `WHATSAPP_SESSION_KEY` (default `default`). neonize
  still requires a SQLite filename at runtime, so `WHATSAPP_SESSION_PATH` is only a disposable
  cache path restored from Postgres before each run and snapshotted back after pairing,
  connect, contact dumps, flushes, and shutdown.

Enabling and pairing (first time):

1. The client is enabled by default once WhatsApp is configured; leave
   `WHATSAPP_CLIENT_ENABLED` unset or set it to `1`. Set it to `0` only when the client needs
   to be paused. `WHATSAPP_SESSION_PATH` may be left as the default runtime cache path; it does
   not need a persistent volume. Optionally set `WHATSAPP_PAIR_PHONE=<E.164 number without +>`
   to pair with an 8-character code instead of a QR.
2. Wait for the keepalive sensor to launch `whatsapp_client_job` (or launch it from the
   Dagster UI) and open the run logs.
3. Scan the QR printed in the logs (WhatsApp > Settings > Linked Devices > Link a Device), or
   enter the logged pairing code. After pairing, the client snapshots the session into Postgres
   and history sync chunks arrive automatically.

Other env vars: `WHATSAPP_ACCOUNT`, `WHATSAPP_GOOGLE_DRIVE_FOLDER_ID` (both fall back to the
Apple Messages values), `WHATSAPP_SESSION_KEY`, `WHATSAPP_CLIENT_ID` (normally leave unset),
`WHATSAPP_FLUSH_INTERVAL_SECONDS`, `WHATSAPP_MEDIA_BYTES_PER_FLUSH`,
`WHATSAPP_MEDIA_COUNT_PER_FLUSH`, `WHATSAPP_DOWNLOAD_HISTORY_MEDIA` (default **on**: all
attachments — live and history-sync — are downloaded to object storage. Set it to `0` as an
escape hatch if the history-media backfill causes load/ban-risk issues; WhatsApp often will not
serve very old media, so expect some `whatsapp_media_items.is_missing = true` rows for old
messages even with it on).

For local pairing/debugging there is a CLI: `uv run personal-data-warehouse-whatsapp-client`
(requires `brew install libmagic` on macOS). It requires `POSTGRES_DATABASE_URL` because
Postgres is the session source of truth. `--session-file` only selects the runtime cache file.

**A removed linked device is `action_required`, not `late`.** Between 2026-09-09 and
09-19 the client failed fifteen run windows with "pairing required" while `/pipelines`
read only `late`, because every window still re-stamped the session snapshot and the
session row carried no status for the health view to read. The client now records
`status`/`error` on `private.whatsapp_client_sessions` (the pipeline's `StateSource`):
`action_required` on a pairing prompt, a logout, or a window that never connected, and
`ok` the moment it connects. The repair is on the phone: cancel the stalled
`whatsapp_client_job` run so a fresh code is issued, then WhatsApp > Settings > Linked
Devices > Link a Device > "Link with phone number instead" and enter the pairing code from
the new run log within about two minutes. History sync then backfills the gap by itself.

**A refused client version is `failing` with its own error, not "needs pairing".** WhatsApp
turns away a client whose bundled WhatsApp Web version is too old, and no pairing works until
the library is bumped. The client reads whatsmeow's log line `Client outdated (405) connect
failure (client version: ...)`, stops the run at once instead of holding its window, asks for
no pairing code, and records status `failed` with "rejected this client's version ... Do not
pair the phone". `marts_ops.pipeline_health` then reads `failing` with that text in
`last_error`; `attention` still means a re-pair. A client that fails before WhatsApp answers (a
stored session the library cannot open, no network) also reads `failing`, with the library's
own error, and leaves the stored session as it was.

Caveats: unofficial clients violate WhatsApp ToS and carry a small account-ban risk. neonize is
pinned exactly (0.13.0) and **must be bumped when WhatsApp rejects the bundled whatsmeow
version** (the 405 above). In 2026-07 a stale pin crash-looped the client for ~2.5 days (~3k red
runs) because goneonize also panicked (SIGABRT) marshaling the empty ClientOutdated event.
Three rules keep that from recurring:

- Subscribe only to events the warehouse consumes (`_register_event_handlers`). goneonize
  marshals KeepAliveRestored/StreamReplaced/ClientOutdated as empty protos; 0.4.3 panicked on
  a zero-byte marshal, 0.5.2 and later guard it, and Go only marshals subscribed events.
- Keep the pin fresh enough for WhatsApp's version gate.
- Before landing a bump, start an **unpaired** client on a throwaway session file (never the
  stored session) and check that it prints a QR and no 405. Then run
  `tests/test_whatsapp_client.py`: it opens a session stored by the older pin (store v15) with
  the installed library, delivers each subscribed event through the library's own dispatcher,
  and checks the library still logs the 405 line the client looks for.

0.13.0 upgrades the stored session from whatsmeow store v15 to v16 on first open (one added
column, readable by 0.10.0 after a rollback). The wheel carries neonize's Go shared library, and
the Dockerfile imports `neonize.client` at build so an image without a loadable one fails there.

WhatsApp SQL starting points are `base_whatsapp.messages`, `base_whatsapp.chats`,
`base_whatsapp.chat_participants` (group rosters: one row per member with admin flags),
`base_whatsapp.contacts`, and `base_whatsapp.media_items`, with the resolved read view at
`marts_messages.whatsapp_messages`. Group subjects and rosters are populated by
a once-per-run-window `get_joined_groups()` dump in the client (history sync never carries
them); `whatsapp_chats.name` is preserved against later empty-name history rows.

The `whatsapp_media_enrichment` asset (`defs/whatsapp_media_enrichment.py`) reads stored
WhatsApp images and PDFs from `marts_files.attachments`. Like Gmail, it runs the shared
vision pipeline and upserts the structured text into the `file_attachment_enrichments`
table — the renamed, source-agnostic successor to `gmail_attachment_enrichments` that both Gmail
and WhatsApp write to (keyed by `content_sha256` + `ai_provider`/`ai_model`/`ai_prompt_version`,
each source under its own `task_type`/`prompt_version`; bytes already finished under any prompt
version or source are not read again unless the runner gets `force_prompt_version=True`). The runner, image prep, agent prompt,
and candidate query all live in `file_attachment_enrichment.py`; each source is a
`FileEnrichmentSource` descriptor. That enrichment text is folded into the parent WhatsApp
message's timeline search document and surfaced by `search_text()` under `source = 'whatsapp'`.

## Hacker News (his items, his lists, and every discussion under them)

**Start at `base_hacker_news.items`**, or at the timeline with `sources => ARRAY['hacker_news']`.
The archive is deliberately NOT a mirror of Hacker News (the public corpus is ~50M items and
grows ~4M a year); it is every item Zach touched plus the **complete comment tree** of every
story he touched:

| relation | where it comes from | credential |
| --- | --- | --- |
| `submitted` (his stories AND comments) | `/v0/user/<account>` on the Firebase API — the whole list in one request, so it is a full walk every run | none |
| `favorited` | `news.ycombinator.com/favorites?id=<account>` (+ `&comments=t`) | none |
| `upvoted`, `hidden` | `/upvoted`, `/hidden` — shown only to the logged-in user | the browser's `user` cookie, published by `pdw hn publish-session` |

`base_hacker_news.user_items` is one row per `(item_id, relation)`; `removed_at` is the epoch
while the relation is live and a weekly full walk of each list stamps it when an upvote or
favorite is taken back. Every item named by a list is fetched from the API, then its parent
chain up to the story, then the **frontier** — every `kids` id of an archived item that is not
itself archived — until the budget (`HACKER_NEWS_MAX_ITEM_FETCHES_PER_RUN`, 3,000) runs out.
**The table is the walk state**: a run cut short resumes by asking the same set-difference
question, so there is no cursor to repair. Items in discussions whose story is younger than
`HACKER_NEWS_LIVE_WINDOW_DAYS` (3) are re-read every `HACKER_NEWS_REFRESH_MIN_AGE_HOURS` (6),
because a comment's `kids` list is the only way to learn about a new reply; older threads are
settled and left alone.

`account` is the **HN username**, not an email — it keys every row and it is what the timeline
compares an item's `author` to. One adapter (`hacker_news_item`, source `hacker_news`, kind
`hn_item`) covers the source: an item Zach wrote or acted on (upvote, favorite, hide — an action
he took, the same rule that keeps a card purchase at `self`) is `self`, a reply to one of his
items is `direct`, the rest of an archived thread is `noise` (it was `cc` until 2026-09-20, when
it was found paging Zach for every comment under a story he had upvoted: 17,908 pushes in a week
against 62 from every other source). `context` is the root story id, so
`timeline.context()` on any HN hit returns the discussion. `body_text` is the API's HTML body
decoded at ingest; `text` is the raw HTML, kept faithful.

**A login page on a private list is a credential verdict, not an empty list.** The poller marks
that exact cookie rejected (`private.hacker_news_sessions.expired_token_sha256`), records
`action_required` on the `upvoted`/`hidden` rows of `ops.hacker_news_sync_state`, and keeps
running the public lists and the item walk — so a dead cookie degrades to "public only", never to
silence, and `marts_ops.pipeline_health` reads `attention` for the `hacker_news` pipeline. The
repair is `pdw hn publish-session` on the Mac whose Chrome is signed in to news.ycombinator.com
(it refuses to publish one user's cookie under another username, and checks the cookie against a
login-only page before publishing; native Go, `app/internal/browsersessions/hackernews`). HN's login cookie is long-lived, so this is setup, not a chore.

Config (Dagster deployment): `HACKER_NEWS_ACCOUNT` (the username; required to enable the
source), `HACKER_NEWS_ENABLED=0` to pause, and the budgets above. The sensor polls every
`HACKER_NEWS_POLL_INTERVAL_SECONDS` (30 min).

```sql
SELECT i.posted_at, i.item_type, i.author, coalesce(nullif(i.title, ''), left(i.body_text, 80)) AS what,
       array_agg(u.relation) FILTER (WHERE u.relation IS NOT NULL) AS relations
FROM base_hacker_news.items i
LEFT JOIN base_hacker_news.user_items u
  ON u.account = i.account AND u.item_id = i.item_id AND u.removed_at <= '1970-01-01'
WHERE i.author = i.account
GROUP BY 1, 2, 3, 4 ORDER BY i.posted_at DESC LIMIT 20;
```

## Shared file-attachment enrichment

**Start at `marts_files.attachments`**: one conformed row per attachment from every source
that exposes attachment bytes or a retrievable provider URL — `base_gmail.attachments`,
`base_whatsapp.media_items`, `base_apple_messages.attachments`,
`base_apple_notes.attachments`, `base_claude_duet.files` and `base_slack.files` — with `source`,
`parent_id` (the message or note), `attachment_id`, `filename`, `mime_type`, `size_bytes`,
`content_sha256`, `is_stored` (bigint 0/1: the bytes are in the object store, even when the
app has since removed its own copy), `not_stored_reason`, `is_deleted`, `occurred_at` and the
`storage_*` columns. Apple Notes attachments appear once per note revision. That view is the **input** to the file (vision), audio (AssemblyAI) and
deterministic-text enrichment passes and to the receipt pass's attachment-evidence check —
never the raw tables. Until 2026-08-27 each `FileEnrichmentSource` /
`AudioEnrichmentSource` / `TextExtractionSource` named its raw table, which is the C5 hole:
a receipt that arrived over WhatsApp was invisible to the receipt pass, Apple Notes
attachments were enriched by nothing, and Slack image fingerprinting scanned its raw table.
Apple Notes image/PDF vision and deterministic text extraction now have explicit descriptors;
Notes audio remains in the multi-source `marts_voice_memos.recordings` transcription flow so
it is not transcribed twice. Slack rows carry `storage_backend = 'slack'` and a live
`storage_url` rather than claiming object-store residency; the fingerprint candidate scan
reads this mart and the existing Slack fetcher retrieves the bytes. `ALLOWED_RAW_ATTACHMENT_SOURCES` in
`tests/test_repo_contracts.py` is empty on purpose; adding an entry re-opens the hole.

`not_stored_reason` is `''` for a stored file. Three reasons can still turn into a file:
`not_fetched` (the next pass or the phone's next upload), `never_downloaded` (Messages lists it
but the Mac never had it; opening it in Messages lets the uploader take it) and `remote_only`
(Slack, fetched on request). The rest are final: `deleted_in_source`, `empty_part` and
`container_part` (Gmail parts with no bytes of their own), `not_a_file` (a shared location, a
table or link in a note), `superseded` (another row holds the same attachment),
`app_payload_removed` (an iMessage app's or link preview's data, which Messages deletes) and
`removed_by_app`.

An audio enrichment (iMessage and WhatsApp voice notes) records the AssemblyAI speech model
that heard the audio in `file_attachment_enrichments.transcription_model`. The model is
recorded but is not part of the key: the AI model, provider and prompt version are the
identity, and every non-audio row stores `''`.
The AssemblyAI step itself is keyed by the audio's bytes, not by that identity: the raw
result is stored once per `content_sha256` in `derived_enrichment.audio_transcripts`
(shared with voice recordings, see [voice.md](voice.md)), so a new agent model or prompt
version re-runs only the agent cleanup, and the same voice message in two chats is
transcribed once.

`gmail_attachment_enrichments` was renamed to `file_attachment_enrichments` and generalized into
a single source-agnostic enrichment pipeline (`file_attachment_enrichment.py`). To add a new
attachment source: add its UNION branch to `marts_files.attachments`
(`_ensure_files_mart_views`), then define a `FileEnrichmentSource` whose `table` is
`marts_files_attachments` and whose `stored_predicate` is `a.source = '<source>' AND
a.is_stored = 1` (the descriptor exists only to give that source its own task_type/prompt
version). Register it in `FILE_ENRICHMENT_SOURCES` for crash recovery and include its task in
the C32 check in `scripts/contract_audit.py`. Wire a Dagster asset/sensor that runs
`FileAttachmentEnrichmentRunner` with it, as in `defs/gmail_attachment_enrichment.py`
and `defs/whatsapp_media_enrichment.py`. The table
rename migrates in place via `ensure_*` (`ALTER TABLE IF EXISTS … RENAME`), preserving
existing rows.

### One original, one paid reading

The photo task reads a 1280px thumbnail. `marts_photos.canonical_renditions.original_content_sha256`
names the file it came from, recorded as `thumbnail_source_sha256` when the thumbnail is made.
For older thumbnails the view uses the only distinct still file, or `''` if ambiguous.
Lookalike files can share a photo and `best_file_sha256` can change after rendering.

A reading crosses between a thumbnail and an original only when every photo with that thumbnail
has that one known original, because different files can render to the same bytes. Only a reading
paid for on that form crosses, never a copy (`is_reused = 1`): its row does not say where it came
from. Otherwise the file is read. Identical bytes always share one reading, so a photo whose
thumbnail matches another photo's shows the text already stored for that thumbnail.

Before paying, `FileAttachmentEnrichmentRunner` claims the original's checksum (the thumbnail's
if unknown) under `original_file_reading` in `ops.ai_processing_claims`. It checks for a stored
reading, then for a valid answer another task logged before a crash. The runner marks copies
with `is_reused = 1` and redacts photo text. It releases the claim on finish. If it dies, the
lease expires. A failed, unreadable or unsupported form leaves the other eligible.
`force_prompt_version=True` skips cross-task reuse but still checks for the requested version.
Count paid runs in `ops.ai_processing_agent_runs` and copies in
`derived_enrichment.file_attachment_enrichments`.

## GitHub (his acts, and the threads they live in)

**Start at `base_github.issues`**, or at the timeline with `sources => ARRAY['github']`.
The source is the GitHub REST API, polled by the `github_sync` Dagster asset every 15 minutes:

| stream | search | what it finds |
| --- | --- | --- |
| `issues_involved` | `involves:<login> is:issue` | issues he opened, commented on, was mentioned or assigned in |
| `prs_involved` | `involves:<login> is:pr` | the same for PRs |
| `prs_reviewed` | `reviewed-by:<login> is:pr` | PRs he reviewed without commenting |
| `commits_authored` | `author:<login>` (commit search) | his commits on default branches |

Each stream runs twice a run: incrementally (`updated:>=` / `committer-date:>=` the watermark,
an hour of overlap) and as a backfill walked newest to oldest in `created:` /
`author-date:` windows that halve until GitHub's 1,000-result cap holds. **A window is done only
when its distinct rows reach GitHub's `total_count` and no search came back with
`incomplete_results`.** Otherwise it is read again in the other sort order and split, at most
`MAX_WINDOW_READS` reads, and then counted in `backfill_short_windows` and
`backfill_missing_items`: the stream reads `partial`, and `marts_ops.pipeline_health` shows the
`github` row at `attention` with the shortfall in `last_error`, until the next walk ends.
**One second of commits over the cap is compared by held rows.** It can be neither split nor
listed whole, so `total_count` is compared with the commits PDW holds for that second after the
write: the same login, public rows only unless the credential is the one configured token. Held
rows can include commits GitHub no longer shows, so the state row's text says the window was
compared this way (`backfill_held_windows`), also when nothing is missing. No other window, and
no issue or PR stream, uses this rule. The
incremental search holds to the same count: a short read shows the same way
(`incremental_short_reads`, `incremental_missing_items`) and does not move the watermark, so the
next run reads the same stretch again and a complete read clears it. After
`MAX_INCREMENTAL_SHORT_READS` runs in a row (about a day) the watermark moves on and the shortfall
joins the backfill's counts, where only another walk clears it. Then every issue
whose thread is unread or older than its `updated_at` has its comments, reviews and review
comments read, by anyone. The `/users/<login>/events` feed adds the acts search cannot find
(stars, forks, releases, new repositories); GitHub keeps only 90 days of it.

**The incremental search cannot see a commit that becomes visible late.** It asks for commits
newer than the watermark, less an hour. A commit that reaches the default branch hours after it
was made, or a copy of a repository published or made public today, carries an older date. Two
repeat reads find those, for commits only, inside the backfill's share of the run budget (after
new items, without the threads' share):

- **The recent sweep**, daily: the last `RECENT_LOOKBACK` (5 days) of `committer-date:`, in the
  same splitting windows, so a commit visible up to three days late lands within a day and a
  burst of over 1,000 copies cannot hold up the incremental search. Its state is the
  `commits_recent@<scope>` row.
- **The whole history**, `HISTORY_REPEAT` (30 days) after the last walk ended. A run cut short
  resumes at the cursor. Until the new walk ends, `backfill_completed_at` and the shortfall
  shown are the last walk's; the new one counts in `backfill_walk_*` and then replaces them.

Raising the stream's `walk_version` in `github_sync.py` walks it again at once.

**Walk state is per (stream, credential scope)** in `ops.github_sync_state`. The proxy
credential sees public data only; a token in `GITHUB_SOURCE_TOKENS` gets its own
`token:<hash>` scope and walks history from scratch, so private repositories backfill the
day a token is added. A 401 marks that scope's rows `action_required`; the other credentials
keep running. Commits authored under his name by agents are indistinguishable from his own
(same identity, no trailer), so all commits are `self`.

Tiers: his commits, issues, PRs, comments, reviews and feed acts are `self`; an issue or
comment by a person on his issue or PR, @-mentioning him, filed in a repository he owns, or
answering his inline review comment is `direct`; a person in a thread he commented in during
the previous 30 days (or in his own repository) is `cc`; bots and the rest are `noise`.
GitHub's notification emails in Gmail stay where they are; these rows are the record.

**A backfill never pages.** Pushes fire on new `direct` timeline rows (except captured phone
notifications, see Android notifications), and a new source's
history lands as new rows, so the capture trigger skips any event older than three days
(`notifications.py`). Without it, the first GitHub backfill would have paged for every old
review on his PRs.

## Android messages

Every SMS, MMS and RCS message on the Android phone (`pichu`) since it took over Zach's line,
2026-10-23 16:00 EDT, lands in `base_android_messages.messages`. Texts before that are
`base_apple_messages` (the iPhone relayed SMS and RCS to the Mac's `chat.db` until 15:56 that day).

- **Where the texts are.** Google Messages keeps every message in its own SQLite database,
  `/data/data/com.google.android.apps.messaging/databases/bugle_db`. Android's telephony store
  (`mmssms.db`) has SMS and MMS only: RCS chats exist nowhere else. `bugle_db` also holds the
  whole iPhone history (176k messages back to 2016) imported into Messages at the switch.
- **The uploader.** `pdw ingest android-messages` (`app/internal/uploaders/androidmessages`)
  runs as root on the phone, opens `bugle_db` read-only, and sends each message received at or
  after `--since` (`ANDROID_MESSAGES_SINCE`, required) with its parts, sender, conversation and
  roster, and what Messages' side tables say about it (`extras.go`): `reaction` (a reaction is
  its own message row; `message_reactions` names its target and emoji), `reactions_data` (the
  tally on the reacted-to message), `edit` / `edit_of` (`message_edits`), `reply`
  (`message_replies`), `caption`, `is_starred`, `is_self_mention`, `link_preview`,
  `read_reports` (per-recipient delivery and read times) and `annotations` (Messages' own
  detections: links, one-time codes). Its protobuf blobs are kept as hex plus a generic
  field-number decode. A message the phone points to (a reaction's target) can predate
  `--since`; only its key is read. `--since` is what keeps the
  imported iPhone history on the phone: older rows are never read. A JSON ledger beside the
  lock remembers the highest row sent and a hash per recent message; each run reads the new rows
  plus the last three days and sends only what changed (status, read state, parts, reactions). It refuses
  to open the database when its `-wal`/`-shm` files are absent: root creating them would lock
  Messages out of its own database.
- **The trigger.** The `pdw-android-messages` Magisk service (`ops/android/pdw-android-messages`)
  watches `bugle_db-wal` with `inotifyd`, so a run starts within 30 s of Messages writing (at
  most one per 30 s), and every 5 minutes as the floor. Heartbeat `android_messages`. Deployed by
  sysadmin `scripts/install-pixel-messages-upload`.
- **Keys.** `message_key` is `rcs:<id>`, else the telephony row (`content://sms/N`,
  `content://mms/N`; Messages mirrors RCS there too), else `bugle:<row>`: Messages' own row ids
  restart if its data is cleared, the telephony rows do not. `chat_key` is an RCS group's id,
  else the other participants' addresses, sorted.
- **Derived fields** (`android_messages_drive_ingest.py`): `message_status` below 100 is
  outgoing (`is_from_me`), 100-199 incoming, 200+ a conversation event with no parts
  (`message_kind` `system`, kept out of the timeline). `protocol` 0 SMS, 1 MMS, 3 RCS.
- **Downstream.** Timeline adapter `android_message` (kind `message`; `self` when sent, `noise`
  for short codes, RCS businesses, toll-free numbers and named texting services (a sender
  name starting `HCB`: HCB's receipt bot texts from an ordinary number, and Zach answers it
  with receipts, so apple_message files it as `noise` by the same name), `cc` in a
  conversation of 10+, else
  `direct`); `marts_messages.messages` source `android_messages`. A message first uploaded as
  `bugle:<row>` and again under its telephony key is two rows; the push capture pages for the
  first and skips the second (same phone, message time and `chat_key`).
- **Files** (`attachments.go`). Every non-text part's bytes are sent once through
  `/ingest/android-messages/attachment/resumable` (RCS files run to 100 MB, past the raw-body
  cap) into `android-messages/library/attachments/YYYY/MM/<date>-<sha><ext>`. An RCS file is a
  `file://` path in Messages' storage; an MMS part is `content://mms/part/N`, read with the
  phone's `content read` unless Messages' cache (`local_cache_path`) has a copy. The ledger keeps
  each sent part's pointer by `part_key` (`<message_key>#<n>`), so a file is read once; the part
  in the record carries `file_status` (`stored`, `missing`: not downloaded or gone, `pending`:
  over the run's 300 MB budget, `no_file`) and the `storage_*` pointer. Rows in
  `base_android_messages.attachments` and `marts_files.attachments` (source `android_messages`).
- **Columns from the extras.** `is_reaction`, `reaction_emoji`, `reacted_message_key`,
  `reply_to_message_key`, `edited_at`, `edited_to_message_key`, `edit_of_message_key`, `caption`,
  `is_starred`, `link_url`, `receipt_delivered_at`, `receipt_read_at`; the rest is in
  `raw_json`. `message_kind` is `reaction` for a reaction. The mart's `reply_to_message_id`,
  `edited_at`, `read_at` and `delivered_at` come from these.
- **Not sent.** Deleted messages (gone from `bugle_db`) and Messages' drafts, scheduled sends
  and encryption state.

## Android notifications

Every notification the Android phone (`pichu`, the rooted Pixel) posts or removes, and every
state it passes through on screen (shown, expanded, tapped, a button, alerted, dismissed),
lands in `base_android_notifications.events`, from 2026-10-24.

- **The listener.** `ops/android/pdw-notification-listener` is a tiny APK
  (`com.zachlatta.pdw.notifications`, no UI, no network permission) with one
  `NotificationListenerService`. Built without Gradle by its `build.sh` (javac, d8, aapt2,
  apksigner against platform 36; the signing key lives on the build host at
  `~/.local/share/pdw-notification-listener/signing.p12`). The installer grants it access with
  `cmd notification allow_listener`, so the Android "restricted setting" for sideloaded apps
  never comes up, and the service re-grants it at every start.
- **What it records.** One JSON file per event in its private `files/spool/` (written under
  `.tmp/` and renamed, so a reader never sees half a file): `posted` for a new notification or
  an update whose visible content changed (an update that changes nothing visible, such as a
  progress tick, is dropped by an in-memory sha per key), `removed` with Android's reason code
  and name, and `active` for what was showing when the listener connected, so a restart loses
  nothing. Each event carries the title, text, big text, inbox lines, the messaging-style thread
  (sender, text, time), people, action labels, channel, category, importance, flags, the
  listener's `content_sha256` and every string extra (icons and parcels by type name only).
  Android 15+ redacts one-time codes and other sensitive notifications from listeners that are
  not system apps, so those arrive redacted.
  From listener version 2 (2026-10-24) each event also carries how Android ranked it
  (`rank`, `matches_interruption_filter` (0 = Do Not Disturb silenced it),
  `last_audibly_alerted_ms`, `suppressed_visual_effects`, `user_sentiment`, smart reply and
  action counts) and its channel's behavior (`channel_importance`, `channel_sound`,
  `channel_vibrates`, `channel_bypass_dnd`, lock-screen visibility), and the listener records
  `interruption_filter` events (Do Not Disturb changed, and its state on connect). All in
  `raw_json`.
- **The system-log tail.** A listener hears posted and removed, nothing in between. Android's
  system server and System UI log the rest to the `events` log buffer, and
  `pdw ingest android-notifications tail-system-log` (Go, `systemlog.go`) follows it with
  `logcat -b events -v epoch,uid -s <tags>` for as long as the phone is up, writing one event
  per line into `/data/misc_ce/0/pdw-android-notifications/system-log-spool` with
  `event_source` `system_log` and id `syslog-<sha of the line>`: `visibility` (on screen
  `visible` 1 / off 0), `expansion` (`expanded`, `user_action` 1 when Zach did it), `clicked`,
  `action_clicked` (`action_index` into the notification's `actions`), `alert` (what the phone
  did for a post; fields below), `canceled` (reason plus lifespan and exposure),
  `heads_up`, `autogrouped`/`unautogrouped`, `adjusted` (the assistant changed it),
  `cancel_prevented`, `summary_converted`, and the phone around them: `shade_opened`
  (`items`), `shade_closed`, `screen` (`screen_state`), `status_bar` (`keyguard_showing`).
  Keyed rows carry `notification_key` (Android's `user|package|id|tag|uid`, the listener's key)
  and the timings `lifespan_ms`, `freshness_ms`, `exposure_ms`, `notification_rank` as columns.
  A silent re-alert with the same state (a timer re-posting every second) and a repeated
  screen or status-bar state are dropped; a real alert (buzz, beep or blink) is always kept,
  and a restart forgets the last state, so it can keep one repeat more. The buffer is a 256 KiB
  ring that a chatty app fills in about an hour, which is why it is tailed, not dumped; a
  restart resumes from `system-log.cursor`, and a re-read line gets the same id. Tags checked
  against `/system/etc/event-log-tags` on Android 17 (again on 2026-12-23);
  `sysui_multi_action` (MetricsLogger numbers) is not decoded. `pdw` updates itself on the
  phone, and the tail exits within a minute of its binary being replaced so that the service
  starts the new one: every CLI release restarts it. (Tails older than `listener_version` 2
  never did, and kept running a deleted binary.) A reader that exits at once is started again
  every 5 seconds for as long as it takes; its log and the service's are each moved aside at
  256 KiB with one old copy kept.
- **A silent reader is named.** The tail has no heartbeat, and the uploader and the listener
  keep the source green without it, so `pipeline_health.py` judges `system_log` rows alone:
  none for 5 hours (`ANDROID_SYSTEM_LOG_SILENT_AFTER`; the longest quiet stretch from
  2026-11-01 to 2026-12-23 was 3.5) while the uploader's heartbeat is current makes the
  `android_notifications` row `failing`, with the reader in `last_error`. A phone that is off
  reads as its uploader being `late` instead.
- **What an `alert` says** (in `raw_json`): `buzz` it vibrated, `beep` it made a sound,
  `blink` it lit the light (each 1 or 0); `politeness` how far Android was quieting an app
  that alerts often (0 is not at all); `mute_reason` why it neither buzzed nor beeped, 0 when
  nothing muted it; and, since an Android update on 2026-11-20, `notification_light_reason`
  and `priority_light_reason`, by their names why each light did or did not come on (what
  their numbers stand for has not been looked up). Reasons are Android's own codes, as logged.
- **Lines are read by their whole shape.** The key's tag is the app's and may hold commas and
  pipes, so a line is matched from the front: the key (which ends at its uid, or at the
  `|user|package|g:<section>` Android adds when it groups a notification itself), then one of
  the lists of values known for that tag, and nothing more. A line of any other shape is kept
  with `log_line` and `raw_json.unknown_shape` only, none of its values named, and the
  `android_notifications` row of `marts_ops.pipeline_health` reads `failing` with the tag's name
  until a day after the last such line. To teach a new shape, take the names from the phone's
  `/system/etc/event-log-tags` and add them to `systemlog.go`, `android_system_log.py` and
  `tests/fixtures/android_system_log_lines.json`, which both readers' tests share. The ingest
  reads every `alert` and `adjusted` line again from `log_line`, so an old tail's batch, or an
  old batch replayed, lands right.
- **`alert` rows were wrong from 2026-11-20T07:11Z.** The tail counted values from the right,
  so when Android added the two light reasons every value moved two names over
  (`politeness` was stored as `beep`, `mute_reason` as `blink`, `priority_light_reason` as
  `mute_reason`), and `buzz` and `beep` ended up only on the end of the key, `,<buzz>,<beep>`,
  so the key joined no other row. `adjusted` rows whose `new_value` holds a comma (a list of
  replies) had part of
  it in the key, from 2026-10-24. `android_system_log_correction.py` reads the stored rows'
  `log_line` again and fixes the fields, the key and the key's columns; it is started by hand
  (dry run by default, `--apply` to write, `--restore --apply` to undo), and a row it changed
  has `raw_json.before_correction` with the old values. Until a row has been corrected, trust
  its `log_line`. What no correction can bring back: until the phone ran a fixed tail, the
  repeat filter compared the shifted values, so a vibration or sound that repeated the same
  notification's last one, value for value, was dropped on the phone and never sent. Counts of
  vibrations and sounds from 2026-11-20 until the first `alert` row with `listener_version` 2
  are a minimum; from that row on they are complete.
- **The uploader.** `pdw ingest android-notifications`, run as root by the
  `pdw-android-notifications` Magisk service (`ops/android/pdw-android-notifications/service.sh`,
  wrapper `bin/android-notifications-upload-android`, deployed with the APK by the sysadmin
  repository's `scripts/install-pixel-notification-upload`). `inotifyd` watches the spool for
  renamed-in files and takes a 30 s wakelock; runs are at least 15 s apart and every 5 minutes
  as the floor. A run sends the spool oldest first in batches of 500 to
  `/ingest/android-notifications/batch` and deletes each file once its batch is stored, so the
  spool is the ledger; a file that is not an event goes to `spool/rejected/`. The heartbeat is
  `android_notifications` in `ops.uploader_heartbeats` (its `system-log-reader` row is the
  ingest's own, for lines of an unknown shape). State (pdw config with the master
  secret, `.env`, lock, logs) is in credential-encrypted `/data/misc_ce/0/pdw-android-notifications`.
- **The warehouse.** `android_notifications_drive_inbox_sensor` /
  `android_notifications_drive_ingest` promote batches into the table, upserting by
  `(account, device, event_id)`. The `android_notification` adapter puts each notification's
  first appearance with each `content_sha256` on the timeline (re-posts of the same text, group
  summaries and empty shells stay in `base_*`), tiered by SQL: ongoing or posted by PDW's own
  app (`com.zachlatta.pdw*`) or Intelligence's (`com.zachlatta.intelligence*`, its agents'
  chats and workflow asks) `background`, a `msg`/`call` notification from a short code (3-6
  digits), a toll-free number or a named texting service (a title starting `HCB`, HCB's
  receipt bot) `noise` (the same senders `android_message` files as noise), any
  other `msg`/`call` notification `direct` (`cc` for a group conversation), the rest `noise`. These rows never page, even `direct` ones: the phone already
  showed the notification, and most mirror a source that pages itself. The same rows also
  stop the mirrored source's PDW alert on the phone: an Android delivery is skipped as
  `already_notified` when another app already posted a notification for that event
  ([docs/notifications.md](../notifications.md#already-shown-on-the-android-phone)). The
  `android_notification_opened` adapter is a tap: a system-log `clicked`, or a listener
  `removed` with reason 1 when no `clicked` row precedes it within 10 s (before the tail ran).
  `android_notification_action` is the rest of what Zach did: an action button pressed, an
  expansion he made, a swipe (reason 2), "Clear all" (3), a snooze (18). Both are `self` and
  take the text from the listener's latest row for the key (a system-log row has none).
  Shown/hidden, alerts, the shade and the screen stay in `base_*`.

On the phone (`ssh pichu`): logs in `/data/misc_ce/0/pdw-android-notifications/logs/`,
`touch /data/misc_ce/0/pdw-android-notifications/paused` stops uploads (the spools keep
filling), the tail's log is `logs/system-log-tail.log`, and a manual run is
`sh /data/adb/modules/pdw-android-notifications/bin/android-notifications-upload-android`.

## Android approximate location

The opt-in Android location collector reuses the on-phone PDW binary, existing ingest
credentials and Drive transport. The helper has coarse and background location permissions;
it requests a bounded network-provider fix, never GPS or continuous tracking. The root service
aims for one sample every 900 seconds after first unlock. Because AOSP
`LocationProviderManager` unconditionally clamps COARSE-only active requests to
`MIN_COARSE_INTERVAL_MS` (10 min) and `getCurrentLocation` only reuses cached fixes ≤30 s old,
the helper first reads a bounded (≤15 min), deduplicated `getLastKnownLocation(NETWORK_PROVIDER)`
(keeping the original measurement time and deduplicating by `elapsedRealtimeNanos`) and falls
back to a 30 s `getCurrentLocation(NETWORK_PROVIDER)` call when no fresh un-emitted fix is
cached. The helper returns structured `error_code` JSON (`timeout`, `no_fresh_fix`, `busy` vs
hard errors like `permission_denied`, `location_disabled`, `storage_error`): hard errors fail
immediately, while transient provider misses exit 0 for up to 18 consecutive runs (`N=18`)
before runs fail, so the server's 6-consecutive-failure alert pushes after `N+6 = 24` runs
(~6 h) — long enough for flights or dead zones while prolonged outages still alert.

Each sample is durably queued in credential-encrypted app storage before export. The root
uploader deletes only acknowledged files, so offline runs retry safely. Server receipt time
is distinct from the provider's measurement time; inspect measurement age and accuracy before
answering where the phone is. The timeline classifies this passive telemetry as `noise`.
No address inference, thermostat automation or separate tracking server is included.

See [the reviewed rollout, rollback and trial checks](../android-location-rollout.md).
Location history follows the warehouse's retained-history policy; stopping collection preserves
already stored history and queued samples. Deleting history is a separate reviewed operation.

## Android screen time

What Android's usage stats service records about how a device is used, from every rooted
Android device that runs the module (keyed by `device`; the Pixel is `pichu`). Android keeps
this for about ten days, so a device's history starts ten days before its first upload.

- **What Android collects.** `UsageEvents`: every activity resumed, paused and stopped per app,
  screen interactive/non-interactive, keyguard shown/hidden (lock/unlock), notification
  interruptions and views, foreground services, shutdown and startup (~15k events a day on
  the Pixel). Daily `UsageStats` per app (time in foreground, time visible, last used) and
  daily `EventStats` for the device (screen-on time, unlocked time, unlock count). Daily
  buckets roll about every 24 hours from the device's first boot, not at midnight. Digital
  Wellbeing's screen time is computed from the same service (its own `app_usage` database
  is derived and not read). The public API hides `instanceId` and task roots.
- **The exporter.** APK `com.zachlatta.pdw.usage` (`ops/android/pdw-usage-exporter`, built
  without Gradle, signed with the notification listener's key) has usage access (granted
  with `appops set ... GET_USAGE_STATS allow`) and streams JSON lines through a content
  provider guarded by `android.permission.DUMP`:
  `content read --uri 'content://com.zachlatta.pdw.usage/events?begin=MS&end=MS'` and
  `/daily?begin=MS&end=MS`. No UI, no network, no stored data.
- **The uploader.** `pdw ingest android-screen-time` (`app/internal/uploaders/androidscreentime`)
  runs as root, reads events from ten minutes before the newest one sent (first run: all that
  Android holds) and daily totals for the last 12 days, sending only buckets whose content
  changed, to `/ingest/android-screen-time/batch`. Events have no id: `event_key` hashes time,
  type, package, class and position among identical events in the same millisecond.
- **The trigger.** The `pdw-android-screen-time` Magisk service
  (`ops/android/pdw-android-screen-time`) runs `bin/android-screen-time-upload-android` every
  5 minutes and re-grants usage access at start. Heartbeat `android_screen_time`. Deployed by
  sysadmin `scripts/install-android-screen-time-upload <ssh host> <device name>`.
- **Read `marts_android_screen_time.daily_usage` for totals.** `usage_kind` `app`:
  `total_time_in_foreground_ms` per `package_name`/`app_label`; `device`:
  `usage_event_type_name` `SCREEN_INTERACTIVE` `total_time_ms` is screen-on time,
  `KEYGUARD_HIDDEN` `total_time_ms` unlocked time and `event_count` unlocks. Buckets are
  Android's rolling windows of about 24 h, so a total belongs to its bucket, not to a calendar
  day; for a true calendar day, pair resume and pause in `base_android_screen_time.events`
  (`usage_event_type_name`, `package_name`, `class_name`, `event_at`). Not on the timeline.
- **Why the view exists.** `base_android_screen_time.daily_usage` keeps every upload. `usage_key`
  hashes the exact bucket start, and Android moved the starts of its historical buckets by up
  to about 2 s between exports, so one bucket was stored up to three times under new keys:
  summing the base table gave up to three times the bucket's real total. The view keeps the
  latest synced row per device, app or event type, and bucket, treating starts under a minute apart as one bucket (a gap, not rounding, because starts drift about
  20 s a day and would eventually straddle any rounding boundary). Raw rows are not deleted.
  The cause of the shift is thought to be Android re-stamping its bucket files after a clock
  correction; only the shift itself is confirmed from the data.

## Scans (the scanner's panel)

Press Scan on the Brother MFC-L2710DW, then **to PC > File** (or Image, OCR, E-mail), pick one
of the four PDW names and press Start: the document lands in `base_scans.documents` and on the
timeline, and pages Zach.

- **Collector:** `pdw ingest scanner` (`app/internal/uploaders/scanner`), a long-running
  service that must be on the scanner's LAN. It runs on `mew-coolify` as the Coolify
  application `personal-data-warehouse-scanner` (docker compose build pack,
  `app/scanner-compose.yaml` + `app/scanner.Dockerfile`, deployed from `main` like the app).
  mew-coolify's default NIC is behind libvirt NAT, where the scanner cannot reach it, so the
  VM has a second NIC on the LAN: a macvtap on mew's `enp6s0` (`virsh domiflist mew-coolify`),
  `enp7s0` in the guest, DHCP with routes and DNS ignored (`/etc/netplan/60-lan.yaml`, which
  also routes mew's own LAN address via the NAT, since macvtap cannot reach its host). The
  container uses host networking and registers that LAN address. Settings are the Coolify
  environment (`SCANNER_HOST`, `SCANNER_ACCOUNT`, `SCANNER_DEVICE`, `PDW_API_URL`,
  `PDW_SECRET_TOKEN`); scans not yet sent survive redeploys in the `scanner-state` volume.
  Its log is the container's, in Loki like the other Coolify apps.
- **The button (`skey.go`):** Brother's "Scan to PC" protocol, what brscan-skey does. The
  service writes `TYPE=BR;BUTTON=SCAN;USER="PDW-Color";FUNC=FILE;HOST=<mew-coolify LAN address>:54925;APPNUM=5;
  DURATION=360;` to SNMP object `1.3.6.1.4.1.2435.2.3.9.2.11.1.1.0` (community `internal`)
  for each name and function, every two minutes. Start sends a UDP datagram naming the USER to
  `:54925` (twice; the service scans once per REGID+SEQ) and the panel waits on "Connecting
  to PC" until a scan job starts. The scanner shipped with SNMP v1/v2c **read-only**: every
  write answered `noSuchName`/`noAccess` until web admin Network > Protocol > SNMP was set to
  "SNMP v1/v2c read-write access" **and the printer was power-cycled** (its own restart after
  saving was not enough). The admin password is in Vaultwarden ("Brother MFC-L2710DW printer
  admin"). This panel has no WS Scan entry, so WS-Scan push destinations are not an option.
- **The pages (`native.go`):** Brother's own scan protocol on TCP 54921 (what brscan4 speaks):
  greeting `+OK 200` (`-NG 401` = busy, also for a few seconds after the previous session),
  an `I` request, then `X` with `M=CGRAY` (color) or `M=GRAY64` (the "B&W" profiles: 8-bit
  grayscale; the 1-bit `TEXT` mode streams an undocumented encoding) and `C=JPEG`. The
  scanner streams `0x64` records (7-byte header starting with the page number, then a
  length-prefixed JPEG chunk), `0x82` per page and `0x80` at the end; each page is one JPEG.
  It takes the feeder when loaded, else the glass. **While a press is pending the scanner
  will not run a WS-Scan or eSCL job**: it answers each page request with no image after
  ~60 s and then cancels (2026-11-01), so the press must be answered on 54921.
- **Pages to PDF:** each page's JPEG wrapped in the PDF unchanged (`pdf.go`), 300 dpi; the
  scanner returns 2480 px (8.27 in) wide.
- **Fake duplex:** the feeder reads one side. Scan the stack on a Duplex name, flip it without
  reordering, scan it again on the same name within 10 minutes; the backs arrive last sheet
  first and are interleaved reversed. `duplex_status` is `paired`, `mismatched` (page counts
  differ; what pairs is interleaved, the rest follows) or `fronts_only` (no second pass).
- **Transport:** every scan is spooled (PDF + record) before it is sent and removed once
  stored, so an outage delays a scan. The PDF goes to `/ingest/scans/document/resumable`
  (straight to the library), then one record to `/ingest/scans/batch`;
  `scans_drive_ingest` (sensor every 30 s) upserts by (account, scan_id) and lands the
  timeline row in the same run (fast lane).
- **Notification:** the outbox trigger pages `direct` rows and, as the one `self` exception,
  `scan_document` rows: Zach is standing at the scanner. The alert opens the event screen,
  whose Open PDF button hands the signed `item_media` link to the phone's PDF viewer.
- **Words:** `scan_enrichment` runs the shared vision pass (`SCANS_SOURCE`, reading
  `marts_files.attachments`) over the PDF's first page; the adapter folds the result into
  the snippet and search text.
- **Health:** pipeline `scans` has no data expectation (scanning is on demand); the service
  posts a heartbeat every 10 minutes that fails when the panel names cannot be registered or
  its spool cannot send.
- **Printing:** the same Coolify app runs a second service, `printer`, the worker for
  `printer.print_document` (reviewed prints on this Brother over IPP). See
  [Printing](mutations-and-app/account-and-device-mutations.md#printing-printerprint_document).

## comma.ai (the car's drives)

A comma device running openpilot records the drives. comma's API (`api.commadotai.com`, the backend of
comma connect) is reached with the JWT comma connect holds after a Google sign-in
(`src/personal_data_warehouse/comma_api.py`). `comma_sync` (Dagster, every 15 minutes) writes
`base_comma.devices` (the device, its last GPS fix, comma's lifetime and trailing-week totals) and
`base_comma.routes` (one row per drive; the timeline's `comma_drive` events, at `self`).

- **Setup.** `COMMA_API_TOKEN` on the Dagster deployment; the sensor sits out until it is set.
  `COMMA_ENABLED=0` pauses it, `COMMA_POLL_INTERVAL_SECONDS` changes the interval.
- **The token lasts 90 days and has no refresh.** The sync reads its `exp` claim into
  `ops.comma_sync_state.token_expires_at`, and from 14 days before it the pipeline reads
  `action_required` while still polling. To renew: sign in at connect.comma.ai, copy the JWT the
  site sends as `Authorization: JWT <token>`, and set `COMMA_API_TOKEN`. A refused token
  ends the run without retries.
- **comma deletes a free account's drives after about three days.** Measured: the API
  listed only the last three days' drives and any preserved route, far fewer than the lifetime
  total in the device's stats. The warehouse is therefore the only lasting copy: a route comma has aged out is
  never deleted here, and an outage longer than about three days loses drives for good.
- **A drive grows while it uploads.** Every poll re-reads the whole retained window; the upsert
  rewrites a route (and re-walks its timeline event) only when something other than `synced_at`
  changed. `share_sig`/`share_exp` (a link that lets anyone watch the drive) are never stored.
- **The GPS track.** comma derives a `coords.json` per segment (one minute) from its qlog and
  serves it from the route's blob `url`, the file comma connect draws its map from; the blob
  store takes no JWT. Each poll reads every segment up to the route's `procqlog` that
  `base_comma.route_segments` does not have yet, oldest drive first, into
  `base_comma.route_points` (1 Hz: `offset_seconds` since the drive started, `recorded_at`,
  `latitude`, `longitude`, `speed_mps`, `segment_distance_miles`, which restarts every segment;
  a drive's segment miles sum to its `distance_miles`). A segment with no fix gets a row with
  `point_count = 0`, so it is not fetched again; a 404 means not processed yet, retried next poll.
- **Camera footage is not synced, by Zach's choice (2026-11-08).** The device uploads only qlogs;
  footage stays on the car until it is overwritten, and pulling it means an athena upload request.
  If that changes, ask Zach which network the car may upload on first.

## Resideo thermostat

The integration covers a thermostat set up in the Resideo Connect app (package
`com.resideo.firstalert`, formerly First Alert). Its cloud is the **unofficial consumer API** at
`api.ha.resideo.com`, reached with the app's public Auth0 client
(`src/personal_data_warehouse/resideo_api.py`; the wire format comes from the MIT-licensed
sfcodes/ha-resideo). The developer portal (`developer.honeywellhome.com`) serves the older Lyric
generation, and a report from 2026-10-24 says it was not accepting registrations. The API can
change without notice: when it does, `/pipelines` shows `resideo` failing and the fix is that one
file.

- **Setup.** `RESIDEO_API_SUBSCRIPTION_KEY` on the Dagster deployment is the app's Azure APIM key,
  kept out of this repository; the sensor sits out until it is set. The refresh token lives in
  `private.resideo_oauth_tokens`, installed by `uv run personal-data-warehouse-resideo-auth` with
  `POSTGRES_DATABASE_URL` pointing at the warehouse. `RESIDEO_ENABLED=0` pauses the poller.
- **The token rotates, and reuse revokes the grant.** Every refresh runs under the row lock in
  `rotate_resideo_oauth_token`, because the poller and the mutation worker share the row.
- **Readings are changes.** `resideo_sync` polls every five minutes and refreshes
  `base_resideo.thermostats`; `base_resideo.thermostat_readings` gets a row only when the tracked
  state differs from its newest row, so backlight and firmware fields do not write rows. An empty
  account fails the run rather than reading green. Run freshness, not data freshness, is what
  proves the poller is alive on a steady day.
- **`resideo.set_thermostat`** (`app/internal/mutations/resideo.go`,
  `src/personal_data_warehouse/resideo_mutations.py`, the cloud worker). The review reads the
  thermostat on every load. After approval the worker re-reads the device, refuses a value outside
  its limits, skips a setpoint already held, writes, then reads back for up to 30 s. A 202 only
  means queued, so a change that has not appeared yet is `succeeded` with `verified: false`.
  With no schedule on, a temporary hold has no period to end
  at, so the worker sends a permanent one and the review says so.
  Offline or a 5xx is `failed_retryable`, but an approval over an hour old is `failed_terminal`, so
  a retry cannot change the heat at a time nobody chose. It never sends a command without its
  value: upstream saw a bare body switch a live thermostat off.
