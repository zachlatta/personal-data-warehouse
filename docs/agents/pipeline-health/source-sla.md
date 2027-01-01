# Source SLAs (C11)

Part of [pipeline-health.md](../pipeline-health.md). Start at [AGENTS.md](../../../AGENTS.md).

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
| `claude_duet` | the newest channel, task, work session or standalone session activity per organization, every poll; a failed resource read is a `read_error` | that exact item in `base_claude_duet.channels`, `sessions` or `tasks` |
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
is the one that does ([health sources](../health-sources.md)).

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

**A copied file missing from PDW.** A copy on a host only completes the first
part of the trip. The same sync pages through the independent file inventory in
`base_intelligence.run_agent_transcripts`. It keeps file metadata, including a
fingerprint of the path as `file_id`. It revisits finished runs because their
status can change without another copy. A failed page leaves earlier evidence
intact and makes the account inventory unknown. The same 30-minute expiry
applies to both reads.

For each nonempty file, allow one hour from the later of run completion and
the last copy, the usual agent upload tolerance. A run still in progress has
no deadline yet. After that, `missing_run_transcripts` counts files without
a nonempty session in `derived_ai_conversations.sessions`. A positive count
makes the scope `failing` for C11 and C34, including on a retired host.
`landed` still describes the newest item. The first matching upload clears
the gap on the next view read. This measures presence. Check event counts
separately before wiping a device.

Match the account and copying host to the session's account and device,
including after a move. Claude uses the filename stem as its Claude Code
session ID. Codex uses `client_session` for a rollout. Antigravity uses the
Argon ID `intelligence-run-<run_id>-<session_id>`. A renamed host must keep
the original device label when uploading its older exports.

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
covers [Mac screenshots](../local-uploaders.md#mac-screenshots-mac_screenshots) immediately.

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
