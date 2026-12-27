# Agent sessions and AI conversations

Moved out of AGENTS.md on 2026-10-01 so the file every session loads holds only the
contracts and the rules every change needs. Start at [AGENTS.md](../../AGENTS.md).

## Local Agent Sessions Upload Scheduler

Captures AI agent CLI session transcripts (Claude Code + Codex + OpenClaw + pi + Muse Code + Argon) so every device's
sessions are queryable in the warehouse. The append-only transcripts are tailed and shipped,
line by line, through the same Drive-inbox pipeline as Apple Messages/WhatsApp.

> The macOS LaunchAgent below runs on Zach's Macs (crobat, porygon) for Claude Code/Codex/pi/Muse Code/Argon. The
> **openclaw VM** runs the same uploader for OpenClaw sessions as a resident systemd user service — see
> [OpenClaw Agent Sessions](#openclaw-agent-sessions-openclaw-vm) below.

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.agent-sessions-upload`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.agent-sessions-upload.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.agent-sessions-upload.plist`
- Wrapper script: `bin/agent-sessions-upload-launchd`
- Run cadence: resident (`KeepAlive`, `RunAtLoad`, 10 s `ThrottleInterval`): each run is a
  five-minute `--watch` window (2 s while any transcript was modified within
  `--idle-after` 10 m, backing off up to `--max-interval` 30 s when idle), then the
  heartbeat, then the next window
- Command: `pdw ingest agent-sessions --mode incremental --watch 300s` (native Go in the signed pdw binary; the wrapper runs nothing else — no uv, no Python)
- Main run log: `~/Library/Logs/personal-data-warehouse/agent-sessions-upload.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/agent-sessions-upload.heartbeat`
- Status helper: `bin/agent-sessions-upload-status`

Use these commands when inspecting or repairing it:

```bash
bin/agent-sessions-upload-status
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.agent-sessions-upload
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.agent-sessions-upload
tail -80 ~/Library/Logs/personal-data-warehouse/agent-sessions-upload.run.log
cat ~/Library/Logs/personal-data-warehouse/agent-sessions-upload.heartbeat
```

If the plist changes, reinstall it with:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.agent-sessions-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.agent-sessions-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.agent-sessions-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.agent-sessions-upload
```

The uploader reads `~/.claude/projects/**/*.jsonl`, `~/.codex/sessions/**/rollout-*.jsonl`,
`~/.openclaw/agents/main/sessions/<sessionId>.jsonl`,
`~/.pi/agent/sessions/**/*.jsonl`, Muse Code's
`~/.local/share/muse/sessions/**/session.jsonl` (`$XDG_DATA_HOME/muse/sessions` when that is
set), and Argon's (Google Antigravity CLI, `agy`)
`~/.gemini/antigravity-cli/brain/*/.system_generated/logs/transcript_full.jsonl` (override with `AGENT_SESSIONS_CLAUDE_PROJECTS_DIR` /
`AGENT_SESSIONS_CODEX_SESSIONS_DIR` / `AGENT_SESSIONS_OPENCLAW_SESSIONS_DIR` /
`AGENT_SESSIONS_PI_SESSIONS_DIR` / `AGENT_SESSIONS_MUSE_CODE_SESSIONS_DIR` / `AGENT_SESSIONS_ARGON_SESSIONS_DIR`; set one to empty to disable that tool on a host).
Intelligence V2 runs' Argon copies are a second, opt-in Argon root,
`AGENT_SESSIONS_ARGON_RUN_EXPORTS_DIR`, unset by default (see
[Intelligence V2 run exports](#intelligence-v2-run-exports-a-second-opt-in-argon-root)). Each
tool's directory that doesn't exist on a given machine is simply skipped, so the same uploader
binary works everywhere. The OpenClaw scan ignores the `<sessionId>.trajectory.jsonl` runtime
trace and the `.json` sidecars next to each transcript.

**Codex compresses and archives its rollouts.** Newer Codex releases zstd-compress a settled
rollout in place (`rollout-*.jsonl.zst`) and move an archived one to `archived_sessions`
beside `sessions` (`AGENT_SESSIONS_CODEX_ARCHIVED_SESSIONS_DIR` overrides it; it is read only
while the sessions directory is). By 2026-11-26 every rollout in porygon's `~/.codex/sessions`
was compressed, so a scan of plain `*.jsonl` there found no Codex transcript: the device's C11
observation stopped (`codex` / porygon read `unknown` from 2026-11-26), whole sessions that
only ever existed archived never landed, and the lines Codex wrote between the uploader's last
pass and compression were never read. The uploader now reads both directories and both
forms. A compressed or archived rollout keeps its progress under the live path Codex first
wrote (`sessions/YYYY/MM/DD/<name>.jsonl`, from the date in the name), and the progress offset
counts decompressed bytes, so a rollout already shipped is not shipped again. The first
pass after an upgrade decompresses every rollout once (about 20 s for porygon's 1,021 on
2026-11-29); a watcher skips them after that.

**OpenClaw 2026.9 stopped writing `<sessionId>.jsonl` at all.** It imported every transcript
into the agent's SQLite store (`~/.openclaw/agents/main/agent/openclaw-agent.sqlite`, table
`transcript_events`: one row per event, `event_json` byte-for-byte the old JSONL line) and
left only `.deleted`/`.reset`/`.migrated` archives in the sessions directory. From 2026-09-09
to 09-20 the uploader therefore ran green every five minutes reporting `Discovered 0 agent
session transcript file(s)`, its heartbeat read `ok`, and no OpenClaw session reached the
warehouse -- a healthy uploader over a source that had moved is exactly what the run
heartbeat cannot see. The uploader now also reads that store (read-only, live, no snapshot:
it is >100 MB), with a per-session `seq` cursor kept in the same state file. The store path
defaults to `../agent/openclaw-agent.sqlite` beside the sessions dir, so blanking
`AGENT_SESSIONS_OPENCLAW_SESSIONS_DIR` disables both; `AGENT_SESSIONS_OPENCLAW_STORE_PATH`
overrides it. **The rewrite generation is part of the cursor**
(`transcript_rewrite_watermarks.generation`): a compaction or rewind reuses `seq` numbers for
different events, so a bare `seq` cursor would skip them; a new generation re-ships the
session and ingest dedupes by the event's own `id`. A host still on the JSONL layout has no
store file and is unaffected. The uploader tracks a byte offset per file,
coalesces new lines across files into full-size gzipped JSONL batches, and posts them through the
app's ingest endpoint (see below), which writes them into the `agent-sessions/inbox/` Drive
folder. The `--limit` flag bounds a run (useful for a first backfill). In Dagster, the
`agent_sessions_drive_inbox_sensor` + `agent_sessions_drive_ingest` asset consume the batches.

**A turn lands in seconds on an active host, and on transcript-file hosts the first line
after ten quiet minutes waits at most 30 s more.** Measured 2026-11-08 over seven days from
`timeline.events.first_seen_at - occurred_at`, Claude Code, Codex, OpenClaw and Argon turns
landed p50 3-4 min, p99 6-7 min, and almost none of it was work: the five-minute uploader
tick, a 60 s inbox sensor and a Dagster run start (~5 s), then a fast lane that took 15.2 s
for two rows because the `agent_session` roll-up's plan is costed at 1.6M and Postgres spent
5.4 s per query compiling JIT code for a 2 ms query. Now:

- the device runs `--watch`: a pass every two seconds while any transcript was modified within
  `--idle-after` (10 m, so a 40-120 s thinking gap adds nothing). After that, on
  transcript-file hosts, the pause grows to `--max-interval` (30 s) and returns to two
  seconds on the first new line. Hosts with an OpenClaw SQLite store on disk never back off
  and stay at `--interval` (2 s), because delaying the first turn after a quiet spell lets
  it land inside OpenClaw's whole-store rewrite behind a large batch. Idleness is read from
  on-disk transcript mtimes (far-future ones ignored), so an idle transcript-file host backs
  off from the first pass of every window. Before this, porygon ran 137 passes a
  window and 10% of a core with nothing to upload (2026-11-24). A window ends after five
  minutes (`AGENT_SESSIONS_WATCH_WINDOW`) so the wrapper posts the heartbeat; a failed pass
  ends it early and non-zero;
- a transcript whose size and mtime did not move costs the one `stat` discovery makes,
  and the OpenClaw store one of its database and WAL (a store modified in the last two seconds
  is read again, in case a write shared the read's mtime tick). Discovery skips the
  subdirectories that hold no transcripts and lists Argon's `brain` one level deep.
  `file_state` keeps each transcript's offset and line count, and a restarted watcher loads
  it in one query;
- the app NOTIFYs `pdw_agent_sessions_landing` when it stores a batch, and the resident
  `agent_sessions_landing_worker` in the Dagster container runs the asset's own
  `ingest_agent_sessions_inbox` (one advisory lock, so the worker and a sensor run never
  ingest at once) and then the timeline fast lane. `AGENT_SESSIONS_LANDING_WORKER_ENABLED=0`
  turns it off; the sensor stays the floor and the inbox the durable queue;
- the timeline engine runs with `jit = off` on both connections (1.7 s for that pass).

**Measure landing from `timeline.events.first_seen_at`, never `base_*.ingested_at`.** A
re-shipped row (an OpenClaw compaction re-sends the whole session) gets a new `ingested_at`,
which made October's OpenClaw events look 3.5 days late when they had landed in minutes.

## Client uploads via the app (the write path for remote devices)

Every *remote-device* uploader (agent-sessions, voice-memos, apple-notes, apple-messages) writes
through the app — those devices are untrusted and must not hold the Drive credential. Each device
POSTs domain payloads to the app's semantic ingestion endpoints (`POST /ingest/<source>/<type>`,
e.g. `/ingest/agent-sessions/batch`, `/ingest/apple-messages/batch` + `/attachment`,
`/ingest/voice-memos/audio/resumable` + `/metadata`, `/ingest/apple-notes/body` + `/attachment` +
`/revision`). The app owns the Drive credential, folder ids, object keys, `kind` values, and
`pdw_*` tags; the device holds none of that. The app writes byte-identical Drive objects, so the
Dagster `*_drive_ingest` readers are unchanged.

**Exception — the in-process WhatsApp client writes directly to Drive.** It runs *inside* the
trusted prod Dagster deployment (co-located with the app on mew-coolify) and already holds the full
Drive read+write credential the readers use, so the app indirection buys nothing and only re-adds
a Cloudflare 100 MiB body cap on its large media (WhatsApp videos). It builds the same Drive
`ObjectStore` the `whatsapp_drive_ingest` reader builds and writes `whatsapp/inbox/batches/` +
`whatsapp/inbox/media/` objects itself (byte/tag-identical to what the app would have written),
deduping by content sha. There is **no** `/ingest/whatsapp/*` endpoint — see
[WhatsApp Client](other-sources.md#whatsapp-client-linked-device). (Note `claude_desktop_client` also runs in
Dagster but still posts to the shared `/ingest/agent-sessions/batch`: small payloads, no cap
problem.)

Every uploader therefore needs the warehouse URL and the app secret token. The canonical source
is pdw's own config: because the uploaders run via `pdw ingest <source>`, the pdw CLI resolves the
URL + token the way it does for every other command (`pdw login`, then `PDW_API_URL` /
`PDW_SECRET_TOKEN`) and passes them down — so a single `pdw login` configures uploads too, with no
separate ingest URL to manage. The client reads `PDW_API_URL` (legacy alias: `MCP_BASE_URL`) for
the URL and `PDW_SECRET_TOKEN` (legacy alias: `MCP_SECRET_TOKEN`) for the signing key. Without any
of them the uploader fails fast. On the app side, ingestion turns on automatically when the object
store is configured; per-source folders default to `PDW_OBJECT_STORE_GOOGLE_DRIVE_FOLDER_ID` and
can be overridden with `PDW_INGEST_<SOURCE>_FOLDER_ID` (e.g.
`PDW_INGEST_AGENT_SESSIONS_FOLDER_ID`). Uploads are authenticated with the same HMAC scheme as
signed download links, bound to the endpoint and the body's sha256, and the app dedups by stable
content sha. `<SOURCE>_STORAGE_BACKEND` / `<SOURCE>_GOOGLE_DRIVE_FOLDER_ID` now only provision the
Dagster reader's Drive access (the reader still reads Drive directly); they no longer affect how
clients write.

### Large uploads and the Cloudflare 100 MiB cap

The public app hostnames are fronted by **Cloudflare**, which hard-caps request bodies at **100
MiB** on non-Enterprise plans (it answers `413 Payload Too Large` before the request reaches the
app, whose own cap is `PDW_INGEST_MAX_OBJECT_BYTES`, default 512 MiB). Voice memos in particular
routinely exceed 100 MiB, so a client posting to the Cloudflare URL silently fails on big files —
and because a per-file failure used to re-raise, a single oversized memo wedged the whole run.

The upload client (`app/internal/ingestclient`, shared by every `pdw ingest` uploader; the
Python `ingest_client.py` is now only the server-side sliver the Claude Desktop poller uses to
post agent-session batches from Dagster) handles this two ways:

- **Prefer a Tailscale-direct origin.** When `PDW_INGEST_TAILSCALE_HOST` names a tailnet node
  (e.g. `mew-coolify`, the host the app runs on) — or `PDW_INGEST_DIRECT_URL` gives an explicit base — the client
  resolves that node's current tailnet IPv4 via the `tailscale` CLI and, if it answers `/healthz`
  as the app, sends uploads straight there over plain HTTP (Tailscale/WireGuard is the transport
  encryption) with the public `Host:` header so Traefik still routes to the app. That bypasses
  Cloudflare entirely and lifts the ceiling to the app's 512 MiB cap. Off-tailnet (probe fails) it
  transparently falls back to the public `PDW_API_URL`. These are set in the gitignored repo `.env`
  on the tailnet machines, so the committed repo stays generic. `PDW_TAILSCALE_BIN` overrides the
  CLI path.
- **Defer what the route still can't carry.** `Client.EffectiveMaxUploadBytes` reports the
  real ceiling for the chosen route (512 MiB direct, else min(app cap, 100 MiB)); the Muse
  uploader defers a blob above it instead of 413-ing and wedging.
- **Photos and voice-memo audio do not use a body route at all.** Their signed start request
  (`/ingest/photos/file/resumable`, `/ingest/voice-memos/audio/resumable`) is tiny, and the
  file's bytes go straight into an app-created Drive resumable session in 16 MiB chunks. This
  works through the public app URL and has no per-file ceiling; Drive's acknowledged range
  handles lost responses and its final sha256 + size gate the metadata upload.

**The Tailscale-direct route has a TIME ceiling, not just a size one: Traefik's 60-second
entrypoint `readTimeout`.** Coolify's proxy on mew-coolify is Traefik v3 with no
`respondingTimeouts` set, and Traefik v3 defaults `readTimeout` to 60s, so any request body
that takes longer than a minute to send is cut: the app logs `status=400 duration=1m0.2s`
(the body read failed) and the client receives `499` or `504`. At the ~6-10 MiB/s porygon
reaches over Tailscale that is roughly 350-600 MiB, which is why a 371 MiB and a 430 MiB memo
each needed 60-150 failed runs to land in August/September 2026 (a run succeeded only when
the link happened to be fast), and why a 625 MiB, 2 h 42 m recording on 2026-09-30 failed
every run until voice-memo audio moved to the resumable session. The client's own timeout
scales with size (~1 MiB/s floor), so a 499 there is the proxy, not the client. The
remaining raw-body endpoints (Apple Messages / Notes attachments, manual-finance documents,
Muse files) are still bounded by it; a file that needs more than a minute belongs on the
resumable path, not on a longer proxy timeout.

Agent-session SQL starting points are the source-owned raw event tables
`base_claude_code.events`, `base_codex.events`, `base_openclaw.events`, `base_pi.events`, `base_muse_code.events`, `base_argon.events`, `base_claude_desktop.events`,
`base_chatgpt.events`, `base_muse.events`, and `base_intelligence.events` (one row per transcript/conversation line; `device` tags the machine where
applicable). Cross-source querying uses `marts_ai_conversations.events`, and per-session roll-ups
(counts, token sums, title, cwd/git, first prompt, `bot_id`/`bot_slug`) use `marts_ai_conversations.sessions`.
Intelligence bot metadata, turns, and thread messages are synced incrementally by the Dagster
`intelligence_sync` asset (`INTELLIGENCE_BASE_URL`, `INTELLIGENCE_API_KEY`, `INTELLIGENCE_ACCOUNT`)
into `base_intelligence.bots`, `base_intelligence.bot_turns`, `base_intelligence.bot_messages`, and
`base_intelligence.events` (for V2 container bot turns and any finished V1 Paseo turn without a
host-disk session), all redacted through `card_redaction.redact_row`. The same run copies each
burst dev box's lifecycle into `base_intelligence.devboxes`, which is how
[`marts_ops.source_upstream_health`](pipeline-health.md#a-sources-own-sla-c11) knows a box was
wiped. It also records the host lifecycle (including completed removals), first use
of each supported provider and when a file first became available to its uploader
in `base_intelligence.hosts`. A container session may wait for a checkpoint before
the file reaches the host; `lost_copies` lists the finished ones that never did. The [first report check](pipeline-health.md#devices-that-have-never-reported)
matches the account and `host_name` to the uploader's device name. Use
`marts_ai_conversations.bot_turns` to join bot turns to PDW sessions and
`marts_ai_conversations.bot_session_coverage` to check per-bot transcript lag. Free-text
content is available through `timeline.search_text()` with `source = 'agent_session'` (and
`source = 'intelligence'` for bot thread messages and [Channels](#intelligence-channels)). (Not to be
confused with `ops.ai_processing_agent_runs` / `ops.ai_processing_agent_run_events` /
`ops.ai_processing_agent_run_tool_calls`, which log the warehouse's own internal enrichment agent.)

**The internal agent's log is masked, its reading is not.** Those three tables' rows are built only
by `agent_run_row`, `agent_run_event_rows` and `agent_run_tool_call_rows` in `agent_runner.py`,
which mask tax IDs and credentials with `credential_redaction` in the logged copy, before it is
shortened. The reading an enrichment stores comes from `AgentRunResult.final_output_json` in memory
and is not masked. **A masked logged answer is never reused as a reading.** File attachment and
screen timelapse enrichment recover a run that finished before a crash from the log
(`load_completed_agent_run`, `load_completed_agent_run_for_subject`). When
`logged_output_is_masked` finds a marker in that answer, they copy a full reading of the same
content if one is stored, and otherwise read the file again, reopening its completed claim
(`claim_ai_processing(reopen_completed_run_id=...)`). That second payment is the accepted price of
not keeping an unmasked copy; an answer without a marker is still reused and never paid for twice.
Any new reader of a logged `final_output_json` has to make the same check.

**A bot turn finds its session by the turn id in the prompt, then by time.** Intelligence
opens each prompt with `--- Turn <turn uuid> (bot <slug>, <kind>) ---`, and
`marts_ai_conversations.bot_turns` pairs a turn with the session of the same bot whose
`first_prompt` carries that header (`match_method = 'paseo_turn_header'`). Several threads of
one bot can run at once, so time alone can swap two sessions. Prompts also quote other turns'
headers, so the real one is the header followed by an opening line Intelligence's
`BuildPrompt` writes; a bare header counts only when no such header exists.
**A new `BuildPrompt` opening line has to be added to `_BOT_TURN_REAL_HEADER_REGEX_SQL`**
(`postgres.py`), or a quoted header can win. Sessions that name no known turn fall back to
closest start and end times (`paseo_cwd_window`). Container turns use the run id in the
session id, then the same header, then time (all `container_export`), and
`marts_ai_conversations.sessions` tags container sessions with the same rules.

**Turns and messages already synced are read again**, because upstream has no `updated_at`
on messages and a retry can move a message to another turn or put a failed turn back to
queued. Each sync re-reads every queued, starting or running turn, the last 48 hours of
messages, and the messages of every turn it just read. Only rows that differ are written.
`ops.intelligence_sync_state.messages_repaired_at` records the one full re-read of older
messages; setting it to the epoch makes the next sync do it again.

`marts_ai_conversations.bot_session_coverage` counts failed or canceled turns with no
`agent_id` in `never_started_turns`: no agent ran, so no transcript can exist, and they are
left out of the alarm and `coverage_pct`. A succeeded turn with no `agent_id` still counts
as missing.

### Intelligence Channels

Channels is where the owner and the bots talk by topic. The same `intelligence_sync` asset
copies its six tables under their own names: `base_intelligence.comms_channels`,
`base_intelligence.comms_topics`, `base_intelligence.comms_messages`,
`base_intelligence.comms_reactions`, `base_intelligence.comms_reads` and
`base_intelligence.bot_comms_settings`, with `topic_id` on `base_intelligence.bot_turns` and
`comms_wakes_enabled` on `base_intelligence.bots`. Every text and JSON field goes through
`redact_row`, as bot messages do. Column meanings are in Intelligence's `bot_comms.sql`
migration; its `comms_*_status` and `comms_message_refs` views are not copied. Read:

- `marts_ai_conversations.bot_channel_messages`: a post with its channel, topic, sender, turn,
  mentions, refs and reactions. `refs` is what the sender claimed, unproven.
- `marts_ai_conversations.bot_channel_topics`: a topic's state, owner bot, decision and unread
  count. `status = 'waiting_owner'` is a topic that waits on the owner; nothing alerts on it.

A turn of kind `comms` hangs on a hidden thread: what it said is a Channels message with that
`turn_id`, not a row of `base_intelligence.bot_messages`.

**How a change is caught.** Upstream keeps no change time and no tombstone.

| table | each sync |
| --- | --- |
| channels, topics, reactions, reads, settings | read whole; PDW's copy is made equal to it, so an edit lands and a reaction taken back is deleted |
| messages | Intelligence hashes the ids, turns and senders of each block of 500 ids; only a block whose hash differs from PDW's is read. A new message, one whose id committed late, and an old one whose `turn_id` or `sender_bot_id` became NULL all change the hash |

A body, its mentions and its refs are never edited upstream, so an edit made by hand there
would not be seen. A whole read costs half a second (reactions, reads) to a second (topics) per
1,000 rows: cheap to about 20,000 rows in one table, past which the run logs a warning and the table needs
a change cursor. An empty answer for a table PDW holds rows of is refused (reactions excepted:
they can all be taken back), so a key that lost its access cannot wipe the copy.

**A Channels failure stays in Channels.** Each table syncs on its own. One that cannot be read,
or an Intelligence from before Channels, leaves bots, turns, messages and transcripts syncing;
`ops.intelligence_sync_state` then has `status = 'partial'` with the table in `error`, and
`marts_ops.pipeline_health` reads `attention` for `intelligence`. `comms_synced_at` is the last
run that read them all. The tables are `support` in the pipeline registry, so a quiet Channels
never reads late.

On the timeline each message is one `channel_message` row (adapter `intelligence_comms_message`):
the owner's posts `self`, bots' and system posts `background`. Its context names the channel and
topic, `timeline.context()` reads the topic by id, and a renamed topic or channel re-emits its
messages. `tests/test_intelligence_channels.py` runs all of this against a real Postgres upstream.

### How contracts C34 and C35 are graded

`scripts/contract_audit.py` reads two witnesses of what exists. For C34, each uploader's own
report of its newest transcript (`marts_ops.source_upstream_health`, one scope per agent and
host), and the hosts and agents bot turns ran on. An agent no host reports, or one whose bot
turns ran on a host without one session arriving, is missing. So is a permanent host no agent
reports from: the audit reads those hosts from this file (the Macs in the note at the top, and
the Linux sections' headings), so a new one belongs there. An agent no transcript was ever
reported for on a permanent host is named, because nothing says whether it is used there.

**Muse's stored sessions are kept, and its new ones must arrive too.** Hosted Muse runs on its own
VM, not on a development host, so C34 reads the `muse` row of `marts_ops.pipeline_health`: its
status and its detector's. `failing` in either is red, anything else but `ok` is yellow, and so is
a missing row. Muse Code needs its stored sessions and whatever its uploaders report.

**A wiped temporary box is not a missing host.** A box named `<name>-YYYYMMDD-<hex>` stops
reporting when it is wiped, so its scope reads `unknown` for good. The audit then asks whether
the newest event it reported had landed: yes is fine, no is a lost session. Any other host that
stops reporting is not green. A box or host that never uploaded is in no table, and the audit
says so.

C35 counts, per bot, the turns that finished in the last 7 days and over 2 hours ago without a
transcript of their own (an event inside the turn's time, since a reused agent's turns share one
session) or without metadata (its bot's slug, the message that started it, its reply). Turns
that never started an agent have no transcript. A turn PDW never received shows only if a message
names it or it is Intelligence's newest, so C35 is never better than "not graded".

### The stored session roll-up: `derived_ai_conversations.sessions`

**`marts_ai_conversations.sessions` reads a stored table, not the events.** Until
2026-12-14 it was a live `GROUP BY` with nine ordered `array_agg`s over every agent event
(7M rows, 40+ GB): a `SELECT count(*)` took 20.5 s across seven workers. The
`agent_session` timeline adapter re-aggregated the same union on every page and ran six
per-session probes after it: 467 ms a page, 14,784 s of database time over ~79 hours.
Both now read `derived_ai_conversations.sessions`, one row per `(source, session_id)`
(~49k rows).

- **Kept by triggers, in the writer's transaction.** Each of the nine `base_*` event tables
  has statement-level `AFTER INSERT/UPDATE/DELETE/TRUNCATE` triggers
  (`ai_conversation_session_rollup_*`, function
  `internal.ai_conversation_session_rollup_refresh`). A write recomputes exactly the
  sessions it touched, from their `base_*` rows. A recompute, not counters, because a
  session's lines arrive over many batches and a batch may rewrite stored lines (the
  upsert, the Codex renormalizer, the card and credential scrubs). An UPDATE that changes
  only tool payloads recomputes nothing. Every write path is covered without its own
  hook, including a hand-run SQL repair.
- **Two writers of one session** take a per-session advisory lock, so the second
  recomputes after the first commits and neither batch is lost
  (`test_concurrent_writers_of_one_session_both_land`).
- **First build and rebuilds** happen in `_ensure_ai_conversation_session_rollups`, which
  runs from both `ensure_agent_sessions_tables` and `ensure_timeline_tables`. On deploy,
  whichever runs first builds the table before the `agent_session` backfill can walk an
  empty one. It builds whenever events exist and `ops.ai_conversation_session_rollup_state`
  has no record of a full build at the current `AI_CONVERSATION_SESSION_ROLLUP_VERSION`.
  The record is written in the build's own transaction. The table having rows proves
  nothing: the triggers exist before the first build, so a write in between leaves a
  current row behind (`test_a_write_before_the_first_build_does_not_stand_in_for_it`).
  **Bump that constant whenever the computation changes.** The rebuild holds `SHARE`
  locks on the event tables (writers wait, readers do not) so no trigger can commit
  underneath it. Missing triggers are checked per table, never by bare name, because all
  nine tables are physically `events` (`test_ensure_restores_one_tables_missing_triggers`).
- **Columns.** Absent values are `''`, `0` and the epoch here; the mart turns them back
  into the `NULL`s the live aggregate returned, column for column
  (`test_every_source_converges_on_the_live_aggregate_across_batches` holds it to the old
  SQL). `min_entrypoint`, `non_sidechain_event_count` and the `opening_prompt_*` columns
  are the adapter's classification inputs. `opening_prompt_raw_json` keeps only the
  `isMeta`/`isCompactSummary` flags of that row's `raw_json`.
- **What still reads events per session.** The adapter's recurrence, launcher and
  delivery rules (`_agent_scheduled_prompt`, `_agent_launched_by_session`, ...) probe the
  event tables for the sessions on a page; only the page itself comes from the roll-up.
  `source_table` stays `ai_conversation_events`, so a row's `source_pk` still drills to
  the events.
- **Health.** pg_depend sees only the roll-up, so `MART_VIEW_TRIGGER_INPUTS` in
  `pipeline_health.py` names the nine event tables. The mart is still judged on every
  agent source's own SLA.

### Codex tool calls: one custom tool, many inner calls

**Codex runs nearly every tool through a custom tool, and until 2026-10-02 PDW stored those
rows as noise.** A custom tool takes free-form text instead of JSON arguments: `exec`, whose
input is a small JS program that may make several inner calls (`tools.exec_command`,
`tools.mcp__skills__skill_read`, `tools.web__run`, `tools.apply_patch`, ...), and
`apply_patch`. The normalizer handled only `function_call`/`function_call_output`, so every
`custom_tool_call` and `custom_tool_call_output` row landed as `role = 'meta'` with an
empty `tool_name`, `tool_input_json` and `tool_result_json`. Measured on production that
morning: 75,541 calls and 75,690 outputs against 82,323 function calls over the whole
history, and from July on the custom shape was most of Codex's tool use (22,482 calls in
the week of 2026-08-31). Every "pair tool calls with results" query — the guide's own
advice — saw almost none of it, and a skills-usage audit had to parse `raw_json`. The
hosted `web_search_call`, `tool_search_call`/`tool_search_output` and
`image_generation_call` items had the same gap.

What the normalizer writes now (`_apply_codex_response_item`):

- **The call** is `role = 'assistant'`, `subtype = 'tool_use'`, `tool_name` = the custom
  tool's own name (`exec`, `apply_patch`), `turn_id` = the call id. `tool_input_json` is
  `{"input": <verbatim text>}` plus, for `exec`, `tools` (distinct inner tool names in
  first-call order) and `commands` (every `cmd` string literal, decoded; a command built
  from a variable is only in `input`), and for `apply_patch`, `files`. `tool_name` stays the
  custom tool rather than one inner tool because a script routinely calls several; the
  inner names are an array lookup away.
- **The output** is `role = 'tool'`, `subtype = 'tool_result'`, same `turn_id`, `text` = the
  joined output text, `tool_result_json` = `{"output", "exit_codes", "truncated"}`.
  `exit_codes` are read only from an `exec_command` result chunk's header
  (`{"chunk_id":…,"exit_code":N,…,"output":…}`), so an `exit_code` printed inside some
  command's own output never counts.
- `web_search`, `tool_search` and `image_generation` are named tool rows; a generated
  image's base64 stays in `raw_json` only.
- Tool rows carry no turn text, so the timeline's `agent_session_turn` adapter (user and
  assistant rows **with** text) and search are unchanged.

Codex also writes an `event_msg` / `item_completed` row per inner call since 2026-08-31
(`CommandExecution` with `command`, `aggregated_output`, `exit_code`; `McpToolCall`;
`FileChange`). Those stay `meta` with the detail in `raw_json`: they have no call id linking
them to their `exec`, they do not exist before 2026-08-31, and naming them as tool rows too
would count every command twice. `marts_ops.agent_usage` reads them for exactly that reason
and skips the `exec` call they follow.

**History was rewritten from each row's own `raw_json`, not re-ingested from Drive.** Every
row stores its source line and `codex_event_row` is a pure function of (line, session,
seq), so `AgentSessionsDriveIngestRunner` re-runs the normalizer over stored rows whose
`subtype` is still one of `LEGACY_CODEX_TOOL_SUBTYPES` and upserts them through the normal
write path, newest first, same primary key. The table is the cursor: a rewritten row no
longer carries a legacy subtype (the normalizer never writes one), so each ingest run
resumes where the last stopped, and `codex_events_legacy_tool_rows_idx` — partial over
exactly those subtypes — makes the probe an index scan that is empty once converged. It is
capped at `AGENT_SESSIONS_CODEX_RENORMALIZE_ROWS_PER_RUN` (5,000) rows a run because an
output row is ~16 KB of `raw_json` and the rewrite adds the output to `text` and
`tool_result_json` as every other provider's tool rows do: ~150k rows is ~1 GB on disk,
and spreading it over ~30 runs keeps its WAL far under what the archiver ships. A rewritten
row carries the run's `ingested_at`, so the `agent_session` timeline adapter re-reads the
sessions it touched (their `assistant_events` count grows). `base_codex.events` rows still
in a legacy subtype after convergence are ones whose `raw_json` would not parse; the run
logs them and stops rather than refetching them forever.

### Codex session titles: `session_index.jsonl`

**No Codex rollout line names its thread, so until 2026-12-15 every Codex session reached
`marts_ai_conversations.sessions` untitled**, and
`marts_ai_conversations.events.session_title` was empty on every Codex row. Codex keeps
the name the user sees (in T3 Code and the Codex app) in `CODEX_HOME/session_index.jsonl`
(beside `sessions/`), one line per rename: `{"id", "thread_name", "updated_at"}`. The
newest `updated_at` per id is the name; on a tie the later line wins, and a blank newest
name names nothing (the last shipped name stays). A rollout with no index entry (a
`codex exec` run or a sub-agent thread Codex never named) stays untitled; that is the
source having no name, not a lost one.

- **The uploader** (`app/internal/uploaders/agentsessions/codextitle.go`) reads the index
  once a pass and ships the name as `record.session.title` on every Codex line, so lines
  shipped after a session is named land titled (`codex_event_row` sets `session_title`
  from it).
- **A rename touches only the index, never the rollout**, so a watcher that skips an
  unchanged rollout would never see it. Whenever a session's name differs from the one
  this host last shipped (the `session_title_state` table beside `file_state` in the
  uploader's SQLite state), the uploader ships a `codex_session_title` record
  (`record: {tool, session_id, title}`) and records it as shipped only once its batch is
  uploaded. Sessions shipped before titles were read have no shipped name, so the first
  pass after the upgrade names every one of them; a restart ships nothing again.
- **Ingest** (`AgentSessionsDriveIngestRunner`) takes the newest title record per session
  and `set_agent_session_titles` rewrites `session_title` on every stored row of that
  session whose title differs, with the run's `ingested_at`/`sync_version`. The roll-up
  triggers then recompute `derived_ai_conversations.sessions` (its title is the first
  non-empty by seq, and every row now carries the same name), and the moved
  `ingested_at` makes the `agent_session` and `agent_session_turn` timeline adapters
  re-read the session. A title record never becomes an event row. The legacy Codex
  renormalization keeps a row's stored `session_title`.

### OpenClaw Agent Sessions (openclaw VM)

OpenClaw runs on the `openclaw` Ubuntu VM (libvirt/KVM guest on `rotom`; reach it with
`ssh openclaw`, or `ssh -J rotom openclaw` when direct TCP is wedged — pings work but SSH can
time out, a known rotom-side issue). It writes one JSONL transcript per session under
`~/.openclaw/agents/main/sessions/` (through 2026.8; since 2026.9 in the agent's SQLite
store, which the same uploader reads -- see above). Because the VM is Linux (no launchd), the uploader runs as
a resident **systemd user service** (zrl has `Linger=yes`, so user units run without an active login).

- Checkout: `~/dev/zachlatta/personal-data-warehouse` (clone of `main` via a read-only GitHub
  deploy key; `core.sshCommand` points at `~/.ssh/pdw_deploy_key`). The checkout supplies only
  the wrapper, the shared lib and `.env`; the uploader itself is the native Go
  `pdw ingest agent-sessions`, so the VM needs a Linux release of the pdw binary at
  `~/.local/bin/pdw` (or `PDW_BIN`) and no `uv`/Python at all.
- Env: `~/dev/zachlatta/personal-data-warehouse/.env` holds the **app-ingest** config (the VM has
  no Drive credential): `PDW_API_URL` (the app, `https://data-warehouse-mcp.zachlatta.com`),
  `PDW_SECRET_TOKEN` (= the app's `PDW_SECRET_TOKEN`/`MCP_SECRET_TOKEN`),
  `AGENT_SESSIONS_STORAGE_BACKEND=http_app`, and `AGENT_SESSIONS_ACCOUNT=zach@zachlatta.com`
  (tags the envelope `account` + keys the upload-offset state DB — keep it stable).
  `AGENT_SESSIONS_CLAUDE_PROJECTS_DIR=`/`AGENT_SESSIONS_CODEX_SESSIONS_DIR=` are blanked so the
  VM uploads only OpenClaw sessions. `device` auto-resolves to the hostname `openclaw`. Uploads
  POST to the app, which writes the batch into the Drive inbox the Dagster ingest reads — see
  [Client uploads via the app](#client-uploads-via-the-app-the-write-path-for-remote-devices).
- Systemd unit: `personal-data-warehouse-agent-sessions-upload.service` (user scope, enabled for `default.target`).
- Checked-in template: `ops/systemd/personal-data-warehouse-agent-sessions-upload.service`.
- Wrapper: `bin/agent-sessions-upload-systemd`; status helper: `bin/agent-sessions-upload-status-systemd`.
  Its heartbeat reports the `openclaw` pipeline unless the unit sets
  `AGENT_SESSIONS_HEARTBEAT_PIPELINES` (comma-separated pipeline names).
- Run cadence: resident. The service is `Type=simple`, `Restart=always` (`RestartSec=5`), and
  each run is one five-minute `--watch` window, as on the Macs, except that a host with an
  OpenClaw SQLite store polls every two seconds and never backs off. There is no timer: on
  2026-11-06 a restarted user manager left the old five-minute timer `active (elapsed)` with
  `Trigger: n/a`, and mew-dev uploaded nothing for 13 hours.
- Run log: `~/.local/state/personal-data-warehouse/agent-sessions-upload.run.log`;
  heartbeat: `~/.local/state/personal-data-warehouse/agent-sessions-upload.heartbeat`.

Inspect or repair it (from `ssh -J rotom openclaw`):

```bash
~/dev/zachlatta/personal-data-warehouse/bin/agent-sessions-upload-status-systemd
systemctl --user status personal-data-warehouse-agent-sessions-upload.service
systemctl --user restart personal-data-warehouse-agent-sessions-upload.service   # start a fresh window
journalctl --user -u personal-data-warehouse-agent-sessions-upload.service -n 80 --no-pager
tail -80 ~/.local/state/personal-data-warehouse/agent-sessions-upload.run.log
```

Install / reinstall the units after editing the templates:

```bash
mkdir -p ~/.config/systemd/user
# A host still on the five-minute timer: remove it first.
systemctl --user disable --now personal-data-warehouse-agent-sessions-upload.timer 2>/dev/null
rm -f ~/.config/systemd/user/personal-data-warehouse-agent-sessions-upload.timer
cp ops/systemd/personal-data-warehouse-agent-sessions-upload.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now personal-data-warehouse-agent-sessions-upload.service
```

To pull new code: `cd ~/dev/zachlatta/personal-data-warehouse && git pull` for the wrapper and
`pdw update` for the uploader (there is no Python environment to sync any more). Because
uploads go through the app, end-to-end also depends on the **app** (`/ingest/agent-sessions/batch`)
and the **prod Dagster** reader both running `main` (the app writes the object tags the Dagster
reader expects, and the reader carries `openclaw_event_row`). Land/deploy code on both before
relying on the service.

### mew-dev (Linux dev VM)

`mew-dev` (libvirt guest on `mew`, a Paseo host since 2026-10-24) runs the same resident
systemd user service for its Claude Code and Codex sessions. Differences from openclaw: the `.env` keeps the
Claude/Codex/pi scans on (it only sets `AGENT_SESSIONS_ACCOUNT=zach@zachlatta.com` and
`PDW_INGEST_TAILSCALE_HOST=mew-coolify`), and a drop-in
(`~/.config/systemd/user/personal-data-warehouse-agent-sessions-upload.service.d/`) sets
`AGENT_SESSIONS_HEARTBEAT_PIPELINES=claude_code,codex,pi` and loads `PDW_SECRET_TOKEN` from a
0600 `EnvironmentFile`, so the interactive `pdw` CLI there keeps its own issued token. `device`
resolves to `mew-dev`.
Reading Intelligence V2 runs' Argon copies on this VM is one more drop-in,
`20-argon-run-exports.conf`, left for a separate host step (see
[Intelligence V2 run exports](#intelligence-v2-run-exports-a-second-opt-in-argon-root)).

### mew (the hypervisor) and other runtime-only Linux hosts

`mew` runs Claude Code and Codex but is not a development host, so it has no checkout. Like
porygon's LaunchAgents, its uploader runs from a runtime directory,
`~/.local/share/personal-data-warehouse/` (`bin/` holds `_pdw-upload-lib.sh` and the
`*-systemd` wrappers; an optional 0600 `.env` beside it), installed and refreshed from
mew-dev with `bin/sync-linux-device-runtime mew [--enable]`. That writes the checked-in
unit with its paths pointed at the runtime, reloads, and restarts the service when the unit
changed; it refuses a host whose unit runs a checkout (mew-dev, openclaw). A
`10-host.conf` drop-in holds what is per-host: `EnvironmentFile=%h/.config/pdw/ingest.env`
(0600, `PDW_SECRET_TOKEN`, the same signing secret mew-dev uses), `PDW_API_URL`,
`PDW_INGEST_TAILSCALE_HOST=mew-coolify`, `PDW_INGEST_MAX_OBJECT_BYTES` (mew-dev's value),
`AGENT_SESSIONS_ACCOUNT`,
`AGENT_SESSIONS_DEVICE=mew` and `AGENT_SESSIONS_HEARTBEAT_PIPELINES=claude_code,codex`.
The user needs `Linger=yes` so the unit runs without a login. `pdw` is a release binary at
`~/.local/bin/pdw`, kept current by its own auto-update, without help from another job on
the host: the `pdw ingest` that opens a window starts the updater, and the next window runs
the new version. The heartbeat that closes a window never starts it, because systemd kills
what is left of the window a moment later. When ingest fails at once,
`ExitType=cgroup` in the unit (systemd 250 or later; an older one ignores it) keeps the
window open until the updater is done, so a release that repairs ingest can still arrive.
It is not an `ExecStartPre` update because that would add a release check to every restart,
one about every five seconds while ingest is failing, and hold back each upload until the
check ends. To see whether a host is current, run `~/.local/bin/pdw update --check` there.

### Muse Code (the Muse models' coding CLI)

Muse Code (`muse`, source `muse_code`, `base_muse_code.events`) is a local coding CLI like
pi. It is **not** Muse, Meta's hosted agent below, even though the two share a name and a
model family. It keeps one append-only event log per session at
`<data>/muse/sessions/YYYY/MM/DD/<session-id>/session.jsonl`. A subagent's log is nested at
`<parent-id>/subagent/<child-id>/session.jsonl`. The session id is the directory name.
`session.peer-history.jsonl` and the `.msp-view-v1/` index are derived views, so the
uploader skips them. A subagent's own lines never name its parent, so the uploader reads
the parent from the path and ships it on every line as `session.parent_session_id`.

Each line is a runtime record `{id, sequence, recorded_at, payload_type, payload}`.
`recorded_at` is epoch **microseconds**, and `id` is the row's `event_uuid`.
`muse_code_event_row` maps the records as follows (shapes checked against 1.4.7 on
2026-10-13):

- `runtime.user_intent.accepted`: a `user` row holding `refill_blocks`, which is what Zach
  typed. `model_messages` is the same turn with the harness's `<system_instructions>`
  prepended.
- `runtime.session` run events: `assistant_message_committed` is the reply.
  `assistant_tool_calls_committed` and `tool_result_batch_committed` are one row per
  parallel batch, paired by `turn_id`. `model_completed` carries usage and the model.
  Reasoning is kept in `raw_json` only.
- The run's `started` prompt repeats the user intent in a main session, so it stays
  `meta`. In a subagent it is the brief from the parent, so it is the `user` row.
- Automatic session names (`session.name.changed` with `source = 'automatic'`, such as
  "round-conjunction") are not used as titles. The first prompt is a better title.
- Everything else (tasks, approvals, reminders, `retained_frame` transactions, and
  `retained_marker` placeholders for ephemeral records, which have no time) is a `meta`
  row.

The `muse_code` pipeline has a 45-day data interval, borrowed from pi. Its detector is the
`agent-sessions-upload` run heartbeat.

### Argon (Google Antigravity CLI, `agy`)

Argon (`agy`, source `argon`, `base_argon.events`) is Google's Antigravity CLI running
Gemini 4 Argon. It keeps one untruncated append-only transcript per session at
`~/.gemini/antigravity-cli/brain/<session-id>/.system_generated/logs/transcript_full.jsonl`
(override with `AGENT_SESSIONS_ARGON_SESSIONS_DIR`). The sibling `transcript.jsonl`
truncates text and double-encodes tool arguments, and `chunks/` holds per-step fragments,
so the uploader reads only `transcript_full.jsonl`. Per-session metadata (`cwd` from
`workspace_uris`, `title`, and `parent_conversation_id` for subagents) lives outside the
lines in `~/.gemini/antigravity-cli/conversation_summaries.db` and
`annotations/<session-id>.pbtxt`, which the uploader reads for a transcript with new lines
and ships on `session`.

Each line is `{step_index, source, type, status, created_at, ...}`; `event_uuid` is
`<session_id>#<step_index>`. `argon_event_row` maps the step types as follows (shapes
checked against `agy` 1.3.4 on 2026-10-13):

- `USER_INPUT`: extracts `<USER_REQUEST>` with the harness's start-here preamble stripped
  as a `user` row, and reads the model from `<USER_SETTINGS_CHANGE>` (`Model Selection`).
- `PLANNER_RESPONSE`: an `assistant` row (`tool_use` when `tool_calls` is present,
  `message` when `content` is present, or `thinking` when only `thinking` is present, with
  reasoning kept in `raw_json` only) carrying `input_tokens`, `output_tokens` and
  `cache_read_tokens`.
- `GENERIC`: a `tool` / `tool_result` row carrying the tool execution output.
- `CHECKPOINT`: a `meta` / `compaction` row carrying the compaction summary.
- `SYSTEM_MESSAGE`: a `system` / `system_message` row for async task/subagent wakeups.

The `argon` pipeline has a 45-day data interval, borrowed from pi. Its detector is the
`agent-sessions-upload` run heartbeat.

#### Intelligence V2 run exports (a second, opt-in Argon root)

An Intelligence V2 run's agents run agy inside the run's container, whose home goes with
it. The host runner (Intelligence `cd125423`, `internal/runner/antigravity_transcripts.go`)
copies each session's full transcript, at every checkpoint and before removal, to a root of
the host's own, never the host's `~/.gemini`:

```
<HOST_RUNNER_TRANSCRIPTS_DIR>/.intelligence/antigravity-sessions/
  intelligence-run-<run UUID>-<session UUID>/.system_generated/logs/transcript_full.jsonl
```

Both UUIDs are lower case (the name is 90 characters), the directories are `0700`, and the
file is `0600` with one link, renamed into place as a fresh copy at each checkpoint. Nothing
else is copied: no `conversation_summaries.db`, no `annotations/`, no truncated transcript
or chunks. `HOST_RUNNER_TRANSCRIPTS_DIR` defaults to the runner user's home.

**Read contract.** `AGENT_SESSIONS_ARGON_RUN_EXPORTS_DIR` names that root. It is unset by
default, so no host reads it until it is set, and blanking `AGENT_SESSIONS_ARGON_SESSIONS_DIR`
(the Argon opt-out) turns it off too. The uploader (`argonruns.go`) takes only directories
named exactly `intelligence-run-<lower UUID>-<lower UUID>` and reads only
`.system_generated/logs/transcript_full.jsonl` in each. Every other name, file and
subdirectory is ignored.

**Opening the files.** At discovery and again at every read, the uploader walks the path
from `/` one component at a time with `O_NOFOLLOW`. A symlink anywhere refuses the session
or the whole root: the root, a parent of it, a session directory, `.system_generated`,
`logs` or the file. A parent or root swapped between passes is therefore caught at the next
open. The configured path must be the root's real path, and a relative path is refused. The
root and every directory under it must belong to the uploading user with no group or other
permissions. The file must also be a regular file (a FIFO opens non-blocking and is refused)
with exactly one link. A root that exists but fails these checks is logged once per window
(`Skipping the Argon run export root: ...`). A root that does not exist yet is silent.
A root, a listing or an export that is there and was refused, by the system or by these checks,
is also a `read_error` on the host's `argon` observation, so `marts_ops.source_upstream_health`
reads `failing` until a look reads them all. The other exports are still sent. The text says what
was refused and why, and how many, never a path or a session. An export with no transcript yet
is not a refusal.

**Identity.** An export's `session_id` is the whole directory name,
`intelligence-run-<run>-<session>`, so its `event_uuid` is `<that>#<step_index>`, its
progress is kept under its own path, and its timeline ids are `argon|<that>`. Two runs and a
native session can share one agy UUID without overwriting each other. Each line ships
`session = {origin: "intelligence_run", intelligence_run_id, native_session_id}`. The native
uploader skips a `brain/` directory with an export's name, so a native session can never
take an export's id. Ingest (`argon_record_row`) drops a record that claims that origin
under any other name, or whose run or session id disagrees with its name. To read the
two ids back:

```sql
SELECT substr(session_id, 18, 36) AS run_id, right(session_id, 36) AS agy_session_id,
       count(*) AS events, max(occurred_at) AS last_at
FROM base_argon.events
WHERE session_id LIKE 'intelligence-run-%' AND entrypoint = 'intelligence_run'
GROUP BY session_id ORDER BY last_at DESC LIMIT 20;
```

**Guest evidence, not Zach's words.** The directory name says which run and session the
file is. The file is the guest agent's own account and proves neither who wrote its prompts
nor which agent ran (a run's metering is the gateway's authenticated record). So every row
of an export is `entrypoint = 'intelligence_run'` and `is_sidechain = 1`, and takes no title,
`cwd` or parent from `session`. The uploader never looks an export's UUID up in agy's
summaries database or annotations, and ingest ignores those fields and any
`argon_session_title` record for it. The `agent_session` adapter files the session
`background`. `agent_session_turn` files every turn `background`, including a turn that
quotes one of Zach's emails, which the delivered-email rule would otherwise make `self`.
That rule and the daily audit of it share `email_delivery.py`: each Gmail message Zach sends
his agents is `self` on the first turn that delivered it (`metadata.zach_email`,
`metadata.zach_email_ids`; a turn can deliver two), and every later delivery of it is
`background`. An address is his when its email started his own workflow, never by its display
name, and a reply inside such a run vouches for nobody.
The transcript's own model label (`Model Selection` in a `USER_INPUT`) and its token
counters (`input_tokens`, `output_tokens`, `cache_read_tokens`) are mapped exactly as for a
native line. Reasoning counters stay in `raw_json` only and are never added to
`output_tokens`. Redaction, the credential and card scrubs, deletion and exclusion work as
they do for native rows, because these are ordinary `base_argon.events` rows.

**Append, checkpoint, restart, replay.** An append ships only the new lines. A checkpoint's
fresh copy of the same append-only stream still ends a line at the shipped offset, so only
its new lines ship. A copy that does not end a line there, or that is shorter, is a
different stream: it is replayed from its start with a warning (`replaying it from the
start`), and ingest keeps one row per `(source, session_id, event_uuid)`. A restart resumes
from `file_state`. `app/internal/uploaders/agentsessions/argonruns_test.go`,
`tests/test_agent_sessions_drive_ingest.py` (the `argon_run_export` tests) and
`test_an_intelligence_run_export_is_guest_evidence_never_zachs_own_words` hold all of this
on synthetic data.

**Activation on the Linux dev VM (a separate host step, not done by the change that added this).**
Two things must already be true. First, `main` with `argon_record_row` is deployed to the
Dagster ingest, because an older ingest would file an export's turns as native ones. Second,
the VM's `pdw` is a release that carries `argonruns.go` (`pdw update`). Then add a drop-in
and restart the window:

```bash
mkdir -p ~/.config/systemd/user/personal-data-warehouse-agent-sessions-upload.service.d
printf '[Service]\nEnvironment=AGENT_SESSIONS_ARGON_RUN_EXPORTS_DIR=%%h/.intelligence/antigravity-sessions\n' \
  > ~/.config/systemd/user/personal-data-warehouse-agent-sessions-upload.service.d/20-argon-run-exports.conf
systemctl --user daemon-reload
systemctl --user restart personal-data-warehouse-agent-sessions-upload.service
```

Point it at `$HOST_RUNNER_TRANSCRIPTS_DIR/.intelligence/antigravity-sessions` instead if the
runner sets that variable. The root must belong to the user the uploader runs as. The
native root stays on, and nothing else on the host changes.

**Verifying it on the dev VM**, without reading transcript text:

```bash
grep -c 'Argon run export' ~/.local/state/personal-data-warehouse/agent-sessions-upload.run.log  # 0: root usable
pdw sql "SELECT count(DISTINCT session_id) AS sessions, count(*) AS events, max(ingested_at) AS last_ingested
         FROM base_argon.events WHERE device = '<the VM device>' AND session_id LIKE 'intelligence-run-%'"
pdw sql "SELECT priority, count(*) FROM timeline.events
         WHERE event_id LIKE 'argon|intelligence-run-%' GROUP BY 1"   # background only
```

To turn it off, remove the drop-in, then run `daemon-reload` and restart. Rows already
ingested stay until they are deleted like any other `base_argon.events` rows.

## Muse (Meta's hosted personal agent)

Muse is Meta's hosted personal agent; each user gets an agent on its own VM. Everything
it keeps on that VM's disk lands in PDW: **its chat transcripts** as the seventh
agent-session source (`base_muse.events`, source `muse`, read through
`marts_ai_conversations.events` like every other provider) and **its persistent
workspace** as `base_muse.files` — `MEMORY.md` and `memory/` (what it believes about Zach
and the people around him), goal pages, feed research, podcasts, deliverables and what
Zach attached in a chat — one row per path at its latest content (`content_text` inline
for text, `storage_file_id` for a binary's bytes through `get_object`, `is_deleted = 1`
for a path that is gone). Timeline adapter `muse_file`, search scope `muse_file`.

**The VM shapes the transport.** It accepts no inbound connection, loses every process
(and everything outside `/home/hatch`, including apt packages and `/usr/local`) on
restart, and reaches the internet only through Meta's egress proxy. So the uploader runs
**on** the VM — `pdw ingest muse` (native Go, `app/internal/uploaders/muse`), with its
state in `/home/hatch/.local/state/pdw` because that is what survives — and it is
scheduled by a **Muse hook**, not cron: a hook is a Bash script the runtime itself polls,
and one that ends with `silent` never wakes the model. A Muse cron job would have been a
model turn every five minutes, each writing a new transcript for the next run to ingest.
The script is `ops/muse/pdw-ingest-hook.sh`; `ops/muse/README.md` has the install steps.
It posts `pdw heartbeat --pipeline muse`, which is the `muse` row's run signal.

**Muse writes its own loops on the user channel, so `role` is rebuilt, not copied.**
Of 485 transcripts in its first two days, 313 were self-improvement runs, 54 hourly
feed runs and ~70 subagents — every one opened by a `role: user` message Zach never
typed. Each transcript line carries the Muse `source` that wrote it; only
`source = 'runtime'` in a non-subagent session is Zach typing, and everything else is
`role = 'system'` with the loop in `subtype`. Which session is a subagent is only said
by its opening message (`[Subagent Context] … Requester agent id: <id>`), so the
uploader reads that once per transcript (plus the model from `sessions.json`) and ships
it on every line; the warehouse sets `is_sidechain = 1` and `parent_uuid` from it. With
that, the existing agent-session rules classify Muse with no Muse-specific priority SQL:
chats are `self`, loops and subagents `background`. The one Muse-specific piece is the
session row's **title**: a loop has no typed prompt and Muse writes no session title, so on
2026-09-29 730 of 745 Muse session rows on the timeline were blank. The `agent_session`
adapter now names a Muse session with neither for its loop (`MUSE_LOOP_SESSION_TITLES`,
keyed by `entrypoint`: `Muse self-improvement run`, `Muse hourly feed run`,
`Muse subagent`, ...); it never feeds the priority rules. Muse transcripts carry no token
usage at all, so `input_tokens`/`output_tokens` are 0 by fact, not by a mapping gap. Reasoning items stay in `raw_json`
only, as for every provider; Meta's own `muse.db` tool withholds them, but they are in
the transcript files on Zach's VM.

**Muse sessions have no title anywhere PDW can read, so `marts_ai_conversations.sessions.title`
stays empty for `muse`.** Checked 2026-12-15: no `base_muse.events` row
has a title-like key (`title`, `thread_name`, `session_name`, `display_name`, `topic`);
the only `name` keys are tool calls'. The `session_header` line carries only `type`,
`session_id`, `agent_id`, `version` and `created_at`. The uploader reads `sessions.json`
for the model alone, and PDW keeps no copy of it, so a name field there is unverified. If
Muse ever writes one, ship it in `museSessionMeta` as `title`, as Argon does. Until then,
the timeline's loop name or first prompt is the only label a Muse session has.

**The session manifest makes hosted Muse checkable.** Nothing outside the VM can list its
transcripts, so each `pdw ingest muse` run also publishes a metadata-only manifest as
generated `base_muse.files` rows, `.pdw/session-manifest/<first hex digit of the session
id>.json`: `{"format": "pdw.muse.session_manifest.v1", "shard", "sessions": [{session_id,
agent_id, event_count, last_timestamp, size_bytes, modified_at}]}`. No transcript text, and
no new files on the VM: the shards are built in memory (`.pdw/` is a dot directory the walk
never enters), and the only VM-side change is new rows in the uploader's existing state file
(`~/.local/state/pdw/muse-workspace-state.sqlite`, table `manifest_files`), which caches
each transcript's count by size and mtime so an unchanged transcript is not read again
(`manifestCacheRuleVersion` in `state.go` names the counting rule; bump it with the rule and
the next run drops that table alone and recounts). A run that cannot build the manifest logs
a warning and syncs the workspace without it, leaving the shards already uploaded in place.
**A run that finds no transcripts after an earlier run shipped some fails** (`missing.go`):
Muse prunes old transcripts from its disk, so a falling count is normal, but an active Muse has
always had some. None at all means it moved them, stopped writing them, now deletes them before
they can be uploaded, or made them unreadable. The workspace still syncs and the shards stay, and the
run exits 1, so the `muse` row reads `failing` (`attention` while chat copies arrive, below) with the reason in
`ops.uploader_heartbeats.error`. Because nothing can log in to the VM, that error also names
what is on the disk now (a missing, empty or symlinked `~/agents`, the commonest file layouts
under it, and any `.jsonl` elsewhere in the home, ids replaced by `<id>`). It repeats every
run until transcripts are found again. The count in it is every transcript ever shipped, not how
many just vanished. If it names a new layout, teach `discoverMuse` and `MuseManifest` that. A
shard whose JSON would pass the 1 MiB inline cap is split by the next character of the
session id (`0a.json`, `0b.json`, ...), so the files under `.pdw/session-manifest/` together
are the manifest whatever their names. The `muse_file` timeline adapter skips `.pdw/` paths:
they are bookkeeping, not the agent's workspace.
`event_count` is the number of `base_muse.events` rows the warehouse keeps for the session:
lines are read with the uploader's own rule (`parseLine`: complete, non-blank, a JSON
object) and keyed as `muse_event_row` keys them, so a repeated `seq` or compaction is one
row. `tests/test_agent_sessions_drive_ingest.py` and `muse_manifest_test.go` share a
fixture to hold the two sides together. A shard is re-sent only when its content changed,
at most once an hour (`DefaultManifestInterval`); `modified_at` on its row is that upload's
time. Reconcile a session whose file's `modified_at` is at least 15 minutes older than its
shard's: it must be in `marts_ai_conversations.sessions` (`source = 'muse'`) with the same
`event_count`, unless the session has grown since (`ended_at` after the shard's
`modified_at`). The VM's background self-update is off (the hook sets
`PDW_NO_AUTO_UPDATE=1`; it hangs behind the egress proxy), so the hook updates `pdw`
itself, at most once a day (`~/.local/state/pdw/pdw-update.stamp`; curl limits keep it
within 90 s; `PDW_HOOK_UPDATE_INTERVAL_SECONDS=0` forces it; result in the run log), before
that run's ingest. Until 2026-12-02 nothing did: the manifest and the source observation
shipped 2026-11-11 and three weeks later the VM had published neither, so the `muse`
detector read `unknown`. The hook does not run `pdw update`, because that command is only
as good as the binary already there: the VM was on v0.0.739, whose `pdw update` asks
`api.github.com` unauthenticated, and Muse's shared egress IP got `http 403: API rate limit
exceeded` (2026-12-02). Every `pdw` since 2026-10-09 updates through the app's release
proxy (`internal/clirelease`), and the hook uses that same proxy directly: it reads
`/cli/release/latest` from the app `pdw` is logged in to, downloads the tarball and
`SHA256SUMS`, checks the SHA-256 and that the new binary reports the tag's version, and
renames it over `~/.local/bin/pdw` from a staging directory beside it. The hook itself is a
copy on the VM (`~/hooks/scripts/pdw-ingest.sh`) that this update does not touch; a hook
change still needs Muse to copy it again (`ops/muse/README.md`).

**Since 2026-12-22 the VM has had no transcripts, and the main chat's daily copy stands in.**
Muse still runs and `~/agents` still exists, empty; why is not known. About once a day (every
day from 2026-12-16 to 12-24) a background job writes
`workspace/proactivity/hidden_files/<run>/conversation.md`: a summary of the older part of the
chat, then its recent messages, each with a UTC time and a message id. `self_improvement` jobs
write the same file at times. Muse deletes each copy within about a day, which blanks its
`base_muse.files` row, so the ingest reads every copy as it arrives
(`muse_copied_event_rows`, parsed by `muse_conversation.py`) into `base_muse.events`:

- `session_id` is the chat's id, not the old transcript's session id; `entrypoint` is
  `conversation_copy` and the title ends in `(partial copy)`. `raw_json` has the message id, the
  copy's path and time.
- `event_uuid` is built from the message id and `seq` from its time and id, so later copies
  rewrite the same rows. `[source:N]` renumbers between copies and is not used.
- A message a transcript already holds is left out: a chat transcript that wrote anything
  within 30 s after it (measured over 111 messages, 8.4 s at most), or the same words from a
  background session that posted into the chat. If transcripts return, rows already copied stay,
  under their own session.
- Text Muse cut is `subtype = 'message_truncated'`; it never replaces a whole text already
  stored, and a whole text replaces it. The summary is not stored as a message.

**What this leaves out:** tool calls and results, reasoning, and every feed, self-improvement,
scheduled-task and subagent session. A side chat lands only if a job copies it. The full record
of a chat is behind Muse's own `chat.read_messages` tool, which nothing outside Muse can call.

Health says so: without transcripts each uploader run still fails, and `muse` in
`marts_ops.pipeline_health` reads `attention` ("partial: ...") while copies arrive and `failing`
once none has for two days, or when PDW cannot read every message of the newest one
(`_apply_muse_partial_source`; the ingest logs a warning too). `sla_detector_status` stays `failing`,
because no transcript is observed. Meanwhile the uploader publishes
`.pdw/home-inventory.json` in `base_muse.files` (`inventory.go`): every file layout under the
Muse home with counts, sizes and newest times, ids replaced, no content, credential stores and
names left out. Read it to see whether sessions moved to another directory, extension or
database; if they did, teach `discoverMuse` that.

`python -m personal_data_warehouse.muse_conversation_backfill` stores what the copies still in
`base_muse.files` hold (and saved ones, with `--files`). It prints counts and writes only with
`--apply`.

What PDW does **not** get: Muse's Postgres (feed, goals, ideas, device and health tables)
is reachable only through the agent's own read-only `muse.db` tool, not from a shell, and
its phone data (contacts, calendar, health, media library) was empty for this account on
2026-09-28. Its connectors read other systems PDW already syncs.

## How a session and its turns get a tier

The `agent_session` row is `self` when Zach opened it and `background` when a program did:
an orchestrator or schedule envelope, a provider subagent flag, a harness preamble, a
dispatch from an app, or an opening prompt that recurs on a clock (daily or weekly rules,
or the same long opener in four sessions). A user turn is `self` only inside a `self`
session and only when it is not harness-injected or delivered by another agent. The rules
are in `_agent_session_adapter` / `_AGENT_TURN_PRIORITY` in the timeline module, tested in
`tests/test_timeline_priority_automation.py`.

Two properties keep them from going stale:

- **Late evidence.** Recurrence and agent-to-agent delivery are proven by rows that land
  *after* the session (the next runs of a new hourly job, a delivery tool call uploaded
  from another host). Both adapters re-walk their own `self` rows of the last 15 days on
  every pass (`AGENT_PRIORITY_REFRESH_HOURS`), so a new job's first runs converge to
  `background`. Measured on prod 2026-11-26, the two refresh queries took about 1 s and
  2 s per pass.
- **Re-walk order.** A turn copies its session row's tier, so `agent_session_turn`
  declares `backfill_after="agent_session"`: when the session adapter re-walks history,
  the turn adapter's history walk restarts and waits for it, even if only the session
  rules changed.

Only the opening prompt's `cwd` is the launch directory. Claude Code records the current
`cwd` on every line, so a `cwd` rule (a probe launched from `.factory-scratch`) is a
session rule, never a turn rule.

A Claude Code session another session started is classified by its launcher, not its
prompt: Claude Code writes a `derived-from` meta row at the head of the transcript, and
`"via": "subprocess"` means an agent ran `claude -p` (a probe, an eval, a sandbox build
task), so the session is `background` even when it opens with "hi" or an ordinary request.
`resume` and `compact` carry the same row for a session Zach continued, and stay `self`.

A one-shot schedule never recurs, so only its prompt can show it is one. Nothing in the
transcript marks a Paseo schedule launch (a schedule run and a session Zach types into
both arrive as `sdk-cli` with the same metadata rows). The rules therefore read the run
prompts the `recurring-agent-tasks` skill writes: the standard "Recurring desk task …
You are one run of Paseo schedule …" line (even when hard-wrapped), or a titled header
("One dated follow-up:", "Recurring desk watch:") together with the desk work item's
`state.json`. A schedule prompt in none of these shapes stays `self`, so new schedule
prompts should keep the standard line.

## Payment data and credentials in conversations

The conversation batch HTTP endpoint redacts payment card data before object
storage. The shared database writer applies the same policy for every AI event
source, including direct backend polls: issuer-qualified, Luhn-valid 13–19 digit
numbers in payment context (including spaced, dashed and JSON-escaped forms)
become `[card ****1234]`; labelled security
codes in the same event become `[redacted]`. This is an intentional exception to
raw fidelity, including `raw_json`. Original host transcripts are separate copies.

Discovery evaluates every complete digit-run start, including overlaps. A
candidate is one contiguous 13–19 digit run or an explicit grouped layout:
`4-4-4-4`, `4-4-4-4-(1..3)`, `4-6-5`, `4-6-4`, `4-4-4-(1..3)`, `4-4-5`,
or `5-5-(5..6)`. Groups may use any mixture of 1–3 spaces/dashes. Runs are
never split; independent identifiers such as `16+2` or `12+4+2` are not joined
by length/checksum alone. A layout-conformant Luhn-valid card wins over any
overlapping interpretation of neighbouring digits as phones, dates or times.
Overlapping valid card readings are masked together. After a confirmed card,
labelled security codes are masked; bare 3–4 digit codes must be standalone
tokens so following date/time/phone prefixes are preserved. Possible codes never
become a retained card suffix.
The shared fixture and fixed-seed corpus in `tests/fixtures/card_redaction_cases.json`
exercise identical generated corpora in Python and Go. The exact-preservation
insertion corpus uses an independent checksum oracle to construct unambiguous
ground truth across formatting and preceding/following numeric contexts;
ambiguous readings have explicit conservative fixtures. Separate checks cover
unfiltered numeric prose, including valid checksums in non-layout groups,
writer storage and existing-row repair.

JSON redaction validates the input and edits sensitive token spans directly.
Untouched numeric lexemes (including large exponents), key order, duplicate
keys, whitespace and Unicode escapes survive byte-for-byte, including nested
JSON strings. Numeric card/code tokens become quoted masks. Unchanged batches
retain their original compressed bytes, and local JSONL scrubs keep every line's
byte length.
Discovery and scan counts traverse decoded JSON string tokens at every nesting
level, including Unicode-encoded backslashes. Counting and masking share the
same token traversal; a raw-byte negative filter must never suppress it.
Committed constructed examples declare a reproducible `synthetic_provenance`
recipe checked by `tests/test_card_fixture_provenance.py`. Use published sandbox
numbers or generate additional examples at test time; never copy live credentials.

The same storage boundaries mask credentials (`credential_redaction.go`, mirrored
in `credential_redaction.py`). Each secret becomes `[REDACTED:<kind>:<hash6>]`, the
first six hex of its SHA-256, so one leaked value stays matchable across rows
without being stored. A tax ID's marker is the one without a hash,
`[REDACTED:us_tax_id]`: nine digits can be guessed back from even a short hash. Kinds, in priority order (an overlapping lower-priority match
is dropped, and a credential owns its digits, so no card mask lands inside one):

| kind | what is masked |
| --- | --- |
| `private_key` | the body of a PEM `-----BEGIN … PRIVATE KEY-----` block (headers kept), or of a truncated one; needs 64+ base64 characters |
| `intelligence_run_token`, `intelligence_gateway_token`, `intelligence_agent_token`, `intelligence_agent_claim`, `intelligence_sql_token` | a whole Intelligence V2 credential, labelled or not: a run (or session) root `irt_`, a gateway bearer `igt_`, an agent approval token `iapt_`, its claim secret `iaptc_` or a read-only SQL token `isql_`, each followed by exactly 43 unpadded URL-safe base64 characters (32 random bytes, so the last is one of `AEIMQUYcgkosw048`), not a run of one repeated character, and standing alone: not preceded by `[A-Za-z0-9_-]` (a JSON escape letter such as `\n` may precede it in cut-off escaped text) and not followed by one, so a prefix inside a longer encoded value, `shirt_size`, a 42- or 44-character run and the bare prefixes stay |
| `pdw_approval_token`, `pdw_approval_claim` | the 64 lowercase hex secret of a PDW mutation approval token `pdwat_<id>_<secret>` or claim secret `pdwac_<id>_<secret>` (the 16-character lowercase base32 public id is kept, as `token_prefix` shows it); the same standalone boundaries, so a bare `pdwat_<id>` label, a 63- or 65-hex secret, an id outside base32 or a glued copy stays |
| `url_password` | the password of a `postgres(ql)`, `mysql`, `mariadb`, `redis(s)`, `amqp(s)`, `mongodb(+srv)` or `http(s)` URL's `user:password@`; not a placeholder, not equal to the user, 6+ characters, and not for an RFC 2606 example host (`example.com`, `*.example`) |
| `pdw_token` | the secret after `pdw_<public-id>_` (the public id is kept) |
| `slack_token` | a whole `xox[abcdepr]-…` token (also `xoxe.xoxp-…`) of 40+ characters with letters and digits (shorter ones are test or documentation fakes) |
| `github_token` | `gh[pousr]_` plus 36+ characters, or `github_pat_` plus 22+, not glued to a preceding word character or `-` |
| `hack_club_cdn_key` | a whole Hack Club CDN API key, `sk_cdn_` plus 16+ lowercase hex characters (so a copy cut short by a title or log truncation is masked too), wherever it appears (alone, in a JSON field, a URL query or a `Bearer` header) |
| `openai_key`, `anthropic_key` | `sk-` (`sk-ant-`) plus 20+ characters, not preceded by a word character, `-`, `/` or `.` nor followed by `@` (so `task-`, `desk-`, `sk-learn`, URL slugs and OpenSSH `sk-ssh-…@openssh.com` names stay) |
| `aws_secret_key` | a standalone 40-character mixed-case alphanumeric run (delimited by whitespace, quotes, `=:,;`, `\|` or brackets, so not a slice of a URL path or encoding) in a value that also holds an `AKIA`/`ASIA` access key id (the id is kept) |
| `bearer_token` | the token after `Bearer ` |
| `password`, `secret` | the value after a label ending in `password`, `passwd`, `passphrase`, `secret`, `secret key`, `secret access key`, `client secret`, `private key`, `api key` or `token` and `:` or `=` (or a JSON field with such a key); paging, counter, tracking and public-client labels (`next_page_token`/`nextPageToken`, `max_tokens`, `email_token`, `clientToken`) and file paths (`/etc/passwd:`) are excluded |
| `labelled` | a standalone 24+ character `[A-Za-z0-9_-]` token (either mixed-case + digit, or 32+ character pure hex excluding 40-char SHA-1 and 64-char SHA-256; not a UUID, placeholder, URL, or file path) on the same line within 6 words after a standalone credential label (`api key`, `token`, `secret`, `password`, `access key`, `private key`, …) in prose; same not-secret label exclusions apply |
| `onepassword_share_link` | the secret after the `#` of a `share.1password.com` link, in every form it is written: with `https://`, `http://` or no scheme, URL-encoded once or twice, JSON- or Markdown-escaped. The address up to and including the `#` is kept. A secret is 8+ characters of at least two classes (letters, digits, symbols) and not a placeholder, so `#...`, `#<secret>` and a link without a `#` stay |
| `us_tax_id` | a US Social Security number or ITIN; see [below](#us-personal-tax-ids) |

Every token and labelled value must hold a letter and a digit, be 8+ characters, and
not look like a placeholder (`$VAR`, `<token>`, `{…}`, `***`, `...`, `your…`,
`example`, an `ALL_CAPS_ENV_NAME`, a function call). The Intelligence V2 and PDW
approval kinds are the exception: their complete formats are distinctive, so they need
no label and skip the letter, digit and placeholder-word checks (a random body can
lack a digit or spell `your`); only a body of one repeated character is a placeholder.
A second pass leaves exactly one public stub alone: a `Bearer` or labelled value that is
precisely a kept `pdwat_<id>_` (or `pdwac_<id>_`) followed by its own well-formed
`pdw_approval_token` (or `pdw_approval_claim`) marker, so masking twice changes nothing.
Any other value glued to a marker, an unrelated marker or a bare `[REDACTED:` opening is
still masked. Precision wins over recall: a
short or dictionary-word password, or one after a bare `--password ` flag, is not
masked. The shared corpus `tests/fixtures/credential_redaction_cases.json` pins one
fixture per shape plus the look-alikes that must stay (secrets are assembled from parts
at test time, so the public file holds no token-shaped string); Go and Python build the
same wrapped corpus (plain, JSON, nested JSON, Unicode-escaped) and must produce the
same masked text. Its `distinct` section mints Intelligence V2 and approval credentials
in their real formats from a fixed-seed generator at test time, in every context and
look-alike it lists, and pins the masked bytes of both languages to one digest; the
storage, JSONL repair, compressed-upload and both prefilter tests use the same
generated values. **Masking is not revocation: rotate a leaked secret.**

### US personal tax IDs

`us_tax_id` and `onepassword_share_link` apply to **AI conversations only**: the
agent-session writers and upload batches, the synced Intelligence bot rows (masked when
written; no scrub reads `base_intelligence.bot_messages`), and the agent rows of `timeline.events`
and `derived_search.chunks`. Mail, messages, files, attachments, contacts and money
tables keep these numbers, so callers for other sources pass `conversation=False`,
and every scrub and count below selects conversation tables only.

A number is nine digits in one run, digit by digit, or grouped 3-2-4 with up to three
spaces, tabs, dashes, `+` or their JSON or URL escapes between the groups, or up to 200 of
those or of line breaks where a label names it (text taken from a form); and it must be
issuable: area `000` and `666` and group or serial zeros are never a Social Security
number, area `9xx` is one only with an ITIN group. The well-known example numbers stay.
What makes such a number a tax ID:

- **Dashed 3-2-4** (plain `-`, exactly 3, 2 and 4 digits) needs **no label**, as long as
  it stands alone: not inside a URL, a path, a longer dashed or dotted identifier, an
  ISBN or DOI. It stays when something else is named **directly in front** (or by its JSON
  key): account, case, confirmation, fax, invoice, ISBN, license, order, phone, policy,
  reference, routing, serial, ticket or tracking, with or without "number"; and check,
  customer, employer, member, ZIP and the like only **with** it ("customer no."), because
  those words also stand before a person's own number. A tax label within reach (next
  item) masks it all the same. `tel:` in front does not spare it: chat apps link any
  dashed number that way.
- **Any other grouping** with short gaps needs a label on either side within 400 counted characters:
  `SSN`, `ITIN`, `TIN`, `social security`, `tax ID`, `taxpayer ID`, `W-9`.
- **Groups far apart** (3-2-4 with more than three separators, or a line break, in a gap)
  need a label within 400 as well, but one that names a personal number (listed in the next
  item): columns of a table have this shape too. 200 separators are wider than a printed
  page's line, so a number split across a form's columns or onto the next indented line is
  one number, while a longer gap is not. Digits spread out one by one stay limited to
  three separators: forms print company numbers that way as well.
- **Nine digits in a row** need one within 200 (farther away they are mostly security,
  document and reference numbers), and only one that names a personal number: `SSN`,
  `ITIN`, `TIN`, `social security number`, `taxpayer identification`. `tax ID`, `W-9`
  and a bare `social security` also stand next to company, account and form numbers, so
  they do not count. A number named directly in front as a routing,
  account, employer or similar number stays, as does a ZIP+4 after a state.
- A **JSON field** holding only the number uses the field names around it (within 100
  counted characters; 20 for a JSON number).

Counted characters leave out digits, separators, quotes, backslashes, URL-encoded spaces and existing markers, so masking
one number never moves another in or out of reach, and masking twice changes nothing.

Known limits: nine plain digits with no label, and groups far apart with no label, are **not** masked (nothing tells them from
an order number), nor is a number split by letters, misread by OCR, inside an image, or
encoded (base64, compressed). Employer numbers (EIN, grouped 2-7) are out of scope. An
unlabelled dashed 3-2-4 number that is some other identifier is masked unless one of the
names above stands directly in front of it. To
remove every copy of one known number whatever its form, use the `tax-id` scope below.

What a masked marker still asks of you, by kind: `intelligence_run_token` — revoke
the root in Intelligence or end its run (a run that ends revokes its roots, and revoking
a root revokes every gateway token derived from it); `intelligence_gateway_token` —
revoke the root it was derived from, or the host-scoped gateway token itself;
`intelligence_agent_token` — revoke the agent approval token in Intelligence; `intelligence_agent_claim` — deny the pending
request, or revoke the token it was claimed for; `intelligence_sql_token` — revoke the
read-only SQL token; `pdw_approval_token` — revoke the approval token by its kept id;
`pdw_approval_claim` — deny the pending request, or revoke the token it claimed;
`onepassword_share_link` — delete the link in 1Password, or change the item it shared.
A tax ID cannot be rotated: find where it came from. A
marker's six hex characters identify a value across rows, not which credential it
was; when the kept id or the surrounding turn does not say, revoke every live
credential of that kind from the time of the turn. Rows written before this
coverage are not rewritten automatically: the counting report and `--scope
credentials` scrub below find them when someone runs them. Other Intelligence keys
(`ibk_`, `imcp_`, `iwfk_`) are not in these kinds; a labelled or `Bearer` copy is still
masked by the generic rules.

`--scope credentials` selects only credential secrets and masks only those,
preserving card numbers, security codes and all other bytes. It uses the storage
boundary's masker and decoded JSON traversal. It accepts no card seeds. The default
`--scope all` also detects credentials; `--scope labelled` remains a card-only
selector. Rebuilds do not erase historical backups or WAL.

Count before and after with the read-only report, which applies the same masker to
every AI conversation source table (`--derived` adds the agent rows of
`timeline_events` and `search_chunks`) and prints matches by table, role, column and
kind, never a value; share links are also counted by the form they were written in. It
exits 1 while any match remains:

```sh
uv run python -m personal_data_warehouse.credential_scrub_report --derived
```

`--since`/`--until` bound it by `occurred_at`; `--examples <new file>` writes masked,
truncated contexts with every digit replaced by `X`, and each secret's row, length and
character classes, for a hand check. `--kind us_tax_id --kind onepassword_share_link` counts
only the two kinds that belong to conversations, several times faster.

For a credential-only landing, use the checked-in host controller below from the
landed checkout on mew-dev. It runs a maintenance container on mew-coolify with
the production Dagster image **by immutable image ID**, the same Docker network,
no writer volumes (so no Docker socket) and a private environment file. It bypasses the image
entrypoint, so no bootstrap, daemon or resident worker starts in that container.
No credentials go in command arguments or stdout. Choose a fresh state directory;
`plan` refuses an existing one. Do not deploy while these phases are in progress.

```sh
SCRUB_STATE=/var/lib/pdw-maintenance/credential-cleanup-001
SCRUB_CONTROLLER=src/personal_data_warehouse/scrub_conversation_window.py
ssh mew-coolify "sudo -n python3 - plan --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
```

`plan` reads only the database, never the archive. It records container IDs,
running states, image identity, every persisted Dagster schedule/sensor status
and active/queued run ID, job and status. State and plans are mode 0600 in a
0700 directory on mew-coolify; the environment file (a copy of the Dagster
secrets) stays there until `verify` passes and then removes it. An absent
instigator row means its declared default, which is left unchanged.
Review the printed source-row and
total-plan counts against the fail-closed limits below before apply.

The controller stops the **whole** `personal-data-warehouse-dagster` container
and `app` container, dynamically resolved by `coolify.resourceName`, rather than
editing schedule statuses. Thus every schedule and sensor keeps its original
running/stopped/default status, including ones already disabled. This covers:

| writer job | schedule or sensor stopped with its container |
| --- | --- |
| `agent_sessions_drive_ingest_job` | `agent_sessions_drive_inbox_sensor` |
| `claude_desktop_client_job` | `claude_desktop_client_keepalive_sensor` |
| `chatgpt_backend_ingest_job` | `chatgpt_backend_ingest_sensor` |
| `timeline_sync_job` | `timeline_sync_every_five_minutes` |
| `search_chunks_job` | `search_chunks_every_five_minutes` |
| `search_chunk_embeddings_job` | `search_chunk_embeddings_every_ten_minutes` |
| `gmail_mailbox_sync_job` (timeline fast lane) | `gmail_mailbox_sync_keepalive_sensor` |
| `slack_workspace_sync_job` (timeline fast lane) | `slack_workspace_sync_every_five_minutes` |
| `apple_messages_drive_ingest_job` | `apple_messages_drive_inbox_sensor` |
| `whatsapp_drive_ingest_job` | `whatsapp_drive_inbox_sensor` |
| `scans_drive_ingest_job` | `scans_drive_inbox_sensor` |
| `apple_voice_memos_drive_ingest_job` | `apple_voice_memos_drive_inbox_sensor` |
| `apple_voice_memos_transcription_job` | `apple_voice_memos_transcription_backlog_sensor` |
| `apple_voice_memos_enrichment_job` | `apple_voice_memos_enrichment_backlog_sensor` |
| `google_recorder_drive_ingest_job` | `google_recorder_drive_inbox_sensor` |
| `android_call_recordings_drive_ingest_job` | `android_call_recordings_drive_inbox_sensor` |
| `android_voicemails_drive_ingest_job` | `android_voicemails_drive_inbox_sensor` |
| `upstream_mutation_worker_job` (screen-capture deletion) | `upstream_mutation_sensor`, and the resident executor |
| `upstream_mutation_observer_job` | `upstream_mutation_observation_sensor` |

All other jobs, schedules and sensors in that container stop too. Its
`agent_sessions_landing_worker`, `voice_memo_landing_worker` and
`upstream_mutation_worker` resident processes stop, as do local run subprocesses
and gRPC/daemon/webserver processes (`docker/start-dagster.sh`). The stopped app
cannot accept `/ingest/agent-sessions/batch` or other ingest/mutation writes;
device uploaders retry with their original local copies. The GPU container on
physical mew is an HTTP model server (`embeddings/docker-compose.yaml`), has no
warehouse credentials and does not write chunks/embeddings; its **Dagster client**
is stopped above, so leave the GPU server running. Independent Docker-launched
Dagster runs cause preflight refusal; drain those before taking the plan.
Do not run manual warehouse writers during maintenance. NOWAIT table locks
remain the final guard against an unaccounted writer.

Apply records a new `before-stop.json` before the first stop. It executes
`docker stop --time 30 <dagster-id> <app-id>`, runs only DB apply
with `--session-batches --planned-only --writers-paused --max-canonical-rows 5000
--max-group-mb 40`. A group's time follows two sizes: canonical rows (production
regenerates about 4 ms per row, so a 5,000-row group takes about 20 s; 10,000-row
groups overran the 60-second transaction) and **prefiltered bytes**, the rows that
pass the scan prefilter and are rechecked in the window (about 0.7 s per MB in
production while the window also ran the left-alone recount; about 0.25 s per MB on
one worker without it, measured on the test warehouse). A few
rows of tool output can hold 100+ MB, so a row cap alone cannot bound a group: each
group also holds at most `--max-group-mb` prefiltered megabytes. `plan` measures each
session's prefiltered bytes while the writers are live and stores them in the plan
(`session_bytes`); apply measures only a session the plan lacks. A session over
10,000 rows **or** over the byte cap runs alone under the large-session deadline
(300 s by default). Everything apply does runs with the writers stopped, so it
keeps the work before the first group small: each completed group records a
database snapshot taken after its commit and before the writers restart, and a
later run rechecks only the source rows of completed sessions written since then
(a secret re-ingested into a completed session still stops the run), instead of
every finished row. The timed window does not compute the left-alone statistic
(discovery reports it), does not confirm a derived copy of a session it is about
to rebuild (the rebuild replaces or masks it either way); each progress save validates the checkpoint in time linear in its size.
If a group overruns its transaction, it rolls back and the writers restart;
rerun `apply` with a smaller `--max-group-mb` or `--max-canonical-rows` (completed
groups are skipped). The whole plan may hold at most 500 matching
source rows and 20,000 source plus derived rows unless `apply --max-source-rows N
--max-plan-rows M` raises them; set both from the reviewed plan counts, never
blind. Each group stays bounded by `--max-canonical-rows` (up to 30,000, so one
large session can run alone) and its 60-second transaction, but writers stay
stopped for the whole run. For a large backfill pass `apply --max-groups N`: the
run stops after N groups, restores the writers and exits nonzero with the number
of planned sessions left; rerun `apply` to resume from the checkpoint. Size N and
the number of outages from the credential report's `sessions` block (affected
sessions, their canonical rows, the largest session and those over 10,000 rows).
A lone session's group gets `apply --large-session-window-seconds S` (at most 300,
the default) as its transaction deadline, and every other group keeps 60 seconds.
The deadline is a ceiling: a group that finishes sooner releases the writers sooner. Writers are stopped
throughout, so the longer deadline only lengthens that outage. The in-window
session recheck and the post-apply verification read only rows that pass the
scan's prefilter, and the credential selector runs full confirmation only where a
rule's anchor appears.
Each DB transaction retains the 60-second rollback deadline and row gates.
Restoration is registered **before** stopping anything: even a partial stop or
failed apply starts the app, then Dagster, in `finally` (`plan` accepts only running writers).
Schedule/sensor settings are never changed. Interrupted run IDs are recorded;
they do not resume from the killed process instruction: Dagster's run monitor
reconciles them and the restored sensors/schedules launch normal follow-up work.

```sh
ssh mew-coolify "sudo -n python3 - apply --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
```

For SIGKILL, host/SSH loss, or a failed restoration, run this recovery command
before retrying anything. It first stops a surviving named maintenance container
so its transaction rolls back, then starts the saved writers:

```sh
ssh mew-coolify "sudo -n python3 - restore --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
```

After restore, `verify` checks that both original containers run with unchanged
image IDs and that every saved schedule/sensor status matches. It then runs
the full read-only DB scan, requiring zero matches and exit zero:

```sh
ssh mew-coolify "sudo -n python3 - verify --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
```

Credential verification exits nonzero if a secret remains. Database repair uses the
same canonical session regeneration, partial-title/snippet replacement and
chunk/embedding invalidation as the card repair: the rebuilt timeline rows get a new
`seq`, and their old chunks and embeddings are deleted so the builders regenerate
them from masked text. A **stale derived copy** (a timeline turn row or search chunk
of an affected session that the canonical rebuild no longer produces, because an older
turn builder wrote it or a re-upload removed its source event; timeline sync never
deletes such rows) is masked **in place**: the same selector masks its stored columns,
the row is kept, a masked timeline row takes a new `seq` (so the chunk builder
re-chunks it from the masked text), and a masked chunk gets its new `text_sha256`,
`char_count` and `built_at` while the old hash's embedding is deleted. A stale copy
with nothing selected is left byte-identical. Only a key the rebuild wrote for
**another** session still refuses the group (`canonical event missing for derived
copy`), and a session with no canonical source at all still refuses (`canonical
source missing`).

**A cut copy is masked after the cut.** A timeline title (300 characters) or snippet
(500) is a prefix of a turn, and a search chunk is a window of it. The source is
masked whole at ingest, but a cut can turn a value that is not a secret in full
(say, a labelled value that ends in a placeholder word) into a secret-shaped
fragment. The two agent-session adapters set `mask_credentials`, so the one
`TimelineSyncEngine` write path (ingest-time sync and the scrub's rebuild alike)
masks title, snippet, metadata and search text with
the derived-redaction module's `mask_cut` after the SQL cut them; a title or snippet cut through
an existing `[REDACTED:kind:abcdef]` marker drops the partial marker. The chunk
builder masks each agent-transcript chunk with `mask_window`, which knows the whole
document and moves a window edge that falls inside a marker to that marker's edge. The scrub checks the
masked rows before writing them and the credential report reads the stored rows,
so the two agree; a masked title can exceed 300 characters by one marker. The flag
is not part of `adapter_signature`, so it causes no re-walk: stored copies change
only when the scrub rebuilds their session or the sync rewrites the row. Masking is
credentials-only, like the scope. The Go app cuts transcript text only for display
(`left(text, 700)` in the timeline detail view) and stores nothing derived.

The credential SQL prefilter (`credential_redaction.SQL_PREFILTER`)
is a case-insensitive superset of every rule's anchor after removing backslashes,
including the `\u00XX` units an anchor character can be escaped as. Python confirms
every prefiltered row. Full discovery keeps the existing
disjoint heap-block scans under one snapshot and bounded primary-key fetches;
resumable discovery keeps the existing source/month partitions. Explicit
`--planned-only` credential repair replaces the in-window corpus-wide `age(xmin)`
scan with indexed source/session confirmation and 500-key primary-key batches.
New selected source keys **within a planned session** abort for rediscovery.
Timeline reads use `(adapter,event_id)` and canonical chunks use their indexed
`anchor`; late-built chunks for rebuilt events are removed too. Chunk/embedding
deletes and saved-key confirmation are batched. Complete-session groups accept
up to 30,000 canonical rows (`--max-canonical-rows`, default 5,000), so a session
larger than the legacy 5,000-row cap can be repaired without splitting its
canonical regeneration. Oversized groups
still fail the CLI as incomplete. This explicit mode repairs the plan, **not
unrelated sessions**: it makes no global in-window absence claim. The mandatory
full post-restore DB scan and the credential report above establish DB completion;
remaining credentials require a new reviewed plan. Normal apply retains its full delta gate.
Before archive or host work, read
`pdw columns marts_ai_conversations.events`, then run:

```sh
uv run python -m personal_data_warehouse.credential_scrub_report --derived
```

It must report `"matches": 0`. A failed or interrupted run is not zero; rerun it.
The full maintenance verification above also checks historical copies.

Next scrub the archive **live**, in a separate state directory. No container
stops occur in `archive-plan`, `archive-apply` or `archive-verify`. Existing batch
metadata has export timestamps but no device, provider or session index: do not
pretend those fields can filter historical objects. Select a conservative UTC
export interval from before the earliest affected event through the latest
possible unsanitized upload. Include delayed uploads, re-exports and both inbox
and library copies; event dates alone do not bound delayed uploads. An unknown
batch filename fails closed. If coverage cannot be established from the reviewed
incident and deployment history, widen the interval before approving the plan.
Pick the lower bound from the reviewed incident evidence, never later than the
earliest affected event.

Set `ARCHIVE_FROM` and `ARCHIVE_BEFORE` to reviewed UTC seconds
(`YYYY-MM-DDTHH:MM:SSZ`, inclusive/exclusive). Measure object count and compressed
bytes from the synced Drive file index before downloading; set explicit limits
above those measurements. The actual scan reports objects/bytes too, and prints
counts-only progress to stderr every 1,000 objects. Plan and
verify list metadata and download only interval members, using 16 download
threads with separate clients and at most 16 payloads buffered. The saved plan
retains the interval and limits; verify relists that interval so replacement IDs
are checked as well. Neither phase scans the whole archive. Byte-limit failure
may read up to one buffered group beyond the cap, then fails without a plan.
Archive apply replaces only saved candidate IDs, verifies each sanitized upload,
then deletes its original. It is safe alongside ingestion because replacements
contain only sanitized bytes. A deployment change requires a fresh archive plan.

```sh
ARCHIVE_STATE=/var/lib/pdw-maintenance/credential-archive-001
ssh mew-coolify "sudo -n python3 - archive-plan --state-dir $ARCHIVE_STATE --exported-from ${ARCHIVE_FROM:?} --exported-before ${ARCHIVE_BEFORE:?} --max-objects ${ARCHIVE_MAX_OBJECTS:?} --max-bytes ${ARCHIVE_MAX_BYTES:?}" < "$SCRUB_CONTROLLER"
# Review the counts and coverage before replacement.
ssh mew-coolify "sudo -n python3 - archive-apply --state-dir $ARCHIVE_STATE" < "$SCRUB_CONTROLLER"
ssh mew-coolify "sudo -n python3 - archive-verify --state-dir $ARCHIVE_STATE" < "$SCRUB_CONTROLLER"
```

Then repair original JSONL copies **on each host that recorded one**. Use the DB plan's
source/session identities and device evidence to find each transcript, checking uploader
root overrides first. Default roots are `~/.claude/projects`, `~/.codex/sessions` plus
`~/.codex/archived_sessions`, and `~/.gemini/antigravity-cli/brain` for Claude Code, Codex
and Argon; see the uploader roots above. `--root` and `--session` repeat.

A `.jsonl` file is masked **in place at the same byte length**, the secret overwritten
with `*`: its session may still be open, and the uploader resumes by byte offset, so a
longer marker would cut every later line in the wrong place. A `.jsonl.zst` rollout is
replaced atomically with the same number of lines, mode and modification time. Neither is
uploaded again by a normal sync; after a lost uploader state both are, masked. A session
file on a host that was offline is **not** cleaned by any database or archive step: if
that host's uploader state is lost it sends its old text again, and only the storage
rules above stand between that text and the warehouse. Inspect filenames only, never print
matching transcript lines. From the landed checkout on that host, repeat for every affected
session/root:

```sh
uv run python -m personal_data_warehouse.scrub_conversation_jsonl --scope credentials --root "$TRANSCRIPT_ROOT" --session "$SESSION_ID" --apply
uv run python -m personal_data_warehouse.scrub_conversation_jsonl --scope credentials --root "$TRANSCRIPT_ROOT" --session "$SESSION_ID"
```

A host that keeps no checkout (do not clone one there) runs the same module from a wheel:
`uv build --wheel --out-dir <new dir>` in the landed checkout, copy the wheel over, and
replace `uv run python` with `uv run --no-project --isolated --with <wheel> python`.

Require zero matches and an actual matching file for each session. Credential JSONL
commands exit nonzero if a secret remains; apply rereads before returning success.
Finally remove controller state, including abandoned archive-first plans. Use the
cleanup command, never a shell recursive delete. It accepts only a direct child
of `/var/lib/pdw-maintenance` (no `..` in the path), refuses symlinks/unknown files, active maintenance
and saved stopped writers, and removes only its known files and their crash-left
`<name>.<random>` temporaries. It also accepts an
incomplete plan with no DB plan or stop record. Successful DB/archive verify
already deletes its environment copy; cleanup removes the remaining records.

```sh
ssh mew-coolify "sudo -n python3 - cleanup --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
ssh mew-coolify "sudo -n python3 - cleanup --state-dir $ARCHIVE_STATE" < "$SCRUB_CONTROLLER"
```

Clean any earlier or abandoned state directory under `/var/lib/pdw-maintenance`
the same way, passing it as `--state-dir`.

### Every copy of one known tax ID (`--scope tax-id`)

The rule above cannot see nine plain digits without a label, so a number known to have
leaked has its own scope. It masks the nine digits **in any form** (plain, one by one, any
grouping, any run of separators or their escapes between two digits), in exactly the rows named,
and nothing else; it does not use or need the general rule.

The value is read inside the program from `--seed-row 'logical_table:{primary key}'` and
is never an argument, printed, or saved, **not even as a hash**: a plan holds the row IDs
and a digest of the seed's text with its digits removed. Several seed rows may be named;
the value is the single plausible tax ID all of them share, and anything but exactly one
is refused. Name an **untouched private original**, `file_attachment_enrichments` or
`apple_messages`, which no scrub ever writes: a conversation row stops being a seed the
moment it is masked, while an original still answers months later.

Find and count the copies. This reads every stored conversation, its timeline rows and its
search chunks, lists the rows by source, session and seq, and exits 1 while any is left:

```sh
uv run python -m personal_data_warehouse.tax_id_copies --seed-row "$SEED_ROW"
```

PostgreSQL returns only runs of digits and separators, compared in memory. Because it
reads all rows and starts from the value, it also finds a copy that comes back in a new
row or in a form the ingest rule cannot catch. It does not find a value split by letters,
misread, or encoded.

Mask the named rows with the controller above; `--target-row` lists them, and a row of a
named session that holds the value but was not listed stops the plan:

```sh
ssh mew-coolify "sudo -n python3 - plan --state-dir $SCRUB_STATE --scope tax-id --seed-row '$SEED_ROW' --target-row 'codex:SESSION:1,2'" < "$SCRUB_CONTROLLER"
```

`apply`, `restore`, `verify` (the count above, all rows) and `cleanup` are unchanged and
take the scope from the plan. The archive phases take the same `--scope` and `--seed-row`
at `archive-plan`. Batches already known to hold a copy can be named one by one with
`--exported-at 2000-01-02T03:04:05.678901+00:00` (repeatable, instead of an interval): the
batch's `exported_at` tag, which promotion and replacement both keep, looked up directly
because listing the whole archive takes far longer than masking a few batches. The JSONL
command takes `--scope tax-id --seed-row` too, and needs `POSTGRES_DATABASE_URL` to read
the seed.

Order: database, count, archive, every host's JSONL, count again. A batch or transcript
left unmasked can bring an unlabelled plain copy back. Then `VACUUM` the changed tables. No
query can read an old row version after that, but its bytes can stay in free page space
until something overwrites them (measured: a long, out-of-line value does), and a physical
backup copies whole pages. Only a rewrite (`VACUUM FULL`, which locks the table) removes
them for certain. Backups taken before the masking keep the value until they expire.

One-session card repairs first confirm the original checkpoint's global MVCC
delta while writers remain live. A transient fence is captured before that
scan; under NOWAIT writer locks the same guard checks all changes since the
fence, including children of transactions active at the fence. Unknown
selected identities still abort. The checkpoint's horizon and known-ID set
are never advanced or discarded. The fence is never saved for reuse: every
retry repeats the live confirmation. This keeps old payload confirmation out
of the paused interval without weakening the global delta guard.

Callers may pass a `timings` list to `apply_session` or `scrub`. On success or
rollback it receives only phase names and durations: lock acquisition,
delta guard, recount, sanitation, timeline regeneration, chunk/embedding
invalidation, verification and commit. Persist this list in the private stage
record, including on failure. Chunk generation remains asynchronous; verify
after restoration and after the normal builder catches up.

The credential-only window controller above shuts down whole containers and launches
credential-only runtime commands. It cannot own a retained in-memory card selector.
For a card keeper deployment handover, bind a replacement against the original
checkpoint's salted seed revision before sanitizing that seed, require its
ready state and identical selector specification, then retire the old owner.
After sanitation, keep that replacement alive through transcript repair and
global verification. A digest checkpoint cannot reconstruct a sanitized seed.

Explicit maintenance modules (dry-run unless `--apply` is passed):
`personal_data_warehouse.scrub_conversation_cards` reports source/month counts
and cleans source rows, timeline text and search chunks/embeddings;
`personal_data_warehouse.scrub_conversation_objects` replaces inbox/library
batches after verifying sanitized uploads; `personal_data_warehouse.scrub_conversation_jsonl`
accepts repeatable `--root` and `--session` to clean host JSONL copies. First run DB/archive
discovery with `--plan <private-new-file>` while workers remain live. Plans hold
IDs, cursors and counts only, are created exclusively with mode 0600, and are
reused with `--apply --plan <file>`; apply never repeats baseline discovery.
Only DB apply requires pausing writers, timeline sync and search workers. Archive
discovery, replacement and verification run live after DB verification.
After resume, use `--verify` for read-only DB/archive checks; the DB check may
also take `--plan` to retain the baseline groups in `--report-html` output.
Maintenance commands also accept `--scope labelled` and repeatable
`--seed-row 'logical_table:{"source":"example","session_id":"example","event_uuid":"example"}'`.
This scope selects only card readings with an immediate card/PAN/number field
label or an adjacent security-code field, plus exact readings resolved from
seed rows. Expiry alone does not select a reading. Other numbers in a selected
row retain their original bytes. Discovery plans contain only identities,
selector configuration, a salted seed-revision digest and counts, including selected and left-alone readings;
apply recomputes spans and refuses a different selector. This maintenance scope
does not change ingest policy.

Field labels apply only to the immediate scalar, never to the contents of an
encoded object or array. An adjacent JSON security-code field selects the
nearest reading in the neighbouring scalar (first when the code precedes it,
last when it follows it), including after prose; unrelated readings remain.

Resolve seeds before sanitizing any seed row, and retain that selector object
in memory through database, archive and JSONL apply and post-resume verification.
Never save seed values or pass them as arguments. A fresh command refuses a
seed with no remaining readings; that refusal is not a successful verification.
Use the Python functions with the same resolved `selector` for coordinated
maintenance across surfaces. Re-resolving for apply requires the plan's salted
revision and rejects changed seed rows before mutation. All keepers use the
same plan revision. Plans contain no seed values and cannot recover a
sanitized seed. Keep discovery and full post-resume scans outside the paused
window; record the selected baseline and the unselected count separately.

Database apply refuses more than 500 selected source rows or 20,000 planned
rows by default; landing pins the actual discovered count with
`--max-source-rows`. `--workers` is capped by current connection headroom.
Apply takes NOWAIT writer locks and confirms only planned identities plus a
bounded conservative transaction-age delta; a new selected identity requires rediscovery.
The delta includes every tuple revision at or after the discovery snapshot's
oldest active transaction, including child transactions created under savepoints.
Direct snapshot-visibility tests on tuple transaction IDs are not safe for
subtransactions. Comparisons retain modular xid ordering across wraparound;
plans outside the unambiguous half-range of transaction IDs fail closed.
The MVCC metadata filter may read heap pages but does no corpus text/JSON
detection. A wall-clock deadline rolls back over-budget repairs. Full scans
run after restore. Archive replacement runs live: new ingest is already
masked, objects have immutable IDs, and replacements are verified before
old objects are deleted.

The database scrub discovers
affected sessions in sources AND derived copies by source session identity (a
rollup's context is a directory/account, not its session id). In one transaction
it sanitizes sources, runs the canonical timeline adapters, rewrites current keys
in place, and only then removes stale keys, chunks and embeddings. Missing source
data or failed regeneration rolls back all repairs. Fresh sequence numbers
enqueue chunk regeneration even when only a chunk was dirty. This also replaces
partial card numbers in truncated titles and snippets without losing timeline rows. The
`--report-html` option writes a source/month before-and-after counts table for
delivery; baseline groups retain explicit zero-after rows. Dry-run after counts
are pending, never assumed zero.
Reports contain counts only; repeat each dry-run afterward and require zero.
Historical backups and WAL are not erased by these commands.

PAN detection requires a checksum, a matching issuer IIN/length rule, and token
boundaries. The single policy is `src/personal_data_warehouse/card_policy.json`;
`scripts/generate_go_card_policy.py` generates the Go mirror and a test pins it.
Contiguous alphanumeric/underscore identifiers are preserved. Payment labels
need a field separator and a numeric value; bare path segments are opaque.
The whole-token `menu<PAN>` compatibility exception remains supported.
Non-brand numbers stay unchanged even near a CVV/expiry label. Group layouts,
overlapping starts and adjacent-code handling are otherwise unchanged.
The policy records its network/acquirer source URLs and conservatively includes
their supported formats, including DGN's additional JCB allocations, Diners
3095, UnionPay 81, and provider-supported Visa/Mir/Maestro lengths. Historical
JCB formats remain covered for stored conversations. Network routing summaries
are subsets, so a routing range does not narrow a network's general prefix rule.
An encoding exclusion requires the entire reading to lie within one maximal
token with a strict canonical standard/URL-safe base64 decode/re-encode round
trip, including padding and unused-bit validation. Alphabet membership alone
is insufficient; a grouped reading crossing whitespace cannot be one encoding.
`/exp/`, `/pan/` and `/cvv/` segments do not create payment fields;
`pan=<value>` and `<value>/CVV:<code>` do. Whitespace, quotes, commas, ampersands,
semicolons and pipes break encoded tokens. Expiry/phone suffix protection is
unchanged. Actual following code fields establish payment context even after a
decorative `-end` suffix or an exact attached `card`, `pan`, `cc`, `number` or
`num` label. Arbitrary identifier prefixes keep their identifier protection.
Short canonical encoded tokens have the same preservation rule as long ones.

The scrub SQL/archive prefilters use the policy's minimum card length and bound
both literal and decoded digit readings. They deliberately defer issuer and
token decisions to the confirming detector so escaped payloads remain covered:
remove backslashes, replace every possible Unicode unit by **four** digit
sentinels, then select 13 digits within a 49-character normalized window.
Four preserves up to four literal digits after an ordinary word ending in `u`
as well as the possible decoded character; this deliberately permits false
positives and never makes a checksum decision. Nested escaping only adds digits.
Only prefiltered IDs are fetched and confirmed in byte-bounded memory batches by
spawned processes. The CLI defaults `--workers` to `min(available CPUs, 4)` (and
the window controller passes `--workers 4` by default) so full-history plan and
verify runs do not saturate the host. Large heaps use disjoint block ranges under
one exported read-only snapshot so live tuple updates cannot escape discovery,
and concurrent scan connections disable nested PostgreSQL parallel gathers so
database backends stay bounded by `--workers`.
Apply rechecks saved identities, checks timeline/chunk changes since the
discovery cursors and confirms a bounded MVCC delta under writer locks.
New selected candidates outside its plan roll back the repair and require live catch-up.
`--resume --plan <private-path>` checkpoints discovery by source table and UTC
month, with counts-only progress and the original conservative transaction
horizon retained across restarts. Use one process per checkpoint; its scan
threads share the connection-aware `--workers` budget. `--catch-up --plan
<private-path>` merges selected changed rows into that plan while ingestion
continues. Only SQL-prefilter hits reach Python confirmation. Each complete
pass advances the horizon; an interrupted pass leaves the previous checkpoint.
Apply counts changed rows that still hold selected readings, rather than all
changed rows. Clean ingestion churn cannot exhaust that gate. Unknown selected
IDs still abort for catch-up, and the locked transaction always has a maximum
60-second rollback deadline. Single-window apply rejects incomplete partition
plans. The maintenance API `apply_batches` accepts one only with explicit
`allow_partial=True`; its pending partitions and original transaction horizon
remain reusable. It groups whole sessions by canonical source-row count
(default 2,500, hard maximum 5,000), rechecks growth under the writer locks,
and uses a 45-second apply deadline by default. Oversized sessions are reported
and skipped. A controller must pause and restore workers separately for every
group, including on failure; the default live gap between groups is 15 seconds.
Private checkpoints record completed groups only after restoration. Replay
after commit but before checkpoint is idempotent. A failed group rolls back
alone and stops the run. Completion records do not replace final verification:
finish discovery and scan every partition with workers restored. Keep the
original in-memory seed selector alive through this process; a sanitized seed
cannot be reconstructed from an ID-only checkpoint.
Planned keys and canonical regenerated rows are verified transactionally;
whole-corpus verification follows restoration of workers.

For a seed-only repair, `--only-session SOURCE SESSION` on the database
maintenance command derives one session from a completed checkpoint. Pin
`--max-source-rows` to the exact selected source count. It retains the original
transaction horizon and full known candidate set for the delta guard. Only
seed-matched readings and their adjacent codes change; other labelled readings
are retained. The `card_scrub_keeper.SessionKeeper` API owns one bound selector
through its supplied pause/restore window, connection replacement, JSONL apply
and global source/timeline/chunk verification. Reconnect after restoration with
`reconnect(connect)`; this rebinds the retained selector against the checkpoint
revision without reading the sanitized seed. Keep the process alive: an ID-only
checkpoint cannot recover secret values after process death.

## Claude Desktop Sessions (claude.ai)

Captures normal Claude conversations from the Claude Desktop app so they're queryable in
the warehouse alongside the agent-CLI sources. They land in the source-owned
`base_claude_desktop.events` raw table and are also exposed through `marts_ai_conversations.events`,
`marts_ai_conversations.sessions`, and `timeline.search_text()`, normalized by
`claude_desktop_event_row` in `agent_sessions_drive_ingest.py`.

Unlike Claude Code/Codex/OpenClaw, **the desktop app keeps no transcripts on disk** - it is a
claude.ai wrapper; conversations live server-side. So this source is **authed clientside, polled
serverside**:

- **Clientside auth (native Go in the `pdw` CLI - all local-machine logic lives in the CLI, not
  Python):** `pdw ingest claude-desktop` decrypts the desktop app's `sessionKey` cookie (Chromium
  cookie store + macOS Keychain AES key) and pushes the session credential
  (`account`/`session_key`/`org_id`) to the app's HMAC-signed `/ingest/claude-desktop/credential`
  endpoint. Implementation: `app/cmd/pdw-cli/claudedesktop.go` (Keychain via `security`, cookie DB
  via the macOS-bundled `sqlite3`, AES/PBKDF2 from the Go stdlib). `--dry-run` prints what would be
  pushed without contacting the app.
- **App credential endpoint (Go):** `app/internal/server/credential_ingest.go` verifies the same
  object-upload HMAC as the other ingest endpoints and upserts the credential into the
  `private.claude_desktop_credentials` Postgres table (keyed by account). Registered in `NewMux`
  whenever `POSTGRES_DATABASE_URL` is set.
- **Serverside poller (Dagster):** `defs/claude_desktop_client.py` - the `claude_desktop_client`
  asset + `claude_desktop_client_keepalive_sensor` (5-min cadence) read the credential from
  Postgres and poll the claude.ai API (`personal_data_warehouse_claude_desktop/{api,sync,state}.py`).
  The `sessionKey` alone authenticates the API, so it works from prod's IP - no Cloudflare cookies
  needed. It fetches conversations changed since the per-conversation `updated_at` cursor
  (`ops.claude_desktop_conversation_state`, Postgres-durable) and ships one `conversation` header line +
  one `message` line per turn through the SAME `/ingest/agent-sessions/batch` path as the other
  agent sources. Re-shipping a whole conversation when it gains a turn is cheap (warehouse dedupes
  by `(source, session_id, event_uuid)` into `base_claude_desktop.events`).

The `sessionKey` rotates ~monthly; the desktop app refreshes it, and the clientside LaunchAgent
re-pushes it hourly so the server's copy stays fresh.

**The poller's verdict is on the credential row, and it is the only heartbeat that means
anything.** Until 2026-09-10 the row's `updated_at` was `pipeline_health`'s run heartbeat,
and the hourly push kept it fresh — so the poller failed **3,450 times** between 08-29 and
09-10 (`claude.ai returned 403`, a dead desktop login) with one identical red Dagster run
every five minutes while `marts_ops.pipeline_health` read `ok` and only
`marts_ops.mart_view_health` noticed, eleven days later, that `marts_ai_conversations` had
gone quiet. A 401/403 is now `ClaudeAiAuthError`; the poller records it on
`private.claude_desktop_credentials` (`status = action_required`, `error`,
`rejected_session_sha256`, `rejected_at` — columns `ensure_claude_desktop_tables` adds
beside the Go pusher's DDL), `pipeline_health` reads that status, and the keepalive sensor
sits out the exact rejected key for an hour per probe, resuming the moment a different key
is pushed. The repair is a human one: open the Claude Desktop app on the Mac, sign in, and
the hourly `claude-desktop-auth` LaunchAgent pushes the new key — a push that *succeeds*
with the old cookie is not evidence the cookie works, which is exactly what the 12 days of
green looked like.

Env: `CLAUDE_DESKTOP_ACCOUNT` (keys the credential + cursor; falls back to
`AGENT_SESSIONS_ACCOUNT`/`APPLE_MESSAGES_ACCOUNT`/`VOICE_MEMOS_ACCOUNT`/`GMAIL_ACCOUNTS[0]` - must
match between the clientside push and the serverside poller), `CLAUDE_DESKTOP_ENABLED` (default on;
set `0` to pause the poller), `CLAUDE_DESKTOP_ORG_ID` (override the org from the cookie),
`CLAUDE_DESKTOP_BASE_URL` (default `https://claude.ai`), and clientside-only
`CLAUDE_DESKTOP_COOKIES_PATH` / `CLAUDE_DESKTOP_KEYCHAIN_SERVICE` / `CLAUDE_DESKTOP_KEYCHAIN_ACCOUNT`.

> End-to-end depends on the **app** (`/ingest/claude-desktop/credential` + `/ingest/agent-sessions/batch`)
> and **prod Dagster** (the poller + the `claude_desktop_event_row` reader) both running `main`. Land
> and deploy code on both before relying on the LaunchAgent. The serverside poller is unofficial-API
> access to claude.ai; treat it like the WhatsApp linked-device client (small ToS/account risk).

### Local Claude Desktop Auth Scheduler

The Mac with the Claude Desktop app pushes the credential through a user LaunchAgent:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.claude-desktop-auth`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.claude-desktop-auth.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.claude-desktop-auth.plist`
- Wrapper script: `bin/claude-desktop-auth-launchd` (sources the repo `.env`, then runs
  `pdw ingest claude-desktop`; the Go command does not load `.env` itself)
- Run cadence: every 3600 seconds with `RunAtLoad`
- Main run log: `~/Library/Logs/personal-data-warehouse/claude-desktop-auth.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/claude-desktop-auth.heartbeat`
- Status helper: `bin/claude-desktop-auth-status`

Inspect or repair it:

```bash
bin/claude-desktop-auth-status
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.claude-desktop-auth
tail -80 ~/Library/Logs/personal-data-warehouse/claude-desktop-auth.run.log
pdw ingest claude-desktop --dry-run   # verify cookie decryption without pushing
```

Install / reinstall the plist after editing the template:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.claude-desktop-auth.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.claude-desktop-auth 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.claude-desktop-auth.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.claude-desktop-auth
```

If `pdw ingest claude-desktop` fails reading the Keychain or cookie store, macOS Full Disk Access
is likely blocking the background process from
`~/Library/Application Support/Claude/Cookies` or the `Claude Safe Storage` Keychain item. Grant
Full Disk Access to `/bin/zsh` and the `pdw` binary (`~/.local/bin/pdw`), then kickstart again.
pdw's grant survives self-updates only because release binaries are signed with the stable
identity — see
[pdw CLI Full Disk Access vs self-updates](local-uploaders.md#pdw-cli-full-disk-access-vs-self-updates-macos);
if it breaks, make sure a signed release build is installed (`pdw update --force`).

### Why the ChatGPT session expires, and the hourly auth LaunchAgent

**The ChatGPT credential dies exactly 10 days after capture, by construction.** The
`accessToken` is an RS256 JWT with `exp - iat = 864000s`, and ChatGPT mints it **only during
a browser sign-in**. Replaying the captured cookie at `/api/auth/session` returns *that same
cached token forever* - measured 2026-08-22, twelve days after capture and two days after the
token's own expiry, chatgpt.com still returned the token issued at capture time, even when the
rotated `Set-Cookie` was honored and replayed across consecutive calls. Nothing server-side
renews it. The 2026-08 cycle is the shape to recognize: published 08-10 11:17:30, 286 green
polls/day for ten days, first failure 08-20 12:20 - one sensor tick after the JWT expired.
Do not go looking for rate limits, IP binding, or a flaky cookie; check `token_expires_at`
in `private.chatgpt_sessions` first.

Two mechanisms follow from that:

- **`chatgpt-auth`, an hourly LaunchAgent** (below) re-publishes the browser's session, so the
  server's copy is never staler than the browser's. **Chrome renews the token by itself** as
  long as it stays running and signed in - porygon's Chrome re-minted at 2026-08-20 11:36:10,
  nineteen minutes after the previous token expired at 11:16:47, with nobody at the keyboard.
  Hourly re-publishing plus a permanently-running Chrome is therefore hands-off. What it cannot
  survive is Chrome being quit or signed out for ten days: the agent will then faithfully
  republish a token that is already dead.
- **An early warning instead of a silent stop.** Every successful poll writes the token's real
  expiry to `private.chatgpt_sessions.token_expires_at`; within two days of it the credential
  reads `action_required` on `/pipelines` **while polling continues** (it never sets
  `expired_at`, which is the separate "rejected, stop polling" mark). `publish-session` prints
  the same warning to stderr, so it lands in the agent's run log and in
  `bin/chatgpt-auth-status`.

**chatgpt.com is behind a Cloudflare managed challenge.** Plain `requests`/`urllib` gets a 403
with `cf-mitigated: challenge`; the identical cookie under `curl_cffi` Chrome impersonation gets
a 200 (measured from the prod host, 2026-08-22). `ChatGPTBackendClient` therefore defaults to a
`curl_cffi` session, exactly like `personal_data_warehouse_claude_desktop.api`. Never "simplify"
it back to `requests` - the symptom is an opaque `ChatGPTAuthError: session expired`, because a
403 is classified as an auth failure.

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.chatgpt-auth`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.chatgpt-auth.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.chatgpt-auth.plist`
- Wrapper script: `bin/chatgpt-auth-launchd` (sources the repo `.env`, then runs
  `pdw chatgpt publish-session --non-interactive`)
- Run cadence: every 3600 seconds with `RunAtLoad`
- Main run log: `~/Library/Logs/personal-data-warehouse/chatgpt-auth.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/chatgpt-auth.heartbeat`
- Status helper: `bin/chatgpt-auth-status`

**It runs on porygon**, whose Chrome holds the chatgpt.com login and stays running around the
clock - which is exactly what keeps the token renewing. A laptop that sleeps or quits Chrome is
a worse host, even though `publish-session` works there too (crobat's Chrome `Profile 1` also
has the login). Whichever Mac hosts it, that Mac's Chrome must stay running and signed in.

```bash
bin/chatgpt-auth-status
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.chatgpt-auth
tail -80 ~/Library/Logs/personal-data-warehouse/chatgpt-auth.run.log
pdw chatgpt publish-session --dry-run   # verify cookie decryption without publishing
```

Install / reinstall the plist after editing the template:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.chatgpt-auth.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.chatgpt-auth 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.chatgpt-auth.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.chatgpt-auth
```

The agent reads the browser's "Chrome Safe Storage" keychain item through `/usr/bin/security`,
so it needs the login keychain auto-unlocked by loginwindow **and** an ACL that says **Always
Allow** (plain "Allow" is one-shot and the next tick fails). Grant it once by running
`pdw chatgpt publish-session` from a GUI-attached terminal on that Mac and clicking Always
Allow; on porygon this grant is already in place, and the sibling `claude-desktop-auth` agent
proves the launchd session can read the keychain there. When it later fails, decode
`security`'s exit status before theorising - 36 is
"cannot prompt" and says nothing, 51 on *every* item means the login keychain password
diverged from the account password. This is a keychain problem, not TCC: TCC fails on a file
path with `Operation not permitted`.

Claude Desktop SQL starting points are `base_claude_desktop.events` for raw rows and
`marts_ai_conversations.events` / `marts_ai_conversations.sessions` filtered to
`source = 'claude_desktop'` for unified querying (one `meta` row per conversation carrying the
title/model, then `user`/`assistant` rows per turn; `session_id` is the claude.ai conversation
uuid). Free-text is in `timeline.search_text()` under `source = 'agent_session'`.

## ChatGPT (consumer) - server-side backend poll

Normal ChatGPT conversations (the consumer product, not the API) land in the source-owned
`base_chatgpt.events` raw table (`source = 'chatgpt'`), alongside the other AI conversation sources,
and roll up through `marts_ai_conversations.sessions` with free-text in `timeline.search_text()`
(`subsource = 'chatgpt'`).

Why this one is different: the **ChatGPT desktop app** (`~/Library/Application Support/com.openai.chat`)
stores conversations **encrypted** (`conversations-v3-*/*.data`), and both the decryption key and
the app's auth token live in the macOS **data-protection keychain** under OpenAI's team access
group (`2DC432GLL2.com.openai.chat`). That is an `errSecMissingEntitlement` wall: a code-signing
check on the calling binary, not a user-consent gate, so no local helper can read them. We
therefore do **not** read the desktop app. Instead the warehouse polls ChatGPT's backend API
**server-side** using a chatgpt.com **web session** captured from a browser.

Two pieces:

- **Client-side setup (manual, interactive): `pdw chatgpt publish-session`.** Reads the
  chatgpt.com session cookie from a local Chrome-family browser (Chrome/Brave/Edge/Arc; auto-detected
  or `--browser`), decrypting it with the browser's *legacy*, consent-readable "<Browser> Safe
  Storage" keychain item (a one-time "allow" prompt); see `app/internal/browsersessions/chatgpt`
  (native Go — the Python `chatgpt_cookies.py` is gone). It validates the
  session against `/api/auth/session`, then POSTs the full cookie header (HMAC-signed, like every
  other ingest) to the app endpoint `POST /ingest/chatgpt/session`, which upserts it into Postgres
  `private.chatgpt_sessions` (`app/internal/chatgptsession`). The cookie never goes to Drive. Re-run
  this whenever the server reports the session expired. Flags: `--account` (defaults through the
  same account fallback), `--session-key`, `--dry-run`.
- **Server-side poll (Dagster): `chatgpt_backend_ingest` asset + `chatgpt_backend_ingest_sensor`.**
  The sensor fires every `CHATGPT_POLL_INTERVAL_SECONDS` (default 300) once a session is published
  (it *skips* with a "run publish-session" reason before first setup, so a missing session never
  floods failures). The asset reads the stored session, exchanges it for a short-lived `accessToken`
  (`chatgpt_backend.py`), walks `backend-api/conversations` newest-first, fetches each conversation
  whose `update_time` is newer than the per-conversation watermark in `ops.chatgpt_conversation_sync`,
  and normalizes the message tree via `chatgpt_conversation_to_event_rows`
  (`agent_sessions_drive_ingest.py`; depth-first `seq`, `tool`/`tool_use` detection, `model_slug`,
  reasoning -> `thinking`). Re-ingest is idempotent in `base_chatgpt.events` (PK
  `source,session_id,event_uuid`).

**Fail-loud / self-heal:** when the session is rejected (logout/expiry), the backend client raises
`ChatGPTAuthError`, the asset re-raises it with *"run `pdw chatgpt publish-session`"* and the run
goes **red** in monitoring; never a silent skip. The fix is one local re-run of publish-session.

Prod config (Coolify, on the **Dagster** deployment): ChatGPT polling is enabled by default once
an account label is available (`CHATGPT_ACCOUNT`, falling back to the agent-sessions/gmail
account); `CHATGPT_CLIENT_ENABLED=0` pauses it. Optional:
`CHATGPT_POLL_INTERVAL_SECONDS`, `CHATGPT_PAGE_SIZE`, `CHATGPT_MAX_CONVERSATIONS_PER_RUN` (bound a
first backfill), `CHATGPT_SESSION_KEY`, `CHATGPT_BASE_URL`. The **app** auto-exposes
`/ingest/chatgpt/session` whenever it has Postgres; no extra config. This is an unofficial API
(same ToS/ban-risk class as the WhatsApp client); it reads only the configured account. ChatGPT SQL
starting points: `base_chatgpt.events` plus `marts_ai_conversations.events` /
`marts_ai_conversations.sessions` filtered to `source = 'chatgpt'`, and `private.chatgpt_sessions`
(credential) / `ops.chatgpt_conversation_sync` (per-conversation watermark).
