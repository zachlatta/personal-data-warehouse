# Client uploads via the app, Intelligence Channels and session roll-ups

Part of [agent-sessions.md](../agent-sessions.md). Start at [AGENTS.md](../../../AGENTS.md).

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
[WhatsApp Client](../other-sources.md#whatsapp-client-linked-device). (Note `claude_desktop_client` also runs in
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
`base_claude_code.events`, `base_codex.events`, `base_openclaw.events`, `base_pi.events`, `base_muse_code.events`, `base_argon.events`, `base_claude_desktop.events`, `base_claude_duet.events`,
`base_chatgpt.events`, `base_muse.events`, and `base_intelligence.events` (one row per transcript/conversation line; `device` tags the machine where
applicable). Cross-source querying uses `marts_ai_conversations.events`, and per-session roll-ups
(counts, token sums, title, cwd/git, first prompt, `bot_id`/`bot_slug`) use `marts_ai_conversations.sessions`.
Intelligence bot metadata, turns, and thread messages are synced incrementally by the Dagster
`intelligence_sync` asset (`INTELLIGENCE_BASE_URL`, `INTELLIGENCE_API_KEY`, `INTELLIGENCE_ACCOUNT`)
into `base_intelligence.bots`, `base_intelligence.bot_turns`, `base_intelligence.bot_messages`, and
`base_intelligence.events` (for V2 container bot turns and any finished V1 Paseo turn without a
host-disk session), all redacted through `card_redaction.redact_row`. The same run copies each
burst dev box's lifecycle into `base_intelligence.devboxes`, which is how
[`marts_ops.source_upstream_health`](../pipeline-health/source-sla.md#a-sources-own-sla-c11) knows a box was
wiped. It also records the host lifecycle (including completed removals), first use
of each supported provider and when a file first became available to its uploader
in `base_intelligence.hosts`. A container session may wait for a checkpoint before
the file reaches the host; `uncopied_sessions` lists the ones that have not. The [first report check](../pipeline-health/source-sla.md#devices-that-have-never-reported)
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

What a turn of kind `comms` said is a Channels message with that `turn_id`, not a row of
`base_intelligence.bot_messages`. Its `thread_id` names a hidden thread with no message in it, or
the topic itself once Intelligence [keeps topics as threads](#intelligences-two-shapes).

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

### Intelligence's two shapes

From January 2027 Intelligence merges and renames tables, a family a release. The tables here keep
their names, keys and values. `intelligence_shapes.py` has, for each table or column that moves, the
new place read under the old names; each sync asks `information_schema.columns` once and takes the
new place as soon as it is there.

| read until then | after |
| --- | --- |
| `bot_comms_settings` | `settings`, scope `channels`, key `bot_wakes` |
| `comms_channels` | `settings`, scope `channel` |
| `comms_topics`; the owner's `comms_reads` | `threads` of kind `topic` |
| bots' `comms_reads` | `cursors`, worker `topic_reader` |
| `comms_reactions` | `comms_messages.reactions` |
| `reused_agent`, `gate_summary`, `topic_id`, `workspace_id` of `bot_turns` | its `state`, `thread_id`, and `workspace_id` of `agents` |
| `transcripts` | `agents.transcript_synced_at` |
| `run_agent_transcripts` | `blobs` of kind `session_file` |
| `client_session`, `generation_kind` of `gateway_requests` | `session_id`, `session_state` |

- **The new place wins while both are there.** Intelligence leaves an old table for one release more,
  frozen: reading it would miss all new rows, with no error.
- A sync that cannot read `information_schema`, tried twice, stores nothing: a turn read without the
  answer would lose what moves. It ends with `status = 'error'`, Dagster tries it again a minute later,
  and that one goes on from where the last good one stopped.
- Two things cannot stay. A topic's new turn has its topic as `thread_id`. A container turn read after
  the move has no `workspace_id`, because nothing keeps the one inside its container.

`tests/test_intelligence_both_shapes.py` moves each family on its own, with the old tables there and
gone, and the other Intelligence tests run on both shapes. How to remove the old one, once no
Intelligence has it, is at the top of the module.

### How contracts C34 and C35 are graded

`scripts/contract_audit.py` grades C34 from each uploader's newest transcript,
[each copied run file](../pipeline-health/source-sla.md#devices-that-have-never-reported)
(`marts_ops.source_upstream_health`, one scope per agent and host), and the
hosts and agents bot turns ran on. An agent no host reports, or one whose bot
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
