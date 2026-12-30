# Local agent-session uploaders and permanent hosts

Part of [agent-sessions.md](../agent-sessions.md). Start at [AGENTS.md](../../../AGENTS.md).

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
Intelligence V2 runs' Argon copies are a second Argon root,
`~/.intelligence/antigravity-sessions`, read wherever it exists (see
[Intelligence V2 run exports](#intelligence-v2-run-exports-a-second-argon-root)). Each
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
  [Client uploads via the app](client-uploads-and-rollups.md#client-uploads-via-the-app-the-write-path-for-remote-devices).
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
It reads Intelligence V2 runs' Argon copies with no setup, like every host that has the folder (see
[Intelligence V2 run exports](#intelligence-v2-run-exports-a-second-argon-root)).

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

#### Intelligence V2 run exports (a second Argon root)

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

**Read contract.** Every host reads `~/.intelligence/antigravity-sessions` of the user the
uploader runs as; there is no setting for it, so a runner that sets `HOST_RUNNER_TRANSCRIPTS_DIR`
to another folder is not read. Most hosts have no such folder, and that is silent: no warning, no
error and no `argon` observation. Blanking `AGENT_SESSIONS_ARGON_SESSIONS_DIR` (the Argon
opt-out) turns it off too. The uploader (`argonruns.go`) takes only directories
named exactly `intelligence-run-<lower UUID>-<lower UUID>` and reads only
`.system_generated/logs/transcript_full.jsonl` in each. Every other name, file and
subdirectory is ignored.

For a copy uploaded on another machine, use a private staging directory as
the process's `HOME`. Keep the exports in `.intelligence/antigravity-sessions`
under it and set `AGENT_SESSIONS_DEVICE` to the copying host. Point
`AGENT_SESSIONS_ARGON_SESSIONS_DIR` at its staged native brain or an empty
directory. Keep other roots isolated and give each device separate state and
lock files. Never use the uploader host's own home for this pass.

**Opening the files.** At discovery and again at every read, the uploader walks the path
from `/` one component at a time with `O_NOFOLLOW`. A symlink anywhere refuses the session
or the whole root: the root, a parent of it, a session directory, `.system_generated`,
`logs` or the file. A parent or root swapped between passes is therefore caught at the next
open. The home directory must therefore be a real path, not a symlink. The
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

**Verifying it on the dev VM**, without reading transcript text:

```bash
grep -c 'Argon run export' ~/.local/state/personal-data-warehouse/agent-sessions-upload.run.log  # 0: root usable
pdw sql "SELECT count(DISTINCT session_id) AS sessions, count(*) AS events, max(ingested_at) AS last_ingested
         FROM base_argon.events WHERE device = '<the VM device>' AND session_id LIKE 'intelligence-run-%'"
pdw sql "SELECT priority, count(*) FROM timeline.events
         WHERE event_id LIKE 'argon|intelligence-run-%' GROUP BY 1"   # background only
```
