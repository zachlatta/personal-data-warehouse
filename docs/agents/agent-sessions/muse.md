# Muse hosted personal agent

Part of [agent-sessions.md](../agent-sessions.md). Start at [AGENTS.md](../../../AGENTS.md).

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
