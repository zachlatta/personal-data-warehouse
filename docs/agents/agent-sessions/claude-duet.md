# Claude Duet

Search under `agent_session` and open hits with `pdw context`. Start SQL reads at
`marts_ai_conversations.events` or `marts_ai_conversations.sessions` with
`source = 'claude_duet'`. For a thread, filter the channel's events by
`parent_uuid` equal to its root message ID. A root points to itself.

The five-minute Dagster job `claude_duet_job` reads each organization over HTTPS
with redirects disabled. The web app's Duet application header is required.
Omitting it can return a successful empty channel list even when standalone
sessions are visible. The client is `duet_client.py`, which lists every address it
may ask for. It uses GET, with one exception: the project file listing is offered
only as a POST, and that request has an empty body and changes nothing. Artifact
pages are on another host, which gets a page token from the artifact's manifest
and never the login.

## Starting points

| to find | read |
| --- | --- |
| channel posts, standalone chats, work sessions | `marts_ai_conversations.events`, `marts_ai_conversations.sessions` |
| routines and their runs | `base_claude_duet.routines`, then `base_claude_duet.sessions` on `routine_id` |
| what a sub-agent did | `marts_ai_conversations.duet_subagents`, then events with `is_sidechain = 1` |
| instructions, memory notes, documents and artifacts, with earlier versions | `base_claude_duet.versions` by `kind` |
| files and artifact pages | `marts_files.attachments` with `source = 'claude_duet'` |

The current version of each item:

```sql
SELECT DISTINCT ON (kind, item_id) kind, item_id, title, content, provenance, recorded_at
FROM base_claude_duet.versions
ORDER BY kind, item_id, recorded_at DESC;
```

## Login and recovery

`pdw ingest claude-duet` reads the claude.ai login of each Chrome-family browser
profile on a Mac and asks claude.ai which one has Duet: a channel, or a
standalone Duet chat. It uploads the first that does to the configured PDW app,
which updates only `private.claude_duet_credentials`. `--browser` and
`--profile` (a profile directory, such as `Profile 1`) limit the search.
`--dry-run` names the profile without uploading. The implementation is
`app/internal/browsersessions/claudeduet`.

- It uploads nothing when no profile has Duet, or when Cloudflare or a throttle
  stops the check. The server keeps its current login. Uploading an unchecked
  login could replace a working one with another account's.
- claude.ai challenges Go's default User-Agent and accepts a named one, so the
  check sends `pdw-cli-ingest/1.0`. It makes at most one request a second, GET
  only, and never follows a redirect.
- If two accounts have Duet, the first in browser and profile order wins.

`pdw ingest claude-duet --stdin` publishes a login piped from a secret manager
instead. It checks only the format. Do not put a login in arguments or shell
history.

The server checks access during polling. Missing or rejected logins set
`action_required`, shown as `attention` with a repair hint in
`marts_ops.pipeline_health`. A changed key is eligible immediately. An unchanged
rejected login waits an hour. The run heartbeat allows three hours, matching
Claude Desktop. Throttling ends a poll without an inline retry.

### Renewal on a Mac

The login expires after some weeks. A Mac whose browser is signed in to the Duet
account publishes it every hour, and a login the server already has is ignored:

- LaunchAgent: `ops/launchd/com.zachlatta.personal-data-warehouse.claude-duet-auth.plist`
- Wrapper: `bin/claude-duet-auth-launchd`, status: `bin/claude-duet-auth-status`
- Log: `~/Library/Logs/personal-data-warehouse/claude-duet-auth.run.log`

`bin/sync-mac-device-runtime <mac>` copies the wrapper but never installs a new
LaunchAgent. Install it once, after a `--dry-run` on that Mac finds the profile.
Choose Always Allow if macOS asks for the browser's Safe Storage keychain item:

```bash
plist=com.zachlatta.personal-data-warehouse.claude-duet-auth.plist
scp ops/launchd/$plist <mac>:Library/LaunchAgents/
ssh <mac> "launchctl bootstrap gui/\$(id -u) Library/LaunchAgents/$plist"
```

When the job logs that no profile has Duet, sign in to claude.ai with the Duet
account in that Mac's browser. The next run publishes the new login.

## History and freshness

- `base_claude_duet.channels` records completed channel imports. A changed
  listing revision triggers a new walk of that channel, including archived
  channels, root listings, task threads and artifact-linked threads. Embedded
  replies alone can be incomplete. The provider can return zero sequence and
  thread counters on a populated channel.
- `base_claude_duet.events` holds one channel event per message ID across
  these paths. The sender account determines human authorship. Routines,
  notices and agents take precedence. A peer in a shared channel is direct.
  Edits replace the existing row. A post omitted on later reads stays archived.
- Every poll checks tasks for each listed channel, including quiet channels.
  `base_claude_duet.tasks` keeps steps, reports and outcomes. A provider
  snapshot time alone does not count as a task edit. Newly linked threads
  are read even when there is no new channel post.
  `base_claude_duet.artifacts` holds links.
- `base_claude_duet.sessions` describes standalone chats, work sessions,
  routine runs and ordinary claude.ai chats. The session listing leaves out
  routine runs unless the request has `include_trigger_sessions=true`, and a
  channel's work sessions unless it names their tags, so each poll asks for it
  both ways. Neither omission is an error or a count. A thread an agent opened
  but nobody posted in is named only by the answer of the tool that opened it. Work events remain
  available in the event mart. Only standalone conversation turns and
  canonical channel posts become searchable turns. The `agent_session` row
  is always `background`; each turn carries its own tier.
- `ops.claude_duet_sync_state` records a work session's channel before
  the first session read and checkpoints ascending event pages after insertion.
  A listed session whose times have not moved costs no request. A linked
  session outside the listing is checked on every poll. Any change
  resumes the event stream at the committed cursor. Duet adds a session's
  closing events without changing the session, so a quiet one's stream is
  also resumed once a day for a week, at most 20 sessions per poll.
- The upstream detector compares the newest channel, task, work session or
  standalone session activity per organization with that item's completed
  import. A failed resource read leaves a failure count in upstream health
  and is retried next poll. Other readable items continue. Only a missing
  login or rejection at account or organization discovery requires sign-in.
  Rate limits stop the whole poll.

- `ops.claude_duet_checks` holds the last answer about one item. A deleted
  session or thread is asked for again a day later and is not an error.

## Thinking and sub-agents

- A thinking event's `text` is the reasoning, with role `meta` (`tool` beside a
  tool call), so it is never a conversation turn. Most are empty at the
  provider. Claude Code's own thinking stays in `raw_json` only, on purpose.
- `is_sidechain = 1` marks a sub-agent's event. Its `parent_uuid` is the
  `turn_id` of the tool call that started the agent. Permission checks name
  only their agent, so their `parent_uuid` is empty.

## Routines, versions and files

- Routines are listed one owner session at a time. The same request without an
  owner succeeds with an empty list. A routine missing from the lists is
  asked for by ID, and only a "not found" marks it `is_deleted = 1`.
- Only named fields of a routine or a channel's settings are stored. Connector
  settings, request headers, environment variables and the token hint are
  dropped, and so is any field added later.
- `base_claude_duet.versions` gets a row when an item's words or settings
  change. `provenance` says where the text came from:

| provenance | meaning |
| --- | --- |
| `provider` | read from Duet |
| `tool_result` | an earlier routine wording, from a routine tool's stored answer |
| `rebuilt` | a memory note replayed from tool calls; its hash equals the provider's version |
| `read_result` | the text an agent was shown, without a hash to prove it |
| `not_rebuilt` | a memory note version whose text could not be proved; `content` is empty |
| `pages_not_served` | an artifact version whose pages Duet no longer gives |
| `document_text_not_served` | a Claude Docs artifact, whose page is only a shared viewer |

- No address serves memory notes. `/account/` notes are shared and the rest are
  keyed by channel. An edit made outside a stored session is unseen until an
  agent next reads the note.
- Claude Docs text is served only to its own editor. `kind = 'document'` keeps
  each complete read an agent made. A large document's read is saved to the
  agent's own disk instead, so it has no row.
- Artifact pages are checked against the manifest's SHA-256 after the injected
  runtime script is removed. Older versions have no manifest to check. Files of
  a shared viewer are skipped.
- `base_claude_duet.files` keeps attachments, agent outputs and artifact pages
  in object storage. Opening a project file is a write request, so only one that
  a channel message also offers as an output is stored, a version per change. Any
  other has `not_stored_reason = 'listing_only'`. `claude_duet_file_text` and
  `claude_duet_file_enrichment` read them through `marts_files.attachments`.
- Ordinary claude.ai chats on the Duet account have entrypoint `claude_chat`.
  They use the Duet login and never touch Claude Desktop's.
- Calls and voice messages have no address the client can read. Approval cards
  are in the `raw_json` of their channel message.

## Repair

Rows stored under earlier rules get today's from their own `raw_json`. The first
command counts and the second writes, under the poller's lock:

```bash
python -m personal_data_warehouse.duet_backfill
python -m personal_data_warehouse.duet_backfill --apply
```

`--scrub-apx` is a separate repair, for an `apx_` key that was stored before the
masking rule. It masks that kind of key only, in the Duet events, their session
summaries and the two tables that log enrichment agents' runs
(`ops.ai_processing_agent_run_events`, `ops.ai_processing_agent_run_tool_calls`).
It counts by table unless `--apply` is given, needs nothing stopped, and fails if a
key is left. For every kind of secret in every AI source use the
[maintenance scrub](redaction-and-scrubbing.md), which stops the app.

```bash
python -m personal_data_warehouse.duet_backfill --scrub-apx
python -m personal_data_warehouse.duet_backfill --scrub-apx --apply
```

Nothing else needs a command: the poll finds whatever is not stored yet.

## Limits

A channel edit that leaves its listing revision unchanged can be missed.
Half an emoji, where Duet cut a long output, is stored as U+FFFD.
A truncated response without a continuation fails the import. This client uses
an unofficial interface, so check the response shape before treating missing
history as a login failure.
