# Claude Duet

Search under `agent_session` and open hits with `pdw context`. Start SQL reads at
`marts_ai_conversations.events` or `marts_ai_conversations.sessions` with
`source = 'claude_duet'`. For a thread, filter the channel's events by
`parent_uuid` equal to its root message ID. A root points to itself.

The five-minute Dagster job `claude_duet_job` reads each organization over HTTPS
with redirects disabled. The web app's Duet application header is required.
Omitting it can return a successful empty channel list even when standalone
sessions are visible. The client uses GET only and never follows artifact links.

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
  `base_claude_duet.artifacts` holds links. File and audio bytes are outside
  this import. The importer retains provider text and attachment metadata.
- `base_claude_duet.sessions` describes both standalone chats and work
  sessions discovered from channels, messages and tasks. Work events remain
  available in the event mart. Only standalone conversation turns and
  canonical channel posts become searchable turns. The `agent_session` row
  is always `background`; each turn carries its own tier.
- `ops.claude_duet_sync_state` records a work session's channel before
  the first session read and checkpoints ascending event pages after insertion.
  Each poll checks linked sessions independently of channel activity. A new
  last-event time resumes the event stream at the committed cursor. An idle
  or archived status change alone only updates metadata.
- The upstream detector compares the newest channel, task, work session or
  standalone session activity per organization with that item's completed
  import. A failed resource read leaves a failure count in upstream health
  and is retried next poll. Other readable items continue. Only a missing
  login or rejection at account or organization discovery requires sign-in.
  Rate limits stop the whole poll.

A channel edit that leaves its listing revision unchanged can be missed.
A truncated response without a continuation fails the import. This client uses
an unofficial interface, so check the response shape before treating missing
history as a login failure.
