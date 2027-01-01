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

Pipe a dedicated Duet login from a secret manager into
`pdw ingest claude-duet --stdin`. Do not put it in arguments
or shell history. `--dry-run` checks the input format locally. A signed upload
to the configured PDW HTTPS app updates only `private.claude_duet_credentials`.
The server checks access during polling. Missing or rejected logins set
`action_required`, shown as `attention` with a repair hint in
`marts_ops.pipeline_health`. A changed key is eligible immediately. An unchanged
rejected login waits an hour. The run heartbeat allows three hours, matching
Claude Desktop. Throttling ends a poll without an inline retry.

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
- `base_claude_duet.tasks` keeps steps, reports and outcomes.
  `base_claude_duet.artifacts` holds links. File and audio bytes are outside
  this import. The importer retains provider text and attachment metadata.
- `base_claude_duet.sessions` describes both standalone chats and work
  sessions discovered from channels, messages and tasks. Work events remain
  available in the event mart. Only standalone conversation turns and
  canonical channel posts become searchable turns.
- `ops.claude_duet_sync_state` checkpoints ascending event pages after
  insertion. A restart can replay a page safely. Channel and session revisions
  advance only after the associated data lands. The upstream detector compares
  the newest listed activity per organization with its completed import.

A change that leaves all provider listing timestamps and revisions unchanged
cannot be detected on that poll. A truncated response without a continuation
fails the import. This client uses an unofficial interface, so check the
response shape before treating missing history as a login failure.
