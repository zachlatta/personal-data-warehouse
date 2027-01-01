# Prior agent sessions

PDW indexes AI sessions across providers including Claude Code, Codex, Claude
Desktop, Claude Duet, ChatGPT, OpenClaw, pi, Muse Code, Argon and Muse in
`marts_ai_conversations`. It is the fleet's own transcript archive and the single most
underused thing in the warehouse. Before re-deriving anything, ask it: *have we solved
this before, and how? what did that agent conclude? how does the fleet really call tool
X?* One search routinely replaces an hour of rediscovery.

## Finding a session

Search first, drill second; never `ILIKE` the event tables.

{{if .CLI -}}
```sh
pdw search --source agent_session --priority self,background -n 20 'photos exporter PhotoKit'
pdw search --source agent_session --mode exact 'ugd76wbdoyr5blb6uda3su5o56'   # an id, error or URL
```
{{- else -}}
`search` with `{"query": "photos exporter PhotoKit", "sources": ["agent_session"], "priorities": ["self","background"], "max_results": 20}`;
for an id, error string or URL add `"mode": "exact"`.
{{- end}}

Automated prompts are `background`, even on the user channel in an interactive
session. Automation evidence includes sidechain/subagent metadata, `agent-` session
IDs, Codex's first session header identifying a subagent, `isMeta`/`isCompactSummary`,
and helper execution from the root `/tmp` or `/private/tmp` directory without a
project branch (empty or `HEAD`), even when entrypoint metadata is absent.
Malformed provider JSON supplies no metadata.

Opening declarations of a subagent, runner, reviewer or parent-owned assignment
are automation evidence. This includes bounded read-only/smoke probes, Muse's
assignment envelope and interrupted openers in email/voice dispatch worktrees.
Asking to start a subagent or consult a reviewer stays `self`; page-generated
“Check N contracts” requests also stay `self`. Only sessions Zach starts himself
are `self`: a fan-out brief whose sentence opens "Subagent for …", and an `sdk-cli`
job an agent scheduled that writes about him in the third person ("Zach's phone",
"he is scheduled to …"), are `background`. An email he writes to his agents from a
mailbox PDW does not sync is `self` once, on the first turn that delivered it
(`metadata.zach_email`); a redelivery is `background`. Formal messages from another agent
are `background` within a human session. PDW does not yet ingest Paseo's parent-agent
registry; these text signals are heuristics. Independent self-focused samples
measure precision as well as gold-self recall, both with a 90% floor.

Agent-delivered turns are `background` when another session's delivery tool call
in the preceding ten minutes matches the prompt. Separate text fingerprints
tolerate shell interpolation; short common replies alone are insufficient proof.

Sending a request to two agents stays `self`. Subagent copies do not demote the
human original. A dispatcher fan-out delivers an identical payload of at least
40 characters to four independent sessions within five minutes; known subagents
do not count toward that minimum. An identical opening prompt of at least
eight characters in the same provider and project workspace on three distinct days
within ±7 days, at the same New York clock time (±5 minutes), indicates a daily
schedule. Worktree run slugs and daylight-saving changes do not split its scope.
Weekly schedules repeat a 64-character opening prefix on three dates within
±21 days, in the same provider and project workspace, weekday and New York clock
time (±5 minutes, including daylight-saving changes). Each run may use a fresh
linked worktree. Repeating `continue` inside one session is not a schedule.

Harness envelopes include XML/system and cron wrappers, compaction continuation
headers, factory handoffs, formal review headers with sender-agent UUIDs,
automatic dispatch and repository-routing headers, reviewer stage transitions,
and workflow envelopes with run UUIDs or explicit unattended-session markers.
A declaration that this is a run of a Paseo schedule can appear anywhere in the
opener and includes one-shot runs. Role briefs and a 64-character opening prefix
shared by at least four early user rows are measured automation baselines. A pair
of duplicate human requests is not that repeated-opener signal.
A machine opener keeps its session in
`background` after later steering.

`self,background` is the right scope: Zach's prompts are `self`, the model's replies and
tool output are `background`, and orchestrator-spawned sessions are `background` entirely.
Transcripts are indexed **per turn**, so a hit lands on the matching turn: a turn ref is
`agent_session_turn:<provider>|<session_id>|<seq>`, a session headline ref is
`agent_session:<provider>|<session_id>`. {{if .CLI}}`pdw context '<ref>' --full`{{else}}`context` with `{"ref": "<ref>", "full": true}`{{end}} pages the
neighbouring turns with their whole text. There is no `turns` table and no `turn_index`. **Conclusions live at the end** — read the last assistant turns of
a hit's session before trusting a plan you found in its middle:

```sql
SELECT seq, occurred_at, role, event_type, tool_name, left(text, 800) AS text
FROM marts_ai_conversations.events
WHERE source = 'codex' AND session_id = '<session_id>' AND role = 'assistant'
ORDER BY seq DESC LIMIT 5;
```

## The relations

- `marts_ai_conversations.sessions` — one row per session: `source`, `session_id`,
  `account`, `device`, `title`, `cwd`, `git_branch`, `git_commit`, `repo_url`, `model`,
  `cli_version`, `entrypoint`, `first_prompt`, `started_at`, `ended_at`, `event_count`,
  token sums, plus `bot_id` and `bot_slug` when the session belongs to an Intelligence bot.
  `first_prompt` and `title` are the cheapest way to skim many sessions.
  It reads a stored roll-up kept current on every ingest, so a broad scan is cheap;
  prefer it to grouping `marts_ai_conversations.events` yourself.
- `marts_ai_conversations.bot_turns` — one row per Intelligence bot execution turn
  (`bot_turn_id`, `bot_id`, `bot_slug`, `thread_id`, `routine_id`, `turn_kind`, `model`,
  `runtime`, `host`, `agent_id`, `container_id`) joined to its matched PDW session
  (`session_source`, `session_id`, `match_method`, `has_pdw_session`). Use this when a
  warm Paseo session spans multiple bot turns.
- `marts_ai_conversations.bot_session_coverage` — per-bot count of `bot_turns` vs
  matched PDW sessions (`never_started_turns` separates failed/canceled turns that never
  started an agent), flagging any other finished turn older than 2 hours without a session.
- `marts_ai_conversations.bot_channel_messages` — Channels, where Zach and the bots talk by
  topic: one row per post with its channel, topic, `sender_type` (`owner` is Zach, `bot`,
  `system`), `sender_name`, `turn_id`, `body`, `refs` and `reactions`. What a bot said in a
  turn that a topic started is here, not in `base_intelligence.bot_messages`.
- `marts_ai_conversations.bot_channel_topics` — one row per topic: `status` (`open`,
  `waiting_owner`, `resolved`), `decision_summary`, `owner_bot_slug`, `waiting_since`,
  `message_count`, `owner_unread_count`.
- `marts_ai_conversations.events` — one row per turn or tool call: `seq`, `occurred_at`,
  `role`, `event_type`, `subtype`, `text`, `tool_name`, `tool_input_json`,
  `tool_result_json`, `is_sidechain`, `raw_json`, per-event token counts.
- `base_claude_code.events`, `base_codex.events`, `base_claude_desktop.events`, `base_claude_duet.events`,
  `base_chatgpt.events`, `base_openclaw.events`, `base_pi.events`, `base_muse_code.events`,
  `base_argon.events`, `base_muse.events`, `base_intelligence.events` —
  the raw per-provider streams the mart unions (`base_intelligence.bots`,
  `base_intelligence.bot_turns`, `base_intelligence.bot_messages` hold the Intelligence
  bot metadata and thread messages; the sources topic names the raw Channels tables).

`entrypoint` separates interactive from automated work: `cli` and `codex-tui` are Zach at
a keyboard; `codex_exec` and OpenClaw's entrypoints are scheduled or fleet-driven.
`sdk-cli` also launches sessions Zach types into, so it is not sufficient automation
evidence by itself. `chatgpt` sessions have no entrypoint and `claude_desktop` `device`
values are opaque; read nothing into either.

**Claude Duet** uses `source = 'claude_duet'`. For `event_type = 'channel_message'`,
`session_id` is the channel, `event_uuid` the message and `parent_uuid` the thread
root (itself on a root). Use `self,background` for the owner's conversation and add
`direct` for other human participants. Context pages the channel. Standalone sessions
use the provider session ID. For work behind a channel, join
`base_claude_duet.sessions` on `channel_id` and read those session IDs in the event
mart. Wakes and posting tools stay there to avoid duplicate search hits.
`base_claude_duet.routines` holds scheduled routines (runs: `sessions.routine_id`),
`marts_ai_conversations.duet_subagents` who did sub-agent work, and
`base_claude_duet.versions` every version of routine and channel instructions, memory
notes, documents and artifacts (`kind`; newest `recorded_at` is current). Files are in
`marts_files.attachments`. Thinking is `subtype = 'thinking'`, role `meta`.

**Muse** (Meta's hosted personal agent) writes its own background loops — self-improvement,
the hourly feed, cron and verification workers — on the same user channel Zach types
into, so its rows are normalized differently: `role = 'user'` only for words Zach typed,
every loop prompt is `role = 'system'` with the loop's name in `subtype`
(`runtime.self_improvement`, `runtime.feed`, `scheduler.cron`, ...), and `entrypoint` is
the loop that opened the session — a loop session has no typed prompt, so its timeline
row is titled for the loop (`Muse self-improvement run`, `Muse subagent`, ...). Subagents are `is_sidechain = 1` with the parent's
session id in `parent_uuid`. `subtype = 'compaction'` rows carry Muse's own running
summary of a long chat. Its reasoning is kept in `raw_json` only. The agent's memory,
goal pages and generated files are `base_muse.files` (topic `sources`).
Since 2026-12-22 no Muse transcripts arrive. The main chat's messages still do, about a day late,
from a copy Muse makes (`entrypoint = 'conversation_copy'`, its own session, no tool calls); its
feed, self-improvement and scheduled sessions do not, so their absence is not evidence.

**Muse Code** (source `muse_code`) is the Muse models' local coding CLI, a different tool
from Muse. A user row is what Zach typed, without the harness instructions. A tool row
holds a whole parallel batch: `tool_input_json` is `{"tool_calls": [...]}`, the result row's
`text` joins every output, and both rows share `turn_id`. Tokens are on `meta` rows
(`event_type = 'model_completed'`). Subagent sessions are `is_sidechain = 1` and
`entrypoint = 'subagent'`, with the parent session id in `parent_uuid`.

**Argon** (source `argon`) is Google's Antigravity CLI (`agy`) running Gemini 4 Argon. User
rows extract `<USER_REQUEST>` without the harness preamble. `PLANNER_RESPONSE` rows carry
assistant replies, tool calls (`run_command`, `view_file`, ...) and token usage; `GENERIC`
rows are `tool_result` outputs; `CHECKPOINT` rows are `subtype = 'compaction'` summaries.
Subagent sessions are `is_sidechain = 1` and `entrypoint = 'subagent'`, with the parent
session id in `parent_uuid`. A session copied out of an Intelligence V2 run has
`session_id = 'intelligence-run-<run id>-<agy session id>'` and `entrypoint =
'intelligence_run'`: the guest agent's own account, never Zach's words (`background`), with
no title, cwd or parent taken from a native session.

## Pairing tool calls with results

A tool *call* and its *result* are separate rows: the assistant row carries `tool_name` +
`tool_input_json`, and the result arrives on the **following** `role = 'tool'` row's
`tool_result_json` with an empty `tool_name`. Pair them with
`lead(tool_result_json) OVER (PARTITION BY source, session_id ORDER BY seq)`, coalesced
with the same row's value because some providers fill both. Absent values are empty
strings, not NULL (`tool_name <> ''`). All three JSON columns are `text`; cast before `->>`.
Codex and Claude Code stamp the call id in `turn_id` on both rows; pair by it there, because
parallel calls are not adjacent (a Claude Code call before 2026-10-25 has it only in
`raw_json`). `is_sidechain = 1` marks subagent turns: include them when auditing what
an agent did, exclude them when reconstructing the human-visible conversation.

**Codex runs nearly every tool through one custom tool**, so its `tool_name` is mostly
`exec` (or `apply_patch`), not the tool it ran. The `exec` call's `tool_input_json` is
`{"input": <the JS script>, "tools": [inner tools called, e.g. "exec_command",
"mcp__skills__skill_read"], "commands": [each shell cmd literal]}`; `apply_patch` carries
`{"input", "files"}`. The result row's `tool_result_json` is `{"output", "exit_codes",
"truncated"}`. Hosted calls are `web_search`, `tool_search`, `image_generation`. A search by
`tool_name` alone misses Codex: look inside `tools` or `commands` too.

```sql
-- How does the fleet actually call a tool? Real arguments beat a description.
SELECT source, tool_name, left(tool_input_json, 400) AS args, occurred_at
FROM marts_ai_conversations.events
WHERE tool_name ILIKE '%skill_write%'
   OR (source = 'codex' AND tool_name = 'exec' AND tool_input_json ILIKE '%skill_write%')
ORDER BY occurred_at DESC LIMIT 25;

-- Codex calls into the skills connection, as an inner MCP tool or a shell command.
SELECT c.session_id, c.occurred_at, c.tool_input_json::jsonb -> 'tools' AS tools,
       r.tool_result_json::jsonb -> 'exit_codes' AS exit_codes
FROM marts_ai_conversations.events c
LEFT JOIN marts_ai_conversations.events r
  ON r.source = c.source AND r.session_id = c.session_id
 AND r.turn_id = c.turn_id AND r.role = 'tool'
WHERE c.source = 'codex' AND c.tool_name = 'exec'
  AND c.occurred_at >= now() - interval '30 days'
  AND (EXISTS (SELECT 1 FROM jsonb_array_elements_text(c.tool_input_json::jsonb -> 'tools') t
               WHERE t ILIKE '%skill%')
    OR EXISTS (SELECT 1 FROM jsonb_array_elements_text(c.tool_input_json::jsonb -> 'commands') cmd
               WHERE cmd LIKE '%pdw call skills\_\_%'))
ORDER BY c.occurred_at DESC LIMIT 25;

-- What work happened in a repo, or on a machine?
SELECT source, device, session_id, title, started_at, event_count, output_tokens
FROM marts_ai_conversations.sessions
WHERE repo_url ILIKE '%personal-data-warehouse%'
ORDER BY started_at DESC LIMIT 30;
```

The same MCP tool appears under several spellings across providers (bare, `mcp__…__`
namespaced, UUID-prefixed, app-prefixed): match with `ILIKE '%name%'` and group the
variants yourself, or you will undercount. When scanning results for failures, match
structured markers (`SQLSTATE`, `is_error":true`, `command not found`) rather than the
word "error", which appears constantly in ordinary content.

## What search can and cannot find

Payment card numbers and labelled security codes are masked before conversation
storage, including raw JSON and uploaded transcript batches. So are credentials:
database/service URL passwords, Slack `xox…` tokens, GitHub tokens, OpenAI and
Anthropic `sk-` keys, AWS secret keys next to an access key id, PEM private keys,
PDW token and approval-token secrets, Intelligence V2 run, gateway, agent approval,
claim and read-only SQL tokens (labelled or not), `Bearer` tokens, and values
labelled `password`, `secret`, `client_secret`, `api_key` or `token`, and the secret part of
1Password share links. Each becomes `[REDACTED:<kind>:<hash6>]`, the
first six hex of its SHA-256, so one leaked value matches across rows of
`marts_ai_conversations.events` without being stored. US Social Security numbers and ITINs
become `[REDACTED:us_tax_id]`, with no hash. Do not put secrets in tool calls or outputs: original host
transcripts are separate copies, and masking does not mean a leaked value was never
saved. **Rotation, not masking, is the fix for a leaked secret.**

The search document for a session is its title, first prompt, working directory and the
user/assistant turns — **tool calls and tool results are not in it**. A path, command or
error that only appeared in tool output is found in `marts_ai_conversations.events`, not
by search. The flip side: anything you want a future agent to find by search has to
appear in your own reply text.

Sessions with auto-generated titles (workspace-naming prompts, one-line JSON replies)
are wrappers, not real work — skip them. Transcripts contain everything Zach pasted into
an agent, so the warehouse's privacy rules apply to them in full. Token columns exist on
both relations; report `input_tokens`/`output_tokens` separately from `cache_read_tokens`
rather than summing them.
