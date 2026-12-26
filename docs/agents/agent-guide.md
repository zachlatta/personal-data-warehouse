# The agent guide: why it is shaped this way, and how agents stumble

The rules for the guide itself (where it lives, its byte caps, what its tests enforce) are
in [AGENTS.md](../../AGENTS.md#the-agent-guide). This file keeps the measurements behind
them, and how failed agent calls are found and fixed.

## Why the brief is the default

Measured over twelve real sessions on
2026-09-22, the skill plus the full guide cost 25–45 KB before the first data call
whatever the question was — a one-line phone-number lookup paid eight times its own
answer in preamble — which is why the default is the brief. The same audit added
`pdw context <ref>` (the first-class spelling of `timeline.context()`, naming its columns:
`SELECT *` there returned `metadata` and the full `search_text` of every row, 3.8 KB
against 0.5 KB for the three columns anyone reads, and it was used a quarter as often as
search because the ref had to be quoted inside a quoted statement), a one-line-per-hit
search output (`--full` for the old previews, `-n 10` default, an unknown flag anywhere
is an error rather than query text), and on MCP `connections` + `connection_call` in
place of a flat listing of every connected upstream tool: that list was 196 tools /
153 KB (~38k tokens) of definitions in every MCP session, 142 KB of it proxied, and the
sessions paying it almost never called one (the flat listing is gone, not switchable;
`pdw list` / `pdw call` are unchanged). Since 2026-10-01 `context` is a server tool on both
surfaces and `pdw context` calls it, so a hit's conversation is read one way everywhere. The follow-up the same day: search
previews are cleaned after windowing (tracking URLs, markdown-table scaffolding, zero-width
padding — a newsletter hit's whole 800-char preview had been squarespace-mail.com redirect
links); a textless Slack hit (a file, image or canvas post, ~5,000 a week) is labelled at
**read time** in the search service rather than in the adapter's snippet, because the
adapter edit would change its signature and re-walk 46.8M Slack rows for a label; the SQL
tool hints at `body_markdown_clean` when a statement reads `body_text`/`body_html` from
`base_gmail.messages`; `schema_overview` / `pdw schema` take a schema name or layer prefix
so one domain costs one schema instead of the 36 KB whole; and `marts_ops.agent_usage`
pairs a tool result with its call by `turn_id` (Claude Code's `tool_use_id`, now stamped on
result rows too) before falling back to adjacency, and reads a piped CLI search with no
`Search:` header as unknown rather than failed — adjacency alone had lost the result of
26% of pdw search calls and nearly every proxied MCP call, and the header rule had put 29%
of a fortnight's searches in `search_invalid_or_failed_priority`.

## Finding and fixing stumbles

A stumble is an agent's failed call to PDW. This is a measurement: C17 was withdrawn as a
contract. The aim is calls to commands that do not exist near zero, and each week's
top three failure shapes fixed in the guide or the CLI before the next week. The SQL-error
session share (under 10%) is still graded, as part of contract C3.

**The measurement.** The daily `agent_usage` asset reads every PDW call agents made from
their transcripts (`marts_ai_conversations.events`) and writes two things:

- `marts_ops.agent_usage`: the fortnight's rates. A session is a SQL-error session when a
  `pdw sql` / `query` result has its own error: a line beginning
  `pdw sql|columns|schema: ERROR:` (optionally after an exit-code line), or an
  MCP query result with `isError: true`. A result row quoting an error is data.
  Every shell call that ran `pdw sql` is judged, whatever else it ran: a call that searches and
  then runs SQL is one `search`, and its SQL error still counts. So does an error line below a
  quoted cell that `cut` or `head` left open, and one behind a script's own label
  (`orders => pdw sql: ERROR: ...`) when the command captured that output and printed no search
  hits. SQL run by a helper script whose name does not show `pdw sql` is not seen.
  Until 2026-10-28 it matched the bare digits, so a result row holding `42703` counted, and
  42804 (`NOT is_deleted` on an integer flag) did not count at all.
  The search-first share is the C3 timeline-first share: a session's first question call is
  `search`, or SQL that names `timeline.events` / `timeline.search_text[_exact]`. The graded
  share is `right_start_rate`: search-first plus sessions that open on `pdw schema` /
  `pdw columns` (MCP `schema_overview` / `describe_table`), because reading a relation's
  columns before writing SQL is the step the guide teaches; until 2026-11-29 those sessions
  read as wrong starts. Both shares leave out the runs a schedule started, which open at the
  mart they watch by design (155 of 346 first reads in the three days to 2026-11-29 were one
  recurring desk watch's `max(internal_date)` probe). `scheduled_sessions` counts them; they
  stay in `pdw_sessions` and in the SQL-error share. Search-first also leaves out
  `aggregate_first`: graded sessions whose first question, after any schema/columns read, is
  SQL off the timeline with an aggregate in it (`count(`, `sum(`, `max(`, ..., or `GROUP BY`),
  because start-here sends an aggregate to SQL first (2026-12-02; the 0.60 target
  stays, and `status` judges it beside the right start). Only the first statement of that
  call is read: the first `pdw sql` argument after its flags, or the MCP `query`'s `sql`,
  never its `question` or the rest of a shell line. A timeline aggregate is already a
  timeline start. The graded sessions that did not search first, aggregates apart, are counted by
  reason, from the same first question: `no_search_schema_then_timeline` (a schema or columns
  read, then a search or timeline SQL), `no_search_schema_only` (nothing else was asked),
  `no_search_pdw_state` (SQL over `ops.*` / `marts_ops.*` alone, which the timeline does not
  hold), `no_search_other_sql`, `no_search_other_read` (`pdw context`, the Feed, a script) and
  `no_search_invented`. They add up to `no_search_first`; both views show NULL for a row
  last collected before they were counted. A shell call is a PDW call only when its extracted command invokes `pdw`:
  an Argon batch whose sub-agent brief names `pdw sql`, or a Bash description that starts
  with "pdw", ran nothing, and until 2026-12-02 such batches read as `other_read` openers. A run is a schedule's when its opening
  prompt (the first user row that is not a harness preamble) is the "Recurring desk task"
  template, a Paseo schedule's declaration or titled header, an Intelligence "Scheduled task"
  workflow run envelope (schedules moved from Paseo to Intelligence on 2026-12-15), a
  scheduled follow-up agent or a titled watch with its work item and `state.json`; or when
  the same prompt recurs at the same local clock time on three days or weekdays (the
  agent_session adapter's rule); or when the identical prompt (40+ characters) opens four
  sessions in one workspace within a week either side, which is an interval schedule that
  keeps no clock time (`agent_schedule_run_sql` in the timeline module). A helper a run
  starts in its own linked worktree, up to three hours after the run began, is part of the
  same sweep: the feed runs' research helpers get a new brief every run. Any other
  orchestrated worker with its own brief is still graded, though the timeline files it as
  `background`. A session whose only SQL failures are
  statement timeouts (SQLSTATE 57014) is not a SQL-error session; timeouts are
  `sql_timeouts`, because a timeout costs 30-60 s and a guessed column one retry.
  Each provider writes its call and output differently, and the collector has to unwrap all
  of them before the error predicate runs: Codex nests a command's output at
  `payload.item.aggregated_output`, and Argon writes `{"content": "<text>"}`. Left as raw
  JSON, the quoted-cell stripper erased the error line, and until 2026-11-29 both providers
  read 0 SQL-error sessions. A Codex code-mode `exec` wrapper whose commands come from an
  array has `"commands": []`; its commands are the `item_completed` rows after it (with a
  `token_usage_record` between), so the wrapper is skipped rather than counted as a read.
  Three rules keep the denominator to sessions that asked the warehouse something. A Codex `item_completed` row is classified by its `command` only, not the
  output it printed or a message naming a command (a printed skill or README names
  `pdw sql` at a line start without running it). In a shell command only what runs counts:
  quoted arguments, comments and heredocs that hold text are set aside first, so a grep pattern
  or a note that names `pdw` is no call, while `$(pdw ...)`, the script of `sh -c` / `ssh` and a
  heredoc a shell reads still are. So is `pdw` behind a wrapper, a loop keyword or an
  assignment (`timeout 60 pdw ...`, `do pdw ...`, `TZ=UTC pdw ...`). `pdw list` and `pdw describe <connection>__<tool>`
  are connection calls, like MCP `connections`. Tool help (`--help` or `-h` on any subcommand, `pdw` with none,
  `pdw describe <tool>`, MCP `readme`, `propose_mutation_help`), a constant probe
  (`pdw sql 'select 1'`, no relation) and writes (`propose_mutation`,
  `withdraw_mutation`, `record_browser_change`, `notify`, `cli_authorize`, Feed
  push/update/remove/restore/rank/save) are admin calls. Reads stay reads: `get_mutation` and the Feed reads (list, get, history,
  stats, events, on both surfaces) are `other_read`, so opening on one is not search-first.
  The correction raises the search-first share and also the SQL-error share, because the
  removed sessions had made no SQL errors.
  A default search scope was considered and rejected: the weekly search benchmark's paired
  attention leg (`marts_ops.search_benchmark`) loses much of the recall of an all-tier search
  and falls below its MRR floor, and a server-side default would be counted as a priority
  filter the agent never chose. The default stays all tiers; the guidance asks for the scope.
- `marts_ops.agent_top_failures`: one row per ISO week (Monday, UTC) and failure shape,
  ranked by sessions. A shape is the SQLSTATE plus the normalized message (aliases and
  numbers dropped), with the relations the statement read for a missing column or a
  timeout (`42703 column "id" does not exist on base_gmail.messages`). Or it is the `pdw`
  command the CLI does not have (`pdw query`, `pdw call sql`). Or, kind `call_input`, it is
  a `pdw call <connection>__<tool>` or MCP `connection_call` that PDW refused with
  `invalid_input (http 400): unknown field` (`airtable__list_schema unknown field
  "base_id"`); in the week of 2026-11-30 `intelligence__query unknown field "sql"` alone
  was 100 sessions. These are not SQL-error sessions. A top-three shape reads
  `attention`. One that was also top three the week before reads `failing`. Read it on the
  last complete week; no contract grades it.

- `marts_ops.agent_usage_daily`: the same sessions, graded by the same SQL, counted by agent
  source and by the UTC day of the session's first PDW read. It carries no target and no
  status. The fortnight's rates move about a fourteenth of the way to a new level each day, so
  a fix is fully visible there only when every session in the window began after it; this
  view shows it on the first `complete` day. Add up the counts of several days rather than
  averaging their rates, and compare like days: a day holds few sessions.

**A statement the server can put right is put right, and says so.** Most failed statements
name a column or relation that has exactly one right spelling (`ts` for Slack's
`message_datetime`, `id` for a relation's own key), or trip on a type the warehouse stores
differently (an integer flag used as a boolean, JSON held as text, a regex repeat above 255).
`app/internal/query/correct.go` takes the position Postgres itself reports, edits only the
token there, and runs the result through the same read-only validator, login and timeout.
The rules that keep it from answering a different question:

- **Same fact only.** A name is replaced when it differs from a real column only by
  underscores, when it is `id` and the relation has one key, when `synced_at` and
  `ingested_at` stand in for one another (no relation has both), or when `column_synonyms` in
  `warehouse_catalog.json` says the two hold the same fact. An empty list there marks a name
  that looks alike and is a different fact (Slack's `user_name`): it is refused with a hint.
  Close spelling alone is never enough, and a plural is not the same name: `errors` is how
  many there were, not the `error`. `tests/test_sql_corrections.py` holds every synonym to
  the live schema, keeps every base AI-conversation events table in sync with
  `marts_ai_conversations.events`, and refuses a synonym for a column that really exists.
- **One reading only.** Refused: a name that fits two relations in scope, or that the SELECT
  defines itself (`thread_ts AS ts ... WHERE ts`); a relation whose name two layers or two
  sources of the domain share (finance has two `transactions`), or whose schema only shares letters
  with a real one (`base_ai`, `base_gmail`); and a regex repeat whose atom is not plain, such as
  one in an `E''` string or after `\u0041`.
- **Never silent.** The rows come back only to a caller that shows the correction. The MCP
  `query` tool returns `corrections` (each change) and `corrected_sql` ahead of the rows.
  `pdw sql` in CSV prints a `NOTE:` on stderr before the rows, with the changes and the
  corrected SQL, and a second one after them with the changes alone. A CLI newer than its
  server drops the request for corrections and runs the statement as sent. JSON output,
  `2>/dev/null`, `pdw run` and older CLIs could drop the note, so they get the original
  error, with the corrected statement (checked with `EXPLAIN`, not run) in the message.

A corrected statement returned rows, so its session is not a SQL-error session.
`sql_corrected_sessions`, in both views, counts the sessions that needed one. Read the two
together: errors falling while corrections rise means agents still guess and PDW now absorbs
it, and a frequently corrected name still belongs in the brief or a rename.

**The weekly fix.** Read the last complete week:

```sql
SELECT rank, shape, sessions, failed_calls, sources, example, status
FROM marts_ops.agent_top_failures
WHERE week_start = (date_trunc('week', now()) - interval '7 days')::date
ORDER BY rank LIMIT 10;
```

Fix each top-three shape with the smallest change that prevents it, not one that only
recovers from it. The SQL service's hints (`app/internal/query/service.go`) already answer a
missing column with the relation's real columns and a "did you mean". So a second hint helps
the next call, but the session has already failed. A line in the brief (what every session
reads) prevents the first error. A command the CLI does not have is answered by a one-line
redirect (`commandRedirects` in `app/cmd/pdw-cli/run.go`), and since 2026-10-28 that runs
before `--help` handling. Before that, `pdw query --help` printed the global usage and exited
0, and the agent's next call was `pdw query "<sql>"`.

Two things make the top three move week to week:

- **Agents translate MCP tool names.** A Claude Code session with the PDW connector sees
  tools named `query`, `schema_overview` and `describe_table`, and types them as `pdw`
  commands. Zach chose on 2026-10-28 to keep refusing them with the real command rather
  than alias them (C9: one spelling per surface). `pdw tools` is the exception, and no MCP tool
  has that name: it was the most common guess, nearly always with stderr hidden or filtered
  (`pdw tools 2>/dev/null | grep x`), so the redirect went unread. It can only mean `pdw list`,
  so it runs it and names the real commands on stderr, a named connection's own
  (`pdw list acme`, `pdw describe acme__<tool>`). It still counts in `invented_calls`, as
  does the `--help` of any command the CLI does not have.
- **A recurring schedule repeats its mistake every run.** Each run is a fresh agent. Of
  the 255 SQL-error sessions from 2026-10-20 to 2026-10-27, 44% were recurring desk-task
  runs. One hourly task produced 51 `pdw query` sessions in two days. Its prompt did not
  teach the command, so the fix is upstream of the run (the fleet's start-here skill)
  rather than in its README.

**Numbers, measured from production with the 2026-10-28 SQL.**

| window ending 2026-10-28 | PDW sessions | SQL-error sessions | invented calls |
| --- | --- | --- | --- |
| 14 days, old definition | 1,557 | 341 (21.9%) | 269 |
| 14 days, new definition | 1,557 | 344 (22.1%) | 269 |
| 7 days | 1,008 | 254 (25.2%) | 210 |
| 2 days (after the `occurred_at` rename) | 367 | 56 (15.3%) | 63 |

The contract audit on 2026-10-27 read 24.6% and 260 over the fortnight then. The biggest
single fix was the `timeline.events` rename to `occurred_at` (2026-10-25): `column
"occurred_at" does not exist on timeline.events` was 55 sessions in the week of
2026-10-19 and none since. Top shapes by week:

| week of | 1 | 2 | 3 |
| --- | --- | --- | --- |
| 2026-10-19 | `occurred_at` on `timeline.events` (55) | 42804 `NOT` on an integer flag (41) | `pdw connections` (22) |
| 2026-10-26 (2 days) | `pdw query` (50) | `pdw call query` (12) | `pdw call sql` (10) |

Fixed on 2026-10-28: the brief names `pdw query`, `pdw tools` and `pdw connections` as not
commands, and gives the `NOT is_deleted`, `jsonb` `LIKE` and bare-`id` traps. The CLI
redirects `pdw query --help` and `pdw call query --help` instead of printing the usage.

The CLI redirect for `pdw mutation` uses `propose_mutation_help`'s `type` field.
Built-in `pdw call` JSON results are plain objects without an MCP `content` array;
`pdw describe` and the guides state that shape. Upstream `isError` JSON results
remain one document with empty stderr and exit status 1, including through `2>&1`.
