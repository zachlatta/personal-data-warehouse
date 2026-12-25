# Personal Data Warehouse (PDW) — the agent guide

One warehouse for Zach's mail, chats, calendar, contacts, files, notes, photos, screenshots,
voice transcripts, health, finances and prior agent sessions across providers and machines.
Answer questions about his life from PDW, not from priors, not from a web search, not from a
single-source connector. Built-in writes require human
approval; connected MCP tools may write directly.

Read a topic when your question enters its domain{{if .CLI}} (`pdw readme <topic>`){{else}} (`readme` with `{"topic": "<name>"}`){{end}}; the index is at the end.
Never trust a relation or column name from memory, including one you read here; the
discovery calls below are what is current.

## The workflow: search first, SQL second

1. **Search** for any text, topic, person, phrase, or identifier:
{{if .CLI}}   `pdw search --priority {{.Attention}} '<fewest distinctive words>'`{{else}}   `search` with `{"query": "<fewest distinctive words>", "priorities": {{jsonList (split .Attention)}}}`{{end}}
   Every hit carries `priority`, `ref` and a ready {{if .CLI}}`sql:` line{{else}}`drill_sql`{{end}} that reads its source row.
2. **Read the conversation** around a useful hit — a Gmail hit returns its thread, a Slack
   hit its thread or channel, a chat hit the rest of that chat, an agent turn its
   neighbouring turns:
{{if .CLI}}   `pdw context '<ref>'` (`--full`: whole texts){{else}}   `context` with `{"ref": "<ref>"}` (`before`/`after` default 5, max 50; `full: true` for whole texts){{end}}
   That is the one way to read it. In SQL, `timeline.context(ref, before, after)` is the
   same function; name its columns (`SELECT *` returns the full `search_text`).
3. **Aggregates** (count, sum, `GROUP BY`) go to SQL first; joins and drill-down follow a search, walked
   timeline first: bounded `timeline.events` filtered by priority → `marts_*` (stable
   per-domain read views) or `derived_*` (the modelled facts behind them) → `base_*`
   (raw provider rows, reached from a hit's `source_table`/`source_pk`).
4. **Before any SQL**, confirm every relation's columns:
{{if .CLI}}   `pdw columns <schema.relation>` — and `pdw schema` only to find a relation you do not know.{{else}}   `describe_table` with `{"relation": "<schema.relation>"}` — and `schema_overview` only to find a relation you do not know.{{end}}

Do not open with schema discovery because SQL may be useful later; do not `ILIKE` a raw
`base_*` body column (it times out; the SQL tool warns); after a 42703/42P01 read the
server's hint rather than guessing a second name. `marts_ops.agent_usage` measures whether this is followed.

## Command map

{{if .CLI -}}
| You want | Run |
| --- | --- |
| The brief, this full guide, or one topic | `pdw readme [full\|topic]` (bare `pdw` prints the brief) |
| Search every source | `pdw search [--priority TIERS] [--source NAMES] [--since DATE] [--mode hybrid\|keyword\|exact] [-n N] [--full] '<terms>'` (one line per hit; `--full` for long previews) |
| The conversation around a hit | `pdw context '<ref>' [--before N] [--after N]` |
| Read-only SQL | `pdw sql -q '<why>' '<SQL>'` (CSV by default; `--output json\|nd-json`; multi-line SQL: `--file q.sql` or stdin) |
| One relation's exact columns | `pdw columns <schema.relation>` |
| Every relation with row estimates, or one schema / layer | `pdw schema [marts_finance\|marts\|base_]` |
| Other tools | `pdw list [connection]`, `pdw describe <connection\|tool>`, `pdw call <tool> --data '<json>'` (`get_object --save <path>` downloads and converts HEIC); built-ins: plain JSON object (no MCP content array); `--output text` prints it |
| A local uploader or credential publisher | `pdw ingest <source>`, `pdw slack\|chatgpt\|whoop\|hn publish-session` (topic `ingest`) |
| Setup and upkeep | `pdw login`, `pdw config show`, `pdw version`, `pdw update --check` |

Commands agents invent that do not exist: `pdw query`, `pdw schema_overview`,
`pdw describe_table`, `pdw call sql|query|search|context|schema_overview|describe_table` (refused
with the real command). Pass a
real `-q` intent; the SQL tool logs it server-side. Shape hints go to stderr only for the
default CSV output, so `--output json` stays parseable through `2>&1`.
{{- else -}}
| You want | Call |
| --- | --- |
| The brief, this full guide, or one topic | `readme` (`{}`, `{"topic": "full"}` or `{"topic": "<name>"}`) |
| Search every source | `search` `{"query": "...", "priorities": [...], "sources": [...], "since": "YYYY-MM-DD", "mode": "hybrid|keyword|exact", "max_results": N}` |
| The conversation around a hit | `context` `{"ref": "<ref>", "before": 5, "after": 5}` |
| Read-only SQL | `query` `{"queries": [{"question": "<why>", "sql": "<SQL>"}], "format": "csv|json|ndjson"}` |
| One relation's exact columns | `describe_table` `{"relation": "<schema.relation>"}` |
| Every relation with row estimates, or one schema / layer | `schema_overview` `{}` or `{"schema": "marts_finance"}` |
| Bytes of a stored screenshot, photo, attachment, recording or Slack file | `get_object` `{"storage_file_id": "<id>", "inline": true}` (`inline` attaches PNG/JPEG/WebP ≤ 4 MiB) |
| A reviewed write | `propose_mutation_help` `{}`, then `propose_mutation` (topic `mutations`) |
| A push notification to Zach's phone | `notify` |
| Zach's Feed (phone tab, laptop page) | `feed_push`, `feed_stats` (topic `feed`) |
| The `pdw` CLI in your own shell (a sandbox, VM or container) | `cli_authorize`, then run the one-line command it returns; the CLI's token lasts 24 h and reaches the warehouse tools only |

`query` takes an array so several statements can share one call; each needs a `question`,
which is logged as the caller's intent. The same warehouse is reachable from a shell as
the `pdw` CLI (`pdw readme` prints this guide with CLI spellings); local uploaders and
credential publishers exist only there.
{{- end}}

## Search well

Search with the **fewest, most distinctive words the answering record would contain** — a
name, an id, a product, an amount, a subject-line phrase — not the question. Measured on the labeled benchmark, a bare identifier
scores MRR 0.68, a term bag 0.42, a question 0.29, and **adding generic words to
a distinctive anchor hurts** ("Zorbin Hall" ranks first; the same anchor inside
"Zorbin Hall cancelled postponed weather" is not in the top 50). Search an identifier alone. Prefer several short
searches over one long one. On a miss, drop words rather than add them; when the tool
attaches a `hint`, act on it.

- `hybrid` (default) fuses semantic, BM25 and a gated literal leg by rank; `exact` for a
  literal phrase, email address, phone, amount, URL, path or id; `keyword` for BM25 only.
- Scope by `sources` (`gmail`, `slack`, `apple_messages`, `whatsapp`, `calendar`, `drive`,
  `contacts`, `notes`, `photos`, `screen_timelapse`, `voice_memos`/`transcripts`, `agent_session`,
  `finance`, `whoop`, ...; an unknown token errors with the valid list) and `since` when the request
  gives a natural scope. A Drive file id searched with `exact` returns the file itself.
- **Priority is the filter that turns the whole corpus into an answer.** `noise` is most
  of the timeline, so an attention question without a tier filter comes back as
  newsletters. The tiers and when to use each are below.
- On a search timeout, narrow the scope or lower `max_results`; do not retry unchanged.

More in topic `search`.

## Priority tiers

Every `timeline.events` row carries one of five tiers, classified at sync time; the enum
order is the attention order and the same filter works everywhere ({{if .CLI}}`--priority`, `priorities => ARRAY[...]` in SQL{{else}}`priorities`, `priorities => ARRAY[...]` in SQL{{end}}).

| tier | meaning | typical rows |
| --- | --- | --- |
{{range .Tiers}}| `{{.Name}}` | {{.Meaning}} | {{.TypicalRows}} |
{{end}}
| intent | priorities |
| --- | --- |
{{range .Selections}}| {{.Intent}} | {{if .Priorities}}`{{join .Priorities ","}}`{{else}}omit the filter{{end}} — {{.Guidance}} |
{{end}}
`{{.Sentinel.Name}}` is not a sixth tier: it is {{.Sentinel.Meaning}}. If it appears in a
result, an adapter's classification did not run and the answer is wrong, not merely incomplete.

## SQL rules that prevent the recurring failures

- **Columns first, every time.** Undefined-column and undefined-relation errors are the
  fleet's #1 SQL failure and all come from guessed names. Names that keep being guessed
  wrong: `slack.messages` → `base_slack.messages` (time column `message_datetime`);
  `gmail.messages` → `base_gmail.messages` (`from_address`, not `from_email`);
  `google_calendar.events` → `base_google_calendar.events`; `google_contacts.contacts` →
  `base_google_contacts.cards`; `timeline_events` → `timeline.events`;
  `marts.ai_conversation_events` → `marts_ai_conversations.events`.
- **Booleans are `bigint` 0/1** (`is_from_me = 1`, never `= true`).
- **Absence is the epoch, not NULL.** "Never happened" is stored as
  `1970-01-01 00:00:00+00` in nearly every timestamp column (`date_read`, `end_at`,
  `edited_at`, ...), so `MIN()`, `ORDER BY ... ASC` and `IS NULL` are wrong by default on
  `base_*`; the `marts_*` views translate it back to NULL. Bound on the start column.
- JSON columns are `text` on older sources (cast before `->>`) and real `jsonb` on newer
  ones; some address columns are `text[]` (`ILIKE` on them raises — `unnest` first);
  `round(x, 2)` on double precision fails (`round(x::numeric, 2)`).
- **Budget: 60s per statement server-side**, and the SQL tool warns before running a
  pattern-match over a raw `base_*` table. Respond to a timeout by making the query
  cheaper (search functions, `LIMIT`, date bounds), not by retrying.
- `ops.*` sync state is mostly unreadable by the query role; use `marts_ops.*` (topic `ops`).

More in topic `sql`.

## Where things live

| domain | start at |
| --- | --- |
| everything, cross-source | `timeline.events`, `timeline.search_text()`, `timeline.search_text_exact()`, `timeline.context()` |
| mail | `base_gmail.messages` (read `body_markdown_clean`, not `body_text`, which is tracking URLs), `base_gmail.attachments`, `marts_inbox.gmail_threads` |
| chat | `marts_messages.messages` (iMessage + WhatsApp, sender-resolved), `base_slack.messages`, `marts_inbox.slack_items`, `marts_slack.huddles` |
| calendar and contacts | `base_google_calendar.events`; people `marts_contacts.people`, `.person_points` (sources topic); cards `marts_contacts.contacts` |
| files, notes, photos | `base_google_drive.files`, `derived_documents.google_drive_file_texts`, `base_apple_notes.notes`, `marts_photos.photos`, `marts_files.attachments` |
| screens / screenshots | `marts_screen_timelapse.active_screens`, `base_screen_timelapse.screenshots` (periodic Mac & phone); `marts_photos.photos` (phone screenshots) |
| voice and transcripts | `marts_voice_memos.recordings`, `marts_voice_memos.transcript_segments`, `marts_calendar.events_with_voice_memos` |
| health | `marts_health.cycles`, `.sleeps`, `.recoveries`, `.workouts`, `.heart_rate_seconds`, `.rr_intervals`; high-resolution `base_whoop_private.*` |
| finance | `marts_finance.net_worth`, `.transactions`, `.accounts`, `.commitments`, `.tax_lots`, `.position_coverage` |
| X posts and their reach | `base_x.posts`, `base_x.post_metric_snapshots` (count curve), `base_x.post_engagements` (who reposted, quoted) |
| prior agent sessions | `marts_ai_conversations.sessions`, `marts_ai_conversations.events` |
| is the data current | `marts_ops.pipeline_health`, `marts_ops.table_freshness`, `marts_ops.timeline_adapter_health` |

Topic `sources` has the per-domain detail; `agent-sessions`, `finance`, `health` and
`slack` go deeper.

## Absence is not evidence

Check freshness (`marts_ops.pipeline_health`, `marts_ops.slack_conversation_health`) and known
gaps before reporting a negative: Slack huddles carry metadata only (`marts_slack.huddles`);
Plaid banks may hand back only ~90 days (older statements: `base_manual_finance.documents`);
public Slack channels Zach is not in sweep slowly. State the window and freshness.

## Connected MCP servers

Tools named `<connection>__<tool>` call a live upstream MCP server, not the warehouse, and may
write directly without PDW mutation review. {{if .CLI}}`pdw list` names them and `pdw call`
invokes them.{{else}}`connections` lists them with schemas and `connection_call` invokes one.{{end}} Configure on `/connections`; see topic `connections`.

## Writes

Built-in mutation tools queue a request for human review (`approval_url`) rather than writing
directly: {{if .CLI}}`pdw call propose_mutation_help` then `pdw call propose_mutation --data '<json>'`{{else}}`propose_mutation_help` then `propose_mutation`{{end}}
(Gmail, Calendar, Contacts, Slack, Apple Notes, screen timelapse purge, Resideo; topic `mutations`).

{{if .CLI -}}
## Setup

`pdw login` saves URL and token to `~/.config/pdw/config.json` (`PDW_API_URL` / `PDW_SECRET_TOKEN`
override). Leave self-update on (`pdw version`, `pdw update --check`). `pdw ingest <source>` runs
a local uploader: never run it speculatively (topic `ingest`).

{{end -}}
## Topics

{{if .CLI}}`pdw run script.js`{{else}}`run`{{end}} composes dependent warehouse reads in one fresh JavaScript sandbox. Topic `scripts`: API, examples, limits and pilot telemetry.

{{range .Topics}}- `{{.Name}}` — {{.Summary}}
{{end}}
{{if .CLI}}Read one with `pdw readme <topic>`.{{else}}Read one with `readme` and `{"topic": "<name>"}`.{{end}}
