# Personal Data Warehouse App

This is the Go app that fronts the Postgres warehouse. It exposes a tool
registry over two surfaces:

- **MCP** at `/mcp` — the default flow, used by Claude connectors. OAuth-protected.
- **HTTP API** at `/api/tools` — for CLI and script use. Static-bearer protected.

Each tool declares which surfaces it appears on:

- **MCP-only**: `query` — the single read-only SQL operation for an LLM; each bounded result is returned in full.
- **CLI-only**: `sql` — psql-style "give me the whole result" for terminal/script use.
- **Both**: `search`, `schema_overview`, `describe_table`, and the `propose_*`
  mutation tools.

## Environment

Required:

```bash
POSTGRES_DATABASE_URL=...
PDW_QUERY_POSTGRES_URL=postgresql://dedicated_query_login:...@host/database
PDW_SECRET_TOKEN=...
PDW_API_URL=https://your-public-coolify-domain
```

Optional:

```bash
MCP_ADDR=:8080
MCP_MAX_ROWS=100000
MCP_MAX_FIELD_CHARS=4000
MCP_QUERY_TIMEOUT=60s
PDW_OBJECT_STORE_GOOGLE_DRIVE_FOLDER_ID=<drive-folder-id>
PDW_OBJECT_STORE_GOOGLE_TOKEN_JSON_B64=<authorized-user-token-json>
PDW_INGEST_AGENT_SESSIONS_FOLDER_ID=<optional-source-folder-id>
PDW_INGEST_APPLE_MESSAGES_FOLDER_ID=<optional-source-folder-id>
PDW_INGEST_WHATSAPP_FOLDER_ID=<optional-source-folder-id>
PDW_INGEST_VOICE_MEMOS_FOLDER_ID=<optional-source-folder-id>
PDW_INGEST_APPLE_NOTES_FOLDER_ID=<optional-source-folder-id>
PDW_INTELLIGENCE_WATCH_URL=https://monitor.example.com/readyz
```

`PDW_INTELLIGENCE_WATCH_URL` turns on the
[phone alert when Intelligence stops answering](../docs/agents/mutations-and-app/intelligence-watch.md).

Every page sends browser security headers, with no setting to take them off. See
[Page security headers](../docs/agents/mutations-and-app/review-ui-and-mcp-apps.md#page-security-headers).

`MCP_MAX_FIELD_CHARS` bounds text previews and other descriptive tool fields;
the MCP `query` result itself is returned without per-field truncation, up to
`MCP_MAX_ROWS`.

`PDW_SECRET_TOKEN` is the shared secret. It does triple duty: signing key for
the MCP OAuth bearer tokens, the value entered on the OAuth authorize page
during connector setup, and the raw bearer the HTTP API expects in
`Authorization: Bearer <client_name>:<token>`. It must be at least 32
characters; use a high-entropy random value. Rotating it invalidates existing
MCP sessions and any CLI/API clients holding the old token.

Every authenticated request must identify the calling client by name (e.g.
`claude`, `codex`, `hermes`, `claude-cli`) so the per-request log line shows
who's calling. See the HTTP API and Claude Connector sections below.

`MCP_SECRET_TOKEN` is still read as a fallback for one release so existing
deployments keep working — set `PDW_SECRET_TOKEN` and drop the legacy var
when convenient.

The mutation proposal tools and the review UI at `/mutation-review` are always on: the review
UI is the web app (`internal/webapp`, also serving `/timeline` and `/search`), a static SPA over
the same JSON API the phone app uses, authenticated with `PDW_SECRET_TOKEN` like every API client.
The old `PDW_MUTATION_UI_PASSWORD` / `PDW_MUTATION_UI_SESSION_SECRET` /
`PDW_MUTATION_UI_SESSION_TTL_SECONDS` settings are ignored and logged as deprecated.

`PDW_CARD_FRAME_ANCESTORS` (optional) lists the origins, separated by spaces, that may show one
request in a frame at `/mutation-review/requests/<id>/card`, e.g. `https://chat.example.com`.
Unset, nobody may. See `docs/agents/mutations-and-app.md`.

`PDW_REVIEW_PAGE_ORIGIN` and `PDW_REVIEW_PAGE_REDIRECT_URI` (optional, both or neither) turn on
the `review` sign-in for one web page, which may then show PDW's review app for any mutation
request. The first is the page's exact `https` origin as a browser sends it, e.g.
`https://reviews.example.com`; the second its one return address on that origin, without a query
or fragment, e.g. `https://reviews.example.com/oauth/callback`. Unset, or with a value that is not
exactly that, the sign-in is off and everything else works as before; a wrong value is one error
line in the log at start. See "The review sign-in" in `docs/agents/access-tokens.md`.

Set `PDW_OBJECT_STORE_GOOGLE_DRIVE_FOLDER_ID` and `PDW_OBJECT_STORE_GOOGLE_TOKEN_JSON` (or
`_B64`) to enable object downloads and client upload ingestion. Local uploaders POST signed domain
payloads to `/ingest/...`; the app owns the Drive credential, object keys, `kind` values, and
`pdw_*` tags. Per-source `PDW_INGEST_<SOURCE>_FOLDER_ID` vars are optional and otherwise fall back
to the shared object-store folder.

## Plaid CLI: repair an existing Item

Use `pdw ingest plaid items` to find the existing Item id, then
`pdw ingest plaid update <item-id>` (an unambiguous prefix also works).
This is the single repair path: it renews consent with account selection,
keeps the existing Item and access token, and never exchanges a public token,
deletes an Item, or triggers an all-institution sync. It reports the number of
accounts available; a failed verification or zero accounts returns nonzero.
Use `pdw ingest plaid link` only for genuinely new institutions, not repairs.

Both flows accept `--no-browser`, `--host` (default `127.0.0.1`), and
`--port` (default `0`, an available port). For execution on Porygon and a
browser on Crobat, use `--no-browser --host 127.0.0.1 --port <port>` and tunnel
Crobat's loopback port to Porygon's listener. Open that loopback URL on Crobat.
Desktop web OAuth opens the bank in a popup and works without a redirect URI. A redirect
URI is required for mobile SDK/webview integrations and recommended for mobile web; when
configured in Production it must be registered with Plaid and use HTTPS (HTTP localhost is
allowed only in Sandbox). Never share callback URLs or tokens in chat or logs.
The CLI needs its existing Plaid configuration and warehouse access on the
execution host; no credentials belong in command arguments.

[Plaid update-mode documentation](https://plaid.com/docs/link/update-mode/)
requires the existing access token, no new-product initialization, and
`update.account_selection_enabled: true` for account selection. Account-selection
update mode is not supported for UK/EU institutions; this repair path targets US/CA
Items and must not be used to replace an unsupported Item.

## Run Locally

```bash
cd app
set -a; source ../.env; set +a
export PDW_SECRET_TOKEN=choose-a-random-local-secret-at-least-32-chars
export PDW_API_URL=http://localhost:8080
go run ./cmd/pdw-mcp
```

Endpoints:

```text
http://localhost:8080/mcp           # MCP transport (OAuth-protected)
http://localhost:8080/api/tools     # HTTP API tool list (static-bearer)
http://localhost:8080/api/tools/{name}  # Invoke a tool
```

## Claude Connector Setup

1. Deploy this server at a public HTTPS URL.
2. In Claude, add a custom connector with the MCP URL:

```text
https://your-public-coolify-domain/mcp
```

3. Claude will start the OAuth flow.
4. On the authorization page, enter a **client name** (e.g. `claude`, `claude-laptop`, `claude-work`) — this is what shows up in the server logs for every request the connector makes — and `PDW_SECRET_TOKEN`.

## Coolify

Create a new Dockerfile-based app using this repository.

Use:

```text
Dockerfile path: app/Dockerfile
Exposed port: 8080
```

Set:

```bash
POSTGRES_DATABASE_URL=...
PDW_SECRET_TOKEN=...
PDW_API_URL=https://your-public-coolify-domain
```

`PDW_API_URL` is the app's own public address. The older name `MCP_BASE_URL` is read when
`PDW_API_URL` is unset or blank.

Do not reuse the root `Dockerfile`; that one runs Dagster.

`POSTGRES_DATABASE_URL` is the trusted app writer pool. All warehouse reads use
the separate, unprivileged login in `PDW_QUERY_POSTGRES_URL` and assume
`PDW_QUERY_POSTGRES_ROLE` (default `pdw_query`). The runner refuses privileged
session users or membership in any other role, including superuser sessions.
Provision the login through Python warehouse construction first with
`PDW_QUERY_POSTGRES_LOGIN` (default `pdw_query_login`) and secret
`PDW_QUERY_POSTGRES_PASSWORD` (at least 32 random ASCII characters); set the Go
query URL and verify that login before deploying the Go change. SQL and scripts
both fail closed; there is no temporary superuser mode. See
[`internal/scripts/README.md`](internal/scripts/README.md) for the complete rollout.

## HTTP API

Tools marked CLI-only or "both" are reachable here. The MCP-only `query` tool returns `404 tool_not_found`.

### Auth

```http
Authorization: Bearer <client_name>:<PDW_SECRET_TOKEN>
```

The client name is required (e.g. `codex`, `hermes`, `claude-cli`) — it's
logged on every authenticated request so you can tell connectors apart. A
bare `Bearer <token>` (no name) is rejected with `401`. Names must be 1–64
characters, with no `:` (it separates name from token) and no control
characters.

The OAuth flow at `/oauth/*` is MCP-only; the HTTP API uses the raw shared
secret directly. Tokens are compared in constant time.

The token half may also be an **issued token** (`pdw_<id>_<secret>`) from
`private.app_access_tokens`. `pdw token create --name <client>` mints one;
only the master secret can do that, through the root-only `/api/auth/tokens`.
An issued token dies after its idle limit without use (default 30 days) or at
an optional hard expiry. The MCP `cli_authorize` tool mints a single-use code
that `pdw login --bootstrap` redeems for an `agent` token, which reaches
`/api/tools` only and lives 24 hours by default. The full model is in
[docs/agents/access-tokens.md](../docs/agents/access-tokens.md).

### Endpoints

`GET /api/tools` — list all tools with their JSON Schema input definitions:

```json
{
  "data": [
    {
      "name": "sql",
      "title": "Run SQL",
      "description": "...",
      "input_schema": { "type": "object", "properties": { ... } }
    }
  ]
}
```

A connected MCP server that offers no tools is in `connections_without_tools`
(`name`, `status`, `message`) beside `data`; the key is absent when there is none.
A connected tool whose visibility leaves out the model is not listed, and a connected
tool's result carries no `_meta` but its `ui` part.

`POST /api/tools/{name}` — invoke a tool. Request body is the raw tool input
JSON (same shape MCP uses); response wraps the tool's output in `data`:

```bash
curl -sS https://your-host/api/tools/sql \
  -H "Authorization: Bearer codex:$PDW_SECRET_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"question":"What are three Voice Memo recording IDs?","sql":"SELECT recording_id FROM apple_voice_memos_enrichments LIMIT 3","format":"json"}'
```

```json
{
  "data": {
    "question": "What are three Voice Memo recording IDs?",
    "sql": "SELECT recording_id FROM apple_voice_memos_enrichments LIMIT 3",
    "format": "json",
    "column_names": ["recording_id"],
    "total_rows": 3,
    "rows": [{"recording_id": "..."}, ...]
  }
}
```

### Errors

```json
{ "error": { "code": "tool_not_found", "message": "no tool named foo" } }
```

| Status | Code                 | When                                                                 |
|--------|----------------------|----------------------------------------------------------------------|
| 401    | _(plain text)_       | Missing/invalid `Authorization: Bearer <name>:<token>` header        |
| 404    | `tool_not_found`     | Unknown tool name, or unknown path under `/api`                      |
| 400    | `invalid_input`      | Request body or proposal fails the tool's input validation           |
| 400    | `card_only_tool`     | A connected tool that its server offers to its card, not the model   |
| 405    | `method_not_allowed` | Wrong HTTP method (POST on `/api/tools`, GET on `/api/tools/{name}`) |
| 502    | `tool_error`         | Tool infrastructure failed unexpectedly (e.g. Postgres unreachable)  |
| 500    | `schema_error`       | Server-side schema derivation bug                                    |

**Partial success returns 200.** A `query` call with three statements where
one fails returns `200` with per-statement `error` fields in the body — same
as MCP, where `IsError=true` would still carry the partial results. Inspect
`data.results[].error` to detect this case.

## Tools

There is one SQL operation on each surface. MCP `query` accepts a batch of `{question, sql}` statements and returns every bounded result in full. CLI/HTTP `sql` accepts one statement and returns its full result with a 1,000,000-row safety cap. Neither flow creates cursors or requires follow-up helper tools.

When mutation review is enabled, the server also exposes:

- `propose_mutation` — single entry point that takes `title`, `reason`, `mutations: [...]`,
  and optional `context`. Each entry in `mutations` carries a `type` (e.g. `gmail.send_email`,
  `gmail.archive_threads`, `gmail.modify_thread_labels`, `calendar.update_event`,
  `slack.mark_conversation_read`, or `slack.send_message`) plus that type's payload fields.
  `gmail.modify_thread_labels` accepts exact label display names or Gmail label IDs in
  `add_labels` / `remove_labels`; `create_and_add_labels` explicitly creates missing user labels
  by display name and applies them, while reusing same-name labels on retry. Batching multiple
  mutations into one call groups them under one review request.
- `propose_mutation_help` — tool that returns the catalog of supported mutation
  types with field-by-field descriptions and worked examples. Call this first to see how to
  shape each mutation entry; pass `{"type":"gmail.send_email"}` for one type
  or `{"list_only":true}` for names and summaries.

These tools only create rows in the `upstream_mutation_requests` and `upstream_mutations` tables.
They return an approval URL under `/mutation-review` (the web app, which reviews through
`/api/mutations/*`); the actual Gmail, Calendar, Contacts, or Slack write is still performed later
by the existing approved-mutation worker. Slack mark-read and send-message use the private
xoxc + `d`-cookie web session Zach pastes into `pdw slack publish-session` (a message is posted as Zach,
never as a bot); credentials never enter the proposal payload. A send carries a `client_msg_id`
derived from its mutation id and is looked for in the warehouse and in Slack before every
attempt, so a retry after a lost response cannot post twice; the reviewer can edit its text
through `POST /api/mutations/requests/<id>/mutations/<mutation_id>/edit`.

SQL starting points:

- Gmail: `clean_gmail_inbox`, `gmail_messages`, `gmail_attachments`, `gmail_attachment_enrichments`
- Slack: `clean_slack_inbox`, `slack_messages`, `slack_conversations`, `slack_users`
- Apple Notes: `apple_notes` for latest note state and searchable bodies, `apple_note_revisions`
  for every observed version and tombstone, and `apple_note_attachments` for attachment metadata
- Apple Messages/iMessage/iMessages/SMS/RCS: `apple_messages` for latest message state
  and searchable decoded bodies,
  `apple_message_chats`, `apple_message_handles`, `apple_message_chat_handles`,
  `apple_message_chat_messages`, and `apple_message_attachments`
- Transcripts: `apple_voice_memos_enrichments`, `apple_voice_memos_transcription_runs`,
  `apple_voice_memos_transcript_segments`, `clean_calendar_with_transcripts`,
  `clean_transcripts_no_calendar_match`

General search flow for pdw clients — raw source tables serve structured predicates (keys,
senders, time ranges, joins); **all text search goes through the `timeline.*` functions in SQL** over the
unified timeline document. Raw message/body columns are deliberately not text-indexed:

<!-- BEGIN GENERATED TIMELINE PRIORITY CONTRACT -->
<!-- Generated by scripts/generate_go_warehouse_catalog.py; do not edit by hand. -->

| tier | what it means | typical rows |
| --- | --- | --- |
| `self` | Zach initiated it | his sent mail and messages, his notes, photos and voice memos, his agent sessions and the turns he typed into them, his own calendar events, his workouts, even WHOOP-detected ones, and his card purchases and payments |
| `direct` | a real person reaching him directly | DMs, email addressed to him, voicemails left for him, small group threads, big group chats for the week he takes part in them, a real `<@id>` ping, and replies in a thread of his that are conversation rather than announcements |
| `cc` | real-people activity he is peripheral to | cc'd mail, private team channels he sits in, big group chats he is not taking part in that week, replies under his channel-wide broadcasts, people talking about him in public, and others editing a file he owns |
| `noise` | bulk or automated traffic, including the untargeted public community firehose | newsletters, bots, CI/system notices, auto-created/deleted/declined calendar events, health telemetry, and public community chatter not aimed at him, member or not |
| `background` | the warehouse's own machinery and other people's background work | enrichment runs, mutation workers, contact-card churn, model answers and tool output in agent sessions, orchestrated (orchestrator-spawned) agent sessions, and Drive files other people change |

**Scope selection guide** — use the single `priorities` mechanism; do not add a competing scope flag:

| intent | priorities | why |
| --- | --- | --- |
| attention or correspondence | `self,direct,cc` | Use the three attention tiers to leave out bulk and background traffic. |
| Zach's own acts or words | `self` | Use self for actions Zach took and words he wrote. |
| prior agent conclusions | `self,background` | Include background because model answers and tool output live there while Zach's prompts live in self. |
| notifications, CI, or telemetry | `noise` | Use noise when automated traffic is the subject rather than a distraction. |
| broad topical discovery or uncertain scope | `all tiers (omit the filter)` | Omit the filter and search all tiers when recall matters or the relevant tier is unknown. |

The default scope is **all tiers**; no priorities filter is applied. `unclassified` is not a sixth tier: the fail-loud sentinel and column default, never valid in steady state; its presence is a bug. It describes rows whose adapter classification did not run and is accepted only so an outage can be found.
<!-- END GENERATED TIMELINE PRIORITY CONTRACT -->

- Ranked keyword search (the default): `SELECT * FROM timeline.search_text('offer letter', 50)`
  searches the unified timeline BM25 document and returns
  `(source, subsource, context, who, occurred_at, account, ref, text, score, title,
  source_table, source_pk, priority)` ranked across **every** timeline source (`score` lower / more
  negative = better; `occurred_at` is the same column name as on `timeline.events`). The `text` preview is windowed around the first matched term. A hit
  carries its own drill-down: `source_table`/`source_pk` point straight at the source
  relation; `ref` (`<adapter>:<event_id>`) still joins to `timeline.events` when the
  normalized row is wanted.
- Surrounding conversation: `SELECT * FROM timeline.context(ref, 5, 5)` returns the
  `timeline.events` rows of the conversation the hit belongs to — an email's thread, a Slack
  message's thread or its channel, the rest of an iMessage/WhatsApp chat, the neighbouring
  turns of an agent session — so a hit reads as a conversation without a raw-table
  excursion. Sources that are not conversations return their neighbours in time.
- Literal substring/phrase/id search: `SELECT * FROM timeline.search_text_exact('offer letter', 50)` —
  the same document and hit shape, matched exactly (trigram-indexed, case-insensitive, LIKE
  wildcards treated literally), ordered by recency, with the returned text windowed around the
  first match. Number-format variants of the needle also match (thousands separators both
  ways, phone punctuation stripped), so `1234.56` finds `1,234.56` and `(415) 555-0100`
  finds `+14155550100`. Use this instead of post-filtering `search_text()` output with an
  outer `ILIKE` or scanning raw body columns; needles must be at least 3 characters.
- Both take the same optional args:
  `(query, max_results, sources => ARRAY['slack','gmail'], since => '2026-03-01',
  priorities => ARRAY['self','direct'])`, with `max_results` capped server-side.
  `priorities` scopes the search to the generated contract above and is pushed
  into every scan rather than applied afterwards, so a narrow tier still gets
  a full top-k. Omitting it (or passing an empty array) searches every tier, and
  an unknown token raises listing the valid set. Call `SELECT * FROM timeline.search_text_sources()` to discover
  valid source tokens; familiar aliases (`apple_messages`, `apple_notes`, `voice_memos`,
  `drive`, `contacts`, ...) resolve to the right token, and an unknown token raises listing
  the valid set. Attachment/media enrichments, Drive extracts, transcripts, and other
  detail text are folded into the parent timeline event's `search_text` document;
  agent-session transcripts are indexed per turn (`kind = 'agent_turn'`) so a hit lands on
  the matching turn rather than a whole-session blob. BM25 ranking
  is OR'd, stemmed whole-word matching, so a noisy top-N never proves absence — for "find every
  mention of X" use `search_text_exact()` and vary the needle. New cross-source text is picked
  up by adding it to the relevant timeline adapter's search document.
- A broken search layer is loud: a partially failed fan-out raises a SQL WARNING naming the
  failed sources, and if every source branch fails the call errors instead of returning an
  empty (silently wrong) result set.
- Detailed follow-up: use the timeline hit's `source_table`/`source_pk` to query the canonical
  source tables directly for complete rows, joins, attachments, thread context, etc.
- Tool-level entry point: the `search` tool wraps this contract for callers that don't want to
  write SQL. Its default `hybrid` mode embeds the query through an OpenAI-compatible embeddings
  API (`SEARCH_EMBEDDINGS_BASE_URL`, `SEARCH_EMBEDDINGS_API_KEY`, `SEARCH_EMBEDDINGS_MODEL`,
  `SEARCH_EMBEDDINGS_DIMENSIONS`) and fans BM25, one instructed semantic leg,
  and the short-literal leg over separate pooled Postgres connections. It then calls
  `timeline.search_hybrid_fuse`; `timeline.search_hybrid` remains the compatible direct-SQL
  wrapper over the same helpers. Machine tokens (ids, paths, emails and version-like strings) search
  bounded plain-document chunks through the `derived_search.chunks.text` trigram index instead
  of rechecking multi-megabyte timeline documents. Matching conversation windows and ordinary
  alphabetic names retain full-document exact matching: a window's representative ref is its
  last event, which may not be the event containing the literal. It also
  returns a `hint` on a sentence-shaped query, advising the caller to re-issue with the few
  most distinctive words the answering record would use — measured to recover five of nine
  otherwise-unanswerable benchmark questions — and a second `hint` on a long query with no
  anchor (no name, number or identifier), because adding generic words to a distinctive
  term measurably hurts. Instruction-tuned models can
  prepend `SEARCH_EMBEDDINGS_QUERY_PREFIX` on queries only (write its newline as the two
  characters `\n`: a real newline in an environment value does not survive every deploy
  pipeline, and a truncated instruction retrieves measurably worse). With a prefix set the client embeds
  only the instructed query. The former instructed/raw plus sentence content-word fanout was removed
  after the benchmark grew to 73 live-agent-shaped cases, including source/time/priority scopes: the
  single instructed ANN leg improved offline MRR from 0.342 to 0.361 and found@50 from 55 to 56 before
  the accompanying fusion retune, while removing 50% of ANN scans for term bags and 75% for sentences.
  A verified-hybrid, interleaved in-container A/B on the production host reduced mean warm
  end-to-end latency 32%, p50 17%, and p90 10%, with the maximum flat. When embeddings are not
  configured or `search_hybrid` is not installed (no pgvector), it automatically falls back to
  keyword search and reports a `fallback_reason`. Agent-session-only searches bound the semantic
  pool to 4x the requested depth (40-200 rows); other scopes use a measured 400-800 row pool.
  The semantic leg reads `derived_search.chunk_vectors`, partitioned by adapter with the filter
  columns on the vector row: a partition wholly in scope walks its HNSW graph, a partial slice
  of up to 1M rows is scanned exactly in parallel, and a larger one walks its graph filtered
  (see `docs/agents/search.md`). Modes `keyword` and `exact` force
  `timeline.search_text` / `timeline.search_text_exact` directly. Takes
  `query`, `max_results` (default 20; raise it explicitly for recall work), `sources`, `since`, and `mode`.
  The first-class CLI uses this same tool without JSON quoting: `pdw search --source
  gmail,slack 'offer letter'`. It prints a compact hit list by default; `--output json` returns
  the full machine-readable response. SQL-native workflows can still call
  `timeline.search_text`, `timeline.search_text_exact`, and `timeline.context` through `pdw sql`.

Built-in tools called with `pdw call --output json` return a plain JSON object
(no MCP content array); `--output text` prints it. Connected tools return the MCP
result envelope. An upstream `isError` result exits 1; JSON output writes exactly
one document to stdout and nothing to stderr. Text output includes diagnostics;
argument guidance appears only for argument errors.

### `readme`

The agent guide, MCP-only (the CLI renders the same guide locally as `pdw readme`).
Takes no arguments for the main guide — the search-first workflow, the command map, the
priority tiers, the SQL rules, where each domain lives, what a negative result means —
or `{"topic": "<name>"}` for one deep-dive (`search`, `sql`, `sources`, `agent-sessions`,
`finance`, `health`, `slack`, `mutations`, `ops`). Returns one plain-text block, not JSON.
The server's MCP instructions open by naming it, so it is the first call an agent makes.
Rendered from `internal/guide/`; its tests pin every relation it names to the catalog.

### `query`

The single MCP SQL operation. It executes read-only Postgres SQL and returns every bounded result in full, including long text fields. Each statement must include `question`, a concise plain-English description of the intent; legacy bare SQL arrays are rejected.

```json
{
  "name": "query",
  "input": {
    "queries": [
      {
        "question": "What is the most recent completed Voice Memo transcript?",
        "sql": "SELECT recording_id, transcript FROM marts_voice_memos.recordings WHERE transcription_status = 'completed' ORDER BY recorded_at DESC LIMIT 1"
      }
    ],
    "format": "csv"
  }
}
```

Only read-only statements are allowed: `SELECT`, `WITH`, `SHOW`, and `EXPLAIN`. `format` may be `csv` (default), `json`, or `ndjson`. Each query object produces one result with `question`, `sql`, `column_names`, `total_rows`, and `rows`; errors are per statement. Results over `MCP_MAX_ROWS` are rejected with a clear request to narrow the SQL. No field is silently truncated and no `query_id` cursor is created.

For long transcripts, message bodies, attachment text, or Apple Notes bodies, select the needed row and column directly with a narrow predicate or `LIMIT`. For phrase discovery across large text, start with `search` rather than a raw-table pattern scan.

### `schema_overview`

It also exposes a schema overview MCP tool:

```json
{
  "name": "schema_overview",
  "input": {}
}
```

`schema_overview` returns one text block: a preamble covering the conventions a
caller cannot infer from any column name, then one line per relation grouped by
schema.

```text
-- HOW TO USE THIS: relation names + keys + row counts only. For any other column, call
--   describe_table('gmail.messages')  →  every column with its exact Postgres type.
...
# gmail (4 relations)
  gmail.messages    ~1.2M   31 cols  pk(account,message_id)  time: internal_date
```

Each line carries the relation's planner row estimate, column count, primary
key, and primary event-time column. It deliberately does **not** list columns:
at 108 relations the full catalog was ~61KB, big enough that some clients
spilled it to a file rather than rendering it, and far too big to survive in an
agent's context until the SQL was written. What actually happened was that
callers read it once, lost it, and guessed — 70% of failed warehouse queries in
30 days of transcripts were SQLSTATE 42703 (undefined column). Columns moved to
`describe_table`, which is cheap enough to call per relation, and the overview
now costs ~18KB.

`timeline.events` keeps its columns inline, because every `timeline.search_text*()` result
hands back a ref into it and a second round trip on every search is not worth
the bytes saved.

The `time:` field is curated, not inferred. Where a relation has several
plausible event-time columns and no curated entry, it lists the candidates and
says `(ambiguous — confirm with describe_table)` rather than picking one:
naming the wrong timestamp yields a query that runs, returns rows, and answers
a different question than the caller asked.

### `describe_table`

```json
{
  "name": "describe_table",
  "input": {"relation": "gmail.messages"}
}
```

The authoritative column list for one relation — every column with its exact
`format_type` (`text[]`, `bigint`, `timestamp with time zone`, not
`information_schema`'s "ARRAY"), plus indexes and row estimate:

```text
# whatsapp.messages (~123,456 rows, estimated)
# indexes:
#   btree (account, chat_id, message_id) [primary key]
#   gin (body_text gin_trgm_ops) WHERE (is_deleted = 0)

account (text),chat_id (text),is_from_me (bigint),message_at (timestamp with time zone),...
```

It takes a schema-qualified name, a bare table name (resolved when only one
schema has it), or a database-qualified one (the leading segment is dropped).
Every failure names concrete candidates instead of sending the caller back to
the catalog empty-handed: an ambiguous bare name lists every schema that has
it, an unknown name lists the closest matches, and a known-wrong name
(`slack_channels`) is answered with the right one.

It is registered on both surfaces. `pdw columns <table>` is the CLI spelling
and calls this tool, so both surfaces return byte-identical output.

## CLI: `pdw`

`cmd/pdw-cli` builds the `pdw` command: a small command-line client that
consumes `/api/tools`. It discovers every tool the server exposes at runtime,
so it stays in sync without changes when new tools are added. (The source
directory and release artifacts keep the historical `pdw-cli` name so that
binaries installed before the rename can still self-update — see
[Self-update](#self-update).)

```bash
cd app
go build -o /tmp/pdw ./cmd/pdw-cli

# One-time setup. Stores URL+token in $XDG_CONFIG_HOME/pdw/config.json
# (defaults to ~/.config/pdw/config.json) with mode 0600. A pre-rename
# ~/.config/pdw-cli/config.json is still read as a fallback.
/tmp/pdw login \
  --base-url http://localhost:8080 \
  --token "$(pass show pdw)" \
  --client laptop
# or run without flags for an interactive prompt.

/tmp/pdw                          # the agent guide (same as `pdw readme`); needs no login
/tmp/pdw readme finance           # one guide topic in depth; `pdw readme --help` lists them
/tmp/pdw list                     # name/title/description table
/tmp/pdw list --json              # raw JSON tool list
/tmp/pdw describe sql             # title + description + input JSON Schema
/tmp/pdw search --priority self,direct 'budget approval'   # hybrid search, scoped to attention tiers
/tmp/pdw schema                   # schema_overview: every relation with its row estimate
/tmp/pdw columns base_gmail.messages   # describe_table: columns + types + indexes for one relation
/tmp/pdw sql -q 'Find offer letters' "SELECT * FROM timeline.search_text('offer letter', 50)"
/tmp/pdw sql 'SELECT 1'                  # SQL is the only positional; defaults to CSV + an output-format note
/tmp/pdw sql -q 'What is one?' 'SELECT 1'  # -q says what the statement is meant to answer
/tmp/pdw sql --output json -q 'What time is it?' 'SELECT now()'
/tmp/pdw sql --output nd-json -q 'Which recent Gmail messages exist?' 'SELECT * FROM gmail_messages LIMIT 3'
/tmp/pdw sql --no-timeout -q 'Run a long query' 'SELECT ...'  # wait past the client's 75s cutoff
/tmp/pdw sql -q 'Find calendar transcripts mentioning Vercel' --file query.sql  # SQL from a file
/tmp/pdw sql -q 'Recent Slack messages' < query.sql                            # SQL from stdin
/tmp/pdw config show              # prints config with the token redacted
/tmp/pdw logout                   # removes the config file
```

Running SQL has exactly one path: the `sql` command. The read-only query tool
is named `sql` over the CLI/HTTP API and `query` over MCP, so `pdw call sql`
and `pdw call query` are both rejected with a pointer to `pdw sql`. This
keeps SQL off the JSON-quoting `call` path. `call` is for non-SQL tools only;
`schema_overview`, `describe_table`, `search` and `readme` are likewise refused
there because each has a first-class command. The server stops a statement
after its 60-second budget and `pdw sql` waits 75 seconds, so the server's
error (with its rewrite hint) is what you see; pass `--no-timeout` to wait
indefinitely on a large result download.

The agent guide is part of the binary: bare `pdw` or `pdw readme` prints it
with CLI spellings, `pdw readme <topic>` prints one deep-dive, and the MCP
server exposes the same guide as the `readme` tool with MCP spellings. It is
rendered from `internal/guide/`, whose tests pin every relation it names to
the warehouse catalog and every tier to the priority contract.

Values resolve in this order: **`--flag` > environment variable > config
file > default**. Env vars (`PDW_API_URL`, `PDW_SECRET_TOKEN`,
`PDW_CLIENT_NAME`) and flags (`--base-url`, `--token`, `--client`) still
work for one-off invocations, scripts, and CI. Server errors surface as
non-zero exits with the structured `code`/`message`/`http <status>`
envelope on stderr.

### Self-update

`pdw update` replaces the running binary with the latest GitHub release
from `zachlatta/personal-data-warehouse`, fetched through the warehouse app's
release proxy (`/cli/release/latest`, `/cli/release/download/<tag>/<asset>`;
see `app/internal/clirelease`) and verified against `SHA256SUMS`. It reads from
the same app as every other command (`--base-url` > `PDW_API_URL` > saved
config > the default app) and never talks to GitHub itself, because GitHub's
API refuses many datacenter and agent-sandbox IPs. Release artifacts keep the historical `pdw-cli` name (the
asset `pdw-cli_<version>_<os>_<arch>.tar.gz` packs a single `pdw-cli` file,
and tags are `pdw-cli/v*`) so that binaries installed before the `pdw-cli` →
`pdw` rename can still self-update; `pdw update` writes the new binary back to
whatever path the running binary occupies, so it keeps the `pdw` name on disk.
Releases are produced automatically by `.github/workflows/pdw-cli-release.yml`:

- **Every push to `main`** that touches any file under `app/**` builds binaries
  for `linux/amd64`, `linux/arm64`, `linux/arm` (`GOARM=7`), `darwin/amd64`,
  `darwin/arm64` and
  publishes a release tagged `pdw-cli/v0.0.<commit-count>-sha.<short-sha>`.
  The commit count is monotonic, so `pdw update` always sees newer
  builds without waiting for a manual tag.
- **`pdw-cli/v*` git tags** publish a release tagged with the version you
  pushed (e.g. `pdw-cli/v0.1.0`).
- Each release is force-marked `--latest` so it shows up at
  `/releases/latest` even though the `-sha.<short>` suffix would normally
  be classified as a semver pre-release.
- Pull requests just run tests + build to check the matrix; they never
  publish.

```bash
pdw version        # prints the build version baked in via -ldflags
pdw update --check # report whether a newer release exists
pdw update         # download, verify SHA256, try it once, atomically replace this binary
pdw update --force # reinstall even if already on the latest version
```

The test suite drives it end to end by pointing `--base-url` at the real
proxy in front of a fake GitHub.

#### The trial run

The checksum proves the download, not that the program starts. So before the
rename, the updater runs the new file itself, once, as `<temp file> version`. It
must exit 0 within 20 seconds, and the first line it prints must be the release's
version. If not, the installed binary is not touched, the temp file is removed,
and `pdw update` says why and exits 1. **The first line of `pdw version` is
therefore a contract**: a release that prints anything else there is refused by
every device.

- The trial cannot start an update or touch settings. `version` is answered
  before pdw reads its config, its stamp or the network, and the run gets an
  environment with no home, URL or token. It has its own process group, which is
  killed as a whole at the time limit.
- The temp file sits beside the target, so it has the mount, owner and security
  label the installed file will have. If the system will not run it there, the
  installed binary decides. If that one does run (a rule about file names), the
  new binary is tried under the real name and the old file is put back when it
  fails. The old file is kept aside as a hard link, or as a copy with the same
  bytes and mode where the filesystem has no hard links. If the installed binary
  cannot run there either (a `noexec` mount), nothing working is at risk: the
  release is installed, with a warning that it was not tried.
- **The updater that is already installed does the update.** The first update to
  a release that has this check is made by the older updater, without it.

#### Background auto-update

You rarely need to run `pdw update` by hand: every invocation also kicks off a
throttled background self-update. On each run `pdw` checks a stamp file next to
its config (`$XDG_CONFIG_HOME/pdw/auto-update.json`); if more than five minutes
have passed since the last attempt, it records a fresh stamp and spawns a
detached copy of itself running the hidden `__auto-update` worker, which does
the same download-verify-try-replace as `pdw update`. The foreground command never
blocks on it and never fails because of it — the refreshed binary is simply
picked up on the next invocation. The five-minute debounce means a burst of
calls (e.g. an agent firing many queries) costs at most one release check.

The worker outlives the command that started it, but not a supervisor that kills
the command's whole control group, which systemd does by default as soon as a
unit's main process exits. So the uploader wrappers (`bin/*-upload-*`) check for
updates in the `pdw ingest` that starts a run, never in the `pdw heartbeat` that
ends it: `pdw_post_heartbeat` sets `PDW_NO_AUTO_UPDATE=1` for that one call. The
systemd unit also sets `ExitType=cgroup`, so a run whose ingest fails at once
still waits for the updater it started. Anything else that runs `pdw` as the last
step of a systemd service needs one or the other.

A release this machine refused (damaged download or failed trial) is noted in
`update-refused.json` beside the stamp. The worker tries that release again after
1, 2, 4 and 8 hours, then leaves it alone; the next release is tried at the next
check, and `pdw update` always tries. `pdw update --check` prints the reason on
the device. The worker also posts it to `/ingest/heartbeat` as pipeline
`pdw_update`, device `<host>:<path of the binary>`, at each attempt and then once
a day, and posts a success when the device recovers. That makes the
`uploader_heartbeats` row of `marts_ops.pipeline_health` (and `/pipelines`) read
`failing`, with the reason in `last_error`. The sixth report in a row, on the
second day, also sends the push alert every failing uploader sends. The report
uses the same URL and token as `pdw heartbeat`, including the uploaders' `.env`.
Heartbeats are signed with the ingest key, so a machine that holds only an issued
CLI token cannot post one: there the refusal shows only in `pdw update --check`.

Auto-update is skipped for local `dev` builds (so a hand-built binary is never
clobbered), for the `update`/`version`/`help` commands, and whenever
`PDW_NO_AUTO_UPDATE=1` (or `true`/`yes`/`on`) is set.

## Verify

```bash
cd app
go test ./...
go build -o /tmp/pdw-mcp ./cmd/pdw-mcp
go build -o /tmp/pdw ./cmd/pdw-cli
```

To verify against the real Postgres URL from the repository `.env`:

```bash
set -a; source ../.env; set +a
go test ./internal/query -run TestPostgresRunnerUsesRealPostgresDatabaseURL -count=1
```
