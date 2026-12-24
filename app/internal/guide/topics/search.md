# Search

Search is one hybrid path over `timeline.events`: BM25 keyword retrieval, semantic
retrieval (one ANN leg per query representation) and a gated literal-substring leg, fused
by reciprocal rank. {{if .CLI}}`pdw search`{{else}}The `search` tool{{end}} is the only entry point that runs all of it; the SQL
functions below are the pieces an SQL-native workflow can call on its own.

## Query shape decides the result

Measured on the labeled benchmark (68 cases, hybrid, depth 50): a bare identifier scores
MRR 0.68 (hit@10 19/20), a term bag 0.42, a sentence-shaped question 0.29. Inside the
term-bag stratum, **adding generic words to a distinctive anchor hurts** — "Mt Foolery" #1
against "Mt Foolery cancelled postponed weather" absent from the top 50; "Sunbeam
Marrakesh" #5 against "customs duty charged to receive package shirt Sunbeam" #41. The
queries that miss are the ones with no name, number or identifier in them.

So: anchor on a name, a product, an amount, an id or a subject-line phrase; search an
identifier **alone**; rewrite a question into the words the answering record would use
("how long our money lasts" → "runway burn rate months cash remaining"); prefer several
short searches over one long one; on a miss drop words, never add. The tool attaches a
`hint` to a sentence-shaped query and to a long query with no anchor — re-issue rather
than paging deeper.

## Modes

- `hybrid` (default): semantic + keyword + literal. Falls back to keyword with an explicit
  `fallback_reason` when embeddings or pgvector are unavailable.
- `exact`: case-insensitive literal substring, recency-ordered. Use it for an email
  address, phone number, amount, URL, path, file id or error string. Number-format
  variants match (`1234.56` finds `1,234.56`; phone punctuation is ignored). A Google
  Drive file id searched this way returns the file itself, not only the mail about it.
  For dozens of identifiers, use one {{if .CLI}}`pdw sql` (`WHERE x = ANY(ARRAY[...])` on the relevant marts/base table) or one `pdw run` script; keep at most 4 pdw calls in flight.{{else}}`query` (`WHERE x = ANY(ARRAY[...])` on the relevant marts/base table) or one `run` script; keep at most 4 PDW calls in flight.{{end}}
- `keyword`: BM25 only, for when you specifically want lexical ranking.

## Scoping

- `priorities` — the attention tiers (`{{.Attention}}` for correspondence, `self` for
  Zach's own words, `self,background` for prior agent conclusions, `noise` when automation
  is the subject). Omit it for broad discovery. An unknown tier errors with the valid list.
- `sources` — aliases are accepted: `gmail`/`email`, `slack`, `apple_messages`/`imessages`,
  `whatsapp`, `calendar`, `drive`/`gdrive`, `contacts`, `notes`, `photos`,
  `voice_memos`/`transcripts`, `agent_session`/`agent_sessions`, `finance`, `whoop`,
  `slack_files`, `mutations`, `muse_file`. An unknown token errors with the valid set.
- `since` — a lower bound on event time: a date (`2026-03-01`) or a trailing window (`7d`, `12h`, `2w`). It is also the lever that makes
  a scoped Google Drive search cheap: Drive documents are multi-megabyte and scoring 50
  of them costs seconds. **On a broad search it is the opposite**: a window of a few days
  on common words makes the ranked scan walk past every older match, and it times out
  (0.46s unscoped against past 60s with three days, 2026-10-10). Pair a recent `since`
  with `sources` or `priorities`, or use distinctive words; for "what happened this
  week" read `timeline.events` by `occurred_at` instead of searching.
- `max_results` — default 20. Raise it for recall work only; a scoped search pays per
  returned row.

## Reading a hit

Every hit carries `priority`, `ref`, `source_table`, `source_pk` and `drill_sql`.

Untargeted public community Slack chatter is `noise`, regardless of channel membership:
the public firehose is outside the attention scope. Private channels/group DMs, public
name mentions and replies under his broadcasts follow the `cc`/`direct` rules.
Bots and system notices are `noise`; empty attachment shells are `background`.
Automated agent prompts are `background`, even on the user channel.
`marts_ops.timeline_priority_correctness` measures a labeled regression sample per audited
adapter: at least 90% must match; missing events count as errors. It is a small blind
hash sample with tier strata, not a corpus-wide accuracy guarantee. Labels are private;
unpublished, unmeasured, incomplete or stale evidence fails C2.

`source_table` is the catalog's logical id (`gmail_messages`, `slack_messages`), not a
relation name, so do not build the drill-down by hand: {{if .CLI}}the `sql:` line under each hit{{else}}`drill_sql`{{end}} is
the ready statement that reads the authoritative row (one row per column, payloads dropped,
values capped). Usually the better hop is the conversation, read with {{if .CLI}}`pdw context '<ref>'`
(`--full` for each event's whole text){{else}}the `context` tool, `{"ref": "<ref>"}` (`"full": true` for each event's whole text){{end}}.

It returns the hit's REAL conversation, chosen per
source: a Gmail hit returns its thread, a Slack hit its thread when it is a reply or a
parent with replies and otherwise the messages around it in that conversation, an
iMessage or WhatsApp hit the rest of that chat, an agent turn the neighbouring turns of
its session. Everything else returns the neighbouring events in time of the same
`(source, context)` stream. It is bounded at 50 a side and costs ~200ms in production.

## The SQL functions

```sql
SELECT * FROM timeline.search_text('budget approval', 20, priorities => ARRAY['self','direct']);
SELECT * FROM timeline.search_text_exact('invoice 4831', 20, sources => ARRAY['gmail']);
SELECT * FROM timeline.search_text('offer letter', 20, since => '2026-01-01');
```

The named parameters are exactly `max_results`, `sources`, `since` and `priorities`; any
other name raises. Hits carry `occurred_at` and a `text` preview windowed around the
first matched term (`timeline.events` uses the same `occurred_at`, and `snippet` for the preview).
`timeline.search_hybrid` exists in the schema but is **not callable from plain SQL** — it
takes a precomputed query embedding only the app can produce (calling it with text fails
with 42883). Hybrid retrieval from SQL does not exist; use {{if .CLI}}`pdw search`{{else}}the `search` tool{{end}}.

## What a miss means

- A zero-result response says how to recover (drop words, widen tiers, try `exact`).
  A partial search-layer failure is a warning in the response; a total one is an error.
  An empty result is never a broken search layer in disguise.
- `ERROR: invalid page index at block N (SQLSTATE XX001)` means a BM25 index was left
  corrupt by a Postgres crash. It is not a query problem: report it and check
  `marts_ops.search_health` component `bm25_indexes`.
- Slow cold searches on a quiet host are usually a cache question, not a query one:
  `marts_ops.search_health` rows `cache_residency` (share of the working set in shared
  buffers), `timeline_heap_residency` (the timeline heap a keyword search reads) and
  `bm25_index_bloat` (live bytes vs file bytes of the BM25 indexes) say so.
- **The search document is not the whole row.** For agent sessions it is the title, the
  first prompt, the working directory and the user/assistant turns — tool calls and tool
  results are not in it. For Slack, WhatsApp and iMessage it is the message plus any
  attachment enrichment text. A path or error that only ever appeared in tool output is
  found in `marts_ai_conversations.events`, not by search.
- A negative from search is bounded by coverage: check `marts_ops.pipeline_health` and
  the source's own health row (topic `ops`) before reporting that something never happened.
