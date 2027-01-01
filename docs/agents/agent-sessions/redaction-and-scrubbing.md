# Payment data, credentials and scrubbing in conversations

Part of [agent-sessions.md](../agent-sessions.md). Start at [AGENTS.md](../../../AGENTS.md).

## Payment data and credentials in conversations

The conversation batch HTTP endpoint redacts payment card data before object
storage. The shared database writer applies the same policy for every AI event
source, including direct backend polls: issuer-qualified, Luhn-valid 13–19 digit
numbers in payment context (including spaced, dashed and JSON-escaped forms)
become `[card ****1234]`; labelled security
codes in the same event become `[redacted]`. This is an intentional exception to
raw fidelity, including `raw_json`. Original host transcripts are separate copies.

Discovery evaluates every complete digit-run start, including overlaps. A
candidate is one contiguous 13–19 digit run or an explicit grouped layout:
`4-4-4-4`, `4-4-4-4-(1..3)`, `4-6-5`, `4-6-4`, `4-4-4-(1..3)`, `4-4-5`,
or `5-5-(5..6)`. Groups may use any mixture of 1–3 spaces/dashes. Runs are
never split; independent identifiers such as `16+2` or `12+4+2` are not joined
by length/checksum alone. A layout-conformant Luhn-valid card wins over any
overlapping interpretation of neighbouring digits as phones, dates or times.
Overlapping valid card readings are masked together. After a confirmed card,
labelled security codes are masked; bare 3–4 digit codes must be standalone
tokens so following date/time/phone prefixes are preserved. Possible codes never
become a retained card suffix.
The shared fixture and fixed-seed corpus in `tests/fixtures/card_redaction_cases.json`
exercise identical generated corpora in Python and Go. The exact-preservation
insertion corpus uses an independent checksum oracle to construct unambiguous
ground truth across formatting and preceding/following numeric contexts;
ambiguous readings have explicit conservative fixtures. Separate checks cover
unfiltered numeric prose, including valid checksums in non-layout groups,
writer storage and existing-row repair.

JSON redaction validates the input and edits sensitive token spans directly.
Untouched numeric lexemes (including large exponents), key order, duplicate
keys, whitespace and Unicode escapes survive byte-for-byte, including nested
JSON strings. Numeric card/code tokens become quoted masks. Unchanged batches
retain their original compressed bytes, and local JSONL scrubs keep every line's
byte length.
Discovery and scan counts traverse decoded JSON string tokens at every nesting
level, including Unicode-encoded backslashes. Counting and masking share the
same token traversal; a raw-byte negative filter must never suppress it.
Committed constructed examples declare a reproducible `synthetic_provenance`
recipe checked by `tests/test_card_fixture_provenance.py`. Use published sandbox
numbers or generate additional examples at test time; never copy live credentials.

The same storage boundaries mask credentials (`credential_redaction.go`, mirrored
in `credential_redaction.py`). Each secret becomes `[REDACTED:<kind>:<hash6>]`, the
first six hex of its SHA-256, so one leaked value stays matchable across rows
without being stored. A tax ID's marker is the one without a hash,
`[REDACTED:us_tax_id]`: nine digits can be guessed back from even a short hash. Kinds, in priority order (an overlapping lower-priority match
is dropped, and a credential owns its digits, so no card mask lands inside one):

| kind | what is masked |
| --- | --- |
| `private_key` | the body of a PEM `-----BEGIN … PRIVATE KEY-----` block (headers kept), or of a truncated one; needs 64+ base64 characters |
| `intelligence_run_token`, `intelligence_gateway_token`, `intelligence_agent_token`, `intelligence_agent_claim`, `intelligence_sql_token` | a whole Intelligence V2 credential, labelled or not: a run (or session) root `irt_`, a gateway bearer `igt_`, an agent approval token `iapt_`, its claim secret `iaptc_` or a read-only SQL token `isql_`, each followed by exactly 43 unpadded URL-safe base64 characters (32 random bytes, so the last is one of `AEIMQUYcgkosw048`), not a run of one repeated character, and standing alone: not preceded by `[A-Za-z0-9_-]` (a JSON escape letter such as `\n` may precede it in cut-off escaped text) and not followed by one, so a prefix inside a longer encoded value, `shirt_size`, a 42- or 44-character run and the bare prefixes stay |
| `pdw_approval_token`, `pdw_approval_claim` | the 64 lowercase hex secret of a PDW mutation approval token `pdwat_<id>_<secret>` or claim secret `pdwac_<id>_<secret>` (the 16-character lowercase base32 public id is kept, as `token_prefix` shows it); the same standalone boundaries, so a bare `pdwat_<id>` label, a 63- or 65-hex secret, an id outside base32 or a glued copy stays |
| `url_password` | the password of a `postgres(ql)`, `mysql`, `mariadb`, `redis(s)`, `amqp(s)`, `mongodb(+srv)` or `http(s)` URL's `user:password@`; not a placeholder, not equal to the user, 6+ characters, and not for an RFC 2606 example host (`example.com`, `*.example`) |
| `pdw_token` | the secret after `pdw_<public-id>_` (the public id is kept) |
| `slack_token` | a whole `xox[abcdepr]-…` token (also `xoxe.xoxp-…`) of 40+ characters with letters and digits (shorter ones are test or documentation fakes) |
| `github_token` | `gh[pousr]_` plus 36+ characters, or `github_pat_` plus 22+, not glued to a preceding word character or `-` |
| `hack_club_cdn_key` | a whole Hack Club CDN API key, `sk_cdn_` plus 16+ lowercase hex characters (so a copy cut short by a title or log truncation is masked too), wherever it appears (alone, in a JSON field, a URL query or a `Bearer` header) |
| `apx_key` | an `apx_` API key: the prefix plus 20+ URL-safe base64 characters holding an upper-case letter, a lower-case letter and a digit, not glued to a preceding encoded character (so `apx_client_configuration_value`, the bare prefix and a pattern for it stay) |
| `openai_key`, `anthropic_key` | `sk-` (`sk-ant-`) plus 20+ characters, not preceded by a word character, `-`, `/` or `.` nor followed by `@` (so `task-`, `desk-`, `sk-learn`, URL slugs and OpenSSH `sk-ssh-…@openssh.com` names stay) |
| `aws_secret_key` | a standalone 40-character mixed-case alphanumeric run (delimited by whitespace, quotes, `=:,;`, `\|` or brackets, so not a slice of a URL path or encoding) in a value that also holds an `AKIA`/`ASIA` access key id (the id is kept) |
| `bearer_token` | the token after `Bearer ` |
| `password`, `secret` | the value after a label ending in `password`, `passwd`, `passphrase`, `secret`, `secret key`, `secret access key`, `client secret`, `private key`, `api key` or `token` and `:` or `=` (or a JSON field with such a key); paging, counter, tracking and public-client labels (`next_page_token`/`nextPageToken`, `max_tokens`, `email_token`, `clientToken`) and file paths (`/etc/passwd:`) are excluded |
| `labelled` | a standalone 24+ character `[A-Za-z0-9_-]` token (either mixed-case + digit, or 32+ character pure hex excluding 40-char SHA-1 and 64-char SHA-256; not a UUID, placeholder, URL, or file path) on the same line within 6 words after a standalone credential label (`api key`, `token`, `secret`, `password`, `access key`, `private key`, …) in prose; same not-secret label exclusions apply |
| `onepassword_share_link` | the secret after the `#` of a `share.1password.com` link, in every form it is written: with `https://`, `http://` or no scheme, URL-encoded once or twice, JSON- or Markdown-escaped. The address up to and including the `#` is kept. A secret is 8+ characters of at least two classes (letters, digits, symbols) and not a placeholder, so `#...`, `#<secret>` and a link without a `#` stay |
| `us_tax_id` | a US Social Security number or ITIN; see [below](#us-personal-tax-ids) |

Every token and labelled value must hold a letter and a digit, be 8+ characters, and
not look like a placeholder (`$VAR`, `<token>`, `{…}`, `***`, `...`, `your…`,
`example`, an `ALL_CAPS_ENV_NAME`, a function call). The Intelligence V2 and PDW
approval kinds are the exception: their complete formats are distinctive, so they need
no label and skip the letter, digit and placeholder-word checks (a random body can
lack a digit or spell `your`); only a body of one repeated character is a placeholder.
A second pass leaves exactly one public stub alone: a `Bearer` or labelled value that is
precisely a kept `pdwat_<id>_` (or `pdwac_<id>_`) followed by its own well-formed
`pdw_approval_token` (or `pdw_approval_claim`) marker, so masking twice changes nothing.
Any other value glued to a marker, an unrelated marker or a bare `[REDACTED:` opening is
still masked. Precision wins over recall: a
short or dictionary-word password, or one after a bare `--password ` flag, is not
masked. The shared corpus `tests/fixtures/credential_redaction_cases.json` pins one
fixture per shape plus the look-alikes that must stay (secrets are assembled from parts
at test time, so the public file holds no token-shaped string); Go and Python build the
same wrapped corpus (plain, JSON, nested JSON, Unicode-escaped) and must produce the
same masked text. Its `distinct` section mints Intelligence V2 and approval credentials
in their real formats from a fixed-seed generator at test time, in every context and
look-alike it lists, and pins the masked bytes of both languages to one digest; the
storage, JSONL repair, compressed-upload and both prefilter tests use the same
generated values. **Masking is not revocation: rotate a leaked secret.**

### US personal tax IDs

`us_tax_id` and `onepassword_share_link` apply to **AI conversations only**: the
agent-session writers and upload batches, the synced Intelligence bot rows (masked when
written; no scrub reads `base_intelligence.bot_messages`), and the agent rows of `timeline.events`
and `derived_search.chunks`. Mail, messages, files, attachments, contacts and money
tables keep these numbers, so callers for other sources pass `conversation=False`,
and every scrub and count below selects conversation tables only.

A number is nine digits in one run, digit by digit, or grouped 3-2-4 with up to three
spaces, tabs, dashes, `+` or their JSON or URL escapes between the groups, or up to 200 of
those or of line breaks where a label names it (text taken from a form); and it must be
issuable: area `000` and `666` and group or serial zeros are never a Social Security
number, area `9xx` is one only with an ITIN group. The well-known example numbers stay.
What makes such a number a tax ID:

- **Dashed 3-2-4** (plain `-`, exactly 3, 2 and 4 digits) needs **no label**, as long as
  it stands alone: not inside a URL, a path, a longer dashed or dotted identifier, an
  ISBN or DOI. It stays when something else is named **directly in front** (or by its JSON
  key): account, case, confirmation, fax, invoice, ISBN, license, order, phone, policy,
  reference, routing, serial, ticket or tracking, with or without "number"; and check,
  customer, employer, member, ZIP and the like only **with** it ("customer no."), because
  those words also stand before a person's own number. A tax label within reach (next
  item) masks it all the same. `tel:` in front does not spare it: chat apps link any
  dashed number that way.
- **Any other grouping** with short gaps needs a label on either side within 400 counted characters:
  `SSN`, `ITIN`, `TIN`, `social security`, `tax ID`, `taxpayer ID`, `W-9`.
- **Groups far apart** (3-2-4 with more than three separators, or a line break, in a gap)
  need a label within 400 as well, but one that names a personal number (listed in the next
  item): columns of a table have this shape too. 200 separators are wider than a printed
  page's line, so a number split across a form's columns or onto the next indented line is
  one number, while a longer gap is not. Digits spread out one by one stay limited to
  three separators: forms print company numbers that way as well.
- **Nine digits in a row** need one within 200 (farther away they are mostly security,
  document and reference numbers), and only one that names a personal number: `SSN`,
  `ITIN`, `TIN`, `social security number`, `taxpayer identification`. `tax ID`, `W-9`
  and a bare `social security` also stand next to company, account and form numbers, so
  they do not count. A number named directly in front as a routing,
  account, employer or similar number stays, as does a ZIP+4 after a state.
- A **JSON field** holding only the number uses the field names around it (within 100
  counted characters; 20 for a JSON number).

Counted characters leave out digits, separators, quotes, backslashes, URL-encoded spaces and existing markers, so masking
one number never moves another in or out of reach, and masking twice changes nothing.

Known limits: nine plain digits with no label, and groups far apart with no label, are **not** masked (nothing tells them from
an order number), nor is a number split by letters, misread by OCR, inside an image, or
encoded (base64, compressed). Employer numbers (EIN, grouped 2-7) are out of scope. An
unlabelled dashed 3-2-4 number that is some other identifier is masked unless one of the
names above stands directly in front of it. To
remove every copy of one known number whatever its form, use the `tax-id` scope below.

What a masked marker still asks of you, by kind: `intelligence_run_token` — revoke
the root in Intelligence or end its run (a run that ends revokes its roots, and revoking
a root revokes every gateway token derived from it); `intelligence_gateway_token` —
revoke the root it was derived from, or the host-scoped gateway token itself;
`intelligence_agent_token` — revoke the agent approval token in Intelligence; `intelligence_agent_claim` — deny the pending
request, or revoke the token it was claimed for; `intelligence_sql_token` — revoke the
read-only SQL token; `pdw_approval_token` — revoke the approval token by its kept id;
`pdw_approval_claim` — deny the pending request, or revoke the token it claimed;
`onepassword_share_link` — delete the link in 1Password, or change the item it shared.
A tax ID cannot be rotated: find where it came from. A
marker's six hex characters identify a value across rows, not which credential it
was; when the kept id or the surrounding turn does not say, revoke every live
credential of that kind from the time of the turn. Rows written before this
coverage are not rewritten automatically: the counting report and `--scope
credentials` scrub below find them when someone runs them. Other Intelligence keys
(`ibk_`, `imcp_`, `iwfk_`) are not in these kinds; a labelled or `Bearer` copy is still
masked by the generic rules.

`--scope credentials` selects only credential secrets and masks only those,
preserving card numbers, security codes and all other bytes. It uses the storage
boundary's masker and decoded JSON traversal. It accepts no card seeds. The default
`--scope all` also detects credentials; `--scope labelled` remains a card-only
selector. Rebuilds do not erase historical backups or WAL.

Count before and after with the read-only report, which applies the same masker to
every AI conversation source table (`--derived` adds the agent rows of
`timeline_events` and `search_chunks`) and prints matches by table, role, column and
kind, never a value; share links are also counted by the form they were written in. It
exits 1 while any match remains:

```sh
uv run python -m personal_data_warehouse.credential_scrub_report --derived
```

`--since`/`--until` bound it by `occurred_at`; `--examples <new file>` writes masked,
truncated contexts with every digit replaced by `X`, and each secret's row, length and
character classes, for a hand check. `--kind us_tax_id --kind onepassword_share_link` counts
only the two kinds that belong to conversations, several times faster.

For a credential-only landing, use the checked-in host controller below from the
landed checkout on mew-dev. It runs a maintenance container on mew-coolify with
the production Dagster image **by immutable image ID**, the same Docker network,
no writer volumes (so no Docker socket) and a private environment file. It bypasses the image
entrypoint, so no bootstrap, daemon or resident worker starts in that container.
No credentials go in command arguments or stdout. Choose a fresh state directory;
`plan` refuses an existing one. Do not deploy while these phases are in progress.

```sh
SCRUB_STATE=/var/lib/pdw-maintenance/credential-cleanup-001
SCRUB_CONTROLLER=src/personal_data_warehouse/scrub_conversation_window.py
ssh mew-coolify "sudo -n python3 - plan --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
```

`plan` reads only the database, never the archive. It records container IDs,
running states, image identity, every persisted Dagster schedule/sensor status
and active/queued run ID, job and status. State and plans are mode 0600 in a
0700 directory on mew-coolify; the environment file (a copy of the Dagster
secrets) stays there until `verify` passes and then removes it. An absent
instigator row means its declared default, which is left unchanged.
Review the printed source-row and
total-plan counts against the fail-closed limits below before apply.

The controller stops the **whole** `personal-data-warehouse-dagster` container
and `app` container, dynamically resolved by `coolify.resourceName`, rather than
editing schedule statuses. Thus every schedule and sensor keeps its original
running/stopped/default status, including ones already disabled. This covers:

| writer job | schedule or sensor stopped with its container |
| --- | --- |
| `agent_sessions_drive_ingest_job` | `agent_sessions_drive_inbox_sensor` |
| `claude_desktop_client_job` | `claude_desktop_client_keepalive_sensor` |
| `chatgpt_backend_ingest_job` | `chatgpt_backend_ingest_sensor` |
| `timeline_sync_job` | `timeline_sync_every_five_minutes` |
| `search_chunks_job` | `search_chunks_every_five_minutes` |
| `search_chunk_embeddings_job` | `search_chunk_embeddings_every_ten_minutes` |
| `gmail_mailbox_sync_job` (timeline fast lane) | `gmail_mailbox_sync_keepalive_sensor` |
| `slack_workspace_sync_job` (timeline fast lane) | `slack_workspace_sync_every_five_minutes` |
| `apple_messages_drive_ingest_job` | `apple_messages_drive_inbox_sensor` |
| `whatsapp_drive_ingest_job` | `whatsapp_drive_inbox_sensor` |
| `scans_drive_ingest_job` | `scans_drive_inbox_sensor` |
| `apple_voice_memos_drive_ingest_job` | `apple_voice_memos_drive_inbox_sensor` |
| `apple_voice_memos_transcription_job` | `apple_voice_memos_transcription_backlog_sensor` |
| `apple_voice_memos_enrichment_job` | `apple_voice_memos_enrichment_backlog_sensor` |
| `google_recorder_drive_ingest_job` | `google_recorder_drive_inbox_sensor` |
| `android_call_recordings_drive_ingest_job` | `android_call_recordings_drive_inbox_sensor` |
| `android_voicemails_drive_ingest_job` | `android_voicemails_drive_inbox_sensor` |
| `upstream_mutation_worker_job` (screen-capture deletion) | `upstream_mutation_sensor`, and the resident executor |
| `upstream_mutation_observer_job` | `upstream_mutation_observation_sensor` |

All other jobs, schedules and sensors in that container stop too. Its
`agent_sessions_landing_worker`, `voice_memo_landing_worker` and
`upstream_mutation_worker` resident processes stop, as do local run subprocesses
and gRPC/daemon/webserver processes (`docker/start-dagster.sh`). The stopped app
cannot accept `/ingest/agent-sessions/batch` or other ingest/mutation writes;
device uploaders retry with their original local copies. The GPU container on
physical mew is an HTTP model server (`embeddings/docker-compose.yaml`), has no
warehouse credentials and does not write chunks/embeddings; its **Dagster client**
is stopped above, so leave the GPU server running. Independent Docker-launched
Dagster runs cause preflight refusal; drain those before taking the plan.
Do not run manual warehouse writers during maintenance. NOWAIT table locks
remain the final guard against an unaccounted writer.

Apply records a new `before-stop.json` before the first stop. It executes
`docker stop --time 30 <dagster-id> <app-id>`, runs only DB apply
with `--session-batches --planned-only --writers-paused --max-canonical-rows 5000
--max-group-mb 40`. A group's time follows two sizes: canonical rows (production
regenerates about 4 ms per row, so a 5,000-row group takes about 20 s; 10,000-row
groups overran the 60-second transaction) and **prefiltered bytes**, the rows that
pass the scan prefilter and are rechecked in the window (about 0.7 s per MB in
production while the window also ran the left-alone recount; about 0.25 s per MB on
one worker without it, measured on the test warehouse). A few
rows of tool output can hold 100+ MB, so a row cap alone cannot bound a group: each
group also holds at most `--max-group-mb` prefiltered megabytes. `plan` measures each
session's prefiltered bytes while the writers are live and stores them in the plan
(`session_bytes`); apply measures only a session the plan lacks. A session over
10,000 rows **or** over the byte cap runs alone under the large-session deadline
(300 s by default). Everything apply does runs with the writers stopped, so it
keeps the work before the first group small: each completed group records a
database snapshot taken after its commit and before the writers restart, and a
later run rechecks only the source rows of completed sessions written since then
(a secret re-ingested into a completed session still stops the run), instead of
every finished row. The timed window does not compute the left-alone statistic
(discovery reports it), does not confirm a derived copy of a session it is about
to rebuild (the rebuild replaces or masks it either way); each progress save validates the checkpoint in time linear in its size.
If a group overruns its transaction, it rolls back and the writers restart;
rerun `apply` with a smaller `--max-group-mb` or `--max-canonical-rows` (completed
groups are skipped). The whole plan may hold at most 500 matching
source rows and 20,000 source plus derived rows unless `apply --max-source-rows N
--max-plan-rows M` raises them; set both from the reviewed plan counts, never
blind. Each group stays bounded by `--max-canonical-rows` (up to 30,000, so one
large session can run alone) and its 60-second transaction, but writers stay
stopped for the whole run. For a large backfill pass `apply --max-groups N`: the
run stops after N groups, restores the writers and exits nonzero with the number
of planned sessions left; rerun `apply` to resume from the checkpoint. Size N and
the number of outages from the credential report's `sessions` block (affected
sessions, their canonical rows, the largest session and those over 10,000 rows).
A lone session's group gets `apply --large-session-window-seconds S` (at most 300,
the default) as its transaction deadline, and every other group keeps 60 seconds.
The deadline is a ceiling: a group that finishes sooner releases the writers sooner. Writers are stopped
throughout, so the longer deadline only lengthens that outage. The in-window
session recheck and the post-apply verification read only rows that pass the
scan's prefilter, and the credential selector runs full confirmation only where a
rule's anchor appears.
Each DB transaction retains the 60-second rollback deadline and row gates.
Restoration is registered **before** stopping anything: even a partial stop or
failed apply starts the app, then Dagster, in `finally` (`plan` accepts only running writers).
Schedule/sensor settings are never changed. Interrupted run IDs are recorded;
they do not resume from the killed process instruction: Dagster's run monitor
reconciles them and the restored sensors/schedules launch normal follow-up work.

```sh
ssh mew-coolify "sudo -n python3 - apply --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
```

For SIGKILL, host/SSH loss, or a failed restoration, run this recovery command
before retrying anything. It first stops a surviving named maintenance container
so its transaction rolls back, then starts the saved writers:

```sh
ssh mew-coolify "sudo -n python3 - restore --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
```

After restore, `verify` checks that both original containers run with unchanged
image IDs and that every saved schedule/sensor status matches. It then runs
the full read-only DB scan, requiring zero matches and exit zero:

```sh
ssh mew-coolify "sudo -n python3 - verify --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
```

Credential verification exits nonzero if a secret remains. Database repair uses the
same canonical session regeneration, partial-title/snippet replacement and
chunk/embedding invalidation as the card repair: the rebuilt timeline rows get a new
`seq`, and their old chunks and embeddings are deleted so the builders regenerate
them from masked text. A **stale derived copy** (a timeline turn row or search chunk
of an affected session that the canonical rebuild no longer produces, because an older
turn builder wrote it or a re-upload removed its source event; timeline sync never
deletes such rows) is masked **in place**: the same selector masks its stored columns,
the row is kept, a masked timeline row takes a new `seq` (so the chunk builder
re-chunks it from the masked text), and a masked chunk gets its new `text_sha256`,
`char_count` and `built_at` while the old hash's embedding is deleted. A stale copy
with nothing selected is left byte-identical. Only a key the rebuild wrote for
**another** session still refuses the group (`canonical event missing for derived
copy`), and a session with no canonical source at all still refuses (`canonical
source missing`).

**A cut copy is masked after the cut.** A timeline title (300 characters) or snippet
(500) is a prefix of a turn, and a search chunk is a window of it. The source is
masked whole at ingest, but a cut can turn a value that is not a secret in full
(say, a labelled value that ends in a placeholder word) into a secret-shaped
fragment. The two agent-session adapters set `mask_credentials`, so the one
`TimelineSyncEngine` write path (ingest-time sync and the scrub's rebuild alike)
masks title, snippet, metadata and search text with
the derived-redaction module's `mask_cut` after the SQL cut them; a title or snippet cut through
an existing `[REDACTED:kind:abcdef]` marker drops the partial marker. The chunk
builder masks each agent-transcript chunk with `mask_window`, which knows the whole
document and moves a window edge that falls inside a marker to that marker's edge. The scrub checks the
masked rows before writing them and the credential report reads the stored rows,
so the two agree; a masked title can exceed 300 characters by one marker. The flag
is not part of `adapter_signature`, so it causes no re-walk: stored copies change
only when the scrub rebuilds their session or the sync rewrites the row. Masking is
credentials-only, like the scope. The Go app cuts transcript text only for display
(`left(text, 700)` in the timeline detail view) and stores nothing derived.

The credential SQL prefilter (`credential_redaction.SQL_PREFILTER`)
is a case-insensitive superset of every rule's anchor after removing backslashes,
including the `\u00XX` units an anchor character can be escaped as. Python confirms
every prefiltered row. Full discovery keeps the existing
disjoint heap-block scans under one snapshot and bounded primary-key fetches;
resumable discovery keeps the existing source/month partitions. Explicit
`--planned-only` credential repair replaces the in-window corpus-wide `age(xmin)`
scan with indexed source/session confirmation and 500-key primary-key batches.
New selected source keys **within a planned session** abort for rediscovery.
Timeline reads use `(adapter,event_id)` and canonical chunks use their indexed
`anchor`; late-built chunks for rebuilt events are removed too. Chunk/embedding
deletes and saved-key confirmation are batched. Complete-session groups accept
up to 30,000 canonical rows (`--max-canonical-rows`, default 5,000), so a session
larger than the legacy 5,000-row cap can be repaired without splitting its
canonical regeneration. Oversized groups
still fail the CLI as incomplete. This explicit mode repairs the plan, **not
unrelated sessions**: it makes no global in-window absence claim. The mandatory
full post-restore DB scan and the credential report above establish DB completion;
remaining credentials require a new reviewed plan. Normal apply retains its full delta gate.
Before archive or host work, read
`pdw columns marts_ai_conversations.events`, then run:

```sh
uv run python -m personal_data_warehouse.credential_scrub_report --derived
```

It must report `"matches": 0`. A failed or interrupted run is not zero; rerun it.
The full maintenance verification above also checks historical copies.

Next scrub the archive **live**, in a separate state directory. No container
stops occur in `archive-plan`, `archive-apply` or `archive-verify`. Existing batch
metadata has export timestamps but no device, provider or session index: do not
pretend those fields can filter historical objects. Select a conservative UTC
export interval from before the earliest affected event through the latest
possible unsanitized upload. Include delayed uploads, re-exports and both inbox
and library copies; event dates alone do not bound delayed uploads. An unknown
batch filename fails closed. If coverage cannot be established from the reviewed
incident and deployment history, widen the interval before approving the plan.
Pick the lower bound from the reviewed incident evidence, never later than the
earliest affected event.

Set `ARCHIVE_FROM` and `ARCHIVE_BEFORE` to reviewed UTC seconds
(`YYYY-MM-DDTHH:MM:SSZ`, inclusive/exclusive). Measure object count and compressed
bytes from the synced Drive file index before downloading; set explicit limits
above those measurements. The actual scan reports objects/bytes too, and prints
counts-only progress to stderr every 1,000 objects. Plan and
verify list metadata and download only interval members, using 16 download
threads with separate clients and at most 16 payloads buffered. The saved plan
retains the interval and limits; verify relists that interval so replacement IDs
are checked as well. Neither phase scans the whole archive. Byte-limit failure
may read up to one buffered group beyond the cap, then fails without a plan.
Archive apply replaces only saved candidate IDs, verifies each sanitized upload,
then deletes its original. It is safe alongside ingestion because replacements
contain only sanitized bytes. A deployment change requires a fresh archive plan.

```sh
ARCHIVE_STATE=/var/lib/pdw-maintenance/credential-archive-001
ssh mew-coolify "sudo -n python3 - archive-plan --state-dir $ARCHIVE_STATE --exported-from ${ARCHIVE_FROM:?} --exported-before ${ARCHIVE_BEFORE:?} --max-objects ${ARCHIVE_MAX_OBJECTS:?} --max-bytes ${ARCHIVE_MAX_BYTES:?}" < "$SCRUB_CONTROLLER"
# Review the counts and coverage before replacement.
ssh mew-coolify "sudo -n python3 - archive-apply --state-dir $ARCHIVE_STATE" < "$SCRUB_CONTROLLER"
ssh mew-coolify "sudo -n python3 - archive-verify --state-dir $ARCHIVE_STATE" < "$SCRUB_CONTROLLER"
```

Then repair original JSONL copies **on each host that recorded one**. Use the DB plan's
source/session identities and device evidence to find each transcript, checking uploader
root overrides first. Default roots are `~/.claude/projects`, `~/.codex/sessions` plus
`~/.codex/archived_sessions`, and `~/.gemini/antigravity-cli/brain` for Claude Code, Codex
and Argon; see the uploader roots above. `--root` and `--session` repeat.

A `.jsonl` file is masked **in place at the same byte length**, the secret overwritten
with `*`: its session may still be open, and the uploader resumes by byte offset, so a
longer marker would cut every later line in the wrong place. A `.jsonl.zst` rollout is
replaced atomically with the same number of lines, mode and modification time. Neither is
uploaded again by a normal sync; after a lost uploader state both are, masked. A session
file on a host that was offline is **not** cleaned by any database or archive step: if
that host's uploader state is lost it sends its old text again, and only the storage
rules above stand between that text and the warehouse. Inspect filenames only, never print
matching transcript lines. From the landed checkout on that host, repeat for every affected
session/root:

```sh
uv run python -m personal_data_warehouse.scrub_conversation_jsonl --scope credentials --root "$TRANSCRIPT_ROOT" --session "$SESSION_ID" --apply
uv run python -m personal_data_warehouse.scrub_conversation_jsonl --scope credentials --root "$TRANSCRIPT_ROOT" --session "$SESSION_ID"
```

A host that keeps no checkout (do not clone one there) runs the same module from a wheel:
`uv build --wheel --out-dir <new dir>` in the landed checkout, copy the wheel over, and
replace `uv run python` with `uv run --no-project --isolated --with <wheel> python`.

Require zero matches and an actual matching file for each session. Credential JSONL
commands exit nonzero if a secret remains; apply rereads before returning success.
Finally remove controller state, including abandoned archive-first plans. Use the
cleanup command, never a shell recursive delete. It accepts only a direct child
of `/var/lib/pdw-maintenance` (no `..` in the path), refuses symlinks/unknown files, active maintenance
and saved stopped writers, and removes only its known files and their crash-left
`<name>.<random>` temporaries. It also accepts an
incomplete plan with no DB plan or stop record. Successful DB/archive verify
already deletes its environment copy; cleanup removes the remaining records.

```sh
ssh mew-coolify "sudo -n python3 - cleanup --state-dir $SCRUB_STATE" < "$SCRUB_CONTROLLER"
ssh mew-coolify "sudo -n python3 - cleanup --state-dir $ARCHIVE_STATE" < "$SCRUB_CONTROLLER"
```

Clean any earlier or abandoned state directory under `/var/lib/pdw-maintenance`
the same way, passing it as `--state-dir`.

### Every copy of one known tax ID (`--scope tax-id`)

The rule above cannot see nine plain digits without a label, so a number known to have
leaked has its own scope. It masks the nine digits **in any form** (plain, one by one, any
grouping, any run of separators or their escapes between two digits), in exactly the rows named,
and nothing else; it does not use or need the general rule.

The value is read inside the program from `--seed-row 'logical_table:{primary key}'` and
is never an argument, printed, or saved, **not even as a hash**: a plan holds the row IDs
and a digest of the seed's text with its digits removed. Several seed rows may be named;
the value is the single plausible tax ID all of them share, and anything but exactly one
is refused. Name an **untouched private original**, `file_attachment_enrichments` or
`apple_messages`, which no scrub ever writes: a conversation row stops being a seed the
moment it is masked, while an original still answers months later.

Find and count the copies. This reads every stored conversation, its timeline rows and its
search chunks, lists the rows by source, session and seq, and exits 1 while any is left:

```sh
uv run python -m personal_data_warehouse.tax_id_copies --seed-row "$SEED_ROW"
```

PostgreSQL returns only runs of digits and separators, compared in memory. Because it
reads all rows and starts from the value, it also finds a copy that comes back in a new
row or in a form the ingest rule cannot catch. It does not find a value split by letters,
misread, or encoded.

Mask the named rows with the controller above; `--target-row` lists them, and a row of a
named session that holds the value but was not listed stops the plan:

```sh
ssh mew-coolify "sudo -n python3 - plan --state-dir $SCRUB_STATE --scope tax-id --seed-row '$SEED_ROW' --target-row 'codex:SESSION:1,2'" < "$SCRUB_CONTROLLER"
```

`apply`, `restore`, `verify` (the count above, all rows) and `cleanup` are unchanged and
take the scope from the plan. The archive phases take the same `--scope` and `--seed-row`
at `archive-plan`. Batches already known to hold a copy can be named one by one with
`--exported-at 2000-01-02T03:04:05.678901+00:00` (repeatable, instead of an interval): the
batch's `exported_at` tag, which promotion and replacement both keep, looked up directly
because listing the whole archive takes far longer than masking a few batches. The JSONL
command takes `--scope tax-id --seed-row` too, and needs `POSTGRES_DATABASE_URL` to read
the seed.

Order: database, count, archive, every host's JSONL, count again. A batch or transcript
left unmasked can bring an unlabelled plain copy back. Then `VACUUM` the changed tables. No
query can read an old row version after that, but its bytes can stay in free page space
until something overwrites them (measured: a long, out-of-line value does), and a physical
backup copies whole pages. Only a rewrite (`VACUUM FULL`, which locks the table) removes
them for certain. Backups taken before the masking keep the value until they expire.

One-session card repairs first confirm the original checkpoint's global MVCC
delta while writers remain live. A transient fence is captured before that
scan; under NOWAIT writer locks the same guard checks all changes since the
fence, including children of transactions active at the fence. Unknown
selected identities still abort. The checkpoint's horizon and known-ID set
are never advanced or discarded. The fence is never saved for reuse: every
retry repeats the live confirmation. This keeps old payload confirmation out
of the paused interval without weakening the global delta guard.

Callers may pass a `timings` list to `apply_session` or `scrub`. On success or
rollback it receives only phase names and durations: lock acquisition,
delta guard, recount, sanitation, timeline regeneration, chunk/embedding
invalidation, verification and commit. Persist this list in the private stage
record, including on failure. Chunk generation remains asynchronous; verify
after restoration and after the normal builder catches up.

The credential-only window controller above shuts down whole containers and launches
credential-only runtime commands. It cannot own a retained in-memory card selector.
For a card keeper deployment handover, bind a replacement against the original
checkpoint's salted seed revision before sanitizing that seed, require its
ready state and identical selector specification, then retire the old owner.
After sanitation, keep that replacement alive through transcript repair and
global verification. A digest checkpoint cannot reconstruct a sanitized seed.

Explicit maintenance modules (dry-run unless `--apply` is passed):
`personal_data_warehouse.scrub_conversation_cards` reports source/month counts
and cleans source rows, timeline text and search chunks/embeddings;
`personal_data_warehouse.scrub_conversation_objects` replaces inbox/library
batches after verifying sanitized uploads; `personal_data_warehouse.scrub_conversation_jsonl`
accepts repeatable `--root` and `--session` to clean host JSONL copies. First run DB/archive
discovery with `--plan <private-new-file>` while workers remain live. Plans hold
IDs, cursors and counts only, are created exclusively with mode 0600, and are
reused with `--apply --plan <file>`; apply never repeats baseline discovery.
Only DB apply requires pausing writers, timeline sync and search workers. Archive
discovery, replacement and verification run live after DB verification.
After resume, use `--verify` for read-only DB/archive checks; the DB check may
also take `--plan` to retain the baseline groups in `--report-html` output.
Maintenance commands also accept `--scope labelled` and repeatable
`--seed-row 'logical_table:{"source":"example","session_id":"example","event_uuid":"example"}'`.
This scope selects only card readings with an immediate card/PAN/number field
label or an adjacent security-code field, plus exact readings resolved from
seed rows. Expiry alone does not select a reading. Other numbers in a selected
row retain their original bytes. Discovery plans contain only identities,
selector configuration, a salted seed-revision digest and counts, including selected and left-alone readings;
apply recomputes spans and refuses a different selector. This maintenance scope
does not change ingest policy.

Field labels apply only to the immediate scalar, never to the contents of an
encoded object or array. An adjacent JSON security-code field selects the
nearest reading in the neighbouring scalar (first when the code precedes it,
last when it follows it), including after prose; unrelated readings remain.

Resolve seeds before sanitizing any seed row, and retain that selector object
in memory through database, archive and JSONL apply and post-resume verification.
Never save seed values or pass them as arguments. A fresh command refuses a
seed with no remaining readings; that refusal is not a successful verification.
Use the Python functions with the same resolved `selector` for coordinated
maintenance across surfaces. Re-resolving for apply requires the plan's salted
revision and rejects changed seed rows before mutation. All keepers use the
same plan revision. Plans contain no seed values and cannot recover a
sanitized seed. Keep discovery and full post-resume scans outside the paused
window; record the selected baseline and the unselected count separately.

Database apply refuses more than 500 selected source rows or 20,000 planned
rows by default; landing pins the actual discovered count with
`--max-source-rows`. `--workers` is capped by current connection headroom.
Apply takes NOWAIT writer locks and confirms only planned identities plus a
bounded conservative transaction-age delta; a new selected identity requires rediscovery.
The delta includes every tuple revision at or after the discovery snapshot's
oldest active transaction, including child transactions created under savepoints.
Direct snapshot-visibility tests on tuple transaction IDs are not safe for
subtransactions. Comparisons retain modular xid ordering across wraparound;
plans outside the unambiguous half-range of transaction IDs fail closed.
The MVCC metadata filter may read heap pages but does no corpus text/JSON
detection. A wall-clock deadline rolls back over-budget repairs. Full scans
run after restore. Archive replacement runs live: new ingest is already
masked, objects have immutable IDs, and replacements are verified before
old objects are deleted.

The database scrub discovers
affected sessions in sources AND derived copies by source session identity (a
rollup's context is a directory/account, not its session id). In one transaction
it sanitizes sources, runs the canonical timeline adapters, rewrites current keys
in place, and only then removes stale keys, chunks and embeddings. Missing source
data or failed regeneration rolls back all repairs. Fresh sequence numbers
enqueue chunk regeneration even when only a chunk was dirty. This also replaces
partial card numbers in truncated titles and snippets without losing timeline rows. The
`--report-html` option writes a source/month before-and-after counts table for
delivery; baseline groups retain explicit zero-after rows. Dry-run after counts
are pending, never assumed zero.
Reports contain counts only; repeat each dry-run afterward and require zero.
Historical backups and WAL are not erased by these commands.

PAN detection requires a checksum, a matching issuer IIN/length rule, and token
boundaries. The single policy is `src/personal_data_warehouse/card_policy.json`;
`scripts/generate_go_card_policy.py` generates the Go mirror and a test pins it.
Contiguous alphanumeric/underscore identifiers are preserved. Payment labels
need a field separator and a numeric value; bare path segments are opaque.
The whole-token `menu<PAN>` compatibility exception remains supported.
Non-brand numbers stay unchanged even near a CVV/expiry label. Group layouts,
overlapping starts and adjacent-code handling are otherwise unchanged.
The policy records its network/acquirer source URLs and conservatively includes
their supported formats, including DGN's additional JCB allocations, Diners
3095, UnionPay 81, and provider-supported Visa/Mir/Maestro lengths. Historical
JCB formats remain covered for stored conversations. Network routing summaries
are subsets, so a routing range does not narrow a network's general prefix rule.
An encoding exclusion requires the entire reading to lie within one maximal
token with a strict canonical standard/URL-safe base64 decode/re-encode round
trip, including padding and unused-bit validation. Alphabet membership alone
is insufficient; a grouped reading crossing whitespace cannot be one encoding.
`/exp/`, `/pan/` and `/cvv/` segments do not create payment fields;
`pan=<value>` and `<value>/CVV:<code>` do. Whitespace, quotes, commas, ampersands,
semicolons and pipes break encoded tokens. Expiry/phone suffix protection is
unchanged. Actual following code fields establish payment context even after a
decorative `-end` suffix or an exact attached `card`, `pan`, `cc`, `number` or
`num` label. Arbitrary identifier prefixes keep their identifier protection.
Short canonical encoded tokens have the same preservation rule as long ones.

The scrub SQL/archive prefilters use the policy's minimum card length and bound
both literal and decoded digit readings. They deliberately defer issuer and
token decisions to the confirming detector so escaped payloads remain covered:
remove backslashes, replace every possible Unicode unit by **four** digit
sentinels, then select 13 digits within a 49-character normalized window.
Four preserves up to four literal digits after an ordinary word ending in `u`
as well as the possible decoded character; this deliberately permits false
positives and never makes a checksum decision. Nested escaping only adds digits.
Only prefiltered IDs are fetched and confirmed in byte-bounded memory batches by
spawned processes. The CLI defaults `--workers` to `min(available CPUs, 4)` (and
the window controller passes `--workers 4` by default) so full-history plan and
verify runs do not saturate the host. Large heaps use disjoint block ranges under
one exported read-only snapshot so live tuple updates cannot escape discovery,
and concurrent scan connections disable nested PostgreSQL parallel gathers so
database backends stay bounded by `--workers`.
Apply rechecks saved identities, checks timeline/chunk changes since the
discovery cursors and confirms a bounded MVCC delta under writer locks.
New selected candidates outside its plan roll back the repair and require live catch-up.
`--resume --plan <private-path>` checkpoints discovery by source table and UTC
month, with counts-only progress and the original conservative transaction
horizon retained across restarts. Use one process per checkpoint; its scan
threads share the connection-aware `--workers` budget. `--catch-up --plan
<private-path>` merges selected changed rows into that plan while ingestion
continues. Only SQL-prefilter hits reach Python confirmation. Each complete
pass advances the horizon; an interrupted pass leaves the previous checkpoint.
Apply counts changed rows that still hold selected readings, rather than all
changed rows. Clean ingestion churn cannot exhaust that gate. Unknown selected
IDs still abort for catch-up, and the locked transaction always has a maximum
60-second rollback deadline. Single-window apply rejects incomplete partition
plans. The maintenance API `apply_batches` accepts one only with explicit
`allow_partial=True`; its pending partitions and original transaction horizon
remain reusable. It groups whole sessions by canonical source-row count
(default 2,500, hard maximum 5,000), rechecks growth under the writer locks,
and uses a 45-second apply deadline by default. Oversized sessions are reported
and skipped. A controller must pause and restore workers separately for every
group, including on failure; the default live gap between groups is 15 seconds.
Private checkpoints record completed groups only after restoration. Replay
after commit but before checkpoint is idempotent. A failed group rolls back
alone and stops the run. Completion records do not replace final verification:
finish discovery and scan every partition with workers restored. Keep the
original in-memory seed selector alive through this process; a sanitized seed
cannot be reconstructed from an ID-only checkpoint.
Planned keys and canonical regenerated rows are verified transactionally;
whole-corpus verification follows restoration of workers.

For a seed-only repair, `--only-session SOURCE SESSION` on the database
maintenance command derives one session from a completed checkpoint. Pin
`--max-source-rows` to the exact selected source count. It retains the original
transaction horizon and full known candidate set for the delta guard. Only
seed-matched readings and their adjacent codes change; other labelled readings
are retained. The `card_scrub_keeper.SessionKeeper` API owns one bound selector
through its supplied pause/restore window, connection replacement, JSONL apply
and global source/timeline/chunk verification. Reconnect after restoration with
`reconnect(connect)`; this rebinds the retained selector against the checkpoint
revision without reading the sanitized seed. Keep the process alive: an ID-only
checkpoint cannot recover secret values after process death.
