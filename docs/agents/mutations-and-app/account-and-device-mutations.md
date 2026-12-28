# 1Password, Drive, Gmail, printing and screen capture mutations

Part of [mutations-and-app.md](../mutations-and-app.md). Start at [AGENTS.md](../../../AGENTS.md).

## 1Password credential approvals

`onepassword.get_credential` (`app/internal/mutations/onepassword.go`,
`app/internal/onepassword/`) gates 1Password secret retrieval behind the same review queue,
phone push notifications, `/mutation-review`, and inline MCP Apps review (`ui://pdw/mutation-review`):

- **Never raw-proposable, never auto-approvable.** `TypeRuleFor` sets `AgentProposable: false`
  and `AutoApprovable: false`, so agents must call `onepassword_request_credential` (which
  verifies the vault and item title/websites live from 1Password metadata before creating
  the request) and no policy grant can ever auto-approve secret retrieval.
- **No worker runs it and no secret touches Postgres.** Neither the Python cloud worker nor
  any device worker claims `provider = 'onepassword'`. After explicit human approval, the
  requesting agent calls `onepassword_get_credential(request_id)`, which atomically checks
  caller binding (`requested_by_token_id` or `requested_by`), non-policy human approval,
  10-minute TTL, and live connection/vault access, fetches the item from 1Password via the
  pure-Go WASM SDK, marks the request `succeeded` with a strictly non-secret receipt
  (`retrieved_at`, `retrieved_by`, `vault_id`, `item_id`), and returns the credential
  ephemerally with `LogOutput() == false` and `Cache-Control: no-store`.

## Google Drive reviewed writes

`google_drive.upload_file`, `create_folder`, `add_permission`, `update_permission`
and `remove_permission` use the same proposal/review queue and cloud worker as Gmail.
The proposal half is `app/internal/mutations/google_drive.go`, and execution is in
`src/personal_data_warehouse/google_drive_mutations.py`, wired into both resident
and Dagster workers. `propose_mutation_help` documents each field on CLI and MCP.
`create_folder.initial_permissions` takes up to 100 sharing objects (the same recipient,
role and explicit notification fields as `add_permission`). The preview includes the
whole array; one approval creates and shares the folder without waiting for source sync.
The result retains the new folder id and each successful permission receipt even if
a later permission fails. A lost answer to the create is looked up, and one to a
permission change fails terminal for inspection; a credential-repair retry resumes
using those receipts, never creates another folder.
The observer requires both the folder and every initial permission to match upstream.
The app accepts only `GOOGLE_DRIVE_SOURCE_ACCOUNTS`. File/destination names are resolved
from that account's synced `base_google_drive.files`; missing ids and non-folder parents
are refused. The source persists the entire folder snapshot on every run, including
My Drive and configured shared-drive roots, so existing deployments acquire destinations
on the next incremental sync without resetting the Changes cursor. Only folders whose
metadata changed are rewritten (`google_drive_files` is in the no-op upsert guard), so
`ingested_at` stays a real freshness signal. A newly created folder
becomes referenceable after that sync, even if its change is behind the feed's batch cap.
Folders use `is_excluded=1`, `exclude_reason='folder_metadata'`: the existing timeline
adapter emits background events and extraction/enrichment never downloads folder bytes.
The adapter SQL/signature is unchanged; there is no file-history re-walk.
Review shows names, ids, upload MIME/size/hash, recipients, roles and notification
choice through the existing generic review card on both clients. No bytes enter the queue.

Uploads take standard base64 (20 MiB decoded maximum) and stage privately under
`pending/sha256/<sha256>/<unique-id>` in an S3-compatible bucket. The suffix prevents
one request's retention from interfering with another request for identical bytes.
The Go app writes bytes; Python reads them and verifies hash and length before Drive
receives anything. Set `PDW_MUTATION_S3_ENDPOINT_URL` (HTTPS, or HTTP only for
Tailscale CGNAT addresses in 100.64.0.0/10 or tailnet hostnames ending in `.ts.net`;
path-style bucket access, no URL credentials/path/query),
`PDW_MUTATION_S3_BUCKET`, `PDW_MUTATION_S3_ACCESS_KEY`, `PDW_MUTATION_S3_SECRET_KEY`
and `PDW_MUTATION_S3_REGION` on app and worker deployments (region is required; there
is no AWS region fallback). Go `config.LoadFromEnv` and Python `load_settings`
validate the optional staging config
at startup, require all five fields together, and pass it to the store/executor.
With no fields set staging is disabled; partial or invalid settings fail startup.
The execution code reads no staging environment variables and creates no buckets or
credentials. Before staging, the app checks a readable, enabled lifecycle
rule with `Filter.Prefix` `pending/` and `Expiration.Days` 7. This expires applied,
rejected, withdrawn, abandoned and still-pending bytes; old proposals with missing bytes
fail without writing to Drive and must be proposed again. Lifecycle deletion is asynchronous.
Re-proposing an upload-only request with no successful or active writes after terminal
failure, rejection, withdrawal or pending-review expiration creates a fresh staging
generation and approval. A retry of that fresh pending proposal deduplicates normally.
Expired pending requests are withdrawn in the same transaction as their replacement,
using the approval row lock, so both cannot run. Edited requests still require explicit
replacement with the revision the caller read. Mixed batches and successful uploads
are never automatically renewed. S3 connectivity failures before writing to Drive are
retryable; missing keys fail with `staged bytes expired; propose again`.
This dedicated staging path does not change the general objectstore's unfinished S3 backend.

The existing Drive client already requests `https://www.googleapis.com/auth/drive`.
Accounts with read-only tokens need human re-consent with production scopes before writes.
Folder sharing affects children; user/group additions require an explicit notification
choice, and domain/anyone additions require false. Ownership transfers and inherited
permission edits are refused. Updates/removals re-read the permission and compare its
type, recipient and expected role before writing. Nothing reclaims a stale Drive execution,
and a lost answer that no lookup settles is terminal (it may have applied); inspect
Drive before proposing again. Normal source sync brings created files to the existing
Drive timeline adapter; the observer independently reads upstream files/permissions and
advances matching queue rows from succeeded to observed. Mutation requests already use
the shared timeline and health registry.
No tables, catalog objects or pipelines are added. Move/rename are left for a future change.

## Gmail filters and labels (gmail.*_filter, gmail.*_label)

Six reviewed types let an agent set up rules rather than only move mail:
`gmail.create_filter`, `gmail.replace_filter`, `gmail.delete_filter`, `gmail.create_label`,
`gmail.update_label`, `gmail.delete_label`. Proposal, snapshot and review live in
`app/internal/mutations/gmail_settings.go` / `gmail_settings_store.go`; the executor is
`src/personal_data_warehouse/gmail_settings_mutations.py`, run by the cloud worker beside every
other Gmail mutation.

- **The review reads the warehouse, so the warehouse holds the mailbox's configuration.**
  The app server has no Google credentials, and nothing synced labels or filters before
  this. `gmail_settings_sync` (`gmail_settings_sync.py`, Dagster, every 30 minutes) snapshots
  both per account into `base_gmail.labels` and `base_gmail.filters` (full listing, two API
  calls, `gmail.readonly`; a row Gmail stops returning is kept with `is_deleted = 1`), with
  `ops.gmail_settings_sync_state` as its `gmail_settings` pipeline heartbeat. The worker
  re-runs it inline for an account right after one of these mutations succeeds, so the next
  review reads the new state, and the observer marks the mutation `observed` once the
  snapshot shows the change. They are `entity` tables, not timeline events: what changes them
  is the reviewed mutation, and that is on the timeline.
- **Proposal-time snapshot, execution-time re-check.** `delete_filter` / `replace_filter`
  copy the filter (Gmail's own criteria/action) into `payload.expected_filter`;
  `update_label` / `delete_label` resolve the label to `label_id` + `expected_name`. A
  proposal naming a filter or label the warehouse does not have, a system label, a rename onto
  an existing name, an existing label name to create, or a filter identical to an existing one
  is refused with the reason. After approval the executor re-reads Gmail and does nothing
  (`failed_terminal`) when the rule or label changed since review; already gone on a delete is
  `succeeded` with `already_deleted`.
- **Gmail has no filter update, so replace is create-then-delete.** The mailbox is never
  without the rule. If the delete fails after the create, the row is `failed_retryable` with
  `new_filter_id` in `result_json`, and the retry finds that filter (identical criteria and
  action) instead of creating a second one. `create_filter` does the same lookup, and treats
  Gmail's 400 "Filter already exists" as done.
- **Friendly actions, label names resolved at execution.** System labels are reachable only
  through booleans (`skip_inbox` = remove INBOX, `mark_read` = remove UNREAD, `star`,
  `mark_important` / `never_important`, `never_spam` = remove SPAM, `trash`, `category`), so
  there is one way to say each. User labels are names: strict in `add_labels` /
  `remove_labels` (resolved before anything is created), created only when listed in
  `create_and_add_labels`. Unknown keys anywhere are refused, because a misspelled field is an
  approved rule that does less than the reviewer read.
- **Forwarding is refused.** It needs a verified forwarding address and
  `gmail.settings.sharing`, and sending Zach's mail elsewhere is its own decision.
- **Order inside a request.** The claim now orders a request's mutations by `request_index`
  (they share `approved_at`/`created_at`, so it used to fall through to the random id, and
  `UPDATE … RETURNING` comes back in heap order regardless; the rows are re-sorted in Python),
  and the worker runs label/filter changes before the thread-label batches. So "create label
  Receipts, create a filter that adds it, move these 40 threads under it" in one request works.
- **Filters only touch new mail.** There is no apply-to-existing flag; the review shows how
  many threads the criteria matched in the last 90 days (substring match on from/to/subject,
  `has_attachment`, `size`, with up to five examples), and the agent proposes a
  `gmail.modify_thread_labels` batch in the same request when existing mail should move. The
  preview is computed on the read path and bounded (3 s, ten filters a page). Gmail search
  syntax (`query`, `negated_query`, operators in `from`/`subject`) is not translated: with
  other criteria the count is labelled an upper bound; with none it says "no preview". A
  failed lookup reads "unknown", never 0. Warnings: a `trash` action, a broad rule (≥100
  threads), deleting a filter, a label on messages or used by filters, nested labels a rename
  does not carry.
- **Scopes.** Label changes run under `gmail.modify`. Filter create/delete need
  `gmail.settings.basic`, which only filter operations request (`Settings.gmail_settings_scopes`).
  Requesting a scope the refresh token lacks fails the refresh, so adding it to the shared
  `gmail_mutation_scopes` would have blocked every archive and send until re-consent. A missing
  grant is `blocked_missing_credentials` with the fix in the error. The fix is
  `uv run personal-data-warehouse-gmail-auth --email <account> --production-scopes`, which
  asks for every scope production uses: a consent replaces the whole grant, and on 2026-07-15
  a re-consent without the write flags silently dropped them. Put the printed
  `GOOGLE_<SLUG>_TOKEN_JSON_B64` and `GMAIL_<SLUG>_TOKEN_JSON_B64` on the Dagster deployment.

## Printing (printer.print_document)

`printer.print_document` prints one PDF on the home Brother MFC-L2710DW, the
machine the scanner service also talks to. It prints in black and white on US Letter and
fits the document to that paper size.

- **Proposal** (`app/internal/mutations/printer.go`): `filename`, `content_type`
  (`application/pdf` only), `data_base64` (at most 20 MiB decoded, must start with `%PDF-`),
  `page_count` (1 to 200, what the agent counted), optional `copies` (1 to 20, default 1)
  and optional `sides`. Use `one-sided` (the default), `two-sided-long-edge` to flip along
  the long edge, or `two-sided-short-edge` to flip along the short edge. Send these fields
  in a mutation entry through `propose_mutation` on MCP or `pdw call propose_mutation` on
  the CLI. Both surfaces document the field through `propose_mutation_help`. The account
  is always `home-brother` and may be omitted. The bytes are stored inline like an email
  attachment. The payload stores their `sha256` and size.
- **Review.** Review reads (`GetRequest`, so the web and phone review, the push alert and
  the proposal response) drop `data_base64` (`hydratePrintDocuments`). The web and phone
  show the selected `sides` in the payload. The web also shows `preview.print_document`,
  including the sheet count. For duplex, the count rounds up the sheets in each copy
  before multiplying by the number of copies.
- **Execution** (`app/internal/mutationworkers/printer`): `pdw mutations printer`, a
  resident queue worker in the `printer` service of the Coolify app
  `personal-data-warehouse-scanner` on mew-coolify (`app/scanner-compose.yaml` +
  `app/printer.Dockerfile`, host networking for the LAN leg, see
  [Scans](../other-sources.md#scans-the-scanners-panel)). It needs `POSTGRES_DATABASE_URL`
  (the warehouse writer URL, in the Coolify environment) and `PRINTER_URI` (required,
  `ipp://<printer LAN address>/ipp/print`, set in Coolify like `SCANNER_HOST`; the worker
  refuses to start without it). `printer` is in `LOCAL_ONLY_MUTATION_PROVIDERS`.
  For each row it checks the bytes against the stored sha256, counts pages with `pdfinfo`
  (a different count fails terminal, nothing sent), renders 600 dpi 8-bit grey PWG raster
  with Ghostscript (`-sDEVICE=pwgraster`; the printer takes no PDF) and sends one IPP
  Print-Job named `pdw-<mutation id>` with `ipptool -t -L` (`print_job.test`, embedded).
  The selected `sides` sets the raster's duplex and tumble flags and the IPP job's `sides`.
  The Brother advertises `pwg-raster-document-sheet-back=rotated`, so Ghostscript rotates
  the backs for long-edge binding.
  Duplex jobs request strict attribute fidelity to prevent silent substitution. Existing
  jobs with no `sides` print one-sided. The worker reads the job with Get-Job-Attributes
  (`job_status.test`) every 5 s for up to 5
  minutes: `completed` is `succeeded` (`verified: true`), `canceled`/`aborted` is
  `failed_terminal`, still going is `succeeded` with `verified: false`. No CUPS daemon, so
  no spool can hold or resend a job behind the worker.
- **One approval prints at most once.** Only a failure that proves nothing reached the
  printer is `failed_retryable`: ipptool's `Unable to connect`, or the printer answering
  `server-error-busy`/`server-error-service-unavailable` (an error answer creates no job).
  Any other IPP error is `failed_terminal`, nothing printed. A failure after the document
  may have been sent (connection drop, timeout) is `failed_terminal` "may have printed,
  check the printer" and is never sent again; the Brother keeps no job history to check
  (Get-Jobs `which-jobs=completed` answered empty, 2026-11-01). Nothing is reclaimed from a
  stale `executing` claim. To reprint, propose a new request with a different title or
  reason: an identical proposal returns the old request.
- **`PRINTER_MUTATIONS_ENABLED=0`** pauses printing: rows wait as `failed_retryable`.
- Tests: `app/internal/mutations/printer_test.go` (validation, preview, the read-time
  drop), `app/internal/mutationworkers/printer/executor_test.go` (every outcome, with
  ipptool output captured from ipptool 2.4.2), `postgres_integration_test.go`
  (`PDW_TEST_POSTGRES_URL`: proposal, approval, the claim, the result) and
  `realtools_test.go`, which runs the real pdfinfo, Ghostscript and ipptool against a fake
  printer named by `PDW_PRINTER_TEST_URI`. Run it in the printer image with
  `ippeveprinter -2` (cups-ipp-utils; it needs avahi and IPv6, and listens on localhost only,
  so share its network namespace); never point it at the Brother.

Nothing gates `sides` on the worker's version: a printer worker built before `sides`
existed ignores it and prints one-sided. Before approving the first duplex job after a
deploy, check that `personal-data-warehouse-scanner` has redeployed too.

## Deleting a screen capture (screen_timelapse.purge_moment)

The one mutation type that deletes warehouse data rather than writing to an upstream
service. It exists because on 2026-10-25 a screen timelapse frame caught something that
must not be kept, and the only way to remove it was superuser SQL on the warehouse and a
one-off Drive script, with the agent deciding by itself whether the timeline event and
the readings had to go too. Scope is one captured
moment of one device; a general warehouse-row purge would be its own design.

- **Proposal** (`app/internal/mutations/screen_timelapse_purge.go`): `device`,
  `captured_at` (matched exactly), optional `display_index` (omitted = every display) and
  a required `reason`; the device is the account. `CreateRequest` reads the moment through
  the `@screen_timelapse_*` markers and refuses it when nothing matches (no screenshot and
  no tree, or a display the moment lacks). The preview carries storage ids, sizes and
  counts, the timeline event that goes and a `timeline_path` to it, and how many other
  frames have the same bytes; never tree text or readings, because every proposal is
  itself a `mutation_requests` timeline event.
- **Edit** (`edit_screen.go`): the reviewer chooses one display or every one. The read adds
  `available_displays` to a waiting purge, the form says what each choice deletes, and a save
  refuses a display the moment lacks and counts again, so the card says what goes now.
- **Execution** (`src/personal_data_warehouse/screen_timelapse_purge.py`, the cloud
  worker): phase one is ONE transaction that deletes the screenshots (first, so their row
  locks are what a racing writer waits on), the moment's accessibility tree (one per
  moment, so it goes even when one display is named: it can hold what that display
  showed), the matching `derived_screen_timelapse.descriptions`, clears the moment's
  `derived_search.chunks` (whose delete trigger removes `derived_search.chunk_vectors` in
  the same transaction), and deletes (when display 1 goes) or recomputes from remaining
  displays (when only display 2+ goes) the `screen_capture` event in `timeline.events`,
  computed with the adapter's own `event_id_expression`. It also empties what the agent runs
  that read the moment kept of it, for every display: `final_output_json` and `error` in
  `ops.ai_processing_agent_runs`, their rows in `ai_processing_agent_run_events` and
  `ai_processing_agent_run_tool_calls`, their claim rows in `ops.ai_processing_claims` (so
  a later frame with identical bytes is not blocked by an emptied run), and the snippet and
  search chunks of each run's `enrichment_run` event. The run row stays, so usage still
  adds up. A strictly read-only dry-run planner (`python -m
  personal_data_warehouse.screen_timelapse_purge --device … --captured-at …`) reports the
  exact counts and storage IDs a reviewed `screen_timelapse.purge_moment` mutation would
  clear without modifying any data. The same transaction writes the removed
  storage ids into the mutation's `result_json` (phase `rows_deleted`). Phase two runs
  after the commit: `delete_object` on each file, then `get_metadata` must raise
  `ObjectNotFoundError`. Any failure is `failed_retryable` with the pending objects kept
  in `result_json`; the next claim skips straight to them, and a Drive delete of a file
  already gone is a no-op, so a row never points at a deleted file and a retry never
  redoes the rows. That is also why the operation is in `RECLAIMABLE_IDEMPOTENT_OPERATIONS`.
  A file another row still names is left alone (`still_referenced`). The record holds ids
  and counts, never content, and `not_touched` says the device's own files and the
  pgBackRest backups on slowking are untouched.
- **Nothing writes it back.** The `screen_capture` adapter has no `prune_sql`, so the
  explicit event delete is the only way the event goes; the sync never re-creates it
  without a row. Phase one runs under the timeline sync's own advisory lock
  (`timeline_sync`, waited on for 30s, otherwise `failed_retryable`), so no sync run
  holding a pre-purge snapshot can upsert the event again; it lives on the lock database
  both workers already share for `upstream_mutation_worker`. The enrichment pass pages
  its candidates before reading them, so `insert_screen_timelapse_descriptions` writes a
  reading only while its screenshot row still exists with the bytes it read (`EXISTS …
  FOR KEY SHARE`, which waits on a purge in flight and then sees the row gone). A run that
  ends after its frame went is recorded without what it read
  (`insert_screen_timelapse_agent_run`), and a preview made meanwhile is deleted.
- **A moment purged before the purge cleared agent runs** may still have runs that hold its
  text. Propose the same mutation again for the same `device` and
  `captured_at`. With no row left it is accepted as long as such a run exists, the review
  shows `agent_runs`, and approval clears them.
- **The uploader may bring a frame back, and that is intended.** It skips a file while its
  path, size and mtime match what the app acknowledged; a file whose size or mtime changed
  is sent again and ingested as a new row. That is how a redacted copy comes back in. A
  bare `touch` re-sends the original bytes too, so redact or delete the file on the device.
- Tests: `tests/test_screen_timelapse_purge.py` (the worker end to end, the retry, the
  race with enrichment on two connections, and the Go proposal half run against an
  isolated database through `TestScreenTimelapsePurgeProposalReviewApproval`), and
  `app/internal/mutations/screen_timelapse_purge_test.go` for validation.
