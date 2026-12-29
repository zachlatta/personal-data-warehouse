# Mutations: reviewed writes

Nothing in PDW writes to an upstream service directly. A mutation is **proposed**, lands
in a review queue, and runs only after a human approves it in the web or phone review UI.
Only Zach's own sign-ins (web, phone, or PDW's inline review frame) can approve, deny or edit a request: every agent token,
including a host's `full` token, gets 403 on those routes. Never try to approve your own proposal.
A workflow whose own token holds a grant on a mutation policy (Zach's rule, e.g. a heating
policy) may get `status: approved` straight back from `propose_mutation`: PDW approved it
inside the policy and it runs within seconds. Anything outside the policy waits for Zach as
usual, with the reason in the request's `policy`. Policies bind to the token id (or to a
`workflow:<id>` or `bot:<id>` principal an issuer stamped on a per-run or per-turn token), never to the client name you send.
Prefer this path for any change to Zach's Gmail (mail, labels and filters), Google Drive, Calendar, Google or Apple Contacts, Slack
(a message sent as him, or his read state), Apple Notes, or a text message (RCS/SMS from his Pixel); use a direct connector only for
something PDW has no mutation type for, and say why. Deleting a screen capture from the warehouse is a mutation too
(`screen_timelapse.purge_moment`); never delete warehouse rows or stored objects by hand. Printing a PDF on
the configured printer is one too (`printer.print_document`).

## The two calls

1. {{if .CLI}}`pdw call propose_mutation_help`{{else}}`propose_mutation_help` (no arguments){{end}} — the catalog of supported types with
   field-by-field descriptions and a worked example for each. Read it first; the payload
   shapes are strict. {{if .CLI}}`pdw call propose_mutation_help --data '{"type":"gmail.send_email"}'`{{else}}Pass `{"type":"gmail.send_email"}`{{end}} to get one type.
2. {{if .CLI}}`pdw call propose_mutation --data '<json>'`{{else}}`propose_mutation`{{end}} — `mutations` is an array of `{type, ...payload}`
   entries. It returns a `request_id` and an `approval_url`; it executes nothing.
{{if not .CLI}}   A host that renders MCP Apps (T3 Code) shows the proposal inline with its live status. Zach
   can approve or reject it there, in a PDW frame Zach signs in to directly; your token cannot.
{{end}}
Supported types: `gmail.send_email`, `gmail.archive_threads`, `gmail.unarchive_threads`,
`gmail.modify_thread_labels`, `gmail.create_filter`, `gmail.replace_filter`, `gmail.delete_filter`,
`gmail.create_label`, `gmail.update_label`, `gmail.delete_label`, `calendar.create_event`, `calendar.update_event`,
`calendar.delete_event`, `google_people.contacts`, `contacts.batch_mutation`, `slack.mark_conversation_read`,
`slack.send_message`, `apple_notes.create_note`, `apple_notes.update_note`, `apple_contacts.create_contact`,
`apple_contacts.update_contact`, `apple_contacts.merge_contacts`, `android_messages.send_message`,
`apple_messages.mark_read`, `screen_timelapse.purge_moment`, `printer.print_document`, `resideo.set_thermostat`,
`pdw.mutation_policy`, `google_drive.upload_file`, `google_drive.create_folder`, `google_drive.add_permission`,
`google_drive.update_permission`, `google_drive.remove_permission`. The help call is
authoritative when this list and it disagree.

## Rules

- **Google Drive:** `google_drive.upload_file` takes `name`, `parent_id`, `mime_type`
  and `data_base64` (20 MiB maximum). `google_drive.create_folder` takes `name` and
  `parent_id`, plus optional `initial_permissions`: an array of sharing objects with
  `permission_type`, recipient (`email_address` or `domain` when applicable), `role`
  and explicit `send_notification_email`. This creates AND shares the folder under
  one approval, without waiting for sync. Use the synced account and ids from
  `base_google_drive.files` for existing destinations. `google_drive.add_permission`
  shares a file or folder with a `user`, `group`, `domain` or `anyone`, with `role`
  `reader`, `commenter` or `writer`, and an explicit `send_notification_email` boolean.
  `google_drive.update_permission` / `google_drive.remove_permission` name a
  `permission_id`, its `permission_type`, recipient and `expected_role`; a changed
  permission is refused. No ownership transfer. Folder permissions affect children.
  Pending bytes stay in private S3 and expire after seven days (rejected and withdrawn
  uploads too). Re-proposing an upload-only request that failed terminal, was rejected,
  withdrawn or expired stages fresh bytes and asks for a new approval; live/successful
  requests still deduplicate. An expired pending proposal is withdrawn atomically.
  A reviewer-edited expired proposal needs explicit replacement with its revision.
  S3 connectivity failures before any Drive write retry; missing bytes report
  "staged bytes expired; propose again".
- **Google's answer got lost:** an email, draft, calendar event, contact or Drive item is
  sent once. PDW then looks for it: found is `succeeded`, else `failed_terminal` with "may
  have been sent" or "may have applied". Check Google before proposing it again.

- **A batch is reviewed as the thing it is about**, so propose one request per intent
  (one archive batch, one reply) rather than many single-item requests, and give each
  entry the context the reviewer needs. Gmail thread batches render as an inbox; Slack
  mark-read batches as conversations with permalinks; calendar proposals on a day grid
  with conflicts flagged.
- **Email as Zach:** preserve CC lists on replies, reply in the thread you found, and
  never send from a guessed account. To reply, set `message.reply_to_message_id` to the
  `base_gmail.messages.message_id` you are answering: PDW files the reply in its thread
  and builds the headers and quote from that message (`reply_to_thread_id` alone answers
  the thread's latest message). Never set `in_reply_to`/`references`; they are refused,
  as headers without the thread start a new conversation. To forward, set `message.forward_message_id` to the
  original's `base_gmail.messages.message_id` and write only your note: the `Fwd:`
  subject, Gmail's forwarded block and the original's attachments are added for you. The reviewer can edit an email, and most other
  kinds of request, before approving it,
  drop one item from a batch without denying the rest, or mark a dead request superseded.
- **Email attachments:** set `message.attachments` to an array of
  `{filename, content_type, data_base64}` (standard base64 bytes, not a path or URL).
  Maximum 100 files / 20 MiB decoded total per message. The proposal snapshots the
  files for review and sends the approved bytes with either a send or draft.
  {{if .CLI}}For large payloads, use `pdw call propose_mutation < proposal.json` rather than a shell argument.{{end}} Variants
  inherit the base attachments; set a variant's `message.attachments` to override, or
  `[]` to remove. Reviewers can download, add or remove files in the web editor.
- **A proposal is never edited after it is proposed; it is replaced or withdrawn.** To
  correct one, propose the corrected request with `replaces_request_id` and
  `replaces_reason`: while the old request is still pending it is withdrawn in the same
  transaction, so the reviewer can never approve both and send the same thing twice; if it
  failed or was denied it is linked as superseded; if it was approved or has already run
  the proposal is refused with its status — do not re-propose it, say what is wrong. To
  take a pending request back with no replacement (done by hand, wrong account, overtaken
  by events), {{if .CLI}}`pdw call withdraw_mutation --data '{"request_id": "...", "reason": "..."}'`{{else}}`withdraw_mutation` with `request_id` and `reason`{{end}}.
  A reason is required on both paths and is shown to the reviewer. Once a reviewer has
  edited a request its `revision` moves, and you must pass the revision you read
  (`replaces_revision` / `expected_revision`) or the call is refused: never take back a
  version a human is still changing. Withdrawing removes work from the queue and never
  runs anything; approval and execution stay with the human and the workers.
- **Gmail filters and labels:** read what exists first in `base_gmail.labels` and
  `base_gmail.filters` (`is_deleted = 0`). A filter is `criteria` (from, to, subject, query,
  negated_query, has_attachment, size) plus `action` (label names in `add_labels` /
  `remove_labels`, `create_and_add_labels` to create one, and the booleans `skip_inbox`,
  `mark_read`, `star`, `mark_important`, `never_important`, `never_spam`, `trash`, plus
  `category`); label names resolve to ids at execution. Forwarding is refused. A filter only
  touches **new** mail: to move what is already there, add a `gmail.modify_thread_labels` /
  `gmail.archive_threads` batch for those threads in the same request (the review shows how
  many recent threads match; label and filter changes run first, in order). Gmail has no
  filter edit: `gmail.replace_filter` names the old `filter_id` and creates the new rule
  before deleting the old one. `delete_*` and `replace_filter` snapshot what they change,
  and the executor refuses if it changed before approval.
- **Slack as Zach:** `slack.send_message` posts through his own Slack session (never a
  bot) to a `conversation_id` from `base_slack.conversations`, to one person by `user_id`
  from `base_slack.users` (the executor reuses or opens the DM), or under `thread_ts` (a
  synced `base_slack.messages.message_ts`; needs `conversation_id`). Write Slack mrkdwn
  and `<@U…>` mentions, at most 4,000 characters, and reply where the conversation is —
  read it with `timeline.context()` first. The reviewer sees the recipient by name, the
  thread, and the warnings (not synced, archived, not a member), and can edit the words
  before approving; recipient and thread are not editable. One approval sends one
  message: a retry after a lost response finds its own `client_msg_id` before posting.
- **Apple Notes:** `body` replaces the whole note; `append_body` adds to it. Prefer
  `append_body` — the executor cannot tell an intentional rewrite from a stale read. A
  note is addressed by the bare UUID `base_apple_notes.notes.note_id`; a title is the
  note's first line, not a separate property. These run on a Mac, not in the cloud, so
  they wait for that Mac's next uploader cycle after approval.
- **Apple Contacts:** `marts_contacts.contacts` unions the Google and iCloud books
  (`source` says which). Write to Google with `google_people.contacts`; write to iCloud
  with `apple_contacts.*` (a card's `card_id`, `<UUID>:ABPerson`). Nothing copies one
  book to the other, so a contact that must exist in both needs a proposal for each.
  `update_contact` is additive — scalars are set, emails/phones/urls are added, nothing is
  dropped unless named in `remove`, and `append_note` is preferred over `note`.
  `merge_contacts` deletes the merged cards after copying their emails, phones, URLs and
  notes. It is refused unless each merged card shares an email or phone with the kept
  card (a name match never counts) and holds no address, date or photo the kept card
  lacks; a differing name or job field is kept in the note. The shared values are
  checked again on the Mac, and the merge stops if they changed. The review shows each
  card, what it shares and any conflict; the result records the pre-edit cards.
  An `update_contact` naming a card an earlier approved merge already deleted is applied
  to the surviving card (`redirected_from` in the result), so batching merges and updates
  from one snapshot is safe. Like Notes these run on a Mac and iCloud syncs the change to
  every device.
- **Texts as Zach:** `android_messages.send_message` sends one text and/or media attachment
  (photo, video, audio, document) from Google Messages on his Pixel (RCS, or SMS/MMS when
  the recipient has none; Messages decides) to ONE `recipient`: an E.164 phone
  (`+13105550123`), taken from `marts_contacts.contact_points` or a one-to-one `chat_key`
  in `base_android_messages.messages` / a handle in `base_apple_messages.handles` — never a
  number guessed from a name, and confirm the number belongs to the person before proposing.
  Emails (old iMessage handles) are refused. `text` is plain, at most 4,000 characters
  (optional when `attachments` is provided). `attachments` takes 1 file per message
  (`[{filename, content_type, data_base64}]`, at most 20 MiB decoded; for several files,
  propose one mutation per file in the same request). The review shows the number, the
  contact card(s) it is on, any media preview, the latest messages with it from either
  phone, warns on a stranger or a first text, and lets Zach edit the words before he
  approves. Automatic texts (covered by an `auto_approve` or delegated approval token, never
  texts Zach approves by hand) also enforce four server guards and refuse at once without
  queueing: a "stop" opt-out text blocks all bots until Zach clears it (globally or for one
  bot), a newer unread reply refuses unless `last_seen_message_at` (RFC 3339) names the
  latest message you read, the text feed must have checked in within 15 minutes, and at most
  2 automatic texts per hour per recipient are allowed across all bots. One approval sends
  one message: the phone checks Messages' database for the same text/media since approval
  before sending. `apple_messages.send_message` is retired (he left the iPhone on
  2026-10-23).
- **Group texts (introductions, plans with several people):** the same type with
  `recipients` instead of `recipient`: 2 to 10 E.164 numbers, not Zach's own. One message
  goes to the group conversation with exactly those people, and Messages starts it if
  none exists, so everyone sees every number and every reply. When Zach asks to
  introduce people or text several at once, propose one group text, never one-to-one
  texts standing in for it. The review names each member and warns on a stranger or a
  new group.
- **Mark texts read:** `apple_messages.mark_read` marks ONE one-to-one conversation read;
  `chat` is its `base_apple_messages.chats.chat_identifier` (E.164 phone, email, or short
  code like `72975`). No group chats. The Mac opens the conversation in Messages, so it
  runs only while porygon's screen is unlocked (it waits as `failed_retryable` until then),
  marks the whole conversation read, and sends read receipts where the sender has them on.
- **Delete a leaked screen capture:** `screen_timelapse.purge_moment` with `device`,
  `captured_at` (the exact `base_screen_timelapse.screenshots.captured_at`), optional
  `display_index` (omit for every display) and `reason`. Name the KIND of thing the frame
  showed in `reason` ("full card number on screen"), never the thing itself: the request
  is a timeline event. A moment that matches no row is refused. After approval the worker
  deletes the screenshots, the moment's accessibility tree, their readings, the
  `screen_capture` timeline event (when display 1 goes), what the agent runs that read it
  kept, and each stored file in Drive. Proposing an already purged moment is accepted only
  to clear a leftover run.
  The review counts other frames with the same bytes: propose those too. Files on the
  device and the backups on slowking are not touched.
- **Print a PDF:** `printer.print_document` with `filename`, `content_type`
  `application/pdf`, `data_base64` (the PDF, at most 20 MiB) and `page_count` (count it, e.g.
  with `pdfinfo`; a different real count is refused at print time), optional `copies` (1 to
  20) and optional `sides`. Omit `sides` for `one-sided`. Use `two-sided-long-edge` for
  book-style binding or `two-sided-short-edge` to flip along the short edge. The printer
  prints in black and white on US Letter. Render other formats to PDF first. Say in `reason`
  what the document is. The review shows the file, page count, copies, sides and sha256.
  One approval prints at most once: a job that may have
  printed fails "check the printer" and is never resent; to reprint, propose again with a
  different title or reason (an identical proposal returns the old request).
- **Change the thermostat:** `resideo.set_thermostat` with `device_id` (from
  `base_resideo.thermostats`), `heat_setpoint` and/or `cool_setpoint`, and `reason`. `hold` is
  `temporary` (default: until the next scheduled period, or until changed when no schedule is
on) or `permanent`. It does not change the
  mode (heat, cool, off). The review shows the temperature and mode now and warns when the mode
  makes the change do nothing. An approval over an hour old is not applied: propose again.
- **Never proposable:** door locks, garage doors and payments are forbidden types; the
  proposal is refused. **Policies** change only through `pdw.mutation_policy` (see its help):
  PDW, not you, decides whether a change only narrows (then it applies at once) or needs Zach
  (a new policy or grant, any widening, switching auto-approval on). Turning a policy off or
  the kill switch off always narrows, so do it when automation is misbehaving.
- **Approve now, run later:** any entry may carry `not_before` / `not_after` (RFC 3339 with a
  zone). A `resideo.set_thermostat` entry may also carry `precondition`
  `{"kind": "not_home", "within_minutes": 120}` (skipped, never run, when recent phone
  location is at home or missing); other types refuse a precondition. Zach approves a plan once; each step
  runs at its time. To drop an approved plan that no longer stands, {{if .CLI}}`pdw call cancel_mutation --data '{"request_id": "...", "reason": "..."}'`{{else}}`cancel_mutation` with `request_id` and `reason`{{end}}
  (only the bot, workflow or token that proposed it), then propose the new one.
- **Status lives in the warehouse.** The request's state, result and error are in
  `ops.upstream_mutation_operations` (readable by the query role for exactly this), and
  every proposal is a `mutation_requests` event on the timeline (search scope `mutations`).
  `blocked_missing_credentials` means a person must re-grant something; it is not
  retried.
- **A create or merge stuck `executing` is never re-run.** Its worker died after claiming
  it, and a replay would duplicate cards or delete gone ones. Do not re-propose it: report
  it. An operator closes it from warehouse evidence as `failed_terminal`, with
  `result_json.reconciliation.verdict` `superseded`, `not_applied` or `outcome_unknown`
  (a person must check the address book before anything is proposed again).
- **`result_json.outcome` `unknown`** on a failed row (the review reads `outcome_unknown`) means
  it may have been sent or applied: its answer was lost, or its worker crashed or stopped. Check
  the account before proposing it again, and leave a `failed_retryable` one alone: PDW still
  tries it.
- Do not retry one mutation across both surfaces{{if .CLI}} (CLI and MCP){{end}}; check the queue first.

## Record what you changed in a browser

An account change made by driving a browser (`porygon_cua` or any other) skips the review
queue, so record it, one call per change, right after making it:
{{if .CLI}}`pdw call record_browser_change --data '<json>'`{{else}}`record_browser_change`{{end}} with

```json
{"session_id": "<your agent session id>", "site": "portal.example.com",
 "action": "Changed the delivery address on one order",
 "permission_kind": "message", "permission_ref": "bot_message:123"}
```

- **It is not permission.** Get Zach's yes before the change. Nothing in PDW approves, runs or
  undoes a record, and browser calls never wait for one.
- `session_id` is `$CLAUDE_CODE_SESSION_ID`, `$ANTIGRAVITY_CONVERSATION_ID` or `$CODEX_THREAD_ID`.
- `permission_kind`: `message`, `email`, `schedule`, `workflow_run`, `mutation_request`, `grant`,
  or, honestly, `unclear` or `none`. `permission_ref` holds the ids that find Zach's words again; look
  the id up first, because `bot_message:` with nothing after it is refused.
- **No change made?** Send `{"session_id": "...", "no_change": true}` once, at the end.
  Browser use after a record needs a new one.
- **Never write page content, personal details, credentials, codes or links.** Markup, links, long
  numbers and known credential shapes are refused; a short code or copied sentence is not caught, so leave it out.
- A record cannot be edited. Record again with a `note` to correct one.

Records are in `ops.upstream_mutation_browser_changes`, beside the mutation tables but never in
them. `marts_ops.browser_change_health` has one row per browser session of the last seven days:
`finding` is `recorded`, `no_change`, `no_record`, `used_after_record` or `permission_gap`.

## Approval tokens: auto_approve your own task, or decide requests

Ask Zach for a temporary approval token rather than waiting on each request. Two modes:
`auto_approve` for your own scoped task (each `propose_mutation` you make inside the grant
lands approved at once; anything outside it or over its caps waits for Zach), and
`approve`, `reject`, `trim`, `cancel`, `supersede` to decide requests one by one
(delegated review, usually of other agents'). {{if .CLI}}The flow:

1. `pdw approval-token request --operation gmail.archive_threads --actions auto_approve
   --max-approvals 30 --ttl 1h --reason '<what and why>'` (or `--actions approve,reject`).
   Ask for the narrowest scope that works: one `--request` (not with `auto_approve`),
   named `--operation`s, or a `--provider`; add `--account`, and `--exclude-self` for
   review only. **Name the target of anything that reaches people:**
   `--allow android_messages.send_message:recipient=+15555550123` (repeatable; also
   `gmail.send_email:recipient`, `slack.send_message:conversation` or `:user`,
   `google_drive.add_permission:file` and `:grantee`, `calendar.create_event:attendee`,
   `resideo.set_thermostat:temperature=55-72` and `:device=DEVICE_ID`).
   Without it Zach is asked for ANY recipient. Sending, sharing and deleting are explicit opt-in: only a named
   `--operation` Zach confirms covers one; a standard operation's mailing, sharing or
   deleting payloads need `--allow-high-risk-payload <op>`, also confirmed by Zach. It
   prints a review link for Zach. To replace a pending ask (e.g. a different TTL or
   scope), pass `--replaces <old-id> --replaces-reason '<why>'` so the old ask is
   withdrawn atomically; to take a pending ask back with no replacement, run
   `pdw approval-token withdraw <id> --reason '<why>'`.
2. `pdw approval-token claim <id> --wait 15m` (exit 3: still waiting for Zach).
3. `auto_approve`: just `propose_mutation`; the response's `status` says `approved` or
   `pending_review`, and `auto_approve_refusals` says why it waits. Review: `pdw approval-token list --eligible`, `show <request>`,
   `approve <request> --expected-revision N`, `reject <request> --reason '...'`,
   `remove <request> <mutation>`. A token sees only requests inside its grant.
4. `pdw approval-token revoke` when the task is done.

`pdw call show_approval_token --data '{"id":"<id>"}'` reads your own ask's status. The
claim secret and the token live in `~/.config/pdw/approval-tokens/` (mode 0600) and are
never printed: do not cat, paste, log or pass them on a command line. A 403 or 409 is the
grant's edge, not an obstacle: leave that request for Zach.
{{else}}It needs the `pdw` CLI (`pdw approval-token --help`); MCP has only
`show_approval_token`, the read of your own ask.
{{end}}## Check status

The request key is `id`; operations link with `request_id`, and their type is `operation`.

```sql
SELECT r.id, r.status, o.id AS operation_id, o.operation, o.status AS operation_status, o.error
FROM ops.upstream_mutation_requests r
LEFT JOIN ops.upstream_mutation_operations o ON o.request_id = r.id
WHERE r.id = 'req_example'
ORDER BY o.request_index;
```
