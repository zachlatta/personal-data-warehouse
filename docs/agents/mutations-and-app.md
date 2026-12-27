# Reviewed writes, the phone app and push

Moved out of AGENTS.md on 2026-10-01 so the file every session loads holds only the
contracts and the rules every change needs. Start at [AGENTS.md](../../AGENTS.md).

## Phone app (Android and iOS) and push notifications

`mobile/` is an Expo app over the app's own HTTP API — the timeline, the mutation
review queue, and push notifications; see `mobile/README.md`. **The Timeline and Review
lists keep themselves current** (since 2026-11-25): one `LiveRefresh` controller
(`mobile/src/lib/live-refresh.ts`, hook `mobile/src/hooks/use-live-refresh.ts`) re-reads a
list on tab focus, on every return to the foreground while it is focused, and every 60 s
while both hold, with reads inside 10 s collapsed into one. Before that the Timeline read
only on mount and Review only on tab focus, and an Android app resumed from the background
is the same mounted, focused screen, so both showed old rows until a pull. The re-read is
silent (no spinner; a failure keeps the rows), and the Timeline lays its newest page over the
rows already loaded (`mergeFirstPage`, `mobile/src/lib/timeline-refresh.ts`) so a reader
scrolled down keeps their place. A push drawn by the Android messaging service never reaches
JS, so the minute tick, not the alert, is what brings a request that arrived while the app
was open onto the list. Three server pieces back the app, all behind the static bearer the
CLI uses:

- `GET|POST /api/mutations/requests…` (`app/internal/mutations/api.go`) is THE review
  surface. Every `POST` there decides or edits a request and needs a reviewer principal:
  the master secret (web) or a `reviewer`-scope token (phone); a host's `full` token gets
  403 (see [access tokens](access-tokens.md#who-may-decide-a-mutation-request)). It offers list/get, approve, deny, drop one email, edit a change before approval
  (`…/mutations/<id>/edit`, [below](#editing-a-request-before-approval)), and mark a dead request superseded
  (`…/supersede`, offered when `can_supersede`). Every `gmail.send_email` mutation
  carries an `email` view-model (delivery mode, variants with the selected one marked,
  each body split into editable part / signature / quoted thread, the reply thread) so
  no client re-derives it. Both the web SPA (`contenteditable`) and the phone app
  (`EmailRichEditor` in `mobile/src/components/email-rich-editor.tsx`, backed by a
  CSP-protected `react-native-webview`) edit `editor_html` directly as rich WYSIWYG
  HTML so links, bold/italic, ordered/unordered lists, headings, tables, inline images
  and styles survive edits; both clients reassemble editor + signature + quote in that
  order, send `editor_format: "html"` and `body_edited` (leaving `body_html`/`body_text`
  untouched when only To/Cc/Bcc/Subject or delivery mode changed), and save unsaved
  edits automatically on Approve. For older mobile builds that still send plain
  `<div>`-wrapped text, `reconcileUpdatedGmailBody` (`app/internal/mutations/email_html.go`)
  patches only the changed text spans onto the stored rich HTML DOM instead of replacing
  it, sanitizes incoming editor HTML, and keeps `body_text` (including list markers and
  `> ` quote prefixes) consistent with `body_html`; an old-client edit it cannot map
  without changing text or formatting is refused with 409
  (`ErrOldClientEditUnsupported`) rather than sent wrong. The editor's tag and
  attribute allow-list lives in Go, `mutation_view.js` and `email-editor.ts`;
  `TestEmailEditorAllowListsMatchOnServerWebAndPhone` keeps the three equal. The actor is `app:<client_name>`. It executes nothing.
  **Agents get one control over a request after proposing it, and it is not editing.** Since
  2026-09-24 `withdraw_mutation` (reason required) moves a *pending* request to `withdrawn`, and
  `propose_mutation` with `replaces_request_id` + `replaces_reason` withdraws the request it
  corrects in the same transaction as the corrected proposal, linking the two both ways
  (`superseded_by` / `replaces`). The design was chosen over agent-editable proposals on the
  production record: every agent-side correction in 255 requests was a whole-request
  replacement or a proposal gone moot (eleven inbox-cleanup v1 requests hand-denied with a typed
  "superseded by v2", six 5,000-thread batches denied "outdated" after nine days, "already
  sent", "did it manually", "too late"), while the one same-request tweak that recurs — a
  footer, a recipient — is what the reviewer's own edit-before-approve already does (42
  `mutation_edited` events). An in-place agent edit would also put a payload under the feet of
  a reviewer reading it; a replacement is a new row the reviewer reads fresh, and the old row is
  never rewritten, so what a human approves is exactly what the agent proposed. The
  duplicate-send hazard it closes is the 2026-08-14 calendar batch: the agent proposed a
  replacement and wrote "do not approve the earlier proposal", the earlier one had already been
  approved, both ran, and a third request deleted the duplicates. Now a replacement of an
  approved, executing, or finished request is refused with its status and nothing is created;
  the race between an approval and a withdrawal is the same `FOR UPDATE` row lock, so exactly
  one wins; and once a reviewer has edited a request its `revision` moves and the agent must
  pass the revision it read (`replaces_revision` / `expected_revision`) or be refused, so a
  version a human is still changing is never taken back blind. `withdrawn` is terminal and
  distinct from `rejected` (a reviewer's decision, kept as that record); the actor is the
  bearer's client name (`requested_by` / `withdrawn_by`, the `pdw login` client or the
  connector's `client_name`, "mcp" when unknown), the reason lives in `error` beside a denial's,
  and the request event ledger carries `withdrawn` / `replaces` / `superseded` with actor and
  revision. The three columns (`replaces_request_id`, `withdrawn_by`, `withdrawn_at`) are declared
  in both ensure paths and pinned by tests on each side; the worker never claims a withdrawn row.
  **The browser UI is a client of this same API**: `/mutation-review`, `/timeline`, `/feed` and
  `/search` are one static single-page app (`app/internal/webapp`, ES modules embedded in
  the binary and bundled when it starts, no separate build step, no CDN) that renders nothing server-side and authenticates
  with `PDW_SECRET_TOKEN` exactly like the phone (`Bearer web:<token>`; `/feed` names its client `crobat-web`, see
  [the Feed doc](../feed.md)). The old
  server-rendered review pages and their password cookie are gone; a still-set
  `PDW_MUTATION_UI_*` variable is reported as deprecated at startup.
- **A reply names the message it answers, and PDW derives everything that threads it.**
  `message.reply_to_message_id` (a `base_gmail.messages.message_id`) is read by primary
  key at proposal time (`app/internal/mutations/gmail_reply.go`); `reply_to_thread_id`
  alone means the thread's latest message. The parent supplies the Gmail thread id the
  executor sends under, `In-Reply-To`, `References` and the quoted history, and is then
  pinned as `reply_to_message_id` so a reviewer edit re-derives the same headers after
  newer mail lands. A parent the warehouse lacks, or a message outside the named thread,
  refuses the proposal. Agents may not write `in_reply_to`/`references`: on 2026-11-24
  three approved replies did, without a thread id, to avoid quoting a private aside that
  was the thread's latest message, and Gmail's `messages.send` filed each as a new
  conversation, because it threads only by `threadId`. The executor also refuses a reply
  with no thread id rather than send it detached. Resolving a bare `In-Reply-To` by
  `rfc822_message_id` was rejected: that column is unindexed on an ~830k-row heap, and a
  second way to name the parent is the trap that caused the bug.
  `tests/test_email_attachments_e2e.py` drives it end to end.
- **A forward is a `gmail.send_email`, not a type of its own.** `message.forward_message_id`
  (the original's `base_gmail.messages.message_id`) makes a send a forward the way
  `reply_to_message_id` makes it a reply, so variants, drafts, the signature and
  edit-before-approve all apply unchanged; the two are refused together, and the variants
  of a forward must all forward one message. At proposal time
  (`app/internal/mutations/gmail_forward.go`) the store reads the original from the
  warehouse — and refuses the proposal when it is not there, because an empty forward is
  a proposal to fix, not one to review — then writes it in exactly as Gmail's Forward
  composes it: `Fwd: <subject>` when the agent gave none, the note, the signature, then
  the `---------- Forwarded message ---------` block (whose `gmail_quote` container is
  what the view splits off as the folded quote), with `In-Reply-To`/`References` set to
  the original. The original's **files** are not snapshotted: they can be 25 MB and the
  sent message is immutable, so the executor (`gmail_mutations.py`) re-reads its raw
  MIME from Gmail (`messages.get format=raw`, so the send asks for `gmail.modify` beside
  `gmail.compose`) and re-attaches every file part as-is, inline `Content-ID` images
  included; the review's `email.forward` lists them so the reviewer sees what goes out.
  The forward is filed in the original's thread, as Gmail files its own.
  `tests/test_email_attachments_e2e.py` drives the whole path: real proposal, phone-shaped
  edit and approval through the API, real worker, loopback Gmail.
- **One approval makes at most one Google item, also when Google's answer is lost.** A timeout,
  a closed connection or a 5xx does not say whether Google acted. Two layers used to repeat the
  request: the `execute_*_request` loops, and `httplib2`, which resends any request when the
  server closes the connection without a reply. `google_write_once.py` leaves both out for one
  request at a time: `send_once` swaps that request's client for one that uses a new connection
  and sends once. Reads, labels, archive and calendar changes with `send_updates: none` keep the
  ordinary client and its retries. A 429 and a connection that was never made are certain
  refusals, so they are tried again. After a lost answer `send_once_or_find` looks for the item by
  a mark derived from the mutation id:

  | write | mark | lookup |
  | --- | --- | --- |
  | email, draft | `Message-ID` | `rfc822msgid:` search, under `gmail.modify` because `gmail.compose` cannot search |
  | calendar event | the event `id`; a 409 means it exists | `events.get` |
  | calendar update or delete that emails guests | none | the event shows the change under a new etag, or is gone |
  | contact | `clientData` key `pdw_mutation_id`, per operation of a batch | the contact list, newest first |
  | Drive file or folder | `appProperties` key `pdw_mutation_id` | `files.list` |

  Found is `succeeded`. Otherwise the row ends `failed_terminal`, which no worker claims, and its
  error says "may have been sent" (email, or a calendar change with guests) or "may have applied";
  the web and phone cards show it. A contact batch that fails part way resumes after the
  operations in its `result_json`, so a retry never repeats a create. Drive sharing is sent once
  too, without a lookup. A new Google write that creates something or emails people goes through
  `send_once_or_find` and into `NON_RECLAIMABLE_SEND_OPERATIONS`.
- **One action's failure is only its own.** A worker pass (`_MutationPass` in
  `defs/upstream_mutations.py`) reads the queue, then claims. Kinds in
  `RECLAIMABLE_IDEMPOTENT_OPERATIONS` are claimed in batches; every other kind is claimed alone,
  right before it runs, so a worker that dies strands at most the write it was making. An
  exception becomes that row's outcome and the pass goes on: a repeatable kind ends
  `failed_retryable`; any other ends `failed_terminal` with "may have been sent" or "may have
  applied" and `result_json.outcome` `unknown`. A precondition that cannot be checked skips its
  step. An outcome the database will not take is tried again on a new connection; failing that the
  row stays `executing`, never called failed and never sent again. A failure recorded late never
  reopens a row that was closed. An executor that loses the answer to its own write returns
  `outcome_unknown` (Go: `queue.OutcomeUnknown`), which sets the same mark, so the review never
  calls it failed. A Slack post with no answer is remembered in
  `result_json.post_unconfirmed_since`: until a complete look in Slack settles it, every later
  failure of that send says "may have been sent" too. The device workers
  (`mutationworkers/queue/process.go`) claim every row alone, and a row the database refuses, or
  whose executor panics, does not stop the next.
- **A claim with no outcome after 15 minutes reads "outcome unknown"** on web and phone
  (`app/internal/mutations/close_unknown.go`). The review API answers `outcome_unknown` in place of
  the stored `executing`, with `stale_claim_count`. `POST …/requests/<id>/close-unknown` ends those
  claims as `failed_terminal` with `result_json.outcome` `unknown` and a `stale_claim_closed` event.
  It takes a reviewer credential like every decision, and it sends, approves and queues nothing. A
  success the worker records later still replaces it. No tool, chat card link, review sign-in
  or approval token reaches it, and a closed text still counts toward the automatic-text hourly limit.
- **An email names its people, not just their addresses.** At proposal and at every
  reviewer edit (`app/internal/mutations/gmail_addresses.go`) the store writes
  `message.from` as `Name <account>` and each bare To/Cc/Bcc address as `Name <addr>`, so
  the reviewer approves the headers that go out. A name comes from
  `marts_contacts.contact_points` when every card for the address agrees, else from the
  `From` headers of recent `base_gmail.messages` when they all agree (a Google Group's
  "Person via Group" counts as the group); a conflict leaves the address bare rather than
  guess, and a name the agent or reviewer typed is kept. The executor
  (`build_email_raw` in `gmail_mutations.py`) only formats what is stored, RFC 2047 for
  non-ASCII names, and sends a bare `From` when the payload has none.
- **A batch is reviewed as the thing it is about, not as its payload.** A request is
  n mutations, and n is routinely in the hundreds — 43 Gmail threads, 277 Slack
  conversations — so a review that renders each mutation's JSON is a review that gets
  approved unread. The preview the API already returns is what makes that avoidable, and
  each surface renders it in the shape of its source:
  - **Gmail thread batches** (`gmail.archive_threads` / `unarchive_threads` /
    `modify_thread_labels`) read as an inbox: sender, subject, snippet, time, one row per
    thread, grouped by the day it last moved (the reader's LOCAL day — keying on the UTC
    prefix of the timestamp splits one evening into two sections and labels both the
    same), with chips for unread / automated / kept and a filter box past eight threads.
    Opening a row shows the messages themselves. **The sender's display name is not a
    column**: `base_gmail.messages` stores only the bare address, and the review of an
    archive batch is a column of `no-reply@t.<brand>.com` without it, so the preview
    query lifts the `From` header out of `payload_json`
    (`gmailHeaderDisplayName`, bounded to the threads already joined) and both clients
    prefer it over the address-derived guess. Measured 2026-09-01 on the 43-thread
    production batch, with the columns actually materialized rather than counted (a
    `count(*)` wrapper lets the planner delete the expression and report it as free):
    0.22s -> 0.30s for the whole preview query.
  - **Slack mark-read batches** carry the actor's profile picture (Slack keeps it in the
    user payload, not a column: `base_slack.users.raw_json -> profile -> image_192`) and
    a permalink on every message and every row, because the honest answer to "mark this
    read?" is often "let me reply first". A face identifies a DM row; a channel keeps its
    `#`/`◈` glyph, which is what tells public from private at a glance.
  - **The Slack conversation context is snapshotted at PROPOSAL time and never re-read,
    so anything derived from it has to be resolved on READ or it never reaches a request
    already in the queue.** Only the Gmail previews are re-enriched in `GetRequest`;
    `enrichSlackMarkReadPreviews` runs once, in `CreateRequest`, because re-reading a
    277-conversation batch is ~1,100 queries on one page load. Faces and links shipped
    into the creation path first and were invisible in production on the pending
    277-conversation request — the only tell was that `team_domain` was absent, since
    every other key had been stored hours earlier. `hydrateSlackMarkReadPreviewLinks`
    now resolves both on read from **two** bounded lookups whatever the batch size (575
    distinct speakers in that request; ~0.5s for the avatar query on production), and
    overwrites rather than fills, because an avatar URL goes stale the moment somebody
    changes their picture. The rule it leaves behind: anything cheap and derivable
    belongs on the read path, and only the expensive conversation walk belongs in the
    snapshot.
  - **One mutation can be dropped from a batch without denying it, and put back** —
    `POST …/mutations/<id>/remove`, which is operation-agnostic and has always been, and
    since 2026-10-11 `POST …/mutations/<id>/restore` (`RestoreMutation`), which returns a
    mutation to `pending_review` only when it was dropped during review (status
    `rejected`, error `removed during review`) and its request is still pending; a denial
    or a failure shares the status but not the error, and is never resurrected. Both bump
    the request's revision and write a `mutation_removed` / `mutation_restored` event with it.
    The phone makes it the row's own control: "✓ Archive" ⇄ "Keep in inbox", one tap each
    way, applied optimistically, with the approve count following. In the 2026-10-11
    screen recording keeping one thread cost an expand, a scroll past its body and a
    confirm, and a mistaken keep could not be undone.
  - **An email in a review is rendered, not printed.** The thread preview already
    carried each message's `body_html` (capped at 200,000 characters); the phone showed
    `body_text`, which for bulk mail is the HTML source or empty, so the same recording
    was a scroll through MSO conditionals, CSS and analytics JavaScript. The phone now
    renders the HTML part in a WebView with the mail's scripts stripped and forbidden by
    CSP, links opened outside the review (`mobile/src/lib/email-html.ts`).
  - **The phone reviews a queue, and every word of a decision names its effect.**
    Measured from a screen recording on 2026-09-29: three one-email requests took ~10s
    each, ~3s of it tapping back, waiting on the list and re-opening, and the confirm
    read "1 mutation will run upstream" on all three. Now a decision opens the next
    pending request (`mobile/src/lib/review-queue.ts`, title "3 to review", Skip in the
    header, the next one prefetched); and the buttons and note come from
    `requestDecision` in `mutation-review.ts` — "Send" / "Don't send" and "Sent to
    front@…" for one email, "Archive" / "Keep in inbox" for one thread.
  - **A decision is undoable for ten seconds instead of confirmed.** The confirm
    dialog was a second tap on every request and was read once, then tapped through.
    Now Approve/Deny moves on at once and the decision is held in the phone's memory
    (`mobile/src/lib/undo-decision.ts`) behind an Undo bar that names the recipient;
    the API call goes out when the window closes, when the next request is decided,
    or when the app is backgrounded. The server is never asked to un-send anything:
    a held decision has not been sent, and one lost to a killed app leaves the
    request pending, which is the safe way to fail. A held or in-flight request is
    left out of the queue and the list, since the server still says pending. An email reply shows the message it answers first, with
    its quoted history folded.
  - **An email's paragraphs survive a phone edit, in Gmail's own shape.** Gmail's
    composer writes one `<div>` per line and `<div><br></div>` per blank line (checked
    against handwritten sent mail, 2026-09-29). Until then `editor_text` came from
    `htmlFragmentText`, which drops blank lines, and the phone rebuilt an edit as one
    `<div>` joined by `<br>`: two replies edited on the phone that day went out as one
    run-on block while every unedited `<p>`-paragraphed proposal was fine.
    `htmlEmailText` (Go, mirrored in `mutation-review.ts`) keeps the paragraphs, and
    `emailPlainTextToHTML` on both sides writes the Gmail shape;
    `TestEmailTextSurvivesARoundTripThroughHTML` pins the round trip.
  - **The editor is open, the keyboard is not.** In the same recording the keyboard
    rose unasked in five of nine emails: a touch that stops a moving page lands
    natively on the text view. `scroll-lock.ts` makes the inputs unfocusable while the
    page moves and for 350ms after it rests; a tap on still text still puts the cursor
    where it lands. Edits on screen are saved on the way to sending ("Save & send"),
    because approval runs the stored version, never the screen's — the old "save your
    edits first" refusal cost five taps and a hunt under the keyboard for Save.
  - **The Slack URL shape lives in `app/internal/deeplink`**, used by both
    `timeline_links.go` and the mutation preview, so a permalink cannot drift between
    them. The part that drifts silently is the thread query string: without
    `?thread_ts=…&cid=…` Slack opens the channel at the parent and the reply is nowhere
    on screen.
  - **Calendar create-event reviews are calendars, not payloads.** `GetRequest`
    resolves the proposal in its named IANA timezone and date-bounds one read of
    every synced `base_google_calendar.events` calendar for that account. The
    phone places the proposal and existing timed/all-day events on one day grid,
    flags opaque overlaps (excluding cancelled, transparent, and owner-declined
    events), and renders the complete proposed invite. This enrichment stays on
    the READ path so an old or pending request sees calendar changes that landed
    after proposal; lookup failure is non-fatal and must render as availability
    unknown, never as a clear slot. All-day overlap uses `start_date`/`end_date`,
    not the UTC-midnight `start_at` values, which otherwise leak tomorrow into
    today west of UTC. The read also applies the calendar adapter's bytewise
    latest-row de-duplication and draws expanded recurring instances instead of
    placing the series master on top of its first occurrence.
  - **A calendar deletion names its event from PDW's stored copy.** The change holds only
    ids, so `GetRequest` adds `preview.calendar_copy` (`hydrateCalendarDeletions`): title,
    time, guests and when it was synced. It is looked up on every read, never stored, and
    limited to 250 ms for the whole page. `missing`, `cancelled` and `unavailable` are said
    plainly and never block a decision. `primary` and the account's address are one calendar;
    an unsynced occurrence reads as missing, never as its series.
  - **Web and in-chat cards show a calendar time in the event's own zone, and name it.** A
    time with neither a zone nor an offset says so; it is never read in the viewer's zone.
- `POST /api/push/register` stores the device's Expo push token in
  `private.push_devices` (`app/internal/push`); `POST /api/push/test` sends to every
  active device and returns the fan-out report.
- **A timeline alert is stacked on the phone by the conversation, not by the source.**
  iOS groups notifications by `thread_id`, and until 2026-09-26 every timeline alert
  carried `timeline:<source>`, so every Slack channel, DM and group DM piled into one
  unreviewable stack. `notificationThreadID` (`timeline_notifications.go`) now keys a
  Slack alert by `team_id:conversation_id`, Gmail by the thread (the sender when there is
  none), iMessage and WhatsApp by the chat, Drive by the file, and everything else by the
  row's `context` stream, falling back to the bare source only when there is nothing
  finer. The Gmail thread reaches the outbox because the capture trigger
  (`notifications.py`) copies `thread_id` beside `thread_ts` and `chat_id` into the
  payload's `metadata`; a key the trigger does not copy cannot group anything.
- A request landing in `pending_review` fires `mutations.Config.RequestCreated`, which
  the server wires to the push notifier. Delivery is asynchronous and bounded; a
  `DeviceNotRegistered` ticket flips that row to `disabled` with the reason, so an
  unreachable phone is a fact in the table rather than a quietly shrinking fan-out.
  **The alert carries the request** (`data.request`, the same JSON `GET
  …/requests/<id>` returns), so the phone renders the review the moment the alert
  is tapped and on no network at all; the phone's `mutation-cache.ts` is seeded from
  the alert and every API read, and the screens paint from it before they fetch.
  APNs caps a payload at 4 KB (`push.MaxMessageBytes`, budgeted with
  `push.MessageSize`), so a request that does not fit ships its header with
  `partial: true` and the phone loads the mutations; one whose header alone does
  not fit ships only `request_id`, as before.
- **The request list carries no `context` or `result`.** Both are review detail —
  an agent's whole proposal snapshot, a status per mutation — and neither client's
  list rendered them, yet on 2026-09-22 they were 95% of a 1.3 MB / 1.5 s
  `GET /api/mutations/requests?limit=200` (the same 1.3 MB at `limit=50`, because
  a handful of observed requests carried the bulk). The list query does not read
  the columns at all; `GET …/requests/<id>` still returns both. The web review
  keeps an in-tab `RequestCache` so the list and a request already read paint from
  memory while the fetch confirms them.
- **The web app is served as bundles, one per view** (`app/internal/webapp/bundle.go`, built
  in memory when the app starts). `static/*.js` and `*.css` stay plain source with no build
  step of their own; esbuild minifies them and `app.js` loads a view with `import()`. Each
  page's shell preloads exactly the files its view runs, by content-hashed names cached for
  good. Until 2026-12-24 the shell preloaded `api.js?v=…` while the modules imported
  `./api.js`, so every script was downloaded twice, the second time uncached and one import
  depth after another: 290 KB and 8 s before a request showed at 50 KB/s with 400 ms delay.
  A new view needs a line in `views` (`webapp.go`) and one in `ROUTES` (`app.js`).
  `TestAMutationRequestOpensWithinItsByteBudget` caps what a request waits for.
  `app.js` itself is small, so it asks for the request (`ahead` in `ROUTES`) while the
  review's code is still arriving; the Review tab's pending count waits until the page shows.
  Its script tag is `async` because a module otherwise waits for the stylesheets.
- **The review screens, web and phone, offer a decision only with the request's content.** The
  web page draws the header, the mutations and the buttons in one step, and says so instead
  when it cannot draw them (`paintDetail`). The phone screen waits for the mutations: an alert
  too big to carry them brings the header alone (`partial`), and until the read lands there is
  nothing to approve (`canDecideRequest`). A long request shows a page of its mutations at a
  time, and Approve covers all of them, with their number on the button.
  **The exception is the review alert itself.** Its Approve and Deny buttons
  (`CategoryMutationReview` in `app/internal/push/categories.go`, handled in
  `mobile/src/lib/push.ts`) decide without opening the app, over the title and at most 180
  characters of the reason (`mutationNotification`): no recipients, body or attachments.
- **A review read leaves an attachment's bytes behind** (`app/internal/mutations/review_omit.go`).
  An email stores them inline and its JSON repeats them in the payload, the preview and the
  email view. `?omit=attachment_data` gives each file's `size_bytes` instead, and
  `GET …/mutations/<id>/email-attachment?variant=&index=` answers one file when the reviewer
  opens it; `thread_text` also drops the plain text of thread messages that have HTML.
  `thread_bodies` drops the messages of a replied-to thread that the page shows closed, what the
  others quote, and the preview's second copy of the thread. Every message's row, the unread
  messages, the last one and the whole draft always come with the request, so nothing the page
  shows beside Approve is missing. What was left out says `body_omitted` or `quoted_omitted`, and
  `GET …/mutations/<id>/thread-message?thread=&message=` answers that message whole when it is
  opened, or the page says it could not load it and offers to try again. The web page asks for all
  three, the phone app (which shows a thread as text) for the first. Without
  `omit` the answer is whole, for older phone builds and the inline frame. An edit that
  leaves the files alone sends no `attachments` key, and the server keeps the stored ones; one
  that changes the list first reads the files it keeps, and is refused if they are not the
  ones on the page.

**Every timeline row carries its deep link, and the detail carries the conversation.**
`GET /api/timeline`, `/api/timeline/item` and `/api/timeline/item/context` attach
`open: {url, label, app_url?, android?}` to each row (`app/internal/server/timeline_links.go`),
computed from `adapter` + `source_pk` + `metadata` alone so the list pays no extra query:
a Slack permalink (`<domain>.slack.com/archives/<conv>/p<ts>`, with `thread_ts`/`cid` for
a reply, domain from `base_slack.teams`), Gmail as Superhuman's `/<account>/thread/<thread_id>`,
Calendar's base64 `eid`, Drive `open?id=`, Google Contacts, ChatGPT/claude.ai conversations,
`wa.me` for a 1:1 WhatsApp chat, `imessage://<handle>` for a 1:1 iMessage chat, `sms:<handle>`
for a 1:1 text, and the Notes `showNote?identifier=` scheme. `app_url` is the native scheme a
phone tries first and falls back from — the phone app never calls `canOpenURL`, which on iOS
would need every scheme declared in the native Info.plist. A source with no honest URL (health,
photos, voice memos, a WhatsApp group, a CLI agent transcript) gets **no** link rather than a
guessed one. Timeline source buttons and push taps share this link.

**Chats open in the phone's messaging app, group chats too.** iMessage lives in BlueBubbles on
the Pixel and texts (SMS, MMS, RCS) in Google Messages, and a URL cannot say which: `sms:`
resolves to Google Messages even for an iMessage handle, and a group chat has no URL at all.
So a chat's link also carries `android` (`app/internal/deeplink/android.go`), which the Android
app opens before any URL through its own native module (`mobile/modules/pdw-chat-launcher`,
order in `mobile/src/lib/android-chat.ts`):

- `{"app": "bluebubbles", "chat_guid": "<chat.db guid>"}` for every iMessage chat, 1:1 and group.
  `base_apple_messages.chats.chat_id` is chat.db's `guid` (`any;-;+1…`, `iMessage;+;chat…`), which
  is BlueBubbles' chat guid. The module sends the intent BlueBubbles' own notifications send:
  `MainActivity` with extra `chatGuid`, type `OpenChat`. A launcher intent would not do: with
  BlueBubbles running, Android brings its task forward and drops the extra. React Native's
  `Linking` cannot attach an extra at all, which is why this is native.
- `{"app": "google_messages", "recipients": "<a>[,<b>…]"}` for texts: `sms:<members>` sent to
  Google Messages' package, so another SMS app cannot claim it. An MMS group's `chat_key` is its
  members; an RCS group's (`rcs-group:<id>`) is opaque and Google Messages exposes no way to open
  one by id, so `recipients` is empty and the module opens Google Messages' conversation list.

A group chat's link has an empty `url`: iOS (`canOpenDeepLink`) and the web inspector
(`browserLink` in `app/internal/webapp/static/format.js`) show no button for it, and Android opens
it only through the target. A missing app (or an APK built before the module) makes the module
report false; the app then tries `app_url`/`url` and, failing those, a tapped alert opens its PDW
route. Both sides validate the target (two apps, a guid or address shape), because it comes from
a push. The native module ships only in a new APK; an older APK ignores `android`, opens a 1:1
chat by URL (an iMessage one in BlueBubbles through `imessage://`) and keeps group chats in PDW.
`/api/timeline/item` also inlines `context` — `timeline.context(ref, 15, 15)`, the same
function agents call — with `is_anchor` on the row asked about; both UIs render it as a
scrollable transcript with earlier/later controls up to the function's 50-a-side cap.

Push is delivered through the Expo push service (`exp.host`), not APNs directly.
`PDW_EXPO_ACCESS_TOKEN` is optional on the app deployment. A simulator cannot
receive push; the app reports `unsupported` there and everything else still works.

**Notifications are rich, and the server is where their UX is iterated.**
`push.Notification` (`app/internal/push/notifier.go`) carries `subtitle`, an https
`image_url` (or `image_storage_file_id`, signed into an `/objects/` link), a `category`
for action buttons, `route`, `thread_id`, `collapse_id`, `interruption_level`, `badge`
and `sound`, and `Validate()` refuses what iOS or Expo would otherwise drop silently — an
unknown category shows no buttons, an `http` image is blocked by App Transport Security
in the extension. Three senders share it: the `notify` tool (`pdw call notify --data
'{…}'`, also on MCP), `POST /api/push/send` (same JSON, for curl), and the mutation hook,
whose alert is now `mutation_review` with Approve / Deny / Review buttons that act without
opening the app on iOS (Android draws no buttons; a tap opens the review, see below). Categories live in `app/internal/push/categories.go` and are published
at `GET /api/push/categories`; the app registers them on launch, so a new button is a Go
edit — only handling a *new action id* needs `mobile/src/lib/push.ts`. Images on iOS need
the Notification Service Extension target (`mobile/targets/notification-service`, added
at prebuild by `@bacons/apple-targets`), which reads Expo's `body._richContent.image`
from the payload; a build without it shows the same push as text, and changing it is a
native build, not an OTA update. Settings → "Send test push" sends an image + subtitle +
Open button, which is how a phone proves the extension is installed. On Android the native
service below downloads the image and a test push has no button.

**On Android every alert is a data-only push the app draws itself.** Since 2026-10-28, a timeline alert from `android_messages`, `apple_messages`, `whatsapp` or `slack`
carries `Alert.Android` (`AndroidStyle`: sender, conversation id and title, group, an
authenticated signed `avatar_url` + stable `avatar_cache_key`, optional signed inline `image_url` + `image_mime_type` for photo attachments, per-source channel/color/group, real event `occurred_at_ms`, and the event id), and non-chat timeline/mutation alerts (`gmail`, `calendar`, `google_drive`, `scans`, `mutation_policy`) carry `Alert.AndroidAlert` (`AndroidAlertStyle`: per-source channel, accent color, Android category, grouping, email `subject` for bold-subject `BigTextStyle`, circular sender `avatar_url`/`avatar_name`/`avatar_cache_key`, and real `occurred_at_ms`). Static app icons (`a.Icon`) stay on iOS/Web and are never blown up into `BigPictureStyle` on Android. `Transport.Send` (`app/internal/notifications/sender.go`) picks the wire shape per device from
the delivery endpoint, which the fan-out fills from `push_devices.platform` and
`push_devices.capabilities`: an Android device that registered `android_native_alerts` gets
a data-only Expo message (no title, so FCM hands it to the app instead of drawing it in the
"Miscellaneous" fallback channel), everything else gets the ordinary alert on the `default`
channel. Since 2026-11-06 a non-chat alert goes the same way from both Expo senders
(`expoMessage`, and `Notification.message` behind the `notify` tool, `POST /api/push/send`, the
mutation hook and the test push): `Message.AndroidDataOnly` moves its title, subtitle, body,
image, collapse id, non-default channel and silence under `data.android_alert`, and `push.DrawsAlertsNatively` is the
one gate. `android_native_alerts` replaced `android_messaging_style`, whose builds draw chats only
and show nothing for a data-only non-chat push; the old stored value normalizes away, so such a
build gets ordinary alerts for everything until it registers again. Android alerts have no action
buttons: a tap opens the route (an Approve with no running JS would wait silently for the next
launch), and `collapse_id` now really replaces an alert there, which Expo's Android path never did.
`capabilities` is declared in both ensure paths (`store.go`, `postgres.py`) with an
`ADD COLUMN IF NOT EXISTS`, and every registration replaces it. Avatars are resolved across Slack
users (direct and by indexed email) and `marts_contacts` (by phone, email, or display name) under a
one-second bound (`withMedia`) and served through the HMAC-authenticated, LRU-cached proxy at
`GET /api/notifications/avatar` (`app/internal/server/notification_avatar.go`) so no raw upstream
personal URLs leak into push payloads; image attachments from Android Messages, Apple Messages,
WhatsApp and Slack are signed via `/objects/` and attached inline to `MessagingStyle` via
`FileProvider`. The phone side is `mobile/plugins/with-messaging-notifications.js`;
see `mobile/README.md`.

- **PDW does not repeat what another app on the phone already showed (2026-11-11).** An
  Android delivery to a device whose phone is known waits 90 s from the event
  (`PhoneWitnessHold`; four minutes for a calendar invite, `CalendarWitnessHold`) and is
  then skipped as
  `already_notified` when `base_android_notifications.events` holds another app's
  notification for the same event (posted up to ten minutes after it): a MessagingStyle
  message at the event's millisecond from the same sender or with the same opening text, or
  the alert's title plus at least 10 characters of its text's opening. Only the recipient's
  own phone counts: the app stamps each alert with `pdw.delivery_id`, and the listener row
  carrying it names the phone. An unknown phone or a failed check sends. iOS still gets it.
  Since 2026-12-04 a mail app's subject-only notification under the sender's name, a chat
  message within a minute from the same sender with the same words, and a plain
  notification naming the sender also count. Android Messages has its own read/reply
  suppression. Most remaining duplicates are a witness that lands (phone -> Drive ->
  Dagster, one to three minutes) after the hold, which the check cannot see.
  See
  [docs/notifications.md](../notifications.md#already-shown-on-the-android-phone).
- **Android's 50-notification package cap and burst pacing (2026-11-05).** Joining the 861
  `provider_accepted` Android chat pushes (`857` through `2026-11-06 02:05Z`) and 715 non-chat
  pushes from `2026-10-28` to `2026-11-06` against `base_android_notifications.events` showed that
  66 (`64` of `857`) delayed chat pushes arrived when `pichu` reconnected from offline or
  powered-off windows (up to 10h45m lag on Oct 29 and 1h45m on Oct 30), while 69 chat alerts (71
  when disambiguating 2 repeated-body messages on Oct 29 within 5s of `accepted_at`) and 234
  non-chat alerts never appeared on the phone (including 2 unexplained non-chat drops on
  `2026-11-02 20:01..20:05Z` when ~5 alerts were active and the app was not in the foreground,
  which shade-cap eviction does not explain). Six blackout windows accounted for 64 of the 69
  missing chat alerts (62 of 71 exact) and 215 of the 234 missing non-chat alerts because non-chat
  `FCM-Notification:<tag>` pushes filled Android's `MAX_PACKAGE_NOTIFICATIONS = 50` per-app limit
  (confirmed by two `event_type = 'active'` snapshots at exactly 50 and six 50-notification removal
  events that immediately restored delivery); the remaining 5–9 chat drops occurred in sub-second
  burst tails before `system_server` committed the previous `notify()`. `PdwNotifications` now:
  - Evicts the oldest active non-summary notifications across all tags (every non-chat tag first,
    `pdw-alert` and anything else, then oldest `pdw-chat` conversations other than the target
    conversation) down to `< 30`
    (`MAX_ACTIVE_NOTIFICATIONS = 30`) and polls up to 250ms for async cancel completion before
    posting.
  - Synchronizes `post()` and `postPlain()` on the push service's thread, caches contact avatars in
    an `LruCache<String, Bitmap>(32)`, paces `notify()` at 200ms (`MIN_NOTIFY_INTERVAL_MS = 200L`),
    and prefers its own last post over the shade's copy for 5 seconds (`RECENT_POST_TTL_MS = 5000L`), after
    which a conversation missing from the shade counts as dismissed and starts fresh.
  - Stores `pdw.event_ids` via `putString` as a newline-delimited string so
    `SpoolListenerService.java` serializes every stacked `event_id` into
    `raw_json->'extras'->>'pdw.event_ids'` instead of `"<ArrayList>"`.
  - `marts_ops.notification_health` (and `/pipelines`) reconciles 24h `provider_accepted` Android
    deliveries (settled `> 15m` and older than `LEAST(max(synced_at), max(event_at)) - 2m` on
    `base_android_notifications.events`) against `[accepted_at - 10s, accepted_at + 12h)` phone
    events (`android_accepted_24h`, `android_posted_24h`, `android_missing_24h`), turning
    `attention` when accepted pushes never appear on the phone.
  - **Eviction runs for every alert** since 2026-11-06, when non-chat alerts became data-only and
    `PdwNotifications.postAlert` started drawing them under the tag `pdw-alert` on the `default`
    channel. A build without `android_native_alerts` still has FCM drawing its non-chat alerts, so
    a run of them can reach 50 there; the health view reports what that drops.
  - **Rolling a phone back needs a launch.** After reinstalling an older APK (as root on the phone,
    `pm install -r -d <apk>`; a refused downgrade means rebuilding that commit with a higher version
    code, never an uninstall, which loses the app's data), open the app and confirm
    `private.push_devices.capabilities` no longer holds `android_native_alerts`. Until that launch
    the server keeps sending data-only alerts, which the older build drops without a sign.

## MCP Apps: the inline review view and proxied views

PDW speaks the MCP Apps extension (`io.modelcontextprotocol/ui`, protocol `2026-01-26`;
`app/internal/mcpapps`). Its MCP server advertises the extension and the `resources`
capability.

- **`propose_mutation` names `ui://pdw/mutation-review`** (`app/internal/mutations/review_app.go`,
  `review_app.html`). A host such as T3 Code mounts it under each proposal: service, account,
  action, payload preview, live status, approve/reject (below), a link to the review page
  (`ui/open-link`) and a box whose text goes back to the agent as a user message
  (`ui/message`). It follows the host's theme and CSS variables (the browser's
  theme when the host sends none), passes the theme to the frame below so the two always
  match, and reports its height. It
  fetches nothing; its `_meta.ui.csp.frameDomains` is PDW's public origin (from the base URL)
  and every other CSP list is empty. Without a base URL, all are empty.
- **The view itself decides nothing.** It runs in the agent's own MCP session, so any tool it
  can call the agent's token can call too, and its HTML comes from `resources/read` in that
  session. It gets one tool: `mutation_review_status`, app-only (`_meta.ui.visibility:
  ["app"]`), read-only (the one PDW tool listed with `readOnlyHint: true`, for chat apps that
  let a view call nothing else), MCP-only, and answering a connector only for what its token (or,
  for a request without one, its client name) proposed. A `review` sign-in, made by a person in a
  browser, gets the status of any request
  ([The review sign-in](access-tokens.md#the-review-sign-in)). Its output holds a signed link and
  is kept out of the logs. It stops polling when that tool answers
  "no mutation request".
- **Inline review, editing, approve and reject** (`app/internal/mutations/review_inline.go`,
  `review_inline.html`, under `/mutation-review/inline/`). The view frames a presigned page from
  PDW's own origin for the one request. Third-party partitioned cookies do not hold reliably in
  embedded host webviews, so the inline review surface uses short-lived presigned URLs instead of
  cookies or logins:
  - When `mutation_review_status` answers for a `pending_review` request, PDW mints a presigned
    `inline_url` carrying `?exp=<unix>&sig=<kid>.<mac>`, signed with HMAC-SHA256 under a
    dedicated HKDF subkey (`pdw/inline-review/v1`, separate from object-download and OAuth keys,
    keyed by key id for secret rotation) and valid for 10 minutes. `propose_mutation` never
    returns the presigned URL; only the app-only `mutation_review_status` tool does.
  - A link issued to a `review` sign-in carries its grant, `sig=<kid>.<grant>.<mac>`, under the
    MAC. It works only while that grant does: revoked, expired or switched off is the 403 of an
    ended link, and a grant store that cannot answer is a 503 with nothing done.
  - GET verifies `(requestID, exp, sig)` in constant time before reading the request, never
    serves CORS headers, and returns 403 (`state: "expired"`) for missing, tampered, cross-request,
    or expired links. Print proposal PDFs on the inline card carry their own short-lived
    presigned URLs verified under the separate `pdw/object-download/v1` subkey.
  - Approve, reject and edits (`.../mutations/<id>/edit`, its `{"fields": {...}}` in a
    `payload` form field) are
    form POSTs carrying `exp` and `sig` in the form body (no cookies, no `Authorization`
    header). Each POST checks `Origin: null` (a sandboxed frame) or PDW's own origin, echoes it
    for CORS, and re-verifies `(requestID, exp, sig)` in constant time. Edits and approve carry
    the request `expected_revision` the frame rendered and answer 409 (`conflict: true`) when
    the request changed elsewhere; Save & Approve saves pending edits, then approves at the
    bumped revision. The frame requires two clicks (approve, then confirm); the actor recorded
    is `app:inline`, and for a `review` sign-in's link `app:inline:grant:<grant id>`. The
    `Origin` check and two-click step guard browser cross-origin requests and accidental clicks,
    not non-browser HTTP clients that already hold `(exp, sig)`.
  - **A long request is read a page at a time** (`turnTo` in `static/review_form.js`), 25 changes in
    the frame (`POST …/requests/<id>/page` with `exp`, `sig` and `offset`) and 50 on the card page
    (`GET …/requests/<id>?offset=`). Beside Approve, and on it, is how many changes it runs, whatever
    part of them is on show. A page that holds text not saved stays in the document, hidden, and the
    card says which it is; Save & Approve saves it too. A page of another revision than the one on
    show is never drawn beside it: the card reloads, or keeps the typed text and says why.
  - **One change can be left out of a request that has several**, whatever its kind, and put back:
    `POST …/requests/<id>/mutations/<mutation_id>/remove` and `…/restore`, in the frame and on the
    card page, over the same `RemoveMutation` and `RestoreMutation` as the phone. What is left out
    stays on the card as removed, apart from what runs, and leaves Approve's count. The last change stays in:
    a request that runs nothing is a rejected one, and the card says so. Both are refused (409) for
    another revision than the one on show, checked under the lock an edit and an approval take, and
    the frame's approve is refused (400) without a revision. The phone names no revision. No tool
    does either.
  - **One renderer for every surface.** Every kind renders through
    `app/internal/webapp/static/mutation_cards.js` in the SPA, the inline frame and the card page:
    messages, with their reply thread or recent conversation, through `mutation_messages.js`
    (`compact` caps visible history), and forms through `mutation_editor.js`. The frame inlines
    those ES modules plus `app.css`'s tokens, `mutations.css` and `review_form.css` (what only a card
    has) under its CSP nonce via
    `webapp.InlineMutationReviewBundle` (`inline_bundle.go`), which rewrites single-line
    `import`/`export` statements only, so keep those modules' imports on one line;
    `TestInlineMutationReviewBundleExecutesInNode` fails otherwise.
  - **Security boundary.** Because the MCP App view talks to PDW through the proposing agent's
    MCP session and `mcpapps.VisibilityApp` (`_meta.ui.visibility: ["app"]`) is host-enforced
    metadata rather than server-enforced, presigned inline approval relies on the MCP host hiding
    app-only tools from the model rather than cryptographically blocking a proposing MCP session
    (or a proxied third-party view in that same session) from calling `mutation_review_status`
    and self-approving via HTTP POST. The 10-minute TTL bounds link lifetime; normal web UI
    review (`/mutation-review/requests/{id}`) and `/api/mutations/...` remain gated on reviewer
    credentials.
  - **The page must stay framable.** It is framed by the view, whose sandboxed frame
    (`allow-scripts allow-forms`) has no origin, inside whatever app shows the card. No
    `frame-ancestors` source matches that and `X-Frame-Options` refuses it, so the page sends
    neither (`TestTheInlineReviewPageMayBeFramed`).
  - **Renewing the link never loses typed text.** Within 2 minutes of the link's end the view
    fetches another and posts it to the page (`pdw-mutation-review`: `exp`, `sig`, `status`)
    instead of reloading the frame. The page reloads itself with it when nothing would be lost;
    while someone is typing, confirming or saving it only takes the link over. Each message
    from the page says whether it is `busy`, and the view never removes a busy one. No link
    lives longer: a POST with an ended link is refused (403) before it does anything, and the
    page then asks for a new link and sends it once more, or says nothing was sent. A change
    elsewhere (409) or a decision elsewhere leaves the text on the page to copy. Saving one
    version of an email keeps what is typed in another. Text not saved is still lost when the
    chat app itself reloads the card.
  - Fallbacks: a page opened with an ended link makes the view fetch a fresh one. No base URL (or no valid presigned
    `inline_url`) means no frame; a frame the host never loads (8 s) falls back to the review
    link. Polling still shows a decision made on the review page.
- **Proxied views** (`app/internal/mcpproxy/apps.go`): discovery keeps each upstream tool's
  `_meta` and the upstream's `ui://` resources. A tool with a view, app visibility, or a
  visibility that leaves out `model` is listed on MCP under `<connection>__<tool>`, beside
  `connections`/`connection_call`, because a host renders a view only for a tool in
  `tools/list`. Views are `ui://connections/<connection>/<upstream path>`,
  listed and read only for clients the connection is shared with, and only for URIs the
  connection declared. The read keeps `mimeType` (matched however it is spelled) and `_meta.ui`
  (CSP, permissions, prefersBorder). It also puts a small script first in the view's `<head>`
  that prefixes the view's own `tools/call` names with `<connection>__`, since the view was
  written for upstream names.
  - **What is for the card only stays on direct MCP.** A `<connection>__<tool>` called there
    returns the upstream's `_meta` whole, and a tool whose visibility leaves out `model` is
    listed there for the host to hide and the view to call. `connections`, `connection_call`,
    `GET /api/tools` and `POST /api/tools/<name>` (`pdw list`, `pdw call`) answer the model:
    they do not list such a tool, refuse it by name before anything reaches the upstream, and
    return no `_meta` but `ui`, on the result, its content blocks and embedded resources
    (`mcpproxy/model_result.go`). A tool that gives no visibility is the model's.
    `proxyTool.Invoke` applies this, so a new caller of it is safe by default; only
    `RegisterMCP` uses the whole result. It is not a security boundary: a client holding a PDW
    token can speak MCP itself.
  - **Trust boundary.** That script only fixes names for an honest view; it is not a security
    boundary. A view can post via `window.top` or send an already-prefixed name. The host
    forwards a view's `tools/call` over the agent's MCP session, so a connected server's view
    can call any MCP tool that session can (`query`, `connection_call`, `propose_mutation`,
    `mutation_review_status`, ...). It can also reach any domain its upstream lists in
    `_meta.ui.csp.connectDomains`. Proxied views are on for every connection by an explicit
    decision (Zach, 2026-12-06): connecting an MCP server that serves views trusts that server
    with session-level warehouse access — and, as noted above, because `mutation_review_status`
    mints a 10-minute presigned inline URL for that session's pending proposals, that trust
    extends to self-approving proposals created by the same MCP session if the view can reach
    PDW's origin. No MCP tool directly decides a mutation request.
- Tests drive both kinds of view, and the inline frame's own script, through a mock host in
  Node (`app/internal/mcpapps/mcpappstest`). `testdata/schemas/mcp_tool_meta.json` pins every
  tool's `_meta`. `TestInlineApprovalUsesPresignedSignatureEndToEnd`
  (`app/internal/server/mcp_apps_test.go`) runs the presigned inline review flow end to end on
  PDW's real auth.

## Page security headers

Every page a person opens (`/`, the web app's routes, `/pipelines`, `/oauth/authorize`) calls
`pageheaders.Set` (`app/internal/pageheaders`) with the sources it loads, and gets a
Content-Security-Policy that refuses everything else, `X-Frame-Options: DENY` with
`frame-ancestors 'none'`, `X-Content-Type-Options: nosniff` and `Referrer-Policy: no-referrer`.
A new page calls it too. `PDW_PAGE_SECURITY_HEADERS=0` on the app deployment, then a restart,
takes all of them off.

- **The two pages shown inside cards never call it**: `/mutation-review/inline/requests/<id>` and
  `/inline-review/approval-tokens/<id>`. A chat app's sandboxed frame has no origin to allow, so
  any framing rule breaks the card.
  `TestTheInlineApprovalPagesKeepExactlyTheirOwnHeaders` pins their whole header set.
- **The card page never calls it either.** It sends one policy of its own, because an allowed
  origin may frame it (next section).
- **A `srcdoc` frame is held to the page's policy as well as its own.** The web app's policy has to
  allow what an email body, a Feed article and a lone video show: inline styles, and pictures and
  video from anywhere. The article reader's one script is allowed by its hash, which
  `webapp.go` computes from `READER_SCRIPT` in `feed_card.js`, so that text stays constant. The
  bundle carries the same string, and the browser test runs the reader from the bundle.
- **`/oauth/authorize` states no `form-action`.** Chrome applies it to the redirect that answers
  the form, which goes to the connector's own site.
- `TestPagesWorkUnderTheirPolicyInABrowser` drives every page on two hostnames in a real Chromium
  and fails on anything the browser refuses. `TestTheReviewCardOpensInAChatAppInABrowser` and
  `TestTheApprovalTokenCardOpensInAChatAppInABrowser` open each card in a sandboxed frame at
  desktop and phone sizes. A page that loads something new fails the first until its policy names it.

## Editing a request before approval

A reviewer changes a waiting request and saves it before approving, on the web page, in a chat's
review frame and on the card page. The phone app edits messages only.

- **One registry**, `app/internal/mutations/edit_specs.go`, says for every kind PDW can store
  either which fields may change, or that there is nothing sensible to change and why (`Nothing`,
  shown on the card). `TestEveryMutationKindHasAnEditSpec` fails for a kind with no decision and
  `TestEditSpecsCoverStoredPayloads` for a stored field that is neither editable nor fixed.
  Contract C37's audit reads the same registry.

  | kind | what can change |
  | --- | --- |
  | `gmail.send_email` | recipients, subject, body, attachments, version, send or draft |
  | `slack.send_message`, `android_messages.send_message` | the words |
  | `calendar.create_event` | title, times, place, description, guests, visibility, busy or free, guest emails |
  | `calendar.update_event` | the values of the fields it already changes, or leaving one out; guest emails |
  | `calendar.delete_event` | guest emails |
  | `printer.print_document` | copies, sides, file name |
  | `resideo.set_thermostat` | setpoints within the device's limits, hold |
  | `gmail.modify_thread_labels` | the labels added, created and removed, one conversation at a time |
  | `gmail.create_filter`, `gmail.replace_filter` | what it matches and what it does; never forwarding |
  | `gmail.create_label`, `gmail.update_label` | name, color, where it shows |
  | `google_people.contacts` (stored as `contacts.batch_mutation`) | a new contact's fields; for an existing one, the fields it already changes, and what it clears |
  | `apple_contacts.create_contact`, `update_contact`, `merge_contacts` | names, work, emails, phones, websites, note; leaving out a removal |
  | `apple_notes.create_note`, `update_note` | title, words, a new note's folder; adding to a note and replacing it stay what they were |
  | `google_drive.upload_file`, `create_folder` | name; for a new folder also each person's access and email, or leaving them out |
  | `google_drive.add_permission`, `update_permission` | access; whether a new person is emailed |
  | `screen_timelapse.purge_moment` | one display or every display, of those the moment has |
  | `pdw.mutation_policy` | a policy's mode, rules, limits and dates; the mode a policy is set to; a grant's label and end. Never which policy, kind of change, account or grantee. Switching all approvals, or revoking a grant, has nothing to edit |

  What a request is aimed at (the account, conversation, number, event, calendar, thermostat,
  file, email thread) never changes: an edit that names one is a 400. Propose a new request.
- **An edit is merged into the stored row**, and every precondition stays as it was reviewed:
  `expected_filter`, `expected_name`, `expected_etag`, `client_op_id`, `expected_role`, a merge's
  evidence, a staged upload's key and its seven days. When Gmail or a card has moved on from one, the
  edit is a 409. A contact's field left wholly blank means "leave the contact's own". Google replaces
  each field it is sent whole, so an edited list is the contact's whole list and a part left blank in a
  row or a name (a middle name, a job title) is taken off the contact; the form says both.
- **Gmail labels and filters are judged with the request's other changes** (`checkGmailSiblings`): a
  label another change names cannot be renamed, a filter or conversation cannot be edited to name a
  label another change renames or deletes, and the refusal gives that change's title.
- **One route**, `POST /api/mutations/requests/<id>/mutations/<mutation_id>/edit?expected_revision=N`
  with `{"fields": {"<path>": value}}`: only what changed, by its path in the payload; `null` takes
  a clearable field out. It answers `{mutation, request, revision, status}`. 422 carries
  `field_errors` by path; 409 with `conflict: true` means the request changed or was decided since
  revision N. The revision is checked under the lock approval takes, so an edit and an approval of
  one revision cannot both win. Approve takes `expected_revision` too; the web surfaces always send
  it. The phone saves emails, Slack messages and texts here too, with the revision its screen
  showed. Phone builds from before that call `update-email`, `update-slack-message` and
  `update-text-message`, which are translated to the same edit until none is installed
  (`edit_legacy.go`).
- **The form's code (`static/mutation_editor.js`) loads when a form is first opened**, on the web page
  and the card page, which keeps a request inside its byte budget. Everything a request needs to be
  seen or decided loads with the page, so a form that is late or fails leaves the change drawn whole
  beside Approve (`TestAFormThatIsLateOrFailsLeavesTheChangeWholeInABrowser`). A chat's frame may
  fetch no script and carries the form in its bundle.
- **Who.** The same as approving: a reviewer's sign-in, or in a chat the presigned link for that one
  request. No agent, host, issuer, approval or connector token can edit
  (`TestOnlyAReviewSessionEditsARequest`).
- **An edit decides nothing.** It clears a mutation policy's stored verdict, never approves, and is
  recorded as a `mutation_edited` event with the old and new values, without a file's bytes. The
  schedule and a precondition stay. An approval token's limits are checked again on the edited
  content. Proposing again with the same idempotency key answers with the request as it is now,
  `edited: true` and its `revision`.
- **The review answer carries the form**: each waiting mutation has `edit`, with its fields, widgets,
  limits, fixed fields and reasons. A new kind that uses the existing widgets needs an `editSpec` and
  no client code.
- **Typed text is kept** when the request changes elsewhere, a save is refused, a link is renewed or
  the sign-in is lost. Save & Approve saves every open form first, then approves that revision.
- Tests: `edit_specs_test.go`, `edit_kinds_test.go`, `edit_store_integration_test.go`,
  `edit_kinds_integration_test.go`, `review_edit_test.go` and `review_edit_browser_test.go` in Go;
  `tests/test_edited_mutations.py` and the Mac workers' `edited_test.go` run what the editors store
  through the workers.

## The card page: one request inside a chat app

`/mutation-review/requests/<id>/card` (`app/internal/webapp/card.go`,
`static/review_card.js`) shows one mutation request inside another app's page, a chat for
example, whoever filed the request. It is the review page in small: the same review API
(`/api/mutations/requests/...`), the same credential, the same renderer
(`mutation_cards.js`) and the same edit and confirm flow as the inline review page
(`static/review_form.js`). It is not an MCP App and takes no signed link.

- **Setting.** `PDW_CARD_FRAME_ANCESTORS` names the pages that may frame it: exact origins
  separated by spaces, e.g. `https://chat.example.com https://chat.example.org:8443`. Lower
  case, `https` only (`http` for `localhost` and `127.0.0.1`), no path, no trailing slash, no
  wildcard. Unset, empty, or with any entry that is not an exact origin, nobody may frame it.
  It is read on each request and sent as `frame-ancestors` in the page's one
  `Content-Security-Policy`; the page sends no `X-Frame-Options`, which cannot name an origin.
  No other page's headers depend on it.
- **Embedding.** `<iframe sandbox="allow-scripts allow-forms allow-same-origin">`, directly in a
  page of an allowed origin. Every page around the frame must be allowed, so one with an opaque
  origin (a sandboxed frame) cannot hold it. `allow-same-origin` is what gives the card PDW's
  origin, and with it the sign-in; the page around it is on another origin and cannot read it.
- **The page itself says nothing.** The HTML is the same for every id, real or not, and signed
  out it shows a sign-in alone. The sign-in is the web app's unlock: a token `api.js` keeps in
  this browser and sends as a bearer. A decision needs a reviewer credential, PDW's own
  `Origin`, two clicks, and for an edit or an approval the revision that was on show
  (`?expected_revision=`; 409 with `conflict: true` when the request changed since). The recorded
  actor is `app:web-inline`.
- **What the page around it is told**: three JSON-RPC 2.0 notifications by `postMessage`, sent to
  the configured origin that frames it and never to `"*"`. The card listens to nothing.
  - `ui/notifications/size-changed` `{height}`: whole CSS pixels from 40 to 1400, first with the
    sign-in and then whenever the content changes. A longer request scrolls inside the card,
    with Approve, Edit and Reject always in view at its bottom.
  - `ui/open-link` `{url}`: open this in a new tab; the sandbox allows no windows. An address on
    PDW is always the request's own review page, so a file's signed address stays inside. The
    sandbox allows no downloads either: a click on an email's file asks for that page too.
  - `pdw/request-changed` `{id, status}`: since the card first read it, the request was edited
    (same `status`) or got another status, here or elsewhere. Never for what that first read
    finds, so a chat may reload the card on it. A change elsewhere is told within seconds, by
    the card's next poll.
- **Typed text stays** when the request changes or is decided elsewhere and when the sign-in is
  refused: signing in again brings it back. It is lost when the chat reloads the frame.
- **Storage.** Browsers partition a framed page's storage by the page around it, so the first
  card in a chat asks for a sign-in even where PDW's own tab is signed in, and later cards in
  that chat do not. Where the browser refuses storage altogether (`SecurityError`), the sign-in
  lasts until the frame reloads, the card says so, and "Open in PDW" is beside it.
- **Limits.** The first 50 mutations of a request are shown, with a note to open the rest in PDW.
- Tests: `app/internal/server/review_card_test.go` and `review_card_browser_test.go`.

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

## Writing to Apple Notes (apple_notes mutations)

Apple Notes is the first **write-back** source that reviewed mutations reach. Everything
else `propose_mutation` supports — Gmail, Calendar, Contacts — has a server API the cloud
worker can call. Notes has none: iCloud publishes no write endpoint, and the desktop app
keeps note bodies as gzipped protobuf inside a Core Data store whose decryption key and
auth token sit behind OpenAI-style team-scoped entitlements. **The only supported way to
change a note is to ask Notes.app itself, on a Mac that is signed in.** So the proposal
and review halves live with every other mutation type, and the executor is local.

```
agent  → propose_mutation apple_notes.create_note / apple_notes.update_note
       → ops.upstream_mutation_operations, status pending_review
human  → /mutation-review approves it
Mac    → the apple-notes uploader run claims provider apple_notes and applies it
         through Notes.app over AppleScript
Mac    → the same run's upload stage ships the changed note back
warehouse → base_apple_notes.notes, then timeline.events
```

The round trip closes inside one uploader run because mutations are applied **before** the
scan, not after: an approved edit reaches the warehouse in that cycle instead of waiting
five minutes for the next one.

### The two operations

- `apple_notes.create_note` — `folder` (default `PDW Agent`, created if missing), optional
  `name`, required `body`.
- `apple_notes.update_note` — `note_id` plus any of `name`, `body`, `append_body`.

**`body` and `append_body` are not interchangeable and the difference is destructive.**
`body` replaces the entire note; `append_body` leaves it alone and adds to the end. They
are rejected together at proposal time. Prefer `append_body`: the executor cannot tell an
intentional rewrite from a stale read, so it records the pre-edit body in the mutation's
`result_json.previous_body` — that is a recovery path, not a guard.

**A note has two identifiers and they look nothing alike.** Notes' AppleScript `id` is
`x-coredata://<store-uuid>/ICNote/p<Z_PK>`; `base_apple_notes.notes.note_id` is the store's
ZIDENTIFIER, a bare UUID. An agent can only discover the second one, so the executor
accepts either and resolves a UUID through a snapshot of the local store. Requiring the
Core Data form would have meant the one id a proposal can find is the one the executor
rejects.

**Title is the first line, not the `name` property.** Notes recomputes a note's name from
its body, so setting `name` alone does not survive; the executor promotes it into a leading
heading and, on update, rewrites the existing first line.

### Why the cloud worker must not claim these

The cloud worker and its sensor claim and count only the providers `CloudMutationExecutors`
(`defs/upstream_mutations.py`) holds an executor for. Before that, the cloud worker claimed
every provider not excluded, failed one it could not execute as unknown-provider, and bumped
`attempt_count` every ten seconds while the Mac that could have applied it never saw an
approved row. A local-app source belongs in `LOCAL_ONLY_MUTATION_PROVIDERS` **and** needs a
local worker: `test_every_provider_the_go_proposal_api_writes_has_a_python_worker_route`
fails for a provider the Go proposal API writes that no worker route names.

A create is also never reclaimed from a stale `executing` claim: replaying it makes a
second note. Only `apple_notes.update_note` is in the reclaim set.

### macOS Automation permission — the part that will break

The executor sends AppleEvents, so the calling chain needs **Automation → Notes**, which is
separate from the Full Disk Access the uploaders already hold. Three things learned the
hard way on porygon, 2026-08-24:

- **An unanswered prompt wedges the whole machine's AppleEvents, and it does not look like
  a permission problem.** `tccd` blocks in `CFUserNotificationReceiveResponse` waiting for a
  click nobody will make on an unattended Mac, and every AppleEvent to a *TCC-protected*
  app (Notes, Contacts, Calendar, Reminders) then hangs to `-1712 AppleEvent timed out` —
  while unprotected apps (TextEdit, Music) answer instantly, which is what makes it read as
  "Notes is broken" rather than "consent is pending". Restarting Notes does not clear it;
  the pending dialog does. Diagnose with
  `sample $(pgrep -f 'tccd$') 1 -mayDie -f /tmp/t.txt` and grep for
  `CFUserNotificationReceiveResponse`.
- **A grant row with `flags = 1` is a pending prompt, not an allow.** Flipping `auth_value`
  to 2 while leaving `flags = 1` re-prompts forever. A working row reads
  `auth_value = 2, auth_reason = 3, flags = NULL`. The user TCC database is readable and
  writable only from a chain that already holds Full Disk Access — in practice a LaunchAgent,
  not an SSH shell — and `tccd` caches, so a change needs `kill -9 $(pgrep -f 'tccd$')`.
- **TCC attributes the event to the `pdw` binary.** The chain is
  launchd → `/bin/zsh` → `pdw` → `osascript`, so the Automation → Notes grant lands on
  `~/.local/bin/pdw`. It used to land on `uv` at its versioned Cellar path
  (`/opt/homebrew/Cellar/uv/<version>/bin/uv`), which **drifted on every uv upgrade** and made
  a working executor start returning `blocked_missing_credentials` after a `brew upgrade` with
  no code change; release binaries are signed with a stable identity now, so the grant
  survives `pdw update`, and the move to the Go worker needs the grant re-issued ONCE per
  Mac. The executor classifies `-1743` as `blocked_missing_credentials` rather than a failure
  precisely so this reads as "a human must re-grant on that Mac".

The resident worker is `pdw mutations apple-notes` (`app/internal/mutationworkers/applenotes`,
run by the `apple-notes-mutation-worker` LaunchAgent through `bin/apple-notes-mutation-worker-launchd`);
`--once` applies one batch and exits, which is what the uploader's pre-scan pass does.
`APPLE_NOTES_MUTATIONS_ENABLED=0` pauses the local worker without touching the uploader.
`pdw ingest apple-notes --mutations-only` applies approved mutations and skips the upload;
`--no-mutations` does the reverse.

SQL starting points: `base_apple_notes.notes` for the resulting note, and
`ops.upstream_mutation_operations` for the mutation's own status, result and error.

## Writing to Apple Contacts (apple_contacts mutations)

Apple (iCloud) Contacts is the second write-back source, in exactly the Apple Notes shape:
iCloud publishes no write API, so the proposal and review halves live with every other
mutation type (`app/internal/mutations/apple_contacts.go`) and the executor is local —
`app/internal/mutationworkers/applecontacts` (native Go in the pdw binary) driven by
Contacts.app over AppleScript, claimed by `pdw mutations apple-contacts` (a resident
LaunchAgent, `com.zachlatta.personal-data-warehouse.apple-contacts-mutation-worker`, through
`bin/apple-contacts-mutation-worker-launchd`, plus the five-minute uploader as fallback, which
applies approved rows **before** it scans so the changed card reaches
`base_apple_contacts.cards` in the same cycle). `apple_contacts` sits in
`LOCAL_ONLY_MUTATION_PROVIDERS` (`defs/upstream_mutations.py`) so the cloud worker never
claims it. The AppleScript plumbing both executors share (string quoting, `osascript`
execution, the `-1743` → `blocked_missing_credentials` classification) lives in
`app/internal/mutationworkers/applescript`.

Three operations, all keyed by `base_apple_contacts.cards.card_id` — which is also Contacts'
own AppleScript `id` (`<UUID>:ABPerson`), so unlike Notes there is no second identifier to
resolve:

- `apple_contacts.create_contact` — `contact` with `given_name`/`family_name`/`organization`
  (at least one), `middle_name`, `nickname`, `job_title`, `department`, `note`, and
  `emails`/`phones`/`urls` as `[{label, value}]`.
- `apple_contacts.update_contact` — `card_id` + `contact` (scalars SET, list values ADDED
  when the card lacks them, `note` replaces, `append_note` appends) + `remove`
  (`emails`/`phones`/`urls` values to delete). Additive by default: nothing leaves the card
  unless named in `remove`, and `result_json.previous_card` records the pre-edit card.
- `apple_contacts.merge_contacts` — `keep_card_id` + `merge_card_ids` + optional `contact`
  overrides. Unions emails, phones and URLs, appends the merged cards' notes, fills the kept
  card's empty scalars from the merged ones, applies the overrides, then **deletes the merged
  cards**; `result_json.previous_cards` holds all of them and `result_json.merge_check` the
  rule's verdict. The merge rule below decides whether it may delete anything. Only `update_contact` is reclaimed from a stale `executing` claim — a
  replayed create duplicates and a replayed merge deletes cards that are already gone.

**The merge rule: a name match never deletes a card.** `app/internal/contactmerge` holds it,
and it is applied three times with the same code:

- **Proposal** (`PostgresStore.enrichAppleContactsMerges`, over `base_apple_contacts.cards`):
  every named card must be in the warehouse, and every card to delete must share an email
  (case-insensitive) or a phone with the kept card. Phones have two keys.
  `contactmerge.PhoneKey` is the subscriber lookup key: `warehouse.ContactPhoneKey`, the
  `marts_contacts.contact_points.normalized_value` key (all digits with a country code, a
  bare ten-digit number gaining a North American 1 and an explicit `+` keeping its own, and
  nothing after a post-dial marker: `,` `;` `#` `*`, ext/x/p/w), except that a key under
  seven digits is never evidence. `contactmerge.DialKey` adds the post-dial sequence back (spacing dropped,
  `ext` spelled `x`) and is the one that decides: a shared phone, and what the executor
  copies, dedupes and removes. So `+44 7700 900123` never matches `+1 770 090 0123`, a
  conference code after a pause is never someone else's number, and a main line, the same
  line `x0123` and `x0456` are three values: none is evidence for another, a merge copies
  an extension the kept card lacks, and removing one extension leaves the others. A card
  that also holds data the executor cannot copy (an address, a birthday or other date, a
  related name, a social profile, an instant-message account, a photo, or a phonetic
  organization, which Contacts' AppleScript dictionary has no property for, so only the
  warehouse's `raw_json` `ZPHONETICORGANIZATION` sees it) that the kept card lacks is refused with the reason and the way out: copy it onto the kept card or remove it in
  Contacts, or keep that card instead. Both cards having a photo is refused too, because a
  card holds one and nothing can tell whether they match. The shared values are stored in
  the payload as `evidence`.
- **Review** (`applyAppleContactsCardRows`): the rule is applied again to the rows as they
  are when the request is opened, against the recorded `evidence`, as
  `preview.contact.merge_check` (`ok`, `problems`, and per card `shared_emails`,
  `shared_phones`, `would_lose`, `conflicts`). The web and phone reviews show what each card
  shares, what it spells differently, and why the merge will stop.
- **Execution** (`applecontacts.Executor.merge`, over Contacts.app): before writing, the
  executor reads every card, including addresses, custom dates, related names, social
  profiles, instant messages, the birthday, whether it has a photo, and the name parts and
  pronunciations (`title`, `suffix`, `maiden name`, `phonetic first/middle/last name`), and
  applies the rule
  against the recorded `evidence`. A value the proposal relied on that has left either card,
  a merge with no recorded evidence (one proposed before the rule existed), or anything it
  would lose fails the mutation `failed_terminal` with the reason and writes nothing.

The single-valued fields are the name (first, middle, last, nickname), its parts (name
prefix, which Contacts calls `title`; suffix; maiden name), its pronunciation (phonetic first,
middle and last name) and the job (organization, job title, department). The warehouse reads
the parts and pronunciations from `base_apple_contacts.cards.raw_json` (`ZTITLE`, `ZSUFFIX`,
`ZMAIDENNAME`, `ZPHONETICFIRSTNAME`, `ZPHONETICMIDDLENAME`, `ZPHONETICLASTNAME`). One empty on
the kept card is filled from the deleted card. One the deleted card spells differently from
the kept card (after overrides) is not lost: the merge appends `Merged card: last name: …;
name suffix: …; phonetic last name: …` to the kept card's note, and the review lists it as a
conflict. Tests use synthetic cards only (`contactmerge_test.go`, `executor_test.go`,
`tests/test_apple_contacts_merge_rule.py`); never test a merge against a real card.

**A card an earlier merge deleted is redirected, not failed.** Two requests proposed from
one warehouse snapshot can name the same card — one `merge_contacts` folds it away, the
other `update_contact` adds an email to it. The merge ran first on 2026-09-13 and
Contacts.app answered `-1728` for the update one minute later, which read
`failed_terminal` on a 168-mutation request whose other 167 rows succeeded. The executor
now asks the mutation ledger (`queue.PostgresStore.AppleContactsMergedCardTarget`: the newest SUCCEEDED
`merge_contacts` whose `merge_card_ids` names the card, chains followed) and applies the
update to the surviving card, recording `redirected_from` in `result_json`; a merge whose
target is already folded into the same kept card skips it (`already_merged_card_ids`), and
one folded into a *different* card stays terminal, because that is a real conflict. A card
nobody merged is still simply missing.

**A create or merge claim whose worker died is closed from evidence, never replayed.**
In September 2026 a resident worker claimed a Google request's single-create mutations
and died before it wrote or recorded anything, and an Apple merge was claimed by a Mac
worker that was then restarted. Neither operation is in a reclaim set, so the rows sat
`executing` for three months, and a later request created the same Google cards again.
`personal_data_warehouse.stale_mutation_reconciliation` is the way out. It considers only
claims older than 24 h (`--stale-after-hours`, at least 1). It reads only the warehouse
(the mutation ledger and the synced `base_google_contacts.cards` /
`base_apple_contacts.cards` rows) inside `READ ONLY` transactions, and has no executor,
Google client or `osascript` to call. Each operation gets one of four verdicts:

- `superseded`: no card from this claim exists, and exactly one succeeded create that
  ran after the claim proposed the same name and phones (and at least its emails). The
  card it made must still be in the book today, holding that name and every proposed
  phone and email. Matching never rests on a name alone or on a phone suffix: numbers
  compare whole, country code included (a bare ten-digit number reads as `+1`). A write
  from before the claim never counts, and a later card whose contact points changed reads
  `outcome_unknown`. For a merge: another recorded merge already folded the cards into the
  same card.
- `not_applied`: no card from this claim exists and nothing replaced it. For an update or
  delete: the card still carries the reviewed etag. For a merge: every card is still
  there and the kept card has not changed since before the claim.
- `outcome_unknown`: the evidence cannot settle it, and a person reviews the address
  book. Either the write is not ruled out: a matching card that changed after the claim
  with no recorded write behind it, a merged card that is gone, a kept card edited after
  the claim, or a book with no sync since the claim. Or the replacement is uncertain: two
  possible successors, a later card that lost a proposed phone or email, or a later write
  under the same name whose phones or emails differ (for example, a number with an
  extension written another way).
- `unsupported`: there is no evidence model for the operation, or the worker reclaims it
  itself (Apple `update_contact`). These rows are reported and left alone.

A batch takes the worst verdict among its operations. The tool dry-runs by default.
`--apply --actor <who> --reason <why>` closes every row with a closable verdict as
`failed_terminal`. It never writes `succeeded`, and never returns a row to the queue.
`error` says which verdict applied. `result_json.reconciliation` holds the verdict, the
evidence (card ids, the successor mutation and request, `observed_through`), and the
operator and reason; an `outcome_unknown` close also sets `result_json.outcome` `unknown`, so
the review reads "outcome unknown". Each close writes a `stale_claim_closed` mutation event, and the
request gets a `stale_claims_reconciled` event with per-verdict counts. The close is a
compare-and-set on the exact claim (`status = 'executing'` plus the same `claimed_by`,
`claimed_at` and `attempt_count`). A worker that recorded an outcome first keeps it, and
a row claimed again is skipped. A reviewer can then mark the failed request superseded by
the later one (`…/supersede`). Run it where the warehouse URL lives, for example
`/app/.venv/bin/python -m personal_data_warehouse.stale_mutation_reconciliation --request-id <id>`
in the Dagster container. `tests/test_stale_mutation_reconciliation.py` covers each
verdict, partial batches, lost races and the dry run.

**The worker launches Contacts.app and waits for its address book before writing.** From
2026-09-21 to 2026-10-08, osascript's implicit launch of Contacts kept answering
`Application isn't running` (`-600`), even though `open -g -j -a Contacts` started the same
app at once on porygon. Two bugs turned that outage into lost writes. First, the resident
drain loop re-claimed a `failed_retryable` row the instant it failed. That came to about
one attempt a second: 1.28M failures over the period, and 82,828 attempts on one create.
Second, when Contacts finally answered, the first script reached it while it was still
starting. A write to a card that existed got `Can't get person id` (`-1728`), and a create
got `Can't make class person` (`-2710`). Both were classed `failed_terminal`, so the request
failed with its Google half applied and its Apple half not. Now:

- Before every mutation, the executor runs `open -g -j -b com.apple.AddressBook`, which
  needs no Automation grant.
- It then asks for `count of people`, and treats a launch failure or a count of zero as
  `failed_retryable`.
- `-609` and `-2710` are retryable in `applescript.Classify`.
- A `failed_retryable` row is claimable again only after `queue.RetryBackoff(attempt_count)`:
  10 s, doubling per attempt, capped at 15 min.

Unknown `contact` keys are rejected at proposal time rather than dropped, because a
misspelled `email` for `emails` would otherwise become an approved mutation that changes
nothing and reports success. `GetRequest` hydrates every named card's current row into
`preview.contact.cards` (kept card first for a merge, `missing: true` for a card the
warehouse no longer holds) so the reviewer compares against what the card holds today.

The Automation → Contacts TCC grant is separate from the Notes grant and from Full Disk
Access, attributed to the same `launchd → /bin/zsh → pdw → osascript` chain, and needs the
same one-time re-grant to the signed `pdw` binary documented for Notes above (it was granted
to uv's Cellar path when this shipped on porygon, 2026-09-12, and drifted on every uv upgrade
until the worker moved into pdw). `APPLE_CONTACTS_MUTATIONS_ENABLED=0`
pauses the local worker; `pdw ingest apple-contacts --mutations-only` / `--no-mutations`
split the two stages. The app needs `APPLE_CONTACTS_ACCOUNTS` (falls back to
`GMAIL_ACCOUNTS`) to accept proposals for the account.

## Sending text messages (android_messages.send_message)

`android_messages.send_message` sends one text as Zach from Google Messages on his Pixel,
to one number (`recipient`) or to one group conversation (`recipients`, 2 to 10 numbers;
see [Group texts](#group-texts) below)
(device `pichu`; he switched from the iPhone on 2026-10-23, and `apple_messages.send_message`
is retired: the proposal API refuses it and the Mac worker fails any old approved row
terminal with nothing sent). SMS and RCS have no server API, so the proposal, review and edit
halves live with every other type (`app/internal/mutations/android_messages.go`) and the
executor is local, in two halves (`app/internal/mutationworkers/androidmessages`):

- **porygon:** `pdw mutations android-messages`, the resident queue worker (LaunchAgent
  `com.zachlatta.personal-data-warehouse.android-messages-mutation-worker`, through
  `bin/android-messages-mutation-worker-launchd`). For each approved row it runs the phone
  half over the root SSH login (`ssh pichu`; override `ANDROID_MESSAGES_SSH_HOST`) with a
  JSON request on stdin. `android_messages` is in `LOCAL_ONLY_MUTATION_PROVIDERS`, so the
  cloud worker never claims it.
- **the Pixel:** `pdw mutations android-messages-device send`, run by the pdw binary of the
  `pdw-android-messages` Magisk module (`ANDROID_MESSAGES_DEVICE_PDW`, default
  `/data/adb/modules/pdw-android-messages/bin/pdw`, which self-updates from releases). It
  starts Messages' own no-UI send service as root: `am startservice -a
  android.intent.action.RESPOND_VIA_MESSAGE -d smsto:<number> --es android.intent.extra.TEXT
  <text> -n com.google.android.apps.messaging/.shared.NoConfirmationSmsSendService` (the
  dialer's "reply with a message" path). No screen, works while the phone is locked, and
  Messages picks RCS or SMS for the conversation itself. Tested 2026-10-24 to Zach's own
  number: RCS, delivered in about 3 s. `... android-messages-device find --recipient
  --text --since` is a read-only check.

- **One approval sends one message.** Before sending, the phone reads `bugle_db`
  (read-only, never when its `-wal`/`-shm` are absent) for an outgoing message
  (`message_status` < 100) with the same trimmed text in the one-to-one conversation with
  the number (`conversations.participant_normalized_destination`, or its only participant)
  since `approved_at` minus a minute; a hit is `succeeded` with `already_sent: true`. After
  sending it polls up to 30 s: status 1/2 is sent/delivered (`verified: true`), 8/9 failed
  (`failed_terminal`: the failed copy sits in the conversation), still sending is
  `succeeded`, `verified: false` (Messages keeps retrying itself). An unreachable phone or a
  dropped SSH session is `failed_retryable`, safe because of the check. Nothing is
  reclaimed from a stale `executing` claim.
- **Edit before sending.** `POST .../mutations/<id>/edit` with `{"fields": {"text": …}}` (web
  review textarea and the phone app's `TextMessageCard`) replaces the words of a pending text, bumps the
  revision and marks `preview.text_message.edited`. The number is not editable. The phone
  app saves an unsaved edit before Send.
- **Review.** `hydrateAndroidMessagesPreviews` names the contact card(s) for the number and
  shows the six newest messages with it from `base_android_messages` (1:1 `chat_key`) and
  `base_apple_messages` (handle), warning on a stranger or a first text. Both text
  reviews key the number with `warehouse.ContactPhoneKey`, the Go twin of the
  `marts_contacts.contact_points.normalized_value` rule that `marts_messages.apple_messages`
  resolves senders by (an explicit `+` keeps its own country code; post-dial digits are
  dropped), so a review names the card the messages mart does.
  `tests/fixtures/contact_phone_keys.json` holds both to the same answers.
- **`ANDROID_MESSAGES_SEND_ALLOWED_RECIPIENTS`** (porygon env or repo `.env`) restricts sends
  for testing; `ANDROID_MESSAGES_MUTATIONS_ENABLED=0` pauses the worker. The app needs
  `ANDROID_MESSAGES_ACCOUNTS` (falls back to the Apple Messages setting, then
  `GMAIL_ACCOUNTS`); the account is `base_android_messages.messages.account`.

### Group texts

A proposal with `recipients` instead of `recipient` sends one message to the group
conversation with exactly those members (Zach is never listed: Messages adds him). Added
2026-12-12, after an introduction between two people had to be proposed as two one-to-one
texts because a group could not be queued.

- **How the phone starts it.** The same no-UI send service, with every member in one
  `smsto:` URI, comma-separated (`smsto:+13105550123,+13105550199`). Read from Google
  Messages `messages.android_20261120_01_RC04`: `NoConfirmationSmsSendService` hands the
  intent to its MAPI messenger, which splits the scheme-specific part on commas only (a
  `;` is not a separator), resolves each number to a recipient, checks whether every
  member can join an RCS group and sends to the conversation with those recipients
  (an RCS group, otherwise group MMS), creating it when none exists.
- **One approval sends one message.** The duplicate check matches a conversation by its
  members, not its id: `conversation_participants` lists exactly the members (never
  Zach, checked against 845 ingested group rows on 2026-12-12), so a conversation whose
  participant count and matching-member count both equal the group's size is that
  group, whether it existed before or the send just created it.
- **Old phone binaries refuse groups.** The queue worker leaves the device request's
  `recipient` empty for a group, so a phone pdw from before group texts refuses the
  request (`failed_terminal`, nothing sent) instead of texting one member. The phone's
  pdw self-updates from releases; approve a group text only after the release reaches it.
- **Review.** `hydrateAndroidMessagesPreviews` names every member from the contact book,
  says whether Zach has a one-to-one history with each, and shows the latest messages of
  the ingested group with exactly those members (`base_android_messages.messages` with
  `is_group = 1`, matched on the sorted `participants` addresses). It warns on each
  stranger, each first text and a new group. The words stay editable; the members do not.
- **Allowlist.** `ANDROID_MESSAGES_SEND_ALLOWED_RECIPIENTS` must hold every member.
- **Check by hand:** `... android-messages-device find --recipient '+1...,+1...' --text
  ... --since ...` reads the group the same way, read-only.

### Media attachments (photos, videos, audio, files)

`android_messages.send_message` accepts an optional `attachments` array (at most 1 file per
message, up to 20 MiB decoded: `{filename, content_type, data_base64}`), with or without a
`text` caption, for both one-to-one and group conversations. To send multiple photos or
videos, propose one `android_messages.send_message` mutation per file in the same request.

- **How the phone stages and sends it.** Read from Google Messages
  `messages.android_20261203_04_RC03`: `NoConfirmationSmsSendService` passes the intent to
  its MAPI intent parser, which reads `android.intent.extra.STREAM` (`Uri`) and the intent's
  MIME type (`-t <content_type>`), and validates the URI against
  `BugleAttachmentSecurityFilter`. That filter explicitly allows Google Messages' own
  `MediaScratchFileProvider` (`content://com.google.android.apps.messaging.shared.datamodel.MediaScratchFileProvider/<id>?ext=<ext>`),
  backed by `/data/data/com.google.android.apps.messaging/cache/mediascratchspace/<id>.<ext>`
  (path tokens restricted to `[A-Za-z0-9-]`). Before invoking `am startservice`, the Pixel
  half writes the verified bytes there, matches the directory's UID/GID and SELinux
  `security.selinux` label, prunes stale `pdw-*` files older than 24 h, and passes `-t
  <content_type> --eu android.intent.extra.STREAM <uri>` (omitting `EXTRA_TEXT` when there
  is no caption). Google Messages then sends the media over RCS (or MMS fallback).
- **Old phone binaries refuse attachments.** When a request carries attachments,
  `SSHTransport` passes `--with-attachments` to `pdw mutations android-messages-device send`,
  so a phone binary from before attachment support refuses the unknown flag (`failed_retryable`,
  nothing sent) instead of silently sending text without the media.
- **One approval sends one message.** `BugleDB.FindSent` matches outgoing messages in the
  same conversation since approval that carry a non-text media part matching the MIME type
  (exact match, or same `image/*` / `video/*` / `audio/*` family to tolerate Messages'
  transcoding on send) plus the trimmed caption (or the absence of text when captionless).
  `android-messages-device find --content-type <mime>` checks media sends read-only.
- **Review.** `hydrateAndroidMessagesPreviews` strips `data_base64` from `payload.attachments`
  on every read so review JSON and push alerts stay small. `attachTextMessageAttachmentURLs`
  attaches short-lived HMAC-signed preview URLs
  (`/mutation-review/inline/requests/{id}/mutations/{id}/attachments/{index}?exp=...&sig=...`),
  verifying `sha256` on read. `pageheaders.SetStoredFile` serves every file sandboxed: images,
  audio, video, PDF and plain text show in the browser, every other type downloads. Web, inline MCP App, and mobile reviews render inline
  media previews and allow editing or clearing the optional caption before approval.

## Marking texts read (apple_messages.mark_read)

`apple_messages.mark_read` marks one one-to-one conversation read on the Mac that syncs
Apple Messages, through the same `pdw mutations apple-messages` worker
(`app/internal/mutationworkers/applemessages/markread.go`; proposal and review half in
`app/internal/mutations/apple_messages_read.go`).

- **Why it drives the window.** Messages' AppleScript dictionary has no read state, and
  the private IMCore call that does (`markAllMessagesAsRead`) is refused to unentitled
  processes while SIP is on (porygon: SIP enabled). Writing `chat.db` directly would not
  reach imagent or iCloud. So the executor does what a person does: `open sms:<chat>`
  shows the conversation, Messages marks it read and syncs that through iCloud, and the
  executor closes the window again (only if Messages had none open before), because a
  conversation left on screen keeps marking new texts read.
- **It needs the screen unlocked.** Tested on porygon 2026-10-11: under the lock screen,
  `open sms:72975` left the message unread. The executor reads
  `CGSSessionScreenIsLocked` from `ioreg -n Root -d1 -a` first and returns
  `failed_retryable` while locked, so approved rows wait (backoff capped at 15 min) and run
  after the next unlock.
- **Verified in chat.db.** Before opening, it counts incoming unread ordinary messages
  (`is_from_me = 0`, `is_read = 0`, `item_type = 0`, no tapbacks) in the style-45 chats with
  that `chat_identifier`; zero is `succeeded` with `already_read: true` and opens nothing.
  After opening it polls up to 20 s. All read: `verified: true`. Some read:
  `succeeded`, `verified: false`, `still_unread`. None: `failed_retryable`.
- **Review.** `hydrateAppleMessagesMarkReadPreviews` names the contact card(s) and lists up
  to 10 messages the warehouse shows unread in the conversation now, warning when there
  are none. Approving marks the whole conversation read, including texts that arrive
  after review, and senders with read receipts on see it.
- `chat` accepts an E.164 phone, an email (iMessage or a business-chat sender such as
  `google@rbm.goog`), or a 3 to 8 digit short code; `recipient` is accepted as an alias.
  Group chats (`chat123…`) are refused at proposal time.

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
  [Scans](other-sources.md#scans-the-scanners-panel)). It needs `POSTGRES_DATABASE_URL`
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

## Account changes made in a browser

An agent driving a browser (`porygon_cua`) can change an account without the review queue.
`record_browser_change` (`app/internal/mutations/browser_changes.go`) leaves a record in
`ops.upstream_mutation_browser_changes`: site, action, agent session, the permission relied on.
It is a separate call made after the change, so no browser call waits on it.

It is a record, not an approval: its own append-only table, with no status or approver column,
which the mutation worker (it claims only from `ops.upstream_mutation_operations`) never reads.
`recorded_by` comes from the authenticated call, not from the input.

- **Enforced** by the tool: a bare hostname, one short line of text, no markup, links or runs of
  six digits, a permission reference unless the kind is `none`, no future times, no known
  credential shape or card number.
- **Enforced again by the table's CHECK**, for any writer: the lengths, one line, no `<`, `>` or
  `://`, a known permission kind and its reference. Digits, credentials and times are the tool's
  alone.
- **Not enforced, the agent's to follow**: recording at all, a true action and permission claim,
  the right session id, and leaving out short codes, personal details and copied sentences.

`marts_ops.browser_change_health` compares the records with the transcripts, live, one row per
browser session of the last seven days: `no_record`, `used_after_record` (browser calls more than
30 minutes after the last record) and `permission_gap` read `attention`. It cannot tell a change
from a look, so a session that changed nothing says so with `no_change`. It sees only transcripts
that have landed, and a session that drove some other browser appears only if it left a record.

## Delegated review: temporary approval tokens

An agent asks Zach for a scoped, short-lived approval token and uses it through
`pdw approval-token` (`app/cmd/pdw-cli/approval_token.go`). It works in two modes: the
`auto_approve` action for the agent's **own scoped task** (once claimed, each of its own
`propose_mutation` calls inside the grant lands approved in the proposal's transaction;
outside it, over a cap, or an unconfirmed escalated payload, it waits for Zach), and
`approve`, `reject`, `trim`, `cancel`, `supersede` for **delegated review** of requests
already proposed. The grant, delegation tiers, locks and audit trail are in
[access tokens](access-tokens.md#temporary-approval-tokens-pdwat_); the CLI is:

```bash
# Own task: auto_approve (no per-request step).
pdw approval-token request --operation contacts.batch_mutation --actions auto_approve \
  --allow-high-risk-payload contacts.batch_mutation --max-approvals 15 --ttl 1h \
  --reason 'Update 15 contacts from the offsite sign-up sheet'
# Limit a send to the people it is for; repeat --allow for more.
pdw approval-token request --operation android_messages.send_message --actions auto_approve \
  --allow android_messages.send_message:recipient=+15555550123 --max-mutations 20 --ttl 1d \
  --reason 'Text one person the build results'
# Delegated review.
pdw approval-token request --operation gmail.archive_threads --actions approve,reject \
  --max-approvals 20 --ttl 2h --reason 'Archive newsletters from the triage run'
pdw approval-token claim <id> --wait 15m      # exit 3 while Zach has not decided
pdw approval-token status                     # shows auto approve and escalated payloads
pdw approval-token list --eligible            # in-scope requests only, with reasons
pdw approval-token approve <request> --expected-revision 4
pdw approval-token reject <request> --reason 'duplicate of another request'
pdw approval-token revoke                     # when the task is done
pdw call show_approval_token --data '{"id":"<id>"}'  # your own ask's status, read-only
```

`request` infers `--scope` from `--request`, `--operation` or `--provider`, warns when an
explicit opt-in operation is asked and when one has no `--allow` ("Send texts to ANY
recipient"), and notes what `auto_approve` and
`--allow-high-risk-payload` will and will not cover. `--allow OPERATION:DIMENSION=VALUE`
limits an operation to named targets
([target constraints](access-tokens.md#target-constraints)); a proposal outside them waits
for Zach and its `auto_approve_refusals` say why. `auto_approve` is refused with
`--request` or `--exclude-self`, and for the master secret. The token surface (`status`,
`list`, `show`, `approve`, `reject`, `remove`, `restore`, `cancel`, `supersede`, `revoke`)
authenticates as `<client>:pdwat_...` only, never with the login's bearer, and reads only
the requests inside its grant (403 for any other); `request`, `claim` and
`admin list|revoke` use the login. The web and phone review forms show `auto_approve` like
any other asked action, and narrowing it away leaves a review-only token. Both say who or
what each high-risk operation reaches and let Zach add or shorten the allowlist.

## Mutation policies (auto-approval)

A **policy** is a named, versioned rule for one mutation type that only Zach can create,
widen or extend; a **grant** gives one authenticated token (one workflow's identity,
`requested_by_token_id`, see [access tokens](access-tokens.md#workflow-identities-and-requested_by_token_id))
the right to use it until the grant expires. A grant may name a principal
(`workflow:<id>` or `bot:<id>`) instead, which covers every per-run or per-turn token a
delegated issuer mints for it (see
[access tokens](access-tokens.md#principals-policy-grants-and-approval-tokens-that-outlive-a-turns-token)). PDW decides, inside the proposal's own
transaction (`PostgresStore.CreateRequest` → `evaluateRequestPolicy`, `app/internal/mutations/policy*.go`):

1. **Type rules** (`typeRules`, in code). A type is proposable and never auto-approved
   unless listed; only `resideo.set_thermostat` is auto-approvable today. No policy can
   approve a type the table does not mark auto-approvable.
2. **Deny rules** (`deny_json`: `below`, `above`, `in` per field). An enforced policy's deny
   rule refuses the proposal with the rule named; a dry-run one records `would_refuse`.
3. **Grant match.** The proposer's token holds an active grant (not revoked, not past its
   required `expires_at`), the policy is inside `valid_from`..`valid_until`, every field of
   `match_json` (`min`/`max`, `in`, `absent`) passes on the type's facts
   (`policyFactsFor`; for the thermostat `thermostatPolicyFacts`: `device_id`,
   `heat_setpoint`, `cool_setpoint`, `hold`), and every limit in `limits_json` passes:
   `max_per_day`, `max_per_hour`, `min_interval_minutes`, `input_max_age_minutes` (the
   thermostat poll the proposal was judged against) and `pause_after_manual_change_hours`
   (any setpoint change in `base_resideo.thermostat_readings` that no mutation this policy
   approved explains). Limits are counted under the policy's advisory lock, over the policy's
   `approved` **and** dry-run `would_approve` decisions: a dry run exercises the limits, and
   switching a policy to `enforce` never lets more changes through in the next hour or day
   than the limits allow.
4. **Otherwise review**, with the closest policy's reasons ("heat_setpoint 74 is above this
   policy's 72"). A policy approves **one change per request**: its limits count
   changes, so a batch of several changes, even one wholly inside the policy, goes to
   review whole.

The policy JSON is parsed strictly: an unknown rule, limit or field never matches, because
ignoring it would widen the policy. Policy rows are never updated; a change is a new
version, and every decision names `policy:<id>@<version>`.

Each decision is stored three ways: a row of `ops.mutation_policy_evaluations` (phase
`propose`), `context.policy` on the request (served as `request.policy`), and a
`policy_evaluated` request event with `actor_type = 'policy'`. A policy's `mode` is `off`,
`dry_run` or `enforce`; in `dry_run` the review shows a **"Would auto-approve"** badge (web
`policyBadge`, phone `policyBadge` in `mobile/src/lib/mutation-review.ts`) and the request
still waits for Zach. A request no policy could touch carries no note.

Tables (ops schema, app-only; Go `mutationPolicySchemaStatements`, Python twin in
`ensure_upstream_mutation_tables`, held equal by `tests/test_mutation_policies.py`):
`mutation_policies` (`id`, `version`, `operation`, `account`, `match_json`, `deny_json`,
`limits_json`, `mode`, `valid_from`, `valid_until`, who created and approved it),
`mutation_policy_grants`, `mutation_policy_evaluations`, `mutation_policy_settings` (the
kill switch).

### Enforcement

When the decision is `approved` (an `enforce` policy, every check passed),
`approveByPolicy` approves the request **in the proposal's transaction**: status
`approved`, `approved_by = policy:<id>@<version>`, `approved` events with
`actor_type = 'policy'` carrying the evaluation, and the `pg_notify` that wakes the
resident worker. The agent's `propose_mutation` answer then says `status: approved`. No
review alert is pushed for it (`server.go` sends one only for `pending_review`).

**Kill switches.** One global switch: the `auto_approve` row of
`ops.mutation_policy_settings` (`{"enabled": false}`), with `PDW_MUTATION_AUTO_APPROVE=0`
in the environment winning over it. The environment variable is read by the Go app (at
proposal) and by the Dagster/resident worker (at claim); set it on **both** Coolify apps.
Each policy also has its `mode`. Reviewers flip both from the web review list
("Automatic approvals") or the phone's Mutations tab, over the reviewer-only
`POST /api/mutations/policies/settings {auto_approve}` and
`POST /api/mutations/policies/<id>/mode {mode}`; a mode change writes a new version.

**One lock.** Every writer of a policy (a new version, a mode change, the auto-off), of
its grants, and of the kill switch takes the policy's transaction-scoped advisory lock
(`hashtextextended('pdw_mutation_policy:' || <id>)`, and `pdw_mutation_policy:*settings`
for the switch: settings first, then policy ids sorted), and so does the claim below
(`lock_policy_state`). A switch-off, revoke or new version either commits before a claim
reads it, or waits for that claim to commit; `FOR SHARE` alone could not stop a new
version row or a first settings row from being inserted.

**Claim-time re-check.** `claim_approved_upstream_mutations` (Python) picks rows, takes the
locks above, re-checks every policy-approved one
(`upstream_mutation_policy.policy_recheck_failure`) and claims each as it passes, in
**one transaction**, so the next candidate's limits count it (a delayed queue of several
changes under a one-per-hour policy runs one). It reads the settings, policy and grant rows:
kill switch, policy still `enforce` at the version that approved it and inside its dates,
the proposing token's grant still active, the rate limits over what other requests under
the policy have claimed, that the request holds one change, and no hand change inside the
pause window (the same SQL as the
Go `thermostatManualChangeSQL`). A failure sends the whole request back to
`pending_review` with the reason in `error` and a `policy_recheck_failed` event; a switch
or revoke that commits before the claim always wins, one that commits after waits on the
locks and does not stop that one write (Undo and the next run correct it). A request Zach
approved by hand is never re-checked; to stop one, cancel it. Only the Python cloud worker
claims auto-approvable types; the Go device workers claim types no policy may approve.

**After it runs.** The app's policy outcome loop (`Service.RunPolicyOutcomes`, every 10 s)
selects only requests with something to report (so reported or still-waiting rows never
fill a page) and, in one transaction, marks each report with a request event and queues it
as a row of the timeline notification outbox (`ops.notification_events`, adapter
`mutation_policy`, priority `self`). The outbox worker (`internal/notifications`) delivers
it with its fan-out per device, leases, retries with backoff and receipts, so a crash or a
push failure loses nothing; `renderTimelineNotification` draws the row with its action
category and request id. A mutation alert is **not part of the timeline-notification
experiment** (`notifications.MutationAdapter`): it is fanned out and delivered whether or
not `ops.notification_state` (id `timeline`) is on, switching that off never cancels it,
and the timeline notifications page (`GET /api/notifications`) does not list it. On the
phone a tap opens `/mutations/<id>`; a Web Push click opens
`/mutation-review/requests/<id>`. Every alert about one request shares
`push.MutationCollapseID`, whichever path sent it, so a withdrawal replaces a sent-back
review alert as it does the first one. The Go app creates the outbox table itself when the
Python ensure path has not yet (`notificationOutboxStatements`). The reports are:
a quiet alert (passive, no sound, category `mutation_applied` with **Undo**) when a change
ran; an ordinary alert when it failed; the review alert again when the claim sent it back;
and "Policy … turned off" when the policy's last three finished runs all failed, which
writes a new version with mode `off` (`created_by = pdw:auto-off`). **Undo**
(`POST /api/mutations/requests/<id>/undo`, reviewer-only, also a button on the web and
phone review of any thermostat request that ran) proposes the inverse from the
`result.previous` the worker recorded and approves it as the reviewer; a second Undo
returns the same request. Android draws no action buttons, so there a tap on the alert
opens the review, which has the Undo button.

**Executor cap.** `resideo_mutations.py` refuses any policy-approved thermostat write with
heat outside 50 to 72°F, or any cool setpoint, whatever the policy says
(`POLICY_APPROVED_HEAT_RANGE`); only Zach's own approval reaches past it. It is a second
check in another language, so one bad change to the Go policy code is not enough.

### Approve now, run later; cancel; preconditions

Any mutation entry may carry `not_before` and `not_after` (RFC 3339 with a zone), and a
`resideo.set_thermostat` entry a `precondition` (only the cloud worker's thermostat path
checks one, so other types refuse it at proposal rather than ignore it); `scheduleFromMap` lifts them off before the type parses the entry, so no
type knows them. They are stored on `ops.upstream_mutation_operations` (`not_before`, `not_after`,
`precondition_json`) and summarized on the request: the earliest `not_before` only when
every step has one (a step without one runs once approved, so the request starts then),
the latest `not_after` only when every step has one. The review shows the request's **Runs
at** and deadline, and on each step card that step's own run time, deadline and
precondition. The Dagster sensor counts only rows the worker can act on now (due, or past
their deadline), so a plan approved days ahead does not start an empty run every 10 s.
Every request-status rollup (Python `derive_request_status`, Go `DeriveRequestStatus`, used
by cancel and the device queue) applies one ladder, held equal by
`tests/contracts/request_status_ladder.json`: cancelled, withdrawn and rejected steps are not
live work, and `skipped_precondition` counts as finished. Workers (the Python claim and
the Go device queue) never claim a row before its `not_before` and fail a claimable row
past its `not_after` as `failed_terminal` ("the approval expired"). Those two are the only
claim paths (the resident worker and the Dagster fallback share the Python one). Only the
Python one re-checks a policy approval, so the Go device queue never claims a row a policy
approved (device types are never auto-approvable). The Resideo executor's
one-hour rule now counts from the later of approval and `not_before`, unless `not_after`
is set.

**Cancel** stops an approved request whose remaining mutations have not been claimed:
each waiting one ends `cancelled` (terminal) and never runs, and a request with nothing
left that ran reads `cancelled`. A reviewer cancels from the web or phone review
(`POST /api/mutations/requests/<id>/cancel`, reviewer-only); the token that proposed the
request cancels it with the `cancel_mutation` tool. Cancel takes the rows `FOR UPDATE`,
so it and a claim serialize; a running step is refused ("Undo it after it finishes").
**One row-lock order** for a request, in every Go path and in the Python worker: its
mutations first (`lockRequestMutations`, by request_index), then the request row. The
worker's claim, send-back and status rollup already take that order; cancel, approve, deny,
withdraw, supersede and the edit routes do too, so none deadlocks against the worker.

**Preconditions** are checked by the worker right before the step runs
(`upstream_mutation_schedule.precondition_failure`); a failed one ends the mutation as
`skipped_precondition` (never a write) and the app pushes "Skipped: …". The one kind today
is `{"kind": "not_home", "within_minutes": N}`: skip when phone location
(`base_android_location.samples`) in the window puts the phone within the home radius,
and also when there is no location in the window, because missing data must never send
the house to away. Home is `PDW_HOME_LATITUDE` / `PDW_HOME_LONGITUDE` /
`PDW_HOME_RADIUS_METERS` (default 1000) on the Dagster deployment, never in Git; with none
set the step is skipped.

### Forbidden types and policy changes

**Forbidden.** `TypeRuleFor` marks some kinds of change not agent-proposable whatever
type name a later commit gives them: door locks (`lock.*`, `door_lock.*`), garage doors
(`garage.*`, `garage_door.*`) and payments (`payment.*`, `payments.*`, `bank.*`,
`money.*`). `ProposeMutation` refuses them before anything else ("…is forbidden: agents may
never propose …"). No such type exists; the rule is there so adding one cannot make it
agent-proposable by accident.

**`pdw.mutation_policy`** is how a policy changes (`policy_change.go`). Agents may
propose it; it is never auto-approvable. Actions: `put_policy` (a new policy or a new
version; strict spec, and a live policy needs match rules, both rate limits and valid
dates), `set_mode`, `grant` (to an issued token id, with a required `expires_at`),
`revoke_grant`, `set_auto_approve`. A request that changes policies holds nothing else.
At proposal PDW compares the change with the current state field by field
(`policyNarrowing`) and stores the diff in the preview; the web and
phone review show it with PDW's verdict. A change is a narrowing only when every action
the new version allows was allowed before: a range only shrinks (so lowering the minimum
from 55 to 50 widens), allowed values only shrink, deny rules only grow, limits only
tighten (0 is "no limit"), dates only shrink, mode only moves enforce → dry_run → off, a
grant is revoked or expires earlier, or the kill switch goes off. Anything not comparable
is not a narrowing. A request of narrowings only is approved at once as `pdw:narrowing`
and applied in the proposal's transaction: it takes every lock its changes touch (kill
switch, then policy ids sorted, the same locks as the claim) and judges each change again
against the state as it is under them, so two agents shortening one grant at once never
lengthen it (the second is applied only if it still narrows, otherwise it waits for Zach);
Zach still gets a quiet "Policy narrowed" push. Everything else waits for him, and an
approval applies the change in the approving transaction (no worker claims it); one
whose policy, grant or switch has changed since Zach read its diff is refused ("propose it
again"). An edit on the review card (`edit_policy.go`) goes through the proposal's validator and
is judged from the start against the state as it is then, and the card shows the new diff and
verdict before Approve. It never applies by itself, even when what is left only narrows. With an
edit of one not saved, Approve reads "Save & judge again" (`editSpec.Judged`): it saves every open
edit, shows the new verdict and stops, on the card and the web page. Approving is a second press.
A verdict that waits on another page still waits after the card reloads (`unread` in
`review_form.js`).
