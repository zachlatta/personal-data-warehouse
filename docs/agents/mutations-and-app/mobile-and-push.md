# Phone app (Android and iOS) and push notifications

Part of [mutations-and-app.md](../mutations-and-app.md). Start at [AGENTS.md](../../../AGENTS.md).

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
  403 (see [access tokens](../access-tokens.md#who-may-decide-a-mutation-request)). It offers list/get, approve, deny, drop one email, edit a change before approval
  (`…/mutations/<id>/edit`, [below](review-ui-and-mcp-apps.md#editing-a-request-before-approval)), and mark a dead request superseded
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
  [the Feed doc](../../feed.md)). The old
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
  [docs/notifications.md](../../notifications.md#already-shown-on-the-android-phone).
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
