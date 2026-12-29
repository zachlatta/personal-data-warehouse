# Review UI, MCP Apps and page security headers

Part of [mutations-and-app.md](../mutations-and-app.md). Start at [AGENTS.md](../../../AGENTS.md).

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
  ([The review sign-in](../access-tokens.md#the-review-sign-in)). Its output holds a signed link and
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
    return none of the upstream's `_meta` but `ui`, on the result, its content blocks and embedded
    resources (`mcpproxy/model_result.go`). PDW adds one key of its own, `pdw/reminder`, to a
    browser result ([why](policies-tokens-and-browser-changes.md#account-changes-made-in-a-browser)).
    A tool that gives no visibility is the model's.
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
A new page calls it too. No setting takes them off: revert a policy that breaks a page.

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
