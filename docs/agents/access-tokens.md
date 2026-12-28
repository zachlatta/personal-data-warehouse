# Access tokens and `cli_authorize`

PDW's HTTP surfaces (`/api/tools`, the web app, the phone app, push, mutation review,
connections) authenticate with a static bearer, `Authorization: Bearer <client>:<token>`.
Until 2026-10 the only token was `PDW_SECRET_TOKEN`, the one secret that also signs
uploads, OAuth codes and MCP access tokens, and encrypts `private.mcp_connections`. Every
client held the master key, and there was no way to give a sandbox (Claude Cowork, a
fresh VM) a CLI without handing it that key forever.

## The model

`private.app_access_tokens` holds any number of **issued tokens** beside the master
secret. A row stores only the SHA-256 of the token's secret; the plaintext is shown once,
when the token is issued.

| credential | spelled | scope | lifetime |
| --- | --- | --- | --- |
| master secret | `PDW_SECRET_TOKEN` | `root`: everything, including token administration and ingest signing | until rotated in the deployment env |
| issued token | `pdw_<id>_<secret>` | `full`: every bearer surface except token administration and mutation review decisions | dies after `idle_timeout` unused (default 30 days), optionally a hard `expires_at` |
| reviewer token (the phone app) | `pdw_<id>_<secret>` | `reviewer`: what `full` reaches, plus approving, denying, editing and undoing mutation requests | as `full` |
| Kindle shelf token | `pdw_<id>_<secret>` | `feed_shelf`: only `/api/tools/feed_list`, `/api/feed/article` and `/api/feed/events`, the three calls `pdw feed shelf` makes | as `full`; issue it with `--idle 365d` |
| CLI token from `cli_authorize` | `pdw_<id>_<secret>` | `agent`: `/api/tools` only (the CLI's entire surface) | hard expiry, default 24 h, max 7 days |
| bootstrap code | `pdwb_<id>_<secret>` | none: redeemable once for one `agent` token | 15 minutes, single use |
| delegated issuer | `pdw_<id>_<secret>` | `issuer`: only `/api/tokens/children`, to mint, list and revoke its own `agent` children | hard expiry, at most 183 days, plus the idle window |
| issuer child | `pdw_<id>_<secret>` | `agent`, minted by an issuer | at most 24 h, idle at most 1 h, and never past its issuer |
| MCP connector grant | OAuth tokens, `/mcp` only | `query`: every MCP tool ([below](#mcp-connector-grants)) | 90 days unused |
| review sign-in grant | OAuth tokens, `/mcp` only | `review`: the review app for any request ([below](#the-review-sign-in)) | 30 days unused, and 90 days after the sign-in |

Answers to the open questions in the original tasks:

- **Idle window:** 30 days for an issued token by default (`--idle` overrides it). Every
  authenticated request refreshes `last_used_at`. Writes are throttled to one a minute
  per token, so the idle clock is accurate to that minute.
- **Does use extend a token forever?** For an issued token, yes, unless it was created
  with a hard `--ttl`. A `cli_authorize` token has a hard expiry and no idle extension:
  24 hours means 24 hours however busy the sandbox is.
- **Issue, list, revoke:** `pdw token create|list|revoke` on a CLI logged in with the
  master secret, over the root-only `/api/auth/tokens` API. An issued token cannot mint
  another token, so a leaked one cannot extend itself. Revoking a token takes effect on
  its next request.
- **Migrating existing clients:** nothing breaks. The master secret is still accepted
  everywhere, because it must exist anyway: it is the HMAC key for ingest uploads and
  the root of the OAuth signing keys. A client moves off it by running `pdw token create --name <client>` and then
  `pdw login` with the printed token (or pasting that token into the phone app or web
  page). Uploaders that sign ingest bodies (`pdw ingest`, `pdw heartbeat`, the
  `publish-session` commands) keep the master secret, because an upload signature is an
  HMAC over that key.
- **Command or link?** A command. The `cli_authorize` MCP tool returns
  `curl -fsSL <app>/cli/bootstrap.sh | sh -s -- <code>`. The script holds no secret.
  It installs `pdw` into `~/.local/bin` if there is none, by piping the app's own
  `/cli/install.sh`, which fetches the GitHub release through the app (see below), then
  runs `pdw login --bootstrap <code>`. That command POSTs the code to
  `/api/cli/bootstrap`, which redeems it inside one transaction (row lock, hash check,
  `redeemed_at` stamped) and returns the `agent` token. The CLI saves the token with its
  expiry.
- **Single use:** the redemption marks the code row under `SELECT ... FOR UPDATE`. A
  second redemption, an expired code, or a revoked code returns 401 and issues nothing.

## The upload-only key: `PDW_INGEST_SECRET`

Uploads are authenticated by an HMAC over the endpoint, the body's sha256 and an expiry,
never by a bearer. Until 2026-11 the only key was the master secret, so every uploader host
held a credential that could also approve mutations and mint tokens. `PDW_INGEST_SECRET`
(at least 32 characters, different from the master secret) is a second key the app accepts
**for upload signatures only** (`auth.Service.SetIngestSecret`): as a bearer it is refused,
so a host that holds it can upload and nothing else. Uploaders sign with it ahead of the
master secret (`ingestclient.ResolveConfig`, `ingest_client.py`), and the master secret keeps
verifying uploads while hosts move over. An uploader host's env file holds
`PDW_INGEST_SECRET` and no `PDW_SECRET_TOKEN`.

## Who may decide a mutation request

Approve, deny, supersede, undo, cancel-by-reviewer and every edit route under
`/api/mutations/requests/<id>/…` require a principal that `CanReview`: the master secret
(the web app) or a `reviewer` token (the phone app). A `full` token, the kind a host CLI
holds, gets 403 there, as do `agent` and feed tokens: an agent proposes with
`propose_mutation` and withdraws with `withdraw_mutation`, and never decides. Reading a
request (`GET`) stays open to `full`. Issue the phone's token with
`pdw token create --name <phone> --scope reviewer`; never give a host a reviewer token, and never the master secret (hosts sign uploads with `PDW_INGEST_SECRET`).
The test that holds this is `TestOnlyAReviewerPrincipalReachesAReviewRoute`
(`app/internal/mutations/api_test.go`): add a new review route to its list.

## Temporary approval tokens (`pdwat_`)

An agent that needs mutations decided for a while asks Zach for a **temporary approval
token** instead of holding a reviewer token or the master secret. A token works in one of
two modes (or both):

- **`auto_approve`, for the agent's own scoped task** ("clean up 30 Gmail threads",
  "update 15 contacts"): once claimed, each `propose_mutation` the *same* token makes
  inside the grant lands `approved` in the proposal's own transaction. There is no
  per-request step; anything outside the grant, over its caps, or with an escalated
  payload Zach did not confirm waits in `pending_review` as usual.
- **`approve`, `reject`, `trim`, `cancel`, `supersede`, for delegated review** of
  requests already proposed (usually by other agents), decided one by one on
  `/api/approval-token`.

The code is `app/internal/mutations/approval_tokens.go` (model and checks),
`approval_token_store.go` and `approval_token_api.go`.

1. **Ask.** `POST /api/approval-token-requests` (static bearer; `agent`, `full`, `reviewer`
   or root) with a strict body: `scope` (`request` + `request_id`, `operations`,
   `providers` or `all_standard`), optional `accounts`, `proposer_token_ids`,
   `proposer_principals`, `exclude_self`, caps (`max_approvals`, `max_mutations`,
   `max_mutations_per_request`; 0 = none), `actions` (`approve`, `reject`, `trim`,
   `cancel`, `supersede`, `auto_approve`), optional `high_risk_operations` (scope
   `operations` only: standard operations it names whose escalated payloads it also asks
   for; each must be in `operations` and escalatable, else 400), optional `constraints`
   ([target constraints](#target-constraints)), `ttl` (1m to 30d, default
   1h) and a `reason`. The answer
   (201) carries a claim secret `pdwac_<id>_<secret>`, shown once; Zach's phone gets an
   alert routed to `/approval-tokens/<id>`, its body opening with the authenticated
   requester (`[workflow:<id>]`, `[bot:<id>]`, `[agent token <id prefix>]` or `[root]`), then who or what
   it reaches in plain words, anything unlimited first ("Send texts to ANY recipient."), and titled
   *High-risk* when the ask names an explicit opt-in operation or, for a request-scoped
   ask, when any mutation of the target request is explicit opt-in by payload. The
   request lapses after 24 hours. A requester (its token id; its client name for the
   master secret) may hold 5 pending requests and ask 20 times an hour; past either, 429.
   `exclude_self` needs an issued token: asked (or added on approval) for a master-secret
   request, it is refused with 400. So does `auto_approve`, which is also refused (400)
   beside `exclude_self` (it approves only the requester's own proposals) and on scope
   `request` (that request already exists: ask for `approve`), on the ask and on the
   approval alike. To replace an earlier request in the same transaction, pass
   `replaces_token_id` and `replaces_reason` (same requester only): a still-pending
   earlier request is withdrawn and its claim secret cleared (freeing its pending slot),
   a closed one (`denied`, `withdrawn`, `revoked`, `expired`, `request_expired`) is
   linked as superseded, and an `approved` or `active` token is refused with 409 so
   nothing is duplicated.
2. **Withdraw.** `POST /api/approval-token-requests/<id>/withdraw {"reason": ...,
   "replaced_by_token_id"?: ...}` from the same requester that asked: moves a still-pending
   request to terminal `withdrawn`, clears its claim secret, records the withdrawal in
   `ops.mutation_approval_token_inline_attempts`, and optionally links it both ways to a
   live replacement request (`superseded_by_token_id` / `replaces_token_id`). Only pending
   requests can be withdrawn (409 otherwise); wrong requester is 403; reason is required
   (400). Stays open when `PDW_APPROVAL_TOKENS_ENABLED=0` since it removes a pending ask
   rather than creating or exercising authority.
3. **Review.** `GET/POST /api/mutations/approval-tokens[/<id>[/approve|deny|revoke]]`,
   root or `reviewer` only. An approval may narrow anything asked (scope, lists, caps,
   actions, TTL), never widen it.
4. **Claim.** `POST /api/approval-token-requests/<id>/claim {"claim_secret": ...}` from the
   same token that asked: 202 while pending, 403 when denied or a wrong secret or
   requester, 409 when already claimed, withdrawn, lapsed, expired or revoked, and 200 once with
   the token `pdwat_<id>_<secret>`.
5. **Use.** Only on `/api/approval-token` (`GET` status, `GET /requests` with `eligible`
   and `ineligible_reasons`, `GET /requests/<id>`, `POST /requests/<id>/approve|reject|cancel|supersede`,
   `POST /requests/<id>/mutations/<mid>/remove|restore`, `POST /revoke`), sent as
   `Authorization: Bearer <client>:pdwat_...`. The static bearer refuses `pdwat_` and
   `pdwac_` with 401 on every other route, MCP included. **A token reads only the
   requests inside its grant**: `GET /requests` lists only those (its request, its
   operations or providers, accounts, proposer filters, `exclude_self`, and never a
   forbidden or unconfirmed explicit opt-in mutation), judging the newest 500 of the asked
   statuses, and both `GET /requests/<id>` and `POST` action calls on an out-of-scope
   request (including `restore` on a removed out-of-scope mutation) answer 403 without
   revealing out-of-scope mutation details, while still recording the detailed refusal in
   the token-use audit log; in-scope action refusals (budget, revision, status) keep their
   specific reasons. An in-scope request also omits any removed out-of-scope mutations,
   and stays readable once decided or over budget;
   `?eligible=true|false` splits the in-scope set into what the token can act on now and
   what it cannot (not pending, over a cap).
6. **Auto-approve.** In `CreateRequest`, after the policy evaluation, a request still in
   `pending_review` with a proposing token (`requested_by_token_id`) is offered to that
   token's own `active` (claimed) `auto_approve` tokens, oldest first, while the kill
   switch is on. Each is judged under the one lock order below with exactly a decision's
   rules (unexpired, unrevoked, every mutation in scope by its payload's tier and on a
   named account, nothing scheduled past expiry, `max_approvals`, `max_mutations` and
   `max_mutations_per_request` with room). The first that passes approves it in the same
   transaction: `approved_by = approval-token:<id>`, actor type `approval_token` with
   `auto_approved: true` on every event, the counters, an allowed `auto_approve` use row,
   the workers' `NOTIFY`, and the quiet *approved by a token* push (never the
   pending-review one). None passing leaves the proposal in review and the call succeeds:
   the `propose_mutation` answer carries `auto_approve_refusals` (each token's id and
   reasons; the payload is the proposer's own, so this leaks nothing), and each token
   records a refused `auto_approve` use, which spends no budget.
   An approved-but-unclaimed token never auto-approves.

**The kill switch, `PDW_APPROVAL_TOKENS_ENABLED=0`** (or `false`/`off`), refuses with 403
everything that creates or exercises authority: asking (`POST /api/approval-token-requests`),
claiming (`.../<id>/claim`), approving (`POST /api/mutations/approval-tokens/<id>/approve`
and the inline frame's `POST /inline-review/approval-tokens/<id>/approve`), and every
`/api/approval-token/*` call. It leaves Zach's incident tools working: `GET
/api/mutations/approval-tokens[/<id>]`, `.../deny`, `.../revoke` and the inline frame's
deny. A refused `/api/approval-token` call writes an attempt row (`disabled`) only when its
id names a real token, so made-up ids write nothing. Set on a worker (the Dagster
deployment or a Mac device worker), it also leaves every row a token approved `approved`
and unclaimed until it is back on, while Zach's own approvals run; revoking is what sends
a token's approvals back to review (see below).

**The CLI is `pdw approval-token`** (`app/cmd/pdw-cli/approval_token.go`; examples in
[policies-tokens-and-browser-changes.md](mutations-and-app/policies-tokens-and-browser-changes.md#delegated-review-temporary-approval-tokens)).
Its security rules:

- **Neither secret is ever printed.** `request` saves the claim secret to
  `$XDG_CONFIG_HOME/pdw/approval-tokens/<id>.claim` (default `~/.config/pdw/...`;
  directory 0700, file 0600, written atomically); `claim` writes `<id>.token` the same way
  and deletes the `.claim`. `--output json` drops `claim_secret` and `token` and names the
  file instead. A 409 or a denial deletes the `.claim` (it can never be claimed); a 403 for
  the wrong caller or secret keeps it.
- **The token is picked in one order:** `PDW_APPROVAL_TOKEN`, `--token-file PATH`,
  `--token ID` (a saved id or a unique prefix), then the only saved `.token`. With none or
  several saved and no choice made, the command refuses and lists the saved ids.
- **Two credentials, never mixed.** The token surface sends `Bearer <client>:pdwat_...` and
  needs no master secret; `request`, `claim` and `admin list|revoke`
  (`/api/mutations/approval-tokens`, reviewer or root) send the login's bearer. `claim`
  must run under the same login that asked.
- **`withdraw` and `request --replaces` delete the local `.claim`** once the server has
  withdrawn the old request.
- **`revoke` deletes the local `.token`** once the server has revoked it.
- **The secrets directory is never a symlink** (`os.Lstat`, checked before and after it is
  created), and `--reason @FILE` takes at most 4 KiB of text with no NUL byte.

**Delegation tiers** (`delegation.go`, `DelegationTierFor`, and per mutation
`DelegationTierForMutation`). *Forbidden* (the 1Password
credential, a policy change, and every door lock, garage and payment category) is refused
when asked, granted or used. *Explicit opt-in* (sending mail, Slack and texts, Drive
sharing, deleting a filter, label or event, purging a timelapse moment, and any
operation not yet classified) is never covered by `providers` or `all_standard`, and is
granted only when Zach's approval names it in `operations` with `confirmed_high_risk:
true`; approving "as asked" drops it. Everything else is *standard*, **unless its payload
mails, shares or deletes**: a Drive folder created with `initial_permissions`, a calendar
event created or updated with attendees and `send_updates` other than `none` (empty means
`all`), a Gmail filter with `action.trash` or adding `TRASH`/`SPAM`, labels adding
`TRASH`/`SPAM`, and a contacts batch with a `delete` op are judged explicit opt-in wherever
a real mutation is judged (a request-scoped grant, a token's decision, the review's
`target_request` with a `reason`, the push alert). `DelegationReasonForMutation` names
why, in refusals and review badges. A standard operation's escalated payloads are covered
only by an `operations` grant whose approval names it, in `high_risk_operations` or (only
when the approval omits `high_risk_operations`; an explicit list, even `[]`, is the whole
set) in `operations`, with `confirmed_high_risk: true` (recorded as the grant's
`high_risk_operations`), for an operation the agent itself asked for. The agent may flag
the ones it needs with `high_risk_operations` on the ask (`pdw approval-token request
--allow-high-risk-payload OP`); the token JSON's `requested.high_risk_operations` is what
it flagged and `requested.escalatable_high_risk` every asked operation that could be.
`DelegationCatalog()` (the review detail's `delegation_tiers`) gives each operation its
`provider`, `tier`, `escalatable` and `escalation_description`; a test parses
`DelegationReasonForMutation` so a new escalation cannot ship without them. A grant names
an operation as stored: `google_people.contacts` proposals are stored as
`contacts.batch_mutation`. A `providers` ask may be narrowed to `operations` naming
standard operations of an asked provider, never anything else.
`TestEveryKnownOperationHasAnExplicitDelegationTier` fails a new operation type that has
no tier.

### Target constraints

`constraints` limits what a token's operations may touch, on the ask and on the grant.
It is keyed by operation, then by target dimension, and lists the allowed values:

```json
{"scope": "operations", "operations": ["android_messages.send_message"],
 "constraints": {"android_messages.send_message": {"recipient": ["+15555550123"]}}}
```

On the CLI, repeat `--allow OPERATION:DIMENSION=VALUE`. **Ask for the narrowest target you
need**: an ask with no constraint tells Zach it reaches ANY recipient.

| operation | dimension | the targets it reads from the stored payload |
| --- | --- | --- |
| `android_messages.send_message`, `apple_messages.send_message` | `recipient` | the one recipient, or every member of the group |
| `gmail.send_email` | `recipient` | the address (never the display name) of every to, cc and bcc of the message and of every variant, selected or not |
| `slack.send_message` | `conversation` or `user` (one of them) | the ID the payload names; one naming the other kind is refused, a user's DM channel included |
| `google_drive.add_permission` | `file`, `grantee` | the file ID; the email of a `user` or `group` share (a `domain` or `anyone` share never passes `grantee`) |
| `calendar.create_event` | `attendee` | every attendee, when `send_updates` is not `none` |
| `calendar.update_event` | `attendee` | none can be read: Google also emails guests already on the event, those the update drops included, and the payload does not name them. So any constraint here allows only updates with `send_updates: none`, whatever it lists, and the review says "emailing nobody" |
| `resideo.set_thermostat` | `temperature`, `device` | `temperature` takes one inclusive `MIN-MAX` range in °F (e.g. `55-72`, whole or half degrees within `[40, 95]`) and enforces every `heat_setpoint` and `cool_setpoint` in the payload; `device` matches `device_id`. An approval can only narrow a temperature range (`granted.min >= asked.min` and `granted.max <= asked.max`), never widen or drop it |

`constrainedOperations` (`approval_constraints.go`) is the only place a dimension is
declared. Validation, enforcement, the plain-words lines, the CLI's answer and the forms
(through `targets` in `DelegationCatalog()`) read it, so a new dimension is one entry plus
its tests. `TestEveryExplicitOptInOperationDeclaresItsTargetsOrWhyNot` fails an explicit
opt-in operation that neither declares targets nor is listed in `unconstrainedOptIn` with
a reason. The rules:

- Dimensions are ANDed, and **every** target must be listed, so one outsider refuses a
  group text, an email, or a whole batch.
- Values are compared exactly, after the send path's own normalizing (`(555) 555-0123` is
  `+15555550123`; email case is ignored). There are no wildcards, patterns or domains. The thermostat's
  `temperature` is the one range.
- A target that is missing, malformed or unreadable is refused.
- An unknown operation, dimension or value, or an empty list or object, is a 400. A stored
  constraint the running code does not understand makes the token reach nothing.
- A constraint only restricts. Tiers, `confirmed_high_risk`, accounts, caps and expiry
  apply as before.
- Zach may add constraints or shorten a list. Widening or dropping an asked one is a 400,
  also when he narrows the scope; leaving `constraints` out of the approval keeps what was
  asked. An operation he leaves out takes its constraints with it. `providers` and
  `all_standard` take none: they never cover an operation that reaches somebody.

`grantMutationRefusal` checks them, so auto-approve, approve, a trim's restore, the list
and reads all do. `target_lines` (on the token JSON's `requested` and `granted`) says the
result in plain words, and the review detail's `target_names` adds the contact names
behind the values.

**What was approved is what runs.** A payload, or the selected email variant, can be
edited only while its request is `pending_review`, under the same request lock a token
decides under: an edit before the decision is judged by it, and one after it is refused. A
request a revoke sends back to review needs a fresh decision.

**Rolling deploys need no step; while rolled back, do not approve constrained asks.** A build that predates constraints ignores
the field, so the stored spec of a constrained token carries the scope
`constrained:<scope>`, which such a build does not know: there the token reaches nothing
and the ask cannot be approved as asked (400). It works again once the newer build is
back. The API and the `requested_scope`/`granted_scope` columns show the plain scope. One
path is why not to approve one while rolled back: on an old build, a raw approval call that
narrows a constrained ask to `scope: request` grants that one request without its
constraints. No form offers it.

**Every decision is checked under the locks** a human review takes, in one order:
the request's mutations, the request (a supersede locks both requests, in id order, first),
the token's advisory lock
(`pdw_approval_token:<id>`), the token row. The token must be active; the action
granted; `expected_revision`, when sent, current (409); the proposer filters met
(`exclude_self` refuses a request with no proposing token, one from the token that
asked, one from the same workflow principal, and one from the same issuer chain in
`private.app_access_tokens.parent_token_id`; naming `proposer_token_ids` or
`proposer_principals` is the stronger control when an agent holds several credentials; a
token bound to a `bot:` principal decides another bot's requests only when
`proposer_principals` names that bot, whatever `proposer_token_ids` or `exclude_self`
say, unless its scope is that one request); every mutation the request still carries inside the grant, so a mixed batch is refused whole; no pending
step scheduled after the token expires; and the caps not passed. An approval writes
`approved_by = approval-token:<id>` and actor type `approval_token`, never `human`, with
the token id, prefix, client and the reviewer who granted it on every event. Every
attempt, allowed or refused, is a row of `ops.mutation_approval_token_uses`; a refused
authentication of a real token is a row of `ops.mutation_approval_token_inline_attempts`.
Only SHA-256 hashes of the claim secret and the token exist, in
`private.mutation_approval_token_secrets`.

**A revoke wins over a queued run.** Both workers (the cloud worker in
`postgres.py`/`upstream_mutation_policy.py`, the device queue in
`mutationworkers/queue`) take the token's advisory lock before claiming a mutation it
approved, and send a request whose token is revoked (or gone) back to `pending_review`
with "approval token `pdwat_<id>` was revoked before execution". Neither ever waits
for a token's lock: it is `pg_try_advisory_xact_lock`, and a token whose lock is busy only skips that
token's requests for the pass. (The device queue does wait, briefly, for the per-recipient locks
of automatic texts, taken in sorted order.) The bounce writes every row of the request, including
steps the claim did not lock (a later `not_before`), so it first locks them all in
cancel's and review's `(request_index, id)` order with `FOR UPDATE NOWAIT` inside a
savepoint, and leaves a request with any row held to the next pass instead of
deadlocking (40P01). The query role cannot take an advisory lock at all: the privilege
sweep revokes PUBLIC's EXECUTE on every `pg_*advisory*lock*` function
(`ADVISORY_LOCK_FUNCTIONS`, superuser logins only, the owner keeps an explicit grant),
the SQL guard refuses them and the unlock functions by name, and the query runner runs
`pg_advisory_unlock_all()` on each connection before it returns to the pool. `GET
/api/mutations/approval-tokens/<id>` says how many requests that is:
`unclaimed_approved_requests_count` counts this token's approvals (`approved_by =
approval-token:<id>`), auto-approvals included, still `approved`. A request-scoped token's
detail also carries
`target_request` (the named request's operations and their tiers), so the review can ask
for the opt-in a high-risk operation in it needs.

**Where Zach decides.** The web app's Review tab has a sub-nav, *Requests* | *Approval
tokens* (`/approval-tokens`, `/approval-tokens/<id>`; `approval_tokens.js`), on the SPA's
unlocked bearer, so no second password. A pending request opens a summary-first card
(`approval_token_form.js`, rules in `approval_token_view.js`): scope, actions, TTL and
caps, a risk banner naming every checked high-risk operation and escalated payload with who
or what it reaches ("Send texts, only to +1 555 555 0123", or "Send texts to ANY
recipient"), an allowlist field per target dimension to limit it before approving, and
the Approve/Deny buttons, over a collapsed *Narrow or customize* drawer. Everything the
agent asked for starts checked, so Zach narrows by unchecking; approving with any
high-risk item still checked sends `confirmed_high_risk: true`. A live token shows its usage, its
audit log and a Revoke button. A mutation request a token approved carries an
"Approved by temporary token" badge linking to it.

**Inline, in an MCP Apps host, or from a shell.** `show_approval_token {"id": "<id or
unique prefix>"}` (MCP and `/api/tools`, so `pdw call show_approval_token --data
'{"id":"..."}'`; the requesting token only, read-only) answers `status`, `needs_decision`,
`review_url` and, only while pending, a 10-minute `embed_url`
(`/inline-review/approval-tokens/<id>?exp=&sig=`, HMAC under its own HKDF purpose
`pdw/inline-approval-token/v1`, so no mutation inline-review signature verifies there or
the reverse). The view `ui://pdw/approval-token-review` frames it and refreshes through
the app-only `approval_token_review_status`. Both keep their output out of the logs, and
`TestNoToolLogsASignedLink` fails for any tool that returns a signed link and logs it.
**The presigned link only shows the request; it never decides it**, so the agent that
asked cannot approve itself with it.
In the frame (PDW's origin) a browser already unlocked in PDW decides with its stored
bearer (`Authorization: Bearer web-inline:<token>`, `decided_via: "inline"`, no password);
otherwise the frame offers *Open in PDW to approve* and, folded away, a form that posts
`PDW_SECRET_TOKEN` with the signed `exp`/`sig` (Origin `null` or PDW's; the secret only
in the body, compared in constant time, never stored). Every typed secret is judged under
one global advisory lock (`pdw_approval_token_inline_secret`): five wrong secrets for one
request, or fifteen across all requests in the last hour (`inline_secret_refused` rows of
`ops.mutation_approval_token_inline_attempts`, each naming the request's requester), lock
the form before any further comparison, so concurrent guesses cannot race past it; a
refused-unread attempt is a `locked` row and an accepted one `approved`/`denied`. PDW's
own review page still works. On the stored-bearer path *Approve* sends a standard grant in
one click, so a framing page steering one blind click can approve a standard grant (never a
high-risk one); with any high-risk item checked, *Approve* opens a summary naming each
one and only *Confirm approval* sends it. The review API refuses a `web-inline` (or any
`Origin`-carrying) decision whose `Origin` is not PDW's own. `PDW_INLINE_FRAME_ANCESTORS`, when set, adds
`frame-ancestors <value>` to the frame's CSP. `show_approval_token` reads only the
caller's own requests: the issued token or grant that asked, and for a master-secret
request only the master secret (never a matching client name); an id prefix is matched
only among the caller's requests.

## Workflow identities and `requested_by_token_id`

The `<client>` half of `Bearer <client>:<token>` is chosen by the caller, so it says
nothing about who is calling. Every mutation request therefore stores
`requested_by_token_id` beside `requested_by`: the issued token's id, or for an MCP
connector its grant id (both rows of `private.app_access_tokens`); empty for the master
secret. A mutation policy grant binds to that id, never to the name.

A scheduled workflow that proposes mutations gets its own token:
`pdw token create --name wf-<name> --scope agent --expires 2027-04-15`. An agent-scope
token issued this way **must** carry a hard expiry, at most 183 days away
(`MaxWorkflowTokenLifetime`), because a policy grant names that one token id for a season
and cannot follow weekly renewals the way a `cli_authorize` token is renewed. Keep it
readable only by the workflow (its own Unix user, mode `0600`), and design the grant so a
stolen token is an acceptable outcome.

## Delegated issuer

Intelligence runs each workflow in its own container and wants a PDW token per run,
without holding the master secret (which would make it a PDW administrator). An
**issuer** token is the delegation: Zach creates it once with the master secret, and it
can do exactly three things, all on `/api/tokens/children`:

```bash
pdw token create --name intelligence-issuer --scope issuer --ttl 183d \
  --assert workflow:heating --assert workflow:feed-picks
```

| call | does |
| --- | --- |
| `POST /api/tokens/children` `{name, scope, ttl, idle_timeout, parent_principal?, labels: {run_id, workflow_id, host}}` | mints one child and returns its token once (201) |
| `GET /api/tokens/children` | lists its own children, newest first (at most 1,000), never a secret |
| `DELETE /api/tokens/children/<id>` | revokes one of its own children; any other id is 404 |

Every other path is 403 for an issuer (`auth.Principal.Allows`), so it reads no
warehouse data, decides no mutation (`CanReview` is false), manages no connection and
administers no token. No other credential reaches the children API, the master secret
included: it administers through `/api/auth/tokens`.

**PDW enforces the child limits; the issuer's request is never trusted**
(`accesstokens.IssueChild`):

- scope `agent` only: a `full`, `reviewer`, `issuer`, `feed_shelf` or feed child is 400;
- `ttl` at most 24 h (the default) and `idle_timeout` between 5 min and 1 h (the default);
- `name` starts with `intelligence-run-` (for a workflow run, with `labels` `run_id`,
  `workflow_id`, `host`, and optional `parent_principal` `workflow:<workflow_id>`) or
  `intelligence-bot-` (for a bot turn, with `labels` `bot_id`, `turn_id`, `host`, and
  optional `parent_principal` `bot:<bot_id>`), with no mixing between the two shapes;
- `labels` are non-empty, at most 128 characters, no control characters; an unknown body
  field is 400;
- **child ⊆ issuer:** a child is `agent` scope (it reaches `/api/tools` and cannot mint),
  its expiry may not pass the issuer's, it carries only a principal the issuer may assert,
  and it authenticates only while its issuer does (`childRejection`): an issuer that is
  revoked, expired or idle takes every child with it on the child's next request;
- at most **200 live children** per issuer (`MaxLiveChildren`, 409 past it). The count
  and the insert run under the issuer's row lock (`PostgresStore.InsertChild`), so
  concurrent mints never pass it; a revoked, expired or idle child frees its slot.

**Revoking the issuer kills every child.** `pdw token revoke <issuer id>` stamps
`revoked_at` on the issuer and every child in one statement, and a child also checks its
issuer on every request, so even a child row the revoke missed is refused. To rotate,
revoke the issuer and create a new one.

Children are ordinary rows of `private.app_access_tokens` with `parent_token_id`,
`principal` and `labels_json` set (an issuer keeps `allowed_principals_json`), so `pdw
token list` shows them too, labelled `issued by <issuer id>`. Every child is logged by
id, issuer, run, workflow and host when it is minted; no secret is logged.

### Principals: policy grants and approval tokens that outlive a turn's token

A mutation policy grant or temporary approval token normally names one token id, which a
per-run or per-turn child token would break. A grant or approval token may instead bind to
a verified **principal**, `workflow:<id>` or `bot:<id>` (lower case letters, digits, `.`,
`_`, `-`), asserted by a delegated issuer:

- When a request or approval token carries a `bot:<id>` principal, ownership
  (`show_approval_token`, `claim`, `withdraw`, `replaces`, `auto_approve`,
  `withdraw_mutation`, and `cancel_mutation`) matches `requested_by_principal`, so later
  turns of the same bot can claim, auto-approve, withdraw, or cancel earlier turns' work,
  while another bot (or a legacy shared token with an empty principal) never can.
- `workflow:<id>` runs keep exact per-run `requested_by_token_id` matching on approval
  tokens (`show_approval_token`, `claim`, `withdraw`, `auto_approve`) and `cancel_mutation`
  so one run's approval token never widens to later runs (while `workflow:<id>` still
  matches mutation policy grants and `proposer_principals`). Legacy tokens and requests
  with an empty `requested_by_principal` keep their existing token-ID matching and never
  cross over into `bot:<id>`-bound tokens or requests. A
  reviewer may bind, rebind (`"force": true`), or unbind (`"clear": true`) a request or
  approval token via `POST /api/mutations/requests/<id>/assign-principal` or
  `POST /api/mutations/approval-tokens/<id>/assign-principal` (`{"principal": "bot:<id>"}`),
  with prior and new principal recorded in the audit log.
- Automatic texts (`android_messages.send_message` approved by a temporary approval token,
  never texts Zach approves by hand) also enforce four server-side safety guards at both
  approval time and worker claim time (for scheduled/queued token-approved texts) and refuse
  at once with the reason (never left waiting in `pending_review` for a verified bot):
  (1) a stop/opt-out text from the recipient (1:1 or group, persisted in
  `ops.automatic_text_blocks`) blocks all bots until Zach clears it
  (`POST /api/mutations/text-blocks/clear`, optionally scoped to one `"principal"` while
  keeping other bots blocked), (2) a newer unread reply (1:1 or group) refuses unless
  `last_seen_message_at` (full `RFC3339Nano` precision, not in the future) names the latest
  incoming message read, (3) `ops.uploader_heartbeats` for `android_messages` must have a
  healthy check-in within 15 minutes (30-day check-in history is stored in
  `ops.uploader_heartbeat_history`), and (4) at most 2 automatic texts per hour per
  recipient across all bots, measured at approval around each text's own send time
  (`not_before` if later than now). Non-bot shared-token sessions and texts without a matching
  `auto_approve` token still land in `pending_review` for Zach, and manual approval is never
  blocked.

Only an issuer's child carries a principal, as `parent_principal`, and only:

- if Zach allowed that issuer to assert it (`--assert` at creation, or
  `pdw token principals <issuer id> workflow:a workflow:b`, which replaces the list;
  no principals clears it), checked when the child is minted (403 otherwise);
- if it names the run's own `workflow_id` label (`workflow:heating` needs
  `workflow_id: heating`);
- while the issuer may still assert it: removing a principal from the issuer strips it
  from every live child on its next request (the child still works as a plain `agent`
  token, so its proposals go to review).

The proposal records it in `upstream_mutation_requests.requested_by_principal` beside
`requested_by_token_id`; the policy evaluator (`PolicyGrant.Covers`) and the worker's
claim-time re-check (`upstream_mutation_policy.py`) accept a grant whose `token_id`
matches, or whose `principal` matches a non-empty principal on a token-authenticated
request. A grant names exactly one of the two, and is created like any grant: a
`pdw.mutation_policy` proposal `grant: {id, policy_id, principal: "workflow:heating",
label, expires_at}` that Zach approves.

## Why `agent` is narrower than `full`

`cli_authorize` is meant to be called by an agent, for an agent. Without a narrower
scope, the `agent` token could do two things the issuing MCP session cannot:

- approve its own `propose_mutation` through the review API;
- mint a longer-lived token.

So an `agent` token reaches only `/api/tools`. That is every warehouse tool, including
`propose_mutation` and proxied connections, and it is everything `pdw` itself calls.
Any other path returns 403 naming the scope.

The tool's result carries the bootstrap code, so `cli_authorize` must never set
`LogOutputField`: its log line says how the call went and not what it returned. The code is
short-lived, but Loki keeps logs far longer than 15 minutes.

## The Kindle's `feed_shelf` token

The rooted Kindle builds its daily Feed shelf with `pdw feed shelf`
([local-uploaders.md](local-uploaders.md)). A portable e-reader is easy to lose, so it never
holds a `full` token (SQL, search, mail, connections) or the master secret. A `feed_shelf`
token reaches exactly the three paths the shelf calls, matched whole
(`auth.FeedShelfPaths`): the `feed_list` tool, the article reader and the engagement log.
Every other tool (`sql`, `search`, `feed_get`, ...) and route is 403 naming those three, and
it decides no mutation. An issuer cannot mint one.

```bash
pdw token create --name kindle-feed-shelf --scope feed_shelf --idle 365d   # master secret
```

The Kindle can sleep for weeks between runs, so it takes the longest idle window and no
hard expiry. Install it on the Kindle with `pdw login --token` (its config lives under
`/var/local/kindle-pdw/config/pdw/config.json`), and revoke it with `pdw token revoke` if
the Kindle is lost. It is not an upload key: the screen uploader signs with
`PDW_INGEST_SECRET`.

## Where it lives

- `app/internal/auth`: `Principal`, the scope check, and the static-bearer middleware.
  The master secret is checked first, then `TokenAuthenticator`.
- `app/internal/accesstokens`: the Postgres and in-memory stores, the token API and the
  redemption handlers, the bootstrap script, and the delegated issuer (`issuer.go`).
- `app/internal/clirelease`: `/cli/install.sh` and the release proxy behind it.
  `/cli/release/latest` is GitHub's latest-release JSON (cached 5 minutes, served stale
  if GitHub refuses) with every download URL rewritten to
  `/cli/release/download/<tag>/<asset>`, which streams the asset from GitHub. Only a
  `pdw-cli/v*` tag's platform tarballs and `SHA256SUMS` pass, so it is not an open
  proxy. It exists because a Claude Cowork sandbox got 403 from `api.github.com` on
  2026-10-09: GitHub refuses many datacenter egress IPs, and the app's is not one.
  `pdw update` and the background auto-update read the same proxy
  (`app/internal/selfupdate`), so nothing the CLI does reaches GitHub.
- `app/internal/server/tools_cli_authorize.go`: the MCP-only tool.
- `app/cmd/pdw-cli/token.go`: `pdw token`. `auth.go` holds `pdw login --bootstrap`.
- The Python twin of the DDL is `ensure_app_access_token_tables` in `postgres.py`, so a
  fresh warehouse inventory matches the catalog.

## MCP connector grants

Each OAuth MCP connector login (Claude, ChatGPT, any client that goes through
`/oauth/authorize`) is a row in `private.app_access_tokens` with kind `oauth` and scope
`query`, created when the authorization code is exchanged. Its access tokens (24 h) and
refresh tokens (365 days) name the row as `gid`, and both are checked against it:

- `pdw token list` shows each connector's grant with its client name and last use;
  `pdw token revoke <id>` turns that connector off. Its next MCP request is a 401 and its
  next refresh `invalid_grant`, so it has to authorize again. Other connectors and the
  master secret are untouched.
- A grant lapses after **90 days** with no MCP request and no refresh
  (`accesstokens.OAuthGrantIdleTimeout`).
- A good answer is cached in the app for a minute; a revoke clears it.
- When the grant store cannot answer (database down), `/mcp` returns a 5xx and
  `/oauth/token` returns 503 `temporarily_unavailable`, never 401 or `invalid_grant`:
  a connector told its token is invalid drops its login, and one told to retry keeps it.
- Tokens issued before grants existed carry no `gid`. Until
  `auth.LegacyOAuthTokenCutoff` (2026-11-28) such a refresh token still works and its
  first use moves the connector onto a grant whose id is a keyed hash of that token, so
  a retry lands on the same row and revoking it also stops the old token. Each
  refresh token minted before grants moves onto its own grant, so one connector can
  show more than one row. After the
  cutoff they are refused, and a connector unused for the whole 30 days authorizes once
  more.

The code is `app/internal/auth/service.go` (the OAuth handlers and `VerifyBearer`) and
`app/internal/accesstokens/oauth_grants.go` (the store side).

## The review sign-in

One configured web page on another origin may show PDW's own review app
(`ui://pdw/mutation-review`) for any mutation request, after a person signs in to PDW in that
browser. No server holds a key for it. It is **off until configured**: `PDW_REVIEW_PAGE_ORIGIN`
and `PDW_REVIEW_PAGE_REDIRECT_URI` (`app/README.md`), checked by `auth.NewReviewPage`. A missing,
malformed or mismatched value leaves it off and is one error line at start.

- **One client.** `client_id` is `pdw-review-page`, built in and public. Its only redirect address
  is the configured one, compared exactly, with no loopback exception. It must ask for
  `scope=review`, by name, with PKCE S256. `review` asked for any other way (another client, a
  registration, a refresh) is `invalid_scope`, whether the sign-in is on or off, and never
  answered with `query`.
- **The page** is `/oauth/authorize` from start to return: a mistyped secret shows the same page
  again. It says the device will be able to approve, edit and reject requests, and where it
  returns to. A secret in the address does not count.
- **What the token reaches:** on `/mcp`, an MCP server of its own (`server/review_signin.go`) with
  the review app's resource and `mutation_review_status` for any request. It is built from those
  two and nothing else, so a new tool or connection cannot appear in it. No other route takes the
  token, and it is not a static bearer. **Reading a pending request is the right to decide it**,
  because the status holds the signed link of the frame. The grant is signed into that link and
  recorded with each decision and edit as `app:inline:grant:<grant id>`.
- **Lifetimes:** access token 15 minutes, 30 days unused, 90 days after the sign-in at the most.
  The first is short because a page on another site holds it; the last makes a person type the
  secret again.
- **Each refresh replaces the refresh token.** The row's `secret_sha256`, which a connector grant
  does not use, holds the hash of the current one, replaced under the row's lock, so it holds
  across restarts and processes. A used one presented again ends the grant, and so does a code
  used twice. So a page must refresh from one tab at a time and store the new token before it
  uses it; an answer lost on the way costs a new sign-in and never leaves two live chains.
- **Revoking:** `pdw token list` shows the grant with scope `review`; `pdw token revoke <id>` ends
  it. Nothing is cached for these grants, so the next MCP request is a 401, the next refresh
  `invalid_grant`, and **a link already issued is refused too** (403), in every process. Changing the
  configured origin does not revoke a grant; revoke it as well. Nor does signing in again: each
  sign-in is a grant of its own, and an earlier one lives until it ends or is revoked. A signed
  PDF address already issued inside an opened review frame stays readable until it expires by itself.
- **When the grant store cannot answer,** `/mcp`, `/oauth/token` and the frame say 503
  (`temporarily_unavailable`) and use nothing up: the same code or refresh token works afterwards.
- **Cross-origin:** `/mcp` and `/oauth/token` answer exactly the configured origin, its preflights
  before any bearer check and its refusals too, with `Vary: Origin`, never with credentials, `*`
  or `null`. The cross-origin guard on `/mcp` stays on for every other origin, and for a `query`
  token from the configured one (`auth.ReviewCrossOriginGuard`).
- **Discovery documents do not mention it.** A browser page on another origin cannot read them,
  and naming `review` there would invite other clients to ask for it. The page uses the three
  fixed addresses.
- **Older builds refuse all of it.** Codes and tokens are signed under types of their own
  (`review_code`, `review_access`, `review_refresh`) and a link's signature has three parts, so a
  build from before the sign-in answers "wrong token type" rather than issuing `query`.

The code is `app/internal/auth/review_signin.go`, `app/internal/accesstokens/review_grants.go` and
`app/internal/server/review_signin.go`; the tests are `app/internal/server/review_signin_test.go`
and, in a real browser, `review_signin_browser_test.go`.

## Keys and rotating the master secret

`PDW_SECRET_TOKEN` is the root. `auth.Keyring` derives a separate subkey per purpose
from it with HKDF-SHA256 (OAuth tokens and client ids, legacy grant ids, object
download links) and a short key id, also HKDF-derived, that names the secret without
revealing it. OAuth values are `<key id>.<body>.<sig>` and a download link's `sig` is
`<key id>.<mac>`, so the verifier knows which key to use. Values from before key ids
(`<body>.<sig>`, and a `sig` without a key id) still verify against the raw secret.

Three uses stay on the raw secret by design: upload signatures (every uploader holds the
secret and signs with it, in Go and in `ingest_client.py`; the `object-upload` prefix
keeps those MACs apart), the static bearer, and the consent page.
`private.mcp_connections` keeps its own derived AES key. Since 2026-11-23 three columns
beside the sealed payload are plain text: `status`, `status_changed_at` and `last_error`
(the redacted cause of the last failure, never a credential), which
`marts_ops.mcp_connection_health` reads. A token refresh the provider refuses (a 4xx such
as `invalid_grant`, or a 401) sets `authorization_failed` and sends one push alert as the
connection enters it; an unreachable token endpoint, a 5xx or a 429 is retried once and
then reported as `transient:` without changing the status. Before this, every refresh
error read "upstream authorization expired" and flipped the status, with the cause
dropped. A session that will not open, or a tool list that cannot be read, writes its redacted
cause to `last_error` as well, and rows saved before the plain columns existed get their
status at app boot. Since 2026-11-30 a failed sign-in writes `last_error` too: the provider's
callback `error` and `error_description`, or the token endpoint's refusal, redacted. Only
the flow that is pending can write it (its own browser, or a pasted loopback redirect);
a stale or foreign callback is logged and changes nothing.

`PDW_SECRET_TOKEN_PREVIOUS` opens a rotation window. While it is set, the previous
secret still verifies everywhere the current one does (OAuth tokens and client ids,
download links, uploads, the static bearer, sealed connections), except the consent
page, which takes only the current secret. New signatures always use the current key,
and every use of the previous secret as a bearer is logged with the client name. To
rotate:

1. Generate a new secret (at least 32 characters). In the deployment env, set
   `PDW_SECRET_TOKEN_PREVIOUS` to the old value and `PDW_SECRET_TOKEN` to the new one,
   then deploy. At boot the app re-encrypts `private.mcp_connections` under the new
   secret.
2. Update every client that holds the secret: `pdw login` on each machine, the uploader
   `.env` files (`bin/sync-mac-device-runtime`), the phone app, the web pages, and the
   Dagster env. Watch the logs for `previous master secret used`, which names the
   clients still on the old one.
3. Leave the window open long enough for idle connectors to refresh: each refresh
   re-signs their tokens with the new key. A connector that does not refresh during the
   window authorizes again.
4. Unset `PDW_SECRET_TOKEN_PREVIOUS` and deploy. Anything still signed only with the old
   secret stops verifying.

## External feeds

The web app's **External feeds** tab (`/external-feeds`) issues dedicated keys,
shows creation, optional absolute expiry, last use and lifetime request counts,
and revokes keys. Administration uses the same root-only `/api/auth/tokens`
API as `pdw token`. Keys are shown once and stored only as SHA-256 hashes in
`private.app_access_tokens`; no new credential table or upstream MCP connection
is created. The name “External feeds” distinguishes these outgoing read interfaces
from **Connections**, which proxies upstream MCP tools.

The first scope is `feed:voice-memos`. It permits only
`GET /api/external-feeds/voice-memos`, with
`Authorization: Bearer <client>:<key>`. A feed key cannot query SQL, use MCP,
read other PDW endpoints or administer keys. Other credentials cannot read the
feed; issue a dedicated key. Feed keys have no idle expiry; an optional
`expires_at` (RFC3339, in the future) is a hard deadline. Revocation and expiry
are checked on every request, including conditional requests.

The response is `{feed: "feed:voice-memos", recordings: [...], next_cursor: "...", has_more: false}`.
Each recording includes `source`, `account`, `recording_id`, `content_sha256`,
`recorded_at`, duration, title, summary, transcript, participants/action-items/evidence
JSON text, calendar result and transcription/enrichment timestamps. Storage URLs
and audio credentials are excluded. Identity is the source/account/recording-id
triple; use `enriched_at` to detect revised enrichment (NULL: not enriched yet).

Start with a GET without `since`. After processing a response, persist its opaque
`next_cursor` and pass it as `?since=<next_cursor>`. Drain pages immediately while
`has_more` is true; otherwise poll once per second with that cursor. Each response
has at most 200 recordings in arrival order. Keep the cursor on a 304 or error;
only advance after processing a successful response. Retain the ETag for the
same request URL and send `If-None-Match`; unchanged results return 304.

`ops.external_feed_items` stores only the current ready version of each item.
Refreshes read the unified mart, remove ineligible items, and allocate new arrival
numbers from `ops.external_feed_seq` when a memo becomes ready or its payload
changes. A transaction advisory lock covers allocation through commit, so a reader
cannot advance past an uncommitted arrival. Late/backdated enrichments and arrivals
between pages receive later numbers and cannot be skipped by cursor paging.
The indexed `(feed, sync_version)` read is bounded to 201 rows (one lookahead);
the entire refresh/read has a two-second deadline. The read itself takes no lock:
numbers are allocated only under the lock and each refresh commits before the next
takes it, so a reader never sees a number while a smaller one is still
uncommitted. The 48-hour window remains based on recording time. A consumer offline
beyond that window cannot recover expired recordings from this endpoint.

Each refresh materializes the mart query once and filters changed payloads before
calling `nextval` or upserting. An unchanged refresh neither allocates sequence
values nor locks/writes item tuples; only the separate per-key usage counter is
written. The sequence's catalog-qualified name is bound as a regclass parameter,
not placed inside a quoted relation marker.

A refresh runs at most once per 20 seconds per app process
(`externalfeeds.DefaultRefreshInterval`); a poll in between is only the cursor read
of `ops.external_feed_items`, so a newly ready memo can take up to 20 seconds to
appear. Before this, every once-a-second poll re-ran the whole projection, which
made it the warehouse's largest consumer of database time in a pg_stat_statements
audit. The interval is a clock on purpose, not a `max(enriched_at)`
watermark: the same refresh removes items that aged out of the window or became
ineligible, and neither moves any timestamp. A failed refresh is not recorded, so
the next poll retries it.

Voice enrichment must postdate its latest transcription (`enriched_at >= transcribed_at`),
with one exception: a `google_recorder` or `apple_voice_memos` memo in which the
transcriber heard exactly one speaker is listed as soon as it is transcribed. Enrichment
adds a title and a summary to such a memo but hardly changes its words. Until it is
enriched the item carries the raw transcript, the source title (else the filename) and
NULL in every enrichment field, also when an older transcript was enriched; then the same
item is delivered once more at a higher cursor. Conversations, calls, voicemails, other
sources and a transcript with a missing or blank speaker label wait, because the labels are
stored just after the transcription run. Only labels of the run's own transcript count, and
one transcript's segments are stored in one transaction.

Any other re-transcribed memo disappears until re-enrichment finishes. Calendar matching
is part of enrichment; unmatched outcomes qualify. Session joining does not hold
recordings back, so a stopped-and-restarted memo may arrive as separate parts.
There are no deletion notices or tombstones when a memo disappears or ages out.
A memo that re-qualifies after re-transcription and re-enrichment is delivered
again at a new cursor position. Consumers should upsert/deduplicate by the stable
`(source, account, recording_id)` identity, rather than treating each delivery as
a different recording.

The registry in `app/internal/externalfeeds/registry.go` supplies scope, endpoint,
display name, source query and handler. Authentication, server mounting and the
web UI consume it; the UI discovers definitions at `GET /api/external-feeds`.
Voice memos are the only registered feed.

Usage counts every authorized GET, including 304 and failed feed reads, and stamps
last use on each request. Per-poll writes change only unindexed `request_count`
and `last_used_at`, allowing HOT updates rather than churning the `updated_at`
index. Counters are exact and constant space per key; there is no per-poll log.
If usage cannot be recorded, the feed returns 503 rather than serving an untracked request.
