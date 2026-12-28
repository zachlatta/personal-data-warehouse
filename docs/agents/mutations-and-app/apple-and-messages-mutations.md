# Apple Notes, Apple Contacts and messaging mutations

Part of [mutations-and-app.md](../mutations-and-app.md). Start at [AGENTS.md](../../../AGENTS.md).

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
