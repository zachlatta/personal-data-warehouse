# Priority correctness benchmark

Labels and reports never go in git; see [search benchmark privacy](search-benchmark.md#privacy).
The editing surface is `.priority-eval/ground_truth.json`, mirrored to
`private.priority_benchmark_labels`. Aggregate measurements go to
`ops.priority_benchmark_results`; `marts_ops.timeline_priority_correctness` joins
the private requirements manifest to those measurements without exposing IDs.

The file has `requirements` (adapter → stratum → required count) and `labels`
(adapter, event_id, expected, stratum). Missing labels are rejected before
publication. Every declared stratum must be present in full. Missing events count
as errors, and each adapter must score at least 90% over its declared samples.
Independently labeled `self` events also form a gold stratum: at least 90% must
remain classified as self (recall). This floor applies per adapter with any gold
self labels, so background-heavy samples cannot hide a classifier dropping all
human acts. Self precision must also reach 90%: true human self acts divided by
all predicted-self events in `blind_self_precision` strata (including names with
that prefix followed by `_`), when declared, or all labels otherwise. Each
independent precision stratum must meet the floor; a passing older cohort cannot
hide a failing new one. An explicitly declared precision sample with no self
predictions fails. The mart exposes counts, precision and gold-self recall;
measurements lacking precision evidence fail until refreshed.
Empty/unpublished labels, absent strata, unmeasured labels, changed label versions
and measurements older than seven days all fail loudly. The C2 audit derives its
adapter coverage from this manifest, rather than maintaining another adapter list.

## Independent labels and coverage

The first sample uses the fixed window 2026-11-04 18:00 UTC through 2026-11-11
18:00 UTC, taking the first 25 events per adapter by `md5(event_id)`. No tier is
filtered or projected while labeling. A second sample takes ten events per emitted
tier, ordered by `md5(event_id || 'stratified-2026-11-11')` in the same window.
The selection query uses priority only to partition the draw; it projects an
opaque hash of the partition, not its assigned priority. Assigned tiers are
revealed only after expected labels are locked.

Read content, recipients, channel/thread context and provider provenance before
labeling. Store expected tiers in the private file before scoring; never relabel a
failure to agree with the classifier. Fix rules when an adapter fails. The strata
include genuine self acts, direct correspondence and peripheral conversation where
those tiers exist. Evaluate an always-background baseline to check that each
agent adapter fails the 90% bar. A small sample is not a corpus-wide guarantee;
supplement it with a fresh hash-ordered review of surviving self turns.
The SQL classifiers are measured deterministic baselines; agents make the
independent labeling judgments.

The self-precision draw uses the October 26–November 12, 2026 UTC window (upper
bound exclusive). For each agent adapter, take the first 40 events classified
as self by the baseline SQL, ordered by
`md5(event_id || 'self-precision-2026-11-12')`. Project source content, parent
context and provenance, without assigned or revised tiers; lock judgments before
evaluating revised SQL. Keep this stratum separate from the blind all-tier draw,
tier-stratified coverage and targeted regressions. After changes, audit a fresh
40-session self sample with a different hash seed and report every machine case.

The delivery-focused replication uses the same fixed window and salt
`delivery-blind-2026-11-12-7c4f2a`: draw 50 baseline-self sessions and 80 baseline-self
user turns by hash order, excluding already labeled events. Lock source/context
judgments before evaluating revised classifications. Store this cohort separately
as `blind_self_precision_delivery`. Sender-tool evidence supplies the independent
`targeted_agent_deliveries` stratum; its labels remain event IDs only.
The resulting-self holdout uses salt `post-delivery-self-2026-11-12-r9`, drawing
40 sessions and 60 user turns while excluding all earlier labels. Preserve its
independent judgments in `blind_self_precision_holdout` and enforce its own floor.

Every adapter that can emit `direct` is labeled. The 2026-12-02 cohort covers the
eleven that had no labels: 20 events per adapter by `md5(event_id)` (stratum
`blind_2026_12_02`) and five per stored tier by
`md5(event_id || 'tier-stratified-2026-12-02')`, excluding the blind draw
(`tier_stratified_2026_12_02`). Windows are fixed per adapter by where its events
are: 2026-11-04 18:00 to 2026-11-11 18:00 UTC for android_message,
android_notification, calendar_event, hacker_news_item, slack_file and
whatsapp_message; 2026-11-18 18:00 to 2026-11-25 18:00 for apple_message and
x_notification; 2026-11-25 18:00 to 2026-12-02 00:00 for x_post; and 2026-10-01 to
2026-12-02 for github_issue and github_comment. The draw projects content, chat
size, channel membership and Zach's own messages in the chat, never the tier.

Paseo's retained local agent records contain parent-agent labels, but PDW has no
corresponding registry or launch-source columns. Provider JSON in the evaluated
window lacks those Paseo keys. Ingesting parent-agent and schedule/workflow launch
provenance, keyed by provider session ID, is a follow-up; it would replace the
opening role/ownership and probe heuristics with structural evidence.

Targeted regression labels are a separate `targeted_human_duplicates` stratum,
not part of either blind draw. They cover human requests sent to multiple agents,
the human originals of Codex subagent copies, and their typed follow-ups. Label
these from source context before measuring the proposed SQL. Their expected self
labels contribute to the same per-adapter gold-self recall floor. Preserve the
blind sample and its judgments when extending this stratum.

The separate `targeted_automation_envelopes` stratum covers schedule run
declarations (including one-shot runs), automatic request dispatch, repository
routing, reviewer transitions and temporary-root helpers. Label these from their
source provenance, not the currently assigned tier. When changing an adapter,
audit both self-to-background and background-to-self changes across the full
evaluation window. Review every changed row and scan surviving self openers for
recurring automation. Preserve the repeated-opener baseline unless a labeled
human counterexample justifies narrowing it.

## Rules

Untargeted public community Slack chatter is noise, regardless of membership;
private channels/group DMs, public name mentions, broadcast replies and addressing
use the cc/direct rules. Attachment shells are background.

Automated agent prompts are background, and only sessions Zach starts himself are
self (Zach, 2026-12-01: a scheduled job he asked for is not his own act). An email
Zach writes to his agents is his act: the turn that delivered it is self, the
dispatcher's session stays background. That holds whatever the dispatcher wraps
around it (a follow-up instruction, a continuation of an earlier run), and each
Gmail message counts once: only its first delivery is self. The proof is the
dispatcher's own envelope (its label, the header after the subject, the footer
after the body) and an address that started his own workflow, never a display name
or a quoted `From:` line
(`src/personal_data_warehouse/email_delivery.py`). The detailed provenance, envelope and
repetition rules are in the [agent sessions guide](../app/internal/guide/topics/agent-sessions.md).
The fan-out probe examines at most 16 matching deliveries and requires four
distinct non-subagent sessions. Repeated deliveries within one session do not
establish fan-out; a limited probe can conservatively miss automation.

User-channel turns delivered by another session are machinery. Resolve parent
priorities after the materialized source-page limit, then collect candidate
delivery tool calls only across that page's human-session time range. Partial
`agent_delivery_idx` source indexes cover the shared delivery predicate and
timestamp. Calls include shell `paseo send`/`run` and agent-prompt MCP tools.
Require a different source/session and a preceding call within ten minutes.
Normalize JSON/shell escaping and whitespace; compare the entire message at
48–127 characters, or at least three of four disjoint 32-character fingerprints
for longer messages. This tolerates interpolated paths, timestamps and ports
without evaluating shell code. Shorter common text is insufficient without a
recipient/launch registry. Explicit parenthesized agent-relay markers are also
background. Human text with no matching earlier call stays self.

A text or text alert from a service is noise: short codes, toll-free numbers and
named services that text from an ordinary number (a sender saved as `HCB …`: HCB's
receipt bot, which Zach answers with receipts, so the never-replied broadcast rule
misses it). "Alex from HCB" is a person. The PDW and Intelligence apps' own phone
alerts are copies of machinery already on the timeline (Intelligence's are its
agents' chats and workflow asks) and are background; so are Paseo's agent
permission alerts and Gemini's answers. A missed call is judged by the number
after "Missed call from". An unsaved sender that signs with a "Name: " banner in a
chat Zach never wrote in, or sends a one-time code or an opt-out confirmation, is
a service. Google Play services and Android's hidden "sensitive" one-time codes
are noise; a Google Chat app relaying a Drive share (`Google Drive (App)`) is cc.
An ongoing status alert (navigation, playback) is a system notice, noise, so that
`background` stays the machinery an agent scope reads. A chat with Zach's own
address is agents testing delivery: background on both sides.

Machine mail never reaches `direct`: an auto-reply or out-of-office reply
(subject, `Auto-Submitted: auto-replied`, `X-Autoreply`) is noise, as is bulk mail
(`Precedence: bulk`, `List-Unsubscribe`, newsletter subjects); list mail
(`List-Id`), a generated notice (`Auto-Submitted: auto-generated`) and a
held-message moderation notice are cc. These only demote what would be direct,
and list or bulk mail in a thread Zach wrote in, and relays (GitHub, Docs), keep
their tier.

Taking part in a thread means Zach wrote in it. His vacation responder answers
machines too, so what it sent counts in none of the checks for his part in a
thread, nor in the count of people he writes to.

A role name (`hello@`, `support@`, `bot@`) marks a machine only when it is the
whole mailbox name. A longer name that ends in one is a person at a personal mail
provider (`example.user.hello@gmail.com`), and elsewhere when a mail client sent it.

Gmail files some mail a person wrote under Updates, beside the receipts. Four kinds
leave `noise`: `direct` when addressed to Zach, `cc` when he is only copied:

- **A message a marketplace relays**: an `X-Category: message` reply whose `Reply-To`
  is an address made for that one conversation. Its receipts and reviews have none.
- **A staff answer from a support desk**: a reply the help-desk software stamped with a
  staff comment. `direct` only in a case Zach wrote in himself, otherwise `cc`.
- **A typed note**: sent from Gmail or Outlook (its `Message-ID` says so), with no
  mailing-software or list header and no role address.
- **A request to sign** from an e-signature service. The first request needs nothing of
  Zach's in the thread. A later reminder, which the service sends on a timer with
  `Reminder` opening the subject, is `cc`, and `direct` only in a thread Zach wrote in.
  Finished and voided ones stay noise.

### A person's answer to Zach

An answer that a person wrote to something Zach wrote leaves `noise` too, whatever put it
there: a role address (`support@`, `marketing@`), Gmail's Promotions, a help desk. It is
`direct` when addressed to Zach, `cc` when he is only copied. The rule is asked last, of
mail that every other rule calls `noise`, and needs all three of these:

- **It answers Zach.** `In-Reply-To` or `References` names a message he sent, from any of
  his mailboxes; or it has the subject of a reply and he wrote earlier in the thread.
  "Re:" alone proves nothing. His vacation responder's mail does not count as his.
- **A person wrote it.** Help-desk software marks a staff comment, or a mail program or the
  company that hosts the mailbox names itself in the headers. Without either, the message
  must quote what it answers and come from no sending service: Gmail, Outlook and small
  mail servers send people's mail so. A `Message-ID` from Gmail alone proves nobody, because
  programs send through Gmail too. Under a subject of its own, the text must quote mail
  with him. A mail with no text of its own proves nobody.
- **Nothing says that software wrote it**: `Auto-Submitted`, `Precedence: bulk`, one-click
  unsubscribe, a sender named for a machine (`no-reply@`, `notifications@`, `-bot@`), the
  subject of a receipt, an absence notice or a survey, or the text of one ("we have received
  your request", "how would you rate our service"), in English, German, French, Spanish,
  Portuguese, Dutch and Italian. Only the message's own words are read, and on a help desk's
  page only the newest comment: an old receipt below it, or the title Zach gave his mail,
  says nothing about the answer. An answer time or a rating link in a person's signature does not count.
  Mail that arrives within twenty seconds of the mail it names is a robot's in any
  language.

A staff answer from any help desk is `direct` in a case Zach wrote in. His part is his
mail, or his own words printed on the page of the answer: he may have opened the case in a
web form. In any other case it is `cc`, also when a company's software opened the case in
his name; only in Zendesk's form, which does not show who wrote a comment for him, does
such a case count as his own words. For Intercom's current mark an older rule decides, and
counts only his mail in the same thread. Ticket confirmations, automatic answers, surveys
and reminders from the same software stay `noise`. So does mail with which a desk opens a
case itself (a renewal offer, a compliance notice, a welcome): programs send those under a
staff member's name and in the staff's mark. An answer shows what it answers: it names a
mail that is not the desk's own, carries somebody else's words below its own, or follows
Zach's own mail in the thread and was not sent by a rule of the desk.

When the tests cannot tell, the mail stays `noise`. Some real answers do: from desks that
print no name above an answer, so that it looks like Zach's own words sent back to him; from
services that mark a person's mail and a robot's alike; from a mail program whose name the
rule does not know, unless Gmail or Outlook sent it; and where a person uses the words of
a receipt. The other way round, the tests cannot see a receipt that comes later than twenty
seconds, in words they do not know, when it quotes his mail or carries the mark of a desk's
staff or of a mail program.

Zach's own mail can arrive after the answer to it. The last 72 hours of mail are sorted
again on every sync, so the tier follows. He can also write in a staff case for the first
time after more than 72 hours: the older staff answers then keep `cc`.

### Shared-inbox notices

A shared inbox service mails every follower a copy of a team's conversation: people's
messages, staff answers, automatic receipts and forwarded alerts alike. These are `noise`.
Zach reads fewer of them than of the mail in `cc`, and answers there almost never. A notice
is `cc` when it is for him: the conversation was assigned to him, somebody mentions him, or
the message names him. Someone else called Zachary does not count, nor do the notices that
he joined a team or that quote his mail.

### Mail from signing services

Three more kinds come from e-signature services, in any Gmail category and
in any thread:

- **A viewed notice** ("somebody viewed ..."): somebody else opened a document. It asks
  nothing of Zach, so it is `noise` whoever it is addressed to.
- **A new comment** ("New comment on ..."): a person is speaking about the document.
  `direct` when it is to Zach, `cc` when he is only copied.
- **An expiration notice** ("Expiration Pending: ..."): the service repeats a request on a
  timer, so the rule for reminders applies: `cc`, and `direct` only in a thread Zach
  wrote in.

A document's title can sound like a request, so a viewed notice is one only when the
service's own sentence in the text says that the document was viewed ("opened and viewed
your documents", "Your document has been viewed"). A mail whose text also asks for a
signature in the usual words, or has no such sentence, keeps the tier the other rules
give it.

### Kinds that never reach `direct`

Eleven more kinds that would be direct are noise, the first two even in a thread Zach
wrote in:

- **A monitoring alert**: the subject opens with an alert state (`[tool] WARNING:`,
  `[FIRING:2]`) and mail software sent it (`X-Auto-Response-Suppress`, `Feedback-ID`,
  `Auto-Submitted`). The address is often a teammate's; the same words typed by the
  teammate stay direct.
- **A finished signature** from an e-signature service. A request to sign keeps its
  tier, and any request wording wins over the document's title.
- **A newsletter**: a `List-Id` with one-click unsubscribe, unless Zach had already
  written in the thread. His forwarding it is not a conversation with it. One-click alone
  is not enough (an invitation from a friend can carry it), nor is bare `Precedence: bulk`
  (a help desk puts it on answers to a case).
- **A bulk broadcast**: `Precedence: bulk` or `junk` paired with RFC 8058 one-click
  unsubscribe (without `Precedence: list`), unless Zach wrote earlier or replied directly
  to the sender in that thread.
- **Automated booking and reservation notices**: routine booking, parking, rental, or
  itinerary confirmations and reminders from a non-personal address that carry an
  automated delivery signal (transactional/ESP headers, a bulk Gmail category, or a
  booking role address). A human note with no mailer headers, a landlord or host, a
  personal mailbox, a thread Zach engaged in, and any canceled, unconfirmed, or
  payment-due booking stay direct. So does a trip that moved: a schedule or gate change,
  a delay, or a new departure, arrival, pickup or check-in time. Policy text about what
  might change ("if your flight is delayed", "times may change") does not count, nor does
  an amendment that moves no time.
- **Automated check-in reminders**: travel, rental, or hotel check-in prompts (such as
  online or mobile check-in notices) delivered by booking or marketing software. Human
  "just checking in" messages, meeting check-ins, and personal host instructions stay
  direct.
- **Automated usage and quota limit notices**: threshold warnings (for example, a
  percentage of monthly quota reached) delivered via CRM/ESP headers or bulk categories,
  even under an account representative's name or when forwarded. Impending suspension or
  payment failures stay direct.
- **Hosting traffic notices**: a server has used, or is about to use, the traffic or
  bandwidth its plan includes. A threatened suspension stays direct.
- **Mass holiday mailings**: standalone holiday greeting subjects paired with a genuine
  collective-audience signal (such as a group salutation or organizational sign-off) or
  bulk headers. Personal holiday notes and plain cold pitches stay direct.
- **Vendor policy notices**: a company telling all its customers that its own subprocessor
  list, terms, privacy policy or data processing addendum changed. The subject names the
  document, the text says "we" changed it or when it takes effect, and mass-mail software
  sent it. A person writing about a contract or a policy stays direct, even from a `legal@`
  address or through a sales tool: speaking as "I", asking a question, asking him to sign
  or send something back, attaching a draft, offering a call or writing about "your policy"
  all count as a person, and so does anyone Zach has written to more than once. A notice he
  must accept or act on stays direct.
- **Cold outreach that scripts its own opt-out**: a quoted list command to send back
  ("stop", "unsubscribe", "opt out", "remove me"), from a business address Zach has not
  written to twice, in a thread he has not written in.

All other cold outreach stays `direct` on purpose. A plain pitch and a first letter from a
stranger look the same to a rule, and losing the letter costs more. Inviting a "no thanks" or
a "pass" is something real people write. A sales tool's unsubscribe footer or header is no
signal either: the same tool carries a person's answer to Zach's own enquiry, sign-up,
registration or introduction. Mail that needs Zach to act today (requests to sign,
canceled or unconfirmed bookings, a trip that moved, payment due or failed, impending
account suspension) stays `direct`.

A quote of Zach's post without an @-mention is people talking about
him in public: cc on X, in posts and in notifications alike.

Marketplace human messages are direct; buyer offers and app-install requests are
cc relays. Generic marketplace promotions and CI notices are noise.
Outbound numbered email sequences to at least ten distinct recipients with the
same subject within ±3 days are bulk noise; a reply in an established human
thread stays self. Numbered sequences include week/day/lesson/part/step/episode
counters, rather than a particular campaign name.

## Commands

```sh
uv run python scripts/priority_benchmark.py sql --proposed
uv run python scripts/priority_benchmark.py sql --proposed --output details
uv run python scripts/priority_benchmark.py publish-labels
uv run python scripts/priority_benchmark.py pull-labels
uv run python scripts/priority_benchmark.py measure
```

`sql` is read-only: put its SQL in ignored scratch and use `pdw sql --file` after
reading columns. The evaluator executes the adapter SELECTs, checks every SQL
rewrite anchor, and recomputes parent sessions before turns. Any adapter whose
source row appears once as `@relation t` (or whose relation is read once inside a
subquery aliased `t`, as calendar_event keeps each event's newest sync) and whose
`event_id` is that row's key columns joined by `|` is evaluated by binding that
relation to the labeled rows, so its own SELECT (every probe into other rows
intact) runs on exactly the labeled events; `supported_adapters()` lists them, and
a label for any other adapter is refused. A test requires every adapter whose
classification can return `direct` to be supported (android_notification,
android_message, apple_message, whatsapp_message, x_post and calendar_event among
them), not only the agent, Slack and Gmail adapters the benchmark began with.
Another runs the proposed SQL over every seeded fixture row of every supported
adapter and requires it to reproduce the stored tier exactly. Gmail's query-role
evaluation rebuilds its inaccessible caches from public rows using the engine's
shared correspondent aggregation; it tests fresh-cache semantics, not daily cache
timing. Tests execute the proposed SQL against a fictional warehouse.

`publish-labels` and `measure` require a trusted database URL and write production
when pointed there. Publishing invalidates previous measurements. Publish first,
then measure stored output after adapter reclassification; deploying code alone
never creates labels or manufactures a passing grade. `pull-labels` restores the
private editing file. Use the same approved writer environment as search/answer
benchmark publication; keep its connection URL out of commands, logs and git.

## Scheduled measurement

The Dagster `priority_benchmark` asset runs in `priority_benchmark_job`, scheduled
by `priority_benchmark_daily` at **05:37 UTC every day**, enabled by default.
It measures stored timeline classifications against the published private labels;
it neither labels events nor invokes an agent. An active-job guard and exclusive
lock prevent overlapping scheduled runs. The job has a 15-minute runtime cap and
one retry after a transient failure.

Before labels are published, the asset succeeds with `skipped: labels unpublished`
at informational log level. It writes no measurement, and the mart remains
`unpublished` / `failing`. Invalid published labels or database errors still fail
the job. Pipeline health tracks the measurement timestamp with a two-day interval;
the correctness mart independently fails measurements older than seven days.

Measurements describe stored classifications. After adapter rules change, measure
once history catch-up covers the labeled window and its parent sessions. The daily
schedule refreshes the measurement against the same independently labeled set.

## Screenshots as a second witness

The labels above grade a fixed sample. `marts_ops.screen_self_audit` checks `self`
against what the screen timelapse saw, with no labels, once a day per channel (email,
Slack, phone messages, WhatsApp), plus one channel that needs no screen
([below](#emails-to-his-agents)). The pipeline-health collector runs it (the
`screen_self_audit` module) over the seven days that ended two hours ago and stores each
run in `ops.screen_self_audit`. The mart keeps 30 days of runs; `is_latest` marks the
newest one.

- **follow_through**: the share of active frames in a messaging app
  (`marts_screen_timelapse.active_screens`) whose reading says Zach is composing,
  replying, sending or posting, and that are followed within 30 minutes (or preceded
  by up to 10) by a `self` event from that channel's adapters. A draft on screen is
  not a send, and an abandoned draft has no event to find, so this is a lower bound.
  `sent_recall` is the same share over frames that show a finished send.
  A frame showing a reply sent earlier matches a `self` event of the channel sent
  in the day before whose title carries the frame's window title (the thread's
  subject, eight characters or more). Zach mails his agents (`zrl-bot`) from a
  mailbox PDW does not sync; each such email reaches the timeline as the agent
  turn that delivered it, which is `self` and flagged `zach_email`. Those turns
  count for the email channel, and match only frames whose window title or
  reading names the agents' inbox, since he mails them many times a day.
  `sent_recall` is read over `recall_window_days`: 7, 14 or 28 days, the
  narrowest holding five send frames (`recall_sent_frames`), because synced
  sends on screen run at one or two a week.
- **screen_coverage**: the share of the channel's `self` events with an active frame
  on any device within 6 minutes. A `self` send while no screen was in use is what an
  automated send filed as Zach's looks like.

A channel reads `failing` when three or more act frames reach no `self` event, or
when fewer than half of ten or more `self` events had a screen in use. It reads
`attention` below 50% follow-through or 80% coverage, and `unknown` with no evidence
or a run older than two days. The newest Slack run also reads `attention` while
`slack_history_starts_overdue` counts a conversation whose first message is overdue to
be confirmed ([Slack](agents/slack.md#every-conversation-is-read-from-its-first-message)).
`scripts/contract_audit.py` reads a flagged channel as
C2 yellow. Frame selection uses the describing agent's own words (app plus summary).
It is a measured baseline, not a judgment of its own. The thresholds were set from
the first prod measurement (2026-11-26), whose numbers stay in the warehouse.

### Emails to his agents

The `agent_email` channel (`agent_email_audit.py`) asks whether each email Zach sent
his agents is in `self` exactly once. It finds the emails without the timeline's rule:
an address is his when the dispatcher started his own email workflow for it in the last
28 days, and every Gmail message an agent turn names under such an address counts,
whatever wrapped it. A wrapper the rule does not know therefore shows up as a miss.

`delivered_emails` is how many it found, `delivered_emails_missing` how many have no
`self` turn, `delivered_emails_duplicated` how many have two or more, and
`self_emails_unverified` how many flagged `self` turns it could not verify. One miss or
one duplicate reads `failing`, and `scripts/contract_audit.py` reads that as C2 red. An
unverified turn reads `attention`, and no emails at all reads `unknown`.
