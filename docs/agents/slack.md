# Slack

Moved out of AGENTS.md on 2026-10-01 so the file every session loads holds only the
contracts and the rules every change needs. Start at [AGENTS.md](../../AGENTS.md).

## Slack conversation discovery, and the page-1 trap

**Slack sync has two independent halves, and only one of them was ever monitored.**
`conversations.list` *discovers* conversations into `base_slack.conversations`; every other
stage (freshness, coverage, read-state, members) then runs off those **cached** rows with
`use_existing_conversations=True`. So a conversation that discovery never sees is not
merely stale — it is invisible to every downstream stage forever, and no amount of healthy
message throughput anywhere else will reveal it.

Discovery walks the list in bounded slices, `SLACK_ASSET_METADATA_CONVERSATION_PAGE_LIMIT`
pages per metadata run. Until 2026-08-24 that walk **restarted at page 1 on every run and
stopped after one page**, because no cursor was persisted. Measured against the live Slack
API that day, the damage was:

| type | live | missing from the warehouse |
| --- | --- | --- |
| `mpim` | 2,788 | **172** — every group DM created after 2026-05-18 |
| `public_channel` | 13,157 | **1,948** — essentially every channel created after 2026-05-18 |
| `im` | 3,628 | 0 |
| `private_channel` | 114 | 0 |

1,181 real messages existed in Slack and nowhere in PDW. `im` and `private_channel`
survived only by luck — 114 private channels fit inside one 200-row page, and page 1 of the
`im` list happens to carry the newest DMs. For `mpim`, page 1 is the *oldest* 200 and every
new group DM lands on pages 12-13, which the walk could never reach. 2,354 of 2,597 mpim
rows still carried `synced_at = 2026-05-18T15:34:34Z`, the last full multi-page walk.

Three things now hold this up, and the second is the one that is easy to undo:

- **The walk is resumable.** `_refresh_active_conversations` stores its `conversations.list`
  cursor in `ops.slack_sync_state` under `object_type = 'conversation_list'` (`object_id` is
  the conversation type), resumes from it, and stores `''` at the end of the list so the next
  pass starts over and keeps cycling. A cursor Slack rejects (`invalid_cursor`) restarts the
  walk rather than wedging that type.
- **Both rotations are driven by state, not the wall clock.**
  `_metadata_conversation_types` picks the conversation type whose walk is furthest behind
  (preferring one mid-walk); `_coverage_stage` picks the coverage stage that has gone
  longest without a turn inside the first tier with a read due (see
  [below](#every-conversation-is-read-from-its-first-message)), from a `coverage_stage` row
  per stage in `ops.slack_sync_state`, written when a run that holds the lock starts on it:
  written only on success, a stage whose runs kept raising was picked every time. A clock rotation **silently forfeits a stage's
  turn whenever that run loses the shared Slack lock**, and a lock-starved stage still
  returns `MaterializeResult` with `skipped_due_to_lock: true` and a green run. Measured:
  six of every eight metadata runs did nothing (mpim metadata went 11.5 hours between
  refreshes), and **38 of 54 coverage runs over six hours — 70% — were no-ops**, which is
  why the 1,929 newly discovered public channels attempted exactly one backfill in their
  first fifty minutes. Reverting either rotation to the clock reintroduces this. The tell
  in Dagster is a materialization whose metadata carries no work counters at all
  (`conversations_seen` absent rather than zero).
- **`marts_ops.slack_conversation_health` judges the SHARE re-listed, per type.** This is
  the detector that was missing. `marts_ops.pipeline_health` aggregates Slack as a single
  pipeline and ~19k public-channel messages a day kept it `ok` with `state_error_rows = 0`
  through a total group-DM outage.

```sql
SELECT conversation_type, live_count, refreshed_count, refreshed_fraction, status,
       discovery_status, oldest_conversation_synced_at
FROM marts_ops.slack_conversation_health ORDER BY status, conversation_type;
```

**`refreshed_fraction` is the number that means something — not `max(synced_at)`, and not
the single oldest row either.** A page-1-only walk re-stamps the first 200 rows every hour,
so `max()` looks perfect while the tail is months old; that is exactly how this hid for
three months. But `min()` over-fires in the other direction: a conversation archived
*upstream* after we last listed it keeps `is_archived = 0` forever, because the only path
that would correct the flag is the same walk that excludes archived rows — so roughly 1% of
rows can never be re-stamped and the oldest-row rule is permanently red. Measured after the
repair: im 100%, mpim 100%, private_channel 99.1%, public_channel 99.2%, against 200 of
2,597 (**7.7%**) during the outage. Thresholds are `ok` >= 95%, `late` >= 75%, `stale`
below.

The status is also deliberately about the **sync attempt**, not about messages: mpim had
eleven legitimate zero-message days between 2026-07-11 and 2026-08-18, so alerting on "no
group DM messages" is a guaranteed false positive. It would also have been wrong here —
group DMs really were silent from 2026-08-20T18:57 onward, which is exactly what Slack
itself reports.

### The workspace users walk resumes from a cursor (2026-11-23)

`slack_workspace_user_sync_job` (daily 08:11 UTC) walks `users.list` for the whole
workspace into `base_slack.users`. The same page-1 trap hit it: from 2026-11-10 every run
restarted at page 1, reached about user 200,000 of 253,607 (~200 users per 14 s page) and
was killed at the 4 h run cap or cancelled, so 3,806 users went more than 14 days stale
while the `slack` pipeline read `ok` on the strength of message writes. Now each page
commits its cursor to `ops.slack_sync_state` (`object_type = 'user_list'`, status `ok`
mid-walk, `complete` at the end); a run walks for `SLACK_USER_SYNC_BUDGET_SECONDS` (3 h)
and stops there, and the next run continues from the cursor, so a full pass takes about
two runs. An expired cursor restarts the walk. Since 2026-12-11 the walk spaces its pages
at least `SLACK_USER_SYNC_PAGE_INTERVAL_SECONDS` (3 s, `users.list` is Tier 2) apart and
may sleep `SLACK_USER_SYNC_RATE_LIMIT_BUDGET_SECONDS` (600 s) on 429s: it had shared the
five-minute runs' 120 s budget, which aborted it after about four retries on 2026-12-09.
When that budget runs out the walk stops at its committed cursor and the run succeeds;
the next run resumes. The job's `dagster/max_runtime` is 13,500 s (the walk budget, the
rate-limit sleep budget and the 30-minute lock wait). A walk that reaches the end stamps
`object_type = 'user_list_pass'`, which is the run heartbeat of the `slack_users`
pipeline on `/pipelines`: it reads `late` after four days without a finished pass.

## Threads stored in part

**Holding some of a thread's replies proves nothing about the rest.**
`conversations.history` returns a reply that was also sent to the channel (subtype
`thread_broadcast`), and it is stored as the reply it is, so a thread whose replies were
never fetched can hold exactly its broadcasts. Until 2026-12 the backfill took only threads
with *no* reply stored, so one broadcast hid a thread from it for good. A thread read once
that then grew past the 30-day audit was hidden the same way.

`slack_workspace_thread_backfill_sync` now counts: a thread is short when it holds fewer
live replies than its parent's `reply_count` (`load_slack_short_threads`). Each run:

1. takes every short thread of the last 30 days in live conversations, so a new gap closes
   within a run or two even while an old backlog drains;
2. gives the rest of its allowance to a walk of all history, one lane at a time: live
   conversations Zach is in, then his archived ones (`conversations.replies` still answers
   for them), then public channels he is not in. Archived channels he is not in are left out.
   Each lane keeps its keyset in `ops.slack_sync_state` (`thread_backfill_walk/<lane>`) and
   rests six hours after reaching the oldest parent.

What keeps it from asking forever:

- **A full read settles the counts it was made for.** Deleted replies and a stale
  `reply_count` leave a thread short however often it is read. The thread's state row keeps
  the parent's counts as of that read (`settled_reply_count`, `settled_latest_reply_ts`),
  and the thread is offered again only when either one changes, even if its `latest_reply` is
  later than anything Slack returned (the newest reply was deleted). `status = 'ok'` with a
  cursor at the latest reply is *not* proof of completeness; `_thread_is_complete` is.
- **A read starts after what is known to be stored**, by passing the cursor as `oldest`: a
  read the budget cut short (`running`), and a thread longer than one page, read in full
  before, that has grown (`ok`, `settled_reply_count >= SLACK_PAGE_SIZE`), so growth costs
  its new pages and not the whole thread. An `ok` row without settled counts is read from
  page one. If the count rose by more than the new replies, one is missing below the cursor
  and the thread is read in full once.
- **A thread that fitted one page is read whole when it grows**: the same call also brings
  edits and reactions on its earlier replies. **Limit:** growth on a longer thread does not
  fetch again any reply up to the cursor, so an edit or a reaction made there after the
  freshness pass stopped polling the thread is not picked up.
- **A dead conversation costs one call**: the refusal is recorded on the conversation, and
  holds for as long as it is archived. A deleted parent is `gone`. A transient error
  holds the walk at that thread for one retry on the next run; if it fails again it is left
  for the next walk, so it cannot hold up older threads.

**The rate budget.** A run makes at most `SLACK_ASSET_THREAD_BACKFILL_LIMIT` (100)
`conversations.replies` calls, whatever the length of the threads (retries of a transient
failure are not counted), and stops at the first 429 rather than sleeping: the freshness
pass uses the same method for new threads.

**The walk stores no file rows.** A row in `base_slack.files` makes the image fingerprint job
fetch that file, and old Slack files need no copy. The metadata stays in the message's
`raw_json`. The recent check and the audit store file rows as every other stage does.

**The query is bounded by parents read, not by matches** (`THREAD_BACKFILL_SCAN_ROWS`), and
both sides are index-only: `slack_messages_thread_parent_walk_idx` for the parents,
`slack_messages_thread_replies_live_idx` for the counts.

**A thread older than the polled window grows unseen, except through a broadcast.** History
returns a parent only while the parent itself is in the window, so a late reply never
updates the stored `reply_count` and the thread still looks complete. A broadcast reply
carries its parent (`root`) with current counts, and `advance_slack_thread_parents` raises
the stored ones from it, which makes the thread short and so repaired. A late reply that was
not sent to the channel leaves no trace in history; nothing here finds it.

## Slack channels Zach is not in: discovery is not coverage

**Being listed is not being read, and for four months those were the same word
here.** Discovery walks `conversations.list` and stamps every public channel;
`marts_ops.slack_conversation_health` reported 99.2% of them re-listed and `ok`.
But nothing then *asked* most of them for messages. Freshness asks the change
feed, which only knows the ~690 conversations Zach participates in; coverage
only offers a channel whose history is not yet complete, so a channel drops out
of it for good the moment its backfill finishes. A public channel he can read
but has not joined was therefore fetched exactly once and then frozen.

Measured 2026-08-27 against Slack's own admin analytics (`slack.public_channel_analytics`
in the Hack Club warehouse, which is per-channel-per-day ground truth):

| | Slack | PDW |
| --- | --- | --- |
| public channels posting on 2026-08-21 | 718 | 205 |
| public-channel messages that day | 71,636 | 24,116 |
| public-channel messages in August | 1,662,044 | 662,927 (40%) |
| non-member public channels untouched for 14 days | — | 10,711 of 11,488 |

`#arvutitrack` posted 17,646 messages that day and PDW held none of them.
The monthly capture ratio ran 64-80% from December to June and fell to 51% in
July and 40% in August as more channels finished their backfill and froze.

**The fix is a sweep, and the thing that makes a sweep work is stamping a poll
that found nothing.** `slack_workspace_public_sweep_sync` (`4-59/5 * * * *`, on
its own advisory lock — it has ~13k conversations to walk and on the shared lock
it would get whatever six stages with hundreds of candidates left over, the same
reason freshness has its own) polls live public channels regardless of membership, in
two buckets: `hot` (a message within `SLACK_ASSET_SWEEP_HOT_DAYS`, default 7) and
`cold` (everything else), each ordered by *when we last polled it*
(`ops.slack_sync_state.updated_at`, NULLS FIRST so a never-synced channel goes
first). A channel with a cursor is resumed at it, so a quiet channel costs one
`conversations.history` call; a channel PDW holds no message of is read from the
top, ten pages at most, and coverage reads the rest, which is how the 601 channels
created in July 2026 and never fetched get their history.

Thread replies are deliberately **not** fetched inline: a page of 200 parents can
carry dozens of threads, and one busy channel would eat the whole run. They are
drained by `slack_workspace_thread_backfill_sync`; see
[Threads stored in part](#threads-stored-in-part).

`SLACK_ASSET_SWEEP_HOT_LIMIT` (10) and `SLACK_ASSET_SWEEP_COLD_LIMIT` (20) are a
**rate budget, not a preference**: they are the sustained call rate this stage
adds (~6/min) against the `conversations.history` ceiling it shares with
freshness and coverage. They were 20 and 40 while the hot bucket was ~1.5k
channels; on 2026-11-11 it was 9,395 (active within the week) to 5,549 cold,
so they became 30 and 10, giving twenty calls a run back to the freshness
pass, which was stopping at the rate limit on every run (see
[Polling](#polling-how-the-sync-finds-new-messages)). On 2026-12-02 the hot
bucket was 1,341 and the cold one 14,235, so 30/10 walked the cold bucket in
~5.5 days, past the four-day SLA the health view judges; 15/25 put the
rotations at ~7.5 and ~48 hours for forty calls, and 10/20 gives ten more
calls a run back to freshness while keeping at least 1.5× headroom on the
four-day cold cycle. Re-measure the two
buckets before moving the split. Raise them for a catch-up and put them back;
every stage aborts gracefully on the shared rate-limit budget, so over-asking
does not fail runs, it starves the freshness pass, where a DM is waiting.

**A failed poll is retried within the hour, and a poll that answers clears
it.** A failure stamps the same `updated_at` the rotation orders by, so a
channel that hit a transient error went to the back of the cold rotation; and
a later quiet poll only stamped the clock, keeping `status = 'error'`. After
the 2026-11-23 `token_revoked` outage that left 19 public channels unasked for
nine days and the `slack` row at `attention` (`state_error_rows = 19`). Now an
`error` row older than `SLACK_SWEEP_ERROR_RETRY_AFTER_SECONDS` (an hour) leads
its sweep bucket, and `touch_slack_conversation_sync_state` turns `error` back
into `ok` the way it already did `gone`.

- **Membership is deliberately not a filter, and `is_member` is not trustworthy
  anyway.** `base_slack.conversations.is_member` said 202 while Slack's own client
  reported 316 member channels (2026-08); it is refreshed only by whatever last wrote the
  conversation row.
- **A poll that returns nothing must still be recorded**
  (`touch_slack_conversation_sync_state`, which advances `updated_at` and
  preserves the cursor, sync type and status). The candidate order is by last
  poll, so an unstamped poll re-picks the same channels forever and the tail is
  never reached. This is the one invariant that makes the rotation a rotation.
- **A `gone` verdict holds only while the conversation is archived.** A gone-code
  failure (`channel_not_found`, `not_in_channel`, …) records `status = 'gone'` and
  marks the row archived; only `conversations.list` naming it live can unarchive it.
  So a live row with a `gone` verdict is one Slack listed again, and every loader
  retries it; a poll that answers clears the verdict back to `ok`. Until 2026-11-11
  the verdict was permanent while discovery kept re-listing the channel: eleven
  public channels sat unpolled, the oldest since 2026-05-28, as the whole
  `public_channel` shortfall of `history_polled_fraction`, and ten of them answered
  `conversations.history` normally that day. The eleventh really was gone; its
  retry marks it archived, which takes it out of `live_count`. A channel Slack lists
  but never serves costs one call per discovery cycle.
- **`marts_ops.slack_conversation_health` now judges both halves.**
  `history_polled_fraction` is the share of live conversations asked for new
  messages within a cycle, judged for every type since 2026-10-01 (polling is the
  only way a message is found). `status` is the worst of the halves; all are on
  `/pipelines`.
- **Ground truth for this lives outside PDW.** The Hack Club warehouse's
  `slack.public_channel_analytics` is Slack's own admin analytics, one row per
  channel per day with `messages_posted_count`. Compare against it rather than
  against a feeling that search results look thin.

### Every conversation is read from its first message

**"Read this one from its start" is a stored fact, never something one pass remembers.**
Until 2026-12 only the pass that first listed a conversation read it in full; every later
one read a recent window. A group DM listed seconds after it was made, and still empty,
was read once, waited hours for the empty-chat backstop (Slack had left `updated` at the
creation time), and was then read through a four-hour window. Coverage should have read
below the oldest message, but it ordered its candidates by the last *poll*: an active
conversation is polled every ten minutes, so it stood at or near the end of the line, and each
poll also erased the `full` mark that said which histories were complete. Now:

- **A conversation holding no message is read from the top on every poll**, whichever path
  stored it. It costs the same one call as a window.
- **`ops.slack_sync_state.history_start_confirmed_at`** is set only when Slack returned the
  last page of a read below everything held, and only if messages are held: an empty chat
  has a first message still to come. No later poll clears it, so a chat whose start really
  is late is asked once. It speaks of the start only: a hole in the middle (a long catch-up
  the rate limit cut after its newest page) is not something it can see.
- **Coverage takes the unconfirmed ones, ordered by `history_start_attempted_at`** (the last
  read that *tried for the start*), members and latest activity first. It reads below the
  oldest top-level message in `base_slack.messages`
  (`load_slack_conversation_message_low_water`), so a history cut short resumes there. It
  writes neither the cursor nor the poll time, so it never makes a poll look done. It does
  share the rate limit, so in a backlog a conversation that is due but not hot can wait longer.
- **DMs and group DMs first, then private channels, then public ones** (`tier` in
  `COVERAGE_STAGES`): a tier runs only when nothing before it is due. A read that failed, for
  any reason, is asked again after `SLACK_HISTORY_START_RETRY_INTERVAL` (6 h) from
  `history_start_failed_at`, which is stamped before the read so a killed run counts, and which
  a poll for new messages does not clear; the run still fails with the read's own error.
  A long history read a slice at a time is due again after the same 6 h. So neither holds up
  the tiers behind it, and a stage with a backlog runs at least every `COVERAGE_STARVATION_LIMIT` (48 h). New
  conversations do not wait for this: the freshness pass and the sweep read them.
- **What bounds it:** `SLACK_HISTORY_START_PAGES_PER_READ` (10) pages per conversation and
  `SLACK_ASSET_COVERAGE_PAGE_LIMIT` (60) per run, inside the shared rate-limit budget.
  `SLACK_FORCE_FULL_SYNC` lifts both: it starts at the top every time and reads to the end.
- **Files: a row for a message of the last 30 days, none for an older one**
  (`SLACK_RECENT_HISTORY_WINDOW`, the line [the thread walk](#threads-stored-in-part) draws),
  whichever job reads it first. A row makes the image fingerprint job fetch the picture's
  thumbnail; an old message keeps its file's metadata in `raw_json`.
- **An empty chat made in the last day is polled every ten minutes**
  (`SLACK_FRESHNESS_YOUNG_EMPTY_INTERVAL`) instead of every twenty hours.

**Health.** `marts_ops.slack_conversation_health.history_start_status`, folded into `status`,
counts conversations that HOLD messages and are unconfirmed, from the day PDW noticed
(`history_start_pending_at`). Creation time is not used (the one Slack reports can be wrong), and
empty chats never count. `catching_up` is a backlog inside its time; `late` is three days
for DMs, group DMs and private channels and three weeks for public ones; `stale` is seven
days (never public). `history_start_confirmed_24h` tells a moving backlog from a stuck one.
Archived conversations Slack refuses are `history_start_unreadable_count`. The Slack row of
`marts_ops.screen_self_audit` reads `attention` while any is overdue. Tests:
`tests/test_slack_history_start.py`.

```sql
SELECT conversation_type, history_start_status, history_start_confirmed_count,
       history_start_pending_count, history_start_overdue_count, history_start_confirmed_24h
FROM marts_ops.slack_conversation_health ORDER BY conversation_type;
```

**Landing latency is now a column, judged for DMs.** `marts_ops.slack_conversation_health`
carries `landing_p50_seconds` / `landing_p95_seconds` (over messages written in the last
24 hours, `timeline.events.first_seen_at - occurred_at`) and `landing_status`, folded into
`status` as the worst-of — but only for `im` and `mpim`, against
`SLACK_DM_LANDING_P95_SECONDS` (15 min ok, 60 min late, else stale). Measured 2026-08-28
while every other Slack health number read `ok`: 1:1 DMs p50 3.5 min / p95 62 min, group
DMs p50 46 min, and one DM's 18:13–18:30 messages arrived together at 19:15:16 — a single
`synced_at` stamp, twelve green five-minute freshness runs in between, and the timeline
sync landing 80k public-channel rows the whole hour. So the stage ran and the feed did
not name that conversation for an hour; not lock loss (freshness has its own lock), not
the rate budget (DMs are fetched first). **`base_slack.messages.synced_at` is not a
landing stamp**: that same 18:13 message read `synced_at = 19:15:16`, the re-fetch, which
is why the view reads the timeline's `first_seen_at` instead (95ms warm, ~39k buffers,
bounded by `timeline_events_source_time_idx`).

**The freshness stage is ONE runner over all four conversation types, and that is a
latency decision.** Until 2026-09-16 it built four `SlackSyncRunner`s, one per type, so
each type could carry its own history window and candidate cap — and each runner paid the
same fixed preamble (`ensure_slack_tables`, the full `ops.slack_sync_state` read,
`auth.test`) plus a `derived_slack.inbox_items` refresh on the way out. Measured that day
the preamble was ~4 minutes per type (most of it queued behind the index-refresh lock
described under [Timeline search](search.md#timeline-search-and-hybrid-retrieval)), so a 5-minute
cron ran 8–23 minutes, skipped every other tick, and DM landing p95 read ~30 minutes
while every other Slack number was `ok`. The per-type windows and caps survive as
`freshness_window_by_type` / `freshness_limit_by_type`, applied per priority group inside
the one pass; `test_slack_freshness_sync_runs_priority_cycle` pins the single runner.
Since 2026-12-14 that preamble no longer reads the whole of `ops.slack_sync_state`
either: a run loads every row except threads (`load_slack_non_thread_sync_state`, on the
partial `slack_sync_state_non_thread_idx`), which is all conversation polling state, and the
thread stage fetches only its own batch's thread rows (`load_slack_thread_sync_state`);
`test_runner_loads_run_wide_state_without_threads_and_fetches_only_the_batch` pins both.

**The tail was a conversation we had never heard of, not a slow fetch.** The freshness
pass takes its candidates from the *cached* `base_slack.conversations` rows, and discovery
is a paged `conversations.list` walk that rotates conversation types, so a conversation
created since it last passed waits for it: measured 2026-08-28, a group DM created 16:02
first reached `timeline.events` at **05:36 the next day** (13.6h). The median DM was 3
minutes the whole time, which is why this reads as a p95 problem and not as an outage. The
freshness pass now lists DMs, group DMs and private channels itself every pass (see
[Polling](#polling-how-the-sync-finds-new-messages)), and **a conversation never read skips the
activity gate and is read from its start**
([above](#every-conversation-is-read-from-its-first-message)).

## Polling: how the sync finds new messages

**Slack's API cannot tell PDW which conversations have new messages, so the freshness pass
polls.** `conversations.list` returns no last-message marker — its `updated` tracks topic and
member edits (measured 2026-10-01, it matched the newest message for 16 of 116 recently
active DMs; the one exception, a DM's first message, is below) — so the only way to find
a message is `conversations.history` on the conversation. From 2026-08-24 the sync asked Slack's own `client.counts` instead, in one
request through Zach's pasted web session; on 2026-10-01 Slack answered
`team_is_restricted` to a fresh, valid session (`auth.test` accepted it) and the change feed
was removed. Polling is the design.

One freshness pass runs every five minutes on its own lock (`slack_workspace_sync`) and does
three things:

- **It lists DMs, group DMs and private channels** (`conversations.list`,
  `types=im,mpim,private_channel`, 1,000 a page: ~8 calls for ~6,700 conversations), writes
  only the ids never cached, and reads those from their start. Before this a new
  conversation waited for the rotating discovery walk: group DMs created on 2026-09-30 took
  ~8 hours to land.
- **It polls each conversation when it is due.** DMs and group DMs
  (`SLACK_FRESHNESS_DUE_INTERVALS`): active inside the freshness window (four hours)
  every pass, within 30 days every ten minutes, within a year every four hours, older every
  twenty hours (`SLACK_ASSET_FRESHNESS_DUE_MINUTES=warm,cool,cold` overrides these; the
  session allowed `15,60,360`). Never-written ones are polled on first contact and every
  twenty hours otherwise, or every ten minutes in their first day. Channels Zach is in follow `SLACK_FRESHNESS_CHANNEL_DUE_INTERVALS`
  (ten minutes, four hours, twenty hours) for warm private channels and active member
  public channels (inside their freshness window), with quieter warm member public channels
  on `SLACK_FRESHNESS_PUBLIC_MEMBER_WARM_INTERVAL` (30 minutes), plus every pass for a
  private channel active in the last three hours. The order is four lanes, each most overdue first: hot DMs, group DMs
  and private channels, and first contacts; then due DMs and group DMs; then due channels
  Zach is in; then public channels he is not in. One not yet due (allowing half a tick)
  is skipped. Before this the pass polled every candidate in tier order,
  spent its budget on the ~250 conversations active in the last fortnight, and never reached
  the rest: in the 24 hours to 2026-10-01 only 108 of 3,717 DMs and 114 of 2,889 group DMs
  were polled at all, and a group DM quiet since 09-10 took 28 hours to land.
- **It stamps every poll** (`touch_slack_conversation_sync_state`), including one that found
  nothing, because the schedule reads the last poll.

**It can poll with Zach's pasted session instead of the workspace OAuth token** — his
decision on 2026-10-01, because the session is rate-limited far less, and switched off
again on 2026-10-03 when Slack flagged it (see
[Publishing the Slack session](#publishing-the-slack-session-a-paste-never-a-capture)). With the OAuth token a pass made
~210 `conversations.history` calls before its 120-second sleep budget ran out, and the due
backlog stopped shrinking at ~5,600 of ~6,700 conversations: the schedule asked for more than
the token's ~39 calls a minute could give. `SlackSessionApiClient` sends the session's token,
`d` cookie and the browser's own User-Agent; if Slack refuses the session itself
(`invalid_auth`, `team_is_restricted`, …) `SlackSessionFallbackClient` polls with the OAuth
token for the rest of the pass and logs it. A pass stops after
`SLACK_ASSET_FRESHNESS_PASS_SECONDS` (180) of polling, so the job fits its five-minute
schedule and hot DMs are polled every tick while a backlog drains across passes. It was
240 while the rate-limit sleep budget cut every pass at ~180s anyway; once the public
sweep gave calls back (2026-11-11) passes polled the full 240s, runs took 4m53s-5m32s
with the read-state pass and the timeline fast lane, and each overrun skipped the next
tick. A run longer than five minutes is the thing to watch after any budget change.
`SLACK_ASSET_FRESHNESS_USE_SESSION=0` polls with the OAuth token only. `marts_ops.slack_conversation_health` judges every type on
`history_polled_fraction` within its cycle (24 hours for DMs, group DMs and private
channels) beside DM landing latency.

**On the OAuth token alone the schedule has to fit ~240 polls a pass (2026-10-03).** The
first three passes after the session was switched off each stopped at the rate limit after
211-417 of 1,327-1,440 due conversations, and ~95 polls a pass went to public channels
active in the last two hours, ahead of due DMs. So public channels now go last, and the
cool and cold intervals doubled (1h to 2h, 6h to 12h): ~150 polls a pass for the quiet
DMs, group DMs and private channels, the rest for whatever is active. The cost is a DM
that wakes after more than a year of quiet: it can take up to a whole cold interval to land
(twelve hours then, twenty now). Only an event feed fixes that: an Events API subscription
on the workspace app, which is Zach's to set up.

**DM landing latency judges only what the schedule promises (2026-10-25/26).** A DM active
inside the four-hour hot window (`SLACK_IM_FRESHNESS_WINDOW`) is polled every pass, so its
messages are held to the 15-minute p95. A message that wakes a quieter DM -- and any written
before that wake lands -- is a scheduled wake-up when it lands inside its tier's interval
plus `SLACK_DM_WAKEUP_MARGIN_SECONDS`: 10m + 15m when warm (4h-30d), 4h + 15m when cool
(30d-365d), 20h + 15m when cold (>365d). Those leave `landing_p95_seconds` and are counted in
`landing_wakeups_excluded_24h` / `landing_wakeup_max_seconds`; one later than its tier
allows is still judged. Without the warm tier, three DMs quiet 7-39 hours read the im row
`late` at p95 1,669s on 2026-10-26.

**Due DMs go before every channel, because every pass ends at the rate limit
(2026-11-11).** Every five-minute pass for the 24 hours to 2026-11-11 19:00Z stopped at the
120-second rate-limit sleep budget after 209-249 `conversations.history` calls, with 789-1,214
conversations due: the schedule asked for ~240 polls a pass and the token gives ~230, so it
was a permanent backlog ordered only by how overdue each conversation was. Warm DMs, due
every 15 minutes, waited behind channels as overdue as themselves and were polled p50 24 /
p95 39 minutes apart, so a DM quiet for a few hours landed 20-40 minutes late -- past the
wake-up allowance below -- and the im row read `late` at p95 2,626s with every other
number green. The run was not queued (p50 7s) or slow (p50 199s); the budget went to the
wrong conversations. So due DMs and group DMs now have their own lane ahead of every
channel, and the warm interval is ten minutes, so a warm wake-up lands inside fifteen
(one interval plus the ~3.5 minutes from pass start to the timeline fast lane). Their
demand is ~180 polls a pass (~20 hot, ~80 warm, ~40 cool, ~40 cold), and the channels Zach
is in share the rest by how overdue they are -- including a member public channel active
in the last two hours, which used to be polled every pass ahead of DMs (33 of them, a
seventh of every pass). The public sweep gave twenty calls a run back to make room.
Nothing cheaper can tell PDW which DMs moved: on 2026-11-11 the workspace token got
`not_allowed_token_type` from both `client.counts` and `users.counts`, and the session is
off polling (below).

**Never-written DMs, due times between passes, and channel intervals (2026-11-11, an
hour after deploy).** Warm DMs were still polled about every fifteen minutes, not ten.

- **A DM that never held a message was dated by Slack's `updated`.** 2,198 of ~6,800 DMs
  and group DMs had never held a message, so they had no cursor, and the scheduler fell back
  to `conversations.list`'s `updated` (profile and membership edits, not messages). That put
  ~2,140 of them inside the year: polled every two hours, ~90 of each pass's ~250 polls.
- **First contact is the case that matters.** Someone DMing Zach for the first time, in a DM
  Slack opened long ago, is where landing speed counts. Over 30 days, 14 first messages
  arrived in DMs opened 39-338 days earlier, 8 of them from other people. At the two-hour
  cadence they landed p50 47 / p95 124 minutes.
- **Slack moves `updated` to the first message.** Listed live that day, `updated` equalled
  the first message's time in 10 of the 14 and was at or after it in 12 (7 of the 8 from
  other people). It matched the stored value for every one of the 2,198 untouched DMs. The
  pass already lists every DM and group DM each run, so a never-written conversation listed
  with `updated` at or after its last poll is polled that pass, in the first lane. The rest
  rotate on `SLACK_FRESHNESS_NEVER_WRITTEN_INTERVAL` (currently 20 hours, originally 6h), a
  backstop for a first message Slack does not mark. A conversation made in the last day is
  polled every ten minutes instead (`SLACK_FRESHNESS_YOUNG_EMPTY_INTERVAL`).
- **First messages are judged.** In `marts_ops.slack_conversation_health` a first message
  has no anchor and always counts in `landing_p95_seconds`, never as a wake-up. Expected:
  a marked first contact lands within one pass plus the timeline fast lane, under ~9
  minutes. An unmarked one waits up to `SLACK_FRESHNESS_NEVER_WRITTEN_INTERVAL` (20 hours).
- **A due time between two passes was met by the later one.** Passes start every five
  minutes give or take half a minute, so a DM due ten minutes after its poll was often
  checked a few seconds early by the pass two ticks on, and polled a third tick later. A
  conversation due within `SLACK_FRESHNESS_DUE_TOLERANCE` (150s, half a tick) of a pass's
  start is now polled by that pass.
- **Channels have their own intervals** (`SLACK_FRESHNESS_CHANNEL_DUE_INTERVALS` and
  `SLACK_FRESHNESS_PUBLIC_MEMBER_WARM_INTERVAL`). Warm private channels (within 30 days)
  and active member public channels (inside their freshness window) are polled every 10
  minutes; quieter warm member public channels stay on 30 minutes; cool channels (30d-365d)
  poll every 4 hours and older ones every 20 hours. A member public channel is never polled
  every pass; a private channel active in the last three hours still is.

Rebalanced steady-state schedule per five-minute pass (sized for the ~250-poll OAuth
token pass budget, with 10/20 public sweep freeing ten more calls a pass):

| what | cadence |
| --- | --- |
| DMs and group DMs | hot (<4h) every pass; 4h-30d every 10m; 30d-365d every 4h; >365d & never-written every 20h (never-written in its first day: every 10m) |
| private channels | hot (<3h) every pass; 3h-30d every 10m; 30d-365d every 4h; >365d every 20h |
| member public channels | active (<4h) every 10m; 4h-30d every 30m; 30d-365d every 4h; >365d every 20h |

Because cool (30d-365d), cold (>365d) and unmarked never-written intervals are longer
(4h / 20h / 20h instead of 2h / 12h / 6h), a conversation waking after more than 30 days
of quiet waits longer than before so that 14-30d DMs, warm private channels and active
member public channels fit inside the 15-minute target without starving Lane 2.

**"Public channels go last" means public channels Zach is not in (2026-10-17).** The pass
caps public candidates at the 100 most recently active (`SLACK_ASSET_PUBLIC_FRESHNESS_LIMIT`)
out of ~14,500, and Zach's own channel ranked 223rd that day, so no pass ever polled it: the
sweep reached it nine hours after its previous poll, and a 168-reply thread he posted in was
not in PDW. The median member public channel active in the last fortnight was 10.5 hours past
its last poll. Public channels with `is_member` set (218 that day, ~58 polls a pass) are now
never capped and are scheduled with the private channels by how overdue they are, after
due DMs and group DMs. Only non-member public channels go last.

**Read state rotates; it is not refreshed by activity.** `last_read` (what the inbox's
unread state is computed from) arrives only through `conversations.info`, which the
read-state pass calls for 25 conversations a run, both on its own five-minute schedule and
at the end of every freshness pass. Until 2026-10-03 it took the 25 most recently active
conversations every run, so the same busiest ones were refreshed every five minutes and the
rest froze at whatever `last_read` they had when they last ranked: six of eight sampled
conversations were behind Slack, one public channel by 105 days, `inbox_items` showed 313 of
412 recent conversations unread, and 110 approved `slack.mark_conversation_read` mutations
could never reach `observed`. Each refresh now writes a `read_state` row in
`ops.slack_sync_state` (`touch_slack_read_state_sync_state`, refused calls included), and
`load_slack_read_state_candidate_payloads` takes never-refreshed conversations first, then
the ones the warehouse thinks are unread, oldest refresh first. One already read past its
newest message waits, because only a new message can make it unread. A full rotation of the
apparently unread ones takes about half an hour.

**`derived_slack.inbox_items` is refreshed incrementally, and the watermark is the reason.**
Every Slack stage ends by refreshing that snapshot (`refresh_slack_account_state_items`).
Until 2026-08-27 each call rebuilt it from scratch — thirty days of every member
conversation's messages, read from the heap once per UNION branch, then every previous
row re-inserted as a tombstone — at 44s mean, ~40 calls an hour, 22.6 CPU-hours in 46h:
the single largest statement on the host while **eleven** conversations changed per five
minutes. It now records a watermark in `ops.slack_sync_state`
(`object_type = 'account_state_refresh'`, object_id `<team>`; `<team>:full` for the last
full rebuild) and recomputes only conversations whose row or messages were stamped after
it, minus a one-hour overlap, because a stage stamps rows with the `synced_at` it computed
at *start* and may commit minutes later. Items of a changed conversation that are not
re-emitted are tombstoned by `container_id`; items past the 30-day window are tombstoned
without touching their conversation; a full rebuild still runs once a day, so anything the
overlap misses is wrong for at most a day. Concurrent refreshes take
`pg_try_advisory_xact_lock` and **skip** rather than queue — four of them used to wait up
to eleven minutes on each other for an identical result. Delete the two state rows to
force a full rebuild.

### Publishing the Slack session: a paste, never a capture

**Nothing may capture or replay Zach's Slack login on a schedule; it signs him out of
everything.** Until 2026-09-29 an hourly LaunchAgent on crobat read the Slack DESKTOP app's
token and `d` cookie and called `auth.test` + `client.counts` with them, from Go, to pick the
right workspace. Slack's audit log (the Hack Club warehouse syncs it as `slack.audit_logs`)
recorded every successful run as an `anomaly`, reason `unexpected_scraping`,
`scraping_tool: "Go-based tool"` — a Slack desktop User-Agent over Go's TLS fingerprint, on
the desktop's own session, from the desktop's own IP — followed by
`user_sessions_reset_by_anomaly_event_response`: every device signed out. Four resets on
09-29 matched runs to the second. It had been quiet for weeks before (Slack's detector
changed around 09-20, the first reset), and it was quiet 09-20..09-28 only because the
capture was broken and never reached Slack. A manual Go test on 09-28 with a
`Go-http-client` User-Agent drew `unexpected_user_agent` as well.

So the session comes from a browser, once, by hand, and `pdw slack publish-session` talks to
nothing but the warehouse:

```bash
pdw slack publish-session            # prints the steps when run from a terminal
```

It asks for two pastes: the line a DevTools console snippet copies on app.slack.com
(`ConsoleSnippet`: every signed-in team's token, `id`, `user_id`, `enterprise_id` and `url`
from `localStorage.localConfig_v2`, plus `navigator.userAgent`), then the `d` cookie
(`xoxd-…`, DevTools → Application → Cookies). Identity comes from the same localStorage the
token does, so no call to Slack is needed to know whose session it is; the workspace guard
(the warehouse must already sync it, unless `--team-id` names it) runs against the
warehouse through the SQL tool. The browser's User-Agent is stored in
`private.slack_sessions.user_agent` and every server-side request spends the session with
it (`slack_session._slack_post`), rather than the Slack desktop User-Agent the helper used to
hard-code, which a browser-minted session has never presented.

**The server spends the session every five minutes, by Zach's choice, and that is a known
risk.** The freshness pass polls with it (hundreds of `conversations.history` calls a pass)
and sends and mark-reads use it, all from Python on mew-coolify with Python's TLS fingerprint
and the browser's User-Agent. Python spending a session was never flagged in months of
`client.counts`; this volume is new. Watch `slack.audit_logs` (Hack Club warehouse) for an
`anomaly` on Zach's user from mew's address: if Slack flags it, set
`SLACK_ASSET_FRESHNESS_USE_SESSION=0` on the Dagster deployment and tell him, rather than
disguising the requests better.

**It was flagged, and polling is back on the OAuth token (2026-10-03).** From 2026-10-01
17:30Z, three hours after the session was published, `slack.audit_logs` recorded an
`anomaly` on Zach's user from mew's egress IP every hour: `unexpected_api_call_volume`
plus `spoofed_user_agent` and `unexpected_client`, 67 in 35 hours. Slack did not reset his
sessions (its auto-response fires on `unexpected_scraping`, which this never drew), but
those are the reasons a Grid admin reads. `SLACK_ASSET_FRESHNESS_USE_SESSION=0` was set
on the Dagster deployment on 2026-10-03 at about 19:50Z. Sends and mark-reads still spend the
session, one approved request at a time. Those are the only session calls left, so an
`anomaly` from mew after 10-03 means one of them, or the env var was lost in a redeploy.
The `excessive_downloads` anomalies from AWS addresses with a `Go-http-client` User-Agent
in the same log come from AWS addresses, not mew, so they are not PDW.

**Mint the session in a private window used for nothing else, then close it without
signing out.** All six `unexpected_scraping` anomalies from 2026-09-20 to 09-29 in
`slack.audit_logs` (the Hack Club warehouse) carry `scraping_tool: Go-based tool` and a
`previous_ua` of the Slack desktop app: a session Slack knew as the desktop client suddenly
used by another one. The Python server spent those same desktop sessions for months and was
never flagged. A session whose whole history is the warehouse's has no other client to
contradict. Signing out ends it.

**`client.counts` answered `team_is_restricted` to a fresh session** pasted this way on
2026-10-01, although `auth.test` accepted it as the right user and workspace, on every host
and `slack_route` variant. That is why the change feed was removed rather than repaired:
adding browser headers is the disguise this section rules out.

**Enterprise Grid is a live trap here.** Hack Club is an Enterprise Grid org, so a client
session's `auth.test` returns the **org** id `E09V59WQY1E` where the app token returns the
**workspace** id `T0266FRGM` — and all ~45M warehouse rows are keyed by the workspace. Storing
one as the other would not error; it would write a second parallel copy of Slack. The web
client's `localConfig_v2` holds one entry per workspace (`T…`, with `enterprise_id`) and one
for the org itself (`E…`); the paste parser never puts an `E` id in `team_id`, the publish
endpoint rejects it, `publish-session` prefers the workspace entry, and an org-only paste is
resolved through `base_slack.teams.enterprise_id` rather than guessed (an org covering
several workspaces raises instead).

### History: the week the change feed went down (2026-09-21)

Seven days of "change feed unusable" read `ok` everywhere while group DMs stopped landing.
The desktop-app capture had published another workspace's session as production's (the
capture is gone; `publish-session` takes workspace-scoped `T…` entries first and only a
workspace the warehouse syncs), and the poll the sync fell back to walked `im`, then `mpim`,
each by recency, so it spent every pass on the same ~30 DMs: measured 2026-09-28 against
Slack's own history, **164 of 219 group-DM messages** in a week were missing. Both lessons
are now the design above: polling is judged, never a fallback, and it is scheduled by when
each conversation is due.

**To verify a Slack claim against Slack itself**, the user token (`SLACK_<ACCOUNT>_TOKEN`
in the gitignored `.env`) reads `conversations.history` for any DM or group DM; its
`search.messages` is `missing_scope`. It shares the production sync's rate budget, so keep a
sample to a few minutes of calls.

## Slack huddles: metadata yes, content no

**Huddle metadata is in the warehouse; huddle content never will be.** It is easy to
conclude huddles are missing entirely — Slack publishes no API that lists them, and none
that exposes huddle audio or Slack-AI huddle notes. But every huddle posts a message with
`subtype = 'huddle_thread'` whose payload carries a `room` object with `created_by`,
`date_start`, `date_end`, `has_ended` and the full `participant_history`. 5,942 of those
were already being ingested, unreachable only because they sat inside `raw_json`.

`marts_slack.huddles` is that, parsed: one row per huddle with `huddle_id`, `huddle_name`,
`created_by`, `started_at`, `ended_at`, `duration_seconds`, `participant_user_ids`,
`participant_count`, and the conversation it happened in.

```sql
SELECT started_at, conversation_name, huddle_name, duration_seconds, participant_count
FROM marts_slack.huddles
WHERE 'U09UE480JHH' = ANY(participant_user_ids)
ORDER BY started_at DESC LIMIT 20;
```

Two traps. `date_start`/`date_end` are epoch **integers** inside the JSON, not the
`timestamptz` the rest of the warehouse uses, and a huddle still running carries `0` — the
view converts both, reporting a live huddle as `ended_at IS NULL` rather than 1970 or a
negative duration. And a huddle's `participant_history` is everyone who ever joined, not
who was there at any one moment.

**What was said in a huddle is not in PDW and cannot be made to be.** Zach makes real
decisions in huddles, so absence of a decision in the warehouse is never evidence that the
decision was not made. Say so rather than reporting a confident negative.

## Sending Slack messages as Zach (`slack.send_message`)

The second reviewed Slack write beside `slack.mark_conversation_read`, and the first that
says something in his name — so every rule here is about the message going exactly where
the reviewer saw it going, once. Nothing is posted before a human approves the request.

- **The proposal names the recipient exactly.** `conversation_id` (`C…`/`D…`/`G…`) or
  `user_id` (`U…`/`W…`) for a DM, never both; `thread_ts` needs `conversation_id` (a
  thread lives in one conversation); `reply_broadcast` needs `thread_ts`; `text` is
  mrkdwn, at most 4,000 characters, because Slack truncates a longer message with a warning
  the executor could only see after approval. `app/internal/mutations/slack_send.go`
  refuses all of that at proposal time, and the same checks run again at storage.
- **The review resolves it against the warehouse and warns before approval.**
  `enrichSlackSendMessagePreviews` fills the `slack_message` preview at proposal time —
  the workspace, the recipient by name (and the DM the warehouse already holds with a
  person), the thread's parent and nearest replies or the conversation's newest six
  messages, and `warnings` for what the executor will refuse: not synced for this
  account, archived, not a member of the channel, a deactivated or bot user, a thread
  parent the warehouse does not hold. Faces and permalinks are hydrated on read, like
  mark-read. **Only the words are editable** in the web review
  (`POST …/mutations/<id>/edit`); the recipient and the thread were
  validated at proposal time and a wrong recipient is a deny, not a redirect. The phone
  renders the card read-only and says where to edit.
- **The executor re-checks everything live** (`slack_mutations.py`), through the client
  session `pdw slack publish-session` publishes — it posts as Zach, never as a bot: the
  session's identity (`auth.test`), the conversation in `base_slack.conversations` **for
  the session's team** (an Enterprise Grid session must not post into a sibling
  workspace), `conversations.info` (same id, not archived, and for a DM that
  `channel.user` is the proposed person), the thread parent in `base_slack.messages` (a
  reply's ts is re-pointed at its parent, recorded as `thread_ts_requested`), and for a
  `user_id` the person in `base_slack.users` (live, not a bot) then the synced DM or
  `conversations.open`, which is idempotent and posts nothing.
- **One approval sends one message.** Every attempt carries
  `client_msg_id = uuid5(fixed namespace, mutation id)` and, before posting, looks for it
  in `base_slack.messages` and then in `conversations.history` / `conversations.replies`
  from five minutes before the approval (falling back to a same-author, same-text match,
  because Slack rewrites entities and links in what it stores); a hit is `succeeded` with
  `already_sent: true` and `matched_by`. A pre-check that cannot run is
  `failed_retryable`, never a send. A `failed_retryable` send IS retried by the next
  worker run, which is safe only because of that check; a send is deliberately **not** in
  `RECLAIMABLE_IDEMPOTENT_OPERATIONS`, because a reclaim races a worker that may still be
  mid-post and the pre-check cannot see a message that has not landed. A stale
  `executing` send therefore waits for a human, exactly like `gmail.send_email`. The
  namespace constant must never change: a message sent under the old one would be
  invisible to the retry that follows.
- **Observation closes the loop** when the posted `message_ts` lands in
  `base_slack.messages` (`observe_succeeded_slack_send_message_mutations`), the same
  way a Gmail send is observed through its message id.
- Deployment needs nothing new: `SLACK_ACCOUNTS` already gates Slack proposals in the
  app, both cloud workers run `SlackMutationExecutor` with the published session, and both
  deploy from `main`. The first real send was a one-line DM to Zach himself on
  2026-10-03 (approved on the phone, posted 12 seconds later).
- **Both workers must hold every cloud executor.** The resident low-latency worker
  (`upstream_mutation_worker.py`, supervised inside the Dagster container) was built
  without the Slack executor, so it claimed each approved Slack mutation, deferred it as an
  unknown provider, was woken by its own status change and claimed it again. That
  happened 68 times in 12 seconds for that first send, and 709 times for one mark-read
  batch, until the Dagster fallback job won the lock. Both workers now take every executor
  from one `build_cloud_mutation_executors` (`CloudMutationExecutors`, one required field per
  provider), and a worker claims only the providers that dataclass names, so a provider it
  cannot execute is never claimed.
## Slack file bytes and "who sent this image?"

### Getting a Slack file's bytes: `get_object` already does this

`get_object` takes a `base_slack.files.file_id` (`F...`) directly and returns metadata plus a
signed `download_url` that needs no further auth. The app resolves the file live through
`files.info` across every configured workspace token and downloads `url_private`
(`app/internal/objectstore/slack.go`, wired in `server.go`); it already holds the tokens.

```bash
pdw call get_object --data '{"storage_file_id":"F0EXAMPLE123"}'
curl -L -o poster.png "<download_url from the response>"
```

**A 403 on a fresh `download_url` is the client, not the link.** The public hostname sits
behind Cloudflare, whose bot rule rejects Python urllib's default User-Agent
(`Python-urllib/3.x`) with `browser_signature_banned` before the request reaches the app,
so the app never sees it and its own logs stay silent. Measured 2026-09-09 on a link minted
seconds earlier for a manual-finance statement: urllib **403**, curl / wget / `requests` /
Go all **200**. A Codex session on porygon that day concluded the originals were unreachable
"through that route" while their extracted text was fine; the link had been valid the whole
time. `get_object` now carries a `hint` naming the client beside every `download_url`, and
its description says so before the link is minted. Fetch with `curl`, `requests`, or any
client that sends a descriptive User-Agent — a browser string is not needed, the rule
targets the known-bot signature. The same rule is why every server-side Python caller of
`PDW_API_URL` sets its own User-Agent (`agent_tool_proxy.py`, the benchmark runner, the
Slack fingerprinter).

**Do not build a second Slack fetch path.** A 2026-08-16 session concluded pdw could not fetch
Slack file bytes and guessed an answer; it had tried the *public* `slack-files.com` permalink,
which 404s unless the file was explicitly shared publicly. `url_private` needs the bearer token
and `get_object` supplies it. Sampled 2026-08-18 across recent, 2016-era and mid-era files,
images and non-images: 19/19 returned bytes, including a 20 MB PNG.

Slack's sharpest trap is already handled there: an unauthorized `files.slack.com` GET returns
**200 with an HTML login page**, not a 4xx, and the store rejects that rather than returning it
as content.

**Fail-closed token egress policy:** Both `app/internal/objectstore/slack.go` (`SlackFileStore`)
and `src/personal_data_warehouse/slack_file_fingerprints.py` (`SlackThumbnailFetcher` /
`SlackFileFingerprintRunner`) enforce the same fail-closed guard before attaching a Slack
bearer token to any download URL:

- Reject any external/remote file metadata (`is_external`, `mode` in `external`/`remote`,
  non-empty `external_type`/`external_url`, or malformed metadata), even if one URL looks
  trusted.
- Permit only parsed `https` URLs on the exact allowlisted hostname `files.slack.com` (no
  wildcards/suffixes, no userinfo, no IP literals, only default port 443 or omitted, no
  parser-ambiguous syntax such as backslashes, percent-encoded authority, trailing dots,
  multiple slashes, or whitespace/control chars).
- Disable automatic redirects on the authenticated download client (`allow_redirects=False`
  in Python, `CheckRedirect -> http.ErrUseLastResponse` in Go), so the login never goes
  anywhere but `files.slack.com`. The Python fetcher treats any 3xx as `blocked:redirect`.
- The Go app follows one redirect, without the login. Slack sends PDF, HTML, SVG and XML
  downloads from `files.slack.com` to `slack-files.com`. `SlackFileStore` makes a new request
  there with no `Authorization`, cookie or other login header, after the same address checks
  against a separate exact allowlist (`slackRedirectFileHosts`); a file that host will not
  serve without the login fails. Any other target (a sign-in page, `files.slack.com` again,
  `http`, an IP literal, userinfo, a relative address) is refused as `blocked:redirect_<why>`
  before a request is made, and a second redirect as `blocked:redirect_second`. Errors never
  carry the redirect address.
- Slack can answer a refused download with its login page and status 200. The Go app returns
  an HTML answer only when Slack lists the file as `text/html` and the body is exactly the
  listed size. An HTML answer for any other type, or an HTML file with no listed size or
  another size, is refused. The stored-file headers then make it a sandboxed download.
- Policy blocks in `derived_slack.file_fingerprints` are recorded as terminal `status = 'blocked'`
  with sanitized reason codes (`blocked:external`, `blocked:host`, etc.) and never retried.
- Kill switches: `SLACK_FILE_FINGERPRINTS_ENABLED=0` (Dagster fingerprinter) and
  `SLACK_FILE_FETCH_ENABLED=0` (Go app `SlackFileStore`).

### Identifying an image: fingerprints, then plain SQL

Slack image files are fingerprinted with the same 256-bit dhash the photos pipeline uses, into
the same `derived_enrichment.media_fingerprints` table. `derived_slack.file_fingerprints` links
a Slack file to the content sha its bytes hash to (PK `account, team_id, file_id` — one download
per file, not per share) and carries the status/attempts/backoff that make the backfill
resumable. **The bytes are never stored**: ~905k live Slack images total ~552 GB versus ~200
bytes per fingerprint, and a named file's bytes are one `get_object` call away.

There is **no new command**. Hash the picture, then run ordinary SQL:

```bash
uv run python -c "from personal_data_warehouse.slack_image_lookup import lookup_sql_for_image; \
  print(lookup_sql_for_image('/path/to/poster.png'))"     # prints ready-to-run SQL
```

Paste that into `pdw sql` (or the `query` tool). It ranks `marts_slack.image_fingerprints` by
`bit_count` XOR distance and **resolves the uploader** by joining `base_slack.users` — the join
the 2026-08-16 session never made. It reports **real_name, @handle and display_name separately**
because Slack keeps all three and they differ (a real row: `Real Name` / `@realname110` /
`realname`); that session was asked for the *handle* specifically.

The hash must come from that Pillow code path — a fingerprint computed by a different resampler
does not error, it silently stops matching.

Read distances as: **0–6 the same image**, 7–16 very likely, 17–28 possibly related, beyond that
check by eye. Verified on the real corpus: every re-encode/rescale of the motivating poster
hashes to distance **0**, while two *different* 11x17 posters sit at **124–125**. Byte size is
useless here — one re-encode was *larger* than the original, and the two copies in the incident
differed by 1.3 MB.

Backfill: the `slack_file_fingerprints` Dagster asset (hourly `:19`) takes a bounded
newest-first slice of every image in the workspace (`SLACK_FILE_FINGERPRINT_LIMIT`, default
600, one fetch a second via `..._SPACING_SECONDS`). Newest-first because recency is what
people ask about. A 429 ends the slice cleanly without burning the file's retry budget.
**The table is the cursor**, so it resumes by itself; there is no watermark to repair.

**It hashes Slack's thumbnail, never the full file, because Slack audits full downloads.**
Until 2026-10-05 it fetched each full file through the app's `get_object`: ~6,500
`file_downloaded` events a day on the `personal-dw` app, all between :19 and :25, and Slack
recorded an `excessive_downloads` anomaly on Zach's user every three hours, eight a day for
over a month. The anomaly rows carry AWS addresses, but the downloads themselves came from mew.
A `files-tmb` fetch with the same token leaves no audit row (probed 2026-10-05). The thumbnail's
dhash is within 0–7 of 256 bits of the full image's on 12 production files, well inside the
lookup's 40, so the 302k full-file fingerprints and the new ones are interchangeable. The
candidate row carries `thumbnail_url`, the largest of `thumb_1024` down to `thumb_160` from
`base_slack.files.raw_json`, and `SlackThumbnailFetcher` fetches it with the account's token.
About 0.07% of images have no thumbnail. Those are downloaded in full, at most
`..._MAX_FULL_DOWNLOADS` (3) a run, counted in the run's `full_downloads` metadata. Check
`slack.audit_logs` in the Hack Club warehouse for `excessive_downloads` before raising any of
these defaults.

Two gotchas worth knowing:

- **Print artwork breaks photo defaults.** The motivating poster is 420,750,000 pixels (11x17
  inches at 1500 DPI), far past Pillow's ~89 MP decompression-bomb guard. `compute_dhash` takes
  an opt-in `max_pixels` (Slack uses 512 MP) that is scoped and restored, so the photos pipeline
  keeps its own posture. Without it that exact file is `undecodable` forever.
- **A DM's `name` is the other user's id**, and a group DM's is `mpdm-a--b--c-1`. Render by
  `conversation_kind`, never by name, or a DM prints as a channel that does not exist.

Coverage is not proof of absence — only fingerprinted files are searchable:

```bash
pdw sql --output json -q "slack fingerprint coverage" \
  "SELECT status, count(*) FROM derived_slack.file_fingerprints GROUP BY 1 ORDER BY 2 DESC"
```

End-to-end check against real Slack bytes in a throwaway schema (writes nothing to prod):
`uv run python scripts/verify_slack_image_lookup.py --file-id <F...> [--probe copy.png]`.
