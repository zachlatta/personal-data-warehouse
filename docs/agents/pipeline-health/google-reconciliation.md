# Google counts against PDW

Part of [pipeline-health.md](../pipeline-health.md). Start at [AGENTS.md](../../../AGENTS.md).

## Google counts against PDW

`marts_ops.source_upstream_health` compares each source's *newest* item, so a hole behind an
item that landed is invisible to it. `google_reconciliation`
(`src/personal_data_warehouse/google_reconciliation.py`) lists everything Google holds once a
week and matches it with `base_*` by stable id. `ops.google_reconciliation` keeps one row per
run and mailbox, owned calendar or Drive account, with counts and dates only.

- **Same basis on both sides.** Mail: every live message, spam and trash included, dated by
  `internalDate`. Calendar: the sync's own unexpanded listing, so series and their exceptions,
  dated by start; cancelled events are counted apart, and so are the instances the sync
  expanded (`pdw_expanded_left_out`). An instance nobody edited has its series' `updated`, time
  slot and content; any other event of a series that only PDW holds is looked up at Google.
  When a series is cancelled, the sync marks its instances only inside its lookback window, so
  older ones stay live in PDW as history. They are `pdw_cancelled_series_copies`, not gaps, when
  Google does not have the instance or cancelled it with its series, both sides say the series
  is cancelled and when, the instance ended before the window at that time, and it is an unedited
  copy from before then (its series' slot, length and content, and the `updated` of another such
  instance). An occurrence cancelled by itself, edited or moved, one without such a twin and one
  with a missing date stay gaps. Drive: the sync's own file query, so files the account owns,
  without folders or trash, dated by `createdTime`.
- **A gap at Google says why, and only proof takes one out.** `gap_reasons` counts what Google
  answered for each item of `missing_at_google` (never `missing_in_pdw`) and what was not shown
  (`google_404:not_spam_or_trash`, `google_404:series_404`, `not_looked_up`). `explained` counts
  the differences proven harmless: `cancelled_series_copies` (above); `forgotten_series_copies`,
  the same when Google answers 404 or 410 for both series and instance, but the series event it
  sent before (`raw_json`) says cancelled and when, which a row the sync marked itself does not
  (a series restored and removed again looks the same if PDW missed both); and `purged_spam_trash`,
  mail Google answers 404 for that PDW last stored in spam or trash over 30 days ago. The 404 is
  the proof: Google may keep such mail longer. Those leave both totals and the status `ok`. No id
  and no allowed number is written down, and a lookup that fails leaves the listing incomplete.
- **A gap at Google is looked up, up to 1,000 a comparison.** One that Google listed as
  cancelled needs no look and takes no place. The rest still count in `missing_at_google`, and
  `missing_at_google_unchecked` says how many they are.
- **The oldest mail date costs a few calls.** `messages.list` returns ids without dates, so
  `before:<epoch seconds>` searches find the first second that holds a message, and the date is
  read from every message of that second.
- **In flight is not a gap.** PDW is read before and after each listing, and Google is asked
  what changed since the comparison began (Gmail history, Drive changes, an event's `created`
  and `updated`). Items gained or lost in that time are `added_in_flight` / `removed_in_flight`.
  After every listing is done, the remaining differences are checked against PDW once more,
  which takes out what a sync a few minutes behind has landed since.
- **An incomplete listing is not a total.** On `quota:<class>`, `runtime_cap`,
  `incomplete_search` (Drive's `incompleteSearch`), `google_http_<status>` or `error_<class>`,
  the counts, gaps and dates are NULL. `pages_read` and `google_items_read` say how far it got.
  The quota classes are a fixed list: `user_rate_limit`, `rate_limit`, `concurrent_requests`,
  `daily_limit`, `quota_exceeded`, `resource_exhausted`, `unspecified`. Google's own text is
  never stored or logged: its client's own log lines are dropped during each call.
- **It cannot disturb a sync.** It has its own lock and starts at most one Google call a
  second, for mail one every two. Calendar and Drive stop at the first quota error; the
  service's other accounts get a row with the same reason. Mail that meets a short limit (one
  of the first three classes, or a refusal with `Retry-After`) makes no call for 15 minutes,
  or as long as `Retry-After` says, then goes on from the same page at half the pace. It does
  that at most twice a run and only when the run-time cap leaves room; after that, and on any
  other class, it stops too. The wait is the longest that the header or the error's text asks
  for, a server error's `Retry-After` is kept too, and no call starts after the cap. The run's
  `quota_pauses` metadata counts the pauses by class. It may only `list` and `get`
  (`ReadOnlyGoogle`), and it writes no sync state and no `base_*` row. Gaps are reported,
  never repaired.
- **A full mail load looks for deletions itself** (`GmailSyncRunner._full_sync`: a new mailbox,
  a history cursor Gmail dropped, or `GMAIL_FORCE_FULL_SYNC`). Its first pass's history id is kept
  over retries, as `full_from:<id>` in `ops.gmail_sync_state.last_sync_type`, `last_history_id` 0. After a
  whole, unfiltered listing it looks up the mail PDW holds and the listing lacks, and marks the
  404s deleted, which blanks their text like any deletion. Over 2,000 of them, or a login that
  names another mailbox, marks nothing: the log and the run's `deletions_not_checked` say so.

`google_reconciliation_weekly` runs `google_reconciliation_job` on Sundays at 10:23 UTC; a run
stops listing after three hours. To start one by hand, launch that job in Dagster. To turn it
off, stop the schedule in Dagster or set `GOOGLE_RECONCILIATION_ENABLED=0`. A deploy during a
run ends it: the rows already stored stay, and the rest wait for the next run.

```sql
SELECT source, account, calendar_id, status, status_reason, google_count, pdw_count,
       google_oldest_at, pdw_oldest_at
FROM marts_ops.google_reconciliation WHERE is_latest = 1 ORDER BY source, account, calendar_id;
```
