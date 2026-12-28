# Classification re-walks and timeline priority history

Part of [search.md](../search.md). Start at [AGENTS.md](../../../AGENTS.md).

## What a classification change costs

**Changing a high-volume adapter's classification SQL is not a cheap edit.** `priority` is
part of the normalized content, so it participates in the content guard (`seq` bumps when it
changes) and it is part of `adapter_signature` in `ops.timeline_sync_state`. Changing the SQL
changes the signature, which resets that adapter's backfill and re-walks **every row it
owns** — slack alone is 46.8M rows, and a past re-walk grew `timeline.events` to 93 GB before
it settled. Batch the change with any other adapter edit you were going to make, expect the
table to bloat while it runs, and plan the vacuum. **The re-walk also writes WAL faster
than the archiver can ship it**: measured 2026-08-26, the slack/gmail re-walk generated
~19 GB/h against pgBackRest pushing ~2 GB/h to the HDD-backed Garage, so the unarchived
backlog grew ~15 GB/h and `pg_wal` passed 62 GB. Throttle it by setting
`TIMELINE_SYNC_BACKFILL_BUDGET_SECONDS` (seconds of each 5-minute run the backfill may
use; unset = the whole 240s budget, `0` = pause the re-walk) on the Dagster deployment
until `pg_stat_archiver` catches up, then unset it. Incremental sync is never throttled
by it, so the timeline stays current while history waits. There is no fallback tier: every adapter
must declare a priority expression, and a NULL or unknown result fails that adapter before
the batch is written. The error is persisted in `ops.timeline_sync_state` and surfaces as
`failing` in `marts_ops.timeline_adapter_health`. The fail-loud engine rollout deliberately
preserves the legacy generated SQL only for signature calculation, so removing the old
`COALESCE(..., 'cc')` wrapper itself does **not** reset all adapter backfills; changing an
adapter's actual classification expression still resets that adapter normally. The one
exception is `targeted_rewalk_from_signatures`: a change proven to move only some stored rows
re-walks just those, from the exact listed signature. Its page has to name every row the
change can move: replay the rows it leaves out, read-only, before listing a signature. It
keeps its cursor under `targeted:<signature>`, so an interrupted walk resumes. The budget is
only checked between pages, so each page has its own row limit (`targeted_rewalk_batch_size`)
and Postgres ends any that runs past `TARGETED_PAGE_MAX_SECONDS` or the end of the run. A page
cut short moves neither the cursor nor `backfill_done`: the next run reads it again. One that
had its full time and failed is the adapter's `last_error`. To make a query faster without
walking again, keep the text the signature was taken from in `signature_backfill_sql` and
`signature_incremental_sql` and prove both return the same rows; an unfinished targeted walk
loses its cursor, and walks everything, if the signature moves. Before starting a walk, time a
full page of its row query read-only, not a small sample. Rolling the
SQL back does not walk back by itself, because the older code does not list the newer
signature: it would re-walk the adapter's whole history unless the revert lists it too.

## Timeline priority tier history

Moved out of [AGENTS.md](../../../AGENTS.md#timeline-priority-tiers). Two of the tier lines
were redrawn on 2026-08-27 after grading twenty random rows per tier, and each is a *why*,
not a mechanism. **A big group chat is one tier for the week**: the old rule promoted a
message to `direct` when Zach had posted within six hours, so a 23-person event-ops
WhatsApp group read 140 `cc` / 3 `direct` in one week — the same people, the same
conversation, split by the clock. It is `direct` now when at least two of the group's
messages within ±7 days are his and at least one in ten is (`_group_week_engaged`); his
share in that group is 0.4%, in the groups he actually talks in 10–55%. **The words Zach
typed into an agent session are `self`**: turn rows were uniformly `background`, so
`priorities => ARRAY['self']` could reach a session's title and never a sentence he wrote;
the model's replies and every harness-injected user turn stay `background`. **A card
purchase stays `self`**: it was moved to `background` the same day on the argument that
nobody reads one, and moved back within the hour — a swipe, a bill payment, a Venmo with a
memo are all actions Zach took, and `self` is "Zach did it", not "Zach would want to read
it". Only the sweeps, interest, autopay and payroll a machine moved are `noise`.
