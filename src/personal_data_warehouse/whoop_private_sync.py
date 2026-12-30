"""Sync the WHOOP private (app) API into ``base_whoop_private``.

The public developer API (``base_whoop``) is summary-grain: one row per cycle,
sleep, recovery and workout, and no time series at all. This source adds what
``app.whoop.com`` itself sees -- the per-6-second heart rate inside a workout,
the minute-grain heart rate the rest of the day, the sleep hypnogram, the
journal, and the trend metrics that have no public endpoint. See
``docs/whoop-private-api.md`` for the reconnaissance behind every choice here.

Four things in this module look arbitrary and are not:

* **Six-second heart rate runs continuously, and there is only one grid.**
  ``metrics-service`` accepts only ``step`` 6, 60 or 600 (everything else is an
  HTTP 400), and it serves step 6 for ANY window, not only inside a workout --
  verified against the live API on 2026-08-26 at one, sixty and two hundred and
  forty days back. So the whole history is collected at 6s: 14,400 points a day,
  ~5.2M rows a year, and no second workout-scoped copy of the same readings.
  ``collection_signature`` in ``ops.whoop_private_sync_state`` is what made the
  switch a re-walk rather than a seam -- a changed grain restarts that
  collection's backfill, exactly as ``adapter_signature`` does for the timeline.
* **``during`` / ``days`` / ``optimal_sleep_times`` are PostgreSQL range
  literals**, not timestamps. They are parsed, never cast.
* **Tier-2 (BFF) payloads go to ``documents`` as raw JSON.** They are UI
  responses -- ``education_carousel``, ``design_items`` -- that WHOOP can
  restyle without notice. A typed column over one of those is a silent-breakage
  machine.
* **A refresh may return a new refresh token.** It is persisted at once, but it
  does not extend the login's original 30-day window. A rejected session is
  recorded as ``action_required`` and then skipped, because a */15 schedule
  turns one dead credential into ~96 red runs a day. The one early refresh of a
  newly published login is the exception: a refusal there leaves the sync running.

Nothing here logs, returns, or stores a token: the only credential identity
that leaves this module is a SHA-256 fingerprint.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from typing import Any
import argparse
import hashlib
import inspect
import json
import logging
import re
import time

from personal_data_warehouse.config import Settings, WhoopPrivateConfig, load_settings
from personal_data_warehouse.source_sla import record_upstream_observation
from personal_data_warehouse.warehouse import warehouse_from_settings
from personal_data_warehouse.whoop_private_heart_rate import (
    SecondSeries,
    assemble_second_series,
    whole_seconds,
)
from personal_data_warehouse.whoop_private_healthspan import (
    HealthspanWeek,
    coach_conversation_refs,
    coach_message_rows,
    lab_result_rows,
    lab_test_biomarkers,
    lab_test_ids,
    parse_healthspan,
)
from personal_data_warehouse.whoop_private_api import (
    REFRESH_PATH,
    RENEWAL_REQUEST_FORM,
    WhoopPrivateApiError,
    WhoopPrivateAuthError,
    WhoopPrivateClient,
    WhoopPrivateIdentity,
    WhoopPrivateRateLimitedError,
    WhoopPrivateRefreshRefusedError,
    WhoopPrivateSession,
    WhoopPrivateTokenExpiringError,
    redact_private,
)
from personal_data_warehouse.whoop_private_renewal import (
    WHOOP_PRIVATE_EARLY_REFRESH_ACCOUNT,
    WHOOP_PRIVATE_EARLY_REFRESH_PREFIX,
    WHOOP_PRIVATE_EARLY_REFRESH_REFUSED,
    WHOOP_PRIVATE_EARLY_REFRESH_STARTED,
    WHOOP_PRIVATE_EARLY_REFRESH_UNANSWERED,
    WHOOP_PRIVATE_LAST_RENEWAL,
    WHOOP_PRIVATE_STATUS_ACTION_REQUIRED,
    with_login_facts,
)
from personal_data_warehouse.whoop_private_stress import parse_whoop_stress_samples
from personal_data_warehouse.whoop_sync import (
    EPOCH_UTC,
    parse_rfc3339,
    state_datetime,
    sync_version_from_datetime,
    truncate_error,
)

LOGGER = logging.getLogger(__name__)

#: DATE columns get their own absent-value sentinel; see postgres.DATE_COLUMNS.
EPOCH_DATE = date(1970, 1, 1)

#: ``ops.whoop_private_sync_state.collection`` values, in sync order. ``cycles``
#: runs first because it is what discovers the sleep activity ids and the
#: workout windows the next two collections need.
WHOOP_PRIVATE_COLLECTIONS = (
    "cycles",
    "sleep_events",
    "heart_rate",
    "journal",
    "sports",
    "documents",
    # Healthspan, Advanced Labs and the WHOOP Coach (whoop_private_healthspan.py).
    # Separate collections so a restyled Healthspan screen fails on /pipelines
    # by name without stopping the heart rate or the journal.
    "healthspan",
    "labs",
    "coach",
)

#: Healthspan history weeks fetched per run, on top of the current week. The
#: whole history (weekly since the account finished calibrating) was 47 weeks
#: at ~90 KB each on 2026-10-11, so a fresh walk finishes in four runs.
WHOOP_PRIVATE_HEALTHSPAN_WEEKS_PER_RUN = 12
#: The Healthspan pillars whose "Dive into the impact" screen is collected.
WHOOP_PRIVATE_HEALTHSPAN_PILLARS = ("SLEEP", "STRAIN", "FITNESS")
#: Labs change when a test lands, months apart; the ~50 requests a full labs
#: pass costs are spent at most once a day.
WHOOP_PRIVATE_LABS_REFRESH = timedelta(hours=24)
#: How far back the C11 newest-cycle probe looks (see _observe_newest_cycle).
NEWEST_CYCLE_PROBE_SPAN = timedelta(days=3)
#: Coach conversations fetched per run. The newest few are always re-read (a
#: conversation can continue for days); the rest of the budget walks the ones
#: never stored, so 190 conversations land in four runs.
WHOOP_PRIVATE_COACH_CONVERSATIONS_PER_RUN = 50
WHOOP_PRIVATE_COACH_RECENT_CONVERSATIONS = 5
#: Chat-history pages: every page is the history from its offset to the END,
#: so page one is normally everything. This only bounds a misbehaving cursor.
WHOOP_PRIVATE_COACH_MAX_PAGES = 20
#: Naps whose hypnogram is asked for per run (see _sync_nap_events).
WHOOP_PRIVATE_NAPS_PER_RUN = 10
#: A trend chart holds six months of points. Stepping back five overlaps.
WHOOP_PRIVATE_TREND_STEP_MONTHS = 5
#: A schedule gap longer than this is an outage, and the next run goes back for
#: it. Below it (the */15 schedule, a slow deploy) the regular lookback is
#: overlap enough, and a run makes no extra request.
WHOOP_PRIVATE_OUTAGE_AFTER = timedelta(hours=1)

WHOOP_PRIVATE_STATUS_OK = "ok"
WHOOP_PRIVATE_STATUS_FAILED = "failed"
#: Deliberately NOT one of pipeline_health's error statuses: being rate limited
#: is a clean early end to a run, not a failure to page on.
WHOOP_PRIVATE_STATUS_RATE_LIMITED = "rate_limited"

#: metrics-service accepts only 6/60/600, and serves 6 for any window. This is
#: the ONE grain the heart-rate series is stored at; changing it changes
#: `whoop_private_collection_signature` and re-walks every day of history.
WHOOP_PRIVATE_HEART_RATE_STEP_SECONDS = 6
#: Bumped whenever a change to how heart-rate slices are fetched or stored
#: requires re-walking history (``single_grid=1`` triggers the re-walk after
#: switching to atomic per-slice replacement so overlapping phase-shifted 6s
#: grids cannot accumulate).
WHOOP_PRIVATE_HEART_RATE_SIGNATURE_VERSION = "single_grid=1"

#: The one-second heart rate's row in ops.whoop_private_sync_state. Not in
#: WHOOP_PRIVATE_COLLECTIONS: it runs after them, and nothing that happens to it
#: may fail the run or read as a dead login.
WHOOP_PRIVATE_SECONDS_COLLECTION = "heart_rate_seconds"
#: WHOOP refused it (paused, for the cooldown), or an answer or the database
#: failed (retrying: the next run goes on). Neither is one of pipeline_health's
#: error statuses, because every other collection is still syncing; ``error``
#: says what happened.
WHOOP_PRIVATE_STATUS_PAUSED = "paused"
WHOOP_PRIVATE_STATUS_RETRYING = "retrying"
#: After a 401 or a 429 the one-second backfill asks for nothing this long.
WHOOP_PRIVATE_SECONDS_COOLDOWN = timedelta(hours=6)
#: How long the strap gets to deliver an hour late before WHOOP is asked for its
#: holes. It uploads within minutes, and after a disconnection within hours.
WHOOP_PRIVATE_SECONDS_STRAP_WAIT = timedelta(hours=24)
#: Only an hour the strap holds every second of is judged without asking WHOOP:
#: a judged hour is never looked at again, so a short gap skipped here would stay.
WHOOP_PRIVATE_SECONDS_STRAP_ENOUGH = 3_600
#: One request a second is at most 300 in any five minutes. The rest of the 500
#: this sync allows itself is the regular collections'; a run that already sent
#: this many in the last five minutes waits. WHOOP's own limit is 2,000.
WHOOP_PRIVATE_SECONDS_REQUEST_SPACING = 1.0
WHOOP_PRIVATE_SECONDS_BUSY_AT = 450
WHOOP_PRIVATE_RATE_WINDOW_SECONDS = 300.0
#: Most hours take 6 to 22 requests. The cap only bounds a misbehaving answer.
WHOOP_PRIVATE_SECONDS_REQUESTS_PER_HOUR = 60
WHOOP_PRIVATE_SECONDS_HOURS_PER_RUN = 200
#: The schedule skips a tick while a run is active, so the backfill ends this
#: long before the next one is due.
WHOOP_PRIVATE_TICK = timedelta(minutes=15)
WHOOP_PRIVATE_SECONDS_TICK_MARGIN = timedelta(minutes=2)

PUBLISH_SESSION_HINT = (
    "run `pdw whoop publish-session` on the Mac whose Chrome holds an "
    "app.whoop.com login"
)


class _OutOfBudget(Exception):
    """The run's requests or its time are spent; the hour in hand is dropped."""


class WhoopPrivateActionRequiredError(WhoopPrivateApiError):
    """The captured browser session is dead; only a human can replace it."""


@dataclass(frozen=True)
class SyncWindow:
    start: datetime
    end: datetime
    sync_type: str


@dataclass(frozen=True)
class SyncPlan:
    """One collection's bounded slice of work for this run."""

    windows: tuple[SyncWindow, ...]
    next_cursor: datetime
    sync_type: str
    backfill_complete: bool
    #: Everything up to here is read once this plan's windows are.
    covered_until: datetime


@dataclass
class WhoopPrivateSyncSummary:
    account: str
    sync_type: str
    records_written: int
    collections: dict[str, int] = field(default_factory=dict)
    rate_limited: bool = False
    action_required: bool = False
    skipped_reason: str = ""


def public_whoop_private_sync_summary(summary: WhoopPrivateSyncSummary) -> dict[str, Any]:
    return {
        "account": summary.account,
        "sync_type": summary.sync_type,
        "records_written": summary.records_written,
        "collections": dict(summary.collections),
        "rate_limited": summary.rate_limited,
        "action_required": summary.action_required,
        "skipped": summary.skipped_reason,
        # Explicit: a summary never carries session material.
        "has_token": False,
    }


# --------------------------------------------------------------- credential --


def whoop_private_credential_sha256(refresh_token: str) -> str:
    """A stable, non-secret identity for one captured session."""
    if not refresh_token:
        return ""
    return hashlib.sha256(refresh_token.encode("utf-8")).hexdigest()


def whoop_private_rejection_fingerprint(refresh_token: str) -> str:
    """The session together with the refresh endpoint it was offered to.

    A session one endpoint rejected was never offered to another, so changing
    ``REFRESH_PATH`` gives a rejected session one more try.
    """
    if not refresh_token:
        return ""
    return hashlib.sha256(f"{REFRESH_PATH}\n{refresh_token}".encode()).hexdigest()


def whoop_private_reauthorization_skip_reason(
    state_by_key: Mapping[tuple[str, str], Mapping[str, Any]],
    *,
    account: str,
    refresh_token: str,
) -> str | None:
    """Skip a permanently rejected session, but never a replacement session.

    Every private-API collection shares one browser session. Once all of them
    recorded ``action_required`` for the same credential, another */15 run can
    only repeat the same doomed refresh. The fingerprint makes the quiet period
    self-clearing: a newly published session differs and is tried on the very
    next tick.
    """
    fingerprint = whoop_private_rejection_fingerprint(refresh_token)
    if not fingerprint:
        return None
    states = [state_by_key.get((account, collection)) for collection in WHOOP_PRIVATE_COLLECTIONS]
    if not all(
        state
        and str(state.get("status") or "") == WHOOP_PRIVATE_STATUS_ACTION_REQUIRED
        and str(state.get("credential_sha256") or "") == fingerprint
        for state in states
    ):
        return None
    return (
        "WHOOP private session was rejected; skipping repeated API calls for the "
        f"same dead credential. To repair it, {PUBLISH_SESSION_HINT}. Sync resumes "
        "automatically once a different session is published; /pipelines stays in "
        "attention until a successful sync clears this state."
    )


def session_from_row(row: Any, *, account: str) -> WhoopPrivateSession | None:
    """Adapt whatever ``load_whoop_private_session`` returns into a session."""
    if row is None:
        return None
    if isinstance(row, WhoopPrivateSession):
        return row
    if not isinstance(row, Mapping):
        return None
    access_token = _text(row.get("access_token"))
    refresh_token = _text(row.get("refresh_token"))
    if not refresh_token and not access_token:
        return None
    return WhoopPrivateSession(
        account=_text(row.get("account")) or account,
        access_token=access_token,
        refresh_token=refresh_token,
        access_expires_at=parse_rfc3339(row.get("access_expires_at")),
        refresh_expires_at=parse_rfc3339(row.get("refresh_expires_at")),
        # A publish stamps both with one instant; a rotation moves only updated_at.
        as_published=EPOCH_UTC < parse_rfc3339(row.get("updated_at")) <= parse_rfc3339(row.get("published_at")),
    )


def early_refresh_key(refresh_token: str) -> tuple[str, str]:
    """The sync-state key of a login's one early refresh, the same under every account label."""
    return (
        WHOOP_PRIVATE_EARLY_REFRESH_ACCOUNT,
        WHOOP_PRIVATE_EARLY_REFRESH_PREFIX + whoop_private_credential_sha256(refresh_token),
    )


# ------------------------------------------------------------------ windows --


def plan_catch_up(
    *, covered_until: datetime, now: datetime, lookback: timedelta, span: timedelta
) -> tuple[SyncWindow | None, datetime]:
    """What an outage left unread before the recency window, one bounded step at a time.

    ``covered_until`` is the last instant a collection was read up to. When that
    is an outage ago, the step starts one ``lookback`` before it, exactly as the
    run that never happened would have, and moves oldest first towards the
    recency window ``[now - lookback, now]``, which every run reads anyway.

    Returns the step, or None, and the mark to store once the run has read it.
    Each step is read once whatever it held, so days with the strap off are not
    asked for again.
    """
    if covered_until <= EPOCH_UTC or now - covered_until <= WHOOP_PRIVATE_OUTAGE_AFTER:
        return None, max(now, covered_until)
    start = covered_until - lookback
    end = now - lookback
    stop = start + span
    # The last step also takes a remainder too short for the next run to tell
    # from an ordinary schedule gap.
    if stop + WHOOP_PRIVATE_OUTAGE_AFTER >= end:
        return SyncWindow(start, end, "catch_up"), now
    return SyncWindow(start, stop, "catch_up"), stop + lookback


def plan_windows(
    *,
    cursor: datetime,
    now: datetime,
    floor: datetime,
    backfill_span: timedelta,
    lookback: timedelta,
    covered_until: datetime = EPOCH_UTC,
) -> SyncPlan:
    """Bounded, newest-first, resumable.

    ``cursor`` is the oldest instant this collection has already covered, so a
    run walks one ``backfill_span`` further back and stores where it stopped.
    The recency window is emitted alongside it (WHOOP rescores a night hours
    after it ends), and suppressed when the backfill slice already covers it.

    ``covered_until`` is the other end, how far FORWARD the collection has been
    read; see ``plan_catch_up`` for the third window it adds after an outage.
    """
    started_empty = cursor <= EPOCH_UTC
    if started_empty or cursor > now:
        cursor = now
    windows: list[SyncWindow] = []
    next_cursor = cursor
    backfilling = cursor > floor
    if backfilling:
        start = max(floor, cursor - backfill_span)
        windows.append(SyncWindow(start, cursor, "backfill"))
        next_cursor = start

    recent_start = now - lookback
    if not any(window.start <= recent_start and window.end >= now for window in windows):
        windows.append(SyncWindow(recent_start, now, "incremental"))

    catch_up, next_covered = plan_catch_up(
        covered_until=covered_until, now=now, lookback=lookback, span=backfill_span
    )
    if catch_up is not None:
        windows.append(catch_up)

    windows.sort(key=lambda window: window.end, reverse=True)
    sync_type = "full" if started_empty else ("backfill" if backfilling else "incremental")
    return SyncPlan(
        windows=tuple(windows),
        next_cursor=next_cursor,
        sync_type=sync_type,
        backfill_complete=not backfilling,
        covered_until=next_covered,
    )


def whoop_private_collection_signature(collection: str) -> str:
    """What a collection's stored rows depend on, beyond the window they cover.

    A cursor answers "how far back have we walked"; it cannot answer "walked
    asking WHAT". When the request that produced the rows changes -- the
    heart-rate grain is the case that exists -- resuming the cursor leaves every
    historic row at the old answer and nothing ever revisits them, because the
    walk has already reached its floor. Storing the signature beside the cursor
    turns that into an automatic re-walk on the next tick, with no manual
    force-full-sync and no operator who has to know. It is the same contract
    ``adapter_signature`` gives a timeline adapter.

    An empty string means the collection's rows depend on nothing but their
    window, which is true of every collection but this one.
    """
    if collection == "heart_rate":
        return f"step={WHOOP_PRIVATE_HEART_RATE_STEP_SECONDS};{WHOOP_PRIVATE_HEART_RATE_SIGNATURE_VERSION}"
    return ""


def stored_signature(state: Mapping[str, Any] | None) -> str:
    """The signature a previous run recorded. Absent reads as empty.

    An existing database predates the column, so every row reads "" and every
    collection whose signature is non-empty re-walks exactly once. That is the
    intended migration, not an accident of the default.
    """
    return str((state or {}).get("collection_signature", "") or "")


def chunk_window(window: SyncWindow, span: timedelta) -> list[SyncWindow]:
    """Split a window into newest-first slices of at most ``span``."""
    if span <= timedelta(0) or window.end <= window.start:
        return [window]
    slices: list[SyncWindow] = []
    end = window.end
    while end > window.start:
        start = max(window.start, end - span)
        slices.append(SyncWindow(start, end, window.sync_type))
        end = start
    return slices


# ------------------------------------------------------------------ parsing --


def parse_pg_range(value: Any) -> tuple[datetime, datetime]:
    """Parse ``['start','end')`` -- range notation, not a timestamp.

    Absent bounds become the warehouse's epoch sentinel, never NULL.
    """
    text = _text(value).strip()
    if len(text) < 2:
        return (EPOCH_UTC, EPOCH_UTC)
    body = text[1:-1] if text[0] in "[(" and text[-1] in ")]" else text
    parts = [part.strip().strip('"').strip("'") for part in body.split(",")]
    if len(parts) < 2:
        return (EPOCH_UTC, EPOCH_UTC)
    return (parse_rfc3339(parts[0]), parse_rfc3339(parts[1]))


def parse_pg_date_range(value: Any) -> tuple[date, date]:
    """The DATE-range flavour of ``parse_pg_range`` (``days``).

    Day-granularity columns carry their own epoch sentinel, ``1970-01-01``, so
    an absent range must not be handed a timestamp.
    """
    start, end = parse_pg_range(value)
    return (
        EPOCH_DATE if start <= EPOCH_UTC else start.date(),
        EPOCH_DATE if end <= EPOCH_UTC else end.date(),
    )


def parse_timezone_offset(value: Any) -> timedelta:
    """``"-0400"`` or ``"-04:00"`` -> a timedelta. Day boundaries here are user-local.

    The live bootstrap sends ``"-0400"``, with no colon (checked 2026-10-11).
    Until then only the colon form parsed, so every "user-local" day in this
    source was silently the UTC day.
    """
    text = _text(value).strip()
    match = re.fullmatch(r"([+-])(\d{2}):?(\d{2})", text)
    if not match:
        return timedelta(0)
    sign = -1 if match.group(1) == "-" else 1
    return sign * timedelta(hours=int(match.group(2)), minutes=int(match.group(3)))


def local_day(moment: datetime, offset: timedelta) -> date:
    return (moment.astimezone(UTC) + offset).date()


def local_days(windows: Iterable[SyncWindow], offset: timedelta) -> list[str]:
    """Every user-local calendar day the windows touch, newest first."""
    seen: dict[str, None] = {}
    for window in sorted(windows, key=lambda item: item.end, reverse=True):
        day = local_day(window.end, offset)
        first = local_day(window.start, offset)
        while day >= first:
            seen.setdefault(day.isoformat(), None)
            day = day - timedelta(days=1)
    return list(seen)


# ------------------------------------------------------------- row mappers --


def cycle_to_row(*, account: str, payload: Mapping[str, Any], synced_at: datetime) -> dict[str, Any]:
    start_at, end_at = parse_pg_range(payload.get("during"))
    day_start, day_end = parse_pg_date_range(payload.get("days"))
    return {
        "account": account,
        "cycle_id": _text(payload.get("id")),
        "whoop_user_id": _int(payload.get("user_id")),
        "start_at": start_at,
        "end_at": end_at,
        # `days` is a DATE range: the user-local calendar day(s) the cycle is
        # awake for. Parsed, never cast, and split like `during`.
        "day_start": day_start,
        "day_end": day_end,
        "day_strain": _float(payload.get("day_strain")),
        "scaled_strain": _float(payload.get("scaled_strain")),
        "day_kilojoules": _float(payload.get("day_kilojoules")),
        "day_avg_heart_rate": _int(payload.get("day_avg_heart_rate")),
        "day_max_heart_rate": _int(payload.get("day_max_heart_rate")),
        "intensity_score": _float(payload.get("intensity_score")),
        "sleep_need": _float(payload.get("sleep_need")),
        # A cleaner in-progress signal than the epoch sentinel: WHOOP says when
        # it expects the cycle to close and whether the data is final.
        "predicted_end": parse_rfc3339(payload.get("predicted_end")),
        "data_state": _text(payload.get("data_state")),
        "timezone_offset": _text(payload.get("timezone_offset")),
        "created_at": parse_rfc3339(payload.get("created_at")),
        "updated_at": parse_rfc3339(payload.get("updated_at")),
        "raw_json": dict(payload),
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def sleep_to_row(
    *,
    account: str,
    payload: Mapping[str, Any],
    synced_at: datetime,
    cycle_id: str = "",
) -> dict[str, Any]:
    start_at, end_at = parse_pg_range(payload.get("during"))
    optimal_start, optimal_end = parse_pg_range(payload.get("optimal_sleep_times"))
    return {
        "account": account,
        "activity_id": _text(payload.get("activity_id") or payload.get("id")),
        "cycle_id": _text(payload.get("cycle_id") or cycle_id),
        "whoop_user_id": _int(payload.get("user_id")),
        "start_at": start_at,
        "end_at": end_at,
        "is_nap": _bool_int(payload.get("is_nap")),
        "score": _float(payload.get("score")),
        "state": _text(payload.get("state")),
        "latency": _float(payload.get("latency")),
        "arousal_time": _float(payload.get("arousal_time")),
        "total_wake_events": _int(payload.get("total_wake_events")),
        "in_sleep_efficiency": _float(payload.get("in_sleep_efficiency")),
        "debt_pre": _float(payload.get("debt_pre")),
        "debt_post": _float(payload.get("debt_post")),
        "habitual_sleep_need": _float(payload.get("habitual_sleep_need")),
        "credit_from_naps": _float(payload.get("credit_from_naps")),
        "need_from_strain": _float(payload.get("need_from_strain")),
        "quality_duration": _float(payload.get("quality_duration")),
        "light_sleep_duration": _float(payload.get("light_sleep_duration")),
        "slow_wave_sleep_duration": _float(payload.get("slow_wave_sleep_duration")),
        "rem_sleep_duration": _float(payload.get("rem_sleep_duration")),
        "wake_duration": _float(payload.get("wake_duration")),
        "no_data_duration": _float(payload.get("no_data_duration")),
        "time_in_bed": _float(payload.get("time_in_bed")),
        "disturbances": _int(payload.get("disturbances")),
        "cycles_count": _int(payload.get("cycles_count")),
        "respiratory_rate": _float(payload.get("respiratory_rate")),
        "sleep_consistency": _float(payload.get("sleep_consistency")),
        "projected_score": _float(payload.get("projected_score")),
        "projected_sleep": _float(payload.get("projected_sleep")),
        "optimal_sleep_start": optimal_start,
        "optimal_sleep_end": optimal_end,
        "algo_version": _text(payload.get("algo_version")),
        "survey_response_id": _text(payload.get("survey_response_id")),
        "timezone_offset": _text(payload.get("timezone_offset")),
        "created_at": parse_rfc3339(payload.get("created_at")),
        "updated_at": parse_rfc3339(payload.get("updated_at")),
        "raw_json": dict(payload),
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def recovery_to_row(*, account: str, payload: Mapping[str, Any], synced_at: datetime) -> dict[str, Any]:
    # The private API reports hrv_rmssd in SECONDS while the public API reports
    # hrv_rmssd_milli in milliseconds. Storing only one of them is how a 1000x
    # error gets into a chart, so both are explicit and named for their unit.
    hrv_seconds = _float(payload.get("hrv_rmssd"))
    return {
        "account": account,
        "activity_id": _text(payload.get("activity_id")),
        "recovery_score": _float(payload.get("recovery_score")),
        "resting_heart_rate": _int(payload.get("resting_heart_rate")),
        "hrv_rmssd_seconds": hrv_seconds,
        "hrv_rmssd_milli": hrv_seconds * 1000.0,
        "skin_temp_celsius": _float(payload.get("skin_temp_celsius")),
        "spo2": _float(payload.get("spo2")),
        "calibrating": _bool_int(payload.get("calibrating")),
        "prob_covid": _float(payload.get("prob_covid")),
        "hr_baseline": _float(payload.get("hr_baseline")),
        "hrv_component": _float(payload.get("hrv_component")),
        "rhr_component": _float(payload.get("rhr_component")),
        "recovery_rate": _float(payload.get("recovery_rate")),
        "state": _text(payload.get("state")),
        "algo_version": _text(payload.get("algo_version")),
        "history_size": _int(payload.get("history_size")),
        "survey_response_id": _text(payload.get("survey_response_id")),
        "created_at": parse_rfc3339(payload.get("created_at")),
        "updated_at": parse_rfc3339(payload.get("updated_at")),
        "raw_json": dict(payload),
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def workout_to_row(*, account: str, payload: Mapping[str, Any], synced_at: datetime) -> dict[str, Any]:
    start_at, end_at = parse_pg_range(payload.get("during"))
    return {
        "account": account,
        "activity_id": _text(payload.get("activity_id") or payload.get("id")),
        "sport_id": _text(payload.get("sport_id")),
        "start_at": start_at,
        "end_at": end_at,
        "score": _float(payload.get("score")),
        "intensity_score": _float(payload.get("intensity_score")),
        "raw_intensity_score": _float(payload.get("raw_intensity_score")),
        "cumulative_workout_intensity": _float(payload.get("cumulative_workout_intensity")),
        "kilojoules": _float(payload.get("kilojoules")),
        "average_heart_rate": _int(payload.get("average_heart_rate")),
        "max_heart_rate": _int(payload.get("max_heart_rate")),
        "percent_recorded": _float(payload.get("percent_recorded")),
        "total_steps": _int(payload.get("total_steps")),
        "msk_score": _float(payload.get("msk_score")),
        "zone_durations_json": _mapping(payload.get("zone_durations")),
        "zone_durations_v2_json": _mapping(payload.get("zone_durations_v2")),
        "gps_data_json": _mapping(payload.get("gps_data")),
        "source": _text(payload.get("source")),
        "survey_response_id": _text(payload.get("survey_response_id")),
        "timezone_offset": _text(payload.get("timezone_offset")),
        "created_at": parse_rfc3339(payload.get("created_at")),
        "updated_at": parse_rfc3339(payload.get("updated_at")),
        "raw_json": dict(payload),
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def sleep_event_rows(
    *,
    account: str,
    activity_id: str,
    payload: Any,
    synced_at: datetime,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for index, event in enumerate(_records(payload)):
        started_at, ended_at = parse_pg_range(event.get("during"))
        rows.append(
            {
                "account": account,
                "activity_id": activity_id,
                "event_index": index,
                "stage": _text(event.get("type")),
                "started_at": started_at,
                "ended_at": ended_at,
                "raw_json": dict(event),
                "synced_at": synced_at,
                "sync_version": sync_version_from_datetime(synced_at),
            }
        )
    return rows


def heart_rate_samples_to_rows(
    *,
    account: str,
    payload: Any,
    step_seconds: int,
    synced_at: datetime,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for point in _metric_values(payload):
        heart_rate = _int(point.get("data"))
        if heart_rate <= 0:
            # metrics-service pads gaps with zeroes; a zero heart rate is the
            # absence of a reading, not a reading of zero.
            continue
        rows.append(
            {
                "account": account,
                "sample_at": _epoch_millis(point.get("time")),
                "heart_rate": heart_rate,
                "step_seconds": int(step_seconds),
                "raw_json": dict(point),
                "synced_at": synced_at,
                "sync_version": sync_version_from_datetime(synced_at),
            }
        )
    return rows


#: The day's answers come back under one of these keys depending on whether the
#: draft exists; the endpoint is a mobile BFF, so tolerate the wrappers.
_JOURNAL_ENTRY_KEYS = ("entries", "journal_entries", "responses", "drafts", "records", "answers")


def journal_entries_to_rows(
    *,
    account: str,
    day: str,
    payload: Any,
    synced_at: datetime,
) -> list[dict[str, Any]]:
    entries = _journal_entries(payload)
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for entry in entries:
        # The live payload splits each entry into the question
        # (behavior_tracker) and the answer (tracker_input). Older/looser
        # shapes put both on the entry itself, so fall back to the entry.
        behavior = entry.get("behavior_tracker")
        if not isinstance(behavior, Mapping):
            behavior = entry
        answer_input = entry.get("tracker_input")
        if not isinstance(answer_input, Mapping):
            answer_input = entry

        raw_id = behavior.get("id")
        for fallback in ("question_id", "questionId", "behavior_id", "behaviorId"):
            if raw_id is None:
                raw_id = behavior.get(fallback)
        if raw_id is None:
            raw_id = answer_input.get("behavior_tracker_id")
        question_id = _text(raw_id)
        if not question_id or question_id in seen:
            continue
        seen.add(question_id)
        rows.append(
            {
                "account": account,
                "day": _date(day),
                "question_id": question_id,
                "question_text": _text(
                    behavior.get("question_text")
                    or behavior.get("questionText")
                    or behavior.get("question")
                    or behavior.get("title")
                ),
                "answer": _journal_answer_text(answer_input),
                # In the live API the behaviour tracker id IS the question id;
                # only a looser payload carries a distinct behavior_id.
                "behavior_id": _text(
                    behavior.get("behavior_id") or behavior.get("behaviorId")
                ) or question_id,
                "raw_json": dict(entry),
                "synced_at": synced_at,
                "sync_version": sync_version_from_datetime(synced_at),
            }
        )
    return rows


def _journal_entries(payload: Any) -> list[Mapping[str, Any]]:
    """The day's entries live at ``journal.tracked_behaviors`` in the live API."""
    if isinstance(payload, Mapping):
        journal = payload.get("journal")
        if isinstance(journal, Mapping):
            tracked = journal.get("tracked_behaviors")
            if isinstance(tracked, list):
                return [item for item in tracked if isinstance(item, Mapping)]
    return _records(payload, keys=_JOURNAL_ENTRY_KEYS)


def _journal_answer_text(answer_input: Mapping[str, Any]) -> str:
    """The answer, preferring a magnitude value over the yes/no gate.

    For a magnitude behaviour ("how many drinks?") ``answered_yes`` is merely
    true and the number is the real answer, so reporting the flag would throw
    away the measurement.
    """
    magnitude = answer_input.get("magnitude_input_value")
    if magnitude is not None:
        return str(magnitude)
    answered = answer_input.get("answered_yes")
    if isinstance(answered, bool):
        return "true" if answered else "false"
    return _answer_text(answer_input)


def sports_to_rows(*, account: str, payload: Any, synced_at: datetime) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for sport in _records(payload, keys=("sports", "records", "history")):
        # `a or b` would treat sport id 0 -- Running -- as absent and silently
        # drop it, so test explicitly for None.
        raw_id = sport.get("id")
        if raw_id is None:
            raw_id = sport.get("sport_id")
        sport_id = _text(raw_id)
        if not sport_id:
            continue
        rows.append(
            {
                "account": account,
                "sport_id": sport_id,
                "name": _text(sport.get("name")),
                "category": _text(sport.get("category")),
                "has_gps": _bool_int(sport.get("has_gps")),
                "has_survey": _bool_int(sport.get("has_survey")),
                "activity_type_internal_name": _text(
                    sport.get("activity_type_internal_name") or sport.get("internal_name")
                ),
                "is_current": _bool_int(sport.get("is_current")),
                "raw_json": dict(sport),
                "synced_at": synced_at,
                "sync_version": sync_version_from_datetime(synced_at),
            }
        )
    return rows


def document_to_row(
    *,
    account: str,
    kind: str,
    doc_key: str,
    payload: Any,
    collected_at: datetime,
    synced_at: datetime,
) -> dict[str, Any]:
    """A Tier-2 payload, stored faithfully and given no typed columns."""
    return {
        "account": account,
        "kind": kind,
        "doc_key": doc_key,
        "collected_at": collected_at,
        "raw_json": payload if isinstance(payload, (dict, list)) else {"value": payload},
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def _is_empty_answer(payload: Any) -> bool:
    """Nothing in it at all: null, or containers that hold only such nothing."""
    if isinstance(payload, Mapping):
        return all(_is_empty_answer(value) for value in payload.values())
    if isinstance(payload, (list, tuple)):
        return all(_is_empty_answer(value) for value in payload)
    return payload is None or payload == ""


def document_substance(row: Mapping[str, Any]) -> int:
    """How much a document row holds: 0 nothing, 1 a day without its content, 2 a real answer.

    A day's stored document is replaced only by one that holds at least as
    much, so WHOOP answering an old day with nothing cannot erase it. Two kinds
    lose their content but keep their frame: a stress day without its graph,
    and a behavior card without its behaviors. WHOOP names those on today's
    card only (checked 2026-12-24), so the lookback's re-read of yesterday
    erased them every day until then. Other
    kinds always count as real: a workout whose strength log was unlinked, for
    one, properly answers empty.
    """
    kind = row["kind"]
    if kind not in WhoopPrivateSyncRunner.DAY_DOCUMENT_KINDS:
        return 2
    payload = row["raw_json"]
    if _is_empty_answer(payload):
        return 0
    if kind == "stress":
        samples = parse_whoop_stress_samples(
            payload, account=row["account"], doc_key=row["doc_key"], synced_at=row["synced_at"]
        )
        return 2 if samples.rows else 1
    if kind == "behavior_impact":
        content = _mapping(_mapping(_mapping(payload).get("impact_summary_card")).get("content"))
        return 2 if _sequence(content.get("items")) else 1
    return 2


def months_before(month: str, count: int) -> str:
    """``("2026-02", 5)`` -> ``"2025-09"``."""
    index = int(month[:4]) * 12 + int(month[5:7]) - 1 - count
    return f"{index // 12:04d}-{index % 12 + 1:02d}"


def last_day_of_month(month: str) -> date:
    return _date(f"{months_before(month, -1)}-01") - timedelta(days=1)


# ------------------------------------------------------------------ runner --


class WhoopPrivateSyncRunner:
    """Walks every private-API collection for one account, once."""

    def __init__(
        self,
        *,
        settings: Settings,
        warehouse,
        logger,
        client_factory: Callable[[WhoopPrivateConfig, WhoopPrivateSession], Any] | None = None,
        http_factory: Callable[[], Any] | None = None,
        now: Callable[[], datetime] | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._sleep = sleep
        self._settings = settings
        self._warehouse = warehouse
        self._logger = logger
        self._client_factory = client_factory
        self._http_factory = http_factory
        self._now = now or (lambda: datetime.now(tz=UTC))
        self._credential_sha256 = ""
        self._sleep_ids: list[str] = []
        self._workout_windows: list[tuple[str, datetime, datetime]] = []
        #: Each collection's stored covered_until. A collection sets its own
        #: once its windows are read, so every other way out keeps the old mark.
        self._covered_until: dict[str, datetime] = {}
        #: The login in use has an early refresh recorded as refused.
        self._early_refusal_stands = False

    # -- entry point ---------------------------------------------------

    def sync_all(self) -> list[WhoopPrivateSyncSummary]:
        config = self._settings.whoop_private
        if config is None or not config.account:
            raise RuntimeError("The WHOOP private API is not configured")
        synced_at = self._now()
        if not config.enabled:
            return [self._skipped(config.account, "WHOOP_PRIVATE_ENABLED is false", record_state=False)]

        self._warehouse.ensure_whoop_private_tables()
        account = config.account
        # A collection that no longer exists keeps whatever status it last
        # recorded, forever: marts_ops.pipeline_health judges this pipeline from
        # the status column of EVERY row in this table, and no run will ever
        # touch a retired one again. `ok` is the lucky case, not the safe one.
        _call_supported(
            self._warehouse.prune_whoop_private_sync_state,
            account=account,
            keep_collections=(*WHOOP_PRIVATE_COLLECTIONS, WHOOP_PRIVATE_SECONDS_COLLECTION),
        )
        state_by_key = self._warehouse.load_whoop_private_sync_state() or {}
        self._covered_until = {
            collection: state_datetime(state_by_key.get((account, collection)), "covered_until")
            for collection in WHOOP_PRIVATE_COLLECTIONS
        }

        session = self._load_session(config)
        if session is None:
            reason = f"no WHOOP private session has been published for {account}; {PUBLISH_SESSION_HINT}"
            self._logger.warning(reason)
            self._record_all(
                account=account,
                state_by_key=state_by_key,
                status=WHOOP_PRIVATE_STATUS_ACTION_REQUIRED,
                error=reason,
                updated_at=synced_at,
            )
            # Never published is a setup gap, not an incident: keep the run
            # green and let /pipelines carry the attention.
            return [self._skipped(account, reason)]

        self._credential_sha256 = whoop_private_rejection_fingerprint(session.refresh_token)
        if session.refresh_token_expired(now=synced_at):
            reason = (
                f"the WHOOP private refresh token for {account} expired on "
                f"{session.refresh_expires_at.date()}; {PUBLISH_SESSION_HINT}"
            )
            self._fail_action_required(
                account=account, state_by_key=state_by_key, reason=reason, updated_at=synced_at
            )

        skip_reason = whoop_private_reauthorization_skip_reason(
            state_by_key, account=account, refresh_token=session.refresh_token
        )
        if skip_reason is not None:
            self._logger.warning(skip_reason)
            raise WhoopPrivateActionRequiredError(skip_reason)

        early_refresh = state_by_key.get(early_refresh_key(session.refresh_token))
        self._early_refusal_stands = bool(
            early_refresh and early_refresh.get("status") == WHOOP_PRIVATE_EARLY_REFRESH_REFUSED
        )
        if self._early_refusal_stands:
            session = replace(session, refresh_refused=True)
        client = self._build_client(config, session)
        if (
            early_refresh is None
            and session.as_published
            and session.refresh_token
            # A token already due is refreshed by the first request, as always.
            and not session.access_token_expired(now=synced_at)
        ):
            session = self._refresh_early(client, session)
        summary = WhoopPrivateSyncSummary(account=account, sync_type="mixed", records_written=0)

        try:
            identity = client.bootstrap()
        except WhoopPrivateAuthError as error:
            self._fail_action_required(
                account=account,
                state_by_key=state_by_key,
                reason=f"the WHOOP private session was rejected ({error}); {PUBLISH_SESSION_HINT}",
                updated_at=synced_at,
            )
        except WhoopPrivateRateLimitedError as error:
            self._record_all(
                account=account,
                state_by_key=state_by_key,
                status=WHOOP_PRIVATE_STATUS_RATE_LIMITED,
                error=str(error),
                updated_at=synced_at,
            )
            summary.rate_limited = True
            return [summary]

        failures: list[str] = []
        remaining = list(WHOOP_PRIVATE_COLLECTIONS)
        for collection in WHOOP_PRIVATE_COLLECTIONS:
            remaining.remove(collection)
            state = state_by_key.get((account, collection))
            signature = whoop_private_collection_signature(collection)
            try:
                written, sync_type, watermark = self._sync_collection(
                    collection=collection,
                    config=config,
                    client=client,
                    identity=identity,
                    state=state,
                    synced_at=synced_at,
                    signature=signature,
                )
            except WhoopPrivateAuthError as error:
                # The session is global: every remaining collection is dead too.
                reason = f"the WHOOP private session was rejected ({error}); {PUBLISH_SESSION_HINT}"
                for pending in [collection, *remaining]:
                    self._insert_state(
                        account=account,
                        collection=pending,
                        watermark_updated_at=state_datetime(
                            state_by_key.get((account, pending)), "watermark_updated_at"
                        ),
                        last_sync_type=str((state_by_key.get((account, pending)) or {}).get("last_sync_type", "unknown")),
                        status=WHOOP_PRIVATE_STATUS_ACTION_REQUIRED,
                        error=truncate_error(self._redact(str(reason), session)),
                        updated_at=synced_at,
                        # A run that wrote nothing has re-walked nothing: claiming
                        # the current signature here would retire the re-walk
                        # before it happened.
                        collection_signature=stored_signature(state_by_key.get((account, pending))),
                    )
                self._logger.warning(reason)
                raise WhoopPrivateActionRequiredError(reason) from error
            except WhoopPrivateRateLimitedError as error:
                self._insert_state(
                    account=account,
                    collection=collection,
                    watermark_updated_at=state_datetime(state, "watermark_updated_at"),
                    last_sync_type=str((state or {}).get("last_sync_type", "unknown")),
                    status=WHOOP_PRIVATE_STATUS_RATE_LIMITED,
                    error=truncate_error(str(error)),
                    updated_at=synced_at,
                    collection_signature=stored_signature(state),
                )
                self._logger.warning(
                    "WHOOP private API rate limited during %s; ending this run cleanly", collection
                )
                summary.rate_limited = True
                break
            except Exception as error:  # noqa: BLE001 - recorded, then re-raised in aggregate
                self._insert_state(
                    account=account,
                    collection=collection,
                    watermark_updated_at=state_datetime(state, "watermark_updated_at"),
                    last_sync_type=str((state or {}).get("last_sync_type", "unknown")),
                    status=WHOOP_PRIVATE_STATUS_FAILED,
                    error=truncate_error(self._redact(str(error), session)),
                    updated_at=synced_at,
                    collection_signature=stored_signature(state),
                )
                failures.append(f"{collection}: {self._redact(str(error), session)}")
                continue

            summary.collections[collection] = written
            summary.records_written += written
            self._insert_state(
                account=account,
                collection=collection,
                watermark_updated_at=watermark,
                last_sync_type=sync_type,
                status=WHOOP_PRIVATE_STATUS_OK,
                error="",
                updated_at=synced_at,
                collection_signature=signature,
            )

        if failures:
            raise RuntimeError("WHOOP private sync failed for: " + "; ".join(failures))
        if not summary.rate_limited:
            written = self._sync_heart_rate_seconds(
                config=config,
                client=client,
                identity=identity,
                state=state_by_key.get((account, WHOOP_PRIVATE_SECONDS_COLLECTION)),
                session=session,
            )
            summary.collections[WHOOP_PRIVATE_SECONDS_COLLECTION] = written
            summary.records_written += written
        return [summary]

    # -- collections ---------------------------------------------------

    def _sync_collection(
        self,
        *,
        collection: str,
        config: WhoopPrivateConfig,
        client,
        identity: WhoopPrivateIdentity,
        state: Mapping[str, Any] | None,
        synced_at: datetime,
        signature: str = "",
    ) -> tuple[int, str, datetime]:
        handler = {
            "cycles": self._sync_cycles,
            "sleep_events": self._sync_sleep_events,
            "heart_rate": self._sync_heart_rate,
            "journal": self._sync_journal,
            "sports": self._sync_sports,
            "documents": self._sync_documents,
            "healthspan": self._sync_healthspan,
            "labs": self._sync_labs,
            "coach": self._sync_coach,
        }[collection]
        return handler(
            config=config,
            client=client,
            identity=identity,
            state=state,
            synced_at=synced_at,
            signature=signature,
        )

    def _sync_cycles(self, *, config, client, identity, state, synced_at, signature=""):
        plan = self._plan(
            collection="cycles",
            state=state,
            config=config,
            now=synced_at,
            backfill_span=timedelta(days=config.backfill_window_days),
            lookback=timedelta(days=config.incremental_lookback_days),
            signature=signature,
        )
        account = config.account
        self._sleep_ids = []
        self._workout_windows = []
        self._observe_newest_cycle(config=config, client=client, identity=identity, now=synced_at)
        written = 0
        for window in plan.windows:
            payload = client.cycles_details(
                user_id=identity.user_id,
                start=window.start,
                end=window.end,
                limit=config.cycles_page_limit,
            )
            records = _records(payload)
            if len(records) >= config.cycles_page_limit:
                self._logger.warning(
                    "WHOOP private cycles window %s..%s filled the %s-record limit; "
                    "reduce WHOOP_PRIVATE_BACKFILL_WINDOW_DAYS or raise WHOOP_PRIVATE_CYCLES_PAGE_LIMIT",
                    window.start,
                    window.end,
                    config.cycles_page_limit,
                )
            written += self._write_cycle_records(account=account, records=records, synced_at=synced_at)
            if window.sync_type == "catch_up":
                cycle_starts = [parse_pg_range(_mapping(record.get("cycle")).get("during"))[0] for record in records]
                night_starts = [
                    parse_pg_range(sleep.get("during"))[0]
                    for record in records
                    for sleep in _sequence(record.get("sleeps"))
                    if not _bool_int(sleep.get("is_nap"))
                ]
                self._record_unserved_days("cycles", account, window, cycle_starts, synced_at)
                self._record_unserved_days("sleeps", account, window, night_starts, synced_at)
        # Newest first, so a bounded follow-up collection spends its budget on
        # what was asked about most recently.
        self._workout_windows.sort(key=lambda item: item[1], reverse=True)
        self._covered_until["cycles"] = plan.covered_until
        return written, plan.sync_type, plan.next_cursor

    def _observe_newest_cycle(self, *, config, client, identity, now: datetime) -> None:
        """C11: WHOOP's own newest cycle over the last three days, before writing.

        Asked independently of the plan's windows, so a cursor that stopped
        advancing cannot hide the newest cycle. The strap opens a cycle every
        day it is worn; three days with none says the strap was off.
        """
        try:
            records = _records(
                client.cycles_details(
                    user_id=identity.user_id, start=now - NEWEST_CYCLE_PROBE_SPAN, end=now, limit=10
                )
            )
        except Exception as exc:  # noqa: BLE001 - the probe must not fail the sync
            self._logger.warning("WHOOP private newest-cycle probe failed: %s", exc)
            return
        rows = [
            cycle_to_row(account=config.account, payload=_mapping(record.get("cycle")), synced_at=now)
            for record in records
            if _mapping(record.get("cycle"))
        ]
        newest = max(rows, key=lambda row: row["start_at"], default=None)
        record_upstream_observation(
            self._warehouse,
            self._logger,
            pipeline="whoop_private",
            scope=config.account,
            upstream_newest_at=newest["start_at"] if newest else None,
            upstream_newest_id=newest["cycle_id"] if newest else "",
            detail=f"cycles/details over the last {NEWEST_CYCLE_PROBE_SPAN.days} days: the newest cycle's start",
        )

    def _write_cycle_records(self, *, account: str, records: Sequence[Mapping[str, Any]], synced_at) -> int:
        cycles, sleeps, recoveries, workouts = [], [], [], []
        for record in records:
            cycle = _mapping(record.get("cycle"))
            cycle_id = _text(cycle.get("id"))
            if cycle:
                cycles.append(cycle_to_row(account=account, payload=cycle, synced_at=synced_at))
            recovery = _mapping(record.get("recovery"))
            if recovery:
                recoveries.append(recovery_to_row(account=account, payload=recovery, synced_at=synced_at))
            for sleep in _sequence(record.get("sleeps")):
                row = sleep_to_row(account=account, payload=sleep, synced_at=synced_at, cycle_id=cycle_id)
                sleeps.append(row)
                if row["activity_id"]:
                    self._sleep_ids.append(row["activity_id"])
            for workout in _sequence(record.get("workouts")):
                row = workout_to_row(account=account, payload=workout, synced_at=synced_at)
                workouts.append(row)
                if row["activity_id"] and row["start_at"] > EPOCH_UTC and row["end_at"] > row["start_at"]:
                    self._workout_windows.append((row["activity_id"], row["start_at"], row["end_at"]))
        if cycles:
            self._warehouse.insert_whoop_private_cycles(cycles)
        if sleeps:
            self._warehouse.insert_whoop_private_sleeps(sleeps)
        if recoveries:
            self._warehouse.insert_whoop_private_recoveries(recoveries)
        if workouts:
            self._warehouse.insert_whoop_private_workouts(workouts)
        return len(cycles) + len(sleeps) + len(recoveries) + len(workouts)

    def _sync_sleep_events(self, *, config, client, identity, state, synced_at, signature=""):
        """The hypnogram of every sleep this run pulled, and of any an outage left without.

        Its mark follows the cycles' mark, never the clock: a sleep that has
        not been stored yet cannot be asked about, so it is not covered.
        """
        catch_up, covered_until = plan_catch_up(
            covered_until=self._covered_until["sleep_events"],
            now=self._covered_until["cycles"],
            lookback=timedelta(days=config.incremental_lookback_days),
            span=timedelta(days=config.backfill_window_days),
        )
        activity_ids = _unique(self._sleep_ids)[: config.max_sleep_event_requests]
        if catch_up is not None:
            activity_ids += self._warehouse.whoop_private_sleep_ids(
                account=config.account, start=catch_up.start, end=catch_up.end
            )
        written = 0
        rows: list[dict[str, Any]] = []
        for activity_id in _unique(activity_ids):
            payload = client.sleep_events(activity_id=activity_id)
            rows.extend(
                sleep_event_rows(
                    account=config.account,
                    activity_id=activity_id,
                    payload=payload,
                    synced_at=synced_at,
                )
            )
        if rows:
            self._warehouse.insert_whoop_private_sleep_events(rows)
            written = len(rows)
        written += self._sync_nap_events(config=config, client=client, synced_at=synced_at)
        self._covered_until["sleep_events"] = covered_until
        return written, "follows_cycles", self._cycles_watermark(state, synced_at)

    def _sync_nap_events(self, *, config, client, synced_at) -> int:
        """The hypnogram of naps only the public feed has.

        The private cycles leave naps out, but sleep-events answers for a
        public nap id too (checked 2026-12-24). The stored answer
        (``nap_sleep_events``) is the cursor, so each nap is asked once, even
        one WHOOP has no stages for.
        """
        written = 0
        for sleep_id, start in self._warehouse.whoop_naps_without_sleep_events(
            account=config.account, limit=WHOOP_PRIVATE_NAPS_PER_RUN
        ):
            payload = client.sleep_events(activity_id=sleep_id)
            rows = sleep_event_rows(
                account=config.account, activity_id=sleep_id, payload=payload, synced_at=synced_at
            )
            if rows:
                self._warehouse.insert_whoop_private_sleep_events(rows)
            self._warehouse.insert_whoop_private_documents(
                [
                    document_to_row(
                        account=config.account,
                        kind="nap_sleep_events",
                        doc_key=sleep_id,
                        payload=payload,
                        collected_at=start,
                        synced_at=synced_at,
                    )
                ]
            )
            written += len(rows) + 1
        return written

    def _sync_heart_rate(self, *, config, client, identity, state, synced_at, signature=""):
        """Every hour of the account's life, at the one grain, chunk by chunk.

        Three things here are the difference between this and a naive loop, and
        each of them was a real problem first:

        * **A chunk is written before the next is fetched.** At 6s a six-hour
          chunk is 3,600 points carrying their own raw_json, and a run's budget
          is dozens of chunks; accumulating them all before one insert was
          affordable at minute grain and is not now.
        * **Each fetched slice atomically replaces ``[slice.start, slice.end)``
          in one transaction.** ``metrics-service`` phases its 6s grid to the
          request window's start, so re-fetching an overlapping recent window
          returns shifted timestamps that do not collide on the primary key.
          Deleting the whole ``[slice.start, slice.end)`` interval and inserting
          the new rows (clamped to ``[slice.start, slice.end)`` so boundary
          samples cannot leak into neighboring slices) in a single transaction
          leaves exactly one grid per slice while PostgreSQL MVCC keeps
          concurrent readers from seeing an intermediate empty state. An empty
          or failed API response skips the replace so it can never wipe stored
          readings.
        * **The floor is the account's first cycle**, not `full_sync_start`. A
          member has no heart rate before they had a WHOOP, and production spent
          real runs walking an account back months past its first cycle,
          asking for windows that cannot contain a reading.
        """
        chunk = timedelta(hours=config.heart_rate_chunk_hours)
        plan = self._plan(
            collection="heart_rate",
            state=state,
            config=config,
            now=synced_at,
            backfill_span=chunk * config.heart_rate_chunks_per_run,
            lookback=timedelta(hours=config.heart_rate_recent_hours),
            signature=signature,
            floor=self._heart_rate_floor(config),
        )
        written = 0
        for window in plan.windows:
            served: set[datetime] = set()
            for slice_ in chunk_window(window, chunk):
                payload = client.heart_rate(
                    user_id=identity.user_id,
                    start=slice_.start,
                    end=slice_.end,
                    step=WHOOP_PRIVATE_HEART_RATE_STEP_SECONDS,
                )
                rows = [
                    row
                    for row in heart_rate_samples_to_rows(
                        account=config.account,
                        payload=payload,
                        step_seconds=WHOOP_PRIVATE_HEART_RATE_STEP_SECONDS,
                        synced_at=synced_at,
                    )
                    if slice_.start <= row["sample_at"] < slice_.end
                ]
                served.update(row["sample_at"] for row in rows)
                if rows:
                    self._warehouse.replace_whoop_private_heart_rate_samples(
                        account=config.account,
                        start=slice_.start,
                        end=slice_.end,
                        rows=rows,
                    )
                    written += len(rows)
            if window.sync_type == "catch_up":
                self._record_unserved_days("heart_rate", config.account, window, served, synced_at)
        self._covered_until["heart_rate"] = plan.covered_until
        return written, plan.sync_type, plan.next_cursor

    def _sync_heart_rate_seconds(self, *, config, client, identity, state, session) -> int:
        """The seconds the strap's own series does not have, one hour at a time.

        Before the strap feed existed that is every hour, back to the first
        cycle; since then only the hours it has holes in. The two are one rule:
        an hour is due once the strap had a day to deliver it and still lacks
        any second of it. The hour ledger is the cursor, so a run that
        dies repeats at most the hour it was on.

        This is optional work behind a login everything else needs. It runs
        last, never refreshes the login, stops at the first refusal and stays
        off for ``WHOOP_PRIVATE_SECONDS_COOLDOWN``, and never fails the run: a
        database error too ends it as ``retrying``, with the hour left due.
        """
        budget = config.heart_rate_seconds_requests_per_run
        started = self._now()
        if budget <= 0:
            return 0
        if (
            str((state or {}).get("status") or "") == WHOOP_PRIVATE_STATUS_PAUSED
            and started - state_datetime(state, "updated_at") < WHOOP_PRIVATE_SECONDS_COOLDOWN
        ):
            self._logger.info("whoop_private one-second heart rate is cooling down after a refusal")
            return 0
        written = hours = 0
        status, error = WHOOP_PRIVATE_STATUS_OK, ""
        due: list[dict[str, Any]] = []
        try:
            floor = self._heart_rate_floor(config)
            if floor is None:
                return 0
            due = self._warehouse.whoop_private_heart_rate_hours_due(
                account=config.account,
                floor=floor,
                before=started - WHOOP_PRIVATE_SECONDS_STRAP_WAIT,
                limit=WHOOP_PRIVATE_SECONDS_HOURS_PER_RUN,
            )
        except Exception as failure:  # noqa: BLE001 - the regular sync already succeeded
            status, error = WHOOP_PRIVATE_STATUS_RETRYING, _describe(failure)
        tick = WHOOP_PRIVATE_TICK.total_seconds()
        next_tick = datetime.fromtimestamp((started.timestamp() // tick + 1) * tick, tz=UTC)
        deadline = next_tick - WHOOP_PRIVATE_SECONDS_TICK_MARGIN
        spent = 0
        sent_at: datetime | None = None

        def fetch(start_ms: int, end_ms: int) -> dict[int, int]:
            nonlocal spent, sent_at
            if sent_at is not None:
                since = (self._now() - sent_at).total_seconds()
                self._sleep(max(0.0, WHOOP_PRIVATE_SECONDS_REQUEST_SPACING - since))
            while (
                self._now() < deadline
                and client.requests_sent_within(WHOOP_PRIVATE_RATE_WINDOW_SECONDS)
                >= WHOOP_PRIVATE_SECONDS_BUSY_AT
            ):
                self._sleep(5.0)
            if spent >= budget or self._now() >= deadline:
                raise _OutOfBudget
            spent += 1
            sent_at = self._now()
            return client.heart_rate_grid(user_id=identity.user_id, start_ms=start_ms, end_ms=end_ms)

        for hour in due:
            hour_at = hour["hour_at"]
            start = int(hour_at.timestamp())
            readings: dict[datetime, int] = {}
            requests, complete, spent_before = 0, True, spent
            if hour["strap_seconds"] < WHOOP_PRIVATE_SECONDS_STRAP_ENOUGH:
                try:
                    series = assemble_second_series(
                        fetch,
                        start_ms=start * 1_000,
                        end_ms=(start + 3_600) * 1_000,
                        max_requests=WHOOP_PRIVATE_SECONDS_REQUESTS_PER_HOUR,
                    )
                except (_OutOfBudget, WhoopPrivateTokenExpiringError):
                    break
                except (WhoopPrivateAuthError, WhoopPrivateRateLimitedError) as refusal:
                    status, error = WHOOP_PRIVATE_STATUS_PAUSED, _describe(refusal)
                    break
                except Exception as failure:  # noqa: BLE001 - the regular sync already succeeded
                    # Judged but not proven, so it comes back in eight days. Left
                    # unjudged, one hour WHOOP cannot answer would be the first
                    # asked by every run and stop the history behind it.
                    status, error = WHOOP_PRIVATE_STATUS_RETRYING, _describe(failure)
                    series = SecondSeries(samples={}, requests=spent - spent_before, complete=False)
                requests = series.requests
                # Nothing at all for an hour WHOOP did give readings for is a
                # bad answer, not an empty hour.
                complete = series.complete and bool(series.samples or not hour["six_second_rows"])
                readings = {
                    datetime.fromtimestamp(second, tz=UTC): bpm
                    for second, bpm in whole_seconds(series.samples).items()
                    if start <= second < start + 3_600
                }
            judged_at = self._now()
            try:
                self._warehouse.store_whoop_private_heart_rate_hour(
                    hour={
                        "account": config.account,
                        "hour_at": hour_at,
                        "seconds": len(readings),
                        "strap_seconds": hour["strap_seconds"],
                        "requests": requests,
                        "complete": int(complete),
                        "fetched_at": judged_at,
                        "sync_version": sync_version_from_datetime(judged_at),
                    },
                    readings=readings,
                )
            except Exception as failure:  # noqa: BLE001 - nothing of the hour was stored; it stays due
                status, error = WHOOP_PRIVATE_STATUS_RETRYING, _describe(failure)
                break
            written += len(readings)
            hours += 1
            if error:
                break
        if error:
            error = truncate_error(self._redact(error, session))
            self._logger.warning("whoop_private one-second heart rate stopped: %s", error)
        self._logger.info(
            "whoop_private one-second heart rate: %s hours, %s seconds, %s requests", hours, written, spent
        )
        try:
            self._insert_state(
                account=config.account,
                collection=WHOOP_PRIVATE_SECONDS_COLLECTION,
                watermark_updated_at=EPOCH_UTC,
                last_sync_type="by_hour",
                status=status,
                error=error,
                updated_at=self._now(),
            )
        except Exception as failure:  # noqa: BLE001 - e.g. the connection that failed above is gone
            self._logger.warning(
                "whoop_private one-second heart rate state not recorded: %s",
                truncate_error(self._redact(_describe(failure), session)),
            )
        return written

    def _heart_rate_floor(self, config: WhoopPrivateConfig) -> datetime | None:
        """The account's first cycle day, or None to keep the configured floor.

        Cycles sync first, so on a fresh database this floor tightens as the
        cycle backfill walks back -- and because the cursor is stored where it
        stopped, a heart-rate walk that declared itself complete against a
        too-recent floor simply resumes once the real one appears.
        """
        earliest = _call_supported(
            self._warehouse.whoop_private_earliest_cycle_day, account=config.account
        )
        if earliest is None:
            return None
        return datetime(earliest.year, earliest.month, earliest.day, tzinfo=UTC)

    def _sync_journal(self, *, config, client, identity, state, synced_at, signature=""):
        plan = self._plan(
            collection="journal",
            state=state,
            config=config,
            now=synced_at,
            backfill_span=timedelta(days=config.journal_days_per_run),
            lookback=timedelta(days=1),
            signature=signature,
        )
        offset = parse_timezone_offset(identity.timezone_offset)
        catch_up = [window for window in plan.windows if window.sync_type == "catch_up"]
        regular = [window for window in plan.windows if window.sync_type != "catch_up"]
        days = _unique(
            [
                *local_days(regular, offset)[: config.journal_days_per_run + 1],
                *local_days(catch_up, offset),
            ]
        )
        rows: list[dict[str, Any]] = []
        for day in days:
            payload = client.journal_entries(day=day)
            rows.extend(
                journal_entries_to_rows(
                    account=config.account, day=day, payload=payload, synced_at=synced_at
                )
            )
        if rows:
            self._warehouse.insert_whoop_private_journal_entries(rows)
        self._covered_until["journal"] = plan.covered_until
        return len(rows), plan.sync_type, plan.next_cursor

    def _sync_sports(self, *, config, client, identity, state, synced_at, signature=""):
        rows = sports_to_rows(
            account=config.account,
            payload=client.sports_catalog(country_code=config.sports_country_code),
            synced_at=synced_at,
        )
        if rows:
            self._warehouse.insert_whoop_private_sports(rows)
        return len(rows), "snapshot", synced_at

    #: Document kinds keyed by a local day and backfilled. The account
    #: snapshots (``health_tab``, ``strength_prs``, ``behavior_impact_summary``,
    #: ``heart_rate_zones``, ``coach_context``) are taken from the run's own date
    #: because WHOOP serves no past copy of them, ``trend`` is keyed by month
    #: and has its own backfill (``_trend_backfill``), and the per-workout and
    #: per-nap kinds are keyed by activity, so none of them are here.
    DAY_DOCUMENT_KINDS = (
        "stress",
        "sleep_deep_dive",
        "strain_deep_dive",
        "behavior_impact",
        # Each vital against the member's own baseline band ("RHR 58, within
        # 57 - 62"); the band is the part no other table carries. ~9 KB a day.
        "health_monitor",
    )

    #: The historic backfill walks all of them. These are not cheap -- measured
    #: against the live API on 2026-08-23, a recent `stress` day is ~1.7 MB and
    #: `sleep_deep_dive` ~935 KB, against ~5 KB for `strain_deep_dive` and 326
    #: BYTES for `behavior_impact` -- so a full walk is a few hundred MB of
    #: jsonb. That is a deliberate trade: storage is recoverable, an unpulled
    #: history is not, and the per-run budget below is the dial to turn down if
    #: it ever needs turning down.
    BACKFILL_DOCUMENT_KINDS = DAY_DOCUMENT_KINDS

    def _day_document(self, *, client, kind: str, day: str):
        return {
            "stress": lambda: client.stress(day=day),
            "sleep_deep_dive": lambda: client.sleep_deep_dive(day=day),
            "strain_deep_dive": lambda: client.strain_deep_dive(day=day),
            "behavior_impact": lambda: client.behavior_impact(day=day),
            "health_monitor": lambda: client.health_monitor(day=day),
        }[kind]()

    def _document_backfill_days(
        self, *, config, warehouse, recent: list[str], today: date, offset: timedelta
    ) -> tuple[list[str], set[tuple[str, str]]]:
        """Historic days still missing a settled document, newest first and bounded.

        The documents table is the cursor: a day is skipped once it is stored,
        so an interrupted backfill resumes with no watermark to repair, and a
        day WHOOP has no data for is stored once (empty) and never re-asked.
        Stored means settled: last fetched no earlier than the day's final turn
        in the recent window. An outage freezes the days that were still in
        that window half-finished, and each of those is read once more. If
        that read comes back empty, the warehouse keeps the stored document
        under the new fetch time, so the day is settled all the same.
        """
        budget = max(0, config.documents_backfill_days_per_run)
        if budget == 0:
            return [], set()
        floor = warehouse.whoop_private_earliest_cycle_day(account=config.account)
        if floor is None:
            # Cycles sync first and had nothing, so there is no floor. Not a
            # reason to guess one.
            return [], set()
        settles_after = timedelta(days=len(recent) - 1)
        settled = {
            (kind, day)
            for kind in self.BACKFILL_DOCUMENT_KINDS
            for day, fetched_at in warehouse.whoop_private_document_collected_at(
                account=config.account, kind=kind
            ).items()
            if local_day(fetched_at, offset) >= _date(day) + settles_after
        }
        recent_days = set(recent)
        wanted: list[str] = []
        day = today - timedelta(days=1)
        while day >= floor and len(wanted) < budget:
            key = day.isoformat()
            if key not in recent_days and not all(
                (kind, key) in settled for kind in self.BACKFILL_DOCUMENT_KINDS
            ):
                wanted.append(key)
            day -= timedelta(days=1)
        return wanted, settled

    #: Per-workout document kinds, each asked once per workout and swept by the
    #: same rule: ``cardio_details`` is the GPS route, ``strength_workout`` the
    #: Strength Trainer log (exercises, sets, reps, weight). Every workout is
    #: asked for both, because WHOOP lets a strength log be linked to a cardio
    #: workout, so the sport does not say which ones carry one. A workout with
    #: nothing to show answers an empty route or a 404, stored as ``{}`` so it
    #: is never re-asked.
    WORKOUT_DOCUMENT_KINDS = ("cardio_details", "strength_workout")

    def _workout_document(self, *, client, kind: str, activity_id: str) -> Any:
        if kind == "cardio_details":
            return client.cardio_details(activity_id=activity_id)
        payload = client.strength_workout(activity_id=activity_id)
        return {} if payload is None else payload

    def _workout_document_targets(self, *, config, kind: str) -> list[tuple[str, datetime]]:
        """Which workouts to ask for a per-workout document of ``kind`` this run.

        The workouts this run just pulled come first, newest first, because an
        in-progress or edited workout's route changes. What is left of the
        budget goes to stored workouts that have no document at all -- the
        documents table is the cursor, exactly as for the day-keyed kinds --
        so a workout that landed late, after it had fallen out of the run's
        window, is picked up on a later run instead of never.
        """
        budget = max(0, config.max_workout_requests)
        targets: list[tuple[str, datetime]] = []
        seen: set[str] = set()
        for activity_id, start, _end in self._workout_windows:
            if len(targets) >= budget:
                break
            if activity_id in seen:
                continue
            seen.add(activity_id)
            targets.append((activity_id, start))
        remaining = budget - len(targets)
        if remaining > 0:
            for activity_id, start in self._warehouse.whoop_private_workouts_without_document(
                account=config.account, kind=kind, limit=remaining + len(seen)
            ):
                if len(targets) >= budget:
                    break
                if activity_id in seen:
                    continue
                seen.add(activity_id)
                targets.append((activity_id, start))
        return targets

    def _sync_documents(self, *, config, client, identity, state, synced_at, signature=""):
        offset = parse_timezone_offset(identity.timezone_offset)
        today = local_day(synced_at, offset)
        recent = [
            (today - timedelta(days=index)).isoformat()
            for index in range(max(1, config.documents_lookback_days))
        ]
        account = config.account
        rows: list[dict[str, Any]] = []

        # Trends, the Health tab and the Strength Trainer PRs are snapshots of
        # account state rather than a day. Until 2026-10-14 one row per kind
        # was overwritten every run, so a VO2 max older than the six-month
        # chart was lost. Now the Health tab and PRs are kept once per local
        # day, and each trend once per local MONTH (``<metric>:<YYYY-MM>``):
        # a trend payload is ~130 KB and already carries six months of points,
        # so a monthly copy loses nothing and keeps marts_health.trend_points
        # cheap to read.
        for metric in config.trend_metrics:
            rows.append(
                document_to_row(
                    account=account,
                    kind="trend",
                    doc_key=f"{metric}:{recent[0][:7]}",
                    payload=client.trend(metric=metric, end_date=recent[0]),
                    collected_at=synced_at,
                    synced_at=synced_at,
                )
            )
        rows.append(
            document_to_row(
                account=account,
                kind="health_tab",
                doc_key=recent[0],
                payload=client.health_tab(),
                collected_at=synced_at,
                synced_at=synced_at,
            )
        )
        rows.append(
            document_to_row(
                account=account,
                kind="strength_prs",
                doc_key=recent[0],
                payload=client.strength_prs(),
                collected_at=synced_at,
                synced_at=synced_at,
            )
        )
        backfill, settled = self._document_backfill_days(
            config=config, warehouse=self._warehouse, recent=recent, today=today, offset=offset
        )
        if backfill:
            self._logger.info(
                "whoop_private documents: refreshing %d recent day(s) and backfilling %d "
                "historic day(s) from %s",
                len(recent),
                len(backfill),
                backfill[-1],
            )
        recent_days = set(recent)
        written = 0
        for day in [*recent, *backfill]:
            # Flushed per day rather than accumulated: a `stress` day alone is
            # ~1.7 MB, so a 20-day run would otherwise hold tens of MB of
            # payload in memory before the first insert.
            day_rows: list[dict[str, Any]] = []
            for kind in self.DAY_DOCUMENT_KINDS:
                # A recent day is always refreshed -- an in-progress day still
                # changes. A historic day fetches only what it is missing, so a
                # half-filled day does not spend the run's budget restating
                # itself.
                if day not in recent_days and (kind, day) in settled:
                    continue
                day_rows.append(
                    document_to_row(
                        account=account,
                        kind=kind,
                        doc_key=day,
                        payload=self._day_document(client=client, kind=kind, day=day),
                        collected_at=parse_rfc3339(f"{day}T00:00:00Z"),
                        synced_at=synced_at,
                    )
                )
            if day_rows:
                self._warehouse.insert_whoop_private_documents(day_rows)
                written += len(day_rows)
        for kind in self.WORKOUT_DOCUMENT_KINDS:
            for activity_id, start in self._workout_document_targets(config=config, kind=kind):
                rows.append(
                    document_to_row(
                        account=account,
                        kind=kind,
                        doc_key=activity_id,
                        payload=self._workout_document(client=client, kind=kind, activity_id=activity_id),
                        collected_at=start,
                        synced_at=synced_at,
                    )
                )
        if rows:
            self._warehouse.insert_whoop_private_documents(rows)
            written += len(rows)
        # Last, and each stored on its own, so an endpoint WHOOP retires costs
        # none of the documents above. The snapshots go before the old charts,
        # because a missed snapshot is gone and a missed chart is asked for again.
        for kind, fetch in (
            ("behavior_impact_summary", client.behavior_impact_summary),
            ("heart_rate_zones", client.heart_rate_zones),
            ("coach_context", client.coach_context),
        ):
            self._warehouse.insert_whoop_private_documents(
                [
                    document_to_row(
                        account=account,
                        kind=kind,
                        doc_key=recent[0],
                        payload=fetch(),
                        collected_at=synced_at,
                        synced_at=synced_at,
                    )
                ]
            )
            written += 1
        for metric, month in self._trend_backfill(config=config, today=today):
            end = last_day_of_month(month)
            self._warehouse.insert_whoop_private_documents(
                [
                    document_to_row(
                        account=account,
                        kind="trend",
                        doc_key=f"{metric}:{month}",
                        payload=client.trend(metric=metric, end_date=end.isoformat()),
                        # The chart's own date, not the fetch's:
                        # marts_health.trend_points infers years from it.
                        collected_at=datetime(end.year, end.month, end.day, 12, tzinfo=UTC),
                        synced_at=synced_at,
                    )
                ]
            )
            written += 1
        return written, "snapshot", synced_at

    def _trend_backfill(self, *, config, today: date) -> list[tuple[str, str]]:
        """One older monthly chart per metric, until the charts reach the first cycle.

        WHOOP serves a chart as of any past date, but only the current month's
        was asked for, so everything older than the first stored chart's six
        months was missing. The documents table is the cursor: each run steps
        back from the oldest month stored, and a chart is asked for once.
        """
        floor = self._warehouse.whoop_private_earliest_cycle_day(account=config.account)
        if floor is None:
            return []
        current = today.isoformat()[:7]
        oldest = dict.fromkeys(config.trend_metrics, current)
        for key in self._warehouse.whoop_private_document_collected_at(account=config.account, kind="trend"):
            metric, _, month = key.partition(":")
            if metric in oldest and re.fullmatch(r"\d{4}-\d{2}", month):
                oldest[metric] = min(oldest[metric], month)
        steps = [
            (metric, months_before(month, WHOOP_PRIVATE_TREND_STEP_MONTHS)) for metric, month in oldest.items()
        ]
        # A chart that starts at or before the first cycle's month is the last one.
        return [(metric, month) for metric, month in steps if month > floor.isoformat()[:7]]

    def _sync_healthspan(self, *, config, client, identity, state, synced_at, signature=""):
        """The current Healthspan week, then history weeks never stored, newest first.

        Each week's payload names the week before it (``previous_date_time``),
        so the walk follows WHOOP's own chain rather than assuming weeks start
        on Sunday -- the first one, the week calibration ended, did not. The
        weeks table is the cursor: a stored week is stepped over using the
        chain recorded in its own row.
        """
        account = config.account
        offset = parse_timezone_offset(identity.timezone_offset)
        today = local_day(synced_at, offset)
        stored_chain = self._warehouse.whoop_private_healthspan_chain(account=account)
        written = 0

        def fetch(day: str) -> HealthspanWeek:
            nonlocal written
            payload = client.healthspan(day=day)
            week = parse_healthspan(account=account, requested_day=day, payload=payload, synced_at=synced_at)
            self._warehouse.insert_whoop_private_documents(
                [
                    document_to_row(
                        account=account,
                        kind="healthspan",
                        doc_key=week.week_start.isoformat(),
                        payload=payload,
                        collected_at=datetime.combine(week.week_start, datetime.min.time(), tzinfo=UTC),
                        synced_at=synced_at,
                    )
                ]
            )
            self._warehouse.insert_whoop_private_healthspan_weeks([week.week_row])
            self._warehouse.insert_whoop_private_healthspan_contributors(week.contributor_rows)
            written += 1 + len(week.contributor_rows)
            return week

        current = fetch(today.isoformat())
        documents = [
            document_to_row(
                account=account,
                kind="healthspan_bloodwork_insights",
                doc_key=pillar,
                payload=client.healthspan_bloodwork_insights(pillar=pillar),
                collected_at=synced_at,
                synced_at=synced_at,
            )
            for pillar in WHOOP_PRIVATE_HEALTHSPAN_PILLARS
        ]
        documents.append(
            document_to_row(
                account=account,
                kind="achievements",
                doc_key=f"HEALTHSPAN:{today.isoformat()}",
                payload=client.achievements_hub(tab="HEALTHSPAN"),
                collected_at=synced_at,
                synced_at=synced_at,
            )
        )
        documents.append(
            document_to_row(
                account=account,
                kind="weekly_plan",
                doc_key=today.isoformat(),
                payload=client.weekly_plan(),
                collected_at=synced_at,
                synced_at=synced_at,
            )
        )
        self._warehouse.insert_whoop_private_documents(documents)
        written += len(documents)

        budget = WHOOP_PRIVATE_HEALTHSPAN_WEEKS_PER_RUN
        cursor = current.previous_week_start
        visited: set[date] = {current.week_start}
        while cursor is not None and cursor not in visited:
            visited.add(cursor)
            if cursor in stored_chain:
                cursor = stored_chain[cursor]
                continue
            if budget <= 0:
                break
            budget -= 1
            cursor = fetch(cursor.isoformat()).previous_week_start
        return written, "snapshot", synced_at

    def _sync_labs(self, *, config, client, identity, state, synced_at, signature=""):
        """Every Advanced Labs test, biomarker by biomarker, at most once a day.

        The ``advanced_labs_tests`` document is the once-a-day cursor and is
        written LAST, so a pass that dies halfway is retried on the next run.
        """
        account = config.account
        last_synced = self._warehouse.whoop_private_document_collected_at(
            account=account, kind="advanced_labs_tests"
        ).get("current")
        if (
            last_synced is not None
            and stored_signature(state) == signature
            and synced_at - last_synced < WHOOP_PRIVATE_LABS_REFRESH
        ):
            return 0, "skipped", self._cycles_watermark(state, synced_at)

        def doc(kind: str, key: str, payload: Any) -> dict[str, Any]:
            return document_to_row(
                account=account, kind=kind, doc_key=key, payload=payload, collected_at=synced_at, synced_at=synced_at
            )

        history = client.advanced_labs_test_history()
        documents = [
            doc("advanced_labs", "current", client.advanced_labs_home()),
            doc("advanced_labs_summary", "current", client.advanced_labs_biomarkers_summary()),
        ]
        rows: list[dict[str, Any]] = []
        details: dict[str, Any] = {}
        for test_id in lab_test_ids(history):
            record = client.biomarker_test(test_id=test_id) or {}
            page = client.advanced_labs_test(test_id=test_id)
            for biomarker in lab_test_biomarkers(page):
                biomarker_id = str(biomarker.get("id") or "")
                if biomarker_id and biomarker_id not in details:
                    details[biomarker_id] = client.advanced_labs_biomarker(biomarker_id=biomarker_id)
                    recordings = client.advanced_labs_biomarker_recordings(biomarker_id=biomarker_id)
                    documents.append(
                        doc(
                            "advanced_labs_biomarker",
                            biomarker_id,
                            {"detail": details[biomarker_id], "recordings": recordings},
                        )
                    )
            documents.append(doc("advanced_labs_test", test_id, {"record": record, "results": page}))
            rows.extend(
                lab_result_rows(
                    account=account,
                    test_id=test_id,
                    test_record=record,
                    test_payload=page,
                    biomarker_details=details,
                    synced_at=synced_at,
                )
            )
        self._warehouse.insert_whoop_private_documents(documents)
        if rows:
            self._warehouse.insert_whoop_private_lab_results(rows)
        self._warehouse.insert_whoop_private_documents([doc("advanced_labs_tests", "current", history)])
        return len(documents) + 1 + len(rows), "snapshot", synced_at

    def _sync_coach(self, *, config, client, identity, state, synced_at, signature=""):
        """WHOOP Coach chat history: recent conversations re-read, the rest walked once."""
        account = config.account
        offset = parse_timezone_offset(identity.timezone_offset)
        today = local_day(synced_at, offset)
        pages: list[Any] = []
        seen: set[str] = set()
        token: str | None = None
        for _ in range(WHOOP_PRIVATE_COACH_MAX_PAGES):
            page = client.coach_conversations(next_token=token)
            pages.append(page)
            ids = {
                str(conversation.get("id") or "")
                for group in (page or {}).get("chat_history") or []
                for conversation in group.get("conversations") or []
            }
            fresh = ids - seen
            seen |= ids
            token = (page or {}).get("next_token")
            if not token or not fresh:
                break
        refs = coach_conversation_refs(pages, today=today, offset=offset)
        stored = self._warehouse.whoop_private_coach_conversation_ids(account=account)
        # Messages carry no time, so the list is the only dating source. Every
        # stored conversation is re-dated from it each run: one that is past
        # the recent few is never re-read, and a wrong date (or a title the
        # app later gave an untitled chat) would otherwise stay forever.
        self._warehouse.redate_whoop_private_coach_conversations(
            account=account, refs=[ref for ref in refs if ref.conversation_id in stored], synced_at=synced_at
        )
        recent = refs[:WHOOP_PRIVATE_COACH_RECENT_CONVERSATIONS]
        missing = [
            ref for ref in refs[WHOOP_PRIVATE_COACH_RECENT_CONVERSATIONS:] if ref.conversation_id not in stored
        ]
        targets = (recent + missing)[: max(WHOOP_PRIVATE_COACH_CONVERSATIONS_PER_RUN, len(recent))]
        written = 0
        for ref in targets:
            rows = coach_message_rows(
                account=account,
                ref=ref,
                payload=client.coach_conversation(conversation_id=ref.conversation_id),
                synced_at=synced_at,
            )
            if rows:
                self._warehouse.insert_whoop_private_coach_messages(rows)
                written += len(rows)
        return written, "snapshot", synced_at

    # -- plumbing ------------------------------------------------------

    def _record_unserved_days(
        self, kind: str, account: str, window: SyncWindow, served_at: Iterable[datetime], synced_at: datetime
    ) -> None:
        """Say which UTC days of a catch-up step WHOOP answered with nothing.

        A step is read once, so this is the only record that the day was asked
        for, and the health check stops reporting such a day as a gap. The day
        the step ends in is the next step's to judge, once all of it is read. A
        day whose earlier hours are stored is present, whatever is recorded.
        """
        served = {moment.astimezone(UTC).date() for moment in served_at}
        last_day = window.end.astimezone(UTC).date()
        asked = {date.fromisoformat(day) for day in local_days([window], timedelta(0))} - {last_day}
        if asked - served:
            self._warehouse.record_whoop_private_unserved_days(
                account=account, kind=kind, days=sorted(asked - served), asked_at=synced_at
            )

    def _plan(
        self,
        *,
        collection: str,
        state,
        config: WhoopPrivateConfig,
        now: datetime,
        backfill_span,
        lookback,
        signature: str = "",
        floor: datetime | None = None,
    ) -> SyncPlan:
        configured_floor = parse_rfc3339(config.full_sync_start)
        if configured_floor <= EPOCH_UTC:
            configured_floor = now - timedelta(days=3650)
        # A collection's own floor may only tighten the configured one: it is
        # there to stop a walk early, never to reach back past what was asked
        # for.
        if floor is not None and floor > configured_floor:
            configured_floor = floor
        if config.force_full_sync or stored_signature(state) != signature:
            # A different signature means the stored rows were produced by a
            # different question. Resuming the cursor would leave every one of
            # them at the old answer forever.
            cursor = EPOCH_UTC
        else:
            cursor = state_datetime(state, "watermark_updated_at")
        plan = plan_windows(
            cursor=cursor,
            now=now,
            floor=configured_floor,
            backfill_span=backfill_span,
            lookback=lookback,
            covered_until=self._covered_until[collection],
        )
        for window in plan.windows:
            if window.sync_type == "catch_up":
                self._logger.info(
                    "whoop_private %s: catching up %s..%s, last covered %s",
                    collection,
                    window.start,
                    window.end,
                    self._covered_until[collection],
                )
        return plan

    def _cycles_watermark(self, state, synced_at: datetime) -> datetime:
        watermark = state_datetime(state, "watermark_updated_at")
        return watermark if watermark > EPOCH_UTC else synced_at

    def _load_session(self, config: WhoopPrivateConfig) -> WhoopPrivateSession | None:
        row = _call_supported(
            self._warehouse.load_whoop_private_session,
            account=config.account,
            session_key=config.session_key,
        )
        return session_from_row(row, account=config.account)

    def _build_client(self, config: WhoopPrivateConfig, session: WhoopPrivateSession):
        if self._client_factory is not None:
            return self._client_factory(config, session)
        # The refresh token rotates on EVERY refresh, so the compare-and-swap
        # witness has to be the token this client last held, not the one the
        # run started with.
        held = {"refresh_token": session.refresh_token}

        def on_session_rotated(rotated: WhoopPrivateSession) -> None:
            _call_supported(
                self._warehouse.rotate_whoop_private_session,
                account=config.account,
                session_key=config.session_key,
                expected_refresh_token=held["refresh_token"],
                expected_refresh_token_sha256=whoop_private_credential_sha256(held["refresh_token"]),
                access_token=rotated.access_token,
                refresh_token=rotated.refresh_token,
                access_expires_at=rotated.access_expires_at,
                refresh_expires_at=rotated.refresh_expires_at,
                refresh_token_sha256=whoop_private_credential_sha256(rotated.refresh_token),
                updated_at=self._now(),
            )
            if self._early_refusal_stands and rotated.refresh_token == held["refresh_token"]:
                # The refusal is filed under this same token, and is no longer true.
                self._record_early_refresh(
                    rotated.refresh_token, WHOOP_PRIVATE_STATUS_OK, outcome="same_refresh_token"
                )
            self._early_refusal_stands = False
            changed = rotated.refresh_token != held["refresh_token"]
            held["refresh_token"] = rotated.refresh_token
            self._credential_sha256 = whoop_private_rejection_fingerprint(rotated.refresh_token)
            self._record_renewal(
                WHOOP_PRIVATE_LAST_RENEWAL,
                rotated.refresh_token,
                WHOOP_PRIVATE_STATUS_OK,
                outcome="new_refresh_token" if changed else "same_refresh_token",
            )

        kwargs: dict[str, Any] = {}
        if self._http_factory is not None:
            kwargs["http"] = self._http_factory()
        return WhoopPrivateClient(
            session=session,
            base_url=config.base_url,
            timeout=float(config.request_timeout_seconds),
            now=self._now,
            on_session_rotated=on_session_rotated,
            **kwargs,
        )

    def _refresh_early(self, client, session: WhoopPrivateSession) -> WhoopPrivateSession:
        """Spend a newly published login's one early refresh; return the session to go on with.

        Whatever WHOOP answers, the run goes on: the access token is still good.
        """

        def record(status: str, *, outcome: str = "early_refresh", error: str = "") -> None:
            self._record_early_refresh(session.refresh_token, status, outcome=outcome, error=error)

        record(WHOOP_PRIVATE_EARLY_REFRESH_STARTED)
        try:
            rotated = client.refresh()
        except WhoopPrivateRefreshRefusedError as error:
            reason = f"refused while fresh: {error.refusal}"
            record(WHOOP_PRIVATE_EARLY_REFRESH_REFUSED, error=with_login_facts(reason, session.access_token))
            self._early_refusal_stands = True
            self._logger.warning(
                "WHOOP private early refresh %s; syncing on with the access token, which is good until %s",
                reason,
                session.access_expires_at,
            )
            return client.session
        except Exception as error:  # noqa: BLE001 - no answer is not a refusal
            if client.session.access_token != session.access_token:
                # WHOOP answered and storing the new pair failed: fail loudly.
                raise
            reason = redact_private(_describe(error), session)
            record(WHOOP_PRIVATE_EARLY_REFRESH_UNANSWERED, error=with_login_facts(reason, session.access_token))
            self._logger.warning("WHOOP private early refresh got no usable answer: %s", reason)
            return session
        changed = rotated.refresh_token != session.refresh_token
        record(WHOOP_PRIVATE_STATUS_OK, outcome="new_refresh_token" if changed else "same_refresh_token")
        self._logger.info(
            "WHOOP private early refresh worked; new refresh token (fingerprint changed): %s",
            "yes" if changed else "no",
        )
        return rotated

    def _record_early_refresh(self, refresh_token: str, status: str, *, outcome: str, error: str = "") -> None:
        _, collection = early_refresh_key(refresh_token)
        self._record_renewal(collection, refresh_token, status, outcome=outcome, error=error)

    def _record_renewal(
        self, collection: str, refresh_token: str, status: str, *, outcome: str, error: str = ""
    ) -> None:
        self._insert_state(
            account=WHOOP_PRIVATE_EARLY_REFRESH_ACCOUNT,
            collection=collection,
            watermark_updated_at=EPOCH_UTC,
            last_sync_type=outcome,
            status=status,
            error=truncate_error(error),
            updated_at=self._now(),
            credential_sha256=whoop_private_credential_sha256(refresh_token),
            collection_signature=RENEWAL_REQUEST_FORM,
        )

    def _insert_state(self, **row) -> None:
        row.setdefault("credential_sha256", self._credential_sha256)
        row.setdefault("covered_until", self._covered_until.get(row["collection"], EPOCH_UTC))
        _call_supported(self._warehouse.insert_whoop_private_sync_state, **row)

    def _record_all(self, *, account, state_by_key, status, error, updated_at) -> None:
        for collection in WHOOP_PRIVATE_COLLECTIONS:
            state = state_by_key.get((account, collection))
            self._insert_state(
                account=account,
                collection=collection,
                watermark_updated_at=state_datetime(state, "watermark_updated_at"),
                last_sync_type=str((state or {}).get("last_sync_type", "unknown")),
                status=status,
                error=truncate_error(error),
                updated_at=updated_at,
                collection_signature=stored_signature(state),
            )

    def _fail_action_required(self, *, account, state_by_key, reason, updated_at) -> None:
        self._record_all(
            account=account,
            state_by_key=state_by_key,
            status=WHOOP_PRIVATE_STATUS_ACTION_REQUIRED,
            error=reason,
            updated_at=updated_at,
        )
        self._logger.warning(reason)
        raise WhoopPrivateActionRequiredError(reason)

    def _skipped(self, account: str, reason: str, *, record_state: bool = True) -> WhoopPrivateSyncSummary:
        return WhoopPrivateSyncSummary(
            account=account,
            sync_type="skipped",
            records_written=0,
            action_required=record_state,
            skipped_reason=reason,
        )

    @staticmethod
    def _redact(message: str, session: WhoopPrivateSession | None) -> str:
        if session is None:
            return message
        redacted = message
        for secret in (session.access_token, session.refresh_token):
            if secret:
                redacted = redacted.replace(secret, "[redacted]")
        return redacted


# ------------------------------------------------------------------ helpers --


def _describe(error: Exception) -> str:
    """The error's text, or its type when it has none: an empty ``error`` reads as success."""
    return str(error) or type(error).__name__


def _call_supported(method: Callable[..., Any], **kwargs: Any) -> Any:
    """Call ``method`` with only the keywords it declares.

    The warehouse side of this source is owned by ``postgres.py``; the exact
    spelling of a compare-and-swap witness (token vs. fingerprint) and of the
    optional ``session_key`` belongs to the schema, not to the sync. Sending
    everything we know and letting the store take what it declares keeps the
    two from having to agree on optional arguments.
    """
    try:
        signature = inspect.signature(method)
    except (TypeError, ValueError):
        return method(**kwargs)
    parameters = list(signature.parameters.values())
    if any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters):
        return method(**kwargs)
    accepted = {
        parameter.name
        for parameter in parameters
        if parameter.kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }
    return method(**{name: value for name, value in kwargs.items() if name in accepted})


def _records(payload: Any, *, keys: Sequence[str] = ("records",)) -> list[Mapping[str, Any]]:
    if isinstance(payload, Mapping):
        for key in keys:
            value = payload.get(key)
            if isinstance(value, list):
                return [item for item in value if isinstance(item, Mapping)]
        return []
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, Mapping)]
    return []


def _metric_values(payload: Any) -> list[Mapping[str, Any]]:
    if isinstance(payload, Mapping):
        values = payload.get("values")
        if isinstance(values, list):
            return [item for item in values if isinstance(item, Mapping)]
    return []


def _sequence(value: Any) -> list[Mapping[str, Any]]:
    return [item for item in value if isinstance(item, Mapping)] if isinstance(value, list) else []


def _unique(values: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(value for value in values if value))


def _epoch_millis(value: Any) -> datetime:
    try:
        return datetime.fromtimestamp(int(value) / 1000, tz=UTC)
    except (TypeError, ValueError, OSError, OverflowError):
        return EPOCH_UTC


def _answer_text(entry: Mapping[str, Any]) -> str:
    for key in ("answer", "answered_value", "value", "response", "answer_text"):
        if key in entry and entry[key] is not None:
            value = entry[key]
            if isinstance(value, (Mapping, list)):
                return json.dumps(value, sort_keys=True, default=str)
            if isinstance(value, bool):
                return "true" if value else "false"
            return str(value)
    return ""


def _date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(_text(value)[:10])
    except ValueError:
        return EPOCH_DATE


def _mapping(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _int(value: Any) -> int:
    if value in (None, ""):
        return 0
    try:
        return int(value)
    except (TypeError, ValueError):
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return 0


def _float(value: Any) -> float:
    if value in (None, ""):
        return 0.0
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _bool_int(value: Any) -> int:
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, str):
        return 1 if value.strip().lower() in {"1", "true", "yes", "y", "on"} else 0
    return 1 if value else 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Sync the WHOOP private (app) API into the personal data warehouse."
    )
    parser.add_argument(
        "--force-full",
        action="store_true",
        help="Restart every collection's backfill from the newest end (bounded per run as usual).",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = load_settings(require_gmail=False, require_whoop_private=True)
    if args.force_full and settings.whoop_private is not None:
        from dataclasses import replace

        settings = replace(settings, whoop_private=replace(settings.whoop_private, force_full_sync=True))
    warehouse = warehouse_from_settings(settings)
    summaries = WhoopPrivateSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logging.getLogger("personal_data_warehouse.whoop_private_sync"),
    ).sync_all()
    print(
        json.dumps(
            [public_whoop_private_sync_summary(summary) for summary in summaries],
            sort_keys=True,
            default=str,
        )
    )


if __name__ == "__main__":
    main()
