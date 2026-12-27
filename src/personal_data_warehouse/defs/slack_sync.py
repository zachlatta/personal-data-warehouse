from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
import os

from dagster import (
    DefaultScheduleStatus,
    Definitions,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
    define_asset_job,
    definitions,
    schedule,
)

from personal_data_warehouse.build_info import build_metadata
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.schedule_guards import skip_if_job_active
from personal_data_warehouse.slack_sync import (
    SLACK_FRESHNESS_DUE_INTERVALS,
    SLACK_FRESHNESS_WARM_WINDOW,
    SLACK_IM_FRESHNESS_WINDOW,
    SLACK_CONVERSATION_LIST_COMPLETE,
    SLACK_CONVERSATION_LIST_STATE_TYPE,
    SLACK_COVERAGE_STAGE_STATE_TYPE,
    SLACK_HISTORY_START_RETRY_INTERVAL,
    SlackSessionApiClient,
    SlackSessionFallbackClient,
    SlackSyncRunner,
    SlackSyncSummary,
    SlackWebApiClient,
)
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.timeline_fast_lane import land_sources_on_timeline
from personal_data_warehouse.warehouse import warehouse_from_settings

SLACK_SYNC_POSTGRES_LOCK_ID = 7_403_111_837
# The freshness stage gets its OWN lock, and that is the point.
#
# Every Slack stage used to serialize on one lock with a non-blocking try, so
# the stage that decides how fast a DM reaches the warehouse competed with the
# slow sweeps (coverage, threads backfill, metadata) and simply forfeited its
# turn whenever one was running. Measured 2026-08-26: freshness executed 84 of
# 225 ticks in 24h -- 63% were `skipped_due_to_lock` no-ops, every one of them
# reporting SUCCESS -- with gaps of p50 15 min, p90 30 min and max 160 min
# between real executions. DM ingest latency was p50 13.4 min but p95 10.3
# DAYS, and 13.6% of DMs arrived more than a day late.
#
# Freshness is the stage a waiting person feels, so it must never queue behind
# sweeps that take minutes; the sweeps still serialize against each other on
# the original lock. (It was split out while a client.counts change feed bounded
# it to the conversations that moved; since 2026-10-01 it polls on a schedule
# and its budget is the rate limiter's, not the lock's.)
# Deliberately clear of the 7_403_111_83x-85x block: several ids in it are
# written as `<OTHER>_LOCK_ID + 1`, so the next free-looking literal is not
# free. `tests/test_sync_locks.py::test_advisory_lock_ids_are_unique` resolves
# those expressions and caught this twice while picking this number - first
# against calendar sync, then against an alice-voice derived id.
SLACK_FRESHNESS_POSTGRES_LOCK_ID = 7_403_111_920

# The public sweep gets its own lane for the same reason freshness did: it is
# the stage with ~13k conversations to walk, and on the shared lock it would
# take whatever is left after threads, thread-backfill, read-state, coverage,
# metadata and members -- the stages whose candidate sets are hundreds, not
# thousands. Rate limiting is per token and enforced by the runner's own budget,
# so a second lane splits the same ceiling rather than raising it.
SLACK_PUBLIC_SWEEP_POSTGRES_LOCK_ID = 7_403_111_921


def _rate_limit_budget_seconds() -> int:
    return _int_env("SLACK_ASSET_RATE_LIMIT_BUDGET_SECONDS", 120)


def _user_sync_lock_wait_seconds() -> int:
    # The full-workspace users.list refresh holds the shared Slack lock for a
    # long time (a large directory can take hours), so it must wait for the lock
    # to free rather than racing the high-frequency message stages and failing.
    # The wait comfortably exceeds the longest message-stage hold, so a timeout
    # here means a stage is genuinely stuck and the run should surface a failure.
    return _int_env("SLACK_USER_SYNC_LOCK_WAIT_SECONDS", 1800)


#: The ops.slack_sync_state row the retired client.counts change feed wrote its
#: verdict to. client.counts answered team_is_restricted to a fresh, valid
#: session on 2026-10-01 and the feed was removed in favour of polling; its last
#: verdict (action_required) would otherwise read the Slack pipeline as
#: attention forever. Deleted by primary key on each freshness pass.
RETIRED_SLACK_CHANGE_FEED_STATE_KEY = ("", "change_feed", "client.counts")


def _session_client_factory(*, settings, warehouse, logger):
    """Poll with Zach's pasted Slack session when one is published.

    His choice on 2026-10-01: the session is rate-limited far less than the
    workspace OAuth token, whose ~39 conversations.history calls a minute could
    not keep ~6,700 conversations current. A session Slack refuses falls back to
    the OAuth token for the rest of the pass (SlackSessionFallbackClient).
    Returns None (the runner's OAuth default) when no account has a session, or
    when SLACK_ASSET_FRESHNESS_USE_SESSION=0.
    """
    if not _bool_env("SLACK_ASSET_FRESHNESS_USE_SESSION", True) or not hasattr(warehouse, "load_slack_session"):
        return None
    sessions: dict[str, Mapping[str, object]] = {}
    for account in settings.slack_accounts:
        try:
            session = warehouse.load_slack_session(account=account.account) or {}
        except Exception as exc:  # pragma: no cover - a missing table must not stop the sync
            logger.warning("Could not read the Slack session; polling with the OAuth token: %s", exc)
            session = {}
        if session.get("session_token") and session.get("session_cookie"):
            sessions[account.account] = session
    if not sessions:
        return None

    def factory(account):
        oauth = SlackWebApiClient(account.token)
        session = sessions.get(account.account)
        if session is None:
            return oauth
        return SlackSessionFallbackClient(
            SlackSessionApiClient(
                token=str(session["session_token"]),
                cookie=str(session["session_cookie"]),
                user_agent=str(session.get("user_agent") or ""),
            ),
            oauth,
            logger=logger,
        )

    return factory


def _freshness_due_intervals() -> tuple[timedelta, timedelta, timedelta]:
    """SLACK_ASSET_FRESHNESS_DUE_MINUTES="warm,cool,cold", or the OAuth-sized default.

    Tighten it (the session allowed "15,60,360") only when polling has the
    budget for it; marts_ops.slack_conversation_health judges the cold interval.
    """
    raw = os.getenv("SLACK_ASSET_FRESHNESS_DUE_MINUTES", "").strip()
    if not raw:
        return SLACK_FRESHNESS_DUE_INTERVALS
    minutes = [int(part) for part in raw.split(",") if part.strip()]
    if len(minutes) != 3 or any(value <= 0 for value in minutes):
        raise ValueError("SLACK_ASSET_FRESHNESS_DUE_MINUTES must be three positive minute counts: warm,cool,cold")
    warm, cool, cold = (timedelta(minutes=value) for value in minutes)
    return warm, cool, cold


def run_slack_freshness_sync(*, settings, warehouse, logger) -> list[SlackSyncSummary]:
    """Poll Slack for new messages in DMs, group DMs and channels.

    Polling is the design: nothing tells PDW which conversations moved. The
    client.counts change feed that did (through Zach's pasted web session) was
    refused with team_is_restricted on 2026-10-01 and removed, so this pass
    lists DMs, group DMs and private channels to find new ones and polls every
    conversation when it is due (SLACK_FRESHNESS_DUE_INTERVALS).
    """
    summaries: list[SlackSyncSummary] = []
    for account in settings.slack_accounts:
        if hasattr(warehouse, "delete_slack_sync_state"):
            warehouse.delete_slack_sync_state(account.account, *RETIRED_SLACK_CHANGE_FEED_STATE_KEY)

    # Per-type windows and candidate caps, applied by the ONE runner below per
    # priority group. This used to be four runners, one per type, and each paid
    # the same fixed preamble (ensure_slack_tables, the full sync-state read,
    # auth.test) plus a derived_slack.inbox_items refresh on the way out --
    # measured 2026-09-16 at ~4 minutes per type, so the 5-minute cron ran
    # 8-23 minutes, skipped every other tick, and DM landing p95 sat at ~30
    # minutes while every other Slack health number read ok.
    # DMs and group DMs share the hot window the health view reads.
    SLACK_IM_HOT_WINDOW_MINUTES = int(SLACK_IM_FRESHNESS_WINDOW.total_seconds() // 60)
    window_by_type = {
        "im": timedelta(minutes=_int_env("SLACK_ASSET_DM_WINDOW_MINUTES", SLACK_IM_HOT_WINDOW_MINUTES)),
        "mpim": timedelta(minutes=_int_env("SLACK_ASSET_MPIM_WINDOW_MINUTES", SLACK_IM_HOT_WINDOW_MINUTES)),
        "private_channel": timedelta(minutes=_int_env("SLACK_ASSET_PRIVATE_WINDOW_MINUTES", 180)),
        "public_channel": timedelta(minutes=_int_env("SLACK_ASSET_PUBLIC_WINDOW_MINUTES", 120)),
    }
    # A poll-only pass schedules every candidate by when it is due (see
    # SLACK_FRESHNESS_DUE_INTERVALS), so DMs, group DMs and private channels are
    # all candidates; the old 500/250/100 activity caps dropped the long tail
    # before scheduling could reach it, and a group DM quiet for weeks waited a
    # day. Public channels Zach is not in keep a cap: the public sweep rotates
    # the rest. Member public channels are never capped and are scheduled with
    # the DMs (see SlackSyncRunner._sync_account_freshness_priority).
    limit_by_type = {
        "im": _int_env("SLACK_ASSET_DM_FRESHNESS_LIMIT", 10000),
        "mpim": _int_env("SLACK_ASSET_MPIM_FRESHNESS_LIMIT", 10000),
        "private_channel": _int_env("SLACK_ASSET_PRIVATE_FRESHNESS_LIMIT", 1000),
        "public_channel": _int_env("SLACK_ASSET_PUBLIC_FRESHNESS_LIMIT", 100),
    }
    summaries.extend(
        SlackSyncRunner(
            settings=settings,
            warehouse=warehouse,
            logger=logger,
            client_factory=_session_client_factory(settings=settings, warehouse=warehouse, logger=logger),
            # Three minutes of polling a pass, so the whole run (~10s of
            # preamble, the polls, the read-state pass and the timeline fast
            # lane) finishes inside its five-minute schedule and hot DMs are
            # polled every tick while a backlog drains across passes. At 240s
            # runs took 4m53s-5m32s once the rate limit stopped cutting the
            # pass short (2026-11-11), and each overrun skipped a tick.
            freshness_pass_budget=timedelta(seconds=_int_env("SLACK_ASSET_FRESHNESS_PASS_SECONDS", 180)),
            history_window=max(window_by_type.values()),
            freshness_window_by_type=window_by_type,
            freshness_limit_by_type=limit_by_type,
            # Conversations active inside this window (30 days) are due every ten
            # minutes (SLACK_FRESHNESS_DUE_INTERVALS); within a year every four
            # hours; older every twenty.
            freshness_warm_window=timedelta(
                days=_int_env("SLACK_ASSET_FRESHNESS_WARM_DAYS", SLACK_FRESHNESS_WARM_WINDOW.days)
            ),
            freshness_due_intervals=_freshness_due_intervals(),
            sync_users=False,
            sync_members=False,
            freshness_priority=True,
            use_existing_conversations=True,
            conversation_types=("im", "mpim", "private_channel", "public_channel"),
            conversation_limit=None,
            # Nothing names a conversation created since the paged discovery walk
            # last passed (group DMs waited ~8 hours on 2026-09-30), so the pass
            # lists DMs, group DMs and private channels itself -- ~8
            # conversations.list calls -- and reads any new one from its start.
            discover_new_direct_conversations=_bool_env("SLACK_ASSET_DISCOVER_DIRECT_CONVERSATIONS", True),
            # Stop gracefully when the rate-limit budget is exhausted instead of
            # failing the run. The history cursor is persisted per conversation as
            # the pass proceeds, so the next freshness run resumes from there.
            skip_known_errors=True,
            # Fetch replies inline for thread parents that land in the recent
            # window so brand-new threads are captured complete on first pass.
            # Bounded to parents within the freshness window and still capped by
            # the rate-limit budget below. Coverage (which walks multi-year
            # history) stays decoupled and leaves old replies to the backfill job.
            sync_thread_replies=True,
            max_rate_limit_sleep_seconds=_rate_limit_budget_seconds(),
        ).sync_all()
    )

    if _bool_env("SLACK_ASSET_READ_STATE_WITH_FRESHNESS", True):
        summaries.extend(run_slack_read_state_sync(settings=settings, warehouse=warehouse, logger=logger))

    return summaries


#: conversations.history pages one coverage run may read, whatever the length of
#: the histories it meets: the 50 one-page reads a run of DMs already cost, and a
#: few more so that a long one advances too. Every seven minutes that is ~9 a minute.
SLACK_COVERAGE_PAGE_LIMIT = 60


def run_slack_coverage_sync(*, settings, warehouse, logger, now: datetime | None = None) -> list[SlackSyncSummary]:
    current_time = now or datetime.now(tz=UTC)
    summaries: list[SlackSyncSummary] = []
    coverage = _coverage_stage(warehouse=warehouse, now=current_time)
    if coverage is not None:
        # Not a forced full sync: a conversation that holds messages is read below
        # its oldest one, so a history cut short resumes there, and one that holds
        # none is read from the top (SlackSyncRunner._read_towards_history_start).
        summaries.extend(
            SlackSyncRunner(
                settings=settings,
                warehouse=warehouse,
                logger=logger,
                sync_users=False,
                sync_members=False,
                use_existing_conversations=True,
                archived_only=coverage["archived_only"],
                include_archived_conversations=coverage.get("include_archived", False),
                conversation_types=coverage["conversation_types"],
                unconfirmed_start_only=True,
                zero_messages_only=coverage["zero_messages_only"],
                skip_known_errors=True,
                conversation_limit=_coverage_stage_limit(coverage),
                history_page_limit=_int_env("SLACK_ASSET_COVERAGE_PAGE_LIMIT", SLACK_COVERAGE_PAGE_LIMIT),
                sync_thread_replies=False,
                max_rate_limit_sleep_seconds=_rate_limit_budget_seconds(),
                # Recorded when the run starts, not when it succeeds: a stage
                # whose runs raise or are killed would otherwise stay the longest
                # waiting one and be picked every time. A run that lost the
                # shared lock never gets here, so it still forfeits nothing.
                on_account_started=lambda account, team_id: _record_coverage_stage_run(
                    warehouse=warehouse, stage=coverage, account=account, team_id=team_id, now=current_time
                ),
            ).sync_all()
        )

    return summaries


def _record_coverage_stage_run(*, warehouse, stage, account: str, team_id: str, now: datetime) -> None:
    warehouse.insert_slack_sync_state(
        account=account,
        team_id=team_id,
        object_type=SLACK_COVERAGE_STAGE_STATE_TYPE,
        object_id=str(stage["key"]),
        cursor_ts="",
        last_sync_type="coverage",
        status="ok",
        error="",
        updated_at=now,
        sync_version=int(now.timestamp() * 1_000_000),
    )


# Per-run public sweep budget (see run_slack_public_sweep_sync).
SLACK_SWEEP_HOT_LIMIT = 10
SLACK_SWEEP_COLD_LIMIT = 20


def run_slack_public_sweep_sync(*, settings, warehouse, logger) -> list[SlackSyncSummary]:
    """Poll live public channels for new history, member or not.

    The other stages cannot reach these. Freshness polls the conversations Zach
    participates in plus his most active channels; coverage only offers channels
    whose history is incomplete, so a public channel drops out of it for good the
    moment its backfill finishes. That left 11,488 non-member public channels
    frozen at their April backfill (measured 2026-08-27), and PDW holding 40% of
    the month's public-channel messages against Slack's own analytics.

    The per-run limits are a rate budget, not a preference. Each candidate costs
    one ``conversations.history`` call when nothing happened in it, so
    hot + cold per five minutes is the sustained call rate this stage adds
    (~8/min at the defaults) against the ceiling it shares with freshness and
    coverage -- and freshness, where a DM is waiting, is the stage that runs
    out (every pass stopped at the rate limit on 2026-11-11). The split follows
    the buckets' sizes: on 2026-12-02 1,341 live public channels had spoken
    within the week and 14,235 had not, so the 30/10 split set for the
    9,395/5,549 measured on 2026-11-11 took ~5.5 days to walk the cold bucket,
    past the four-day cycle marts_ops.slack_conversation_health judges. 15 hot
    and 25 cold put the rotations at about 7.5 and 48 hours for the same 40
    calls a run; 10 hot and 20 cold trim ten calls a run back to the freshness
    pass (~6/min) while keeping at least 1.5x headroom on the four-day cold
    cycle. Re-measure the buckets before moving them. Raise them for a catch-up, not
    forever; every stage aborts gracefully on the shared rate-limit budget, so
    over-asking here does not fail runs, it starves the freshness pass.
    """
    return SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logger,
        sync_users=False,
        sync_members=False,
        sync_public_sweep_only=True,
        sweep_hot_within_days=_int_env("SLACK_ASSET_SWEEP_HOT_DAYS", 7),
        sweep_hot_limit=_int_env("SLACK_ASSET_SWEEP_HOT_LIMIT", SLACK_SWEEP_HOT_LIMIT),
        sweep_cold_limit=_int_env("SLACK_ASSET_SWEEP_COLD_LIMIT", SLACK_SWEEP_COLD_LIMIT),
        skip_known_errors=True,
        # Decoupled from replies, like coverage and for the same reason: a page
        # of 200 parents can carry dozens of threads, and fetching each one
        # inline would spend this stage's whole rate budget inside one channel
        # while 13k others wait. `slack_workspace_thread_backfill_sync` is the
        # purpose-built drain — it selects threads holding fewer replies than
        # their parent counts, recent ones first — and it has ~29k threads/day of
        # capacity against a workspace that opens far fewer.
        sync_thread_replies=False,
        max_rate_limit_sleep_seconds=_rate_limit_budget_seconds(),
    ).sync_all()


def run_slack_metadata_sync(
    *,
    settings,
    warehouse,
    logger,
    now: datetime | None = None,
    respect_interval: bool = False,
) -> list[SlackSyncSummary]:
    current_time = now or datetime.now(tz=UTC)
    summaries: list[SlackSyncSummary] = []
    if respect_interval and current_time.minute % _int_env("SLACK_ASSET_METADATA_EVERY_MINUTES", 15) != 0:
        return summaries

    metadata_conversation_types = _metadata_conversation_types(warehouse=warehouse, now=current_time)
    summaries.extend(
        SlackSyncRunner(
            settings=settings,
            warehouse=warehouse,
            logger=logger,
            sync_users=False,
            sync_members=False,
            conversation_types=metadata_conversation_types,
            conversation_page_limit=_int_env("SLACK_ASSET_METADATA_CONVERSATION_PAGE_LIMIT", 5),
            sync_conversations_only=True,
            sync_thread_replies=False,
            max_rate_limit_sleep_seconds=_rate_limit_budget_seconds(),
        ).sync_all()
    )

    return summaries


def _user_sync_budget() -> timedelta:
    # One run walks users.list for this long, then stops at a committed cursor
    # the next run resumes from. Before 2026-11-23 the walk restarted at page 1
    # and the 253k-user list (~4.9 h) was killed at the 4 h cap every day.
    return timedelta(seconds=_int_env("SLACK_USER_SYNC_BUDGET_SECONDS", 3 * 60 * 60))


def _user_sync_rate_limit_budget_seconds() -> int:
    # A 3-hour users.list walk shares the workspace token with the 5-minute
    # freshness pass. The 120s sleep budget designed for 5-minute runs aborted
    # the daily walk after ~4 retries (~14k of 253k users, 2026-12-09). 600 s
    # is five times that and still fits the job's max_runtime: the page after
    # the last walk-budget check can spend all of it, so walk budget + this +
    # the lock wait must stay under 13,500 s.
    return _int_env("SLACK_USER_SYNC_RATE_LIMIT_BUDGET_SECONDS", 600)


def _user_sync_page_interval_seconds() -> float:
    # Slack's users.list is Tier 2 (20 req/min = 3s/page). Spacing fast pages
    # keeps the walk from bursting into 429s while adding zero delay when a
    # page already takes longer than 3s.
    raw = os.getenv("SLACK_USER_SYNC_PAGE_INTERVAL_SECONDS")
    if raw is None or not raw.strip():
        return 3.0
    return max(0.0, float(raw))


def run_slack_user_sync(*, settings, warehouse, logger) -> list[SlackSyncSummary]:
    return SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logger,
        sync_users=True,
        user_sync_budget=_user_sync_budget(),
        user_page_interval_seconds=_user_sync_page_interval_seconds(),
        sync_members=False,
        use_existing_conversations=True,
        conversation_limit=0,
        sync_thread_replies=False,
        max_rate_limit_sleep_seconds=_user_sync_rate_limit_budget_seconds(),
    ).sync_all()


def run_slack_thread_sync(*, settings, warehouse, logger) -> list[SlackSyncSummary]:
    return SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logger,
        sync_users=False,
        sync_members=False,
        sync_thread_replies_only=True,
        skip_completed_threads=True,
        skip_known_errors=True,
        thread_order=os.getenv("SLACK_ASSET_THREAD_ORDER", "recent"),
        # Audit replies for recent thread parents. At 1/run this could not keep up
        # with thread creation, so new replies on existing threads fell years behind;
        # 25/run stays ahead of activity while remaining inside the rate-limit budget.
        thread_limit=_int_env("SLACK_ASSET_THREAD_LIMIT", 25),
        thread_since_days=_int_env("SLACK_ASSET_THREAD_SINCE_DAYS", settings.slack_thread_audit_days),
        max_rate_limit_sleep_seconds=_rate_limit_budget_seconds(),
    ).sync_all()


def run_slack_thread_backfill_sync(*, settings, warehouse, logger) -> list[SlackSyncSummary]:
    # Threads holding fewer replies than their parent counts, whether they hold
    # none or some: recent ones first, then all history a lane at a time
    # (SlackSyncRunner._sync_account_short_threads).
    #
    # The limit bounds threads AND conversations.replies calls, so a run is at
    # most 100 calls however long its threads are (retries of a transient failure
    # aside): 20 a minute, half or less of what Slack allows the method.
    limit = _int_env("SLACK_ASSET_THREAD_BACKFILL_LIMIT", 100)
    return SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logger,
        sync_users=False,
        sync_members=False,
        sync_thread_replies_only=True,
        skip_completed_threads=True,
        skip_known_errors=True,
        thread_limit=limit,
        thread_call_limit=limit,
        thread_missing_replies_only=True,
        # Stop at the first 429 instead of sleeping and asking again: the
        # freshness pass reads new threads' replies with the same method, and
        # old gaps can wait for the next run where a person cannot.
        max_rate_limit_sleep_seconds=_int_env("SLACK_ASSET_THREAD_BACKFILL_RATE_LIMIT_BUDGET_SECONDS", 0),
    ).sync_all()


def run_slack_read_state_sync(*, settings, warehouse, logger) -> list[SlackSyncSummary]:
    return SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logger,
        sync_users=False,
        sync_members=False,
        sync_conversation_info_only=True,
        conversation_limit=_int_env("SLACK_ASSET_READ_STATE_LIMIT", 25),
        max_rate_limit_sleep_seconds=_rate_limit_budget_seconds(),
    ).sync_all()


def run_slack_member_sync(*, settings, warehouse, logger) -> list[SlackSyncSummary]:
    return SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logger,
        sync_users=False,
        sync_members=False,
        sync_members_only=True,
        use_existing_conversations=True,
        conversation_types=("private_channel",),
        conversation_limit=_int_env("SLACK_ASSET_MEMBER_SYNC_LIMIT", 50),
        sync_thread_replies=False,
        max_rate_limit_sleep_seconds=_rate_limit_budget_seconds(),
    ).sync_all()


METADATA_CONVERSATION_TYPE_ORDER = (
    ("im",),
    ("mpim",),
    ("private_channel",),
    ("public_channel",),
)


def _metadata_conversation_types_for_time(now: datetime) -> tuple[str, ...]:
    stage = ((now.hour * 60) + now.minute) // _int_env("SLACK_ASSET_METADATA_EVERY_MINUTES", 15)
    return METADATA_CONVERSATION_TYPE_ORDER[stage % 4]


def _metadata_conversation_types(*, warehouse, now: datetime) -> tuple[str, ...]:
    """Pick the conversation type whose discovery walk is furthest behind.

    A wall-clock rotation hands each type one 15-minute slot per hour and
    forfeits it whenever that particular run loses the shared Slack lock. In
    production most metadata runs lost the lock, so mpim discovery went 11.5
    hours between refreshes. Choosing from persisted state instead means a lost
    slot is simply picked up by the next metadata run, whenever it wins the lock.
    """
    states = _sync_states_of_type(warehouse, SLACK_CONVERSATION_LIST_STATE_TYPE)
    if states is None:
        return _metadata_conversation_types_for_time(now)

    def rank(conversation_types: tuple[str, ...]) -> tuple[int, float]:
        state = states.get(",".join(conversation_types))
        if state is None:
            # Never walked: nothing of this type has ever been discovered.
            return (0, 0.0)
        # A walk that has not reached the end of the list is part-way through it,
        # and the newest conversations live on its last pages — finish it before
        # rotating away. Completion is carried by `status`, not by a blank cursor.
        mid_walk = str(state.get("status") or "") != SLACK_CONVERSATION_LIST_COMPLETE
        return (0 if mid_walk else 1, _last_run_at(state))

    return min(METADATA_CONVERSATION_TYPE_ORDER, key=rank)


def _sync_states_of_type(warehouse, object_type: str) -> dict[str, Mapping[str, object]] | None:
    """Sync-state rows of one object_type, keyed by object_id.

    Prefers the scoped loader; the run-wide fallback exists only so a
    warehouse double in a test still works.
    """
    scoped = getattr(warehouse, "load_slack_sync_state_by_type", None)
    try:
        if scoped is not None:
            rows = scoped(object_type)
        else:
            loader = getattr(warehouse, "load_slack_non_thread_sync_state", None)
            if loader is None:
                return None
            rows = loader()
    except Exception:  # pragma: no cover - a monitoring read must never break sync
        return None
    return {
        str(object_id): state
        for (_account, _team_id, row_type, object_id), state in rows.items()
        if row_type == object_type and isinstance(state, Mapping)
    }


def _last_run_at(state: Mapping[str, object] | None) -> float:
    """Seconds since epoch of a stage's last recorded run; 0.0 if never run."""
    if state is None:
        return 0.0
    updated_at = state.get("updated_at")
    return updated_at.timestamp() if isinstance(updated_at, datetime) else 0.0


def run_intelligent_slack_sync(*, settings, warehouse, logger, now: datetime | None = None) -> list[SlackSyncSummary]:
    current_time = now or datetime.now(tz=UTC)
    summaries = [
        *run_slack_freshness_sync(settings=settings, warehouse=warehouse, logger=logger),
        *run_slack_coverage_sync(settings=settings, warehouse=warehouse, logger=logger, now=current_time),
        *run_slack_public_sweep_sync(settings=settings, warehouse=warehouse, logger=logger),
        *run_slack_metadata_sync(settings=settings, warehouse=warehouse, logger=logger, now=current_time, respect_interval=True),
    ]
    if current_time.minute == 0:
        summaries.extend(run_slack_user_sync(settings=settings, warehouse=warehouse, logger=logger))
    return summaries


# One entry per coverage stage, in the wall-clock slot order the rotation used
# before it became state-driven. `key` is what ops.slack_sync_state records, so
# renaming one resets that stage's clock — treat these as stable identifiers.
# `tier` is the order a backlog drains in: DMs and group DMs, then private
# channels, then public ones.
COVERAGE_STAGES: tuple[dict[str, object], ...] = (
    {
        "key": "public_channel",
        "tier": 2,
        "conversation_types": ("public_channel",),
        "archived_only": False,
        "zero_messages_only": False,
        "limit_env": "SLACK_ASSET_PUBLIC_COVERAGE_LIMIT",
        "limit_default": 25,
    },
    {
        "key": "mpim",
        "tier": 0,
        "conversation_types": ("mpim",),
        "archived_only": False,
        "include_archived": True,
        "zero_messages_only": False,
        "limit_env": "SLACK_ASSET_MPIM_COVERAGE_LIMIT",
        "limit_default": 50,
    },
    {
        "key": "private_channel",
        "tier": 1,
        "conversation_types": ("private_channel",),
        "archived_only": False,
        "zero_messages_only": False,
        "limit_env": "SLACK_ASSET_PRIVATE_COVERAGE_LIMIT",
        "limit_default": 25,
    },
    {
        "key": "private_channel_archived",
        "tier": 1,
        "conversation_types": ("private_channel",),
        "archived_only": True,
        "zero_messages_only": False,
        "limit_env": "SLACK_ASSET_ARCHIVED_PRIVATE_COVERAGE_LIMIT",
        "limit_default": 10,
    },
    {
        "key": "public_channel_archived_zero",
        "tier": 2,
        "conversation_types": ("public_channel",),
        "archived_only": True,
        "zero_messages_only": True,
        "limit_env": "SLACK_ASSET_ARCHIVED_PUBLIC_ZERO_COVERAGE_LIMIT",
        "limit_default": 25,
    },
    {
        "key": "public_channel_archived",
        "tier": 2,
        "conversation_types": ("public_channel",),
        "archived_only": True,
        "zero_messages_only": False,
        "limit_env": "SLACK_ASSET_ARCHIVED_PUBLIC_COVERAGE_LIMIT",
        "limit_default": 25,
    },
    {
        # Direct messages have no other backfill path: the freshness pass reads
        # a DM that holds nothing from its start, but never below the oldest
        # message held, so a history cut short is only finished here.
        "key": "im",
        "tier": 0,
        "conversation_types": ("im",),
        "archived_only": False,
        "include_archived": True,
        "zero_messages_only": False,
        "limit_env": "SLACK_ASSET_IM_COVERAGE_LIMIT",
        "limit_default": 50,
    },
)

_COVERAGE_STAGES_BY_KEY = {str(stage["key"]): stage for stage in COVERAGE_STAGES}


#: A stage with a backlog runs at least this often whatever its tier. The tiers
#: already pass on what is not due, so this is for a tier that always has more
#: due than it can read. Longer than a full DM and group DM backlog takes when
#: only 30% of runs win their lock, so it does not break into that.
COVERAGE_STARVATION_LIMIT = timedelta(hours=48)


def _coverage_stage(*, warehouse, now: datetime) -> dict[str, object]:
    """Pick the coverage stage: the first tier with a read due, longest wait first inside it.

    A stage whose only conversations left keep failing, or are long histories
    read a slice at a time, is not due again for
    SLACK_HISTORY_START_RETRY_INTERVAL, so the tiers after it get the runs
    between. When nothing is due, whatever is still unfinished takes the run.

    The wall-clock rotation gave each of the seven stages one slot per 49
    minutes and forfeited it whenever that run lost the shared Slack lock. In
    production 38 of 54 coverage runs over six hours (70%) were lock-skipped
    no-ops, so unarchived public channels — two slots an hour — effectively
    drained a 1,929-channel backlog at about one channel per hour. Reading the
    stage from persisted state means a lost slot is picked up by the next run.
    """
    states = _sync_states_of_type(warehouse, SLACK_COVERAGE_STAGE_STATE_TYPE)
    if states is None:
        stage = _coverage_stage_for_time(now)
        return stage if stage is not None else dict(COVERAGE_STAGES[0])

    def last_run(stage: Mapping[str, object]) -> float:
        return _last_run_at(states.get(str(stage["key"])))

    backlog = _coverage_backlog(warehouse, now=now)
    waiting = [stage for stage in COVERAGE_STAGES if backlog and _stage_groups(stage) & backlog.keys()]
    if not waiting:
        return min(COVERAGE_STAGES, key=last_run)
    starved = [stage for stage in waiting if now.timestamp() - last_run(stage) >= COVERAGE_STARVATION_LIMIT.total_seconds()]
    if starved:
        return min(starved, key=lambda stage: (stage["tier"], last_run(stage)))
    due = [stage for stage in waiting if any(backlog.get(group) for group in _stage_groups(stage))]
    return min(due or waiting, key=lambda stage: (stage["tier"], last_run(stage)))


def _coverage_backlog(warehouse, *, now: datetime) -> dict[tuple[str, bool], bool]:
    """(conversation type, archived) -> whether a read is due; empty when nobody can say."""
    loader = getattr(warehouse, "load_slack_history_start_backlog", None)
    try:
        return loader(due_before=now - SLACK_HISTORY_START_RETRY_INTERVAL) if loader is not None else {}
    except Exception:  # pragma: no cover - a scheduling hint must never break sync
        return {}


def _stage_groups(stage: Mapping[str, object]) -> set[tuple[str, bool]]:
    if stage["zero_messages_only"]:
        return set()  # its channels are the archived public stage's too
    archived = (True,) if stage["archived_only"] else (False, True) if stage.get("include_archived") else (False,)
    return {(str(kind), flag) for kind in stage["conversation_types"] for flag in archived}


def _coverage_stage_limit(stage: Mapping[str, object]) -> int:
    return _int_env(str(stage["limit_env"]), int(stage["limit_default"]))


def _coverage_stage_for_time(now: datetime) -> dict[str, object]:
    """Clock fallback, used only when the warehouse cannot report stage state.

    The coverage job fires every 7 minutes (*/7), so this rotates over the
    fire-slot index within the hour (minute // 7), not minute % N. A plain
    minute % 7 would collapse to a single stage forever because every */7
    fire-minute is congruent to 0 (mod 7); minute // 7 advances by one on each
    fire. The slot order is COVERAGE_STAGES' order, so the two rotations agree.
    """
    return COVERAGE_STAGES[((now.minute // 7) % 7)]


def _int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    return int(value) if value else default


def _bool_env(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@asset(
    group_name="slack",
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def slack_workspace_sync(context) -> MaterializeResult:
    return _run_locked_slack_stage(
        context,
        stage_name="freshness",
        run_fn=run_slack_freshness_sync,
        lock_name="slack-freshness",
        postgres_lock_id=SLACK_FRESHNESS_POSTGRES_LOCK_ID,
        land_on_timeline=True,
    )


@asset(
    group_name="slack",
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def slack_workspace_coverage_sync(context) -> MaterializeResult:
    return _run_locked_slack_stage(
        context,
        stage_name="coverage",
        run_fn=run_slack_coverage_sync,
    )


@asset(
    group_name="slack",
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def slack_workspace_public_sweep_sync(context) -> MaterializeResult:
    return _run_locked_slack_stage(
        context,
        stage_name="public_sweep",
        run_fn=run_slack_public_sweep_sync,
        lock_name="slack-public-sweep",
        postgres_lock_id=SLACK_PUBLIC_SWEEP_POSTGRES_LOCK_ID,
    )


@asset(
    group_name="slack",
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def slack_workspace_metadata_sync(context) -> MaterializeResult:
    return _run_locked_slack_stage(
        context,
        stage_name="metadata",
        run_fn=run_slack_metadata_sync,
    )


@asset(
    group_name="slack",
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def slack_workspace_user_sync(context) -> MaterializeResult:
    return _run_locked_slack_stage(
        context,
        stage_name="users",
        run_fn=run_slack_user_sync,
        fail_on_lock_contention=True,
        lock_wait_seconds=_user_sync_lock_wait_seconds(),
    )


@asset(
    group_name="slack",
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def slack_workspace_thread_sync(context) -> MaterializeResult:
    return _run_locked_slack_stage(
        context,
        stage_name="threads",
        run_fn=run_slack_thread_sync,
    )


@asset(
    group_name="slack",
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def slack_workspace_thread_backfill_sync(context) -> MaterializeResult:
    return _run_locked_slack_stage(
        context,
        stage_name="threads_backfill",
        run_fn=run_slack_thread_backfill_sync,
    )


@asset(
    group_name="slack",
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def slack_workspace_read_state_sync(context) -> MaterializeResult:
    return _run_locked_slack_stage(
        context,
        stage_name="read_state",
        run_fn=run_slack_read_state_sync,
    )


@asset(
    group_name="slack",
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def slack_workspace_member_sync(context) -> MaterializeResult:
    return _run_locked_slack_stage(
        context,
        stage_name="members",
        run_fn=run_slack_member_sync,
    )


def _run_locked_slack_stage(
    context,
    *,
    stage_name: str,
    run_fn,
    fail_on_lock_contention: bool = False,
    lock_wait_seconds: float | None = None,
    lock_name: str = "slack",
    postgres_lock_id: int = SLACK_SYNC_POSTGRES_LOCK_ID,
    land_on_timeline: bool = False,
) -> MaterializeResult:
    settings = load_settings(require_gmail=False, require_slack=True)
    warehouse = warehouse_from_settings(settings)
    with exclusive_sync_lock(
        name=lock_name,
        postgres_lock_id=postgres_lock_id,
        wait_seconds=lock_wait_seconds,
    ) as acquired:
        if not acquired:
            context.log.warning("Skipping Slack %s sync because another Slack sync is already running", stage_name)
            if fail_on_lock_contention:
                raise RuntimeError(f"Slack {stage_name} sync could not acquire the shared Slack sync lock")
            summaries = []
        else:
            summaries = run_fn(settings=settings, warehouse=warehouse, logger=context.log)

    # The freshness stage is the one that lands DMs; land its timeline rows
    # in the same run instead of waiting for the five-minute timeline_sync
    # tick on top of this five-minute one.
    fast_lane = {"enabled": False, "rows": 0}
    if land_on_timeline and any(
        summary.messages_written or summary.files_written for summary in summaries
    ):
        fast_lane = land_sources_on_timeline(
            postgres_url=settings.postgres_database_url or "",
            sources=["slack"],
            logger=context.log,
        )

    deployment = build_metadata()
    return MaterializeResult(
        metadata={
            "timeline_fast_lane": MetadataValue.json(fast_lane),
            "sync_stage": stage_name,
            "lock_acquired": acquired,
            "skipped_due_to_lock": not acquired,
            "git_sha": deployment["git_sha"],
            "workspaces": MetadataValue.json(
                [
                    {
                        "account": summary.account,
                        "team_id": summary.team_id,
                        "sync_type": summary.sync_type,
                        "conversations_seen": summary.conversations_seen,
                        "messages_written": summary.messages_written,
                        "users_written": summary.users_written,
                        "files_written": summary.files_written,
                    }
                    for summary in summaries
                ]
            ),
            "workspace_count": len(summaries),
            "messages_written": sum(summary.messages_written for summary in summaries),
            "files_written": sum(summary.files_written for summary in summaries),
        }
    )


slack_workspace_sync_job = define_asset_job(
    "slack_workspace_sync_job",
    selection=[slack_workspace_sync],
    # A run-time cap below the global 4-hour run-monitoring one: on 2026-09-09
    # seven short jobs hung in their step subprocess for 3.5 hours after a
    # deploy and starved the five-minute syncs of run slots (see
    # tests/test_dagster_job_runtime_caps.py).
    tags={"dagster/max_runtime": "1800"},
)

slack_workspace_coverage_sync_job = define_asset_job(
    "slack_workspace_coverage_sync_job",
    selection=[slack_workspace_coverage_sync],
    # A run-time cap below the global 4-hour run-monitoring one: on 2026-09-09
    # seven short jobs hung in their step subprocess for 3.5 hours after a
    # deploy and starved the five-minute syncs of run slots (see
    # tests/test_dagster_job_runtime_caps.py).
    tags={"dagster/max_runtime": "3600"},
)

slack_workspace_public_sweep_sync_job = define_asset_job(
    "slack_workspace_public_sweep_sync_job",
    selection=[slack_workspace_public_sweep_sync],
)

slack_workspace_metadata_sync_job = define_asset_job(
    "slack_workspace_metadata_sync_job",
    selection=[slack_workspace_metadata_sync],
)

slack_workspace_user_sync_job = define_asset_job(
    "slack_workspace_user_sync_job",
    selection=[slack_workspace_user_sync],
    # The 3 h walk budget, the 10 min rate-limit sleep budget and the 30 min
    # lock wait, under the 4 h global cap.
    tags={"dagster/max_runtime": "13500"},
)

slack_workspace_thread_sync_job = define_asset_job(
    "slack_workspace_thread_sync_job",
    selection=[slack_workspace_thread_sync],
)

slack_workspace_thread_backfill_sync_job = define_asset_job(
    "slack_workspace_thread_backfill_sync_job",
    selection=[slack_workspace_thread_backfill_sync],
)

slack_workspace_read_state_sync_job = define_asset_job(
    "slack_workspace_read_state_sync_job",
    selection=[slack_workspace_read_state_sync],
)

slack_workspace_member_sync_job = define_asset_job(
    "slack_workspace_member_sync_job",
    selection=[slack_workspace_member_sync],
)


@schedule(
    cron_schedule="*/5 * * * *",
    job=slack_workspace_sync_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def slack_workspace_sync_every_five_minutes(context):
    return skip_if_job_active(context, job_name="slack_workspace_sync_job")


@schedule(
    cron_schedule="*/7 * * * *",
    job=slack_workspace_coverage_sync_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def slack_workspace_coverage_sync_every_seven_minutes(context):
    return skip_if_job_active(context, job_name="slack_workspace_coverage_sync_job")


@schedule(
    cron_schedule="4-59/5 * * * *",
    job=slack_workspace_public_sweep_sync_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def slack_workspace_public_sweep_sync_every_five_minutes(context):
    return skip_if_job_active(context, job_name="slack_workspace_public_sweep_sync_job")


@schedule(
    cron_schedule="*/15 * * * *",
    job=slack_workspace_metadata_sync_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def slack_workspace_metadata_sync_every_fifteen_minutes(context):
    return skip_if_job_active(context, job_name="slack_workspace_metadata_sync_job")


# Daily, not hourly: each run walks users.list for up to three hours (a full
# pass of the 253k-user directory is about two runs, resumed from a stored
# cursor) and holds the shared Slack lock the whole time, so it cannot fit an
# hourly cadence without starving message ingestion. Runs in the early-morning
# low-traffic window (08:11 UTC) to minimise the message-sync gap while it holds
# the lock.
@schedule(
    cron_schedule="11 8 * * *",
    job=slack_workspace_user_sync_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def slack_workspace_user_sync_daily(context):
    return skip_if_job_active(context, job_name="slack_workspace_user_sync_job")


@schedule(
    cron_schedule="*/5 * * * *",
    job=slack_workspace_thread_sync_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def slack_workspace_thread_sync_every_five_minutes(context):
    return skip_if_job_active(context, job_name="slack_workspace_thread_sync_job")


@schedule(
    cron_schedule="3-59/5 * * * *",
    job=slack_workspace_thread_backfill_sync_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def slack_workspace_thread_backfill_sync_every_five_minutes(context):
    return skip_if_job_active(context, job_name="slack_workspace_thread_backfill_sync_job")


@schedule(
    cron_schedule="2-59/5 * * * *",
    job=slack_workspace_read_state_sync_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def slack_workspace_read_state_sync_every_five_minutes(context):
    return skip_if_job_active(context, job_name="slack_workspace_read_state_sync_job")


@schedule(
    cron_schedule="17 * * * *",
    job=slack_workspace_member_sync_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def slack_workspace_member_sync_hourly(context):
    return skip_if_job_active(context, job_name="slack_workspace_member_sync_job")


@definitions
def defs() -> Definitions:
    return Definitions(
        assets=[
            slack_workspace_sync,
            slack_workspace_coverage_sync,
            slack_workspace_public_sweep_sync,
            slack_workspace_metadata_sync,
            slack_workspace_user_sync,
            slack_workspace_thread_sync,
            slack_workspace_thread_backfill_sync,
            slack_workspace_read_state_sync,
            slack_workspace_member_sync,
        ],
        jobs=[
            slack_workspace_sync_job,
            slack_workspace_coverage_sync_job,
            slack_workspace_public_sweep_sync_job,
            slack_workspace_metadata_sync_job,
            slack_workspace_user_sync_job,
            slack_workspace_thread_sync_job,
            slack_workspace_thread_backfill_sync_job,
            slack_workspace_read_state_sync_job,
            slack_workspace_member_sync_job,
        ],
        schedules=[
            slack_workspace_sync_every_five_minutes,
            slack_workspace_coverage_sync_every_seven_minutes,
            slack_workspace_public_sweep_sync_every_five_minutes,
            slack_workspace_metadata_sync_every_fifteen_minutes,
            slack_workspace_user_sync_daily,
            slack_workspace_thread_sync_every_five_minutes,
            slack_workspace_thread_backfill_sync_every_five_minutes,
            slack_workspace_read_state_sync_every_five_minutes,
            slack_workspace_member_sync_hourly,
        ],
    )
