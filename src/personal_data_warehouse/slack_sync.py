from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import argparse
import json
import os
import time
from typing import Any

from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError, SlackRequestError

from personal_data_warehouse.config import Settings, SlackAccount, load_settings

SLACK_CONVERSATION_TYPES = "public_channel,private_channel,mpim,im"

# Discovery walks conversations.list one bounded slice per run and remembers where
# it stopped under this object_type in ops.slack_sync_state (object_id is the
# conversation type). Without that memory every run re-reads page 1 and any
# conversation past it is never discovered.
SLACK_CONVERSATION_LIST_STATE_TYPE = "conversation_list"
#: A poll-only freshness pass lists these types in full to find new ones; they are
#: ~6,700 conversations, so 1,000 a page (the documented maximum) is ~8 calls.
SLACK_DIRECT_DISCOVERY_TYPES = "im,mpim,private_channel"
SLACK_DIRECT_DISCOVERY_PAGE_SIZE = 1000
#: How long a poll-only freshness pass waits before asking a quiet conversation
#: again: active inside the warm window (30 days), inside a year, and older.
#: Sized for the workspace OAuth token, which ends a pass at the rate limit
#: after ~210-250 conversations.history calls. Warm is ten minutes so a DM
#: waking inside the 30-day warm window lands inside the fifteen-minute target:
#: one interval of waiting plus the pass that fetches it (~3.5 minutes to the
#: timeline). Cool (30-365d) is four hours and cold (>365d) is twenty hours
#: (still four hours inside the 24-hour history cycle SLA), keeping total
#: pass demand within the token's per-pass budget while funding both the
#: 30-day DM warm window and ten-minute polling for warm private channels and
#: active member public channels. SLACK_ASSET_FRESHNESS_DUE_MINUTES overrides
#: these.
SLACK_FRESHNESS_DUE_INTERVALS = (timedelta(minutes=10), timedelta(hours=4), timedelta(hours=20))
#: Channels the user is in (private, and public with is_member) share what due
#: DMs and group DMs leave of a pass: warm private channels and active member
#: public channels (inside their freshness window) are due every ten minutes so
#: direct mentions and thread replies land inside the fifteen-minute target,
#: while quieter warm member public channels stay on
#: SLACK_FRESHNESS_PUBLIC_MEMBER_WARM_INTERVAL (30 minutes). A member public
#: channel is still never polled every pass; a hot private channel still is.
SLACK_FRESHNESS_CHANNEL_DUE_INTERVALS = (timedelta(minutes=10), timedelta(hours=4), timedelta(hours=20))
SLACK_FRESHNESS_PUBLIC_MEMBER_WARM_INTERVAL = timedelta(minutes=30)
#: A DM or group DM that has been polled and never held a message is polled at
#: once when conversations.list shows its `updated` moved (a first message) and
#: otherwise every twenty hours, as a backstop inside the 24-hour cycle.
SLACK_FRESHNESS_NEVER_WRITTEN_INTERVAL = timedelta(hours=20)
#: Except while it is new: Slack leaves `updated` at the creation time when the
#: first message follows within the minute, so a group DM read seconds after
#: it was made and still empty waited out the whole backstop above.
SLACK_FRESHNESS_YOUNG_WINDOW = timedelta(hours=24)
SLACK_FRESHNESS_YOUNG_EMPTY_INTERVAL = timedelta(minutes=10)
#: Pages one read towards a conversation's start may take. A longer history goes
#: on below what it stored, in a later coverage run, so no single conversation
#: takes a freshness pass or a coverage run for itself.
SLACK_HISTORY_START_PAGES_PER_READ = 10
#: How long a read towards a start that failed, or is still being done a slice at a
#: time, waits before it counts as due again: until then it holds back neither the
#: conversations nor the coverage stages behind it.
SLACK_HISTORY_START_RETRY_INTERVAL = timedelta(hours=6)
#: A conversation due within this much of a pass's start is polled by that pass
#: rather than the next: half the five-minute schedule, so an interval of N
#: ticks is N passes however the passes' start times jitter.
SLACK_FRESHNESS_DUE_TOLERANCE = timedelta(seconds=150)
#: The activity windows those intervals are chosen by: a DM or group DM whose
#: newest known message is inside the hot window is polled every pass (the
#: Dagster default for SLACK_ASSET_DM_WINDOW_MINUTES and
#: SLACK_ASSET_MPIM_WINDOW_MINUTES), inside the warm window (30 days) it is due
#: every ten minutes, inside the cool window every four hours, and older every
#: twenty. marts_ops.slack_conversation_health reads the same numbers to tell a
#: quiet DM waking up on schedule from a DM landing late.
SLACK_IM_FRESHNESS_WINDOW = timedelta(hours=4)
SLACK_FRESHNESS_WARM_WINDOW = timedelta(days=30)
SLACK_FRESHNESS_COOL_WINDOW = timedelta(days=365)

# The end of a conversations.list walk cannot be recorded by storing an empty
# cursor: ops.slack_sync_state.cursor_ts is upsert-preserved against empty values
# so that a per-conversation error row cannot wipe the message high-water mark
# from the last successful page. Writing "" there is silently a no-op, which
# would leave the walk pinned to the final page forever, never cycling back to
# re-stamp older conversations. The completed walk is therefore recorded in
# `status`, which has no such rule.
SLACK_CONVERSATION_LIST_COMPLETE = "complete"

#: ops.slack_sync_state rows of the workspace users.list walk. ``user_list``
#: holds the cursor after every committed page (status ``ok`` mid-walk,
#: SLACK_CONVERSATION_LIST_COMPLETE once the list ended), so a run that stops
#: at its budget or is killed resumes there; ``user_list_pass`` is stamped only
#: when a walk reaches the end of the list, and is the run heartbeat of the
#: ``slack_users`` pipeline. Until 2026-11-23 every run restarted at page 1 and
#: was killed at the 4 h cap near user 200k of 253k, so the tail went stale.
SLACK_USER_LIST_STATE_TYPE = "user_list"
SLACK_USER_LIST_PASS_STATE_TYPE = "user_list_pass"
SLACK_USER_LIST_OBJECT_ID = "users"

# Which coverage stage last ran, keyed by stage name. Coverage rotates over
# heterogeneous stages and a run that loses the shared Slack lock returns green
# having done nothing, so a wall-clock rotation silently forfeits that stage's
# slot -- 70% of production coverage runs were such no-ops.
SLACK_COVERAGE_STAGE_STATE_TYPE = "coverage_stage"

# Slack rejects an expired/garbled pagination cursor with these codes.
SLACK_INVALID_CURSOR_CODES = frozenset({"invalid_cursor", "invalid_arguments"})
DEFAULT_SLACK_API_TIMEOUT_SECONDS = 30

# Slack error codes returned by conversations.* when a channel is no longer
# reachable for this account: it was deleted, archived, or we are no longer a
# member (e.g. left or were removed from a private channel). These are not
# transient, so when one is hit we mark the conversation inactive (archived) to
# stop re-polling it every freshness/coverage cycle. A later conversations.list
# refresh re-activates it (is_archived=0) if it ever comes back. Note: renames
# are not in this set; Slack keys conversations by immutable id, so a renamed
# channel keeps syncing without interruption.
SLACK_CONVERSATION_GONE_CODES = frozenset(
    {"channel_not_found", "is_archived", "channel_is_archived", "not_in_channel"}
)

# Slack's generic failure code. Observed only where a history page is too
# large to serve; iter_cursor_pages_with_cursor retries such a page smaller.
SLACK_PAGE_TOO_LARGE_CODE = "fatal_error"

# conversations.replies error codes that are terminal for one thread without
# implying anything about its channel: the parent message was deleted.
SLACK_THREAD_GONE_CODES = frozenset({"thread_not_found"})

# Gone-code failures are recorded in slack_sync_state with this terminal status
# instead of 'error'. Nothing ever retries a gone object, so an 'error' row for
# one would sit in the pipeline health dashboard's failing count forever;
# 'error' is reserved for transient failures, which stay in the candidate set
# and either heal to 'ok' on retry or keep an honest, recent failing signal.
SLACK_SYNC_STATE_GONE = "gone"


class SlackRateLimitedError(Exception):
    def __init__(self, *, retry_after: int) -> None:
        super().__init__(f"Slack API rate limited; retry after {retry_after}s")
        self.retry_after = retry_after


class SlackRateLimitBudgetExceeded(Exception):
    pass


class SlackThreadCallLimitReached(SlackRateLimitBudgetExceeded):
    """The thread stage spent its own per-run conversations.replies allowance."""


class SlackApiCallError(Exception):
    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        self.code = code


class SlackTransientError(Exception):
    pass


@dataclass(frozen=True)
class SlackSyncSummary:
    account: str
    team_id: str
    sync_type: str
    conversations_seen: int
    messages_written: int
    users_written: int
    files_written: int


class SlackWebApiClient:
    def __init__(self, token: str) -> None:
        timeout = int(os.getenv("SLACK_API_TIMEOUT_SECONDS", str(DEFAULT_SLACK_API_TIMEOUT_SECONDS)))
        if timeout < 1:
            raise ValueError("SLACK_API_TIMEOUT_SECONDS must be at least 1")
        self._client = WebClient(token=token, timeout=timeout)

    def call(self, method: str, **params) -> dict[str, Any]:
        try:
            response = self._client.api_call(method, params=params)
        except SlackApiError as exc:
            if exc.response.status_code == 429:
                retry_after = int(exc.response.headers.get("Retry-After", "60"))
                raise SlackRateLimitedError(retry_after=retry_after) from exc
            error_code = exc.response.get("error")
            raise SlackApiCallError(f"{method} failed: {error_code or exc}", code=error_code) from exc
        except (SlackRequestError, TimeoutError, OSError) as exc:
            raise SlackTransientError(f"{method} transient request failure: {exc}") from exc

        data = dict(response.data)
        if not data.get("ok", False):
            error_code = data.get("error", "unknown_error")
            raise SlackApiCallError(f"{method} failed: {error_code}", code=error_code)
        return data


#: Errors that mean the pasted session itself was refused, as opposed to one
#: conversation failing: the pass falls back to the OAuth token for the rest of
#: its run rather than failing or polling nothing.
SLACK_SESSION_REJECTED_CODES = frozenset(
    {"invalid_auth", "not_authed", "account_inactive", "token_revoked", "token_expired",
     "team_is_restricted", "user_is_restricted", "http_401", "http_403"}
)


class SlackSessionApiClient:
    """The sync's Slack client, spending Zach's pasted web session.

    Zach's choice on 2026-10-01: poll with his own session (the `xoxc-` token
    and `d` cookie he pastes into `pdw slack publish-session`), which Slack
    rate-limits far less than the workspace OAuth token -- the OAuth token's
    conversations.history ceiling (~39/min) is what made a poll of ~6,700
    conversations impossible to keep current. It sends the token, the cookie and
    the browser's own User-Agent and nothing else: no client headers it never
    sent. It raises the same errors as SlackWebApiClient, so the runner's
    rate-limit budget and retries apply unchanged. Nothing here logs a secret.
    """

    def __init__(self, *, token: str, cookie: str, user_agent: str) -> None:
        self._token = token
        self._cookie = cookie
        self._user_agent = user_agent
        self._timeout = int(os.getenv("SLACK_API_TIMEOUT_SECONDS", str(DEFAULT_SLACK_API_TIMEOUT_SECONDS)))

    def call(self, method: str, **params) -> dict[str, Any]:
        import json
        import urllib.error
        import urllib.parse
        import urllib.request

        from personal_data_warehouse.slack_session import FALLBACK_USER_AGENT

        form = {"token": self._token}
        for key, value in params.items():
            if value is None:
                continue
            if isinstance(value, bool):
                form[key] = "true" if value else "false"
            elif isinstance(value, (list, tuple)):
                form[key] = ",".join(str(item) for item in value)
            else:
                form[key] = str(value)
        request = urllib.request.Request(
            f"https://slack.com/api/{method}",
            data=urllib.parse.urlencode(form).encode("utf-8"),
            headers={
                "Content-Type": "application/x-www-form-urlencoded; charset=utf-8",
                "Cookie": f"d={self._cookie}",
                "User-Agent": self._user_agent or FALLBACK_USER_AGENT,
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as response:
                data = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                raise SlackRateLimitedError(retry_after=int(exc.headers.get("Retry-After", "60") or 60)) from exc
            raise SlackApiCallError(f"{method} failed: http_{exc.code}", code=f"http_{exc.code}") from exc
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            raise SlackTransientError(f"{method} transient request failure: {exc}") from exc
        if not isinstance(data, dict) or not data.get("ok", False):
            error_code = (data or {}).get("error", "unknown_error") if isinstance(data, dict) else "unknown_error"
            raise SlackApiCallError(f"{method} failed: {error_code}", code=error_code)
        return data


class SlackSessionFallbackClient:
    """Use the pasted session; if Slack refuses the session itself, use the
    OAuth token for the rest of the pass. A dead or signed-out session costs
    speed, never the sync."""

    def __init__(self, session_client: Any, oauth_client: Any, *, logger: Any) -> None:
        self._session = session_client
        self._oauth = oauth_client
        self._logger = logger
        self._using_session = True

    def call(self, method: str, **params) -> dict[str, Any]:
        if self._using_session:
            try:
                return self._session.call(method, **params)
            except SlackApiCallError as exc:
                if exc.code not in SLACK_SESSION_REJECTED_CODES:
                    raise
                self._using_session = False
                self._logger.warning(
                    "Slack refused the pasted session (%s); polling with the OAuth token for the rest of this pass",
                    exc.code,
                )
        return self._oauth.call(method, **params)


# The short-thread backfill keeps one walk row per lane in slack_sync_state
# (object_id = the lane): the keyset it has read down to while 'running', or
# 'ok' once it reached the oldest parent, after which the lane waits out the
# cooldown before it is walked again.
THREAD_BACKFILL_WALK_TYPE = "thread_backfill_walk"
#: Drain order: live conversations Zach is in, then his archived ones, then
#: public channels he is not in (warehouse SLACK_THREAD_BACKFILL_LANES).
THREAD_BACKFILL_LANES = ("live_member", "archived_member", "live_other")
#: The recent check covers every live conversation in one read.
THREAD_BACKFILL_RECENT_LANES = ("live_member", "live_other")
#: The single walk row the lanes replaced; it covered only threads with no
#: stored reply at all, so its cursor and its verdict mean nothing now.
RETIRED_THREAD_BACKFILL_WALK_ID = "drained"
THREAD_BACKFILL_DRAINED_COOLDOWN = timedelta(hours=6)
# Every run first looks for gaps among parents this recent, ahead of the walk:
# a new gap appears here, and must not wait behind a backlog of old ones.
# Older than this is old history, for the thread walk and for a read towards a
# conversation's start alike: its messages are stored and its files are not
# (_sync_thread_refs, _read_towards_history_start).
SLACK_RECENT_HISTORY_WINDOW = timedelta(days=30)
# Parents one walk query reads, and how many such queries one run may make. The
# bound is on parents read, so a run costs the same however few are short.
THREAD_BACKFILL_SCAN_ROWS = 50_000
THREAD_BACKFILL_SCAN_PAGES = 4
#: Written as the cursor of a walk that starts at the newest parent. The upsert
#: keeps the stored cursor when given an empty one, so '' cannot rewind a walk.
THREAD_BACKFILL_WALK_START = "|"


@dataclass
class _ThreadBatch:
    """What one pass over a list of threads did, and how far it got."""

    messages_written: int = 0
    files_written: int = 0
    #: The last thread fully dealt with; None when the first one stopped it.
    last_ref: Mapping[str, Any] | None = None
    #: The run is out of budget, or a thread must be retried before moving on.
    stopped: bool = False


def _parse_thread_backfill_cursor(value: object) -> tuple[str | None, str]:
    raw = str(value or "")
    if "|" not in raw:
        return None, ""
    thread_ts, conversation_id = raw.split("|", 1)
    try:
        float(thread_ts)
    except (TypeError, ValueError):
        return None, ""
    return thread_ts, conversation_id


def _state_updated_at(state: Mapping[str, Any]) -> datetime | None:
    value = state.get("updated_at")
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return None


class SlackSyncRunner:
    def __init__(
        self,
        *,
        settings: Settings,
        warehouse,
        logger,
        client_factory: Callable[[SlackAccount], Any] | None = None,
        now: Callable[[], datetime] | None = None,
        sleep: Callable[[int], None] | None = None,
        history_window: timedelta | None = None,
        sync_users: bool = True,
        user_page_limit: int | None = None,
        user_sync_budget: timedelta | None = None,
        user_page_interval_seconds: float = 0.0,
        sync_members: bool = True,
        freshness_priority: bool = False,
        use_existing_conversations: bool = False,
        include_archived_conversations: bool = False,
        archived_only: bool = False,
        conversation_types: tuple[str, ...] = (),
        unconfirmed_start_only: bool = False,
        history_page_limit: int | None = None,
        on_account_started: Callable[[str, str], None] | None = None,
        zero_messages_only: bool = False,
        skip_known_errors: bool = False,
        conversation_limit: int | None = None,
        conversation_page_limit: int | None = None,
        discover_new_direct_conversations: bool = False,
        sync_thread_replies: bool = True,
        sync_thread_replies_only: bool = False,
        sync_members_only: bool = False,
        sync_public_sweep_only: bool = False,
        sweep_hot_within_days: int = 7,
        sweep_hot_limit: int = 0,
        sweep_cold_limit: int = 0,
        sync_conversations_only: bool = False,
        sync_conversation_info_only: bool = False,
        skip_completed_full: bool = False,
        skip_completed_threads: bool = False,
        thread_order: str = "recent",
        thread_limit: int | None = None,
        thread_since_days: int | None = None,
        thread_missing_replies_only: bool = False,
        thread_call_limit: int | None = None,
        max_rate_limit_sleep_seconds: int | None = None,
        max_transient_attempts: int = 8,
        freshness_window_by_type: Mapping[str, timedelta] | None = None,
        freshness_limit_by_type: Mapping[str, int] | None = None,
        freshness_warm_window: timedelta | None = None,
        freshness_due_intervals: tuple[timedelta, timedelta, timedelta] | None = None,
        freshness_cool_window: timedelta = SLACK_FRESHNESS_COOL_WINDOW,
        freshness_pass_budget: timedelta | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._settings = settings
        self._warehouse = warehouse
        self._logger = logger
        self._client_factory = client_factory or (lambda account: SlackWebApiClient(account.token))
        self._now = now or (lambda: datetime.now(tz=UTC))
        self._sleep = sleep or time.sleep
        self._history_window = history_window
        self._sync_users_enabled = sync_users
        self._user_page_limit = user_page_limit
        # How long one run may walk users.list before it stops at a committed
        # cursor for the next run to continue. None walks to the end.
        self._user_sync_budget = user_sync_budget
        # Minimum wall-clock spacing between consecutive users.list pages so
        # fast responses do not burst past Slack's Tier 2 (20 req/min) limit.
        self._user_page_interval_seconds = max(0.0, float(user_page_interval_seconds))
        self._sync_members_enabled = sync_members
        self._freshness_priority = freshness_priority
        self._use_existing_conversations = use_existing_conversations
        self._include_archived_conversations = include_archived_conversations
        self._archived_only = archived_only
        self._conversation_types = conversation_types
        self._unconfirmed_start_only = unconfirmed_start_only
        # conversations.history pages one run may spend reading towards starts:
        # what keeps a backlog of long histories from taking the calls the
        # freshness pass polls people's DMs with. None: the run has no allowance
        # of its own, only the limit per read and the rate limit. A forced full
        # sync has neither: it reads every conversation from the top to its end,
        # and only the rate limit stops it.
        self._history_pages_left = None if settings.slack_force_full_sync else history_page_limit
        # Called with (account, team_id) once Slack accepted the account, before
        # any work: how a stage is recorded as tried even if this run is killed.
        self._on_account_started = on_account_started
        self._zero_messages_only = zero_messages_only
        self._skip_known_errors = skip_known_errors
        self._conversation_limit = conversation_limit
        self._conversation_page_limit = conversation_page_limit
        # List DMs, group DMs and private channels each freshness pass to find
        # ones never cached (see _discover_unlisted_direct_conversations).
        self._discover_new_direct_conversations = discover_new_direct_conversations
        self._sync_thread_replies = sync_thread_replies
        self._sync_thread_replies_only = sync_thread_replies_only
        self._sync_members_only = sync_members_only
        self._sync_public_sweep_only = sync_public_sweep_only
        self._sweep_hot_within_days = sweep_hot_within_days
        self._sweep_hot_limit = sweep_hot_limit
        self._sweep_cold_limit = sweep_cold_limit
        self._sync_conversations_only = sync_conversations_only
        self._sync_conversation_info_only = sync_conversation_info_only
        self._skip_completed_full = skip_completed_full
        self._skip_completed_threads = skip_completed_threads
        self._thread_order = thread_order
        self._thread_limit = thread_limit
        self._thread_since_days = thread_since_days
        self._thread_missing_replies_only = thread_missing_replies_only
        # conversations.replies pages the thread stages may request in one run.
        # A thread count alone does not bound a run: one very long thread can be
        # thousands of pages. A thread cut off here resumes where it stopped.
        self._thread_calls_left = thread_call_limit
        self._max_rate_limit_sleep_seconds = max_rate_limit_sleep_seconds
        self._rate_limit_sleep_seconds = 0
        self._max_transient_attempts = max_transient_attempts
        # The freshness pass serves every conversation type from ONE runner so
        # the fixed per-runner cost (ensure_slack_tables, the full sync-state
        # read, auth.test, the inbox_items refresh) is paid once, not four
        # times; these maps carry the window and candidate cap each priority
        # group used to get from its own runner. A type absent from a map falls
        # back to history_window / conversation_limit.
        self._freshness_window_by_type = dict(freshness_window_by_type or {})
        self._freshness_limit_by_type = dict(freshness_limit_by_type or {})
        # The blanket poll's middle tier: conversations whose cursor sits inside
        # this window are taken after the ones active inside the freshness
        # window and before everything older. None collapses it into the rest.
        self._freshness_warm_window = freshness_warm_window
        # How long a blanket poll waits before asking a quiet conversation again:
        # (warm, cool, cold). Warm is active inside the warm window, cool inside
        # the cool window, cold older. Conversations active inside the freshness
        # window are polled every pass.
        self._freshness_due_intervals = freshness_due_intervals or SLACK_FRESHNESS_DUE_INTERVALS
        self._freshness_cool_window = freshness_cool_window
        # How long one freshness pass may spend polling. With the pasted
        # session a pass is no longer stopped by the OAuth token's rate limit,
        # so without this a backlog of thousands would hold the job for twenty
        # minutes while hot DMs waited behind it.
        self._freshness_pass_budget = freshness_pass_budget
        self._monotonic = monotonic

    def sync_all(self) -> list[SlackSyncSummary]:
        self._warehouse.ensure_slack_tables()
        # Every row but threads: all conversation polling state (S1) and the
        # stage cursors. Threads are nearly all of the table; the thread stage
        # fetches only its own batch (_sync_account_thread_replies).
        state_by_key = self._warehouse.load_slack_non_thread_sync_state()
        summaries: list[SlackSyncSummary] = []
        failures: list[str] = []

        for account in self._settings.slack_accounts:
            client = self._client_factory(account)
            try:
                summary = self._sync_account(account=account, client=client, state_by_key=state_by_key)
                self._warehouse.refresh_slack_account_state_items(
                    account=summary.account,
                    team_id=summary.team_id,
                    synced_at=self._now(),
                )
                summaries.append(summary)
            except Exception as exc:
                failures.append(f"{account.account}: {exc}")
                continue

        if failures:
            raise RuntimeError("Slack sync failed for: " + "; ".join(failures))
        return summaries

    def validate_all(self) -> list[dict[str, object]]:
        results = []
        for account in self._settings.slack_accounts:
            client = self._client_factory(account)
            auth = self._call(client, "auth.test")
            team = self._call(client, "team.info")
            results.append(
                {
                    "account": account.account,
                    "team_id": auth.get("team_id"),
                    "team": auth.get("team"),
                    "domain": (team.get("team") or {}).get("domain") if isinstance(team.get("team"), Mapping) else None,
                }
            )
        return results

    def _sync_account(self, *, account: SlackAccount, client, state_by_key: Mapping[tuple[str, str, str, str], Any]) -> SlackSyncSummary:
        synced_at = self._now()
        sync_version = sync_version_from_datetime(synced_at)
        auth = self._call(client, "auth.test")
        team_id = str(account.team_id or auth.get("team_id", ""))
        if not team_id:
            raise RuntimeError("Slack auth.test did not return team_id")
        if self._on_account_started is not None:
            self._on_account_started(account.account, team_id)
        team_info = self._call(client, "team.info")

        self._warehouse.insert_slack_teams(
            [team_to_row(account=account.account, auth_payload=auth, team_payload=team_info.get("team", {}), synced_at=synced_at)]
        )
        self._warehouse.insert_slack_account_identities(
            [slack_account_identity_to_row(account=account.account, team_id=team_id, auth_payload=auth, synced_at=synced_at)]
        )

        if self._sync_conversations_only:
            conversations = self._refresh_active_conversations(
                account=account.account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                state_by_key=state_by_key,
            )
            return SlackSyncSummary(
                account=account.account,
                team_id=team_id,
                sync_type="conversation_refresh",
                conversations_seen=len(conversations),
                messages_written=0,
                users_written=0,
                files_written=0,
            )

        if self._sync_conversation_info_only:
            return self._sync_account_conversation_info(
                account=account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
            )

        if self._sync_thread_replies_only:
            return self._sync_account_thread_replies(
                account=account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                sync_version=sync_version,
                state_by_key=state_by_key,
            )

        if self._sync_public_sweep_only:
            return self._sync_account_public_sweep(
                account=account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                sync_version=sync_version,
                state_by_key=state_by_key,
            )

        if self._sync_members_only:
            return self._sync_account_members(
                account=account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                sync_version=sync_version,
            )

        if self._freshness_priority:
            return self._sync_account_freshness_priority(
                account=account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                sync_version=sync_version,
                state_by_key=state_by_key,
            )

        users_written = 0
        if self._sync_users_enabled:
            users_written = self._sync_users(
                account=account.account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                state_by_key=state_by_key,
            )

        conversation_pages: Iterator[list[object]]
        if self._use_existing_conversations:
            existing_conversations = self._warehouse.load_slack_conversation_payloads(
                account=account.account,
                team_id=team_id,
                include_archived=self._include_archived_conversations,
                archived_only=self._archived_only,
                conversation_types=self._conversation_types,
                unconfirmed_start_only=self._unconfirmed_start_only,
                retry_failed_before=self._now() - SLACK_HISTORY_START_RETRY_INTERVAL,
                zero_messages_only=self._zero_messages_only,
                skip_known_errors=self._skip_known_errors,
                limit=self._conversation_limit,
            )
            self._logger.info(
                "Loaded %s cached Slack conversations for %s",
                len(existing_conversations),
                account.account,
            )
            conversation_pages = chunked_objects(existing_conversations, self._settings.slack_page_size)
        else:
            conversation_pages = iter_cursor_pages(
                client,
                "conversations.list",
                "channels",
                limit=self._settings.slack_page_size,
                call=self._call,
                types=SLACK_CONVERSATION_TYPES,
                exclude_archived="false",
            )

        conversations_seen = 0
        messages_written = 0
        files_written = 0
        sync_type = "full"
        for conversations in conversation_pages:
            conversation_rows = [
                conversation_to_row(
                    account=account.account,
                    team_id=team_id,
                    conversation=conversation,
                    synced_at=synced_at,
                )
                for conversation in conversations
                if isinstance(conversation, Mapping)
            ]
            if not self._use_existing_conversations:
                self._warehouse.insert_slack_conversations(conversation_rows)
            conversations_seen += len(conversation_rows)
            self._logger.info("Discovered %s Slack conversations for %s so far", conversations_seen, account.account)

            low_water_by_id = self._history_floor_by_conversation(
                account=account.account,
                team_id=team_id,
                conversations=conversations,
                state_by_key=state_by_key,
            )
            for conversation in conversations:
                if not isinstance(conversation, Mapping) or not conversation.get("id"):
                    continue
                conversation_id = str(conversation["id"])
                state = state_by_key.get((account.account, team_id, "conversation", conversation_id))
                if self._skip_completed_full and self._history_start_confirmed(state):
                    continue
                if self._history_pages_left is not None and self._history_pages_left <= 0:
                    break
                if self._sync_members_enabled and self._history_window is None:
                    self._sync_members(
                        account=account.account,
                        team_id=team_id,
                        conversation_id=conversation_id,
                        client=client,
                        synced_at=synced_at,
                        sync_version=sync_version,
                    )
                history_floor = low_water_by_id.get(conversation_id)
                if history_floor is not None:
                    # History below what we hold is missing: the conversation
                    # was first read through a freshness window, or its full
                    # read was cut short. Walk downward from the oldest
                    # stored message instead of topping up from the cursor --
                    # the top-up is what left eight member channels holding
                    # nothing before the day they were discovered.
                    sync_type = "backfill"
                    try:
                        result = self._read_towards_history_start(
                            account=account.account,
                            team_id=team_id,
                            conversation_id=conversation_id,
                            client=client,
                            synced_at=synced_at,
                            sync_version=sync_version,
                            latest_ts=history_floor,
                        )
                    except SlackRateLimitBudgetExceeded as exc:
                        if self._skip_known_errors:
                            self._logger.warning(
                                "Stopping Slack conversation backfill for %s after rate limit budget was exhausted at %s: %s",
                                account.account,
                                conversation_id,
                                exc,
                            )
                            return SlackSyncSummary(
                                account=account.account,
                                team_id=team_id,
                                sync_type=sync_type,
                                conversations_seen=conversations_seen,
                                messages_written=messages_written,
                                users_written=users_written,
                                files_written=files_written,
                            )
                        raise
                    except SlackApiCallError as exc:
                        self._handle_conversation_sync_error(
                            account=account.account,
                            team_id=team_id,
                            conversation_id=conversation_id,
                            sync_type="backfill",
                            exc=exc,
                            synced_at=synced_at,
                            sync_version=sync_version,
                        )
                        continue
                    messages_written += result["messages_written"]
                    files_written += result["files_written"]
                    continue
                # Coverage exists to reach the start: with no floor to read below,
                # it reads from the top, whatever cursor the state row carries.
                oldest_ts = None if self._unconfirmed_start_only else self._oldest_ts_for_conversation(state)
                if oldest_ts is not None and not conversation_may_have_activity_since(
                    conversation,
                    oldest_ts,
                    cursor_ts=self._state_cursor_ts(state),
                ):
                    continue
                if oldest_ts is not None:
                    sync_type = "partial"
                try:
                    result = self._sync_conversation_messages(
                        account=account.account,
                        team_id=team_id,
                        conversation_id=conversation_id,
                        client=client,
                        synced_at=synced_at,
                        sync_version=sync_version,
                        oldest_ts=oldest_ts,
                    )
                except SlackRateLimitBudgetExceeded as exc:
                    if self._skip_known_errors:
                        self._logger.warning(
                            "Stopping Slack conversation sync for %s after rate limit budget was exhausted at %s: %s",
                            account.account,
                            conversation_id,
                            exc,
                        )
                        return SlackSyncSummary(
                            account=account.account,
                            team_id=team_id,
                            sync_type=sync_type,
                            conversations_seen=conversations_seen,
                            messages_written=messages_written,
                            users_written=users_written,
                            files_written=files_written,
                        )
                    raise
                except SlackApiCallError as exc:
                    self._handle_conversation_sync_error(
                        account=account.account,
                        team_id=team_id,
                        conversation_id=conversation_id,
                        sync_type="partial" if oldest_ts is not None else "full",
                        exc=exc,
                        synced_at=synced_at,
                        sync_version=sync_version,
                    )
                    continue
                messages_written += result["messages_written"]
                files_written += result["files_written"]
            self._logger.info(
                "Synced %s Slack messages across %s conversations for %s so far",
                messages_written,
                conversations_seen,
                account.account,
            )

        return SlackSyncSummary(
            account=account.account,
            team_id=team_id,
            sync_type=sync_type,
            conversations_seen=conversations_seen,
            messages_written=messages_written,
            users_written=users_written,
            files_written=files_written,
        )

    def _record_conversation_error(
        self,
        *,
        account: str,
        team_id: str,
        conversation_id: str,
        sync_type: str,
        status: str,
        error: str,
        synced_at: datetime,
        sync_version: int,
    ) -> None:
        self._warehouse.insert_slack_sync_state(
            account=account,
            team_id=team_id,
            object_type="conversation",
            object_id=conversation_id,
            cursor_ts="",
            last_sync_type=sync_type,
            status=status,
            error=error,
            updated_at=synced_at,
            sync_version=sync_version,
        )

    def _handle_conversation_sync_error(
        self,
        *,
        account: str,
        team_id: str,
        conversation_id: str,
        sync_type: str,
        exc: SlackApiCallError,
        synced_at: datetime,
        sync_version: int,
    ) -> None:
        """Record a per-conversation Slack API failure and keep the run going.

        A single bad conversation (e.g. a deleted/archived channel returning
        channel_not_found) must never abort the whole sync window. We persist the
        failure to slack_sync_state and, when it means the channel is gone for
        good, record the terminal 'gone' status and mark the channel inactive so
        later passes stop polling it.
        """
        gone = exc.code in SLACK_CONVERSATION_GONE_CODES
        self._record_conversation_error(
            account=account,
            team_id=team_id,
            conversation_id=conversation_id,
            sync_type=sync_type,
            status=SLACK_SYNC_STATE_GONE if gone else "error",
            error=str(exc),
            synced_at=synced_at,
            sync_version=sync_version,
        )
        if gone:
            self._warehouse.mark_slack_conversation_inactive(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
            )
            self._logger.warning(
                "Marked Slack conversation %s inactive after %s: %s",
                conversation_id,
                exc.code,
                exc,
            )
        else:
            self._logger.warning("Could not sync Slack conversation %s: %s", conversation_id, exc)

    def _discover_unlisted_direct_conversations(
        self,
        *,
        account: str,
        team_id: str,
        client,
        synced_at: datetime,
        conversations: list,
    ) -> tuple[list, dict[str, float]]:
        """List every DM, group DM and private channel, and add the ones never cached.

        Also returns each listed conversation's `updated` (seconds), which is how
        the pass learns that a DM that never held a message got its first one:
        Slack moves `updated` to the first message (see _sync_account_freshness_priority).

        Nothing else names a conversation created since the paged discovery walk
        last passed (the client.counts change feed that did was refused with
        `team_is_restricted` on 2026-10-01 and removed), and that walk covers a
        few 200-row pages a run across four rotating types: group DMs created on
        2026-09-30 waited ~8 hours to land. These three types are ~6,700
        conversations, so the whole list is about eight calls at 1,000 a page --
        conversations.list, not the conversations.history budget the polls spend.
        Only genuinely new ids are written, so the walk does not rewrite thousands
        of rows every five minutes. A failure here never fails the pass.
        """
        listed: list[Mapping[str, object]] = []
        listed_updated: dict[str, float] = {}
        try:
            for page, _cursor in iter_cursor_pages_with_cursor(
                client,
                "conversations.list",
                "channels",
                limit=SLACK_DIRECT_DISCOVERY_PAGE_SIZE,
                call=self._call,
                types=SLACK_DIRECT_DISCOVERY_TYPES,
                exclude_archived="true",
            ):
                listed.extend(item for item in page if isinstance(item, Mapping) and item.get("id"))
        except (SlackApiCallError, SlackRateLimitBudgetExceeded) as exc:
            self._logger.warning("Could not list Slack direct conversations for discovery: %s", exc)
            if not listed:
                return conversations, listed_updated
        for item in listed:
            updated = conversation_updated_ts(item)
            if updated is not None:
                listed_updated[str(item["id"])] = updated
        if not listed or not hasattr(self._warehouse, "load_slack_known_conversation_ids"):
            return conversations, listed_updated
        known = self._warehouse.load_slack_known_conversation_ids(
            account=account,
            team_id=team_id,
            conversation_ids=[str(item["id"]) for item in listed],
        )
        new = [item for item in listed if str(item["id"]) not in known]
        if not new:
            return conversations, listed_updated
        self._warehouse.insert_slack_conversations(
            [
                conversation_to_row(account=account, team_id=team_id, conversation=item, synced_at=synced_at)
                for item in new
            ]
        )
        self._logger.info(
            "Discovered %s Slack direct conversations by listing them for %s", len(new), account
        )
        for item in new:
            if self._conversation_types and conversation_type(item) not in self._conversation_types:
                continue
            conversations = [*conversations, item]
        return conversations, listed_updated

    def _sync_account_freshness_priority(
        self,
        *,
        account: SlackAccount,
        team_id: str,
        client,
        synced_at: datetime,
        sync_version: int,
        state_by_key: Mapping[tuple[str, str, str, str], Any],
    ) -> SlackSyncSummary:
        if self._use_existing_conversations:
            conversations = self._warehouse.load_slack_conversation_payloads(
                account=account.account,
                team_id=team_id,
                include_archived=False,
                archived_only=False,
                conversation_types=self._conversation_types,
            )
            self._logger.info("Freshness loaded %s cached active Slack conversations for %s", len(conversations), account.account)
            listed_updated: dict[str, float] = {}
            if self._discover_new_direct_conversations:
                conversations, listed_updated = self._discover_unlisted_direct_conversations(
                    account=account.account,
                    team_id=team_id,
                    client=client,
                    synced_at=synced_at,
                    conversations=conversations,
                )
        else:
            conversations = self._refresh_active_conversations(
                account=account.account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
            )
            listed_updated = {}

        self._warehouse.mark_slack_history_start_pending(account=account.account, team_id=team_id, at=synced_at)

        # Conversations whose own cursor was lost — e.g. clobbered to '' by the
        # pre-"Preserve Slack cursor on empty partial sync" empty-window bug, which
        # overwrote real cursors with an empty string — have no cursor to trust, so the
        # activity sort and gate below fall back to a stale cached `latest.ts`/`updated`.
        # That buries the conversation under the conversation_limit and (for IMs, whose
        # only message path is this freshness pass) freezes it forever even though we
        # already hold its history. Derive a fallback cursor from the high-water mark of
        # the messages we have stored so such a conversation self-heals: it is ranked by
        # real progress, included by the activity gate, and backfilled from that mark.
        missing_cursor_ids = [
            str(conversation["id"])
            for conversation in conversations
            if isinstance(conversation, Mapping)
            and conversation.get("id")
            and self._state_cursor_ts(
                state_by_key.get((account.account, team_id, "conversation", str(conversation["id"])))
            )
            is None
        ]
        derived_cursors: dict[str, float] = {}
        if missing_cursor_ids and hasattr(self._warehouse, "load_slack_conversation_message_high_water"):
            derived_cursors = self._warehouse.load_slack_conversation_message_high_water(
                account=account.account,
                team_id=team_id,
                conversation_ids=missing_cursor_ids,
            )

        def _conversation_cursor_ts(conversation: Mapping[str, object]) -> float | None:
            conversation_id = conversation.get("id")
            if not conversation_id:
                return None
            state = state_by_key.get((account.account, team_id, "conversation", str(conversation_id)))
            cursor_ts = self._state_cursor_ts(state)
            if cursor_ts is not None and cursor_ts > 0:
                return cursor_ts
            # No stored cursor (never synced, or clobbered): use the high-water mark of
            # messages we already have, if any. A never-synced conversation has no
            # messages and so no derived cursor, preserving its latest.ts-gated behavior.
            return derived_cursors.get(str(conversation_id))

        epoch = datetime(1970, 1, 1, tzinfo=UTC)

        def _last_polled(conversation: Mapping[str, object]) -> float:
            state = state_by_key.get((account.account, team_id, "conversation", str(conversation["id"])))
            updated = state.get("updated_at") if isinstance(state, Mapping) else None
            if not isinstance(updated, datetime) or updated <= epoch:
                return float("-inf")
            if updated.tzinfo is None:
                updated = updated.replace(tzinfo=UTC)
            return updated.timestamp()

        def _never_read(conversation: Mapping[str, object]) -> bool:
            # Whichever path stored it, and however many passes ago: no poll of
            # it has been recorded and it holds no message.
            return (
                _last_polled(conversation) == float("-inf")
                and _conversation_cursor_ts(conversation) is None
            )

        priority_groups = (
            ("im",),
            ("mpim",),
            ("private_channel",),
            ("public_channel",),
        )
        messages_written = 0
        files_written = 0
        conversations_seen = 0
        # One plan entry per candidate: (conversation, group, window oldest_ts).
        planned: list[tuple[Mapping[str, object], tuple[str, ...], float]] = []
        for group in priority_groups:
            oldest_ts = self._freshness_oldest_ts(group[0])
            group_limit = self._freshness_limit_by_type.get(group[0], self._conversation_limit)
            group_conversations = [
                conversation
                for conversation in conversations
                if isinstance(conversation, Mapping) and conversation_type(conversation) in group
            ]
            group_conversations.sort(
                key=lambda conversation: conversation_activity_ts(
                    conversation,
                    cursor_ts=_conversation_cursor_ts(conversation),
                ),
                reverse=True,
            )
            if group_limit is not None:
                if group[0] == "public_channel":
                    # The public cap is for workspace chatter. A public channel
                    # Zach is in is his conversation: his own channel ranked
                    # 223rd of 14,562 by activity on 2026-10-17, so the cap of
                    # 100 dropped it from every pass and the sweep reached it
                    # nine hours late. Member channels are never capped.
                    members = [c for c in group_conversations if _public_member(c)]
                    others = [c for c in group_conversations if not _public_member(c)]
                    group_conversations = members + others[:group_limit]
                else:
                    group_conversations = group_conversations[:group_limit]
            for conversation in group_conversations:
                if not conversation.get("id"):
                    continue
                # A conversation never read is exempt from the activity gate: the
                # gate falls back to the cached `latest.ts` when there is no
                # cursor, and a DM created an hour outside the window would be
                # skipped on exactly the pass that should first read it.
                # Public channels keep the gate: the sweep and coverage read them.
                if not (_never_read(conversation) and group[0] != "public_channel") and not conversation_may_have_activity_since(
                    conversation,
                    oldest_ts,
                    cursor_ts=_conversation_cursor_ts(conversation),
                ):
                    continue
                planned.append((conversation, group, oldest_ts))

        # Nothing tells PDW which conversations moved, and the shared rate
        # budget ends a pass after a few hundred conversations.history calls.
        # Walking the types in priority order spent that budget on the same
        # recently active DMs every pass (from 2026-09-21, 164 of 219 group-DM
        # messages in a week never landed); taking them in activity tiers still
        # never reached anything quiet for a fortnight. So candidates are
        # scheduled by when each is due; every poll is stamped below, so the
        # next pass starts where this one's budget ran out.
        now_ts = synced_at.timestamp()
        warm_floor = (
            now_ts - self._freshness_warm_window.total_seconds()
            if self._freshness_warm_window is not None
            else None
        )
        cool_floor = now_ts - self._freshness_cool_window.total_seconds()
        dm_intervals = tuple(interval.total_seconds() for interval in self._freshness_due_intervals)
        channel_intervals = tuple(
            interval.total_seconds() for interval in SLACK_FRESHNESS_CHANNEL_DUE_INTERVALS
        )
        type_rank = {group: index for index, group in enumerate(priority_groups)}

        def _never_written(conversation: Mapping[str, object]) -> bool:
            # Polled, and still holding no message: no cursor and no stored
            # message to derive one from.
            return (
                _conversation_cursor_ts(conversation) is None
                and _last_polled(conversation) != float("-inf")
            )

        def _first_contact(conversation: Mapping[str, object]) -> bool:
            # Slack moves a DM's `updated` to its first message: of 14 first
            # messages in 30 days in DMs opened 39-338 days earlier,
            # conversations.list showed `updated` equal to the first message in
            # 10 and at or after it in 12 (2026-11-11), while it never moved for
            # any of the 2,198 still untouched. The pass lists them every five
            # minutes anyway, so a first message is noticed by the next pass.
            updated = listed_updated.get(str(conversation["id"]))
            return updated is not None and updated >= _last_polled(conversation)

        def _hot(conversation: Mapping[str, object], oldest_ts: float) -> bool:
            state = state_by_key.get((account.account, team_id, "conversation", str(conversation["id"])))
            if _never_read(conversation) and not self._history_start_failed(state):
                # One whose read already failed goes by its activity, or it
                # would come before every hot chat on every pass.
                return True
            if _never_written(conversation):
                return _first_contact(conversation)
            return conversation_activity_ts(
                conversation, cursor_ts=_conversation_cursor_ts(conversation)
            ) >= oldest_ts

        def _interval(conversation: Mapping[str, object], kind: str, oldest_ts: float) -> float:
            if _never_written(conversation):
                # conversations.list's `updated` is metadata, not a message.
                # A first message is caught by _first_contact; this rotation is
                # the backstop for one Slack does not mark, short while the
                # conversation is new and a first message is likely.
                created = float(str(conversation.get("created") or 0))
                if abs(now_ts - created) < SLACK_FRESHNESS_YOUNG_WINDOW.total_seconds():
                    return SLACK_FRESHNESS_YOUNG_EMPTY_INTERVAL.total_seconds()
                return SLACK_FRESHNESS_NEVER_WRITTEN_INTERVAL.total_seconds()
            warm, cool, cold = (
                channel_intervals if kind in ("private_channel", "public_channel") else dm_intervals
            )
            activity = conversation_activity_ts(
                conversation, cursor_ts=_conversation_cursor_ts(conversation)
            )
            if kind == "public_channel" and _public_member(conversation):
                # Active member public channels (inside their freshness window)
                # are polled every ten minutes rather than every pass; quieter
                # warm ones use SLACK_FRESHNESS_PUBLIC_MEMBER_WARM_INTERVAL.
                if activity >= oldest_ts:
                    return warm
                if warm_floor is not None and activity >= warm_floor:
                    return SLACK_FRESHNESS_PUBLIC_MEMBER_WARM_INTERVAL.total_seconds()
                if activity >= cool_floor:
                    return cool
                return cold
            if warm_floor is not None and activity >= warm_floor:
                return warm
            if activity >= cool_floor:
                return cool
            return cold

        # Polling every candidate in tier order spent each pass on the ~250
        # conversations active in the last fortnight and never reached the
        # rest: on 2026-10-01 only 108 of 3,717 DMs and 114 of 2,889 group
        # DMs had been polled in 24 hours, and a group DM quiet since 09-10
        # took 28 hours to land. So a conversation active inside the window
        # is polled every pass, and every other one is due again after an
        # interval set by how recently it was active; the most overdue go
        # first, and one not yet due is not polled, which is what leaves
        # budget for the quiet ones. Every poll is stamped below.
        #
        # The pass is a permanent backlog on the OAuth token: every pass from
        # 2026-11-10 to 11-11 stopped at the rate limit after 209-249 polls
        # with 789-1,214 due. So the order is a priority, in four lanes:
        #
        #   0. hot DMs, group DMs and private channels, and a never-written DM
        #      whose listed `updated` moved (a first message) -- every pass;
        #   1. due DMs and group DMs, most overdue first -- a person is waiting
        #      on the other end. Ordered only by how overdue, warm DMs waited
        #      behind channels as overdue as themselves and were polled p50 24 /
        #      p95 39 minutes apart against a 15-minute interval; im landing
        #      read p95 2,626s;
        #   2. channels Zach is in -- private channels and member public
        #      channels, due on SLACK_FRESHNESS_CHANNEL_DUE_INTERVALS -- by how
        #      overdue, sharing what is left. A member public channel is never
        #      polled every pass (33 of them took a seventh of every pass on
        #      2026-11-11);
        #   3. public channels he is not in: ~95 polls a pass went to that
        #      chatter while due DMs waited (2026-10-03). The public sweep covers
        #      what a pass misses.
        scheduled = []
        for entry in planned:
            conversation, group, oldest_ts = entry
            kind = group[0]
            hot = _hot(conversation, oldest_ts)
            if kind == "public_channel" and _public_member(conversation):
                # Due on the channel interval like a private channel, never
                # every pass: 33 active ones took a seventh of every pass.
                hot = False
            if kind == "public_channel":
                lane = 2 if _public_member(conversation) else 3
            elif hot:
                lane = 0
            elif kind in ("im", "mpim"):
                lane = 1
            else:
                lane = 2
            if hot:
                due = _last_polled(conversation)
            else:
                due = _last_polled(conversation) + _interval(conversation, kind, oldest_ts)
                # Due before the next pass would get to it: passes start every
                # five minutes give or take half a minute, so a DM due ten
                # minutes after its poll was often checked seconds early by the
                # pass two ticks on and polled a third tick later -- warm DMs
                # every ~15 minutes, not 10 (2026-11-11).
                if due > now_ts + SLACK_FRESHNESS_DUE_TOLERANCE.total_seconds():
                    continue
            scheduled.append(((lane, due, type_rank[group]), entry))
        scheduled.sort(key=lambda item: item[0])
        planned = [entry for _key, entry in scheduled]

        written_by_type: dict[str, int] = {}
        planned_by_type: dict[str, int] = {}
        for _conversation, group, _oldest in planned:
            planned_by_type[group[0]] = planned_by_type.get(group[0], 0) + 1
        pass_started = self._monotonic()
        for conversation, group, oldest_ts in planned:
            if (
                self._freshness_pass_budget is not None
                and self._monotonic() - pass_started >= self._freshness_pass_budget.total_seconds()
            ):
                self._logger.info(
                    "Stopping Slack freshness pass for %s at its %ss time budget (%s of %s candidates polled)",
                    account.account,
                    int(self._freshness_pass_budget.total_seconds()),
                    conversations_seen,
                    len(planned),
                )
                break
            cursor_ts = _conversation_cursor_ts(conversation)
            # Resume from our own cursor when it predates the freshness window so a
            # conversation that fell behind (e.g. was skipped while its cached
            # latest.ts was stale) is caught up in full, not just over the last
            # window. For healthy conversations the cursor sits inside the window, so
            # this is the normal window fetch.
            conversation_oldest_ts: float | None = oldest_ts
            if cursor_ts is not None and 0 < cursor_ts < oldest_ts:
                conversation_oldest_ts = cursor_ts
            elif cursor_ts is None:
                # We hold nothing for it, so a window is not a top-up, it is a
                # truncation. True however often it was polled: a chat read
                # while empty is still unread. Costs the same one call.
                conversation_oldest_ts = None
            conversations_seen += 1
            try:
                result = self._sync_conversation_messages(
                    account=account.account,
                    team_id=team_id,
                    conversation_id=str(conversation["id"]),
                    client=client,
                    synced_at=synced_at,
                    sync_version=sync_version,
                    oldest_ts=conversation_oldest_ts,
                )
            except SlackRateLimitBudgetExceeded as exc:
                if not self._skip_known_errors:
                    raise
                # The per-runner rate-limit budget is shared, so once it is
                # exhausted every remaining conversation in this pass would
                # also trip it. Stop gracefully instead of failing the run:
                # each conversation persists its history cursor as it goes
                # (see _sync_conversation_messages), so the next freshness
                # pass resumes from where this one left off.
                self._logger.warning(
                    "Stopping Slack freshness sync for %s after rate limit budget was exhausted at %s "
                    "(%s of %s candidates polled): %s",
                    account.account,
                    conversation["id"],
                    conversations_seen - 1,
                    len(planned),
                    exc,
                )
                return SlackSyncSummary(
                    account=account.account,
                    team_id=team_id,
                    sync_type="freshness_priority",
                    conversations_seen=conversations_seen,
                    messages_written=messages_written,
                    users_written=0,
                    files_written=files_written,
                )
            except SlackApiCallError as exc:
                # A single unreachable channel (deleted/archived/left) must not
                # abort the whole freshness window: record it, mark it inactive
                # if it is gone for good, and move on to the next conversation.
                self._handle_conversation_sync_error(
                    account=account.account,
                    team_id=team_id,
                    conversation_id=str(conversation["id"]),
                    sync_type="partial",
                    exc=exc,
                    synced_at=synced_at,
                    sync_version=sync_version,
                )
                continue
            # A poll that found nothing writes no cursor, and the schedule above
            # orders by the last poll: without this stamp a quiet conversation
            # would be first in line on every pass.
            self._warehouse.touch_slack_conversation_sync_state(
                account=account.account,
                team_id=team_id,
                conversation_id=str(conversation["id"]),
                updated_at=synced_at,
                sync_version=sync_version,
            )
            messages_written += result["messages_written"]
            files_written += result["files_written"]
            written_by_type[group[0]] = written_by_type.get(group[0], 0) + result["messages_written"]
        for group in priority_groups:
            self._logger.info(
                "Freshness synced %s Slack messages from %s %s conversations for %s",
                written_by_type.get(group[0], 0),
                planned_by_type.get(group[0], 0),
                ",".join(group),
                account.account,
            )

        users_written = 0
        if self._sync_users_enabled:
            users_written = self._sync_users(
                account=account.account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                state_by_key=state_by_key,
            )

        return SlackSyncSummary(
            account=account.account,
            team_id=team_id,
            sync_type="freshness_priority",
            conversations_seen=conversations_seen,
            messages_written=messages_written,
            users_written=users_written,
            files_written=files_written,
        )

    def _refresh_active_conversations(
        self,
        *,
        account: str,
        team_id: str,
        client,
        synced_at: datetime,
        state_by_key: Mapping[tuple[str, str, str, str], Any] | None = None,
    ) -> list[object]:
        types = ",".join(self._conversation_types) if self._conversation_types else SLACK_CONVERSATION_TYPES
        start_cursor = self._stored_conversation_list_cursor(
            account=account, team_id=team_id, types=types, state_by_key=state_by_key
        )
        try:
            conversations, next_cursor = self._walk_conversation_list(
                account=account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                types=types,
                start_cursor=start_cursor,
            )
        except SlackApiCallError as exc:
            # Slack cursors expire. A rejected one must restart the walk rather
            # than wedge discovery for this conversation type forever.
            if not start_cursor or str(getattr(exc, "code", "")) not in SLACK_INVALID_CURSOR_CODES:
                raise
            self._logger.warning(
                "Slack %s conversation cursor was rejected (%s); restarting the walk", types, getattr(exc, "code", "")
            )
            conversations, next_cursor = self._walk_conversation_list(
                account=account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                types=types,
                start_cursor="",
            )

        # An empty next cursor means the walk reached the end of the list, so the
        # next pass starts over at page 1 and keeps cycling. That has to be
        # recorded in `status` rather than by blanking cursor_ts — see
        # SLACK_CONVERSATION_LIST_COMPLETE.
        self._warehouse.insert_slack_sync_state(
            account=account,
            team_id=team_id,
            object_type=SLACK_CONVERSATION_LIST_STATE_TYPE,
            object_id=types,
            cursor_ts=next_cursor,
            last_sync_type="conversation_refresh",
            status="ok" if next_cursor else SLACK_CONVERSATION_LIST_COMPLETE,
            error="",
            updated_at=synced_at,
            sync_version=sync_version_from_datetime(synced_at),
        )
        self._logger.info(
            "Freshness discovered %s active Slack conversations for %s (%s), next cursor %s",
            len(conversations),
            account,
            types,
            next_cursor or "<restart>",
        )
        return conversations

    def _sync_users(
        self,
        *,
        account: str,
        team_id: str,
        client,
        synced_at: datetime,
        state_by_key: Mapping[tuple[str, str, str, str], Any] | None,
    ) -> int:
        """Walk users.list from the stored cursor, committing it every page.

        Stops at ``user_sync_budget`` or ``user_page_limit`` with the cursor
        stored, so the next run continues; a rejected cursor restarts the walk.
        """
        key = (account, team_id, SLACK_USER_LIST_STATE_TYPE, SLACK_USER_LIST_OBJECT_ID)
        state = (state_by_key or {}).get(key)
        start_cursor = ""
        if isinstance(state, Mapping) and str(state.get("status") or "") != SLACK_CONVERSATION_LIST_COMPLETE:
            start_cursor = str(state.get("cursor_ts") or "")
        if start_cursor:
            self._logger.info("Resuming the Slack users.list walk for %s from its stored cursor", account)
        started = self._monotonic()
        try:
            return self._walk_users(
                account=account, team_id=team_id, client=client, synced_at=synced_at,
                start_cursor=start_cursor, started=started,
            )
        except SlackApiCallError as exc:
            # Slack cursors expire; a rejected one restarts the walk rather
            # than wedging the users sync forever.
            if not start_cursor or str(getattr(exc, "code", "")) not in SLACK_INVALID_CURSOR_CODES:
                raise
            self._logger.warning(
                "Slack users.list cursor was rejected (%s); restarting the walk", getattr(exc, "code", "")
            )
            return self._walk_users(
                account=account, team_id=team_id, client=client, synced_at=synced_at,
                start_cursor="", started=started,
            )

    def _walk_users(
        self,
        *,
        account: str,
        team_id: str,
        client,
        synced_at: datetime,
        start_cursor: str,
        started: float,
    ) -> int:
        users_written = 0
        page_started = started
        try:
            for page_index, (users, next_cursor) in enumerate(
                iter_cursor_pages_with_cursor(
                    client,
                    "users.list",
                    "members",
                    limit=self._settings.slack_page_size,
                    call=self._call,
                    start_cursor=start_cursor,
                ),
                start=1,
            ):
                rows = [
                    user_to_row(account=account, team_id=team_id, user=user, synced_at=synced_at)
                    for user in users
                    if isinstance(user, Mapping)
                ]
                self._warehouse.insert_slack_users(rows)
                users_written += len(rows)
                now = self._now()
                self._warehouse.insert_slack_sync_state(
                    account=account,
                    team_id=team_id,
                    object_type=SLACK_USER_LIST_STATE_TYPE,
                    object_id=SLACK_USER_LIST_OBJECT_ID,
                    cursor_ts=next_cursor,
                    last_sync_type="users",
                    status="ok" if next_cursor else SLACK_CONVERSATION_LIST_COMPLETE,
                    error="",
                    updated_at=now,
                    sync_version=sync_version_from_datetime(now),
                )
                self._logger.info("Synced %s Slack users for %s so far", users_written, account)
                if not next_cursor:
                    self._warehouse.insert_slack_sync_state(
                        account=account,
                        team_id=team_id,
                        object_type=SLACK_USER_LIST_PASS_STATE_TYPE,
                        object_id=SLACK_USER_LIST_OBJECT_ID,
                        cursor_ts="",
                        last_sync_type="users",
                        status="ok",
                        error="",
                        updated_at=now,
                        sync_version=sync_version_from_datetime(now),
                    )
                    self._logger.info("Finished the Slack users.list walk for %s", account)
                    break
                if self._user_page_limit is not None and page_index >= self._user_page_limit:
                    break
                now_mono = self._monotonic()
                if (
                    self._user_sync_budget is not None
                    and now_mono - started >= self._user_sync_budget.total_seconds()
                ):
                    self._logger.info(
                        "Slack users.list walk for %s stopped at its %s budget; the next run resumes",
                        account,
                        self._user_sync_budget,
                    )
                    break
                if self._user_page_interval_seconds > 0:
                    remaining_pace = self._user_page_interval_seconds - (now_mono - page_started)
                    if remaining_pace > 0:
                        self._sleep(remaining_pace)
                    page_started = self._monotonic()
        except SlackRateLimitBudgetExceeded as exc:
            self._logger.warning(
                "Stopping Slack users.list walk for %s after rate limit budget was exhausted "
                "(%s users synced this run; next run resumes from committed cursor): %s",
                account,
                users_written,
                exc,
            )
        return users_written

    def _walk_conversation_list(
        self,
        *,
        account: str,
        team_id: str,
        client,
        synced_at: datetime,
        types: str,
        start_cursor: str,
    ) -> tuple[list[object], str]:
        conversations: list[object] = []
        next_cursor = ""
        for page_index, (page, page_cursor) in enumerate(
            iter_cursor_pages_with_cursor(
                client,
                "conversations.list",
                "channels",
                limit=self._settings.slack_page_size,
                call=self._call,
                start_cursor=start_cursor,
                types=types,
                exclude_archived="true",
            ),
            start=1,
        ):
            conversations.extend(page)
            rows = [
                conversation_to_row(
                    account=account,
                    team_id=team_id,
                    conversation=conversation,
                    synced_at=synced_at,
                )
                for conversation in page
                if isinstance(conversation, Mapping)
            ]
            self._warehouse.insert_slack_conversations(rows)
            next_cursor = page_cursor
            if not next_cursor:
                break
            if self._conversation_page_limit is not None and page_index >= self._conversation_page_limit:
                break
        return conversations, next_cursor

    def _stored_conversation_list_cursor(
        self,
        *,
        account: str,
        team_id: str,
        types: str,
        state_by_key: Mapping[tuple[str, str, str, str], Any] | None,
    ) -> str:
        if not state_by_key:
            return ""
        state = state_by_key.get((account, team_id, SLACK_CONVERSATION_LIST_STATE_TYPE, types))
        if not isinstance(state, Mapping):
            return ""
        if str(state.get("status") or "") == SLACK_CONVERSATION_LIST_COMPLETE:
            # The previous walk finished the list; start the next cycle at page 1.
            return ""
        return str(state.get("cursor_ts") or "")

    def _freshness_oldest_ts(self, conversation_type: str | None = None) -> float:
        window = (
            self._freshness_window_by_type.get(conversation_type) if conversation_type else None
        ) or self._history_window or timedelta(minutes=30)
        return self._now().timestamp() - window.total_seconds()

    def _sync_account_thread_replies(
        self,
        *,
        account: SlackAccount,
        team_id: str,
        client,
        synced_at: datetime,
        sync_version: int,
        state_by_key: Mapping[tuple[str, str, str, str], Any],
    ) -> SlackSyncSummary:
        if self._thread_missing_replies_only:
            return self._sync_account_short_threads(
                account=account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                sync_version=sync_version,
                state_by_key=state_by_key,
            )
        since_ts = None
        if self._thread_since_days is not None:
            since_ts = self._now().timestamp() - self._thread_since_days * 24 * 60 * 60
        thread_refs = self._warehouse.load_slack_thread_parent_refs(
            account=account.account,
            team_id=team_id,
            since_ts=since_ts,
            limit=self._thread_limit,
            skip_completed=self._skip_completed_threads,
            skip_known_errors=self._skip_known_errors,
            order=self._thread_order,
        )
        batch = self._sync_thread_refs(
            thread_refs,
            account=account,
            team_id=team_id,
            client=client,
            synced_at=synced_at,
            sync_version=sync_version,
        )
        return SlackSyncSummary(
            account=account.account,
            team_id=team_id,
            sync_type="thread_replies",
            conversations_seen=len(thread_refs),
            messages_written=batch.messages_written,
            users_written=0,
            files_written=batch.files_written,
        )

    def _sync_account_short_threads(
        self,
        *,
        account: SlackAccount,
        team_id: str,
        client,
        synced_at: datetime,
        sync_version: int,
        state_by_key: Mapping[tuple[str, str, str, str], Any],
    ) -> SlackSyncSummary:
        """Fetch threads that hold fewer replies than their parent counts.

        First every recent one, so a new gap closes while an old backlog is
        still draining; then what is left of the run's allowance goes to the
        walk through all history, one lane at a time.
        """
        limit = self._thread_limit or 100
        retired = (account.account, team_id, THREAD_BACKFILL_WALK_TYPE, RETIRED_THREAD_BACKFILL_WALK_ID)
        if retired in state_by_key:
            self._warehouse.delete_slack_sync_state(*retired)

        seen = messages_written = files_written = 0

        def run(refs: list[dict[str, Any]], *, historical: bool) -> _ThreadBatch:
            nonlocal seen, messages_written, files_written
            batch = self._sync_thread_refs(
                refs,
                account=account,
                team_id=team_id,
                client=client,
                synced_at=synced_at,
                sync_version=sync_version,
                historical=historical,
            )
            seen += len(refs)
            messages_written += batch.messages_written
            files_written += batch.files_written
            return batch

        recent = self._warehouse.load_slack_short_threads(
            account=account.account,
            team_id=team_id,
            lanes=THREAD_BACKFILL_RECENT_LANES,
            since_ts=self._now().timestamp() - SLACK_RECENT_HISTORY_WINDOW.total_seconds(),
            limit=limit,
        )
        stopped = run(recent.refs, historical=False).stopped
        limit -= len(recent.refs)

        pages_left = THREAD_BACKFILL_SCAN_PAGES
        for lane in THREAD_BACKFILL_LANES:
            if stopped or limit <= 0 or pages_left <= 0:
                break
            walk = state_by_key.get((account.account, team_id, THREAD_BACKFILL_WALK_TYPE, lane))
            walked_at = _state_updated_at(walk) if walk else None
            if self._state_has_status(walk, "ok"):
                if walked_at is not None and self._now() - walked_at < THREAD_BACKFILL_DRAINED_COOLDOWN:
                    continue
                walk = None
            before_ts, before_conversation = _parse_thread_backfill_cursor((walk or {}).get("cursor_ts", ""))
            finished = False
            while not (finished or stopped) and limit > 0 and pages_left > 0:
                page = self._warehouse.load_slack_short_threads(
                    account=account.account,
                    team_id=team_id,
                    lanes=(lane,),
                    before_thread_ts=before_ts,
                    before_conversation_id=before_conversation,
                    scan_limit=THREAD_BACKFILL_SCAN_ROWS,
                    limit=limit,
                )
                pages_left -= 1
                batch = run(page.refs, historical=True)
                stopped = batch.stopped
                # Move only past what is settled: the last thread handled when
                # the page held more short threads than the run may take, the
                # end of the page when it held no more. Saved after the work,
                # so a killed run repeats a page rather than skipping one.
                if stopped or len(page.refs) >= limit:
                    reached = batch.last_ref
                else:
                    reached = page.last_ref
                    finished = page.scanned < THREAD_BACKFILL_SCAN_ROWS
                limit -= len(page.refs)
                if reached is not None:
                    before_ts, before_conversation = str(reached["thread_ts"]), str(reached["conversation_id"])
                self._warehouse.insert_slack_sync_state(
                    account=account.account,
                    team_id=team_id,
                    object_type=THREAD_BACKFILL_WALK_TYPE,
                    object_id=lane,
                    cursor_ts=(
                        THREAD_BACKFILL_WALK_START
                        if finished or not before_ts
                        else f"{before_ts}|{before_conversation}"
                    ),
                    last_sync_type="thread_backfill_walk",
                    status="ok" if finished else "running",
                    error="",
                    updated_at=synced_at,
                    sync_version=sync_version,
                )

        return SlackSyncSummary(
            account=account.account,
            team_id=team_id,
            sync_type="thread_replies",
            conversations_seen=seen,
            messages_written=messages_written,
            users_written=0,
            files_written=files_written,
        )

    def _sync_thread_refs(
        self,
        thread_refs: Sequence[Mapping[str, Any]],
        *,
        account: SlackAccount,
        team_id: str,
        client,
        synced_at: datetime,
        sync_version: int,
        historical: bool = False,
    ) -> _ThreadBatch:
        """Read each thread's replies in the order given, until done or out of budget.

        ``historical`` is the walk through old threads. It stores what people
        wrote and leaves base_slack.files alone: a file row there makes the
        image fingerprint job fetch the file, and old files need no copy. Their
        metadata stays in each message's raw_json. It also stops at a new
        transient error, since its cursor must not pass a thread not yet read.
        """
        thread_state_by_key = self._warehouse.load_slack_thread_sync_state(
            account=account.account,
            team_id=team_id,
            object_ids=[
                thread_state_object_id(
                    conversation_id=str(thread_ref["conversation_id"]),
                    thread_ts=str(thread_ref["thread_ts"]),
                )
                for thread_ref in thread_refs
            ],
        )
        batch = _ThreadBatch()
        gone_conversations: set[str] = set()
        for index, thread_ref in enumerate(thread_refs, start=1):
            conversation_id = str(thread_ref["conversation_id"])
            thread_ts = str(thread_ref["thread_ts"])
            object_id = thread_state_object_id(conversation_id=conversation_id, thread_ts=thread_ts)
            state = thread_state_by_key.get((account.account, team_id, "thread", object_id))
            # Only terminally-gone threads are dropped; a transient 'error' is
            # retried so it can heal instead of freezing as failing forever.
            if (
                conversation_id in gone_conversations
                or (self._skip_known_errors and self._state_has_status(state, SLACK_SYNC_STATE_GONE))
                or (self._skip_completed_threads and self._thread_is_complete(state, thread_ref))
            ):
                batch.last_ref = thread_ref
                continue
            try:
                result = self._sync_one_thread_replies(
                    account=account.account,
                    team_id=team_id,
                    thread_ref=thread_ref,
                    state=state,
                    store_files=not historical,
                    client=client,
                    synced_at=synced_at,
                    sync_version=sync_version,
                )
            except SlackRateLimitBudgetExceeded as exc:
                if self._skip_known_errors:
                    self._logger.warning(
                        "Stopping Slack thread sync for %s after its call budget was exhausted at %s/%s: %s",
                        account.account,
                        conversation_id,
                        thread_ts,
                        exc,
                    )
                    batch.stopped = True
                    break
                raise
            except SlackApiCallError as exc:
                self._logger.warning("Could not sync Slack thread %s in %s: %s", thread_ts, conversation_id, exc)
                channel_gone = exc.code in SLACK_CONVERSATION_GONE_CODES
                thread_gone = channel_gone or exc.code in SLACK_THREAD_GONE_CODES
                self._warehouse.insert_slack_sync_state(
                    account=account.account,
                    team_id=team_id,
                    object_type="thread",
                    object_id=object_id,
                    cursor_ts=thread_ts,
                    last_sync_type="thread_replies",
                    status=SLACK_SYNC_STATE_GONE if thread_gone else "error",
                    error=str(exc),
                    updated_at=synced_at,
                    sync_version=sync_version,
                )
                if channel_gone:
                    # Every other thread in it fails the same way: the verdict
                    # on the conversation is what stops them being offered.
                    gone_conversations.add(conversation_id)
                    self._handle_conversation_sync_error(
                        account=account.account,
                        team_id=team_id,
                        conversation_id=conversation_id,
                        sync_type="partial",
                        exc=exc,
                        synced_at=synced_at,
                        sync_version=sync_version,
                    )
                if historical and not thread_gone and not self._state_has_status(state, "error"):
                    # Leave a thread that just failed below the walk's cursor so
                    # the next run retries it. One that fails twice running is
                    # passed, or it would hold everything older behind it; the
                    # next walk asks again.
                    batch.stopped = True
                    break
                batch.last_ref = thread_ref
                continue
            batch.messages_written += result["messages_written"]
            batch.files_written += result["files_written"]
            batch.last_ref = thread_ref
            if index % 100 == 0:
                self._logger.info("Synced Slack replies for %s threads on %s so far", index, account.account)
        return batch

    def _sync_account_public_sweep(
        self,
        *,
        account: SlackAccount,
        team_id: str,
        client,
        synced_at: datetime,
        sync_version: int,
        state_by_key: Mapping[tuple[str, str, str, str], Any],
    ) -> SlackSyncSummary:
        """Keep every live public channel current, member or not.

        This is the only stage that polls a public channel Zach has not joined
        after its first backfill. Freshness polls the conversations he
        participates in plus his most active public channels; coverage offers only channels
        whose history is not yet complete. So a public channel he can read but is
        not in was fetched once and then frozen — measured 2026-08-27, 10,711 of
        them had gone untouched for a fortnight while Slack's own analytics said
        the workspace posted ~65k public messages a day and PDW was capturing
        ~25k of them.

        Each conversation is resumed from its own history cursor, so a quiet
        channel costs exactly one ``conversations.history`` call; a channel that
        has never been synced has no cursor and is streamed in full, which is how
        newly created channels get their history. Every conversation polled is
        stamped whether or not it produced messages, because the candidate order
        is by last poll and an unstamped poll would repeat forever.
        """
        conversations = self._warehouse.load_slack_public_sweep_candidate_payloads(
            account=account.account,
            team_id=team_id,
            hot_within_days=self._sweep_hot_within_days,
            hot_limit=self._sweep_hot_limit,
            cold_limit=self._sweep_cold_limit,
        )
        messages_written = 0
        files_written = 0
        conversations_seen = 0
        for conversation in conversations:
            if not isinstance(conversation, Mapping) or not conversation.get("id"):
                continue
            conversation_id = str(conversation["id"])
            state = state_by_key.get((account.account, team_id, "conversation", conversation_id))
            cursor_ts = self._state_cursor_ts(state)
            if cursor_ts is None:
                # A lost cursor is not an unread channel: go on from the newest
                # message held, so no hole opens between the two.
                cursor_ts = self._warehouse.load_slack_conversation_message_high_water(
                    account=account.account, team_id=team_id, conversation_ids=[conversation_id]
                ).get(conversation_id)
            conversations_seen += 1
            try:
                result = self._sync_conversation_messages(
                    account=account.account,
                    team_id=team_id,
                    conversation_id=conversation_id,
                    client=client,
                    synced_at=synced_at,
                    sync_version=sync_version,
                    # Neither a cursor nor a message means no history at all yet:
                    # read from the top towards the start. Otherwise resume exactly
                    # at the cursor, so the common case is a single page that comes
                    # back empty.
                    oldest_ts=cursor_ts if cursor_ts else None,
                )
            except SlackRateLimitBudgetExceeded as exc:
                # Every conversation persisted its own cursor as it went, and the
                # ones already polled are stamped, so the next run resumes further
                # down the rotation instead of restarting at the same channels.
                self._logger.warning(
                    "Stopping Slack public sweep for %s after the rate limit budget was exhausted at %s: %s",
                    account.account,
                    conversation_id,
                    exc,
                )
                break
            except SlackApiCallError as exc:
                self._handle_conversation_sync_error(
                    account=account.account,
                    team_id=team_id,
                    conversation_id=conversation_id,
                    sync_type="sweep",
                    exc=exc,
                    synced_at=synced_at,
                    sync_version=sync_version,
                )
                continue
            messages_written += result["messages_written"]
            files_written += result["files_written"]
            self._warehouse.touch_slack_conversation_sync_state(
                account=account.account,
                team_id=team_id,
                conversation_id=conversation_id,
                updated_at=synced_at,
                sync_version=sync_version,
            )

        self._logger.info(
            "Public sweep polled %s Slack channels for %s and wrote %s messages",
            conversations_seen,
            account.account,
            messages_written,
        )
        return SlackSyncSummary(
            account=account.account,
            team_id=team_id,
            sync_type="public_sweep",
            conversations_seen=conversations_seen,
            messages_written=messages_written,
            users_written=0,
            files_written=files_written,
        )

    def _sync_account_members(
        self,
        *,
        account: SlackAccount,
        team_id: str,
        client,
        synced_at: datetime,
        sync_version: int,
    ) -> SlackSyncSummary:
        conversations = self._warehouse.load_slack_member_sync_candidate_payloads(
            account=account.account,
            team_id=team_id,
            conversation_types=self._conversation_types or ("private_channel",),
            limit=self._conversation_limit,
            skip_known_errors=self._skip_known_errors,
        )
        members_written = 0
        for index, conversation in enumerate(conversations, start=1):
            if not isinstance(conversation, Mapping) or not conversation.get("id"):
                continue
            conversation_id = str(conversation["id"])
            members_written += self._sync_members(
                account=account.account,
                team_id=team_id,
                conversation_id=conversation_id,
                client=client,
                synced_at=synced_at,
                sync_version=sync_version,
                record_state=True,
            )
            if index % 50 == 0:
                self._logger.info("Synced Slack members for %s conversations on %s so far", index, account.account)

        self._logger.info(
            "Synced %s Slack member rows across %s conversations for %s",
            members_written,
            len(conversations),
            account.account,
        )
        return SlackSyncSummary(
            account=account.account,
            team_id=team_id,
            sync_type="members",
            conversations_seen=len(conversations),
            messages_written=0,
            users_written=0,
            files_written=0,
        )

    def _sync_account_conversation_info(
        self,
        *,
        account: SlackAccount,
        team_id: str,
        client,
        synced_at: datetime,
    ) -> SlackSyncSummary:
        conversations = self._warehouse.load_slack_read_state_candidate_payloads(
            account=account.account,
            team_id=team_id,
            conversation_types=self._conversation_types,
            limit=self._conversation_limit,
        )
        rows = []
        attempted: list[str] = []
        for conversation in conversations:
            if not isinstance(conversation, Mapping) or not conversation.get("id"):
                continue
            conversation_id = str(conversation["id"])
            attempted.append(conversation_id)
            try:
                response = self._call(client, "conversations.info", channel=conversation_id)
            except SlackApiCallError as exc:
                self._logger.warning("Could not refresh Slack conversation info for %s: %s", conversation_id, exc)
                continue
            info = response.get("channel")
            if isinstance(info, Mapping):
                rows.append(
                    conversation_to_row(
                        account=account.account,
                        team_id=team_id,
                        conversation=info,
                        synced_at=synced_at,
                    )
                )

        self._warehouse.insert_slack_conversations(rows)
        # Stamp every conversation asked about, refused ones included: the
        # candidates rotate by this stamp, and an unstamped one would take a
        # slot on every run (load_slack_read_state_candidate_payloads).
        stamp = getattr(self._warehouse, "touch_slack_read_state_sync_state", None)
        if stamp is not None and attempted:
            stamp(
                account=account.account,
                team_id=team_id,
                conversation_ids=attempted,
                updated_at=synced_at,
                sync_version=sync_version_from_datetime(synced_at),
            )
        return SlackSyncSummary(
            account=account.account,
            team_id=team_id,
            sync_type="conversation_info",
            conversations_seen=len(conversations),
            messages_written=0,
            users_written=0,
            files_written=0,
        )

    def _call_thread_replies(self, client, method: str, **params) -> dict[str, Any]:
        if self._thread_calls_left is not None:
            if self._thread_calls_left <= 0:
                raise SlackThreadCallLimitReached("this run's conversations.replies allowance is spent")
            self._thread_calls_left -= 1
        return self._call(client, method, **params)

    def _sync_one_thread_replies(
        self,
        *,
        account: str,
        team_id: str,
        thread_ref: Mapping[str, Any],
        state: Any,
        store_files: bool = True,
        client,
        synced_at: datetime,
        sync_version: int,
    ) -> dict[str, int]:
        """Read one thread to its end, starting after what is known to be stored.

        Replies come oldest first, so a cursor vouches for everything up to it
        in two cases: a read an earlier run cut short ('running', saved after
        every page with more behind it), and a thread longer than one page
        read in full before ('ok' with settled counts) that has grown. Either
        way only later replies are asked for; without that a thread too long
        for one run would never finish, and one new reply on it would cost
        every page again. An 'ok' cursor without settled counts vouches for
        nothing. A thread that fitted one page is read whole: it costs the same
        call, and brings the edits and reactions on its earlier replies.
        """
        conversation_id = str(thread_ref["conversation_id"])
        thread_ts = str(thread_ref["thread_ts"])
        messages_written = 0
        files_written = 0
        latest_cursor = thread_ts
        resume: dict[str, str] = {}
        grown_from = self._settled_counts(state) if self._state_is_ok(state) else None
        # Page one also holds the parent, so it fits page_size - 1 replies.
        if grown_from is not None and grown_from[0] < self._settings.slack_page_size:
            grown_from = None
        if grown_from is not None or self._state_has_status(state, "running"):
            resumed_from = self._state_cursor_ts(state)
            if resumed_from is not None and resumed_from > float(thread_ts):
                latest_cursor = str(state["cursor_ts"])
                resume = {"oldest": latest_cursor}  # exclusive: that reply is stored
        settled = (int(thread_ref.get("reply_count") or 0), str(thread_ref.get("latest_reply_ts") or ""))
        new_replies = 0

        def persist(*, finished: bool) -> None:
            self._warehouse.insert_slack_sync_state(
                account=account,
                team_id=team_id,
                object_type="thread",
                object_id=thread_state_object_id(conversation_id=conversation_id, thread_ts=thread_ts),
                cursor_ts=latest_cursor,
                last_sync_type="thread_replies",
                status="ok" if finished else "running",
                error="",
                updated_at=synced_at,
                sync_version=sync_version,
                **({"settled": settled} if finished else {}),
            )

        for messages, next_cursor in iter_cursor_pages_with_cursor(
            client,
            "conversations.replies",
            "messages",
            limit=self._settings.slack_page_size,
            call=self._call_thread_replies,
            channel=conversation_id,
            ts=thread_ts,
            **resume,
        ):
            rows, reaction_rows, file_rows = self._message_related_rows(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
                messages=messages,
                synced_at=synced_at,
            )
            self._warehouse.insert_slack_messages(rows)
            self._warehouse.insert_slack_message_reactions(reaction_rows)
            if store_files:
                self._warehouse.insert_slack_files(file_rows)
                files_written += len(file_rows)
            messages_written += len(rows)
            for row in rows:
                if float(row["message_ts"]) > float(latest_cursor):
                    latest_cursor = row["message_ts"]
                    new_replies += 1
                if row["message_ts"] == thread_ts:
                    # What Slack says now is what the stored parent now says.
                    settled = (int(row["reply_count"]), str(row["latest_reply_ts"]))
            if next_cursor:
                persist(finished=False)

        if resume and grown_from is not None and settled[0] - grown_from[0] > new_replies:
            # The count rose by more than the replies after the cursor, so one
            # is missing below it. Start over, once: this read settles.
            latest_cursor = thread_ts
            persist(finished=False)
            full = self._sync_one_thread_replies(
                account=account,
                team_id=team_id,
                thread_ref=thread_ref,
                state={"status": "running", "cursor_ts": thread_ts},
                store_files=store_files,
                client=client,
                synced_at=synced_at,
                sync_version=sync_version,
            )
            messages_written += full["messages_written"]
            files_written += full["files_written"]
        else:
            persist(finished=True)
        return {"messages_written": messages_written, "files_written": files_written}

    def _sync_members(
        self,
        *,
        account: str,
        team_id: str,
        conversation_id: str,
        client,
        synced_at: datetime,
        sync_version: int,
        record_state: bool = False,
    ) -> int:
        try:
            members = list(
                iter_cursor_items(
                    client,
                    "conversations.members",
                    "members",
                    limit=self._settings.slack_page_size,
                    call=self._call,
                    channel=conversation_id,
                )
            )
        except SlackApiCallError as exc:
            self._logger.warning("Could not sync Slack members for %s: %s", conversation_id, exc)
            if record_state:
                self._warehouse.insert_slack_sync_state(
                    account=account,
                    team_id=team_id,
                    object_type="conversation_members",
                    object_id=conversation_id,
                    cursor_ts="",
                    last_sync_type="members",
                    status=SLACK_SYNC_STATE_GONE if exc.code in SLACK_CONVERSATION_GONE_CODES else "error",
                    error=str(exc),
                    updated_at=synced_at,
                    sync_version=sync_version,
                )
            return 0

        rows = [
            conversation_member_to_row(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
                user_id=str(user_id),
                synced_at=synced_at,
            )
            for user_id in members
        ]
        if hasattr(self._warehouse, "replace_slack_conversation_members"):
            self._warehouse.replace_slack_conversation_members(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
                rows=rows,
                synced_at=synced_at,
                sync_version=sync_version,
            )
        else:
            self._warehouse.insert_slack_conversation_members(rows)
        if record_state:
            self._warehouse.insert_slack_sync_state(
                account=account,
                team_id=team_id,
                object_type="conversation_members",
                object_id=conversation_id,
                cursor_ts="",
                last_sync_type="members",
                status="ok",
                error="",
                updated_at=synced_at,
                sync_version=sync_version,
            )
        return len(rows)

    def _sync_conversation_messages(
        self,
        *,
        account: str,
        team_id: str,
        conversation_id: str,
        client,
        synced_at: datetime,
        sync_version: int,
        oldest_ts: float | None,
    ) -> dict[str, int]:
        if oldest_ts is None:
            return self._read_towards_history_start(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
                client=client,
                synced_at=synced_at,
                sync_version=sync_version,
            )

        all_messages: list[Mapping[str, object]] = []
        messages_written = 0
        files_written = 0
        latest_cursor = ""

        def persist_cursor(cursor_value: str, status: str) -> None:
            self._warehouse.insert_slack_sync_state(
                account=account,
                team_id=team_id,
                object_type="conversation",
                object_id=conversation_id,
                cursor_ts=cursor_value,
                last_sync_type="partial",
                status=status,
                error="",
                updated_at=synced_at,
                sync_version=sync_version,
            )

        try:
            for messages in iter_cursor_pages(
                client,
                "conversations.history",
                "messages",
                limit=self._settings.slack_page_size,
                call=self._call,
                channel=conversation_id,
                oldest=oldest_ts,
                inclusive="true",
            ):
                page_messages = [m for m in messages if isinstance(m, Mapping) and m.get("ts")]
                all_messages.extend(page_messages)
                rows, reaction_rows, file_rows = self._message_related_rows(
                    account=account,
                    team_id=team_id,
                    conversation_id=conversation_id,
                    messages=page_messages,
                    synced_at=synced_at,
                )

                if self._sync_thread_replies:
                    for parent_ts in [
                        str(message["ts"])
                        for message in page_messages
                        if int(message.get("reply_count") or 0) > 0
                    ]:
                        replies = list(
                            iter_cursor_items(
                                client,
                                "conversations.replies",
                                "messages",
                                limit=self._settings.slack_page_size,
                                call=self._call,
                                channel=conversation_id,
                                ts=parent_ts,
                            )
                        )
                        reply_rows, reply_reactions, reply_files = self._message_related_rows(
                            account=account,
                            team_id=team_id,
                            conversation_id=conversation_id,
                            messages=replies,
                            synced_at=synced_at,
                        )
                        rows.extend(reply_rows)
                        reaction_rows.extend(reply_reactions)
                        file_rows.extend(reply_files)

                self._warehouse.insert_slack_messages(rows)
                self._advance_broadcast_parents(
                    account=account, team_id=team_id, conversation_id=conversation_id, messages=page_messages
                )
                self._warehouse.insert_slack_message_reactions(reaction_rows)
                self._warehouse.insert_slack_files(file_rows)
                messages_written += len(rows)
                files_written += len(file_rows)

                page_latest = max(
                    (str(message.get("ts")) for message in page_messages if message.get("ts")),
                    default="",
                )
                if page_latest and (not latest_cursor or float(page_latest) > float(latest_cursor)):
                    # Persist the new high-water cursor immediately. If a later page
                    # aborts on a rate-limit budget exhaustion, the next pass picks
                    # up from this cursor instead of re-fetching the same window.
                    latest_cursor = page_latest
                    persist_cursor(latest_cursor, status="ok")
        except SlackRateLimitBudgetExceeded:
            if latest_cursor:
                persist_cursor(latest_cursor, status="ok")
            raise

        if all_messages:
            latest_ts = max(float(message["ts"]) for message in all_messages)
            existing = self._warehouse.existing_slack_message_ids(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
                oldest_ts=str(oldest_ts),
                latest_ts=f"{latest_ts:.6f}",
            )
            seen = {str(message["ts"]) for message in all_messages}
            deleted_rows = [
                deleted_message_row(
                    account=account,
                    team_id=team_id,
                    conversation_id=conversation_id,
                    message_ts=missing_ts,
                    synced_at=synced_at,
                )
                for missing_ts in sorted(existing - seen)
            ]
            if deleted_rows:
                self._warehouse.insert_slack_messages(deleted_rows)
                messages_written += len(deleted_rows)

        if latest_cursor:
            persist_cursor(latest_cursor, status="ok")

        return {"messages_written": messages_written, "files_written": files_written}

    def _history_floor_by_conversation(
        self,
        *,
        account: str,
        team_id: str,
        conversations: Sequence[object],
        state_by_key: Mapping[tuple[str, str, str, str], Any],
    ) -> dict[str, str]:
        """The oldest message held, for each conversation whose start is not confirmed.

        The messages are the only record of how far down a conversation was
        read, so a read cut short resumes there and never starts over. It is the
        oldest top-level message; a conversation that holds none is absent, and
        is read from the top. Nothing for a window or forced-full run, which
        decides its depth on its own.
        """
        if self._history_window is not None or self._settings.slack_force_full_sync:
            return {}
        candidates = [
            str(conversation["id"])
            for conversation in conversations
            if isinstance(conversation, Mapping)
            and conversation.get("id")
            and not self._history_start_confirmed(
                state_by_key.get((account, team_id, "conversation", str(conversation["id"])))
            )
        ]
        if not candidates:
            return {}
        return self._warehouse.load_slack_conversation_message_low_water(
            account=account,
            team_id=team_id,
            conversation_ids=candidates,
        )

    def _read_towards_history_start(
        self,
        *,
        account: str,
        team_id: str,
        conversation_id: str,
        client,
        synced_at: datetime,
        sync_version: int,
        latest_ts: str | None = None,
    ) -> dict[str, int]:
        """Read history newest first towards the conversation's first message.

        From the top when PDW holds nothing (``latest_ts`` None), else below the
        oldest message held. Only this read can confirm the start, and only when
        Slack returned its last page. It stops at SLACK_HISTORY_START_PAGES_PER_READ
        pages or at the rate limit; what it stored is where the next one resumes.
        A forced full sync always starts at the top, so a page limit would keep it
        from ever finishing a long history: only the rate limit stops it.

        Below a floor it writes neither the cursor nor the poll time: those say
        how far UP the conversation was read, and moving the poll time would make
        the freshness pass wait longer before polling an active conversation.
        """
        messages_written = 0
        files_written = 0
        pages = 0
        page_limit: int | None = None
        if not self._settings.slack_force_full_sync:
            page_limit = SLACK_HISTORY_START_PAGES_PER_READ
            if self._history_pages_left is not None:
                page_limit = min(page_limit, self._history_pages_left)
        # A row in base_slack.files makes the fingerprint job fetch the picture.
        # What was sent lately gets one whichever job reads it first, since the
        # next poll resumes above it and never would; old history gets none, and
        # keeps each file's metadata in its message.
        files_since = self._now().timestamp() - SLACK_RECENT_HISTORY_WINDOW.total_seconds()
        newest = ""
        reached_start = False

        def record(*, error: str = "") -> None:
            if latest_ts is None and (newest or reached_start):
                self._warehouse.insert_slack_sync_state(
                    account=account,
                    team_id=team_id,
                    object_type="conversation",
                    object_id=conversation_id,
                    cursor_ts=newest,
                    last_sync_type="full" if reached_start else "partial",
                    status="ok",
                    error="",
                    updated_at=synced_at,
                    sync_version=sync_version,
                )
            self._warehouse.record_slack_history_start_read(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
                at=synced_at,
                sync_version=sync_version,
                reached_start=reached_start,
                error=error,
            )

        def stamp(at: datetime) -> None:
            self._warehouse.stamp_slack_history_start_attempt(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
                at=at,
                sync_version=sync_version,
            )

        if self._unconfirmed_start_only:
            stamp(synced_at)
        params = {"inclusive": "true"} if latest_ts is None else {"latest": latest_ts, "inclusive": "false"}
        try:
            for messages, next_cursor in iter_cursor_pages_with_cursor(
                client,
                "conversations.history",
                "messages",
                limit=self._settings.slack_page_size,
                call=self._call,
                channel=conversation_id,
                **params,
            ):
                page_written, page_files = self._ingest_history_page(
                    account=account,
                    team_id=team_id,
                    conversation_id=conversation_id,
                    client=client,
                    messages=messages,
                    synced_at=synced_at,
                    files_since=files_since,
                )
                messages_written += page_written
                files_written += page_files
                pages += 1
                if self._history_pages_left is not None:
                    self._history_pages_left -= 1
                newest = max(
                    [newest or "0", *(str(m["ts"]) for m in messages if isinstance(m, Mapping) and m.get("ts"))],
                    key=float,
                )
                newest = "" if newest == "0" else newest
                reached_start = not next_cursor
                if page_limit is not None and pages >= page_limit:
                    break
        except SlackRateLimitBudgetExceeded:
            # A read the limit refused outright did not have its turn.
            if pages:
                record()
            elif self._unconfirmed_start_only:
                stamp(datetime(1970, 1, 1, tzinfo=UTC))
            raise
        except Exception as exc:
            # Its turn all the same, whatever went wrong and wherever it came
            # from, so one bad conversation cannot stay first in line. It is asked
            # again after SLACK_HISTORY_START_RETRY_INTERVAL. The error is what the
            # run must report, so a stamp that fails too only gets a log line.
            try:
                record(error=type(exc).__name__ if not isinstance(exc, SlackApiCallError) else str(exc))
            except Exception as record_exc:
                self._logger.warning(
                    "Could not record the failed history read of %s: %s", conversation_id, type(record_exc).__name__
                )
            raise

        record()
        return {"messages_written": messages_written, "files_written": files_written}

    def _ingest_history_page(
        self,
        *,
        account: str,
        team_id: str,
        conversation_id: str,
        client,
        messages: Sequence[object],
        synced_at: datetime,
        files_since: float,
    ) -> tuple[int, int]:
        rows, reaction_rows, file_rows = self._message_related_rows(
            account=account,
            team_id=team_id,
            conversation_id=conversation_id,
            messages=messages,
            synced_at=synced_at,
        )

        if self._sync_thread_replies:
            thread_parent_ts = [
                str(message["ts"])
                for message in messages
                if isinstance(message, Mapping) and message.get("ts") and int(message.get("reply_count") or 0) > 0
            ]
            for parent_ts in thread_parent_ts:
                replies = list(
                    iter_cursor_items(
                        client,
                        "conversations.replies",
                        "messages",
                        limit=self._settings.slack_page_size,
                        call=self._call,
                        channel=conversation_id,
                        ts=parent_ts,
                    )
                )
                reply_rows, reply_reactions, reply_files = self._message_related_rows(
                    account=account,
                    team_id=team_id,
                    conversation_id=conversation_id,
                    messages=replies,
                    synced_at=synced_at,
                )
                rows.extend(reply_rows)
                reaction_rows.extend(reply_reactions)
                file_rows.extend(reply_files)

        file_rows = [row for row in file_rows if float(str(row["message_ts"])) >= files_since]
        self._warehouse.insert_slack_messages(rows)
        self._advance_broadcast_parents(
            account=account, team_id=team_id, conversation_id=conversation_id, messages=messages
        )
        self._warehouse.insert_slack_message_reactions(reaction_rows)
        self._warehouse.insert_slack_files(file_rows)
        return len(rows), len(file_rows)

    def _message_related_rows(
        self,
        *,
        account: str,
        team_id: str,
        conversation_id: str,
        messages: list[object],
        synced_at: datetime,
    ) -> tuple[list[dict[str, object]], list[dict[str, object]], list[dict[str, object]]]:
        rows = []
        reaction_rows = []
        file_rows = []
        for message in messages:
            if not isinstance(message, Mapping) or not message.get("ts"):
                continue
            row = message_to_row(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
                message=message,
                synced_at=synced_at,
            )
            rows.append(row)
            reaction_rows.extend(
                reaction_rows_from_message(
                    account=account,
                    team_id=team_id,
                    conversation_id=conversation_id,
                    message=row,
                    source_message=message,
                    synced_at=synced_at,
                )
            )
            file_rows.extend(
                file_rows_from_message(
                    account=account,
                    team_id=team_id,
                    conversation_id=conversation_id,
                    message_ts=str(message["ts"]),
                    source_message=message,
                    synced_at=synced_at,
                )
            )
        return rows, reaction_rows, file_rows

    def _state_cursor_ts(self, state: Any) -> float | None:
        if not state:
            return None
        cursor = state.get("cursor_ts") if isinstance(state, Mapping) else getattr(state, "cursor_ts", "")
        if not cursor:
            return None
        try:
            return float(str(cursor))
        except (TypeError, ValueError):
            return None

    def _oldest_ts_for_conversation(self, state: Any) -> float | None:
        if self._history_window is not None:
            return self._now().timestamp() - self._history_window.total_seconds()
        if self._settings.slack_force_full_sync or not state:
            return None
        cursor_ts = state.get("cursor_ts") if isinstance(state, Mapping) else getattr(state, "cursor_ts", "")
        if not cursor_ts:
            return None
        return max(0.0, float(cursor_ts) - self._settings.slack_lookback_days * 24 * 60 * 60)

    def _history_start_confirmed(self, state: Any) -> bool:
        """Whether Slack ever said that nothing older than what we hold exists."""
        confirmed = state.get("history_start_confirmed_at") if isinstance(state, Mapping) else None
        return isinstance(confirmed, datetime) and confirmed.timestamp() > 0

    def _history_start_failed(self, state: Any) -> bool:
        """Whether the last read towards the start ended in an error."""
        failed = state.get("history_start_failed_at") if isinstance(state, Mapping) else None
        return isinstance(failed, datetime) and failed.timestamp() > 0

    def _state_is_ok(self, state: Any) -> bool:
        return self._state_has_status(state, "ok")

    def _state_has_status(self, state: Any, expected_status: str) -> bool:
        if not state:
            return False
        status = state.get("status") if isinstance(state, Mapping) else getattr(state, "status", "")
        return status == expected_status

    def _thread_state_covers_latest_reply(self, state: Any, *, latest_reply_ts: str) -> bool:
        if not self._state_is_ok(state):
            return False
        if not latest_reply_ts:
            return True
        cursor_ts = state.get("cursor_ts") if isinstance(state, Mapping) else getattr(state, "cursor_ts", "")
        if not cursor_ts:
            return True
        return float(str(cursor_ts)) >= float(latest_reply_ts)

    def _thread_is_complete(self, state: Any, thread_ref: Mapping[str, Any]) -> bool:
        """Whether asking Slack for this thread again could add nothing.

        A read to the end settles the parent's counts as they were, and nothing
        is owed while they stand: not the replies it still lacks, and not a
        latest_reply later than any reply Slack returned (the newest one was
        deleted). Before that, the cursor reaching the latest reply is not
        enough, since the thread can hold fewer replies than its parent counts.
        """
        latest_reply_ts = str(thread_ref.get("latest_reply_ts") or "")
        reply_count = int(thread_ref.get("reply_count") or 0)
        if self._state_is_ok(state) and self._settled_counts(state) == (reply_count, latest_reply_ts):
            return True
        return (
            self._thread_state_covers_latest_reply(state, latest_reply_ts=latest_reply_ts)
            and int(thread_ref["held_replies"]) >= reply_count
        )

    def _settled_counts(self, state: Any) -> tuple[int, str] | None:
        """The parent's counts as of the thread's last full read; None if never read in full."""
        reply_count = int((state or {}).get("settled_reply_count") or 0)
        latest_reply_ts = str((state or {}).get("settled_latest_reply_ts") or "")
        return (reply_count, latest_reply_ts) if reply_count or latest_reply_ts else None

    def _advance_broadcast_parents(
        self, *, account: str, team_id: str, conversation_id: str, messages: Sequence[object]
    ) -> None:
        """Learn from a broadcast reply that its (older) thread has grown."""
        parents: dict[str, Mapping[str, object]] = {}
        for message in messages:
            root = message.get("root") if isinstance(message, Mapping) else None
            if isinstance(root, Mapping) and root.get("ts") and root.get("reply_count") and root.get("latest_reply"):
                held = parents.get(str(root["ts"]))
                if held is None or float(str(root["latest_reply"])) >= float(str(held["latest_reply"])):
                    parents[str(root["ts"])] = root
        if parents:
            self._warehouse.advance_slack_thread_parents(
                account=account,
                team_id=team_id,
                conversation_id=conversation_id,
                parents=list(parents.values()),
            )

    def _call(self, client, method: str, **params) -> dict[str, Any]:
        transient_attempts = 0
        while True:
            try:
                return client.call(method, **params)
            except SlackRateLimitedError as exc:
                if (
                    self._max_rate_limit_sleep_seconds is not None
                    and self._rate_limit_sleep_seconds + exc.retry_after > self._max_rate_limit_sleep_seconds
                ):
                    raise SlackRateLimitBudgetExceeded(
                        "Slack API rate limit budget exceeded "
                        f"after {self._rate_limit_sleep_seconds}s of sleeps; "
                        f"next {method} retry requested {exc.retry_after}s"
                    ) from exc
                self._rate_limit_sleep_seconds += exc.retry_after
                self._logger.warning("Slack rate limited %s for %ss", method, exc.retry_after)
                self._sleep(exc.retry_after)
            except SlackTransientError as exc:
                transient_attempts += 1
                if transient_attempts >= self._max_transient_attempts:
                    self._logger.warning(
                        "Slack transient failure %s exceeded %s attempts; giving up: %s",
                        method, self._max_transient_attempts, exc,
                    )
                    raise
                sleep_seconds = min(60, 5 * transient_attempts)
                self._logger.warning(
                    "Slack transient failure %s; retrying in %ss (attempt %s/%s): %s",
                    method, sleep_seconds, transient_attempts, self._max_transient_attempts, exc,
                )
                self._sleep(sleep_seconds)


def iter_cursor_items(
    client,
    method: str,
    item_key: str,
    *,
    limit: int,
    call: Callable[..., dict[str, Any]] | None = None,
    **params,
) -> Iterator[object]:
    cursor = ""
    call_fn = call or (lambda current_client, current_method, **current_params: current_client.call(current_method, **current_params))
    while True:
        response = call_fn(client, method, limit=limit, cursor=cursor, **params)
        yield from response.get(item_key, []) or []
        metadata = response.get("response_metadata") or {}
        cursor = str(metadata.get("next_cursor") or "")
        if not cursor:
            return


def iter_cursor_pages_with_cursor(
    client,
    method: str,
    item_key: str,
    *,
    limit: int,
    call: Callable[..., dict[str, Any]] | None = None,
    start_cursor: str = "",
    **params,
) -> Iterator[tuple[list[object], str]]:
    """Yield (items, next_cursor) pairs, resuming from ``start_cursor``.

    Exposing the cursor is what lets a *bounded* walk (one that stops after N
    pages) be resumed by a later run instead of restarting at page 1 forever.
    """
    cursor = start_cursor
    call_fn = call or (lambda current_client, current_method, **current_params: current_client.call(current_method, **current_params))
    while True:
        try:
            response = call_fn(client, method, limit=limit, cursor=cursor, **params)
        except SlackApiCallError as exc:
            # Slack's generic `fatal_error` is, for conversations.history, a
            # page that is too large to serve: one public channel of
            # dictionary-dump messages (2026-09-19) failed at any limit of 50
            # or more and answered fine at 1. The same cursor is retried with
            # half the page rather than recorded as a permanent error, which
            # is what left that channel unreadable and its state row red.
            if exc.code != SLACK_PAGE_TOO_LARGE_CODE or limit <= 1:
                raise
            limit = max(1, limit // 2)
            continue
        metadata = response.get("response_metadata") or {}
        cursor = str(metadata.get("next_cursor") or "")
        yield list(response.get(item_key, []) or []), cursor
        if not cursor:
            return


def iter_cursor_pages(
    client,
    method: str,
    item_key: str,
    *,
    limit: int,
    call: Callable[..., dict[str, Any]] | None = None,
    **params,
) -> Iterator[list[object]]:
    for page, _cursor in iter_cursor_pages_with_cursor(client, method, item_key, limit=limit, call=call, **params):
        yield page


def chunked_objects(values: list[object], size: int) -> Iterator[list[object]]:
    for index in range(0, len(values), size):
        yield values[index : index + size]


def team_to_row(*, account: str, auth_payload: Mapping[str, object], team_payload: Mapping[str, object], synced_at: datetime) -> dict[str, object]:
    team_id = str(team_payload.get("id") or auth_payload.get("team_id") or "")
    return {
        "account": account,
        "team_id": team_id,
        "team_name": str(team_payload.get("name") or auth_payload.get("team") or ""),
        "domain": str(team_payload.get("domain", "")),
        "enterprise_id": str(auth_payload.get("enterprise_id") or team_payload.get("enterprise_id") or ""),
        "raw_json": json_dumps({"auth": auth_payload, "team": team_payload}),
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def slack_account_identity_to_row(
    *,
    account: str,
    team_id: str,
    auth_payload: Mapping[str, object],
    synced_at: datetime,
) -> dict[str, object]:
    return {
        "account": account,
        "team_id": team_id,
        "user_id": str(auth_payload.get("user_id", "")),
        "team_name": str(auth_payload.get("team", "")),
        "url": str(auth_payload.get("url", "")),
        "raw_json": json_dumps(auth_payload),
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def user_to_row(*, account: str, team_id: str, user: Mapping[str, object], synced_at: datetime) -> dict[str, object]:
    profile = user.get("profile", {})
    if not isinstance(profile, Mapping):
        profile = {}
    return {
        "account": account,
        "team_id": team_id,
        "user_id": str(user.get("id", "")),
        "team_user_id": str(user.get("team_id") or team_id),
        "name": str(user.get("name", "")),
        "real_name": str(user.get("real_name") or profile.get("real_name") or ""),
        "display_name": str(profile.get("display_name", "")),
        "email": str(profile.get("email", "")),
        "is_bot": bool_int(user.get("is_bot")),
        "is_app_user": bool_int(user.get("is_app_user")),
        "is_deleted": bool_int(user.get("deleted")),
        "tz": str(user.get("tz", "")),
        "raw_json": json_dumps(user),
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def conversation_to_row(*, account: str, team_id: str, conversation: Mapping[str, object], synced_at: datetime) -> dict[str, object]:
    return {
        "account": account,
        "team_id": team_id,
        "conversation_id": str(conversation.get("id", "")),
        "conversation_type": conversation_type(conversation),
        "name": str(conversation.get("name") or conversation.get("user") or ""),
        "is_channel": bool_int(conversation.get("is_channel")),
        "is_group": bool_int(conversation.get("is_group")),
        "is_im": bool_int(conversation.get("is_im")),
        "is_mpim": bool_int(conversation.get("is_mpim")),
        "is_private": bool_int(conversation.get("is_private")),
        "is_archived": bool_int(conversation.get("is_archived")),
        "is_member": bool_int(conversation.get("is_member")),
        "creator": str(conversation.get("creator", "")),
        "created_at": unix_to_datetime(conversation.get("created")),
        "topic": json_dumps(conversation.get("topic", {})),
        "purpose": json_dumps(conversation.get("purpose", {})),
        "num_members": int(conversation.get("num_members") or 0),
        "raw_json": json_dumps(conversation),
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def conversation_member_to_row(*, account: str, team_id: str, conversation_id: str, user_id: str, synced_at: datetime) -> dict[str, object]:
    return {
        "account": account,
        "team_id": team_id,
        "conversation_id": conversation_id,
        "user_id": user_id,
        "is_deleted": 0,
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def message_to_row(*, account: str, team_id: str, conversation_id: str, message: Mapping[str, object], synced_at: datetime) -> dict[str, object]:
    message_ts = str(message.get("ts", ""))
    thread_ts = str(message.get("thread_ts") or message_ts)
    return {
        "account": account,
        "team_id": team_id,
        "conversation_id": conversation_id,
        "message_ts": message_ts,
        "message_datetime": ts_to_datetime(message_ts),
        "thread_ts": thread_ts,
        "parent_message_ts": "" if thread_ts == message_ts else thread_ts,
        "user_id": str(message.get("user") or message.get("bot_id") or ""),
        "bot_id": str(message.get("bot_id", "")),
        "username": str(message.get("username", "")),
        "type": str(message.get("type", "")),
        "subtype": str(message.get("subtype", "")),
        "text": str(message.get("text", "")),
        "blocks_json": json_dumps(message.get("blocks", [])),
        "attachments_json": json_dumps(message.get("attachments", [])),
        "is_thread_parent": 1 if int(message.get("reply_count") or 0) > 0 else 0,
        "is_thread_reply": 1 if thread_ts != message_ts else 0,
        "reply_count": int(message.get("reply_count") or 0),
        "reply_users_count": int(message.get("reply_users_count") or 0),
        "latest_reply_ts": str(message.get("latest_reply", "")),
        "edited_ts": str((message.get("edited") or {}).get("ts", "")) if isinstance(message.get("edited"), Mapping) else "",
        "client_msg_id": str(message.get("client_msg_id", "")),
        "is_deleted": 0,
        "raw_json": json_dumps(message),
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def deleted_message_row(*, account: str, team_id: str, conversation_id: str, message_ts: str, synced_at: datetime) -> dict[str, object]:
    return {
        "account": account,
        "team_id": team_id,
        "conversation_id": conversation_id,
        "message_ts": message_ts,
        "message_datetime": ts_to_datetime(message_ts),
        "thread_ts": message_ts,
        "parent_message_ts": "",
        "user_id": "",
        "bot_id": "",
        "username": "",
        "type": "",
        "subtype": "",
        "text": "",
        "blocks_json": "[]",
        "attachments_json": "[]",
        "is_thread_parent": 0,
        "is_thread_reply": 0,
        "reply_count": 0,
        "reply_users_count": 0,
        "latest_reply_ts": "",
        "edited_ts": "",
        "client_msg_id": "",
        "is_deleted": 1,
        "raw_json": "{}",
        "synced_at": synced_at,
        "sync_version": sync_version_from_datetime(synced_at),
    }


def reaction_rows_from_message(
    *,
    account: str,
    team_id: str,
    conversation_id: str,
    message: Mapping[str, object],
    source_message: Mapping[str, object],
    synced_at: datetime,
) -> list[dict[str, object]]:
    rows = []
    for reaction in source_message.get("reactions", []) or []:
        if not isinstance(reaction, Mapping):
            continue
        for user_id in reaction.get("users", []) or []:
            rows.append(
                {
                    "account": account,
                    "team_id": team_id,
                    "conversation_id": conversation_id,
                    "message_ts": str(message["message_ts"]),
                    "reaction_name": str(reaction.get("name", "")),
                    "user_id": str(user_id),
                    "reaction_count": int(reaction.get("count") or 0),
                    "is_deleted": 0,
                    "raw_json": json_dumps(reaction),
                    "synced_at": synced_at,
                    "sync_version": sync_version_from_datetime(synced_at),
                }
            )
    return rows


def file_rows_from_message(
    *,
    account: str,
    team_id: str,
    conversation_id: str,
    message_ts: str,
    source_message: Mapping[str, object],
    synced_at: datetime,
) -> list[dict[str, object]]:
    rows = []
    for file in source_message.get("files", []) or []:
        if not isinstance(file, Mapping):
            continue
        rows.append(
            {
                "account": account,
                "team_id": team_id,
                "file_id": str(file.get("id", "")),
                "conversation_id": conversation_id,
                "message_ts": message_ts,
                "user_id": str(file.get("user", "")),
                "created_at": unix_to_datetime(file.get("created")),
                "name": str(file.get("name", "")),
                "title": str(file.get("title", "")),
                "mimetype": str(file.get("mimetype", "")),
                "filetype": str(file.get("filetype", "")),
                "url_private": str(file.get("url_private", "")),
                "size": int(file.get("size") or 0),
                "is_deleted": bool_int(file.get("is_deleted")),
                "raw_json": json_dumps(file),
                "synced_at": synced_at,
                "sync_version": sync_version_from_datetime(synced_at),
            }
        )
    return rows


def conversation_type(conversation: Mapping[str, object]) -> str:
    if conversation.get("is_im"):
        return "im"
    if conversation.get("is_mpim"):
        return "mpim"
    if conversation.get("is_private"):
        return "private_channel"
    if conversation.get("is_channel"):
        return "public_channel"
    return "unknown"


def _public_member(conversation: Mapping[str, object]) -> bool:
    return conversation_type(conversation) == "public_channel" and bool(conversation.get("is_member"))


def conversation_may_have_activity_since(
    conversation: Mapping[str, object],
    oldest_ts: float,
    *,
    cursor_ts: float | None = None,
) -> bool:
    # Our own cursor_ts is the only trustworthy record of how far we have synced. A
    # cached `latest.ts` (from an earlier conversations.list/info) can be arbitrarily
    # stale because the stored conversation payload is only refreshed periodically, so it
    # must never be used to *exclude* a conversation we already track: a `latest.ts` older
    # than the freshness window would skip the conversation on every pass and freeze its
    # cursor forever (this stranded ~40 quiet DMs weeks behind). When we hold a cursor,
    # always include and let the conversation_limit cap bound the work.
    if cursor_ts is not None and cursor_ts > 0:
        return True
    # No cursor yet (never synced): Slack's `latest.ts` is the only activity hint we have,
    # so honour it when present; otherwise include. `updated` tracks channel-property edits
    # (topic, purpose, members), NOT message activity, so it is never used as a gate.
    latest = conversation.get("latest")
    if isinstance(latest, Mapping) and latest.get("ts"):
        return float(str(latest["ts"])) >= oldest_ts
    return True


def conversation_activity_ts(
    conversation: Mapping[str, object],
    *,
    cursor_ts: float | None = None,
) -> float:
    if cursor_ts is not None and cursor_ts > 0:
        return cursor_ts
    latest = conversation.get("latest")
    if isinstance(latest, Mapping) and latest.get("ts"):
        return float(str(latest["ts"]))
    updated = conversation_updated_ts(conversation)
    if updated is not None:
        return updated
    created = conversation.get("created")
    if created not in (None, ""):
        return float(str(created))
    return 0.0


def conversation_updated_ts(conversation: Mapping[str, object]) -> float | None:
    """conversations.list's `updated`, in seconds (Slack sends milliseconds)."""
    updated = conversation.get("updated")
    if updated in (None, ""):
        return None
    value = float(str(updated))
    return value / 1000 if value > 10_000_000_000 else value


def thread_state_object_id(*, conversation_id: str, thread_ts: str) -> str:
    return f"{conversation_id}:{thread_ts}"


def ts_to_datetime(value: str) -> datetime:
    if not value:
        return datetime.fromtimestamp(0, tz=UTC)
    return datetime.fromtimestamp(float(value), tz=UTC)


def unix_to_datetime(value: object) -> datetime:
    if value in (None, ""):
        return datetime.fromtimestamp(0, tz=UTC)
    return datetime.fromtimestamp(float(value), tz=UTC)


def sync_version_from_datetime(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def bool_int(value: object) -> int:
    return 1 if bool(value) else 0


def json_dumps(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def parse_duration(value: str) -> timedelta:
    value = value.strip().lower()
    units = {"m": 60, "h": 3600, "d": 86400}
    if value[-1:] in units:
        return timedelta(seconds=int(value[:-1]) * units[value[-1]])
    return timedelta(seconds=int(value))


def run_loop(*, runner_factory: Callable[[], SlackSyncRunner], duration: timedelta, interval_seconds: int) -> None:
    deadline = time.monotonic() + duration.total_seconds()
    while True:
        runner_factory().sync_all()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(interval_seconds, remaining))


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync Slack workspace data into Postgres.")
    parser.add_argument("--validate-only", action="store_true", help="Validate Slack credentials without syncing data")
    parser.add_argument("--loop", action="store_true", help="Run repeatedly until --duration elapses")
    parser.add_argument("--duration", default="30m", help="Loop duration like 30m, 1h, 3h, 1d")
    parser.add_argument("--interval-seconds", type=int, default=900)
    parser.add_argument("--history-window-minutes", type=int, help="Only fetch recent history windows, for smoke checks")
    parser.add_argument("--skip-users", action="store_true", help="Skip users.list during this run")
    parser.add_argument("--user-page-limit", type=int, help="Maximum users.list pages to fetch in this run")
    parser.add_argument("--skip-members", action="store_true", help="Skip conversations.members during this run")
    parser.add_argument(
        "--freshness-priority",
        action="store_true",
        help="Sync recent Slack messages in UI priority order: DMs, group DMs, private channels, public channels, then metadata",
    )
    parser.add_argument(
        "--use-existing-conversations",
        action="store_true",
        help="Use cached slack_conversations rows instead of calling conversations.list",
    )
    parser.add_argument(
        "--include-archived-conversations",
        action="store_true",
        help="Include archived cached conversations when using --use-existing-conversations",
    )
    parser.add_argument(
        "--archived-only",
        action="store_true",
        help="Only sync archived cached conversations when using --use-existing-conversations",
    )
    parser.add_argument(
        "--conversation-types",
        help="Comma-separated cached conversation types to sync, like im,mpim,private_channel,public_channel",
    )
    parser.add_argument(
        "--unconfirmed-start-only",
        action="store_true",
        help="When using cached conversations, only load conversations whose first message was never confirmed",
    )
    parser.add_argument(
        "--zero-messages-only",
        action="store_true",
        help="When using cached conversations, only load conversations with zero stored messages",
    )
    parser.add_argument(
        "--skip-known-errors",
        action="store_true",
        help="When using cached conversations, skip objects marked terminally gone in slack_sync_state (transient errors are still retried)",
    )
    parser.add_argument("--conversation-limit", type=int, help="Maximum cached conversations to process in this run")
    parser.add_argument("--conversation-page-limit", type=int, help="Maximum conversations.list pages to fetch in this run")
    parser.add_argument("--skip-thread-replies", action="store_true", help="Skip conversations.replies during this run")
    parser.add_argument(
        "--sync-thread-replies-only",
        action="store_true",
        help="Only backfill conversations.replies for known thread parent messages",
    )
    parser.add_argument(
        "--sync-members-only",
        action="store_true",
        help="Only refresh conversations.members for cached conversations",
    )
    parser.add_argument(
        "--sync-conversations-only",
        action="store_true",
        help="Only refresh active Slack conversations without fetching messages",
    )
    parser.add_argument(
        "--sync-conversation-info-only",
        action="store_true",
        help="Only refresh conversations.info for cached active conversations",
    )
    parser.add_argument(
        "--skip-completed-threads",
        action="store_true",
        help="Skip threads already read in full for their parent's current reply counts",
    )
    parser.add_argument("--thread-order", choices=["recent", "reply_count", "oldest"], default="recent")
    parser.add_argument("--thread-limit", type=int, help="Maximum known thread parents to process")
    parser.add_argument("--thread-since-days", type=int, help="Only process known thread parents newer than this many days")
    parser.add_argument(
        "--thread-missing-replies-only",
        action="store_true",
        help="Only process threads holding fewer replies than their parent's reply_count",
    )
    parser.add_argument(
        "--max-rate-limit-sleep-seconds",
        type=int,
        help="Fail the run after this many cumulative Slack 429 sleep seconds",
    )
    parser.add_argument(
        "--skip-completed-full",
        action="store_true",
        help="When force-full syncing, skip conversations whose first message was already reached",
    )
    args = parser.parse_args()

    from personal_data_warehouse.warehouse import warehouse_from_settings

    settings = load_settings(require_gmail=False, require_slack=True)
    warehouse = warehouse_from_settings(settings)
    history_window = timedelta(minutes=args.history_window_minutes) if args.history_window_minutes else None

    class PrintLogger:
        def info(self, message, *values):
            print(message % values if values else message, flush=True)

        def warning(self, message, *values):
            print("WARNING: " + (message % values if values else message), flush=True)

    conversation_types = tuple(item.strip() for item in (args.conversation_types or "").split(",") if item.strip())

    def make_runner() -> SlackSyncRunner:
        return SlackSyncRunner(
            settings=settings,
            warehouse=warehouse,
            logger=PrintLogger(),
            history_window=history_window,
            sync_users=not args.skip_users,
            user_page_limit=args.user_page_limit,
            sync_members=not args.skip_members,
            freshness_priority=args.freshness_priority,
            use_existing_conversations=args.use_existing_conversations,
            include_archived_conversations=args.include_archived_conversations,
            archived_only=args.archived_only,
            conversation_types=conversation_types,
            unconfirmed_start_only=args.unconfirmed_start_only,
            zero_messages_only=args.zero_messages_only,
            skip_known_errors=args.skip_known_errors,
            conversation_limit=args.conversation_limit,
            conversation_page_limit=args.conversation_page_limit,
            sync_thread_replies=not args.skip_thread_replies,
            sync_thread_replies_only=args.sync_thread_replies_only,
            sync_members_only=args.sync_members_only,
            sync_conversations_only=args.sync_conversations_only,
            sync_conversation_info_only=args.sync_conversation_info_only,
            skip_completed_full=args.skip_completed_full,
            skip_completed_threads=args.skip_completed_threads,
            thread_order=args.thread_order,
            thread_limit=args.thread_limit,
            thread_since_days=args.thread_since_days,
            thread_missing_replies_only=args.thread_missing_replies_only,
            max_rate_limit_sleep_seconds=args.max_rate_limit_sleep_seconds,
        )

    if args.validate_only:
        results = make_runner().validate_all()
        for result in results:
            print(f"ok account={result['account']} team={result['team']} team_id={result['team_id']} domain={result['domain']}")
        return

    if args.loop:
        run_loop(runner_factory=make_runner, duration=parse_duration(args.duration), interval_seconds=args.interval_seconds)
        return

    summaries = make_runner().sync_all()
    for summary in summaries:
        print(
            "ok "
            f"account={summary.account} team_id={summary.team_id} sync_type={summary.sync_type} "
            f"conversations={summary.conversations_seen} messages={summary.messages_written} "
            f"users={summary.users_written} files={summary.files_written}"
        )


if __name__ == "__main__":
    main()
