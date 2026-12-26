"""The GitHub sync: search finds what the login touched, thread lists fill in the talk.

One run, in order, under a shared request/time budget:

1. **Events feed** per credential: ``/users/<login>/events`` newest first,
   stopping at the first page holding an event already archived. GitHub
   keeps 90 days, so this is only the low-latency path; nothing depends on it
   for history.
2. **Incremental search** per credential and stream: each search re-run with
   ``updated:>=`` (commits: ``committer-date:>=``) the stream's watermark, an
   hour of overlap for search-index lag. Ids dedupe the overlap. A read that
   is short of GitHub's count, or timed out, holds the watermark so the next
   run reads it again; after ``MAX_INCREMENTAL_SHORT_READS`` runs the stream
   moves on and the shortfall is recorded with the history walk's.
3. **Recent sweep** (commits only), once a day: the last
   ``RECENT_LOOKBACK`` of ``committer-date:`` through the walk below. A commit
   pushed hours or days after it was made is older than the watermark, so the
   incremental search never sees it. The sweep has a state row of its own.
4. **Backfill search** per credential and stream: the same search walked
   newest to oldest in ``created:`` (commits: ``author-date:``) windows that
   halve until GitHub's 1,000-result cap holds and double again when they
   come back thin. A window is done when it holds as many distinct rows as
   GitHub counted and no search timed out; otherwise it is read again and
   split, a limited number of times, and then recorded as short, which keeps
   the stream ``partial`` on ``/pipelines``. One second of commits over the
   cap can be neither split nor listed whole, so that window alone is held
   against the rows PDW has for that second, and the state row says so. The
   cursor is persisted after every window, so a run cut short resumes where
   it stopped; it ends at the floor (GitHub's launch). Commits are walked
   again ``HISTORY_REPEAT`` after the last walk ended, for copies of
   repositories published with old dates; until the new walk ends, the last
   one's result (complete, or short by so many) stands. Raising a stream's
   ``walk_version`` walks it again at once.
5. **Threads**: every archived issue whose comment walk is unread, or older
   than the issue's ``updated_at``, has its comments (and, for a PR, its
   reviews and review comments) read, by anyone. That is what puts other
   people's replies to Zach's PRs on the timeline.

Walk state is per (stream, credential scope), so adding a token that can see
private repositories walks history again for that scope only. A rejected
credential is ``action_required`` on its own rows and the other credentials
keep working; throttling ends that credential's run cleanly.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import logging
from typing import Any

from personal_data_warehouse.source_sla import record_upstream_observation
from personal_data_warehouse.github_api import (
    EPOCH,
    PER_PAGE,
    SEARCH_RESULT_CAP,
    GitHubAuthError,
    GitHubBudgetExhausted,
    GitHubClient,
    GitHubError,
    GitHubNotFoundError,
    GitHubRateLimitError,
    comment_row,
    commit_row,
    dedupe,
    event_row,
    iso,
    issue_row,
    parse_ts,
)

STATUS_OK = "ok"
STATUS_ERROR = "error"
STATUS_ACTION_REQUIRED = "action_required"
#: Working, but a search came back short of GitHub's count.
STATUS_PARTIAL = "partial"
#: GitHub launched in 2008; nothing a login did is older.
BACKFILL_FLOOR = datetime(2008, 1, 1, tzinfo=UTC)
INITIAL_SPAN = timedelta(days=90)
#: GitHub's dates have no finer grain, so no window can.
MIN_SPAN = timedelta(seconds=1)
MAX_SPAN = timedelta(days=4 * 365)
#: The stored column behind each date a commit walk can go by.
COMMIT_DATE_COLUMNS = {"author-date": "authored_at", "committer-date": "committed_at"}
#: A window this thin doubles the next one.
THIN_WINDOW = 300
#: Reads of one stretch of history before its shortfall is recorded instead.
MAX_WINDOW_READS = 4
#: How often the last days of commits are read again, start to start. With the
#: poll interval on top this stays under a day.
RECENT_REPEAT = timedelta(hours=23)
#: A commit may become visible three days after its committer date, and just
#: after a sweep passed it, so the next one must reach back four; the fifth
#: day covers runs that did not happen.
RECENT_LOOKBACK = timedelta(days=5)
#: From the end of one walk of the whole commit history to the next one's start.
HISTORY_REPEAT = timedelta(days=30)
INCREMENTAL_OVERLAP = timedelta(hours=1)
INITIAL_INCREMENTAL_LOOKBACK = timedelta(days=2)
#: Runs in a row (a day of them) that a short search may hold the watermark.
MAX_INCREMENTAL_SHORT_READS = 96
MAX_INCREMENTAL_PAGES = SEARCH_RESULT_CAP // 100
MAX_EVENT_PAGES = 3
THREADS_STREAM = "threads"
THREADS_SCOPE = "all"


@dataclass(frozen=True)
class SearchStream:
    name: str
    kind: str  # issues | commits
    query: str  # formatted with {account}
    created_qualifier: str
    updated_qualifier: str
    #: Raise to walk this stream's whole history again at once.
    walk_version: int = 0
    #: Walk again this long after the last walk ended; None: never.
    repeat_after: timedelta | None = None
    #: Walk back only this far, timing ``repeat_after`` from the walk's start.
    lookback: timedelta | None = None

    def render(self, account: str) -> str:
        return self.query.format(account=account)


STREAMS: tuple[SearchStream, ...] = (
    # involves: = author OR assignee OR mentions OR commenter.
    SearchStream("issues_involved", "issues", "involves:{account} is:issue", "created", "updated"),
    SearchStream("prs_involved", "issues", "involves:{account} is:pr", "created", "updated"),
    SearchStream("prs_reviewed", "issues", "reviewed-by:{account} is:pr", "created", "updated"),
    # 1: the first walk predates the check against GitHub's count.
    SearchStream(
        "commits_authored", "commits", "author:{account}", "author-date", "committer-date",
        walk_version=1, repeat_after=HISTORY_REPEAT,
    ),
)

#: The daily sweep. By committer date, which is what lateness is measured from:
#: a rebased commit keeps an author date of long ago.
RECENT_COMMITS = SearchStream(
    "commits_recent", "commits", "author:{account}", "committer-date", "committer-date",
    repeat_after=RECENT_REPEAT, lookback=RECENT_LOOKBACK,
)


@dataclass
class GitHubSyncSummary:
    account: str
    events: int = 0
    issues: int = 0
    commits: int = 0
    comments: int = 0
    threads_read: int = 0
    threads_remaining: int = 0
    backfill_complete: dict[str, bool] = field(default_factory=dict)
    failures: dict[str, str] = field(default_factory=dict)
    rate_limited: list[str] = field(default_factory=list)
    budget_exhausted: bool = False
    requests: int = 0


class _StopClient(Exception):
    """This credential is done for the run (rejected or throttled)."""


class GitHubSyncRunner:
    def __init__(
        self,
        *,
        warehouse: Any,
        clients: Sequence[GitHubClient],
        account: str,
        budget: Any,
        backfill_share: float = 0.6,
        now: Callable[[], datetime] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        if not clients:
            raise ValueError("GitHub sync needs at least one credential")
        self._wh = warehouse
        self._clients = list(clients)
        self._account = account
        self._budget = budget
        # Backfill may spend until this share of the run (requests OR time,
        # whichever is scarcer) remains; the rest is the thread walk's, so a
        # long history never starves conversations. Time is usually the
        # scarcer: the first production run spent its ten minutes on 385
        # requests and read no thread.
        self._thread_reserve = 1.0 - backfill_share
        self._now = now or (lambda: datetime.now(tz=UTC))
        self._log = logger or logging.getLogger(__name__)
        self._summary = GitHubSyncSummary(account=account)
        self._stopped: set[str] = set()
        self._state: dict[str, dict[str, Any]] = {}

    # --- run ------------------------------------------------------------------

    def sync(self) -> GitHubSyncSummary:
        self._wh.ensure_github_tables()
        self._state = self._wh.load_github_sync_state(account=self._account)
        self._run_start = self._now()
        try:
            for client in self._clients:
                self._guarded(client, "events", lambda c=client: self._sync_events(c))
            for client in self._clients:
                for stream in STREAMS:
                    self._guarded(client, stream.name, lambda c=client, s=stream: self._incremental(c, s))
            for client in self._clients:
                for stream in (RECENT_COMMITS, *STREAMS):
                    self._guarded(client, stream.name, lambda c=client, s=stream: self._backfill(c, s))
            self._sync_threads()
        except GitHubBudgetExhausted as exc:
            self._summary.budget_exhausted = True
            self._log.info("GitHub run budget spent; resuming next run: %s", exc)
        self._summary.requests = int(getattr(self._budget, "used", 0))
        return self._summary

    def _guarded(self, client: GitHubClient, stream: str, work: Callable[[], None]) -> None:
        if client.scope in self._stopped:
            return
        try:
            work()
        except GitHubAuthError as exc:
            self._stopped.add(client.scope)
            self._summary.failures[f"{stream}@{client.scope}"] = str(exc)
            self._mark_scope(client.scope, STATUS_ACTION_REQUIRED, str(exc))
        except GitHubRateLimitError as exc:
            self._stopped.add(client.scope)
            self._summary.rate_limited.append(client.scope)
            self._log.warning("GitHub throttled %s; stopping it for this run: %s", client.scope, exc)
        except GitHubBudgetExhausted:
            raise
        except GitHubError as exc:
            self._summary.failures[f"{stream}@{client.scope}"] = str(exc)
            self._save(stream, client.scope, status=STATUS_ERROR, error=str(exc))

    # --- state ----------------------------------------------------------------

    def _row(self, stream: str, scope: str) -> dict[str, Any]:
        key = f"{stream}@{scope}"
        row = self._state.get(key)
        if row is None:
            row = {
                "account": self._account,
                "stream": key,
                "credential_scope": scope,
                "status": STATUS_OK,
                "error": "",
                "last_success_at": EPOCH,
                "backfill_cursor_at": EPOCH,
                "backfill_span_seconds": 0,
                "backfill_started_at": EPOCH,
                "backfill_completed_at": EPOCH,
                "backfill_window_reads": 0,
                "backfill_version": 0,
                "backfill_short_windows": 0,
                "backfill_missing_items": 0,
                "backfill_walk_short_windows": 0,
                "backfill_walk_missing_items": 0,
                "backfill_held_windows": 0,
                "backfill_walk_held_windows": 0,
                "incremental_watermark_at": EPOCH,
                "incremental_short_reads": 0,
                "incremental_missing_items": 0,
                "items_seen": 0,
            }
            self._state[key] = row
        return row

    def _save(self, stream: str, scope: str, *, status: str = STATUS_OK, error: str = "", **changes: Any) -> None:
        row = self._row(stream, scope)
        row.update(changes)
        now = self._now()
        if status == STATUS_OK:
            row["last_success_at"] = now
            shortfall, compared = self._shortfall(stream, row), self._held_note(stream, row)
            if shortfall:
                status = STATUS_PARTIAL
            # On a row that is ok this is a remark: only an alarm status
            # brings `error` to /pipelines.
            error = "; ".join(filter(None, (shortfall, compared)))
        row["status"] = status
        row["error"] = error
        row["updated_at"] = now
        row["sync_version"] = int(now.timestamp() * 1_000_000)
        self._wh.save_github_sync_state(row)

    @staticmethod
    def _shortfall(stream: str, row: Mapping[str, Any]) -> str:
        """What the row says is missing, in words; empty when nothing is."""
        parts = []
        # Until a complete read of the same stretch.
        if reads := int(row.get("incremental_short_reads") or 0):
            parts.append(
                f"{stream} new items: {reads} search{'' if reads == 1 else 'es'} in a row short of GitHub's count, "
                f"{int(row.get('incremental_missing_items') or 0)} rows missing"
            )
        # Outlives the clean runs after the walk, until the next walk ends. A
        # first walk has no earlier result to stand, so it shows its own.
        windows, missing = int(row.get("backfill_short_windows") or 0), int(row.get("backfill_missing_items") or 0)
        if not windows and (row.get("backfill_completed_at") or EPOCH) <= EPOCH:
            windows = int(row.get("backfill_walk_short_windows") or 0)
            missing = int(row.get("backfill_walk_missing_items") or 0)
        if windows:
            parts.append(
                f"{stream} history: {windows} window{'' if windows == 1 else 's'} short of GitHub's count, "
                f"{missing} rows missing"
            )
        return "; ".join(parts)

    @staticmethod
    def _held_note(stream: str, row: Mapping[str, Any]) -> str:
        """Which windows were compared by the rows PDW holds; empty when none was."""
        windows = int(row.get("backfill_held_windows") or 0)
        if not windows and (row.get("backfill_completed_at") or EPOCH) <= EPOCH:
            windows = int(row.get("backfill_walk_held_windows") or 0)
        if not windows:
            return ""
        return (
            f"{stream} history: {windows} one-second window{'' if windows == 1 else 's'} over GitHub's search cap "
            "compared by the rows PDW holds, which can include commits GitHub no longer shows"
        )

    def _mark_scope(self, scope: str, status: str, error: str) -> None:
        # Not the recent sweep's row: it is saved only when a sweep is due, so
        # the mark would outlive the repaired credential by up to a day.
        for stream in ("events", *(s.name for s in STREAMS)):
            self._save(stream, scope, status=status, error=error)

    # --- stage 1: events --------------------------------------------------------

    def _sync_events(self, client: GitHubClient) -> None:
        now = self._now()
        stored = 0
        for page in range(1, MAX_EVENT_PAGES + 1):
            events = client.user_events(self._account, page=page)
            rows = [event_row(self._account, e, now=now) for e in events]
            if page == 1:
                # C11: the feed is newest first, so page one's newest event is
                # GitHub's own newest for this credential, recorded before
                # writing. An empty feed (90 days with nothing) is a fresh look.
                newest = max(rows, key=lambda r: r["created_at"], default=None)
                record_upstream_observation(
                    self._wh,
                    self._log,
                    pipeline="github",
                    scope=f"{self._account}/{client.scope}",
                    upstream_newest_at=newest["created_at"] if newest else None,
                    upstream_newest_id=newest["event_id"] if newest else "",
                    detail="/users/<login>/events page 1: the newest event",
                )
            if not events:
                break
            known = self._wh.github_known_event_ids(account=self._account, event_ids=[r["event_id"] for r in rows])
            self._wh.upsert_github_events(dedupe(rows, lambda r: (r["event_id"],)))
            stored += len(rows) - len(known)
            if known or len(events) < 100:
                break
        self._summary.events += stored
        row = self._row("events", client.scope)
        self._save("events", client.scope, items_seen=int(row.get("items_seen") or 0) + stored)

    # --- stage 2: incremental search --------------------------------------------

    def _incremental(self, client: GitHubClient, stream: SearchStream) -> None:
        row = self._row(stream.name, client.scope)
        watermark = row.get("incremental_watermark_at") or EPOCH
        if watermark <= EPOCH:
            watermark = self._run_start - INITIAL_INCREMENTAL_LOOKBACK
        query = f"{stream.render(self._account)} {stream.updated_qualifier}:>={iso(watermark - INCREMENTAL_OVERLAP)}"
        fetched = 0
        found: set[tuple[Any, ...]] = set()
        last_seen = EPOCH
        total, incomplete = 0, False
        for page in range(1, MAX_INCREMENTAL_PAGES + 1):
            result = client.search(stream.kind, query, page=page, sort=stream.updated_qualifier, order="asc")
            total, incomplete = max(total, result.total_count), incomplete or result.incomplete
            if not result.items:
                break
            found |= self._store(stream, result.items)
            fetched += len(result.items)
            last_seen = self._updated_ts(stream, result.items[-1])
            if fetched >= min(total, SEARCH_RESULT_CAP) or len(result.items) < 100:
                break
        # More than one search can return means a long outage: advance only as
        # far as what was actually read, sorted ascending, and finish next run.
        # Unless that is no further than before: then it is short like any other.
        capped = total > SEARCH_RESULT_CAP and last_seen > watermark
        new_watermark = last_seen if capped else self._run_start
        missing = max((SEARCH_RESULT_CAP if capped else total) - len(found), 0)
        short_reads = int(row.get("incremental_short_reads") or 0) + 1 if incomplete or missing else 0
        given_up = {}
        if short_reads >= MAX_INCREMENTAL_SHORT_READS:
            # Never going to be whole: move on, and leave the hole on record
            # with the history walk's, since only another walk can fill it.
            self._log.warning(
                "GitHub %s@%s is short of new items since %s after %d runs: %d of %d results",
                stream.name, client.scope, iso(watermark), short_reads, len(found), total,
            )
            # A walk under way began before these rows, so its end must not
            # clear them: they go on its count too. The next walk zeroes it.
            given_up = {
                column: int(row.get(column) or 0) + more
                for column, more in (
                    ("backfill_short_windows", 1),
                    ("backfill_missing_items", missing),
                    ("backfill_walk_short_windows", 1),
                    ("backfill_walk_missing_items", missing),
                )
            }
            short_reads = missing = 0
        self._save(
            stream.name,
            client.scope,
            # A short read proves nothing past the old watermark.
            incremental_watermark_at=watermark if short_reads else max(new_watermark, watermark),
            incremental_short_reads=short_reads,
            incremental_missing_items=missing,
            items_seen=int(row.get("items_seen") or 0) + len(found),
            **given_up,
        )

    # --- stages 3 and 4: recent sweep and backfill search -------------------------

    def _backfill(self, client: GitHubClient, stream: SearchStream) -> None:
        row = self._row(stream.name, client.scope)
        key = f"{stream.name}@{client.scope}"
        if int(row.get("backfill_version") or 0) < stream.walk_version:
            row.update(backfill_version=stream.walk_version, backfill_cursor_at=EPOCH, backfill_completed_at=EPOCH)
        completed = row.get("backfill_completed_at") or EPOCH
        if stream.lookback is None:
            # A repeat walk does not make a complete history incomplete.
            self._summary.backfill_complete[key] = completed > EPOCH and not row.get("backfill_short_windows")
        cursor = row.get("backfill_cursor_at") or EPOCH
        started = row.get("backfill_started_at") or EPOCH
        floor = self._walk_floor(stream, started)
        if cursor <= max(floor, EPOCH):
            # No walk under way: begin one if it is the first, or due.
            since = completed if stream.lookback is None else started
            if completed > EPOCH and (stream.repeat_after is None or self._run_start - since < stream.repeat_after):
                return
            cursor = started = self._run_start
            floor = self._walk_floor(stream, started)
            row.update(
                backfill_cursor_at=cursor,
                backfill_span_seconds=int(min(INITIAL_SPAN, cursor - floor).total_seconds()),
                backfill_started_at=started,
                backfill_window_reads=0,
                backfill_walk_short_windows=0,
                backfill_walk_missing_items=0,
                backfill_walk_held_windows=0,
            )
        span = timedelta(seconds=int(row.get("backfill_span_seconds") or 0)) or INITIAL_SPAN
        base_query = stream.render(self._account)
        reads = int(row.get("backfill_window_reads") or 0)
        found: set[tuple[Any, ...]] = set()
        limit = PER_PAGE if reads else SEARCH_RESULT_CAP
        while cursor > floor and self._budget.fraction_left() > self._thread_reserve:
            start = max(floor, cursor - span)
            end = cursor - timedelta(seconds=1)
            query = f"{base_query} {stream.created_qualifier}:{iso(start)}..{iso(end)}"
            # A repeat read asks for the other sort order: another page edge
            # for equal dates, and the far end of a window over the cap.
            order = "asc" if reads % 2 else "desc"
            first = client.search(stream.kind, query, page=1, sort=stream.created_qualifier, order=order)
            if first.total_count > limit and span > MIN_SPAN:
                span = max(span / 2, MIN_SPAN)
                found = set()
                continue
            items = list(first.items)
            total, incomplete = first.total_count, first.incomplete
            page = 2
            while len(items) < min(total, SEARCH_RESULT_CAP) and first.items:
                more = client.search(stream.kind, query, page=page, sort=stream.created_qualifier, order=order)
                total, incomplete = max(total, more.total_count), incomplete or more.incomplete
                if not more.items:
                    break
                items.extend(more.items)
                page += 1
            found |= self._store(stream, items)
            reads += 1
            have = len(found)
            by_held = stream.kind == "commits" and iso(start) == iso(end) and total > SEARCH_RESULT_CAP
            if by_held:
                # No search can list this window whole; earlier ones may have
                # brought the rest, so count what is stored, this read included.
                have = self._held_commits(client, stream, start)
            missing = max(total - have, 0)
            short = incomplete or missing > 0
            if short and reads < MAX_WINDOW_READS:
                # GitHub does not order equal dates, so they can move between
                # pages: from here on, split until a window fits in one page.
                # One that already does is read in both orders, then split.
                if reads % 2 == 0 and span > MIN_SPAN:
                    span = max(span / 2, MIN_SPAN)
                    found = set()
                limit = PER_PAGE
                continue
            if short:
                self._log.warning(
                    "GitHub %s window %s..%s is short: %d of %d rows after %d reads%s",
                    key, iso(start), iso(end), have, total, reads, ", search timed out" if incomplete else "",
                )
            seen = len(found)
            reads, found, limit = 0, set(), SEARCH_RESULT_CAP
            cursor = start
            if total < THIN_WINDOW:
                span = min(span * 2, MAX_SPAN)
            done = cursor <= floor
            short_windows = int(row.get("backfill_walk_short_windows") or 0) + int(short)
            missing_items = int(row.get("backfill_walk_missing_items") or 0) + missing
            held_windows = int(row.get("backfill_walk_held_windows") or 0) + int(by_held)
            # Only a finished walk replaces what the last one reported.
            finished = {
                "backfill_completed_at": self._now(),
                "backfill_short_windows": short_windows,
                "backfill_missing_items": missing_items,
                "backfill_held_windows": held_windows,
            }
            self._save(
                stream.name,
                client.scope,
                backfill_cursor_at=cursor,
                backfill_span_seconds=int(span.total_seconds()),
                backfill_window_reads=0,
                backfill_walk_short_windows=short_windows,
                backfill_walk_missing_items=missing_items,
                backfill_walk_held_windows=held_windows,
                items_seen=int(row.get("items_seen") or 0) + seen,
                **(finished if done else {}),
            )
            if done:
                if stream.lookback is None:
                    self._summary.backfill_complete[key] = not short_windows
                return
        # Out of this run's share: the next one goes on splitting and reading
        # this window, or a window costlier than a run would never be passed.
        self._save(
            stream.name,
            client.scope,
            backfill_cursor_at=cursor,
            backfill_span_seconds=int(span.total_seconds()),
            backfill_window_reads=reads,
        )

    @staticmethod
    def _walk_floor(stream: SearchStream, started: datetime) -> datetime:
        return BACKFILL_FLOOR if stream.lookback is None else started - stream.lookback

    # --- storage helpers ----------------------------------------------------------

    def _updated_ts(self, stream: SearchStream, item: Mapping[str, Any]) -> datetime:
        if stream.kind == "commits":
            return parse_ts(((item.get("commit") or {}).get("committer") or {}).get("date"))
        return parse_ts(item.get("updated_at"))

    def _held_commits(self, client: GitHubClient, stream: SearchStream, start: datetime) -> int:
        """Commits PDW holds for the second at ``start`` that this credential's search could count."""
        # The walk's edges carry fractions of a second; the query drops them.
        second = start.replace(microsecond=0)
        # Only a token sees private repositories, and a row does not say which
        # token found it: with several, private rows are left out, which can
        # only overstate what is missing.
        sees_private = client.scope.startswith("token:") and len(self._clients) == 1
        return self._wh.github_commits_held(
            account=self._account,
            date_column=COMMIT_DATE_COLUMNS[stream.created_qualifier],
            start=second,
            end=second + MIN_SPAN,
            include_private=sees_private,
        )

    def _store(self, stream: SearchStream, items: Sequence[Mapping[str, Any]]) -> set[tuple[Any, ...]]:
        """Upsert one read's rows; returns their distinct keys."""
        if not items:
            return set()
        now = self._now()
        if stream.kind == "commits":
            rows = [commit_row(self._account, i, now=now) for i in items]
            rows = [r for r in rows if r["repo"] and r["sha"]]
            rows = dedupe(rows, lambda r: (r["repo"], r["sha"]))
            self._wh.upsert_github_commits(rows)
            self._summary.commits += len(rows)
            return {(r["repo"], r["sha"]) for r in rows}
        rows = [issue_row(self._account, i, now=now) for i in items]
        rows = [r for r in rows if r["issue_id"] and r["repo"]]
        rows = dedupe(rows, lambda r: (r["issue_id"],))
        self._wh.upsert_github_issues(rows)
        self._summary.issues += len(rows)
        return {(r["issue_id"],) for r in rows}

    # --- stage 5: threads ------------------------------------------------------------

    def _sync_threads(self) -> None:
        clients = [c for c in self._clients if c.scope not in self._stopped]
        if not clients:
            return
        due = self._wh.github_threads_due(account=self._account, limit=max(self._budget.remaining(), 1))
        read = 0
        for issue in due:
            if not clients:
                break
            try:
                status = self._read_thread(clients, issue)
            except GitHubRateLimitError as exc:
                self._log.warning("GitHub throttled the thread walk; resuming next run: %s", exc)
                self._summary.rate_limited.append(THREADS_STREAM)
                break
            except GitHubAuthError as exc:
                self._summary.failures[THREADS_STREAM] = str(exc)
                break
            except GitHubBudgetExhausted:
                self._summary.threads_remaining = len(due) - read
                self._save(THREADS_STREAM, THREADS_SCOPE)
                raise
            except GitHubError as exc:
                self._log.warning("GitHub thread %s#%s failed: %s", issue["repo"], issue["issue_number"], exc)
                status = STATUS_ERROR
            self._wh.mark_github_thread(
                account=self._account,
                issue_id=str(issue["issue_id"]),
                thread_updated_at=issue["updated_at"],
                status=status,
                now=self._now(),
            )
            read += 1
            # Counted as it happens: a spent budget raises out of this loop.
            self._summary.threads_read += 1
        self._summary.threads_remaining = max(len(due) - read, 0)
        self._save(THREADS_STREAM, THREADS_SCOPE)

    def _read_thread(self, clients: Sequence[GitHubClient], issue: Mapping[str, Any]) -> str:
        """Read one thread with the first credential that can see it."""
        repo = str(issue["repo"])
        number = int(issue["issue_number"])
        issue_id = str(issue["issue_id"])
        previously = (issue.get("thread_synced_at") or EPOCH) > EPOCH
        since = (issue.get("thread_updated_at") or EPOCH) - INCREMENTAL_OVERLAP if previously else None
        for client in clients:
            try:
                rows = self._thread_rows(client, repo, number, issue_id, bool(issue["is_pull_request"]), since)
            except GitHubNotFoundError:
                continue
            self._wh.upsert_github_comments(dedupe(rows, lambda r: (r["comment_kind"], r["comment_id"])))
            self._summary.comments += len(rows)
            return STATUS_OK
        return "not_found"

    def _thread_rows(
        self,
        client: GitHubClient,
        repo: str,
        number: int,
        issue_id: str,
        is_pull: bool,
        since: datetime | None,
    ) -> list[dict[str, Any]]:
        now = self._now()

        def rows(kind: str, items: Any) -> list[dict[str, Any]]:
            return [
                comment_row(self._account, kind, i, repo=repo, issue_number=number, issue_id=issue_id, now=now)
                for i in items
            ]

        out = rows("issue_comment", client.issue_comments(repo, number, since=since))
        if is_pull:
            out += rows("review", client.pull_reviews(repo, number))
            out += rows("review_comment", client.pull_review_comments(repo, number, since=since))
        return [r for r in out if r["comment_id"]]


def public_summary(summary: GitHubSyncSummary) -> dict[str, Any]:
    return {
        "account": summary.account,
        "events": summary.events,
        "issues": summary.issues,
        "commits": summary.commits,
        "comments": summary.comments,
        "threads_read": summary.threads_read,
        "threads_remaining": summary.threads_remaining,
        "backfill_complete": dict(summary.backfill_complete),
        "failures": dict(summary.failures),
        "rate_limited": list(summary.rate_limited),
        "budget_exhausted": summary.budget_exhausted,
        "requests": summary.requests,
    }
