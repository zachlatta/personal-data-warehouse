"""Compare PDW's Gmail, Calendar and Drive with Google: counts and oldest dates.

``source_sla`` asks each source for its NEWEST item, so it cannot see a hole
behind an item that landed. This weekly pass lists everything Google holds, per
mailbox, owned calendar and Drive account, matches it with ``base_*`` by stable
id, and stores counts and dates only in ``ops.google_reconciliation``
(``marts_ops.google_reconciliation``). Ids live in memory for the length of one
comparison and appear in no row, log line or error.

It only reads. Every Google call goes through :class:`ReadOnlyGoogle`, which
refuses anything but ``list``/``get``/``getProfile``, starts at most one call a
second (mail: one every two), and leaves the service alone at a quota error so
the normal syncs keep the quota. Only a mailbox that hit a short rate limit is
asked again, after a long pause, more slowly and a fixed number of times a run.
It reads the syncs' checkpoints and never writes one.

What counts as a gap. PDW is read before and after the listing, and Google is
asked what changed since the comparison began. An item either side gained or
lost in that time is *in flight*, counted apart. What is left is checked once
more against PDW after every listing is done, because a sync that was a few
minutes behind has caught up by then.

A gap whose harmlessness is proven, item by item, from what PDW stored and what
Google answered in this comparison is *explained*: old copies of a cancelled
series, and purged spam or trash. It leaves both totals. An item still missing at
Google keeps the reason why; one missing in PDW has none (``gap_reasons_json``).

An incomplete listing (quota, run-time cap, ``incompleteSearch``, an error) has
NULL counts, gaps and dates and says why, so a partial count cannot be read as
a total. ``pages_read`` and ``google_items_read`` say how far it got.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
import json
import logging
import re
import threading
import time
from typing import Any

from googleapiclient.errors import HttpError

from personal_data_warehouse.calendar_sync import (
    build_calendar_service,
    event_updated_at,
    execute_calendar_request,
    iter_event_pages,
    own_secondary_calendar_ids,
    parse_calendar_event_time,
    parse_rfc3339,
)
from personal_data_warehouse.config import CalendarAccount, GmailAccount, Settings
from personal_data_warehouse.gmail_sync import (
    build_gmail_service,
    current_history_id,
    execute_gmail_request,
    internal_date_from_message,
    iter_full_message_id_batches,
)
from personal_data_warehouse.google_drive_source_sync import FOLDER_MIME, GoogleApiDriveClient

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

GMAIL = "gmail"
CALENDAR = "google_calendar"
DRIVE = "google_drive"

#: At most one Google call starts per this many seconds, across all services.
CALL_SPACING_SECONDS = 1.0
#: Mail calls start this many times further apart than that, and twice as far
#: again after each quota pause, up to the maximum.
GMAIL_PACE = 2
MAX_PACE = 4
#: A mailbox that hit a short rate limit is left alone this long (longer if
#: Google's Retry-After says so), this many times a run, before the call is
#: made once more. Limits are per minute, so this is far past the refill.
QUOTA_PAUSE_SECONDS = 15 * 60
QUOTA_PAUSES_PER_RUN = 2
#: The whole pass stops listing after this long; the Dagster cap is above it.
RUN_BUDGET_SECONDS = 3 * 3600
#: The most a page may hold (Gmail's own maximum).
GMAIL_PAGE_SIZE = 500
CALENDAR_PAGE_SIZE = 2500
PDW_PAGE_ROWS = 20_000
#: Ids only PDW holds, and that the listing did not already answer for, are
#: looked up at Google one by one, this many per comparison. Any beyond it are
#: counted as missing without the second look, and
#: ``missing_at_google_unchecked`` says how many.
CONFIRM_LIMIT = 1000
#: How old PDW's last look at spam or trash must be before a 404 for it reads as
#: a purge. Google may keep such mail longer, so the age alone proves nothing.
SPAM_TRASH_AGE = timedelta(days=30)
#: What an old copy of a cancelled series is counted as: Google says in this
#: comparison that the series is cancelled, or said so before it forgot it.
CANCELLED_COPY, FORGOTTEN_COPY = "cancelled_series_copies", "forgotten_series_copies"

#: Stored with the class of limit, ``quota:user_rate_limit``.
QUOTA = "quota"
RUNTIME_CAP = "runtime_cap"
INCOMPLETE_SEARCH = "incomplete_search"

# Where an id was seen. One dict of flags instead of three sets of ids.
_BEFORE, _GOOGLE, _AFTER = 1, 2, 4


class ListingStopped(Exception):
    """A listing ended before Google had answered in full; ``reason`` is stored."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class QuotaStop(ListingStopped):
    """Google refused a call for quota. Holds a class from a fixed list, never Google's text."""

    def __init__(self, quota_class: str, retry_after_seconds: float | None) -> None:
        super().__init__(f"{QUOTA}:{quota_class}")
        self.quota_class = quota_class
        self.retry_after_seconds = retry_after_seconds

    @property
    def is_short(self) -> bool:
        """Whether waiting minutes can help: a rate, or a refusal that says when to return."""
        if self.quota_class in _LONG_QUOTAS:
            return False
        return self.quota_class in _SHORT_QUOTAS or self.retry_after_seconds is not None


class GoogleMeter:
    """Spaces Google calls out, counts the answers and enforces the run budget."""

    def __init__(
        self,
        *,
        spacing_seconds: float = CALL_SPACING_SECONDS,
        budget_seconds: float = RUN_BUDGET_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._spacing = spacing_seconds
        self._clock = clock
        self._sleep = sleep
        self._deadline = clock() + budget_seconds
        self._next_start = clock()
        #: Until when Google asked each service to be left alone.
        self._not_before: dict[str, float] = {}
        #: How many spacings apart calls start.
        self.pace = 1
        self.answers = 0

    def out_of_time(self) -> bool:
        return self._clock() >= self._deadline

    def wait_for_turn(self, service: str = "") -> None:
        """Sleep until the next call may start; raises if that is not inside the run's time."""
        wait = max(self._next_start, self._not_before.get(service, 0)) - self._clock()
        if not self.has_time_for(max(wait, 0)):
            raise ListingStopped(RUNTIME_CAP)
        if wait > 0:
            self._sleep(wait)
            if self.out_of_time():  # a sleep may take longer than asked
                raise ListingStopped(RUNTIME_CAP)
        self._next_start = self._clock() + self._spacing * self.pace

    def has_time_for(self, seconds: float) -> bool:
        return self._clock() + seconds < self._deadline

    def leave_alone(self, service: str, seconds: float) -> None:
        """No call to ``service`` starts for ``seconds``, whoever retries."""
        self._not_before[service] = max(self._not_before.get(service, 0), self._clock() + seconds)

    def pause(self, seconds: float) -> None:
        """Make no call for ``seconds``, then go slower."""
        self._sleep(seconds)
        self.pace = max(self.pace, min(self.pace * 2, MAX_PACE))


class ReadOnlyGoogle:
    """A googleapiclient resource that can only read, one metered call at a time.

    The Drive login may write, so what this pass may call is a list, not a habit.
    """

    _RESOURCES = frozenset({"users", "messages", "history", "calendarList", "events", "files", "changes"})
    _READS = frozenset({"list", "get", "getProfile"})

    def __init__(
        self,
        resource: Any,
        meter: GoogleMeter,
        *,
        service: str = "",
        attempts: int = 1,
        on_quota: Callable[[QuotaStop], None] | None = None,
    ) -> None:
        self._resource = resource
        self._meter = meter
        self._service = service
        self._attempts = attempts
        #: Returns when the refused call may be made again; raises to stop.
        self._on_quota = on_quota or _stop_at_quota

    def __getattr__(self, name: str) -> Callable[..., Any]:
        settings = {"service": self._service, "attempts": self._attempts, "on_quota": self._on_quota}
        if name in self._RESOURCES:
            return lambda: ReadOnlyGoogle(getattr(self._resource, name)(), self._meter, **settings)
        if name in self._READS:
            return lambda **kwargs: _MeteredRead(self._request(name, kwargs), self._meter, **settings)
        raise PermissionError(f"the Google reconciliation only reads; it may not call {name!r}")

    def _request(self, name: str, kwargs: Mapping[str, Any]) -> Any:
        with _google_client_not_logging():
            return getattr(self._resource, name)(**kwargs)


def _stop_at_quota(stop: QuotaStop) -> None:
    raise stop


#: Google's client logs what it is refused with: a 403's message, a body that is
#: not JSON, a URL with an id in it.
_GOOGLE_CLIENT_LOGGERS = (
    "googleapiclient.discovery",
    "googleapiclient.http",
    "googleapiclient.model",
    "google_auth_httplib2",
)


@contextmanager
def _google_client_not_logging() -> Iterator[None]:
    """Drop what Google's client logs from this thread, and nothing else, for one call.

    The failure is still stored, as a class or a status. Other threads and
    other loggers are untouched.
    """
    caller = threading.get_ident()

    def from_elsewhere(_record: logging.LogRecord) -> bool:
        return threading.get_ident() != caller

    loggers = [logging.getLogger(name) for name in _GOOGLE_CLIENT_LOGGERS]
    for logger in loggers:
        logger.addFilter(from_elsewhere)
    try:
        yield
    finally:
        for logger in loggers:
            logger.removeFilter(from_elsewhere)


class _MeteredRead:
    def __init__(
        self,
        request: Any,
        meter: GoogleMeter,
        *,
        service: str,
        attempts: int,
        on_quota: Callable[[QuotaStop], None],
    ) -> None:
        self._request = request
        self._meter = meter
        self._service = service
        self._attempts = attempts
        self._on_quota = on_quota

    def execute(self) -> Any:
        attempt = 1
        while True:
            self._meter.wait_for_turn(self._service)
            stop = None
            try:
                with _google_client_not_logging():
                    response = self._request.execute()
            except HttpError as exc:
                stop = quota_stop(exc)
                if stop is None:
                    # Before the next try, ours or the sync helpers' own.
                    self._meter.leave_alone(self._service, _retry_after_seconds(exc) or 0)
                if stop is None and (_http_status(exc) < 500 or attempt == self._attempts):
                    raise
            except OSError:
                if attempt == self._attempts:
                    raise
            else:
                self._meter.answers += 1
                return response
            if stop is None:
                attempt += 1
            else:
                # Here, before the sync helpers' own retry loops see it: they
                # would ask four more times. Outside the handler, so Google's
                # text is not chained to it.
                self._on_quota(stop)


#: What a refusal holds, lower-cased, and the class stored for it; the first
#: match wins, so a response that names a day's limit and a rate is the day's.
_QUOTA_CLASSES = (
    ("dailylimitexceeded", "daily_limit"),
    ('"1/d/', "daily_limit"),  # ErrorInfo's quota_unit, "1/d/{project}"
    ("quotaexceeded", "quota_exceeded"),
    ("too many concurrent requests", "concurrent_requests"),
    ("userratelimitexceeded", "user_rate_limit"),
    ('/{project}/{user}"', "user_rate_limit"),  # quota_unit again
    ("ratelimitexceeded", "rate_limit"),
    ("rate_limit_exceeded", "rate_limit"),
    ("resource_exhausted", "resource_exhausted"),
    ("limitexceeded", "unspecified"),
)
_SHORT_QUOTAS = frozenset({"concurrent_requests", "user_rate_limit", "rate_limit"})
_LONG_QUOTAS = frozenset({"daily_limit", "quota_exceeded"})
#: What an error's body, lower-cased, may say about when to come back: a time
#: ("Retry after 2020-01-01T00:00:00Z"), a length ("retry in 30 seconds") or
#: RetryInfo's retryDelay ("30s").
_RETRY_WORDS = r"(?:(?:retry|try again)[ -](?:after|in):?\s+|\"retrydelay\"\s*:\s*\")"
_RETRY_AT = re.compile(_RETRY_WORDS + r"(\d{4}-\d\d-\d\dt\d\d:\d\d:\d\d(?:\.\d+)?(?:z|[+-]\d\d:\d\d)?)")
_RETRY_IN = re.compile(_RETRY_WORDS + r"(\d+(?:\.\d+)?)\s*(ms|milli|s|m|h)?(?![\d:-])")
_UNIT_SECONDS = {"ms": 0.001, "milli": 0.001, "s": 1, "m": 60, "h": 3600, "": 1}


def quota_stop(exc: HttpError) -> QuotaStop | None:
    """The quota refusal in ``exc``, None for any other error."""
    status = _http_status(exc)
    if status not in (403, 429):
        return None
    content = _content(exc)
    quota_class = next((name for text, name in _QUOTA_CLASSES if text in content), None)
    if quota_class is None:
        if status == 403:
            return None
        quota_class = "unspecified"
    return QuotaStop(quota_class, _retry_after_seconds(exc))


def _content(exc: HttpError) -> str:
    content = exc.content
    return (content.decode("utf-8", "replace") if isinstance(content, bytes) else str(content)).lower()


def _retry_after_seconds(exc: HttpError) -> float | None:
    """How long Google asks to be left alone: the longest the header or the body says."""
    content = _content(exc)
    header = str(exc.resp.get("retry-after") or "").strip()
    seconds: list[float] = [
        float(number) * _UNIT_SECONDS[unit] for number, unit in _RETRY_IN.findall(content)
    ]
    times: list[Callable[[], datetime | None]] = [
        lambda text=text: parse_rfc3339(text.upper()) for text in _RETRY_AT.findall(content)
    ]
    if header.isascii() and header.isdigit():
        seconds.append(float(header))
    elif header:
        times.append(lambda: parsedate_to_datetime(header))
    for read in times:
        try:
            until = read()
        except ValueError:
            continue
        if until is not None:
            until = until if until.tzinfo else until.replace(tzinfo=UTC)
            seconds.append(max(0.0, (until - datetime.now(tz=UTC)).total_seconds()))
    return max(seconds, default=None)


def _http_status(exc: HttpError) -> int:
    return int(getattr(exc.resp, "status", 0) or 0)


def failure_reason(exc: BaseException) -> str:
    """A stored reason: a code or a class name, because messages can hold ids."""
    if isinstance(exc, ListingStopped):
        return exc.reason
    if isinstance(exc, HttpError):
        return f"google_http_{_http_status(exc)}"
    return f"error_{type(exc).__name__}"


@dataclass
class ReconciliationRow:
    """One row of ``ops.google_reconciliation``. None is "not measured"."""

    run_started_at: datetime
    source: str
    account: str
    calendar_id: str
    started_at: datetime
    finished_at: datetime
    listing_complete: int = 0
    incomplete_reason: str = ""
    pages_read: int = 0
    google_items_read: int = 0
    google_count: int | None = None
    pdw_count: int | None = None
    missing_in_pdw: int | None = None
    missing_at_google: int | None = None
    missing_at_google_unchecked: int | None = None
    added_in_flight: int | None = None
    removed_in_flight: int | None = None
    google_cancelled: int | None = None
    pdw_cancelled: int | None = None
    pdw_expanded_left_out: int | None = None
    pdw_cancelled_series_copies: int | None = None
    google_oldest_at: datetime | None = None
    pdw_oldest_at: datetime | None = None
    gap_reasons_json: str = ""
    explained_json: str = ""


@dataclass
class Comparison:
    """A finished comparison. The ids are memory only, for the last look."""

    google_count: int
    pdw_count: int
    missing_in_pdw: set[str]
    missing_at_google: set[str]
    added_in_flight: int
    removed_in_flight: int
    google_oldest_at: datetime | None = None
    pdw_oldest_at: datetime | None = None
    google_cancelled: int | None = None
    pdw_cancelled: int | None = None
    pdw_expanded_left_out: int | None = None
    pdw_cancelled_series_copies: int | None = None
    #: Those of ``missing_at_google`` past CONFIRM_LIMIT, not looked up.
    unchecked: set[str] = field(default_factory=set)
    #: Why each id of ``missing_at_google`` is a gap, in words from this module.
    reasons: dict[str, str] = field(default_factory=dict)
    explained: Counter[str] = field(default_factory=Counter)

    def explain(self, item_ids: set[str], name: str) -> None:
        """Take gaps proven harmless out of the comparison and count them apart."""
        self.missing_at_google -= item_ids
        self.pdw_count -= len(item_ids)
        if item_ids:
            self.explained[name] += len(item_ids)

    def gap_reasons_json(self) -> str:
        return json.dumps(Counter(self.reasons[item_id] for item_id in self.missing_at_google), sort_keys=True)

    def counts(self) -> dict[str, Any]:
        in_memory = ("unchecked", "reasons", "explained")
        return {
            **{name: getattr(self, name) for name in self.__dataclass_fields__ if name not in in_memory},
            "gap_reasons_json": self.gap_reasons_json(),
            "explained_json": json.dumps(self.explained, sort_keys=True),
            "missing_in_pdw": len(self.missing_in_pdw),
            "missing_at_google": len(self.missing_at_google),
            "missing_at_google_unchecked": len(self.unchecked),
        }


@dataclass
class _Listing:
    """How far a listing got, kept outside it so a failure can still say."""

    meter: GoogleMeter
    items: int = 0
    _first: int | None = None
    _pages: int | None = None

    def begin(self) -> None:
        self._first = self.meter.answers

    def end(self) -> None:
        self._pages = self.pages

    @property
    def pages(self) -> int:
        if self._pages is not None:
            return self._pages
        return 0 if self._first is None else self.meter.answers - self._first


#: An item Google returned for one id: whether it is only an expanded instance
#: of a series, and its date.
@dataclass(frozen=True)
class _AtGoogle:
    expanded: bool
    at: datetime | None


def compare(
    seen: Mapping[str, int],
    *,
    changed_at_google: Callable[[set[str], set[str]], tuple[set[str], set[str]]],
    look_up: Callable[[str], _AtGoogle | str],
    google_oldest_at: datetime | None,
    listed_as_gone: Iterable[str] = (),
) -> Comparison:
    """Sort every id into held by both, missing on one side, or in flight.

    ``changed_at_google`` gets the ids only Google and only PDW holds and
    returns which of them Google gained and lost since the comparison began.
    ``look_up`` reads one id at Google, or says why it is not there: a listing
    can skip an item that changed under it, and that is not a gap. The ids in
    ``listed_as_gone`` need no such look and take none of CONFIRM_LIMIT.
    """
    result = Comparison(
        google_count=0, pdw_count=0, missing_in_pdw=set(), missing_at_google=set(),
        added_in_flight=0, removed_in_flight=0, google_oldest_at=google_oldest_at, pdw_expanded_left_out=0,
    )  # fmt: skip
    for item_id, flags in seen.items():
        result.google_count += bool(flags & _GOOGLE)
        result.pdw_count += bool(flags & _AFTER)
        if flags & _GOOGLE and flags & _AFTER:
            continue
        if flags & _GOOGLE and not flags & _BEFORE:
            result.missing_in_pdw.add(item_id)
        elif flags & _AFTER and flags & _BEFORE:
            result.missing_at_google.add(item_id)
        elif flags & _AFTER:
            result.added_in_flight += 1
        else:  # PDW dropped it while the comparison ran
            result.removed_in_flight += 1

    if result.missing_in_pdw or result.missing_at_google:
        gained, lost = changed_at_google(result.missing_in_pdw, result.missing_at_google)
        gained, lost = gained & result.missing_in_pdw, lost & result.missing_at_google
        result.missing_in_pdw -= gained
        result.missing_at_google -= lost
        result.added_in_flight += len(gained)
        result.removed_in_flight += len(lost)

    to_confirm = sorted(result.missing_at_google.difference(listed_as_gone))
    result.unchecked = set(to_confirm[CONFIRM_LIMIT:])
    result.reasons = dict.fromkeys(result.missing_at_google, "google_lists_it_cancelled")
    result.reasons.update(dict.fromkeys(result.unchecked, "not_looked_up"))
    for item_id in to_confirm[:CONFIRM_LIMIT]:
        found = look_up(item_id)
        if isinstance(found, str):
            result.reasons[item_id] = found
            continue
        result.missing_at_google.discard(item_id)
        if found.expanded:
            result.pdw_count -= 1
            result.pdw_expanded_left_out += 1
        else:
            result.google_count += 1
            result.google_oldest_at = _earlier(result.google_oldest_at, found.at)
    return result


class GoogleReconciliationRunner:
    def __init__(
        self,
        *,
        settings: Settings,
        warehouse: Any,
        logger: Any,
        meter: GoogleMeter | None = None,
        gmail_service: Callable[[GmailAccount], Any] | None = None,
        calendar_service: Callable[[CalendarAccount], Any] | None = None,
        drive_service: Callable[[str], Any] | None = None,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self._settings = settings
        self._warehouse = warehouse
        self._logger = logger
        self._meter = meter or GoogleMeter()
        self._gmail_service = gmail_service or (
            lambda account: build_gmail_service(account=account, settings=settings)
        )
        self._calendar_service = calendar_service or (
            lambda account: build_calendar_service(account=account, settings=settings)
        )
        self._drive_service = drive_service or self._build_drive_service
        self._now = now or (lambda: datetime.now(tz=UTC))
        self._run_started_at = self._now()
        #: Why each service that may not be called again this run stopped.
        self._stopped: dict[str, str] = {}
        #: Quota pauses this run took, by class.
        self.quota_pauses: Counter[str] = Counter()

    def run(self) -> list[ReconciliationRow]:
        """Compare every scope, storing each row as it finishes.

        Calendar and Drive go first: their syncs run every 5 and 30 minutes,
        so the mail listing gives them time to catch up before the last look.
        """
        self._run_started_at = self._now()
        self._stopped.clear()
        self.quota_pauses.clear()
        finished: list[tuple[ReconciliationRow, Comparison, _PdwItems]] = []
        rows: list[ReconciliationRow] = []
        for scopes in (self._calendar_scopes(), self._drive_scopes(), self._gmail_scopes()):
            for scope in scopes:
                row, comparison = self._check(scope)
                rows.append(row)
                self._warehouse.write_google_reconciliation([asdict(row)])
                if comparison is not None:
                    finished.append((row, comparison, scope.pdw))
                if row.incomplete_reason == RUNTIME_CAP or row.incomplete_reason.startswith(f"{QUOTA}:"):
                    self._stopped[row.source] = row.incomplete_reason
        for row, comparison, pdw in finished:
            self._look_again(row, comparison, pdw)
        return rows

    def _check(self, scope: _Scope) -> tuple[ReconciliationRow, Comparison | None]:
        row = ReconciliationRow(
            run_started_at=self._run_started_at,
            source=scope.pdw.source,
            account=scope.pdw.account,
            calendar_id=scope.pdw.calendar_id,
            started_at=self._now(),
            finished_at=self._now(),
        )
        stopped = self._stopped.get(row.source) or (RUNTIME_CAP if self._meter.out_of_time() else "")
        if stopped:
            row.incomplete_reason = stopped
            return row, None
        listing = _Listing(self._meter)
        comparison = None
        try:
            comparison = scope.compare(row.started_at, listing)
        except Exception as exc:  # noqa: BLE001 - one scope's failure is its row, not the run's
            row.incomplete_reason = failure_reason(exc)
            self._logger.warning("Google reconciliation: a %s listing is incomplete: %s", row.source, row.incomplete_reason)
        else:
            row.listing_complete = 1
            for name, value in comparison.counts().items():
                setattr(row, name, value)
            if row.source != CALENDAR:
                row.pdw_expanded_left_out = None
        row.pages_read = listing.pages
        row.google_items_read = listing.items
        row.finished_at = self._now()
        return row, comparison

    def _look_again(self, row: ReconciliationRow, comparison: Comparison, pdw: _PdwItems) -> None:
        """Take out of the gaps what PDW caught up with before the run ended."""
        landed = pdw.live(comparison.missing_in_pdw)
        dropped = comparison.missing_at_google - pdw.live(comparison.missing_at_google)
        if not landed and not dropped:
            return
        comparison.missing_in_pdw -= landed
        comparison.missing_at_google -= dropped
        comparison.unchecked -= dropped
        row.missing_in_pdw = len(comparison.missing_in_pdw)
        row.missing_at_google = len(comparison.missing_at_google)
        row.missing_at_google_unchecked = len(comparison.unchecked)
        row.gap_reasons_json = comparison.gap_reasons_json()
        row.added_in_flight = (row.added_in_flight or 0) + len(landed)
        row.removed_in_flight = (row.removed_in_flight or 0) + len(dropped)
        row.finished_at = self._now()
        self._warehouse.write_google_reconciliation([asdict(row)])

    # -- Gmail ---------------------------------------------------------------

    def _gmail_scopes(self) -> Iterator[_Scope]:
        for account in self._settings.gmail_accounts:
            pdw = _PdwItems(
                self._warehouse,
                source=GMAIL,
                account=account.email_address,
                relation="@gmail_messages",
                id_column="message_id",
                date_column="internal_date",
                where="is_deleted = 0",
            )
            yield _Scope(pdw, lambda started, listing, account=account, pdw=pdw: self._gmail(account, pdw, listing))

    def _gmail(self, account: GmailAccount, pdw: _PdwItems, listing: _Listing) -> Comparison:
        self._meter.pace = max(self._meter.pace, GMAIL_PACE)
        service = ReadOnlyGoogle(
            self._gmail_service(account), self._meter, service=GMAIL, on_quota=self._pause_for_quota
        )
        # Mail history from here on is what changed while the comparison ran.
        history_id = current_history_id(service)
        seen: dict[str, int] = {}
        oldest = pdw.mark(seen, _BEFORE)
        google_oldest_at = oldest_gmail_date(service, now=self._now(), pdw_oldest=oldest)
        listing.begin()
        for message_ids in iter_full_message_id_batches(
            service=service, page_size=GMAIL_PAGE_SIZE, include_spam_trash=True, query=None
        ):
            listing.items += len(message_ids)
            _mark(seen, message_ids, _GOOGLE)
        listing.end()
        pdw_oldest = pdw.mark(seen, _AFTER)

        def look_up(message_id: str) -> _AtGoogle | str:
            at = gmail_internal_date(service, message_id)
            return "google_404" if at is None else _AtGoogle(expanded=False, at=at)

        result = compare(
            seen,
            changed_at_google=lambda _google_only, _pdw_only: gmail_changes_since(service, history_id),
            look_up=look_up,
            google_oldest_at=google_oldest_at,
        )
        purged = self._purged_spam_trash(pdw, result.reasons)
        result.explain(purged, "purged_spam_trash")
        result.pdw_oldest_at = pdw_oldest[1] if pdw_oldest else None
        if pdw_oldest and pdw_oldest[0] in purged:
            result.pdw_oldest_at = pdw.oldest_without(purged)
        return result

    def _purged_spam_trash(self, pdw: _PdwItems, reasons: dict[str, str]) -> set[str]:
        """Which of the 404s were spam or trash that Google has thrown away since.

        The 404 is the proof; the age only leaves out what was in spam or trash
        too recently to be purged by itself. It counts from when PDW last stored
        the message, labels included, and not from when it was received: old
        mail can be put in the trash today. The others get their reason.
        """
        purged: set[str] = set()
        answered = sorted(message_id for message_id, reason in reasons.items() if reason == "google_404")
        for message_id, labelled, stored_at in self._warehouse._query(
            "SELECT message_id, label_ids && ARRAY['SPAM', 'TRASH'], synced_at"
            " FROM @gmail_messages WHERE account = %s AND message_id = ANY(%s)",
            (pdw.account, answered),
        ):
            if not labelled:
                reasons[message_id] += ":not_spam_or_trash"
            elif self._now() - stored_at <= SPAM_TRASH_AGE:
                reasons[message_id] += ":in_spam_or_trash_under_30_days"
            else:
                purged.add(message_id)
        return purged

    def _pause_for_quota(self, stop: QuotaStop) -> None:
        """Leave mail alone for a while so the refused call can be made again, or raise.

        The listing goes on from the page it was refused. Mail that changes
        meanwhile is in flight like any other change during the comparison.
        """
        seconds = max(QUOTA_PAUSE_SECONDS, stop.retry_after_seconds or 0)
        if (
            not stop.is_short
            or self.quota_pauses.total() >= QUOTA_PAUSES_PER_RUN
            or not self._meter.has_time_for(seconds)
        ):
            raise stop
        self._logger.warning("Google reconciliation: mail stops for %d s after %s", seconds, stop.reason)
        self._meter.pause(seconds)
        self.quota_pauses[stop.quota_class] += 1

    # -- Drive ---------------------------------------------------------------

    def _build_drive_service(self, account: str) -> Any:
        # Imported lazily like the Drive sync's own factory.
        from personal_data_warehouse.objectstore.google_drive import build_google_drive_service

        return build_google_drive_service(
            account=account,
            settings=self._settings,
            request_timeout_seconds=self._settings.google_drive_source.request_timeout_seconds,
        )

    def _drive_scopes(self) -> Iterator[_Scope]:
        config = self._settings.google_drive_source
        if config is None:
            return
        # The PDW side of GoogleApiDriveClient._file_query. The changes feed
        # also brings files shared with the account, which that query leaves out.
        where = f"trashed = 0 AND mime_type <> '{FOLDER_MIME}'"
        if not config.include_shared_with_me and not config.include_shared_drives:
            where += (
                " AND EXISTS (SELECT 1 FROM jsonb_array_elements(owners_json) AS owner"
                " WHERE lower(owner ->> 'emailAddress') = lower(account))"
            )
        for account in config.accounts:
            pdw = _PdwItems(
                self._warehouse,
                source=DRIVE,
                account=account,
                relation="@google_drive_files",
                id_column="file_id",
                date_column="created_time",
                where=where,
            )
            yield _Scope(pdw, lambda started, listing, pdw=pdw: self._drive(pdw, started, listing))

    def _drive(self, pdw: _PdwItems, started_at: datetime, listing: _Listing) -> Comparison:
        config = self._settings.google_drive_source
        # The Drive sync has no retry loop to reuse, and one lost page would end the listing.
        service = ReadOnlyGoogle(self._drive_service(pdw.account), self._meter, service=DRIVE, attempts=4)
        client = GoogleApiDriveClient(service, config=config)
        # Read, never written: the change feed from where the sync stood.
        state = self._warehouse.load_google_drive_sync_state().get(pdw.account)
        page_token = state.start_page_token if state else ""
        seen: dict[str, int] = {}
        pdw.mark(seen, _BEFORE)
        oldest_at: datetime | None = None
        created_since: set[str] = set()
        listing.begin()
        for files, incomplete_search in client.iter_file_id_pages():
            listing.items += len(files)
            _mark(seen, (str(file["id"]) for file in files), _GOOGLE)
            for file in files:
                created_at = parse_rfc3339(str(file.get("createdTime", "")))
                oldest_at = _earlier(oldest_at, created_at)
                if created_at and created_at >= started_at:
                    created_since.add(str(file["id"]))
            if incomplete_search:
                raise ListingStopped(INCOMPLETE_SEARCH)
        listing.end()
        pdw_oldest = pdw.mark(seen, _AFTER)

        def changed(_google_only: set[str], pdw_only: set[str]) -> tuple[set[str], set[str]]:
            if not pdw_only or not page_token:
                return created_since, set()
            changes, _next = client.iter_changes(page_token)
            return created_since, {
                str(change.get("fileId", ""))
                for change in changes
                if (change.get("removed") or (change.get("file") or {}).get("trashed"))
                and (parse_rfc3339(str(change.get("time", ""))) or EPOCH) >= started_at
            }

        def look_up(file_id: str) -> _AtGoogle | str:
            try:
                file = (
                    service.files()
                    .get(fileId=file_id, fields="trashed,ownedByMe,createdTime", supportsAllDrives=True)
                    .execute()
                )
            except HttpError as exc:
                if _http_status(exc) == 404:
                    return "google_404"
                raise
            shared_too = config.include_shared_with_me or config.include_shared_drives
            if file.get("trashed"):
                return "google_trashed"
            if not (shared_too or file.get("ownedByMe")):
                return "google_says_not_owned"
            return _AtGoogle(expanded=False, at=parse_rfc3339(str(file.get("createdTime", ""))))

        result = compare(seen, changed_at_google=changed, look_up=look_up, google_oldest_at=oldest_at)
        result.pdw_oldest_at = pdw_oldest[1] if pdw_oldest else None
        return result

    # -- Calendar ------------------------------------------------------------

    def _calendar_scopes(self) -> Iterator[_Scope]:
        known = self._warehouse.load_calendar_sync_state()
        for account in self._settings.calendar_accounts:
            calendar_ids = list(account.calendar_ids)
            if account.discover_own:
                synced = tuple(sorted(cal for acct, cal in known if acct == account.email_address))
                try:
                    if CALENDAR in self._stopped:
                        raise ListingStopped(self._stopped[CALENDAR])
                    service = ReadOnlyGoogle(self._calendar_service(account), self._meter, service=CALENDAR)
                    owned = own_secondary_calendar_ids(service=service, account=account.email_address)
                except Exception as exc:  # noqa: BLE001 - reported as a row of its own
                    # The calendars PDW already syncs are still compared; the
                    # row with no calendar says the list itself was not read.
                    yield _Scope(self._calendar_items(account, ""), _raising(exc))
                    owned = synced
                calendar_ids += [calendar_id for calendar_id in owned if calendar_id not in calendar_ids]
            for calendar_id in calendar_ids:
                pdw = self._calendar_items(account, calendar_id)
                yield _Scope(
                    pdw,
                    lambda started, listing, account=account, pdw=pdw: self._calendar(account, pdw, started, listing),
                )

    def _calendar_items(self, account: CalendarAccount, calendar_id: str) -> _PdwItems:
        return _PdwItems(
            self._warehouse,
            source=CALENDAR,
            account=account.email_address,
            calendar_id=calendar_id,
            relation="@calendar_events",
            id_column="event_id",
            date_column="start_at",
            where="is_deleted = 0",
        )

    def _calendar(
        self, account: CalendarAccount, pdw: _PdwItems, started_at: datetime, listing: _Listing
    ) -> Comparison:
        service = ReadOnlyGoogle(self._calendar_service(account), self._meter, service=CALENDAR)
        before = self._load_events(pdw)
        live: dict[str, Mapping[str, Any]] = {}
        cancelled: dict[str, datetime] = {}
        listing.begin()
        # The sync's own full listing: series and their exceptions, never
        # expanded into instances, with no time limit.
        for events, _token in iter_event_pages(
            service=service, calendar_id=pdw.calendar_id, page_size=CALENDAR_PAGE_SIZE
        ):
            listing.items += len(events)
            for event in events:
                event_id = str(event.get("id", ""))
                if event.get("status") == "cancelled":
                    live.pop(event_id, None)
                    cancelled[event_id] = event_updated_at(event)
                else:
                    cancelled.pop(event_id, None)
                    live[event_id] = {
                        "at": _event_start(event),
                        "created_at": parse_rfc3339(str(event.get("created", ""))) or EPOCH,
                    }
        listing.end()
        after = self._load_events(pdw)

        def on_basis(events: Mapping[str, _PdwEvent]) -> list[str]:
            """Live events, without the instances the sync expanded from a live series.

            An instance nobody edited carries its series' own ``updated``, time
            slot and content. What Google lists unexpanded is never one,
            whatever it carries.
            """
            return [
                event_id
                for event_id, event in events.items()
                if event.live and (not event.series_copy or event_id in live or event_id in cancelled)
            ]

        seen: dict[str, int] = {}
        _mark(seen, on_basis(before), _BEFORE)
        _mark(seen, live, _GOOGLE)
        compared = on_basis(after)
        _mark(seen, compared, _AFTER)
        expanded: set[str] = set()
        #: Looked up one by one and not live: when Google says that instance
        #: was itself cancelled, or None when Google does not know it.
        gone: dict[str, datetime | None] = {}

        def changed(_google_only: set[str], _pdw_only: set[str]) -> tuple[set[str], set[str]]:
            return (
                {event_id for event_id, event in live.items() if event["created_at"] >= started_at},
                {event_id for event_id, updated_at in cancelled.items() if updated_at >= started_at},
            )

        def look_up(event_id: str) -> _AtGoogle | str:
            try:
                event = execute_calendar_request(
                    lambda: service.events()
                    .get(calendarId=pdw.calendar_id, eventId=event_id, fields="status,start,originalStartTime,updated")
                    .execute()
                )
            except HttpError as exc:
                if _http_status(exc) not in (404, 410):
                    raise
                gone[event_id] = None
                return f"google_{_http_status(exc)}"
            if event.get("status") == "cancelled":
                gone[event_id] = event_updated_at(event)
                return "google_cancelled"
            # Google has it and did not list it: for an event of a series that
            # is an instance PDW expanded from an older version of the series,
            # unless it was moved, which only an exception is.
            is_expanded = after[event_id].of_series and not _was_moved(event)
            if is_expanded:
                expanded.add(event_id)
            return _AtGoogle(expanded=is_expanded, at=_event_start(event))

        google_oldest_at: datetime | None = None
        for event in live.values():
            google_oldest_at = _earlier(google_oldest_at, event["at"])
        result = compare(
            seen,
            changed_at_google=changed,
            look_up=look_up,
            google_oldest_at=google_oldest_at,
            listed_as_gone=cancelled,
        )
        verdicts = self._cancelled_series_copies(service, pdw, gone, live, cancelled)
        copies: set[str] = set()
        for name in (CANCELLED_COPY, FORGOTTEN_COPY):
            proven = {event_id for event_id, verdict in verdicts.items() if verdict == name}
            result.explain(proven, name)
            copies |= proven
        for event_id, verdict in verdicts.items():
            result.reasons[event_id] += f":{verdict}"
        result.pdw_cancelled_series_copies = result.explained[CANCELLED_COPY]
        for event_id in compared:
            if event_id not in expanded and event_id not in copies:
                result.pdw_oldest_at = _earlier(result.pdw_oldest_at, after[event_id].at)
        result.google_cancelled = len(cancelled)
        result.pdw_cancelled = sum(1 for event in after.values() if event.cancelled)
        result.pdw_expanded_left_out += sum(1 for event in after.values() if event.live) - len(compared)
        return result

    def _cancelled_series_copies(
        self,
        service: ReadOnlyGoogle,
        pdw: _PdwItems,
        gone: Mapping[str, datetime | None],
        live: Mapping[str, Any],
        cancelled: Mapping[str, datetime],
    ) -> dict[str, str]:
        """Which of ``gone`` are old instances the sync could not have cancelled, or why not.

        Google cancels a series as one event. The sync marks its expanded
        instances itself, but only inside its lookback window, so those that
        had left the window by then stay live in PDW as history. That is not a
        gap, once all of it is shown for the instance: Google does not have it,
        and does not say it was cancelled before its series; the sync expanded
        it before the cancellation and nobody edited or moved it; both sides
        say its series is cancelled, and when; and it ended before the window
        at that moment. When Google knows neither the series nor the instance
        any more, the cancellation it sent before stands in for its answer.
        Anything else, a missing date included, stays a gap.
        """
        if not gone:
            return {}
        lookback_days = self._settings.calendar_expanded_sync_lookback_days
        cancelled_at: dict[str, datetime | str] = {}
        verdicts = dict.fromkeys(gone, "not_an_old_series_copy")
        for event_id, series_id, ended_at, updated_at, pdw_cancelled_at, sent in self._unedited_copies(pdw, gone):
            verdict = CANCELLED_COPY
            if series_id not in cancelled_at:
                cancelled_at[series_id] = (
                    "series_live"
                    if series_id in live
                    else _series_cancelled_at(service, pdw.calendar_id, series_id, cancelled)
                )
            google_cancelled_at = cancelled_at[series_id]
            if google_cancelled_at in ("series_404", "series_410") and gone[event_id] is None and sent:
                google_cancelled_at, verdict = pdw_cancelled_at, FORGOTTEN_COPY
            if isinstance(google_cancelled_at, str):
                verdicts[event_id] = google_cancelled_at
                continue
            itself_cancelled_at = gone[event_id]
            if itself_cancelled_at is not None and itself_cancelled_at < google_cancelled_at:
                verdicts[event_id] = "before_its_series"
                continue
            at = min(google_cancelled_at, pdw_cancelled_at)
            proven = EPOCH < updated_at < at and ended_at > EPOCH and (at - ended_at).days >= lookback_days
            verdicts[event_id] = verdict if proven else "not_before_the_sync_window"
        return verdicts

    def _unedited_copies(
        self, pdw: _PdwItems, event_ids: Iterable[str]
    ) -> list[tuple[str, str, datetime, datetime, datetime, bool | None]]:
        """Id, series, end, ``updated``, the series' cancellation and whether Google sent it, for unedited
        instances of cancelled series.

        The sync marks a row and leaves the event Google sent as it was, so
        only ``raw_json`` tells whose word a cancellation is.

        An instance takes the ``updated`` its series had when it was expanded;
        an edit mostly gives it one of its own. So a copy has the series' time
        slot and content, and another instance of the series has the same
        ``updated`` and content.
        """
        return self._warehouse._query(
            f"""
            WITH of_series AS MATERIALIZED (
                SELECT e.event_id, e.recurring_event_id, e.is_deleted, e.updated_at, e.end_at,
                       series.updated_at AS series_cancelled_at,
                       series.raw_json::jsonb ->> 'status' = 'cancelled'
                           AND NULLIF(series.raw_json::jsonb ->> 'updated', '')::timestamptz = series.updated_at AS sent,
                       {_content_sql("e")} AS content, {_UNEDITED_SQL} AS unedited
                FROM @calendar_events e
                JOIN @calendar_events series
                  ON series.account = e.account AND series.calendar_id = e.calendar_id
                 AND series.event_id = e.recurring_event_id
                WHERE e.account = %s AND e.calendar_id = %s AND e.recurring_event_id <> ''
                  AND series.is_deleted = 1 AND series.status = 'cancelled'
            )
            SELECT event_id, recurring_event_id, end_at, updated_at, series_cancelled_at, sent
            FROM of_series one
            WHERE event_id = ANY(%s) AND is_deleted = 0 AND unedited
              AND EXISTS (
                  SELECT 1 FROM of_series other
                  WHERE other.recurring_event_id = one.recurring_event_id AND other.event_id <> one.event_id
                    AND other.updated_at = one.updated_at AND other.unedited AND other.content = one.content
              )
            """,
            (pdw.account, pdw.calendar_id, sorted(event_ids)),
        )

    def _load_events(self, pdw: _PdwItems) -> dict[str, _PdwEvent]:
        rows = self._warehouse._query(
            f"""
            SELECT e.event_id, e.start_at, e.is_deleted = 0,
                   e.recurring_event_id <> '',
                   CASE WHEN series.is_deleted = 0 AND e.updated_at = series.updated_at
                             AND e.updated_at > '1970-01-01 00:00:00+00'
                        THEN {_UNEDITED_SQL} ELSE FALSE END,
                   -- The sync marks an expanded instance that went away as
                   -- cancelled itself; Google's own cancellation says so in the event.
                   e.is_deleted = 1 AND (e.recurring_event_id = '' OR e.raw_json::jsonb ->> 'status' = 'cancelled')
            FROM @calendar_events e
            LEFT JOIN @calendar_events series
              ON e.recurring_event_id <> ''
             AND series.account = e.account AND series.calendar_id = e.calendar_id
             AND series.event_id = e.recurring_event_id
            WHERE e.account = %s AND e.calendar_id = %s
            """,
            (pdw.account, pdw.calendar_id),
        )
        return {
            str(event_id): _PdwEvent(at=at, live=live, of_series=of_series, series_copy=series_copy, cancelled=cancelled)
            for event_id, at, live, of_series, series_copy, cancelled in rows
        }


def _content_sql(event: str) -> str:
    """What a person can edit of an event besides its time: all but its identity, revision and state."""
    return (
        f"({event}.raw_json::jsonb - ARRAY['id', 'etag', 'htmlLink', 'start', 'end', 'originalStartTime',"
        " 'recurringEventId', 'recurrence', 'updated', 'sequence', 'status'])"
    )


#: Instance ``e`` is still in its own slot, as long as ``series`` and with the
#: same content. A missing time is not a match.
_UNEDITED_SQL = f"""COALESCE(
    COALESCE(e.raw_json::jsonb #>> '{{start,dateTime}}', e.raw_json::jsonb #>> '{{start,date}}')::timestamptz
        = COALESCE(e.raw_json::jsonb #>> '{{originalStartTime,dateTime}}',
                   e.raw_json::jsonb #>> '{{originalStartTime,date}}')::timestamptz
    AND e.end_at - e.start_at = series.end_at - series.start_at
    AND {_content_sql("e")} = {_content_sql("series")}, FALSE)"""


@dataclass(frozen=True)
class _PdwEvent:
    at: datetime
    live: bool
    of_series: bool
    series_copy: bool
    cancelled: bool


@dataclass
class _PdwItems:
    """One account's live items in ``base_*``: ids and dates, a page at a time."""

    warehouse: Any
    source: str
    account: str
    relation: str
    id_column: str
    date_column: str
    where: str
    calendar_id: str = ""
    _scope_sql: str = field(init=False, default="account = %s")
    _scope: tuple[str, ...] = field(init=False, default=())

    def __post_init__(self) -> None:
        self._scope = (self.account,)
        if self.source == CALENDAR:
            self._scope_sql += " AND calendar_id = %s"
            self._scope += (self.calendar_id,)

    def mark(self, seen: dict[str, int], flag: int) -> tuple[str, datetime] | None:
        """Flag every id; returns the id and date of the oldest item with a date."""
        oldest: tuple[str, datetime] | None = None
        after = ""
        while True:
            # Paged along the primary key, so no statement runs for minutes.
            rows = self.warehouse._query(
                f"SELECT {self.id_column}, {self.date_column} FROM {self.relation}"
                f" WHERE {self._scope_sql} AND {self.id_column} > %s AND {self.where}"
                f" ORDER BY {self.id_column} LIMIT {PDW_PAGE_ROWS}",
                (*self._scope, after),
            )
            _mark(seen, (item_id for item_id, _at in rows), flag)
            for item_id, at in rows:
                if at != EPOCH and (oldest is None or at < oldest[1]):
                    oldest = (item_id, at)
            if len(rows) < PDW_PAGE_ROWS:
                return oldest
            after = rows[-1][0]

    def oldest_without(self, item_ids: set[str]) -> datetime | None:
        return self.warehouse._query(
            f"SELECT min({self.date_column}) FROM {self.relation} WHERE {self._scope_sql} AND {self.where}"
            f" AND {self.date_column} <> %s AND NOT {self.id_column} = ANY(%s)",
            (*self._scope, EPOCH, sorted(item_ids)),
        )[0][0]

    def live(self, item_ids: set[str]) -> set[str]:
        ordered = sorted(item_ids)
        found: set[str] = set()
        for start in range(0, len(ordered), PDW_PAGE_ROWS):
            rows = self.warehouse._query(
                f"SELECT {self.id_column} FROM {self.relation}"
                f" WHERE {self._scope_sql} AND {self.id_column} = ANY(%s) AND {self.where}",
                (*self._scope, ordered[start : start + PDW_PAGE_ROWS]),
            )
            found.update(row[0] for row in rows)
        return found


@dataclass(frozen=True)
class _Scope:
    pdw: _PdwItems
    compare: Callable[[datetime, _Listing], Comparison]


def _raising(exc: Exception) -> Callable[[datetime, _Listing], Comparison]:
    def compare_nothing(_started_at: datetime, _listing: _Listing) -> Comparison:
        raise exc

    return compare_nothing


def _mark(seen: dict[str, int], item_ids: Iterable[str], flag: int) -> None:
    for item_id in item_ids:
        seen[item_id] = seen.get(item_id, 0) | flag


def _earlier(one: datetime | None, other: datetime | None) -> datetime | None:
    if other is None or other == EPOCH:
        return one
    return other if one is None else min(one, other)


def _event_start(event: Mapping[str, Any]) -> datetime | None:
    start = event.get("start")
    return parse_calendar_event_time(start) if isinstance(start, Mapping) else None


def _was_moved(event: Mapping[str, Any]) -> bool:
    original = event.get("originalStartTime")
    return isinstance(original, Mapping) and parse_calendar_event_time(original) != _event_start(event)


def _series_cancelled_at(
    service: Any, calendar_id: str, series_id: str, cancelled: Mapping[str, datetime]
) -> datetime | str:
    """When Google says the series was cancelled, or why it does not say both that and when.

    Google drops old cancellations from its listing, so a series that is not
    in it is looked up. Not found is not a cancellation.
    """
    if series_id in cancelled:
        at = cancelled[series_id]
    else:
        try:
            series = execute_calendar_request(
                lambda: service.events()
                .get(calendarId=calendar_id, eventId=series_id, fields="status,updated")
                .execute()
            )
        except HttpError as exc:
            if _http_status(exc) not in (404, 410):
                raise
            return f"series_{_http_status(exc)}"
        if series.get("status") != "cancelled":
            return "series_live"
        at = event_updated_at(series)
    return "series_undated" if at == EPOCH else at


def gmail_internal_date(service: Any, message_id: str) -> datetime | None:
    """The message's ``internalDate`` and nothing else of it; None when it is gone."""
    try:
        message = execute_gmail_request(
            lambda: service.users()
            .messages()
            .get(userId="me", id=message_id, format="minimal", fields="internalDate")
            .execute()
        )
    except HttpError as exc:
        if _http_status(exc) == 404:
            return None
        raise
    return internal_date_from_message(message)


def oldest_gmail_date(
    service: Any, *, now: datetime, pdw_oldest: tuple[str, datetime] | None
) -> datetime | None:
    """The mailbox's oldest ``internalDate``, in a few calls instead of one per message.

    ``messages.list`` returns ids without dates, and its order is not a promise.
    ``before:<epoch seconds>`` says whether anything is older than a moment, so
    the first second that holds a message is found by halving, trying PDW's own
    oldest second first (two calls when both sides agree). The date itself is
    read from every message found in that second and from PDW's oldest message,
    so it never rests on how the search box reads dates or orders ids.
    """

    def pages(second: int, size: int) -> Iterator[list[str]]:
        return iter_full_message_id_batches(
            service=service, page_size=size, include_spam_trash=True, query=f"before:{second}"
        )

    def before(second: int) -> list[str]:
        return next(pages(second, 1), [])

    # Invariant: nothing is before `empty`; `found` is some of what is before `full`.
    empty, full = 0, int(now.timestamp()) + 86_400
    found: list[str] | None = None
    if pdw_oldest is not None:
        second = int(pdw_oldest[1].timestamp())
        if ids := before(second + 1):
            full, found = second + 1, ids
            if ids := before(second):
                full, found = second, ids
            else:
                empty = second
        else:
            empty = second + 1
    if found is None:
        found = before(full)
    while found and full - empty > 1:
        middle = (empty + full) // 2
        if ids := before(middle):
            full, found = middle, ids
        else:
            empty = middle

    in_oldest_second = [message_id for ids in pages(full, GMAIL_PAGE_SIZE) for message_id in ids] if found else []
    oldest_at: datetime | None = None
    for message_id in dict.fromkeys([*in_oldest_second, *([pdw_oldest[0]] if pdw_oldest else [])]):
        oldest_at = _earlier(oldest_at, gmail_internal_date(service, message_id))
    return oldest_at


def gmail_changes_since(service: Any, history_id: int) -> tuple[set[str], set[str]]:
    """Message ids the mailbox gained and lost since ``history_id``."""
    gained: set[str] = set()
    lost: set[str] = set()
    page_token: str | None = None
    while True:
        response = execute_gmail_request(
            lambda: service.users()
            .history()
            .list(
                userId="me",
                startHistoryId=str(history_id),
                historyTypes=["messageAdded", "messageDeleted"],
                maxResults=GMAIL_PAGE_SIZE,
                pageToken=page_token,
            )
            .execute()
        )
        for record in response.get("history", []):
            gained.update(str(change["message"]["id"]) for change in record.get("messagesAdded", []))
            lost.update(str(change["message"]["id"]) for change in record.get("messagesDeleted", []))
        page_token = response.get("nextPageToken")
        if not page_token:
            return gained, lost
