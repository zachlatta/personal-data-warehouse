"""Compare PDW's Gmail, Calendar and Drive with Google: counts and oldest dates.

``source_sla`` asks each source for its NEWEST item, so it cannot see a hole
behind an item that landed. This weekly pass lists everything Google holds, per
mailbox, owned calendar and Drive account, matches it with ``base_*`` by stable
id, and stores counts and dates only in ``ops.google_reconciliation``
(``marts_ops.google_reconciliation``). Ids live in memory for the length of one
comparison and appear in no row, log line or error.

It only reads. Every Google call goes through :class:`ReadOnlyGoogle`, which
refuses anything but ``list``/``get``/``getProfile``, starts at most one call a
second, and stops the service at the first quota error so the normal syncs keep
the quota. It reads the syncs' checkpoints and never writes one.

What counts as a gap. PDW is read before and after the listing, and Google is
asked what changed since the comparison began. An item either side gained or
lost in that time is *in flight*, counted apart. What is left is checked once
more against PDW after every listing is done, because a sync that was a few
minutes behind has caught up by then.

An incomplete listing (quota, run-time cap, ``incompleteSearch``, an error) has
NULL counts, gaps and dates and says why, so a partial count cannot be read as
a total. ``pages_read`` and ``google_items_read`` say how far it got.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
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
#: The whole pass stops listing after this long; the Dagster cap is above it.
RUN_BUDGET_SECONDS = 3 * 3600
#: The most a page may hold (Gmail's own maximum).
GMAIL_PAGE_SIZE = 500
CALENDAR_PAGE_SIZE = 2500
PDW_PAGE_ROWS = 20_000
#: Ids only PDW holds are looked up at Google one by one, this many per
#: comparison. Any beyond it are counted as missing without the second look.
CONFIRM_LIMIT = 1000
#: Messages read to settle the oldest date when several share its second.
OLDEST_READS = 10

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
        self.answers = 0

    def out_of_time(self) -> bool:
        return self._clock() >= self._deadline

    def wait_for_turn(self) -> None:
        if self.out_of_time():
            raise ListingStopped(RUNTIME_CAP)
        wait = self._next_start - self._clock()
        if wait > 0:
            self._sleep(wait)
        self._next_start = self._clock() + self._spacing


class ReadOnlyGoogle:
    """A googleapiclient resource that can only read, one metered call at a time.

    The Drive login may write, so what this pass may call is a list, not a habit.
    """

    _RESOURCES = frozenset({"users", "messages", "history", "calendarList", "events", "files", "changes"})
    _READS = frozenset({"list", "get", "getProfile"})

    def __init__(self, resource: Any, meter: GoogleMeter, *, attempts: int = 1) -> None:
        self._resource = resource
        self._meter = meter
        self._attempts = attempts

    def __getattr__(self, name: str) -> Callable[..., Any]:
        if name in self._RESOURCES:
            return lambda: ReadOnlyGoogle(getattr(self._resource, name)(), self._meter, attempts=self._attempts)
        if name in self._READS:
            return lambda **kwargs: _MeteredRead(
                getattr(self._resource, name)(**kwargs), self._meter, attempts=self._attempts
            )
        raise PermissionError(f"the Google reconciliation only reads; it may not call {name!r}")


class _MeteredRead:
    def __init__(self, request: Any, meter: GoogleMeter, *, attempts: int) -> None:
        self._request = request
        self._meter = meter
        self._attempts = attempts

    def execute(self) -> Any:
        for attempt in range(1, self._attempts + 1):
            self._meter.wait_for_turn()
            try:
                response = self._request.execute()
            except HttpError as exc:
                # Before the sync helpers' own retry loops see it: they would
                # ask four more times.
                if is_quota_error(exc):
                    raise ListingStopped(QUOTA) from None
                if _http_status(exc) < 500 or attempt == self._attempts:
                    raise
            except OSError:
                if attempt == self._attempts:
                    raise
            else:
                self._meter.answers += 1
                return response
        raise RuntimeError("unreachable retry state")


def is_quota_error(exc: HttpError) -> bool:
    status = _http_status(exc)
    if status != 403:
        return status == 429
    content = exc.content.decode("utf-8", "replace") if isinstance(exc.content, bytes) else str(exc.content)
    content = content.lower()
    # rateLimitExceeded, userRateLimitExceeded, dailyLimitExceeded, quotaExceeded.
    return any(
        word in content for word in ("limitexceeded", "quotaexceeded", "rate_limit_exceeded", "resource_exhausted")
    )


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
    added_in_flight: int | None = None
    removed_in_flight: int | None = None
    google_cancelled: int | None = None
    pdw_cancelled: int | None = None
    pdw_expanded_left_out: int | None = None
    google_oldest_at: datetime | None = None
    pdw_oldest_at: datetime | None = None


@dataclass
class Comparison:
    """A finished comparison. The two id sets are memory only, for the last look."""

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

    def counts(self) -> dict[str, Any]:
        return {
            **{name: getattr(self, name) for name in self.__dataclass_fields__},
            "missing_in_pdw": len(self.missing_in_pdw),
            "missing_at_google": len(self.missing_at_google),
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
    look_up: Callable[[str], _AtGoogle | None],
    google_oldest_at: datetime | None,
) -> Comparison:
    """Sort every id into held by both, missing on one side, or in flight.

    ``changed_at_google`` gets the ids only Google and only PDW holds and
    returns which of them Google gained and lost since the comparison began.
    ``look_up`` reads one id at Google, None when it is not there: a listing
    can skip an item that changed under it, and that is not a gap.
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

    for item_id in sorted(result.missing_at_google)[:CONFIRM_LIMIT]:
        found = look_up(item_id)
        if found is None:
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

    def run(self) -> list[ReconciliationRow]:
        """Compare every scope, storing each row as it finishes.

        Calendar and Drive go first: their syncs run every 5 and 30 minutes,
        so the mail listing gives them time to catch up before the last look.
        """
        self._run_started_at = self._now()
        self._stopped.clear()
        finished: list[tuple[ReconciliationRow, Comparison, _PdwItems]] = []
        rows: list[ReconciliationRow] = []
        for scopes in (self._calendar_scopes(), self._drive_scopes(), self._gmail_scopes()):
            for scope in scopes:
                row, comparison = self._check(scope)
                rows.append(row)
                self._warehouse.write_google_reconciliation([asdict(row)])
                if comparison is not None:
                    finished.append((row, comparison, scope.pdw))
                if row.incomplete_reason in (QUOTA, RUNTIME_CAP):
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
        row.missing_in_pdw = len(comparison.missing_in_pdw)
        row.missing_at_google = len(comparison.missing_at_google)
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
        service = ReadOnlyGoogle(self._gmail_service(account), self._meter)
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

        def look_up(message_id: str) -> _AtGoogle | None:
            at = gmail_internal_date(service, message_id)
            return None if at is None else _AtGoogle(expanded=False, at=at)

        result = compare(
            seen,
            changed_at_google=lambda _google_only, _pdw_only: gmail_changes_since(service, history_id),
            look_up=look_up,
            google_oldest_at=google_oldest_at,
        )
        result.pdw_oldest_at = pdw_oldest[1] if pdw_oldest else None
        return result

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
        service = ReadOnlyGoogle(self._drive_service(pdw.account), self._meter, attempts=4)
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

        def look_up(file_id: str) -> _AtGoogle | None:
            try:
                file = (
                    service.files()
                    .get(fileId=file_id, fields="trashed,ownedByMe,createdTime", supportsAllDrives=True)
                    .execute()
                )
            except HttpError as exc:
                if _http_status(exc) == 404:
                    return None
                raise
            shared_too = config.include_shared_with_me or config.include_shared_drives
            if file.get("trashed") or not (shared_too or file.get("ownedByMe")):
                return None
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
                    service = ReadOnlyGoogle(self._calendar_service(account), self._meter)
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
        service = ReadOnlyGoogle(self._calendar_service(account), self._meter)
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
            """Live events, without the instances the sync expanded from a series.

            An instance nobody edited carries its series' own ``updated``. What
            Google lists unexpanded is never one, whatever it carries.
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

        def changed(_google_only: set[str], _pdw_only: set[str]) -> tuple[set[str], set[str]]:
            return (
                {event_id for event_id, event in live.items() if event["created_at"] >= started_at},
                {event_id for event_id, updated_at in cancelled.items() if updated_at >= started_at},
            )

        def look_up(event_id: str) -> _AtGoogle | None:
            if event_id in cancelled:
                return None
            try:
                event = execute_calendar_request(
                    lambda: service.events()
                    .get(calendarId=pdw.calendar_id, eventId=event_id, fields="status,start")
                    .execute()
                )
            except HttpError as exc:
                if _http_status(exc) in (404, 410):
                    return None
                raise
            if event.get("status") == "cancelled":
                return None
            # Google has it and did not list it: for an event of a series that
            # is an instance PDW expanded from an older version of the series.
            if after[event_id].of_series:
                expanded.add(event_id)
            return _AtGoogle(expanded=after[event_id].of_series, at=_event_start(event))

        google_oldest_at: datetime | None = None
        for event in live.values():
            google_oldest_at = _earlier(google_oldest_at, event["at"])
        result = compare(seen, changed_at_google=changed, look_up=look_up, google_oldest_at=google_oldest_at)
        for event_id in compared:
            if event_id not in expanded:
                result.pdw_oldest_at = _earlier(result.pdw_oldest_at, after[event_id].at)
        result.google_cancelled = len(cancelled)
        result.pdw_cancelled = sum(1 for event in after.values() if event.cancelled)
        result.pdw_expanded_left_out += sum(1 for event in after.values() if event.live) - len(compared)
        return result

    def _load_events(self, pdw: _PdwItems) -> dict[str, _PdwEvent]:
        rows = self._warehouse._query(
            """
            SELECT e.event_id, e.start_at, e.is_deleted = 0,
                   e.recurring_event_id <> '',
                   COALESCE(e.updated_at = series.updated_at, FALSE),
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
    always read from the messages found there and from PDW's oldest message, so
    it never rests on how the search box reads dates.
    """

    def before(second: int) -> list[str]:
        batches = iter_full_message_id_batches(
            service=service, page_size=OLDEST_READS, include_spam_trash=True, query=f"before:{second}"
        )
        return next(batches, [])

    # Invariant: nothing is before `empty`; `found` is what is before `full`.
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

    oldest_at: datetime | None = None
    for message_id in dict.fromkeys([*found, *([pdw_oldest[0]] if pdw_oldest else [])]):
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
