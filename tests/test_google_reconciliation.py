"""The weekly comparison of PDW with what Google lists (google_reconciliation.py).

Google is always a fake here: an in-memory mailbox, calendar and Drive that
answer the calls the runner makes and refuse any other.
"""

from __future__ import annotations

import json
import os
from contextlib import contextmanager
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from urllib.parse import urlsplit

import httplib2
import pytest
from dagster import build_asset_context, build_schedule_context
from dotenv import load_dotenv
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.local_test_runtime import provisions_template

from personal_data_warehouse import google_reconciliation as module
from personal_data_warehouse.calendar_sync import event_to_row
from personal_data_warehouse.config import CalendarAccount, GmailAccount, GoogleDriveSourceConfig
from personal_data_warehouse.defs import google_reconciliation as reconciliation_defs
from personal_data_warehouse.gmail_sync import deleted_message_row, message_to_row
from personal_data_warehouse.google_drive_source_sync import FOLDER_MIME, GoogleDriveSourceSyncRunner
from personal_data_warehouse.google_reconciliation import (
    GoogleMeter,
    GoogleReconciliationRunner,
    ReadOnlyGoogle,
    ReconciliationRow,
    is_quota_error,
    oldest_gmail_date,
)
from personal_data_warehouse.pipeline_health import PipelineHealthCollector, pipeline

ACCOUNT = "user@example.com"
SECOND = "second@example.com"
NOW = datetime.now(tz=UTC).replace(microsecond=0)
LONG_AGO = datetime(2020, 1, 1, tzinfo=UTC)


def http_error(status: int, reason: str = "") -> HttpError:
    content = json.dumps({"error": {"errors": [{"reason": reason}], "message": f"about {ACCOUNT}"}}).encode()
    return HttpError(SimpleNamespace(status=status, reason=reason), content)


class Request:
    def __init__(self, answer):
        self.answer = answer

    def execute(self):
        return self.answer()


class FakeGoogle:
    """One account at Google. Writing methods do not exist, so a call to one fails."""

    page_size = 2

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []
        #: Called before each answer with (method, kwargs); may change the data or raise.
        self.before_answer = lambda method, kwargs: None

    def _request(self, method, answer, **kwargs):
        def run():
            self.calls.append((method, kwargs))
            self.before_answer(method, kwargs)
            return answer(**kwargs)

        return Request(run)

    def _page(self, items, token):
        start = int(token or 0)
        end = start + self.page_size
        return items[start:end], ({"nextPageToken": str(end)} if end < len(items) else {})

    def count(self, method: str) -> int:
        return sum(1 for called, _ in self.calls if called == method)


class FakeGmail(FakeGoogle):
    def __init__(self, messages: dict[str, datetime]) -> None:
        super().__init__()
        self.mailbox = dict(messages)
        self.history_records: list[dict] = []

    def users(self):
        return self

    def messages(self):
        return SimpleNamespace(
            list=lambda **kw: self._request("messages.list", self._list, **kw),
            get=lambda **kw: self._request("messages.get", self._get, **kw),
        )

    def history(self):
        return SimpleNamespace(list=lambda **kw: self._request("history.list", self._history, **kw))

    def getProfile(self, **kw):  # noqa: N802 - Google's name
        return self._request("getProfile", lambda **_: {"historyId": "100"}, **kw)

    def _list(self, *, userId, maxResults, pageToken, includeSpamTrash, q=None):  # noqa: N803
        assert includeSpamTrash is True, "the sync counts spam and trash"
        ids = sorted(self.mailbox)  # deliberately not newest first
        if q:
            bound = int(q.removeprefix("before:"))
            ids = [i for i in ids if self.mailbox[i].timestamp() < bound]
        page, more = self._page(ids, pageToken)
        return {"messages": [{"id": i} for i in page], "resultSizeEstimate": 7, **more}

    def _get(self, *, userId, id, format, fields):  # noqa: N803, A002
        assert fields == "internalDate", "nothing else of a message may be read"
        if id not in self.mailbox:
            raise http_error(404, "notFound")
        return {"internalDate": str(int(self.mailbox[id].timestamp() * 1000))}

    def _history(self, *, startHistoryId, **_kw):  # noqa: N803
        assert startHistoryId == "100"
        return {"history": self.history_records}


class FakeCalendar(FakeGoogle):
    def __init__(self, events: list[dict], *, instances: dict[str, dict] | None = None, owned: tuple = ()) -> None:
        super().__init__()
        self.listed = list(events)
        self.instances = instances or {}
        self.owned = owned

    def events(self):
        return SimpleNamespace(
            list=lambda **kw: self._request("events.list", self._list, **kw),
            get=lambda **kw: self._request("events.get", self._get, **kw),
        )

    def calendarList(self):  # noqa: N802 - Google's name
        return SimpleNamespace(
            list=lambda **kw: self._request(
                "calendarList.list", lambda **_: {"items": [{"id": i, "dataOwner": ACCOUNT} for i in self.owned]}, **kw
            )
        )

    def _list(self, *, calendarId, maxResults, showDeleted, pageToken=None):  # noqa: N803
        page, more = self._page(self.listed, pageToken)
        return {"items": page, "updated": "2026-06-01T00:00:00Z", **more}

    def _get(self, *, calendarId, eventId, fields):  # noqa: N803
        if eventId not in self.instances:
            raise http_error(404, "notFound")
        return self.instances[eventId]


class FakeDrive(FakeGoogle):
    def __init__(self, files: list[dict]) -> None:
        super().__init__()
        self.stored = list(files)
        self.changed: list[dict] = []
        self.incomplete_on_page: int | None = None

    def files(self):
        return SimpleNamespace(
            list=lambda **kw: self._request("files.list", self._list, **kw),
            get=lambda **kw: self._request("files.get", self._get, **kw),
        )

    def changes(self):
        return SimpleNamespace(list=lambda **kw: self._request("changes.list", self._changes, **kw))

    def _list(self, *, q, fields, pageSize, pageToken=None, **_kw):  # noqa: N803
        assert q == f"trashed = false and mimeType != '{FOLDER_MIME}' and 'me' in owners"
        assert "incompleteSearch" in fields
        page, more = self._page(self.stored, pageToken)
        number = self.count("files.list")
        return {"files": page, "incompleteSearch": number == self.incomplete_on_page, **more}

    def _get(self, *, fileId, **_kw):  # noqa: N803
        for file in self.stored:
            if file["id"] == fileId:
                return {"trashed": False, "ownedByMe": True, "createdTime": file["createdTime"]}
        raise http_error(404, "notFound")

    def _changes(self, *, pageToken, **_kw):  # noqa: N803
        assert pageToken == "sync-token"
        return {"changes": self.changed, "newStartPageToken": "later"}


def _settings(*, gmail=(), calendar=(), drive=()):
    return SimpleNamespace(
        gmail_accounts=tuple(GmailAccount(email_address=a) for a in gmail),
        calendar_accounts=tuple(calendar),
        google_drive_source=GoogleDriveSourceConfig(accounts=tuple(drive)) if drive else None,
    )


class Log:
    def __init__(self) -> None:
        self.lines: list[str] = []

    def info(self, message, *args):
        self.lines.append(message % args if args else message)

    warning = info


def _run(warehouse, *, gmail=None, calendar=None, drive=None, calendar_ids=("primary",), discover=False, meter=None):
    """Run over ``{account: fake}`` per service; returns rows keyed by (source, account, calendar)."""
    gmail, calendar, drive = gmail or {}, calendar or {}, drive or {}
    log = Log()
    runner = GoogleReconciliationRunner(
        settings=_settings(
            gmail=gmail,
            drive=drive,
            calendar=[CalendarAccount(email_address=a, calendar_ids=calendar_ids, discover_own=discover) for a in calendar],
        ),
        warehouse=warehouse,
        logger=log,
        meter=meter or GoogleMeter(spacing_seconds=0),
        gmail_service=lambda account: gmail[account.email_address],
        calendar_service=lambda account: calendar[account.email_address],
        drive_service=lambda account: drive[account],
        now=lambda: NOW,
    )
    rows = runner.run()
    for line in log.lines:
        assert "@" not in line, "no address may be logged"
    stored = {
        (row["source"], row["account"], row["calendar_id"]): row
        for row in warehouse._query_dicts("SELECT * FROM @google_reconciliation")
    }
    assert stored == {
        (row.source, row.account, row.calendar_id): {f.name: getattr(row, f.name) for f in fields(ReconciliationRow)}
        for row in rows
    }
    return stored


def _status(warehouse, source):
    return warehouse._query_dicts("SELECT * FROM @marts_google_reconciliation WHERE source = %s", (source,))


@provisions_template
def _provision(warehouse) -> None:
    warehouse.ensure_tables()
    warehouse.ensure_calendar_tables()
    warehouse.ensure_google_drive_source_tables()
    warehouse.ensure_pipeline_health_tables()


@pytest.fixture()
def warehouse():
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    wh = open_test_warehouse(url)
    try:
        _provision(wh)
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def _hold_mail(warehouse, messages: dict[str, datetime], *, account=ACCOUNT) -> None:
    warehouse.insert_messages(
        [
            message_to_row(
                account=account,
                message={"id": i, "internalDate": str(int(at.timestamp() * 1000))},
                synced_at=NOW - timedelta(days=1),
            )
            for i, at in messages.items()
        ]
    )


def _drop_mail(warehouse, message_id: str, *, account=ACCOUNT) -> None:
    warehouse.insert_messages(
        [deleted_message_row(account=account, message_id=message_id, synced_at=NOW, history_id=1)]
    )


def _mail(*numbers: int) -> dict[str, datetime]:
    return {f"m{n}": LONG_AGO + timedelta(days=n) for n in numbers}


def _hold_events(warehouse, events, *, calendar_id="primary", synced_at=NOW - timedelta(days=1)) -> None:
    warehouse.insert_calendar_events(
        [event_to_row(account=ACCOUNT, calendar_id=calendar_id, event=e, synced_at=synced_at) for e in events]
    )


def _calendar_state(warehouse, calendar_id) -> None:
    expanded = dict.fromkeys(("expanded_synced_at", "expanded_window_start", "expanded_window_end", "resynced_at"), NOW)
    warehouse.insert_calendar_sync_state(
        account=ACCOUNT, calendar_id=calendar_id, sync_token="token", last_sync_type="partial", status="ok", error="",
        updated_at=NOW, **expanded,
    )  # fmt: skip


def _event(event_id: str, *, day: int = 1, updated="2025-01-01T00:00:00Z", created="2025-01-01T00:00:00Z", **extra):
    return {
        "id": event_id,
        "status": "confirmed",
        "start": {"dateTime": f"2025-02-{day:02d}T15:00:00Z"},
        "updated": updated,
        "created": created,
        **extra,
    }


def _file(file_id: str, *, created="2024-01-01T00:00:00Z", owner=ACCOUNT, **extra):
    return {"id": file_id, "createdTime": created, "owners": [{"emailAddress": owner}], "mimeType": "text/plain", **extra}


def _hold_files(warehouse, files) -> None:
    runner = GoogleDriveSourceSyncRunner(
        settings=_settings(drive=(ACCOUNT,)), warehouse=warehouse, client_factory=lambda _a: None, now=lambda: NOW
    )
    warehouse.insert_google_drive_files(
        [
            runner._file_row(
                account=ACCOUNT, file=f, folder_path="", is_excluded=False, reason="", content_sha256="", synced_at=NOW
            )
            for f in files
        ]
    )


def _drive_state(warehouse) -> None:
    runner = GoogleDriveSourceSyncRunner(
        settings=_settings(drive=(ACCOUNT,)), warehouse=warehouse, client_factory=lambda _a: None, now=lambda: NOW
    )
    warehouse.upsert_google_drive_sync_state(
        runner._state_row(
            account=ACCOUNT, start_page_token="sync-token", sync_type="incremental", status="ok", error="", files_seen=0
        )
    )


# --- mail ---------------------------------------------------------------------


def test_mail_that_matches_reads_ok_with_the_oldest_date_of_both_sides(warehouse):
    mail = _mail(3, 1, 2, 5, 4)
    _hold_mail(warehouse, mail)
    google = FakeGmail(mail)
    row = _run(warehouse, gmail={ACCOUNT: google})[("gmail", ACCOUNT, "")]
    assert (row["google_count"], row["pdw_count"]) == (5, 5)
    assert (row["missing_in_pdw"], row["missing_at_google"]) == (0, 0)
    assert row["google_oldest_at"] == row["pdw_oldest_at"] == mail["m1"]
    assert (row["listing_complete"], row["pages_read"], row["google_items_read"]) == (1, 3, 5)
    assert row["google_cancelled"] is row["pdw_expanded_left_out"] is None
    # Agreeing costs two searches and one read for the oldest date.
    assert google.count("messages.get") == 1
    assert _status(warehouse, "gmail")[0]["status"] == "ok"


def test_a_message_missing_on_either_side_is_a_gap_and_the_oldest_dates_say_so(warehouse):
    _hold_mail(warehouse, _mail(2, 3, 4))
    row = _run(warehouse, gmail={ACCOUNT: FakeGmail(_mail(0, 1, 2, 3))})[("gmail", ACCOUNT, "")]
    assert (row["google_count"], row["pdw_count"]) == (4, 3)
    assert (row["missing_in_pdw"], row["missing_at_google"]) == (2, 1)
    assert (row["added_in_flight"], row["removed_in_flight"]) == (0, 0)
    assert row["google_oldest_at"] == _mail(0)["m0"]
    assert row["pdw_oldest_at"] == _mail(2)["m2"]
    [shown] = _status(warehouse, "gmail")
    assert shown["status"] == "attention"
    assert shown["status_reason"] == "gmail: 2 missing in PDW, 1 missing at Google, oldest dates differ"


def test_mail_that_comes_and_goes_during_the_run_is_counted_apart(warehouse):
    mail = _mail(1, 2, 3, 4)
    _hold_mail(warehouse, mail)
    google = FakeGmail(mail)

    def meanwhile(method, kwargs):
        if method != "messages.list" or kwargs.get("q") or kwargs["pageToken"] is None or google.history_records:
            return
        # m1 was listed, then deleted and PDW heard; m3 is deleted unheard.
        _drop_mail(warehouse, "m1")
        del google.mailbox["m1"], google.mailbox["m3"]
        # m0 lands in PDW after its place in the listing passed; m9 is listed
        # and has not reached PDW.
        _hold_mail(warehouse, _mail(0))
        google.mailbox["m9"] = NOW
        google.history_records = [
            {"messagesAdded": [{"message": {"id": "m9"}}]},
            {"messagesDeleted": [{"message": {"id": "m1"}}, {"message": {"id": "m3"}}]},
        ]

    google.before_answer = meanwhile
    row = _run(warehouse, gmail={ACCOUNT: google})[("gmail", ACCOUNT, "")]
    # The deletions also moved m4 out of the listing; Google has it when asked.
    assert (row["missing_in_pdw"], row["missing_at_google"]) == (0, 0)
    assert (row["added_in_flight"], row["removed_in_flight"]) == (2, 2)


def test_an_item_the_listing_skipped_is_looked_up_and_is_not_a_gap(warehouse):
    mail = _mail(1, 2, 3)
    _hold_mail(warehouse, mail)
    google = FakeGmail(mail)
    listed = google._list
    google._list = lambda **kw: {
        **listed(**kw),
        "messages": [m for m in listed(**kw)["messages"] if kw.get("q") or m["id"] != "m2"],
    }
    row = _run(warehouse, gmail={ACCOUNT: google})[("gmail", ACCOUNT, "")]
    assert (row["google_count"], row["pdw_count"], row["missing_at_google"]) == (3, 3, 0)


def test_what_a_sync_lands_before_the_run_ends_is_not_a_gap(warehouse):
    """Drive syncs every 30 minutes; the mail listing after it gives it that time."""
    _hold_files(warehouse, [_file("f1"), _file("f3")])
    google = FakeGmail(_mail(1))

    def drive_sync_runs(method, _kwargs):
        if method == "getProfile":
            _hold_files(warehouse, [_file("f2"), _file("f3", trashed=True)])

    google.before_answer = drive_sync_runs
    _hold_mail(warehouse, _mail(1))
    rows = _run(warehouse, gmail={ACCOUNT: google}, drive={ACCOUNT: FakeDrive([_file("f1"), _file("f2")])})
    row = rows[("google_drive", ACCOUNT, "")]
    assert (row["missing_in_pdw"], row["missing_at_google"]) == (0, 0)
    assert (row["added_in_flight"], row["removed_in_flight"]) == (1, 1)


@pytest.mark.parametrize("held", [None, 0, 2, 7], ids=["pdw-empty", "pdw-older", "same", "pdw-newer"])
def test_the_oldest_mail_date_is_found_without_reading_every_message(held):
    google = FakeGmail({**_mail(*range(2, 60)), "b": LONG_AGO + timedelta(days=2, milliseconds=-250)})
    pdw_oldest = None if held is None else (f"m{held}", LONG_AGO + timedelta(days=held))
    service = ReadOnlyGoogle(google, GoogleMeter(spacing_seconds=0))
    assert oldest_gmail_date(service, now=NOW, pdw_oldest=pdw_oldest) == google.mailbox["b"]
    assert len(google.calls) < 45


def test_an_empty_mailbox_has_no_oldest_date(warehouse):
    row = _run(warehouse, gmail={ACCOUNT: FakeGmail({})})[("gmail", ACCOUNT, "")]
    assert (row["google_count"], row["google_oldest_at"], row["pdw_oldest_at"]) == (0, None, None)
    assert _status(warehouse, "gmail")[0]["status"] == "ok"


# --- incomplete listings ------------------------------------------------------

#: What only a complete listing may state.
COMPARED = [f.name for f in fields(ReconciliationRow) if f.default is None]


def _assert_no_total(warehouse, row, reason):
    assert (row["listing_complete"], row["incomplete_reason"]) == (0, reason)
    assert {name: row[name] for name in COMPARED} == dict.fromkeys(COMPARED)
    shown = [r for r in _status(warehouse, row["source"]) if r["account"] == row["account"]]
    for view_row in shown:
        assert view_row["status"] == "incomplete"
        assert reason in view_row["status_reason"]
        assert {name: view_row[name] for name in COMPARED} == dict.fromkeys(COMPARED)


@pytest.mark.parametrize("status, code", [(429, "rateLimitExceeded"), (403, "userRateLimitExceeded"), (403, "quotaExceeded")])
def test_a_quota_error_stops_that_service_at_once_and_the_others_go_on(warehouse, status, code):
    _hold_mail(warehouse, _mail(1, 2, 3))
    drive, second_drive = FakeDrive([_file("f1"), _file("f2"), _file("f3")]), FakeDrive([])

    def refuse(method, _kwargs):
        if drive.count("files.list") == 2:
            raise http_error(status, code)

    drive.before_answer = refuse
    rows = _run(
        warehouse, gmail={ACCOUNT: FakeGmail(_mail(1, 2, 3))}, drive={ACCOUNT: drive, SECOND: second_drive}
    )
    stopped = rows[("google_drive", ACCOUNT, "")]
    _assert_no_total(warehouse, stopped, "quota")
    assert (stopped["pages_read"], stopped["google_items_read"]) == (1, 2)
    assert drive.count("files.list") == 2, "a quota error is not retried"
    _assert_no_total(warehouse, rows[("google_drive", SECOND, "")], "quota")
    assert second_drive.calls == [], "the service is left alone after a quota error"
    assert rows[("gmail", ACCOUNT, "")]["listing_complete"] == 1


def test_mail_and_calendar_quota_errors_skip_the_sync_helpers_retries(warehouse):
    gmail, calendar = FakeGmail(_mail(1)), FakeCalendar([], owned=("team",))
    other = FakeCalendar([])

    def refuse(_method, _kwargs):
        raise http_error(429, "rateLimitExceeded")

    gmail.before_answer = calendar.before_answer = refuse
    rows = _run(warehouse, gmail={ACCOUNT: gmail}, calendar={ACCOUNT: calendar, SECOND: other}, discover=True)
    assert len(gmail.calls) == len(calendar.calls) == 1
    assert other.calls == []
    assert {row["incomplete_reason"] for row in rows.values()} == {"quota"}
    assert ("google_calendar", ACCOUNT, "primary") in rows and ("google_calendar", SECOND, "primary") in rows


def test_an_ordinary_refusal_is_not_a_quota_error():
    assert not is_quota_error(http_error(403, "insufficientPermissions"))
    assert is_quota_error(http_error(403, "dailyLimitExceeded"))


def test_drives_incomplete_search_is_not_a_total(warehouse):
    _hold_files(warehouse, [_file("f1")])
    drive = FakeDrive([_file("f1"), _file("f2"), _file("f3")])
    drive.incomplete_on_page = 1
    row = _run(warehouse, drive={ACCOUNT: drive})[("google_drive", ACCOUNT, "")]
    _assert_no_total(warehouse, row, "incomplete_search")
    assert row["google_items_read"] == 2


def test_the_run_time_cap_ends_the_listing_and_every_scope_after_it(warehouse):
    clock = SimpleNamespace(now=0.0)
    meter = GoogleMeter(
        spacing_seconds=1, budget_seconds=9, clock=lambda: clock.now, sleep=lambda s: setattr(clock, "now", clock.now + s)
    )
    google, second = FakeGmail(_mail(*range(40))), FakeGmail(_mail(1))
    _hold_mail(warehouse, _mail(*range(40)))
    rows = _run(warehouse, gmail={ACCOUNT: google, SECOND: second}, meter=meter)
    _assert_no_total(warehouse, rows[("gmail", ACCOUNT, "")], "runtime_cap")
    assert rows[("gmail", ACCOUNT, "")]["pages_read"] > 0
    _assert_no_total(warehouse, rows[("gmail", SECOND, "")], "runtime_cap")
    assert second.calls == []


def test_an_error_is_stored_as_a_code_without_its_message(warehouse):
    google = FakeGmail(_mail(1))

    def fail(method, _kwargs):
        if method == "messages.list":
            raise http_error(400, "badRequest")

    google.before_answer = fail
    row = _run(warehouse, gmail={ACCOUNT: google})[("gmail", ACCOUNT, "")]
    _assert_no_total(warehouse, row, "google_http_400")


# --- pacing and read-only discipline --------------------------------------------


def test_google_calls_start_at_least_a_second_apart():
    clock = SimpleNamespace(now=100.0)
    meter = GoogleMeter(clock=lambda: clock.now, sleep=lambda s: setattr(clock, "now", clock.now + s))
    starts = []
    google = FakeGmail(_mail(1))
    google.before_answer = lambda *_: starts.append(clock.now)
    service = ReadOnlyGoogle(google, meter)
    for _ in range(4):
        service.users().getProfile(userId="me").execute()
    assert [b - a for a, b in zip(starts, starts[1:])] == [1.0, 1.0, 1.0]


def test_only_reading_calls_can_reach_google():
    class Anything:
        def __getattr__(self, name):
            return lambda **_kw: Anything()

    service = ReadOnlyGoogle(Anything(), GoogleMeter(spacing_seconds=0))
    writes = ("create", "update", "delete", "emptyTrash", "copy", "trash", "modify", "insert", "patch", "send", "batch")
    for resource in (service.files(), service.users().messages(), service.events()):
        for method in writes:
            with pytest.raises(PermissionError):
                getattr(resource, method)


def test_every_call_is_a_get_googles_own_client_accepts(warehouse):
    """The fakes take any argument; Google's client library checks each against the API description."""
    asked: list[tuple[str, str]] = []

    class Http:
        def request(self, uri, method="GET", body=None, headers=None, **_kw):
            asked.append((method, uri))
            path = urlsplit(uri).path
            answer: dict = {}
            if path.endswith("/profile"):
                answer = {"historyId": "100"}
            elif "/messages/" in path or "/events/" in path or "/files/" in path:
                return httplib2.Response({"status": "404"}), b"{}"
            elif path.endswith("/calendarList"):
                answer = {"items": []}
            return httplib2.Response({"status": "200", "content-type": "application/json"}), json.dumps(answer).encode()

    def service(name, version):
        return build(name, version, http=Http(), static_discovery=True, cache_discovery=False)

    _drive_state(warehouse)
    _hold_mail(warehouse, _mail(1))
    _hold_events(warehouse, [_event("e")])
    _hold_files(warehouse, [_file("f")])
    rows = _run(
        warehouse, gmail={ACCOUNT: service("gmail", "v1")}, calendar={ACCOUNT: service("calendar", "v3")},
        drive={ACCOUNT: service("drive", "v3")}, discover=True,
    )  # fmt: skip
    assert {(row["listing_complete"], row["missing_at_google"]) for row in rows.values()} == {(1, 1)}
    assert {method for method, _uri in asked} == {"GET"}
    called = {urlsplit(uri).path.split("/")[-1] for _method, uri in asked}
    assert called == {"profile", "messages", "m1", "history", "calendarList", "events", "e", "files", "f", "changes"}


def test_a_drive_listing_survives_a_server_error(warehouse):
    _hold_files(warehouse, [_file("f1")])
    drive = FakeDrive([_file("f1")])

    def flaky(_method, _kwargs):
        if len(drive.calls) == 1:
            raise http_error(503, "backendError")

    drive.before_answer = flaky
    row = _run(warehouse, drive={ACCOUNT: drive})[("google_drive", ACCOUNT, "")]
    assert (row["listing_complete"], row["google_count"], row["pages_read"]) == (1, 1, 1)


def test_the_run_writes_no_checkpoint_and_no_source_row(warehouse):
    _drive_state(warehouse)
    _calendar_state(warehouse, "primary")
    _hold_mail(warehouse, _mail(1, 2))
    _hold_events(warehouse, [_event("e1")])
    _hold_files(warehouse, [_file("f1"), _file("gone")])
    tables = (
        "gmail_sync_state", "calendar_sync_state", "google_drive_sync_state", "source_upstream_observations",
        "gmail_messages", "calendar_events", "google_drive_files",
    )  # fmt: skip

    def snapshot():
        return {t: sorted(warehouse._query(f"SELECT t.*::text, t.xmin::text FROM @{t} t")) for t in tables}

    before = snapshot()
    drive = FakeDrive([_file("f1"), _file("f2")])
    rows = _run(
        warehouse, gmail={ACCOUNT: FakeGmail(_mail(2, 3))}, calendar={ACCOUNT: FakeCalendar([_event("e2")])},
        drive={ACCOUNT: drive},
    )  # fmt: skip
    assert all(row["missing_in_pdw"] == row["missing_at_google"] == 1 for row in rows.values())
    assert snapshot() == before
    assert {method for method, _ in drive.calls} <= {"files.list", "files.get", "changes.list"}


# --- Drive --------------------------------------------------------------------


def test_drive_counts_the_syncs_own_files_and_leaves_out_what_its_query_does(warehouse):
    _hold_files(
        warehouse,
        [
            _file("f1", created="2019-05-05T00:00:00Z"),
            _file("f2"),
            _file("shared", owner="someone@example.com", created="2001-01-01T00:00:00Z"),
            _file("trashed", trashed=True),
            _file("folder", mimeType=FOLDER_MIME),
        ],
    )
    google = FakeDrive([_file("f2"), _file("f1", created="2019-05-05T00:00:00Z")])
    row = _run(warehouse, drive={ACCOUNT: google})[("google_drive", ACCOUNT, "")]
    assert (row["google_count"], row["pdw_count"]) == (2, 2)
    assert (row["missing_in_pdw"], row["missing_at_google"]) == (0, 0)
    assert row["google_oldest_at"] == row["pdw_oldest_at"] == datetime(2019, 5, 5, tzinfo=UTC)


def test_drive_gaps_and_changes_during_the_run(warehouse):
    _drive_state(warehouse)
    _hold_files(warehouse, [_file(i) for i in ("kept", "gone-now", "gone-before", "gone-unsaid")])
    google = FakeDrive([_file("kept"), _file("never-synced"), _file("new", created=NOW.isoformat())])
    google.changed = [
        {"fileId": "gone-now", "removed": True, "time": (NOW + timedelta(minutes=1)).isoformat()},
        {"fileId": "gone-before", "removed": True, "time": (NOW - timedelta(days=2)).isoformat()},
    ]
    row = _run(warehouse, drive={ACCOUNT: google})[("google_drive", ACCOUNT, "")]
    assert (row["missing_in_pdw"], row["missing_at_google"]) == (1, 2)
    assert (row["added_in_flight"], row["removed_in_flight"]) == (1, 1)


# --- calendar -----------------------------------------------------------------


def _series_with_instances():
    series = _event("s", day=3, recurrence=["RRULE:FREQ=DAILY"])
    exception = _event("s_2", day=4, recurringEventId="s", updated="2025-03-01T00:00:00Z")
    unedited = _event("s_3", day=5, recurringEventId="s")
    stale = _event("s_4", day=1, recurringEventId="s", updated="2024-06-01T00:00:00Z")
    return series, exception, unedited, stale


def test_calendar_counts_series_and_exceptions_and_leaves_out_expanded_instances(warehouse):
    series, exception, unedited, stale = _series_with_instances()
    cancelled = {"id": "c", "status": "cancelled", "updated": "2025-01-01T00:00:00Z"}
    _hold_events(warehouse, [series, exception, unedited, stale, _event("one", day=2), cancelled])
    # An instance the sync itself marked cancelled is not a cancellation of Google's.
    _hold_events(warehouse, [_event("s_5", recurringEventId="s")])
    warehouse.mark_calendar_events_deleted(account=ACCOUNT, calendar_id="primary", event_ids=["s_5"], synced_at=NOW)
    google = FakeCalendar(
        [_event("one", day=2), series, exception, cancelled, {**cancelled, "id": "c2"}], instances={"s_4": stale}
    )
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["google_count"], row["pdw_count"]) == (3, 3)
    assert (row["missing_in_pdw"], row["missing_at_google"]) == (0, 0)
    assert (row["google_cancelled"], row["pdw_cancelled"]) == (2, 1)
    assert row["pdw_expanded_left_out"] == 2
    assert row["google_oldest_at"] == row["pdw_oldest_at"] == datetime(2025, 2, 2, 15, tzinfo=UTC)
    assert all("singleEvents" not in kwargs for _method, kwargs in google.calls)
    assert _status(warehouse, "google_calendar")[0]["status"] == "ok"


def test_calendar_gaps_and_changes_during_the_run(warehouse):
    during = (NOW + timedelta(seconds=5)).isoformat()
    series, _exception, unedited, _stale = _series_with_instances()
    _hold_events(warehouse, [_event("kept"), _event("gone-now"), _event("gone-before"), series, unedited])
    google = FakeCalendar(
        [
            _event("kept"),
            series,
            _event("never-synced"),
            _event("new", created=during, updated=during),
            {"id": "gone-now", "status": "cancelled", "updated": during},
            {"id": "gone-before", "status": "cancelled", "updated": "2025-06-01T00:00:00Z"},
            # Google cancelled this one instance and PDW still shows it.
            {"id": "s_3", "status": "cancelled", "updated": "2025-06-01T00:00:00Z", "recurringEventId": "s"},
        ]
    )
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_in_pdw"], row["missing_at_google"]) == (1, 2)
    assert (row["added_in_flight"], row["removed_in_flight"]) == (1, 1)


def test_every_owned_calendar_is_compared_and_a_refused_calendar_list_is_a_row(warehouse):
    google = FakeCalendar([], owned=("team",))
    rows = _run(warehouse, calendar={ACCOUNT: google}, discover=True)
    assert set(rows) == {("google_calendar", ACCOUNT, c) for c in ("primary", "team")}

    warehouse._command("DELETE FROM @google_reconciliation")
    _calendar_state(warehouse, "known")

    def refuse(method, _kwargs):
        if method == "calendarList.list":
            raise http_error(403, "insufficientPermissions")

    google.before_answer = refuse
    rows = _run(warehouse, calendar={ACCOUNT: google}, discover=True)
    assert rows[("google_calendar", ACCOUNT, "")]["incomplete_reason"] == "google_http_403"
    assert {rows[("google_calendar", ACCOUNT, c)]["listing_complete"] for c in ("primary", "known")} == {1}


# --- the stored result ----------------------------------------------------------


def test_the_view_marks_the_newest_run_and_ages_a_scope_nobody_compares(warehouse):
    base = {f.name: None for f in fields(ReconciliationRow)} | {
        "source": "gmail", "account": ACCOUNT, "calendar_id": "", "listing_complete": 1, "incomplete_reason": "",
        "pages_read": 1, "google_items_read": 1, "google_count": 1, "pdw_count": 1, "missing_in_pdw": 0,
        "missing_at_google": 0,
    }  # fmt: skip
    today = datetime.now(tz=UTC)

    def at(days, **extra):
        moment = today - timedelta(days=days)
        return {**base, "run_started_at": moment, "started_at": moment, "finished_at": moment, **extra}

    warehouse.write_google_reconciliation([at(14), at(7, missing_in_pdw=2), at(12, account=SECOND)])
    rows = warehouse._query(
        "SELECT account, is_latest, status FROM @marts_google_reconciliation ORDER BY account DESC, finished_at"
    )
    assert rows == [(ACCOUNT, 0, "ok"), (ACCOUNT, 1, "attention"), (SECOND, 1, "unknown")]

    # /pipelines reads each scope's newest run, so an old gap stops colouring it.
    state = PipelineHealthCollector(warehouse)._state_aggregate(pipeline("google_reconciliation"))
    assert (state["attention_rows"], state["error_rows"]) == (1, 0)
    assert state["last_error"] == "gmail: 2 missing in PDW, 0 missing at Google"
    warehouse.write_google_reconciliation([at(0)])
    state = PipelineHealthCollector(warehouse)._state_aggregate(pipeline("google_reconciliation"))
    assert (state["attention_rows"], state["last_error"]) == (0, None)


def test_the_result_holds_no_item_of_mail_calendar_or_drive():
    names = {f.name for f in fields(ReconciliationRow)}
    assert not {n for n in names if any(word in n for word in ("subject", "name", "title", "message_id", "file_id"))}


# --- the job --------------------------------------------------------------------


def test_the_job_is_weekly_and_skips_while_one_runs(monkeypatch):
    schedule = reconciliation_defs.google_reconciliation_weekly
    minute, hour, day, month, weekday = schedule.cron_schedule.split()
    assert (day, month, weekday) == ("*", "*", "0")
    assert int(reconciliation_defs.google_reconciliation_job.tags["dagster/max_runtime"]) > module.RUN_BUDGET_SECONDS
    seen = []
    monkeypatch.setattr(
        reconciliation_defs, "skip_if_job_in_progress", lambda _context, *, job_name: seen.append(job_name) or {}
    )
    schedule.evaluate_tick(build_schedule_context())
    assert seen == ["google_reconciliation_job"]


def test_the_switch_turns_the_schedule_and_the_asset_off(monkeypatch):
    monkeypatch.setenv("GOOGLE_RECONCILIATION_ENABLED", "0")
    monkeypatch.setattr(reconciliation_defs, "load_settings", lambda **_kw: pytest.fail("must not start"))
    tick = reconciliation_defs.google_reconciliation_weekly.evaluate_tick(build_schedule_context())
    assert not tick.run_requests and "GOOGLE_RECONCILIATION_ENABLED" in tick.skip_message
    result = reconciliation_defs.google_reconciliation(build_asset_context())
    assert "skipped" in result.metadata


def test_the_asset_does_nothing_while_another_run_holds_its_own_lock(monkeypatch):
    locks = []

    @contextmanager
    def held(*, name, postgres_lock_id):
        locks.append((name, postgres_lock_id))
        yield False

    warehouse = SimpleNamespace(close=lambda: locks.append("closed"))
    monkeypatch.setattr(reconciliation_defs, "load_settings", lambda **_kw: None)
    monkeypatch.setattr(reconciliation_defs, "warehouse_from_settings", lambda _settings: warehouse)
    monkeypatch.setattr(reconciliation_defs, "exclusive_sync_lock", held)
    monkeypatch.setattr(reconciliation_defs, "GoogleReconciliationRunner", lambda **_kw: pytest.fail("must not run"))
    result = reconciliation_defs.google_reconciliation(build_asset_context())
    assert result.metadata["compared"].value == 0
    assert locks == [("google_reconciliation", 8_407_112_492), "closed"]
