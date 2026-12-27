"""The weekly comparison of PDW with what Google lists (google_reconciliation.py).

Google is always a fake here: an in-memory mailbox, calendar and Drive that
answer the calls the runner makes and refuse any other.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from contextlib import contextmanager
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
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
    oldest_gmail_date,
    quota_stop,
)
from personal_data_warehouse.pipeline_health import PipelineHealthCollector, pipeline

ACCOUNT = "user@example.com"
SECOND = "second@example.com"
NOW = datetime.now(tz=UTC).replace(microsecond=0)
LONG_AGO = datetime(2020, 1, 1, tzinfo=UTC)


def http_error(status: int, reason: str = "", *, message=f"about {ACCOUNT}", details=(), **headers) -> HttpError:
    error = {"errors": [{"reason": reason}], "message": message, "details": list(details)}
    response = httplib2.Response({"status": str(status), **{k.replace("_", "-"): v for k, v in headers.items()}})
    return HttpError(response, json.dumps({"error": error}).encode())


class Clock:
    """A meter on a clock that only its own sleeps move."""

    def __init__(self, **meter) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []
        self.meter = GoogleMeter(clock=lambda: self.now, sleep=self._sleep, **meter)

    def _sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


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
        calendar_expanded_sync_lookback_days=365,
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


def _why(row) -> tuple[dict, dict]:
    """Counts per reason of the gaps, and of the differences proven harmless."""
    return tuple(json.loads(row.get(name) or "{}") for name in ("gap_reasons_json", "explained_json"))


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


def _hold_mail(
    warehouse, messages: dict[str, datetime], *, account=ACCOUNT, labels=(), synced_at=NOW - timedelta(days=1)
) -> None:
    warehouse.insert_messages(
        [
            message_to_row(
                account=account,
                message={"id": i, "internalDate": str(int(at.timestamp() * 1000)), "labelIds": list(labels)},
                synced_at=synced_at,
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
        "end": {"dateTime": f"2025-02-{day:02d}T16:00:00Z"},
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
    assert row["google_cancelled"] is row["pdw_expanded_left_out"] is row["pdw_cancelled_series_copies"] is None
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


def test_gaps_past_the_lookup_limit_are_counted_and_said_to_be_unchecked(warehouse, monkeypatch):
    monkeypatch.setattr(module, "CONFIRM_LIMIT", 2)
    _hold_mail(warehouse, _mail(1, 2, 3, 4, 5, 6))
    google = FakeGmail(_mail(1))
    row = _run(warehouse, gmail={ACCOUNT: google})[("gmail", ACCOUNT, "")]
    assert (row["missing_at_google"], row["missing_at_google_unchecked"]) == (5, 3)
    assert google.count("messages.get") == 3  # two gaps and the oldest date
    [shown] = _status(warehouse, "gmail")
    assert shown["missing_at_google_unchecked"] == 3
    assert shown["status_reason"] == "gmail: 0 missing in PDW, 5 missing at Google (3 not looked up)"


PURGED = {"synced_at": NOW - timedelta(days=30, seconds=1)}


@pytest.mark.parametrize("label", ["SPAM", "TRASH"])
def test_spam_and_trash_google_purged_are_counted_apart(warehouse, label):
    _hold_mail(warehouse, _mail(1, 2))
    _hold_mail(warehouse, _mail(0, 3), labels=[label, "UNREAD"], **PURGED)
    before = warehouse._query("SELECT m.*::text FROM @gmail_messages m ORDER BY message_id")
    row = _run(warehouse, gmail={ACCOUNT: FakeGmail(_mail(1, 2))})[("gmail", ACCOUNT, "")]
    assert _why(row) == ({}, {"purged_spam_trash": 2})
    assert (row["google_count"], row["pdw_count"], row["missing_at_google"]) == (2, 2, 0)
    assert row["google_oldest_at"] == row["pdw_oldest_at"] == _mail(1)["m1"], "purged mail sets no oldest date"
    [shown] = _status(warehouse, "gmail")
    assert (shown["status"], shown["explained"], shown["gap_reasons"]) == ("ok", {"purged_spam_trash": 2}, {})
    assert warehouse._query("SELECT m.*::text FROM @gmail_messages m ORDER BY message_id") == before


def test_a_real_mail_gap_stands_out_beside_explained_ones(warehouse):
    _hold_mail(warehouse, _mail(1))
    _hold_mail(warehouse, _mail(2, 3), labels=["SPAM"], **PURGED)
    _hold_mail(warehouse, _mail(4), labels=["SPAM"], synced_at=NOW - timedelta(days=30))  # not past it
    _hold_mail(warehouse, _mail(5), labels=["INBOX"], **PURGED)
    _hold_mail(warehouse, _mail(6), **PURGED)  # PDW holds no label of it
    row = _run(warehouse, gmail={ACCOUNT: FakeGmail(_mail(1))})[("gmail", ACCOUNT, "")]
    assert _why(row) == (
        {"google_404:not_spam_or_trash": 2, "google_404:in_spam_or_trash_under_30_days": 1},
        {"purged_spam_trash": 2},
    )
    assert (row["pdw_count"], row["missing_at_google"]) == (4, 3)
    [shown] = _status(warehouse, "gmail")
    assert shown["status"] == "attention"
    assert shown["status_reason"] == "gmail: 0 missing in PDW, 3 missing at Google"


def test_old_spam_google_did_not_answer_404_for_is_never_explained(warehouse, monkeypatch):
    monkeypatch.setattr(module, "CONFIRM_LIMIT", 1)
    _hold_mail(warehouse, _mail(1))
    _hold_mail(warehouse, _mail(2, 3), labels=["SPAM"], **PURGED)
    row = _run(warehouse, gmail={ACCOUNT: FakeGmail(_mail(1))})[("gmail", ACCOUNT, "")]
    assert _why(row) == ({"not_looked_up": 1}, {"purged_spam_trash": 1})
    assert (row["missing_at_google"], row["missing_at_google_unchecked"]) == (1, 1)


@pytest.mark.parametrize("status", [403, 500])
def test_a_refused_mail_lookup_explains_nothing(warehouse, monkeypatch, status):
    monkeypatch.setattr(module.time, "sleep", lambda _seconds: None)
    _hold_mail(warehouse, _mail(1))
    _hold_mail(warehouse, _mail(2), labels=["SPAM"], **PURGED)
    google = FakeGmail(_mail(1))

    def refuse(method, kwargs):
        if method == "messages.get" and kwargs["id"] == "m2":
            raise http_error(status)

    google.before_answer = refuse
    row = _run(warehouse, gmail={ACCOUNT: google})[("gmail", ACCOUNT, "")]
    _assert_no_total(warehouse, row, f"google_http_{status}")
    assert _why(row) == ({}, {})


@pytest.mark.parametrize("cancelled, lost", [("a", "b"), ("b", "a")], ids=["cancelled-first", "cancelled-last"])
def test_a_listed_cancellation_takes_no_lookup_and_is_not_unchecked(warehouse, monkeypatch, cancelled, lost):
    monkeypatch.setattr(module, "CONFIRM_LIMIT", 1)
    _hold_events(warehouse, [_event("a"), _event("b")])
    google = FakeCalendar([{**_event(cancelled), "status": "cancelled"}], instances={lost: _event(lost)})
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert [kwargs["eventId"] for method, kwargs in google.calls if method == "events.get"] == [lost]
    assert (row["missing_at_google"], row["missing_at_google_unchecked"], row["google_count"]) == (1, 0, 1)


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


@pytest.mark.parametrize("held", [True, False], ids=["pdw-holds-one", "pdw-empty"])
def test_the_oldest_mail_date_is_the_least_of_all_messages_in_its_second(held):
    """Spam and trash are in the fake's one mailbox, and its listing asserts they are asked for."""
    second = {f"m{n:02d}": LONG_AGO + timedelta(milliseconds=900 - n) for n in range(11)}
    google = FakeGmail({**second, "z-oldest": LONG_AGO + timedelta(milliseconds=90), **_mail(5, 6)})
    google.page_size = 10
    service = ReadOnlyGoogle(google, GoogleMeter(spacing_seconds=0))
    pdw_oldest = ("m00", second["m00"]) if held else None
    assert oldest_gmail_date(service, now=NOW, pdw_oldest=pdw_oldest) == google.mailbox["z-oldest"]


def test_an_oldest_second_that_cannot_be_read_in_full_leaves_no_total(warehouse):
    google, clock = FakeGmail({f"m{n}": LONG_AGO for n in range(40)}), Clock(budget_seconds=60)
    _hold_mail(warehouse, google.mailbox)
    row = _run(warehouse, gmail={ACCOUNT: google}, meter=clock.meter)[("gmail", ACCOUNT, "")]
    _assert_no_total(warehouse, row, "runtime_cap")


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


@pytest.mark.parametrize(
    "status, code, stored",
    [
        (429, "rateLimitExceeded", "rate_limit"),
        (403, "userRateLimitExceeded", "user_rate_limit"),
        (403, "quotaExceeded", "quota_exceeded"),
    ],
)
def test_a_quota_error_stops_that_service_at_once_and_the_others_go_on(warehouse, status, code, stored):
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
    _assert_no_total(warehouse, stopped, f"quota:{stored}")
    assert (stopped["pages_read"], stopped["google_items_read"]) == (1, 2)
    assert drive.count("files.list") == 2, "a quota error is not retried"
    _assert_no_total(warehouse, rows[("google_drive", SECOND, "")], f"quota:{stored}")
    assert second_drive.calls == [], "the service is left alone after a quota error"
    assert rows[("gmail", ACCOUNT, "")]["listing_complete"] == 1


def test_mail_and_calendar_quota_errors_skip_the_sync_helpers_retries(warehouse):
    gmail, calendar = FakeGmail(_mail(1)), FakeCalendar([], owned=("team",))
    other = FakeCalendar([])

    def refuse(_method, _kwargs):
        raise http_error(429, "dailyLimitExceeded")

    gmail.before_answer = calendar.before_answer = refuse
    rows = _run(warehouse, gmail={ACCOUNT: gmail}, calendar={ACCOUNT: calendar, SECOND: other}, discover=True)
    assert len(gmail.calls) == len(calendar.calls) == 1
    assert other.calls == []
    assert {row["incomplete_reason"] for row in rows.values()} == {"quota:daily_limit"}
    assert ("google_calendar", ACCOUNT, "primary") in rows and ("google_calendar", SECOND, "primary") in rows


@pytest.mark.parametrize(
    "error, reason, short",
    [
        (http_error(403, "userRateLimitExceeded"), "quota:user_rate_limit", True),
        (http_error(429, "rateLimitExceeded"), "quota:rate_limit", True),
        (http_error(429, "rateLimitExceeded", message="Too many concurrent requests for user"),
         "quota:concurrent_requests", True),
        (http_error(429, "RATE_LIMIT_EXCEEDED", details=[{"metadata": {"quota_unit": "1/min/{project}/{user}"}}]),
         "quota:user_rate_limit", True),
        (http_error(429, "RATE_LIMIT_EXCEEDED", details=[{"metadata": {"quota_unit": "1/d/{project}"}}]),
         "quota:daily_limit", False),
        (http_error(403, "dailyLimitExceeded", retry_after="5"), "quota:daily_limit", False),
        (http_error(403, "quotaExceeded"), "quota:quota_exceeded", False),
        (http_error(429, "RESOURCE_EXHAUSTED"), "quota:resource_exhausted", False),
        (http_error(429, "somethingNew"), "quota:unspecified", False),
        (http_error(429, "somethingNew", retry_after="5"), "quota:unspecified", True),
        (http_error(403, "otherLimitExceeded"), "quota:unspecified", False),
    ],
)  # fmt: skip
def test_a_quota_error_is_stored_as_a_class_from_a_fixed_list(error, reason, short):
    stop = quota_stop(error)
    assert (stop.reason, stop.is_short) == (reason, short)
    assert ACCOUNT not in repr(stop)


def test_an_ordinary_refusal_is_not_a_quota_error():
    assert quota_stop(http_error(403, "insufficientPermissions")) is None
    assert quota_stop(http_error(503, "rateLimitExceeded")) is None


def test_retry_after_is_read_as_seconds_or_a_date_from_the_header_or_the_message():
    later = datetime.now(tz=UTC) + timedelta(hours=1)

    def seconds(**kwargs):
        return quota_stop(http_error(429, "userRateLimitExceeded", **kwargs)).retry_after_seconds

    assert seconds(retry_after="120") == 120
    assert seconds(retry_after=format_datetime(later, usegmt=True)) == pytest.approx(3600, abs=30)
    assert seconds(message=f"Retry after {later:%Y-%m-%dT%H:%M:%S.000Z}") == pytest.approx(3600, abs=30)
    assert seconds(retry_after="Wed, 01 Jan 2020 00:00:00 GMT") == 0
    assert seconds(retry_after="soon") is seconds(retry_after="-5") is seconds() is None
    for text, wait in [("Retry after 90 seconds.", 90), ("try again in 2 minutes", 120), ("Retry-After: 1h", 3600)]:
        assert seconds(message=text) == wait
    assert seconds(details=[{"retryDelay": "30s"}]) == 30


def test_the_longest_of_the_waits_google_names_is_kept():
    later = f"Retry after {datetime.now(tz=UTC) + timedelta(hours=2):%Y-%m-%dT%H:%M:%SZ}"
    short_header = quota_stop(http_error(429, "userRateLimitExceeded", message=later, retry_after="5"))
    long_header = quota_stop(http_error(429, "userRateLimitExceeded", message="retry in 5 s", retry_after="7200"))
    bad_header = quota_stop(http_error(429, "userRateLimitExceeded", message=later, retry_after="soon"))
    for stop in (short_header, long_header, bad_header):
        assert stop.retry_after_seconds == pytest.approx(7200, abs=30)


def _server_errors(google, clock, *errors):
    """Fail the first calls; returns when each call started."""
    left, starts = list(errors), []

    def answer(_method, _kwargs):
        starts.append(clock.now)
        if left:
            raise left.pop(0)

    google.before_answer = answer
    return starts


@pytest.mark.parametrize(
    "said", [{"retry_after": "120"}, {"message": "Retry after 120 seconds", "retry_after": "2"}], ids=["header", "text"]
)
def test_a_server_errors_retry_after_is_kept_by_whoever_retries(monkeypatch, said):
    monkeypatch.setattr("personal_data_warehouse.gmail_sync.time.sleep", lambda _seconds: None)
    clock = Clock()
    google = FakeGmail(_mail(1))
    starts = _server_errors(google, clock, http_error(503, "backendError", **said))
    service = ReadOnlyGoogle(google, clock.meter, service="gmail")
    assert module.current_history_id(service) == 100  # the mail sync's retry loop
    assert starts == [0, 120]

    drive, clock = FakeDrive([]), Clock()
    starts = _server_errors(drive, clock, http_error(503, "backendError", **said))
    service = ReadOnlyGoogle(drive, clock.meter, service="google_drive", attempts=4)
    service.changes().list(pageToken="sync-token").execute()
    assert starts == [0, 120]


def test_a_retry_after_binds_its_own_service_only():
    clock = Clock()
    clock.meter.leave_alone("google_drive", 600)
    clock.meter.wait_for_turn("gmail")
    assert clock.now == 0
    clock.meter.wait_for_turn("google_drive")
    assert clock.now == 600


def test_a_retry_after_past_the_runs_end_stops_without_waiting(monkeypatch):
    monkeypatch.setattr("personal_data_warehouse.gmail_sync.time.sleep", lambda _seconds: None)
    google, clock = FakeGmail({}), Clock(budget_seconds=60)
    starts = _server_errors(google, clock, http_error(503, "backendError", retry_after="120"))
    with pytest.raises(module.ListingStopped, match="runtime_cap"):
        module.current_history_id(ReadOnlyGoogle(google, clock.meter, service="gmail"))
    assert (starts, clock.sleeps) == ([0], [])


def test_no_call_starts_once_the_runs_time_is_over():
    google, clock = FakeGmail({}), Clock(budget_seconds=1.5)
    clock.meter.pace = 2
    starts = _server_errors(google, clock)
    service = ReadOnlyGoogle(google, clock.meter)
    service.users().getProfile(userId="me").execute()
    with pytest.raises(module.ListingStopped, match="runtime_cap"):
        service.users().getProfile(userId="me").execute()
    assert starts == [0]

    # The sleep before a call can also take longer than asked.
    clock = Clock(budget_seconds=2.5)
    meter = GoogleMeter(budget_seconds=2.5, clock=lambda: clock.now, sleep=lambda s: clock._sleep(s + 5))
    meter.wait_for_turn()
    with pytest.raises(module.ListingStopped, match="runtime_cap"):
        meter.wait_for_turn()


# --- the bounded later attempt for mail -----------------------------------------


def _refuse_pages(google, clock, *refusals):
    """Refuse the listing's next pages after its first, one per item; returns when each page was asked for."""
    left, asked = list(refusals), []

    def answer(method, kwargs):
        if method != "messages.list" or kwargs.get("q"):
            return
        asked.append((kwargs["pageToken"], clock.now))
        if kwargs["pageToken"] and left:
            raise left.pop(0)

    google.before_answer = answer
    return asked


@pytest.mark.parametrize("retry_after, pause", [("5", 900), ("2400", 2400)], ids=["our-pause", "googles-longer-one"])
def test_mail_goes_on_from_the_refused_page_after_a_pause_and_more_slowly(warehouse, retry_after, pause):
    mail = _mail(1, 2, 3, 4, 5)
    _hold_mail(warehouse, mail)
    google, second, clock = FakeGmail(mail), FakeGmail({}), Clock()
    asked = _refuse_pages(google, clock, http_error(403, "userRateLimitExceeded", retry_after=retry_after))
    rows = _run(warehouse, gmail={ACCOUNT: google, SECOND: second}, meter=clock.meter)
    row = rows[("gmail", ACCOUNT, "")]
    assert (row["listing_complete"], row["incomplete_reason"], row["pages_read"]) == (1, "", 3)
    assert (row["google_count"], row["missing_in_pdw"], row["missing_at_google"]) == (5, 0, 0)
    assert row["google_oldest_at"] == row["pdw_oldest_at"] == mail["m1"]
    assert [token for token, _at in asked] == [None, "2", "2", "4"], "no page is listed twice but the refused one"
    first, refused, again, last = (at for _token, at in asked)
    assert (refused - first, again - refused, last - again) == (2, pause, 4)
    assert rows[("gmail", SECOND, "")]["listing_complete"] == 1


def test_mail_that_changes_during_the_pause_is_in_flight(warehouse):
    mail = _mail(1, 2, 3)
    _hold_mail(warehouse, mail)
    google, clock = FakeGmail(mail), Clock()
    _refuse_pages(google, clock, http_error(429, "rateLimitExceeded"))
    refuse = google.before_answer

    def and_mail_arrives(method, kwargs):
        if clock.now > 900 and not google.history_records:
            google.mailbox["m9"] = NOW
            google.history_records = [{"messagesAdded": [{"message": {"id": "m9"}}]}]
        refuse(method, kwargs)

    google.before_answer = and_mail_arrives
    row = _run(warehouse, gmail={ACCOUNT: google}, meter=clock.meter)[("gmail", ACCOUNT, "")]
    assert (row["google_count"], row["pdw_count"]) == (4, 3)
    assert (row["missing_in_pdw"], row["added_in_flight"]) == (0, 1)


def test_the_pauses_of_a_run_are_counted_and_then_mail_stops(warehouse):
    _hold_mail(warehouse, _mail(1, 2, 3))
    google, second, clock = FakeGmail(_mail(1, 2, 3)), FakeGmail({}), Clock()
    asked = _refuse_pages(google, clock, *[http_error(403, "userRateLimitExceeded")] * 9)
    rows = _run(warehouse, gmail={ACCOUNT: google, SECOND: second}, meter=clock.meter)
    _assert_no_total(warehouse, rows[("gmail", ACCOUNT, "")], "quota:user_rate_limit")
    assert (rows[("gmail", ACCOUNT, "")]["pages_read"], rows[("gmail", ACCOUNT, "")]["google_items_read"]) == (1, 2)
    assert len(asked) == 2 + module.QUOTA_PAUSES_PER_RUN
    assert [s for s in clock.sleeps if s > module.MAX_PACE] == [900, 900]
    _assert_no_total(warehouse, rows[("gmail", SECOND, "")], "quota:user_rate_limit")
    assert second.calls == []


@pytest.mark.parametrize(
    "error, budget",
    [
        (http_error(403, "dailyLimitExceeded"), 10_800),
        (http_error(403, "userRateLimitExceeded"), 600),
        (http_error(403, "userRateLimitExceeded", retry_after="86400"), 10_800),
    ],
    ids=["a-days-limit", "no-time-left", "retry-after-past-the-run"],
)
def test_mail_does_not_wait_when_waiting_cannot_help(warehouse, error, budget):
    _hold_mail(warehouse, _mail(1, 2, 3))
    google, clock = FakeGmail(_mail(1, 2, 3)), Clock(budget_seconds=budget)
    asked = _refuse_pages(google, clock, error)
    row = _run(warehouse, gmail={ACCOUNT: google}, meter=clock.meter)[("gmail", ACCOUNT, "")]
    _assert_no_total(warehouse, row, quota_stop(error).reason)
    assert len(asked) == 2 and max(clock.sleeps) <= module.MAX_PACE


def test_the_slowest_pace_a_pause_can_set_is_bounded():
    clock = Clock()
    clock.meter.pace = module.GMAIL_PACE
    for _ in range(4):
        clock.meter.pause(1)
    assert clock.meter.pace == module.MAX_PACE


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
        spacing_seconds=1, budget_seconds=14, clock=lambda: clock.now, sleep=lambda s: setattr(clock, "now", clock.now + s)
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


SECRET = "the text Google sent"


@pytest.mark.parametrize(
    "status, body, reason",
    [
        (403, json.dumps({"error": {"message": SECRET}}), "google_http_403"),
        (403, json.dumps({"error": {"errors": [{"reason": SECRET}], "message": SECRET}}), "google_http_403"),
        (403, f"<html>{SECRET}", "google_http_403"),
        (429, json.dumps({"error": {"message": SECRET}}), "quota:unspecified"),
        (400, json.dumps({"error": {"message": SECRET}}), "google_http_400"),
        (200, f"<html>{SECRET}", "error_TypeError"),
        (200, json.dumps({"historyId": SECRET}), "error_ValueError"),
    ],
    ids=["403-message", "403-reason", "403-not-json", "429", "400", "200-not-json", "200-body"],
)
def test_nothing_google_answers_is_logged_by_its_own_client(warehouse, caplog, monkeypatch, status, body, reason):
    """The real client and its loggers, down to DEBUG and with its body dump on, over a fake transport."""
    monkeypatch.setattr("googleapiclient.model.dump_request_response", True)

    class Http:
        def request(self, _uri, *_args, **_kw):
            logging.getLogger("unrelated").warning("another library")
            return httplib2.Response({"status": str(status), "x-header": SECRET}), body.encode()

    service = build("gmail", "v1", http=Http(), static_discovery=True, cache_discovery=False)
    with caplog.at_level(logging.DEBUG):
        row = _run(warehouse, gmail={ACCOUNT: service})[("gmail", ACCOUNT, "")]
        assert (row["listing_complete"], row["incomplete_reason"]) == (0, reason)
        assert "URL being requested" not in caplog.text, "a URL holds ids"
        assert SECRET not in caplog.text and SECRET not in repr(row)
        assert "another library" in caplog.text
        # The client logs again as soon as the call is over: nothing is switched off for others.
        logging.getLogger("googleapiclient.http").warning("someone else's call")
        assert "someone else's call" in caplog.text


def test_only_the_calling_threads_client_logs_are_dropped(caplog):
    client = logging.getLogger("googleapiclient.http")
    with module._google_client_not_logging():
        client.warning("ours")
        other = threading.Thread(target=client.warning, args=("an ordinary sync's",))
        other.start()
        other.join()
    assert [record.message for record in caplog.records] == ["an ordinary sync's"]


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
    unedited = _event("s_3", day=5, recurringEventId="s", originalStartTime={"dateTime": "2025-02-05T15:00:00Z"})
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


CANCELLED_AT = datetime(2026, 6, 1, tzinfo=UTC)


def _copy(day: datetime, *, series="s", updated="2024-01-01T00:00:00Z", **extra):
    """An instance the sync expanded from ``series``, one hour long, that nobody edited."""
    start = {"dateTime": day.isoformat()}
    end = {"dateTime": (day + timedelta(hours=1)).isoformat()}
    event = _event(f"{series}_{day:%Y%m%d}", recurringEventId=series, updated=updated, summary="Desk", etag=f"{day}")
    return {**event, "start": start, "end": end, "originalStartTime": start, **extra}


def _cancelled_series(series="s", *, at=CANCELLED_AT):
    return _event(series, status="cancelled", updated=at.isoformat(), recurrence=["RRULE:FREQ=WEEKLY"], summary="Desk")


def _old_copies(count=3, **extra):
    last = CANCELLED_AT - timedelta(days=366)
    return [_copy(last - timedelta(weeks=n), **extra) for n in range(count)]


@pytest.mark.parametrize("google_says", ["listed", "looked-up"])
def test_old_copies_of_a_cancelled_series_are_counted_apart(warehouse, google_says):
    series, copies = _cancelled_series(), _old_copies()
    _hold_events(warehouse, [_event("one"), series, *copies])
    before = warehouse._query("SELECT e.*::text FROM @calendar_events e ORDER BY event_id")
    google = FakeCalendar(
        [_event("one"), *([series] if google_says == "listed" else [])],
        # Google answers for one instance with its series' cancellation, for the others with a 404.
        instances={copies[0]["id"]: {"status": "cancelled", "updated": series["updated"]}, **({"s": series} if google_says == "looked-up" else {})},
    )
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["google_count"], row["pdw_count"], row["missing_at_google"], row["missing_in_pdw"]) == (1, 1, 0, 0)
    assert (row["pdw_cancelled_series_copies"], row["pdw_expanded_left_out"]) == (3, 0)
    assert row["google_oldest_at"] == row["pdw_oldest_at"], "a copy left out sets no oldest date"
    [shown] = _status(warehouse, "google_calendar")
    assert (shown["status"], shown["pdw_cancelled_series_copies"]) == ("ok", 3)
    # Each instance once, and the series once at most.
    assert google.count("events.get") == (3 if google_says == "listed" else 4)
    assert warehouse._query("SELECT e.*::text FROM @calendar_events e ORDER BY event_id") == before


def test_an_instance_the_sync_marked_itself_still_proves_its_twin(warehouse):
    [old] = _old_copies(1)
    recent = _copy(CANCELLED_AT - timedelta(days=10))
    _hold_events(warehouse, [_cancelled_series(), old, recent])
    warehouse.mark_calendar_events_deleted(
        account=ACCOUNT, calendar_id="primary", event_ids=[recent["id"]], synced_at=NOW
    )
    google = FakeCalendar([_cancelled_series()])
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_at_google"], row["pdw_cancelled_series_copies"]) == (0, 1)


_OLD = CANCELLED_AT - timedelta(days=500)


@pytest.mark.parametrize(
    "odd",
    [
        _copy(_OLD, updated="2024-02-02T00:00:00Z"),
        _copy(_OLD, summary="Desk, edited"),
        _copy(_OLD, location="Elsewhere"),
        _copy(_OLD, originalStartTime={"dateTime": (_OLD - timedelta(hours=2)).isoformat()}),
        _copy(_OLD, end={"dateTime": (_OLD + timedelta(hours=3)).isoformat()}),
        _copy(CANCELLED_AT - timedelta(days=364)),
        _copy(CANCELLED_AT + timedelta(days=7)),
    ],
    ids=["own-updated", "own-summary", "own-location", "moved", "longer", "ended-inside-the-window", "still-to-come"],
)
def test_an_occurrence_that_is_not_an_old_unedited_copy_stays_a_gap(warehouse, odd):
    _hold_events(warehouse, [_cancelled_series(), *_old_copies(), odd])
    google = FakeCalendar([_cancelled_series()])
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_at_google"], row["pdw_cancelled_series_copies"], row["pdw_count"]) == (1, 3, 1)
    [shown] = _status(warehouse, "google_calendar")
    assert shown["status"] == "attention"


def test_a_copy_is_a_gap_unless_both_sides_say_its_series_is_cancelled(warehouse):
    live = _event("live", recurrence=["RRULE:FREQ=WEEKLY"])
    _hold_events(warehouse, [live, *_old_copies(series="live")])  # PDW holds a live series
    _hold_events(warehouse, [_cancelled_series("back"), *_old_copies(series="back")])  # Google lists it live
    _hold_events(warehouse, [_cancelled_series("found"), *_old_copies(series="found")])  # Google has it when asked
    _hold_events(warehouse, _old_copies(series="unknown"))  # PDW never held the series
    google = FakeCalendar([live, _event("back")], instances={"found": {"status": "confirmed"}})
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_in_pdw"], row["missing_at_google"], row["pdw_cancelled_series_copies"]) == (1, 12, 0)


def _marked_series(warehouse, series="s"):
    """A series Google sent as confirmed, whose row our own sync then marked cancelled."""
    _hold_events(warehouse, [{**_cancelled_series(series), "status": "confirmed"}])
    warehouse.mark_calendar_events_deleted(account=ACCOUNT, calendar_id="primary", event_ids=[series], synced_at=NOW)


@pytest.mark.parametrize("status", [404, 410])
def test_old_copies_of_a_series_google_said_was_cancelled_and_then_forgot_are_counted_by_themselves(warehouse, status):
    _hold_events(warehouse, [_event("one"), _cancelled_series(), *_old_copies(2)])
    google = FakeCalendar([_event("one")])

    def forgotten(method, _kwargs):
        if method == "events.get":
            raise http_error(status)

    google.before_answer = forgotten
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert _why(row) == ({}, {"forgotten_series_copies": 2})
    assert (row["missing_at_google"], row["pdw_cancelled_series_copies"], row["pdw_count"]) == (0, 0, 1)
    assert google.count("events.get") == 3
    [shown] = _status(warehouse, "google_calendar")
    assert (shown["status"], shown["explained"]) == ("ok", {"forgotten_series_copies": 2})


@pytest.mark.parametrize("stored", ["marked-by-our-sync", "no-time"])
def test_a_copy_is_a_gap_when_google_no_longer_knows_its_series(warehouse, stored):
    """A 404 for the series is not Google saying it was cancelled, and neither is a row that only looks so."""
    if stored == "no-time":
        _hold_events(warehouse, [{**_cancelled_series(), "updated": ""}])
    else:
        _marked_series(warehouse)
    _hold_events(warehouse, _old_copies(2))
    google = FakeCalendar([])
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_at_google"], row["pdw_cancelled_series_copies"], row["pdw_count"]) == (2, 0, 2)
    assert _why(row) == ({"google_404:series_404": 2}, {})
    assert google.count("events.get") == 3


def test_a_forgotten_series_explains_only_its_old_unedited_copies_google_has_forgotten_too(warehouse):
    [live, cancelled, *forgotten] = _old_copies(4)
    recent = _copy(CANCELLED_AT - timedelta(days=364))
    edited = _copy(_OLD, summary="Desk, edited")
    _hold_events(warehouse, [_cancelled_series(), live, cancelled, *forgotten, recent, edited])
    google = FakeCalendar(
        [], instances={live["id"]: live, cancelled["id"]: {"status": "cancelled", "updated": CANCELLED_AT.isoformat()}}
    )
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert _why(row) == (
        {
            "google_cancelled:series_404": 1,
            "google_404:not_before_the_sync_window": 1,
            "google_404:not_an_old_series_copy": 1,
        },
        {"forgotten_series_copies": 2},
    )
    # Google has the live one, so it is no gap and needs no explanation.
    assert (row["missing_at_google"], row["pdw_expanded_left_out"]) == (3, 1)


@pytest.mark.parametrize("refused, status", [("events.list", 404), ("series", 403), ("series", 500)])
def test_a_forgotten_series_explains_nothing_when_google_did_not_answer_in_full(
    warehouse, monkeypatch, refused, status
):
    monkeypatch.setattr(module.time, "sleep", lambda _seconds: None)
    _hold_events(warehouse, [_cancelled_series(), *_old_copies()])
    google = FakeCalendar([_event("a"), _event("b"), _event("c")])

    def refuse(method, kwargs):
        lost = method == refused and kwargs.get("pageToken")
        if lost or (refused == "series" and kwargs.get("eventId") == "s"):
            raise http_error(status)

    google.before_answer = refuse
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    _assert_no_total(warehouse, row, f"google_http_{status}")
    assert _why(row) == ({}, {})


@pytest.mark.parametrize(
    "own, gaps",
    [
        (CANCELLED_AT - timedelta(days=30), 1),
        (CANCELLED_AT - timedelta(milliseconds=1), 1),
        (None, 1),
        (CANCELLED_AT, 0),
    ],
    ids=["a-month-before", "just-before", "does-not-say-when", "with-its-series"],
)
def test_an_occurrence_cancelled_before_its_series_stays_a_gap(warehouse, own, gaps):
    copies = _old_copies()
    _hold_events(warehouse, [_cancelled_series(), *copies])
    answer = {"status": "cancelled", **({"updated": own.isoformat()} if own else {})}
    google = FakeCalendar([_cancelled_series()], instances={copies[0]["id"]: answer})
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_at_google"], row["pdw_cancelled_series_copies"]) == (gaps, 3 - gaps)


@pytest.mark.parametrize(
    "updated",
    ["", (CANCELLED_AT + timedelta(days=1)).isoformat(), CANCELLED_AT.isoformat()],
    ids=["missing", "after-the-cancellation", "at-the-cancellation"],
)
def test_twins_whose_updated_is_not_before_the_cancellation_stay_gaps(warehouse, updated):
    copies = _old_copies(2, updated=updated)
    _hold_events(warehouse, [_cancelled_series(), *copies])
    google = FakeCalendar([_cancelled_series()])
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_at_google"], row["pdw_cancelled_series_copies"], row["pdw_expanded_left_out"]) == (2, 0, 0)


@pytest.mark.parametrize("side", ["pdw", "google"])
def test_a_cancellation_without_a_date_on_either_side_proves_nothing(warehouse, side):
    undated = {**_cancelled_series(), "updated": ""}
    _hold_events(warehouse, [undated if side == "pdw" else _cancelled_series(), *_old_copies(2)])
    google = FakeCalendar([undated if side == "google" else _cancelled_series()])
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_at_google"], row["pdw_cancelled_series_copies"]) == (2, 0)


def test_each_calendar_gap_says_what_google_answered_and_what_was_not_shown(warehouse):
    earlier = {"status": "cancelled", "updated": (CANCELLED_AT - timedelta(days=30)).isoformat()}
    [first, *others] = _old_copies()
    _hold_events(warehouse, [_event("by-name"), _event("one"), _cancelled_series(), first, *others])
    _hold_events(warehouse, [_copy(CANCELLED_AT - timedelta(days=9))])
    _marked_series(warehouse, "marked")
    _hold_events(warehouse, _old_copies(2, series="marked"))
    for series in ("live", "undated"):
        _hold_events(warehouse, [_cancelled_series(series), *_old_copies(2, series=series)])
    google = FakeCalendar(
        [{**_event("by-name"), "status": "cancelled"}, _cancelled_series()],
        instances={first["id"]: earlier, "live": {"status": "confirmed"}, "undated": {"status": "cancelled"}},
    )
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    reasons, explained = _why(row)
    assert reasons == {
        "google_lists_it_cancelled": 1,
        "google_404:not_an_old_series_copy": 1,
        "google_cancelled:before_its_series": 1,
        "google_404:not_before_the_sync_window": 1,
        "google_404:series_404": 2,
        "google_404:series_live": 2,
        "google_404:series_undated": 2,
    }
    assert sum(reasons.values()) == row["missing_at_google"]
    assert explained == {"cancelled_series_copies": 2}
    [shown] = _status(warehouse, "google_calendar")
    assert (shown["status"], shown["gap_reasons"]) == ("attention", reasons)


def test_a_gap_that_closes_before_the_run_ends_takes_its_reason_with_it(warehouse):
    _hold_files(warehouse, [_file("f1"), _file("f2")])

    def drive_sync_runs(method, _kwargs):
        if method == "getProfile":
            _hold_files(warehouse, [_file("f1", trashed=True)])

    google = FakeGmail({})
    google.before_answer = drive_sync_runs
    row = _run(warehouse, gmail={ACCOUNT: google}, drive={ACCOUNT: FakeDrive([])})[("google_drive", ACCOUNT, "")]
    assert row["missing_at_google"] == 1
    assert _why(row) == ({"google_404": 1}, {})


def test_two_undated_events_of_a_series_are_not_taken_for_expanded_ones(warehouse):
    _hold_events(warehouse, [{**_event("s", summary="Desk"), "updated": ""}, *_old_copies(2, updated="")])
    row = _run(warehouse, calendar={ACCOUNT: FakeCalendar([_event("s")])})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_at_google"], row["pdw_expanded_left_out"]) == (2, 0)


_SLOT = LONG_AGO + timedelta(days=30)


@pytest.mark.parametrize(
    "edit",
    [
        {"originalStartTime": {"dateTime": (_SLOT - timedelta(hours=2)).isoformat()}},
        {"originalStartTime": {}},
        {"end": {"dateTime": (_SLOT + timedelta(hours=3)).isoformat()}},
        {"summary": "Desk, edited"},
        {"location": "Elsewhere"},
        {"description": "Bring a chair"},
    ],
    ids=["moved", "no-original-time", "longer", "summary", "location", "description"],
)
def test_an_edited_occurrence_with_its_series_updated_is_still_compared(warehouse, edit):
    series = _event("s", recurrence=["RRULE:FREQ=WEEKLY"], summary="Desk")
    edited = _copy(_SLOT, updated=series["updated"], **edit)
    unedited = _copy(_SLOT + timedelta(days=7), updated=series["updated"])
    _hold_events(warehouse, [series, edited, unedited])
    google = FakeCalendar([series])
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_at_google"], row["pdw_expanded_left_out"], row["pdw_count"]) == (1, 1, 2)


def test_a_moved_occurrence_google_has_but_did_not_list_counts_on_both_sides(warehouse):
    series = _event("s", recurrence=["RRULE:FREQ=WEEKLY"], summary="Desk")
    moved = _copy(_SLOT, updated=series["updated"], originalStartTime={"dateTime": LONG_AGO.isoformat()})
    _hold_events(warehouse, [series, moved])
    google = FakeCalendar([series], instances={moved["id"]: moved})
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["google_count"], row["pdw_count"], row["missing_at_google"]) == (2, 2, 0)
    assert (row["pdw_expanded_left_out"], row["google_oldest_at"], row["pdw_oldest_at"]) == (0, _SLOT, _SLOT)


def test_an_instance_google_cancelled_by_name_stays_a_gap(warehouse):
    copies = _old_copies()
    _hold_events(warehouse, [_cancelled_series(), *copies])
    google = FakeCalendar([_cancelled_series(), {**copies[0], "status": "cancelled"}])
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["missing_at_google"], row["pdw_cancelled_series_copies"]) == (1, 2)


def test_an_edited_occurrence_google_still_lists_is_matched(warehouse):
    kept = _copy(_OLD, updated="2024-02-02T00:00:00Z", summary="Desk, edited")
    _hold_events(warehouse, [_cancelled_series(), *_old_copies(), kept])
    google = FakeCalendar([_cancelled_series(), kept])
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert (row["google_count"], row["pdw_count"], row["missing_at_google"]) == (1, 1, 0)
    assert row["pdw_cancelled_series_copies"] == 3


def test_a_quota_error_while_looking_up_instances_leaves_no_total(warehouse):
    _hold_events(warehouse, [_cancelled_series(), *_old_copies()])
    google = FakeCalendar([])

    def refuse(method, _kwargs):
        if google.count("events.get") == 2:
            raise http_error(403, "userRateLimitExceeded")

    google.before_answer = refuse
    row = _run(warehouse, calendar={ACCOUNT: google})[("google_calendar", ACCOUNT, "primary")]
    assert row["incomplete_reason"].startswith("quota")
    _assert_no_total(warehouse, row, row["incomplete_reason"])
    assert google.count("events.get") == 2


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
        "missing_at_google": 0, "gap_reasons_json": "", "explained_json": "",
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
