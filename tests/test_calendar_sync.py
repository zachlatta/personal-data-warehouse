from __future__ import annotations

from datetime import UTC, datetime, timedelta
import base64
import json

from googleapiclient.errors import HttpError
from httplib2 import Response
import pytest

from personal_data_warehouse.calendar_sync import (
    CalendarSyncRunner,
    calendar_api_datetime,
    event_to_row,
    iter_expanded_event_pages,
    iter_event_pages,
    parse_calendar_event_time,
)
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.defs.calendar_sync import calendar_event_sync_every_five_minutes
from personal_data_warehouse.google_auth import google_token_json_from_env


class FakeLogger:
    def __init__(self) -> None:
        self.warnings = []

    def info(self, *args, **kwargs) -> None:
        pass

    def warning(self, message, *args, **kwargs) -> None:
        self.warnings.append(message % args if args else message)


class FakeCalendarRequest:
    def __init__(self, service, response=None, error=None) -> None:
        self._service = service
        self._response = response
        self._error = error

    def execute(self):
        if self._error is not None:
            raise self._error
        return self._response


class FakeCalendarEventsResource:
    def __init__(self, service) -> None:
        self._service = service

    def list(self, **kwargs):
        self._service.list_calls.append(kwargs)
        if self._service.errors:
            return FakeCalendarRequest(self._service, error=self._service.errors.pop(0))
        return FakeCalendarRequest(self._service, response=self._service.responses.pop(0))


class FakeCalendarService:
    def __init__(self, responses, errors=None, calendar_list_pages=None, calendar_list_error=None) -> None:
        self.responses = list(responses)
        self.errors = list(errors or [])
        self.list_calls = []
        self.calendar_list_pages = list(calendar_list_pages or [{}])
        self.calendar_list_error = calendar_list_error
        self.calendar_list_calls = []

    def events(self):
        return FakeCalendarEventsResource(self)

    def calendarList(self):
        return FakeCalendarListResource(self)


class FakeCalendarListResource:
    def __init__(self, service) -> None:
        self._service = service

    def list(self, **kwargs):
        self._service.calendar_list_calls.append(kwargs)
        page = len(self._service.calendar_list_calls) - 1
        return FakeCalendarRequest(
            self._service,
            response=self._service.calendar_list_pages[page],
            error=self._service.calendar_list_error,
        )


class FakeCalendarWarehouse:
    def __init__(self, state=None) -> None:
        self.state = state or {}
        self.events = []
        self.active_recurring_event_ids = []
        self.deleted_event_ids = []
        self.state_rows = []
        self.observations = []
        self.newest_updated_at = None
        self.ensure_calendar_tables_called = False

    def ensure_calendar_tables(self) -> None:
        self.ensure_calendar_tables_called = True

    def load_calendar_sync_state(self):
        return self.state

    def insert_calendar_events(self, rows) -> None:
        self.events.extend(rows)

    def load_active_recurring_calendar_event_ids(self, **kwargs):
        return self.active_recurring_event_ids

    def mark_calendar_events_deleted(self, **kwargs) -> int:
        self.deleted_event_ids.extend(kwargs["event_ids"])
        return len(kwargs["event_ids"])

    def insert_calendar_sync_state(self, **row) -> None:
        self.state_rows.append(row)

    def record_source_upstream_observation(self, **observation) -> None:
        self.observations.append(observation)

    def load_calendar_newest_updated_at(self, *, account, calendar_id):
        landed = [row["updated_at"] for row in self.events if row["updated_at"] > datetime.fromtimestamp(0, tz=UTC)]
        candidates = [value for value in (self.newest_updated_at, *landed) if value is not None]
        return max(candidates) if candidates else None


def test_load_settings_defaults_calendar_accounts_to_gmail_accounts(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")

    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)

    assert settings.calendar_accounts[0].email_address == "zach@example.com"
    assert settings.calendar_accounts[0].calendar_ids == ("primary",)
    assert settings.calendar_accounts[0].discover_own
    assert "https://www.googleapis.com/auth/calendar.readonly" in settings.google_scopes
    assert "https://www.googleapis.com/auth/gmail.readonly" in settings.google_scopes


def test_google_token_json_from_env_accepts_shared_google_token(monkeypatch) -> None:
    token_json = json.dumps({"token": "access-token"})
    encoded_token = base64.b64encode(token_json.encode("utf-8")).decode("ascii")
    monkeypatch.setenv("GOOGLE_ZACH_EXAMPLE_COM_TOKEN_JSON_B64", encoded_token)

    assert google_token_json_from_env("zach@example.com") == token_json


def test_calendar_sync_schedule_runs_every_five_minutes_by_default() -> None:
    assert calendar_event_sync_every_five_minutes.cron_schedule == "*/5 * * * *"
    assert calendar_event_sync_every_five_minutes.default_status.value == "RUNNING"


def test_load_settings_accepts_calendar_specific_accounts_and_ids(monkeypatch) -> None:
    monkeypatch.setenv("CALENDAR_ACCOUNTS", "zach@example.com")
    monkeypatch.setenv("CALENDAR_ZACH_EXAMPLE_COM_CALENDAR_IDS", "primary,team@example.com")
    monkeypatch.setenv("CALENDAR_PAGE_SIZE", "100")
    monkeypatch.setenv("CALENDAR_EXPANDED_SYNC_LOOKBACK_DAYS", "30")
    monkeypatch.setenv("CALENDAR_EXPANDED_SYNC_LOOKAHEAD_DAYS", "60")
    monkeypatch.setenv("CALENDAR_EXPANDED_SYNC_INTERVAL_MINUTES", "120")

    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)

    assert settings.calendar_accounts[0].email_address == "zach@example.com"
    assert settings.calendar_accounts[0].calendar_ids == ("primary", "team@example.com")
    assert not settings.calendar_accounts[0].discover_own
    assert settings.calendar_page_size == 100
    assert settings.calendar_expanded_sync_lookback_days == 30
    assert settings.calendar_expanded_sync_lookahead_days == 60
    assert settings.calendar_expanded_sync_interval_minutes == 120


def test_parse_calendar_event_time_handles_datetime_and_all_day() -> None:
    assert parse_calendar_event_time({"dateTime": "2026-04-23T12:30:00-05:00"}) == datetime(
        2026,
        4,
        23,
        17,
        30,
        tzinfo=UTC,
    )
    assert parse_calendar_event_time({"date": "2026-04-23"}) == datetime(2026, 4, 23, tzinfo=UTC)


def test_event_to_row_preserves_searchable_fields_and_raw_payload() -> None:
    event = {
        "id": "event-1",
        "iCalUID": "uid-1",
        "status": "confirmed",
        "summary": "Board meeting",
        "description": "Discuss roadmap",
        "location": "HQ",
        "creator": {"email": "creator@example.com"},
        "organizer": {"email": "organizer@example.com"},
        "start": {"dateTime": "2026-04-23T12:30:00-05:00"},
        "end": {"dateTime": "2026-04-23T13:00:00-05:00"},
        "attendees": [{"email": "friend@example.com"}],
        "reminders": {"useDefault": True},
        "recurrence": ["RRULE:FREQ=WEEKLY"],
        "updated": "2026-04-23T18:00:00Z",
        "htmlLink": "https://calendar.google.com/event",
    }

    row = event_to_row(
        account="zach@example.com",
        calendar_id="primary",
        event=event,
        synced_at=datetime(2026, 4, 23, 19, tzinfo=UTC),
    )

    assert row["account"] == "zach@example.com"
    assert row["calendar_id"] == "primary"
    assert row["event_id"] == "event-1"
    assert row["summary"] == "Board meeting"
    assert row["start_at"] == datetime(2026, 4, 23, 17, 30, tzinfo=UTC)
    assert row["is_all_day"] == 0
    assert json.loads(row["attendees_json"]) == [{"email": "friend@example.com"}]
    assert json.loads(row["raw_json"])["description"] == "Discuss roadmap"


def test_iter_event_pages_collects_next_sync_token() -> None:
    service = FakeCalendarService(
        [
            {"items": [{"id": "1"}], "nextPageToken": "page-2"},
            {"items": [{"id": "2"}], "nextSyncToken": "sync-token"},
        ]
    )

    pages = list(iter_event_pages(service=service, calendar_id="primary", page_size=50))

    assert pages == [([{"id": "1"}], None), ([{"id": "2"}], "sync-token")]
    assert service.list_calls[0]["calendarId"] == "primary"
    assert service.list_calls[0]["showDeleted"] is True
    assert service.list_calls[1]["pageToken"] == "page-2"


def test_iter_expanded_event_pages_requests_single_events_window() -> None:
    service = FakeCalendarService(
        [
            {"items": [{"id": "1"}], "nextPageToken": "page-2"},
            {"items": [{"id": "2"}]},
        ]
    )

    pages = list(
        iter_expanded_event_pages(
            service=service,
            calendar_id="primary",
            page_size=50,
            time_min=datetime(2026, 4, 1, tzinfo=UTC),
            time_max=datetime(2026, 5, 1, tzinfo=UTC),
        )
    )

    assert pages == [[{"id": "1"}], [{"id": "2"}]]
    assert service.list_calls[0]["singleEvents"] is True
    assert service.list_calls[0]["orderBy"] == "startTime"
    assert service.list_calls[0]["showDeleted"] is True
    assert service.list_calls[0]["timeMin"] == "2026-04-01T00:00:00Z"
    assert service.list_calls[0]["timeMax"] == "2026-05-01T00:00:00Z"
    assert "syncToken" not in service.list_calls[0]
    assert service.list_calls[1]["pageToken"] == "page-2"


def test_runner_full_sync_writes_events_and_state(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    service = FakeCalendarService(
        [
            {"items": [{"id": "event-1", "summary": "Sync"}], "nextSyncToken": "next"},
            {"items": [{"id": "event-1", "summary": "Sync"}]},
        ]
    )
    warehouse = FakeCalendarWarehouse()

    runner = CalendarSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=FakeLogger(),
        service_factory=lambda account: service,
    )
    summaries = runner.sync_all()

    assert warehouse.ensure_calendar_tables_called
    assert summaries[0].sync_type == "full"
    assert summaries[0].events_written == 1
    assert summaries[0].expanded_events_written == 0
    assert summaries[0].deleted_events == 0
    assert warehouse.events[0]["event_id"] == "event-1"
    assert warehouse.state_rows[0]["sync_token"] == "next"
    assert warehouse.state_rows[0]["status"] == "ok"
    assert service.list_calls[1]["singleEvents"] is True


def test_runner_incremental_sync_uses_sync_token_and_counts_cancelled(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    service = FakeCalendarService(
        [
            {"items": [{"id": "event-1", "status": "cancelled"}], "nextSyncToken": "new-token"},
            {"items": []},
        ]
    )
    warehouse = FakeCalendarWarehouse(
        state={
            ("zach@example.com", "primary"): {
                "sync_token": "old-token",
                "last_sync_type": "full",
            }
        }
    )

    runner = CalendarSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=FakeLogger(),
        service_factory=lambda account: service,
    )
    summaries = runner.sync_all()

    assert service.list_calls[0]["syncToken"] == "old-token"
    assert "syncToken" not in service.list_calls[1]
    assert service.list_calls[1]["singleEvents"] is True
    assert summaries[0].sync_type == "partial"
    assert summaries[0].deleted_events == 1
    assert warehouse.events[0]["is_deleted"] == 1
    assert warehouse.state_rows[0]["sync_token"] == "new-token"


def test_runner_records_the_calendars_own_last_modification_before_writing(monkeypatch) -> None:
    """C11: an incremental page with no items still carries the calendar's `updated`."""
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    service = FakeCalendarService(
        [
            {"items": [], "updated": "2026-11-04T15:08:25.345Z", "nextSyncToken": "new-token"},
            {"items": [], "updated": "2026-11-04T15:08:25.345Z"},
        ]
    )
    warehouse = FakeCalendarWarehouse(
        state={("zach@example.com", "primary"): {"sync_token": "old-token", "last_sync_type": "full"}}
    )
    warehouse.newest_updated_at = datetime(2026, 11, 4, 15, 8, 25, tzinfo=UTC)

    CalendarSyncRunner(
        settings=settings, warehouse=warehouse, logger=FakeLogger(), service_factory=lambda account: service
    ).sync_all()

    assert warehouse.observations == [
        {
            "pipeline": "google_calendar",
            "scope": "zach@example.com/primary",
            "upstream_newest_at": datetime(2026, 11, 4, 15, 8, 25, 345000, tzinfo=UTC),
            "upstream_newest_id": "",
            "detail": "events.list top-level updated (partial sync)",
        }
    ]


def test_runner_falls_back_to_full_sync_when_sync_token_is_stale(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    stale_token_error = HttpError(Response({"status": "410"}), b"sync token expired")
    service = FakeCalendarService(
        responses=[
            {"items": [{"id": "event-1"}], "nextSyncToken": "fresh-token"},
            {"items": []},
        ],
        errors=[stale_token_error],
    )
    warehouse = FakeCalendarWarehouse(
        state={
            ("zach@example.com", "primary"): {
                "sync_token": "stale-token",
                "last_sync_type": "partial",
            }
        }
    )

    logger = FakeLogger()
    now = datetime(2026, 11, 27, 3, tzinfo=UTC)
    runner = CalendarSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logger,
        service_factory=lambda account: service,
        now=lambda: now,
    )
    summaries = runner.sync_all()

    assert summaries[0].sync_type == "full"
    assert "syncToken" not in service.list_calls[1]
    assert service.list_calls[2]["singleEvents"] is True
    state = warehouse.state_rows[0]
    assert state["sync_token"] == "fresh-token"
    # The resync is an alert, not only a log line: /pipelines reads `resynced`
    # as attention, with the reason as the pipeline's banner.
    assert state["status"] == "resynced"
    assert "HTTP 410" in state["error"]
    assert state["resynced_at"] == now
    assert any("HTTP 410" in warning for warning in logger.warnings)


def test_runner_expanded_sync_writes_recurring_instances_and_deletes_stale(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    service = FakeCalendarService(
        [
            {"items": [], "nextSyncToken": "new-token"},
            {
                "items": [
                    {
                        "id": "series-1_20260402T130000Z",
                        "recurringEventId": "series-1",
                        "status": "confirmed",
                        "summary": "Example / Hack Club Quarterly Check-In",
                        "start": {"dateTime": "2026-04-02T09:00:00-04:00"},
                        "end": {"dateTime": "2026-04-02T10:00:00-04:00"},
                    }
                ]
            },
        ]
    )
    warehouse = FakeCalendarWarehouse(
        state={
            ("zach@example.com", "primary"): {
                "sync_token": "old-token",
                "last_sync_type": "partial",
            }
        }
    )
    warehouse.active_recurring_event_ids = [
        "series-1_20260402T130000Z",
        "series-1_20260702T130000Z",
    ]

    runner = CalendarSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=FakeLogger(),
        service_factory=lambda account: service,
        now=lambda: datetime(2026, 4, 29, tzinfo=UTC),
    )
    summaries = runner.sync_all()

    assert warehouse.events[0]["event_id"] == "series-1_20260402T130000Z"
    assert warehouse.events[0]["recurring_event_id"] == "series-1"
    assert warehouse.deleted_event_ids == ["series-1_20260702T130000Z"]
    assert summaries[0].events_written == 2
    assert summaries[0].deleted_events == 1
    assert summaries[0].expanded_events_written == 2
    assert summaries[0].expanded_deleted_events == 1
    assert summaries[0].expanded_window_start == datetime(2025, 4, 29, tzinfo=UTC)
    assert summaries[0].expanded_window_end == datetime(2027, 4, 29, tzinfo=UTC)


def test_runner_skips_expanded_sync_when_recent(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    service = FakeCalendarService(
        [
            {"items": [{"id": "event-1", "status": "confirmed"}], "nextSyncToken": "new-token"},
        ]
    )
    warehouse = FakeCalendarWarehouse(
        state={
            ("zach@example.com", "primary"): {
                "sync_token": "old-token",
                "last_sync_type": "partial",
                "expanded_synced_at": datetime(2026, 4, 29, 12, 30, tzinfo=UTC),
            }
        }
    )

    runner = CalendarSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=FakeLogger(),
        service_factory=lambda account: service,
        now=lambda: datetime(2026, 4, 29, 13, 0, tzinfo=UTC),
    )
    summaries = runner.sync_all()

    assert len(service.list_calls) == 1
    assert summaries[0].events_written == 1
    assert summaries[0].expanded_events_written == 0
    assert warehouse.state_rows[0]["expanded_synced_at"] == datetime(2026, 4, 29, 12, 30, tzinfo=UTC)


def test_runner_forces_expanded_sync_on_recurring_change(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    service = FakeCalendarService(
        [
            {
                "items": [
                    {
                        "id": "series-1",
                        "status": "confirmed",
                        "recurrence": ["RRULE:FREQ=MONTHLY"],
                    }
                ],
                "nextSyncToken": "new-token",
            },
            {
                "items": [
                    {
                        "id": "series-1_20260402T130000Z",
                        "recurringEventId": "series-1",
                        "status": "confirmed",
                    }
                ]
            },
        ]
    )
    warehouse = FakeCalendarWarehouse(
        state={
            ("zach@example.com", "primary"): {
                "sync_token": "old-token",
                "last_sync_type": "partial",
                "expanded_synced_at": datetime(2026, 4, 29, 12, 30, tzinfo=UTC),
            }
        }
    )

    runner = CalendarSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=FakeLogger(),
        service_factory=lambda account: service,
        now=lambda: datetime(2026, 4, 29, 13, 0, tzinfo=UTC),
    )
    summaries = runner.sync_all()

    assert len(service.list_calls) == 2
    assert service.list_calls[1]["singleEvents"] is True
    assert summaries[0].recurring_changes_seen is True
    assert summaries[0].expanded_events_written == 1
    assert warehouse.state_rows[0]["expanded_synced_at"] == datetime(2026, 4, 29, 13, 0, tzinfo=UTC)


def test_runner_forces_expanded_sync_on_cancelled_event(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    service = FakeCalendarService(
        [
            {
                "items": [{"id": "maybe-series-1", "status": "cancelled"}],
                "nextSyncToken": "new-token",
            },
            {"items": []},
        ]
    )
    warehouse = FakeCalendarWarehouse(
        state={
            ("zach@example.com", "primary"): {
                "sync_token": "old-token",
                "last_sync_type": "partial",
                "expanded_synced_at": datetime(2026, 4, 29, 12, 30, tzinfo=UTC),
            }
        }
    )

    runner = CalendarSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=FakeLogger(),
        service_factory=lambda account: service,
        now=lambda: datetime(2026, 4, 29, 13, 0, tzinfo=UTC),
    )
    summaries = runner.sync_all()

    assert len(service.list_calls) == 2
    assert service.list_calls[1]["singleEvents"] is True
    assert summaries[0].recurring_changes_seen is True


def test_calendar_api_datetime_normalizes_utc() -> None:
    assert calendar_api_datetime(datetime(2026, 4, 2, 9)) == "2026-04-02T09:00:00Z"


def _partial_state(**extra):
    return {("zach@example.com", "primary"): {"sync_token": "old-token", "last_sync_type": "partial", **extra}}


def test_a_calendar_stamp_with_no_event_behind_it_reports_the_newest_landed_event(monkeypatch) -> None:
    """The calendar's top-level `updated` can move with no event changing.

    Measured 2026-11-29 on a personal calendar: the stamp read 11-29 17:31Z
    while both the sync token and a plain events.list(updatedMin=...) listed
    nothing modified after 11-27 02:25Z, the newest event PDW held. The
    detector read `failing` for two days over a calendar PDW held in full.
    """
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    landed = datetime(2026, 11, 27, 2, 25, 47, 344000, tzinfo=UTC)
    service = FakeCalendarService(
        [
            {"items": [], "updated": "2026-11-29T17:31:29.136Z", "nextSyncToken": "old-token"},
            # updatedMin is inclusive: Google lists PDW's newest event itself.
            {"items": [{"id": "e1", "status": "cancelled", "updated": "2026-11-27T02:25:47.344Z"}],
             "updated": "2026-11-29T17:31:29.136Z"},
        ]
    )
    warehouse = FakeCalendarWarehouse(state=_partial_state(expanded_synced_at=datetime(2026, 11, 29, 17, tzinfo=UTC)))
    warehouse.newest_updated_at = landed

    summaries = CalendarSyncRunner(
        settings=settings, warehouse=warehouse, logger=FakeLogger(), service_factory=lambda account: service,
        now=lambda: datetime(2026, 11, 29, 17, 35, tzinfo=UTC),
    ).sync_all()

    verify = service.list_calls[1]
    assert verify["updatedMin"] == "2026-11-27T02:25:47.344000Z"
    assert verify["showDeleted"] is True
    assert "syncToken" not in verify
    assert len(service.list_calls) == 2
    assert summaries[0].sync_type == "partial"
    assert warehouse.state_rows[0]["status"] == "ok"
    # The only row stored: the raw stamp, two days ahead, never was.
    [newest] = warehouse.observations
    assert newest["upstream_newest_at"] == landed
    assert "no event modified after" in newest["detail"]


def test_a_sync_token_that_skipped_a_change_triggers_a_full_resync_with_an_alert(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    now = datetime(2026, 11, 29, 17, 35, tzinfo=UTC)
    service = FakeCalendarService(
        [
            # The token answers "nothing changed" ...
            {"items": [], "updated": "2026-11-29T17:31:29.136Z", "nextSyncToken": "old-token"},
            # ... while Google holds an event modified after PDW's newest.
            {"items": [{"id": "e2", "summary": "Dinner", "updated": "2026-11-29T17:31:29.000Z"}]},
            # The full resync, then the forced expanded-instance pass.
            {"items": [{"id": "e2", "summary": "Dinner", "updated": "2026-11-29T17:31:29.000Z"}],
             "updated": "2026-11-29T17:31:29.136Z", "nextSyncToken": "fresh-token"},
            {"items": []},
        ]
    )
    warehouse = FakeCalendarWarehouse(state=_partial_state())
    warehouse.newest_updated_at = datetime(2026, 11, 27, 2, 25, 47, tzinfo=UTC)
    logger = FakeLogger()

    summaries = CalendarSyncRunner(
        settings=settings, warehouse=warehouse, logger=logger, service_factory=lambda account: service,
        now=lambda: now,
    ).sync_all()

    full = service.list_calls[2]
    assert "syncToken" not in full and "updatedMin" not in full
    assert service.list_calls[3]["singleEvents"] is True
    assert summaries[0].sync_type == "full"
    assert [row["event_id"] for row in warehouse.events] == ["e2"]
    state = warehouse.state_rows[0]
    assert (state["sync_token"], state["status"], state["resynced_at"]) == ("fresh-token", "resynced", now)
    assert "skipped 1 changed event" in state["error"]
    assert any("skipped 1 changed event" in warning for warning in logger.warnings)
    # The detector saw the miss before the resync landed it, and one sync is one observation.
    assert [o["upstream_newest_at"] for o in warehouse.observations] == [
        datetime(2026, 11, 29, 17, 31, 29, tzinfo=UTC)
    ]


def test_a_resync_alert_stays_on_the_pipeline_for_a_day_then_clears(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    resynced_at = datetime(2026, 11, 27, 3, tzinfo=UTC)
    reason = "full resync at 2026-11-27T03:00:00+00:00: sync token rejected by Google (HTTP 410 Gone)"
    def run(at):
        state = _partial_state(status="resynced", error=reason, resynced_at=resynced_at,
                               expanded_synced_at=at - timedelta(minutes=5))
        warehouse = FakeCalendarWarehouse(state=state)
        service = FakeCalendarService([{"items": [], "nextSyncToken": "old-token"}])
        CalendarSyncRunner(
            settings=settings, warehouse=warehouse, logger=FakeLogger(), service_factory=lambda account: service,
            now=lambda: at,
        ).sync_all()
        return warehouse.state_rows[0]

    within = run(resynced_at + timedelta(hours=23))
    assert (within["status"], within["error"], within["resynced_at"]) == ("resynced", reason, resynced_at)
    after = run(resynced_at + timedelta(hours=25))
    assert (after["status"], after["error"], after["resynced_at"]) == ("ok", "", resynced_at)


def test_a_failed_run_keeps_the_last_resync_time(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    resynced_at = datetime(2026, 11, 27, 3, tzinfo=UTC)
    warehouse = FakeCalendarWarehouse(state=_partial_state(resynced_at=resynced_at))
    service = FakeCalendarService([], errors=[HttpError(Response({"status": "403"}), b"forbidden")])

    with pytest.raises(RuntimeError):
        CalendarSyncRunner(
            settings=settings, warehouse=warehouse, logger=FakeLogger(), service_factory=lambda account: service,
        ).sync_all()

    assert warehouse.state_rows[0]["status"] == "failed"
    assert warehouse.state_rows[0]["resynced_at"] == resynced_at


def test_an_event_edited_after_the_token_answered_is_not_a_skip(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    service = FakeCalendarService(
        [
            {"items": [], "updated": "2026-11-29T17:31:29.136Z", "nextSyncToken": "old-token"},
            # Edited a moment after the incremental response was stamped.
            {"items": [{"id": "e2", "updated": "2026-11-29T17:31:30.000Z"}]},
        ]
    )
    warehouse = FakeCalendarWarehouse(state=_partial_state(expanded_synced_at=datetime(2026, 11, 29, 17, tzinfo=UTC)))
    warehouse.newest_updated_at = datetime(2026, 11, 27, 2, 25, 47, tzinfo=UTC)

    summaries = CalendarSyncRunner(
        settings=settings, warehouse=warehouse, logger=FakeLogger(), service_factory=lambda account: service,
        now=lambda: datetime(2026, 11, 29, 17, 35, tzinfo=UTC),
    ).sync_all()

    assert summaries[0].sync_type == "partial"
    assert warehouse.state_rows[0]["status"] == "ok"
    assert len(service.list_calls) == 2
    # The detector still sees it as not landed yet; the next run lands it.
    [observation] = warehouse.observations
    assert observation["upstream_newest_at"] == datetime(2026, 11, 29, 17, 31, 30, tzinfo=UTC)


def _sync_with_calendar_list(monkeypatch, service, warehouse, *, calendar_ids: str = ""):
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    if calendar_ids:
        monkeypatch.setenv("CALENDAR_ZACH_EXAMPLE_COM_CALENDAR_IDS", calendar_ids)
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    return CalendarSyncRunner(
        settings=settings, warehouse=warehouse, logger=FakeLogger(), service_factory=lambda account: service,
        now=lambda: datetime(2026, 11, 29, 17, 35, tzinfo=UTC),
    ).sync_all()


def _empty_sync(calendars: int) -> list[dict]:
    """One events page and one expanded-instance page per calendar."""
    return [{"items": [], "nextSyncToken": "token"}, {"items": []}] * calendars


_CALENDAR_LIST_PAGES = [
    {
        "items": [
            {"id": "zach@example.com", "primary": True, "accessRole": "owner"},
            {"id": "hidden@group.example.com", "accessRole": "owner", "hidden": True, "dataOwner": "zach@example.com"},
            {"id": "team@group.example.com", "accessRole": "owner", "dataOwner": "colleague@example.com"},
        ],
        "nextPageToken": "page-2",
    },
    {
        "items": [
            {"id": "home@group.example.com", "accessRole": "owner", "dataOwner": "Zach@example.com"},
            {"id": "feed@import.example.com", "accessRole": "reader"},
        ]
    },
]


def test_runner_syncs_every_calendar_the_account_owns_and_no_shared_one(monkeypatch) -> None:
    service = FakeCalendarService(_empty_sync(3), calendar_list_pages=_CALENDAR_LIST_PAGES)

    summaries = _sync_with_calendar_list(monkeypatch, service, FakeCalendarWarehouse())

    assert [s.calendar_id for s in summaries] == ["primary", "hidden@group.example.com", "home@group.example.com"]
    assert all(call["showHidden"] is True for call in service.calendar_list_calls)
    assert service.calendar_list_calls[1]["pageToken"] == "page-2"


def test_an_explicit_calendar_list_is_the_whole_selection(monkeypatch) -> None:
    service = FakeCalendarService(_empty_sync(1), calendar_list_pages=_CALENDAR_LIST_PAGES)

    summaries = _sync_with_calendar_list(monkeypatch, service, FakeCalendarWarehouse(), calendar_ids="primary")

    assert [s.calendar_id for s in summaries] == ["primary"]
    assert service.calendar_list_calls == []


def test_a_refused_calendar_list_still_syncs_the_known_calendars_and_fails_the_run(monkeypatch) -> None:
    service = FakeCalendarService(_empty_sync(2), calendar_list_error=RuntimeError("list refused"))
    warehouse = FakeCalendarWarehouse(
        state={
            ("zach@example.com", "home@group.example.com"): {"last_sync_type": "full"},
            ("other@example.com", "elsewhere@group.example.com"): {"last_sync_type": "full"},
        }
    )

    with pytest.raises(RuntimeError, match="zach@example.com calendar list: list refused"):
        _sync_with_calendar_list(monkeypatch, service, warehouse)

    assert [(row["calendar_id"], row["status"]) for row in warehouse.state_rows] == [
        ("primary", "ok"),
        ("home@group.example.com", "ok"),
    ]


def test_an_empty_calendar_reports_nothing_to_land(monkeypatch) -> None:
    """An empty calendar still carries an `updated` stamp; read as a missing event it fails C11 for good."""
    empty = {"items": [], "updated": "2026-11-29T17:31:29.136Z", "nextSyncToken": "token"}
    service = FakeCalendarService([empty, empty, {"items": []}])
    warehouse = FakeCalendarWarehouse()

    [summary] = _sync_with_calendar_list(monkeypatch, service, warehouse)

    assert summary.resync_reason == ""
    [observation] = warehouse.observations
    assert observation["upstream_newest_at"] is None
    assert "the calendar is empty" in observation["detail"]


def test_a_calendar_quiet_for_too_long_is_checked_with_a_plain_listing(monkeypatch) -> None:
    """Google answers 410 to an updatedMin far in the past; the check must not fail the calendar."""
    old = {"id": "e1", "summary": "Old plan", "updated": "2020-01-01T00:00:00.000Z"}
    stamped = {"updated": "2026-11-29T17:31:29.136Z"}
    refused = HttpError(Response({"status": "410"}), b"updatedMinTooLongAgo")

    class QuietCalendarEvents(FakeCalendarEventsResource):
        def list(self, **kwargs):
            if "updatedMin" in kwargs:
                self._service.list_calls.append(kwargs)
                return FakeCalendarRequest(self._service, error=refused)
            return super().list(**kwargs)

    service = FakeCalendarService(
        [{"items": [old], "nextSyncToken": "token", **stamped}, {"items": [old], **stamped}, {"items": []}]
    )
    service.events = lambda: QuietCalendarEvents(service)
    warehouse = FakeCalendarWarehouse()
    # PDW already holds the event, so the check asks updatedMin and is refused.
    warehouse.newest_updated_at = datetime(2020, 1, 1, tzinfo=UTC)

    [summary] = _sync_with_calendar_list(monkeypatch, service, warehouse)

    assert summary.resync_reason == ""
    assert "updatedMin" not in service.list_calls[2] and "syncToken" not in service.list_calls[2]
    assert warehouse.observations[-1]["upstream_newest_at"] == datetime(2020, 1, 1, tzinfo=UTC)


_STAMPED = {"updated": "2026-11-29T17:31:29.136Z", "nextSyncToken": "new-token"}
_CHANGED = {"id": "e2", "summary": "Dinner", "updated": "2026-11-29T17:31:29.000Z"}


def _held_calendar() -> FakeCalendarWarehouse:
    warehouse = FakeCalendarWarehouse(state=_partial_state(expanded_synced_at=datetime(2026, 11, 29, 17, tzinfo=UTC)))
    warehouse.newest_updated_at = datetime(2026, 11, 27, 2, 25, 47, tzinfo=UTC)
    return warehouse


def test_a_changed_event_is_observed_once_before_it_is_written(monkeypatch) -> None:
    service = FakeCalendarService([{"items": [_CHANGED], **_STAMPED}, {"items": [_CHANGED]}])
    warehouse = _held_calendar()
    order = []
    record, insert = warehouse.record_source_upstream_observation, warehouse.insert_calendar_events
    warehouse.record_source_upstream_observation = lambda **row: (order.append("observe"), record(**row))
    warehouse.insert_calendar_events = lambda rows: (order.append("write"), insert(rows))

    [summary] = _sync_with_calendar_list(monkeypatch, service, warehouse, calendar_ids="primary")

    assert order == ["observe", "write"]
    [observation] = warehouse.observations
    assert observation["upstream_newest_at"] == datetime(2026, 11, 29, 17, 31, 29, tzinfo=UTC)
    # The token brought the event, so it skipped nothing.
    assert (summary.sync_type, summary.resync_reason) == ("partial", "")


def test_a_sync_that_dies_before_the_write_leaves_the_missing_event_on_record(monkeypatch) -> None:
    service = FakeCalendarService([{"items": [_CHANGED], **_STAMPED}, {"items": [_CHANGED]}])
    warehouse = _held_calendar()

    def die(rows) -> None:
        raise KeyboardInterrupt  # not an Exception: nothing in the sync may tidy up after it

    warehouse.insert_calendar_events = die
    with pytest.raises(KeyboardInterrupt):
        _sync_with_calendar_list(monkeypatch, service, warehouse, calendar_ids="primary")

    [observation] = warehouse.observations
    assert observation["upstream_newest_at"] == datetime(2026, 11, 29, 17, 31, 29, tzinfo=UTC)
    assert warehouse.events == []


@pytest.mark.parametrize("sync_token", ["old-token", ""])
def test_a_failed_check_stores_no_observation_and_fails_the_run_after_writing(monkeypatch, sync_token) -> None:
    refused = HttpError(Response({"status": "403"}), b"forbidden")

    class RefusedCheck(FakeCalendarEventsResource):
        def list(self, **kwargs):
            if "updatedMin" in kwargs:
                return FakeCalendarRequest(self._service, error=refused)
            return super().list(**kwargs)

    service = FakeCalendarService([{"items": [_CHANGED], **_STAMPED}])
    service.events = lambda: RefusedCheck(service)
    warehouse = _held_calendar()
    warehouse.state[("zach@example.com", "primary")]["sync_token"] = sync_token

    with pytest.raises(RuntimeError, match="could not check for missing events"):
        _sync_with_calendar_list(monkeypatch, service, warehouse, calendar_ids="primary")

    assert warehouse.observations == []
    # The events still land, and the token does not move past an unchecked answer.
    assert [row["event_id"] for row in warehouse.events] == ["e2"]
    assert (warehouse.state_rows[0]["status"], warehouse.state_rows[0]["sync_token"]) == ("failed", sync_token)


def test_a_token_rejected_on_a_later_page_still_stores_one_observation(monkeypatch) -> None:
    """Page one was already observed when Google rejects the token: the resync adds no second row."""
    gone = HttpError(Response({"status": "410"}), b"sync token expired")

    class RejectedOnPageTwo(FakeCalendarEventsResource):
        def list(self, **kwargs):
            if "syncToken" in kwargs and "pageToken" in kwargs:
                return FakeCalendarRequest(self._service, error=gone)
            return super().list(**kwargs)

    service = FakeCalendarService(
        [
            {"items": [_CHANGED], "updated": _STAMPED["updated"], "nextPageToken": "page-2"},
            {"items": [_CHANGED]},  # the check
            {"items": [_CHANGED], "updated": "2026-11-29T18:00:00.000Z", "nextSyncToken": "fresh-token"},
            {"items": []},  # the expanded instances; a second check would take this one
        ]
    )
    service.events = lambda: RejectedOnPageTwo(service)
    warehouse = _held_calendar()

    [summary] = _sync_with_calendar_list(monkeypatch, service, warehouse, calendar_ids="primary")

    assert summary.sync_type == "full"
    assert "HTTP 410" in summary.resync_reason
    [observation] = warehouse.observations
    assert observation["upstream_newest_at"] == datetime(2026, 11, 29, 17, 31, 29, tzinfo=UTC)


def test_a_reused_runner_observes_again_on_its_next_sync(monkeypatch) -> None:
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.com")
    monkeypatch.setenv("CALENDAR_ZACH_EXAMPLE_COM_CALENDAR_IDS", "primary")
    settings = load_settings(require_postgres=False, require_gmail=False, require_calendar=True)
    unchanged = {"items": [], "updated": "2026-11-27T02:25:47.000Z", "nextSyncToken": "old-token"}
    service = FakeCalendarService([unchanged, unchanged])
    warehouse = _held_calendar()
    runner = CalendarSyncRunner(
        settings=settings, warehouse=warehouse, logger=FakeLogger(), service_factory=lambda account: service,
        now=lambda: datetime(2026, 11, 29, 17, 35, tzinfo=UTC),
    )
    runner.sync_all()
    runner.sync_all()
    assert len(warehouse.observations) == 2
