from __future__ import annotations

import re
from unittest.mock import MagicMock

import pytest

from personal_data_warehouse import calendar_mutations
from personal_data_warehouse.calendar_mutations import (
    CALENDAR_CREATE_EVENT_OPERATION,
    CALENDAR_DELETE_EVENT_OPERATION,
    CALENDAR_UPDATE_EVENT_OPERATION,
    CalendarMutationExecutor,
    calendar_mutation_failure_status,
)
from tests.google_lost_reply import (
    ACCOUNT,
    LOSSES,
    MUTATION_ID,
    Writes,
    answer,
    google_loopback,
    http_error,
    run_until_settled,
)


class FakeRequest:
    def __init__(self, response=None, error: Exception | None = None) -> None:
        self._response = response if response is not None else {}
        self._error = error

    def execute(self):
        if self._error is not None:
            raise self._error
        return self._response


class FakeEventsResource:
    def __init__(self, service) -> None:
        self.service = service

    def insert(self, **kwargs):
        self.service.insert_calls.append(kwargs)
        body = dict(kwargs.get("body") or {})
        body.setdefault("id", "event-new-1")
        body.setdefault("etag", '"created-etag"')
        body.setdefault("htmlLink", "https://calendar.google.com/event?eid=event-new-1")
        return FakeRequest(body)

    def get(self, **kwargs):
        self.service.get_calls.append(kwargs)
        event_id = kwargs["eventId"]
        if event_id not in self.service.events_by_id:
            raise KeyError(f"unknown event {event_id}")
        return FakeRequest(dict(self.service.events_by_id[event_id]))

    def patch(self, **kwargs):
        self.service.patch_calls.append(kwargs)
        event_id = kwargs["eventId"]
        existing = dict(self.service.events_by_id.get(event_id, {}))
        existing.update(kwargs.get("body") or {})
        existing["etag"] = '"updated-etag"'
        existing["id"] = event_id
        self.service.events_by_id[event_id] = existing
        return FakeRequest(existing)

    def delete(self, **kwargs):
        self.service.delete_calls.append(kwargs)
        return FakeRequest("")


class FakeCalendarService:
    def __init__(self, events: dict[str, dict] | None = None) -> None:
        self.events_by_id = dict(events or {})
        self.insert_calls: list[dict] = []
        self.get_calls: list[dict] = []
        self.patch_calls: list[dict] = []
        self.delete_calls: list[dict] = []

    def events(self):
        return FakeEventsResource(self)


def _executor(service: FakeCalendarService) -> CalendarMutationExecutor:
    return CalendarMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )


def test_create_event_executor_inserts_event_with_attendees(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService()
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_CREATE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "calendar_id": "primary",
                "send_updates": "all",
                "event": {
                    "summary": "PDW calendar mutation test",
                    "description": "Created by automated test",
                    "start": {"dateTime": "2030-01-01T10:00:00", "timeZone": "America/Los_Angeles"},
                    "end": {"dateTime": "2030-01-01T10:30:00", "timeZone": "America/Los_Angeles"},
                    "attendees": [
                        {"email": "one@example.test"},
                        {"email": "two@example.test"},
                    ],
                },
            },
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["event_id"] == "event-new-1"
    assert result.result_json["etag"] == '"created-etag"'
    assert result.result_json["html_link"] == "https://calendar.google.com/event?eid=event-new-1"
    assert len(service.insert_calls) == 1
    call = service.insert_calls[0]
    assert call["calendarId"] == "primary"
    assert call["sendUpdates"] == "all"
    body = call["body"]
    assert body["summary"] == "PDW calendar mutation test"
    assert body["start"] == {"dateTime": "2030-01-01T10:00:00", "timeZone": "America/Los_Angeles"}
    assert body["attendees"] == [
        {"email": "one@example.test"},
        {"email": "two@example.test"},
    ]


def test_create_event_executor_supports_recurrence(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService()
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_CREATE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "calendar_id": "primary",
                "event": {
                    "summary": "Weekly sync",
                    "start": {"dateTime": "2030-01-01T10:00:00", "timeZone": "UTC"},
                    "end": {"dateTime": "2030-01-01T10:30:00", "timeZone": "UTC"},
                    "recurrence": ["RRULE:FREQ=WEEKLY;COUNT=4"],
                },
            },
        }
    )

    assert result.status == "succeeded"
    assert service.insert_calls[0]["body"]["recurrence"] == ["RRULE:FREQ=WEEKLY;COUNT=4"]


def test_update_event_executor_patches_only_changed_fields(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService(
        events={
            "event-abc": {
                "id": "event-abc",
                "etag": '"current-etag"',
                "summary": "Old summary",
                "start": {"dateTime": "2030-01-01T10:00:00Z"},
                "end": {"dateTime": "2030-01-01T10:30:00Z"},
            }
        }
    )
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_UPDATE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "calendar_id": "primary",
                "event_id": "event-abc",
                "expected_etag": '"current-etag"',
                "send_updates": "all",
                "patch": {"summary": "New summary"},
            },
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["event_id"] == "event-abc"
    assert result.result_json["etag"] == '"updated-etag"'
    assert service.get_calls == [{"calendarId": "primary", "eventId": "event-abc"}]
    patch_call = service.patch_calls[0]
    assert patch_call["calendarId"] == "primary"
    assert patch_call["eventId"] == "event-abc"
    assert patch_call["sendUpdates"] == "all"
    assert patch_call["body"] == {"summary": "New summary"}


def test_update_event_executor_blocks_stale_etag(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService(
        events={"event-abc": {"id": "event-abc", "etag": '"current-etag"'}}
    )
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_UPDATE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "calendar_id": "primary",
                "event_id": "event-abc",
                "expected_etag": '"stale-etag"',
                "patch": {"summary": "New"},
            },
        }
    )

    assert result.status == "failed_terminal"
    assert "changed since proposal" in result.error
    assert service.patch_calls == []


def test_delete_event_executor_deletes_with_expected_etag(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService(
        events={"event-abc": {"id": "event-abc", "etag": '"current-etag"'}}
    )
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_DELETE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "calendar_id": "primary",
                "event_id": "event-abc",
                "expected_etag": '"current-etag"',
                "send_updates": "all",
            },
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["event_id"] == "event-abc"
    assert service.delete_calls == [
        {"calendarId": "primary", "eventId": "event-abc", "sendUpdates": "all"}
    ]


def test_delete_event_executor_blocks_stale_etag(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService(
        events={"event-abc": {"id": "event-abc", "etag": '"current-etag"'}}
    )
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_DELETE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "calendar_id": "primary",
                "event_id": "event-abc",
                "expected_etag": '"stale-etag"',
            },
        }
    )

    assert result.status == "failed_terminal"
    assert "changed since proposal" in result.error
    assert service.delete_calls == []


def test_executor_rejects_unsupported_operation() -> None:
    service = FakeCalendarService()
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": "calendar.unsupported",
            "account": "zach@example.test",
            "payload_json": {},
        }
    )

    assert result.status == "failed_terminal"
    assert "unsupported" in result.error


def test_calendar_mutation_failure_status_maps_network_to_retryable() -> None:
    assert calendar_mutation_failure_status(ConnectionError("down")) == "failed_retryable"


def test_create_event_executor_accepts_external_only_send_updates(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService()
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_CREATE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "calendar_id": "primary",
                "send_updates": "externalOnly",
                "event": {
                    "summary": "External",
                    "start": {"dateTime": "2030-01-01T10:00:00", "timeZone": "UTC"},
                    "end": {"dateTime": "2030-01-01T10:30:00", "timeZone": "UTC"},
                },
            },
        }
    )

    assert result.status == "succeeded"
    assert service.insert_calls[0]["sendUpdates"] == "externalOnly"


def test_create_event_executor_rejects_invalid_send_updates(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService()
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_CREATE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "calendar_id": "primary",
                "send_updates": "yes-please",
                "event": {
                    "summary": "X",
                    "start": {"dateTime": "2030-01-01T10:00:00", "timeZone": "UTC"},
                    "end": {"dateTime": "2030-01-01T10:30:00", "timeZone": "UTC"},
                },
            },
        }
    )

    assert result.status == "failed_terminal"
    assert "send_updates" in result.error
    assert service.insert_calls == []


def test_update_event_executor_rejects_missing_event_id(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService()
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_UPDATE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {"calendar_id": "primary", "patch": {"summary": "x"}},
        }
    )

    assert result.status == "failed_terminal"
    assert "event_id" in result.error


def test_delete_event_executor_rejects_missing_event_id(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService()
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_DELETE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {"calendar_id": "primary"},
        }
    )

    assert result.status == "failed_terminal"
    assert "event_id" in result.error


def test_create_event_executor_rejects_empty_event_body(monkeypatch) -> None:
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    service = FakeCalendarService()
    executor = _executor(service)

    result = executor.execute(
        {
            "provider": "google_calendar",
            "operation": CALENDAR_CREATE_EVENT_OPERATION,
            "account": "zach@example.test",
            "payload_json": {"calendar_id": "primary", "event": {}},
        }
    )

    assert result.status == "failed_terminal"
    assert "event" in result.error
    assert service.insert_calls == []


def test_calendar_mutation_failure_status_maps_missing_oauth_to_blocked() -> None:
    err = RuntimeError("OAuth token for zach@example.test cannot be refreshed")
    assert calendar_mutation_failure_status(err) == "blocked_missing_credentials"


def test_calendar_mutation_failure_status_treats_refresh_error_as_blocked() -> None:
    from google.auth.exceptions import RefreshError

    err = RefreshError("invalid_scope: Bad Request", {"error": "invalid_scope"})
    assert calendar_mutation_failure_status(err) == "blocked_missing_credentials"


# --- one approval, one event and one round of guest emails, also when Google's answer is lost ---

GUESTS = [{"email": "guest@example.com"}]
EVENT = {
    "summary": "Example",
    "start": {"dateTime": "2030-01-01T10:00:00", "timeZone": "America/New_York"},
    "end": {"dateTime": "2030-01-01T10:30:00", "timeZone": "America/New_York"},
    "attendees": GUESTS,
}
BEFORE = {"id": "event-1", "etag": '"before"', "summary": "Old", "attendees": GUESTS}


def _calendar_mutation(operation: str, **payload) -> dict:
    if operation == CALENDAR_CREATE_EVENT_OPERATION:
        payload = {"event": EVENT, **payload}
    else:
        payload = {"event_id": "event-1", "expected_etag": '"before"', **payload}
    return {
        "id": MUTATION_ID,
        "provider": "google_calendar",
        "operation": operation,
        "account": ACCOUNT,
        "payload_json": payload,
    }


def _lossy_calendar(method: str, *answers, reads):
    """`reads` answers events.get in order; the last one repeats."""
    service = MagicMock()
    events = service.events.return_value
    writes = Writes(*answers)
    getattr(events, method).side_effect = writes
    left = list(reads)
    events.get.side_effect = answer(lambda **kwargs: left.pop(0) if len(left) > 1 else left[0])
    return service, writes


@pytest.mark.parametrize("loss", LOSSES)
def test_event_found_after_a_lost_reply_succeeded_and_is_never_repeated(monkeypatch, loss) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_calendar("insert", loss(), reads=[{"id": "landed", "etag": '"1"', "htmlLink": "link"}])
    result = run_until_settled(_executor(service), _calendar_mutation(CALENDAR_CREATE_EVENT_OPERATION))
    assert len(writes.calls) == 1
    assert result.status == "succeeded", result.error
    assert (result.result_json["event_id"], result.result_json["etag"]) == ("landed", '"1"')
    event_id = writes.calls[0]["body"]["id"]
    assert re.fullmatch(r"[a-v0-9]{5,1024}", event_id)
    assert service.events.return_value.get.call_args.kwargs == {"calendarId": "primary", "eventId": event_id}


@pytest.mark.parametrize(
    "send_updates,attendees,words",
    [("all", GUESTS, "may have been sent"), ("none", GUESTS, "may have applied"), ("all", [], "may have applied")],
)
@pytest.mark.parametrize("miss", [404, 503])
@pytest.mark.parametrize("loss", LOSSES)
def test_event_not_found_after_a_lost_reply_ends_for_a_person(
    monkeypatch, loss, miss, send_updates, attendees, words
) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_calendar("insert", loss(), reads=[http_error(miss)])
    mutation = _calendar_mutation(
        CALENDAR_CREATE_EVENT_OPERATION, send_updates=send_updates, event={**EVENT, "attendees": attendees}
    )
    result = run_until_settled(_executor(service), mutation)
    assert len(writes.calls) == 1
    assert result.status == "failed_terminal"
    assert words in result.error
    assert result.outcome_unknown


def test_event_id_is_the_mutations_own() -> None:
    def written(mutation_id: str) -> str:
        service, writes = _lossy_calendar("insert", {"id": "x"}, reads=[{}])
        _executor(service).execute({**_calendar_mutation(CALENDAR_CREATE_EVENT_OPERATION), "id": mutation_id})
        return writes.calls[0]["body"]["id"]

    assert written("mutation-a") == written("mutation-a") != written("mutation-b")


@pytest.mark.parametrize("read", [{"id": "landed", "etag": '"1"'}, ConnectionResetError()], ids=["read", "read-fails"])
def test_event_that_already_exists_is_done(monkeypatch, read) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_calendar("insert", http_error(409), reads=[read])
    result = run_until_settled(_executor(service), _calendar_mutation(CALENDAR_CREATE_EVENT_OPERATION))
    assert len(writes.calls) == 1
    assert result.status == "succeeded", result.error
    assert result.result_json["event_id"] == ("landed" if isinstance(read, dict) else writes.calls[0]["body"]["id"])


@pytest.mark.parametrize(
    "patch,after",
    [
        ({"summary": "New"}, {"summary": "New"}),
        ({"location": None}, {}),
        (
            # Google answers with the offset filled in and each guest's response.
            {"start": EVENT["start"], "attendees": GUESTS},
            {
                "start": {"dateTime": "2030-01-01T10:00:00-05:00", "timeZone": "America/New_York"},
                "attendees": [{"email": "guest@example.com", "responseStatus": "needsAction"}],
            },
        ),
    ],
)
@pytest.mark.parametrize("loss", LOSSES)
def test_guest_update_found_after_a_lost_reply_succeeded_and_is_never_repeated(monkeypatch, loss, patch, after) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_calendar("patch", loss(), reads=[BEFORE, {**BEFORE, "etag": '"after"', **after}])
    result = run_until_settled(_executor(service), _calendar_mutation(CALENDAR_UPDATE_EVENT_OPERATION, patch=patch))
    assert len(writes.calls) == 1
    assert result.status == "succeeded", result.error
    assert result.result_json["etag"] == '"after"'


@pytest.mark.parametrize(
    "after",
    [BEFORE, {**BEFORE, "etag": '"someone-else"'}, ConnectionResetError()],
    ids=["unchanged", "another-change", "read-fails"],
)
@pytest.mark.parametrize("loss", LOSSES)
def test_guest_update_not_seen_after_a_lost_reply_ends_for_a_person(monkeypatch, loss, after) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_calendar("patch", loss(), reads=[BEFORE, after])
    # send_updates is left out: its default emails every guest.
    mutation = _calendar_mutation(CALENDAR_UPDATE_EVENT_OPERATION, patch={"summary": "New"})
    result = run_until_settled(_executor(service), mutation)
    assert len(writes.calls) == 1
    assert result.status == "failed_terminal"
    assert "may have been sent" in result.error
    assert result.outcome_unknown


@pytest.mark.parametrize("gone", [http_error(404), http_error(410), {**BEFORE, "status": "cancelled"}])
@pytest.mark.parametrize("loss", LOSSES)
def test_guest_cancellation_is_never_repeated(monkeypatch, loss, gone) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    mutation = _calendar_mutation(CALENDAR_DELETE_EVENT_OPERATION)
    service, writes = _lossy_calendar("delete", loss(), reads=[BEFORE, gone])
    assert run_until_settled(_executor(service), mutation).status == "succeeded"
    assert len(writes.calls) == 1

    service, writes = _lossy_calendar("delete", loss(), reads=[BEFORE])
    result = run_until_settled(_executor(service), mutation)
    assert (len(writes.calls), result.status) == (1, "failed_terminal")
    assert "may have been sent" in result.error
    assert result.outcome_unknown


CALENDAR_WRITES = [
    pytest.param("insert", CALENDAR_CREATE_EVENT_OPERATION, {}, id="create"),
    pytest.param("patch", CALENDAR_UPDATE_EVENT_OPERATION, {"patch": {"summary": "New"}}, id="guest-update"),
    pytest.param("delete", CALENDAR_DELETE_EVENT_OPERATION, {}, id="guest-delete"),
]


@pytest.mark.parametrize("method,operation,payload", CALENDAR_WRITES)
def test_calendar_write_refused_by_a_rate_limit_is_tried_again(monkeypatch, method, operation, payload) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_calendar(method, http_error(429), {"id": "event-1"}, reads=[BEFORE])
    assert run_until_settled(_executor(service), _calendar_mutation(operation, **payload)).status == "succeeded"
    assert len(writes.calls) == 2


@pytest.mark.parametrize("method,operation,payload", CALENDAR_WRITES)
def test_calendar_write_reaches_a_real_server_once_when_it_hangs_up(monkeypatch, method, operation, payload) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    with google_loopback("calendar", "v3") as (service, server):
        if operation != CALENDAR_CREATE_EVENT_OPERATION:
            server.read = lambda path: (200, BEFORE)
        result = run_until_settled(_executor(service), _calendar_mutation(operation, **payload))
    assert len(server.writes) == 1
    assert result.status == "failed_terminal"
    assert "may have been sent" in result.error
    assert result.outcome_unknown


def test_quiet_calendar_update_still_retries(monkeypatch) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_calendar("patch", http_error(503), {"id": "event-1"}, reads=[BEFORE])
    mutation = _calendar_mutation(CALENDAR_UPDATE_EVENT_OPERATION, patch={"summary": "New"}, send_updates="none")
    assert _executor(service).execute(mutation).status == "succeeded"
    assert len(writes.calls) == 2
