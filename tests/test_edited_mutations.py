"""What a reviewer's edit leaves in the queue is what the real executors carry out.

tests/fixtures/edited_mutations.json is written by the Go app's own editors
(TestEditedPayloadsAreTheOnesTheWorkersAreTestedWith fails when they differ).
Here each payload goes through the executor that would run it, over the same
fakes as that executor's own tests.
"""

from __future__ import annotations

from datetime import UTC, datetime
import json
from pathlib import Path

import pytest

from personal_data_warehouse import calendar_mutations
from personal_data_warehouse.gmail_mutations import GmailMutationExecutor
from personal_data_warehouse.slack_mutations import SlackMutationExecutor
from tests import test_calendar_mutations as calendar
from tests import test_gmail_mutations as gmail
from tests import test_resideo as resideo
from tests import test_slack_mutations as slack

EDITED = json.loads((Path(__file__).parent / "fixtures/edited_mutations.json").read_text(encoding="utf-8"))


def _edited(name: str, *, account: str = "user@example.com") -> dict:
    return {"id": "mut-1", "account": account, "approved_at": datetime.now(tz=UTC), **EDITED[name]}


@pytest.fixture
def events(monkeypatch):
    monkeypatch.setattr(calendar_mutations, "execute_calendar_request", lambda fn: fn())
    return calendar.FakeCalendarService(events={"event-1": {"id": "event-1", "etag": '"1"'}})


def test_an_edited_draft_stays_a_draft_with_its_new_words() -> None:
    service = gmail.FakeGmailService()
    result = GmailMutationExecutor(settings=object(), service_factory=lambda account: service).execute(_edited("email draft"))
    assert (result.status, result.result_json["delivery_mode"]) == ("succeeded", "draft"), result
    assert service.send_calls == []
    message = gmail._decode_raw_message(service.draft_create_calls[0]["body"]["message"]["raw"])
    assert (message["Subject"], message["To"], message["Cc"]) == ("Example, edited", "alex@example.com", "jordan@example.com")
    assert message["Bcc"] is None


def test_an_edited_slack_message_is_the_one_posted() -> None:
    api = slack._SlackAPI({
        "auth.test": slack._ok_auth(),
        "conversations.info": {"ok": True, "channel": {"id": "C1", "is_archived": False}},
        "conversations.history": {"ok": True, "messages": []},
        "chat.postMessage": {"ok": True, "ts": "1700000000.000100", "channel": "C1"},
    })
    warehouse = slack._SendWarehouse(session=slack._session(), conversation=slack._channel())
    result = SlackMutationExecutor(warehouse=warehouse, slack_post=api).execute(_edited("slack", account="zrl"))
    assert result.status == "succeeded", result
    posted = api.form("chat.postMessage")
    assert (posted["channel"], posted["text"]) == ("C1", "Edited words")


def test_an_edited_event_is_the_one_created(events) -> None:
    assert calendar._executor(events).execute(_edited("event")).status == "succeeded"
    body = events.insert_calls[0]["body"]
    assert body["summary"] == "Example dinner" and "location" not in body
    assert body["start"] == {"dateTime": "2027-01-05T18:00:00", "timeZone": "America/New_York"}
    assert body["attendees"] == [{"email": "sam@example.com"}]


def test_an_event_edited_to_all_day_sends_dates_alone(events) -> None:
    assert calendar._executor(events).execute(_edited("all-day event")).status == "succeeded"
    body = events.insert_calls[0]["body"]
    assert (body["start"], body["end"]) == ({"date": "2027-01-05"}, {"date": "2027-01-07"})


def test_an_edited_event_change_leaves_out_and_clears_as_asked(events) -> None:
    result = calendar._executor(events).execute(_edited("event change"))
    assert result.status == "succeeded", result
    call = events.patch_calls[0]
    assert (call["eventId"], call["sendUpdates"]) == ("event-1", "all")
    assert call["body"] == {"summary": "Moved", "description": ""}


def test_an_edited_event_deletion_tells_whom_it_says(events) -> None:
    assert calendar._executor(events).execute(_edited("event deletion")).status == "succeeded"
    assert (events.delete_calls[0]["eventId"], events.delete_calls[0]["sendUpdates"]) == ("event-1", "none")


def test_an_edited_thermostat_change_sets_only_what_is_left() -> None:
    client = resideo.FakeClient([resideo.shadow(), resideo.shadow(cool=74.5, status="PermanentHold")])
    edited = {**_edited("thermostat", account="home"), "approved_at": resideo.NOW}
    result = resideo.executor(client).execute(edited)
    assert result.status == "succeeded", result
    assert client.writes == [("cool", 74.5, "PermanentHold")]


def test_every_edited_payload_is_run_here() -> None:
    source = Path(__file__).read_text(encoding="utf-8")
    assert [name for name in EDITED if f'_edited("{name}"' not in source] == []
