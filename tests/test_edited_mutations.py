"""What a reviewer's edit leaves in the queue is what the real executors carry out.

tests/fixtures/edited_mutations.json is written by the Go app's own editors
(TestEditedPayloadsAreTheOnesTheWorkersAreTestedWith fails when they differ).
Here each payload goes through the executor that would run it, over the same
fakes as that executor's own tests.
"""

from __future__ import annotations

from datetime import UTC, datetime
from hashlib import sha256
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from personal_data_warehouse import calendar_mutations, contact_mutations
from personal_data_warehouse.contact_mutations import GoogleContactMutationExecutor
from personal_data_warehouse.gmail_mutations import GmailMutationExecutor
from personal_data_warehouse.google_drive_mutations import GoogleDriveMutationExecutor
from personal_data_warehouse.slack_mutations import SlackMutationExecutor
from tests import test_calendar_mutations as calendar
from tests import test_contact_mutations as contacts
from tests import test_gmail_mutations as gmail
from tests import test_gmail_settings_mutations as gmail_settings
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


LABELS = [
    {"id": "Label_7", "name": "Example Label", "type": "user"},
    {"id": "Label_8", "name": "Second Label", "type": "user"},
    {"id": "UNREAD", "name": "UNREAD", "type": "system"},
]


def _in_gmail(service, mutation: dict) -> None:
    result = GmailMutationExecutor(settings=object(), service_factory=lambda account: service).execute(mutation)
    assert result.status == "succeeded", result


def test_edited_conversation_labels_are_the_ones_changed() -> None:
    service = gmail.FakeGmailService(labels=LABELS)
    _in_gmail(service, _edited("conversation labels"))
    assert service.modify_calls == [{"userId": "me", "id": "thread-1", "body": {"addLabelIds": ["Label_8"], "removeLabelIds": ["UNREAD"]}}]


def test_an_edited_filter_is_the_one_made() -> None:
    service = gmail_settings.FakeGmail(labels=LABELS)
    _in_gmail(service, _edited("filter"))
    assert service.calls == [("filters.create", {
        "criteria": {"from": "store@example.com", "size": 1048576, "sizeComparison": "larger"},
        "action": {"addLabelIds": ["Label_8", "CATEGORY_UPDATES"], "removeLabelIds": ["UNREAD"]},
    })]


def test_an_edited_replacement_still_checks_the_filter_that_was_reviewed() -> None:
    old = {"id": "filter-1", "criteria": {"from": "old@example.com"}, "action": {"removeLabelIds": ["INBOX"]}}
    service = gmail_settings.FakeGmail(labels=LABELS, filters=[old])
    _in_gmail(service, _edited("replaced filter"))
    assert service.calls == [
        ("filters.create", {"criteria": {"from": "old@example.com", "subject": "Example"}, "action": {"removeLabelIds": ["INBOX"]}}),
        ("filters.delete", "filter-1"),
    ]
    changed = gmail_settings.FakeGmail(labels=LABELS, filters=[{**old, "action": {"addLabelIds": ["STARRED"]}}])
    result = GmailMutationExecutor(settings=object(), service_factory=lambda account: changed).execute(_edited("replaced filter"))
    assert result.status == "failed_terminal" and changed.calls == []


def test_an_edited_label_is_the_one_made() -> None:
    service = gmail_settings.FakeGmail(labels=LABELS)
    _in_gmail(service, _edited("label"))
    assert service.calls == [("labels.create", {"name": "Example/Receipts", "labelListVisibility": "labelShowIfUnread", "messageListVisibility": "hide"})]


def test_an_edited_label_change_leaves_out_the_name_that_was_taken_out() -> None:
    service = gmail_settings.FakeGmail(labels=LABELS)
    _in_gmail(service, _edited("changed label"))
    assert service.calls == [("labels.patch", ("Label_7", {"color": {"backgroundColor": "#16a766", "textColor": "#ffffff"}}))]


def _in_contacts(monkeypatch, mutation: dict):
    monkeypatch.setattr(contact_mutations, "execute_contacts_request", lambda operation: operation())
    service = contacts.FakePeopleService()
    service.people_by_resource["people/example"] = {"resourceName": "people/example", "etag": "etag-1"}
    result = GoogleContactMutationExecutor(settings=object(), service_factory=lambda account: service).execute(mutation)
    assert result.status == "succeeded", result
    return service


def test_an_edited_new_contact_is_the_one_made(monkeypatch) -> None:
    body = _in_contacts(monkeypatch, _edited("new Google contact")).create_calls[0]["body"]
    assert body["names"][0]["givenName"] == "Alexis" and body["relations"] == [{"person": "Sam"}]
    assert body["phoneNumbers"] == [{"value": "+1 555 555 0102", "type": "mobile"}]
    assert body["emailAddresses"] == [{"value": "alex@example.com", "type": "work"}]
    assert body["birthdays"] == [{"date": {"month": 5, "day": 4}}]


def test_an_edited_contact_change_sends_its_lists_and_no_field_that_was_emptied(monkeypatch) -> None:
    call = _in_contacts(monkeypatch, _edited("changed Google contact")).update_calls[0]
    assert (call["resourceName"], call["updatePersonFields"]) == ("people/example", "emailAddresses,nicknames")
    assert [row["value"] for row in call["body"]["emailAddresses"]] == ["alexis@example.com", "sam@example.com"]
    assert call["body"]["etag"] == "etag-1" and "organizations" not in call["body"] and "biographies" not in call["body"]


def _in_drive(mutation: dict):
    service = MagicMock()
    service.files.return_value.get.return_value.execute.return_value = {"mimeType": "application/vnd.google-apps.folder"}
    service.files.return_value.create.return_value.execute.return_value = {"id": "made-1"}
    service.permissions.return_value.create.return_value.execute.return_value = {"id": "shared-1"}
    service.permissions.return_value.get.return_value.execute.return_value = {"type": "user", "role": "reader", "emailAddress": "alex@example.com"}
    service.permissions.return_value.update.return_value.execute.return_value = {"id": "permission-1"}
    result = GoogleDriveMutationExecutor(settings=object(), service_factory=lambda account: service, read_upload=lambda payload: b"hello").execute(mutation)
    assert result.status == "succeeded", result
    return service


def test_an_edited_upload_has_its_new_name_and_the_same_bytes() -> None:
    edited = _edited("upload")
    assert edited["payload_json"]["sha256"] == sha256(b"hello").hexdigest()
    body = _in_drive(edited).files.return_value.create.call_args.kwargs["body"]
    assert (body["name"], body["parents"], body["mimeType"]) == ("Example report.txt", ["folder-1"], "text/plain")


def test_an_edited_folder_is_shared_only_with_who_is_left() -> None:
    service = _in_drive(_edited("folder"))
    assert service.files.return_value.create.call_args.kwargs["body"]["name"] == "Example folder"
    shares = service.permissions.return_value.create.call_args_list
    assert [(call.kwargs["body"], call.kwargs["sendNotificationEmail"]) for call in shares] == [
        ({"type": "user", "role": "reader", "emailAddress": "alex@example.com"}, False)
    ]


def test_an_edited_share_gives_the_access_that_was_chosen() -> None:
    call = _in_drive(_edited("share")).permissions.return_value.create.call_args.kwargs
    assert (call["fileId"], call["body"]["role"], call["sendNotificationEmail"]) == ("file-1", "commenter", False)


def test_an_edited_access_change_still_checks_the_access_that_was_reviewed() -> None:
    call = _in_drive(_edited("access")).permissions.return_value.update.call_args.kwargs
    assert (call["permissionId"], call["body"]) == ("permission-1", {"role": "commenter"})
    assert EDITED["access"]["payload_json"]["expected_role"] == "reader"


def test_every_edited_payload_is_run_here() -> None:
    """Notes and Apple cards are written on a Mac: TestAnEdited* in app/internal/mutationworkers."""
    source = Path(__file__).read_text(encoding="utf-8")
    cloud = [name for name, edited in EDITED.items() if edited["provider"] not in {"apple_notes", "apple_contacts"}]
    assert [name for name in cloud if f'_edited("{name}"' not in source] == []
