"""A write whose answer was lost reads "outcome unknown" in the review, from executor to card."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from personal_data_warehouse.calendar_mutations import (
    CALENDAR_CREATE_EVENT_OPERATION,
    CALENDAR_DELETE_EVENT_OPERATION,
    CALENDAR_UPDATE_EVENT_OPERATION,
)
from personal_data_warehouse.defs import upstream_mutations as worker
from personal_data_warehouse.slack_mutations import SlackMutationExecutor
from tests import test_calendar_mutations as calendar
from tests import test_contact_mutations as contacts
from tests import test_gmail_mutations as gmail
from tests import test_google_drive_mutations as drive
from tests import test_slack_mutations as slack
from tests.test_gmail_settings_e2e import _isolated_warehouse, _run_go_test
from tests.test_upstream_mutations_postgres import _seed_mutation_request

pytestmark = pytest.mark.local_integration


def _lost_slack():
    # The transport answers with its own words when the connection drops.
    api = slack._SlackAPI(
        {
            "auth.test": slack._ok_auth(),
            "conversations.info": {"ok": True, "channel": {"id": "C1"}},
            "conversations.history": {"ok": True, "messages": []},
            "chat.postMessage": {"ok": False, "error": "Remote end closed connection without response"},
        }
    )
    known = slack._SendWarehouse(session=slack._session(), conversation=slack._channel())
    return SlackMutationExecutor(warehouse=known, slack_post=api)


def _writes():
    """Each write a cloud executor can lose the answer to: its row, and the executor that loses it."""
    lost = TimeoutError("timed out")
    for mode in ("send", "draft"):
        service, _, _ = gmail._lossy_gmail(mode, lost, found={})
        yield f"email {mode}", "gmail", gmail._email_mutation(mode), gmail._gmail_executor(service)
    for method, operation, payload in (
        ("insert", CALENDAR_CREATE_EVENT_OPERATION, {}),
        ("patch", CALENDAR_UPDATE_EVENT_OPERATION, {"patch": {"summary": "New"}}),
        ("delete", CALENDAR_DELETE_EVENT_OPERATION, {}),
    ):
        reads = [calendar.http_error(404)] if method == "insert" else [calendar.BEFORE]
        service, _ = calendar._lossy_calendar(method, lost, reads=reads)
        yield operation, "calendar", calendar._calendar_mutation(operation, **payload), calendar._executor(service)
    service, _ = contacts._lossy_people(lost, listing={})
    yield "contact", "google_people", contacts._create_mutation(), contacts._contacts_executor(service)
    service, _ = drive._lossy_drive(lost, listing={})
    folder = drive._drive_mutation("google_drive.create_folder", {"name": "Example", "parent_id": "parent"})
    yield "folder", "google_drive", {"provider": "google_drive", **folder}, drive.executor(service)
    yield "slack message", "slack", slack._send(), _lost_slack()


def test_every_lost_answer_reads_as_unknown_in_the_review(monkeypatch) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    with _isolated_warehouse() as (warehouse, url):
        names = []
        for index, (name, field, mutation, executor) in enumerate(_writes()):
            names.append(name)
            _seed_mutation_request(
                warehouse,
                request_id=f"lost-{index}",
                title=name,
                account=mutation["account"],
                mutations=[
                    {
                        "provider": mutation["provider"],
                        "operation": mutation["operation"],
                        "payload": mutation["payload_json"],
                    }
                ],
            )
            unused = SimpleNamespace(execute=None)
            fields = ("gmail", "google_people", "calendar", "slack", "screen_timelapse", "resideo", "google_drive")
            worker.process_upstream_mutation_batch(
                warehouse=warehouse,
                executors=worker.CloudMutationExecutors(
                    **{**dict.fromkeys(fields, unused), field: executor},
                    on_gmail_settings_changed=lambda accounts: None,
                ),
                limit=1,
                claimed_by="worker-1",
                ensure_tables=False,
            )
            if name == "slack message":
                break  # Retried until a lookup settles it, so it would be picked up again.
        rows = warehouse._query_dicts("SELECT title, status, result_json FROM @upstream_mutations ORDER BY request_id")
        assert {row["title"]: row["status"] for row in rows} == {
            name: "failed_retryable" if name == "slack message" else "failed_terminal" for name in names
        }
        assert all(row["result_json"]["outcome"] == "unknown" for row in rows)
        _run_go_test("TestLostAnswersReadAsUnknown", {"PDW_LOST_ANSWERS_TEST_URL": url})
