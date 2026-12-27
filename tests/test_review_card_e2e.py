"""The review card in a real browser -> Postgres -> the Python worker -> Gmail.

What a reviewer leaves out of a request on the card never reaches Gmail. Only
Gmail is a fake, which keeps what it was asked to change.
"""
from __future__ import annotations

from datetime import UTC, datetime
import os

import pytest

from personal_data_warehouse.gmail_sync import message_to_row
from tests.go_test_runner import run_go_test
from tests.test_email_attachments_e2e import _execute_claimed, _isolated_warehouse
from tests.test_gmail_mutations import FakeGmailService

ACCOUNT = "user@example.com"


def _on_the_card(url: str, test: str) -> None:
    result = run_go_test(
        "./internal/server",
        run_pattern=f"^{test}$",
        env={**os.environ, "PDW_REVIEW_CARD_TEST_URL": url, "PDW_REQUIRE_BROWSER": "1"},
        verbose=True,
        timeout=180,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"--- PASS: {test}" in result.stdout, result.stdout + result.stderr


def _conversation(thread_id: str) -> dict:
    return {
        "id": f"message-{thread_id}",
        "threadId": thread_id,
        "historyId": "1",
        "internalDate": "1798200000000",
        "labelIds": ["INBOX", "UNREAD"],
        "snippet": "An example",
        "payload": {
            "mimeType": "text/plain",
            "headers": [
                {"name": "From", "value": "Example Sender <sender@example.com>"},
                {"name": "To", "value": ACCOUNT},
                {"name": "Subject", "value": f"Subject {thread_id}"},
            ],
            "body": {"size": 0},
        },
    }


@pytest.mark.local_integration
def test_a_conversation_left_out_on_the_card_never_reaches_gmail():
    threads = [f"{kind}-{n}" for kind in ("archive", "read") for n in (1, 2, 3)]
    with _isolated_warehouse() as (warehouse, url):
        synced_at = datetime(2027, 1, 5, tzinfo=UTC)
        warehouse.insert_messages([message_to_row(account=ACCOUNT, message=_conversation(t), synced_at=synced_at) for t in threads])
        _on_the_card(url, "TestConversationsLeftOutOnTheCardAreNotQueued")

        gmail = FakeGmailService(labels=[{"id": name, "name": name, "type": "system"} for name in ("INBOX", "UNREAD")])
        _execute_claimed(warehouse, gmail, expected=4, actor="review-card-e2e")

        rows = warehouse._query_dicts("SELECT payload_json->'thread_ids'->>0 AS thread, status, error FROM @upstream_mutations", ())

    assert {row["thread"]: (row["status"], row["error"]) for row in rows} == {
        "archive-1": ("succeeded", ""),
        "archive-2": ("rejected", "removed during review"),
        "archive-3": ("succeeded", ""),
        "read-1": ("succeeded", ""),
        "read-2": ("rejected", "removed during review"),
        "read-3": ("succeeded", ""),
    }
    changed = {call["id"]: call["body"]["removeLabelIds"] for call in gmail.modify_calls}
    assert changed == {"archive-1": ["INBOX"], "archive-3": ["INBOX"], "read-1": ["UNREAD"], "read-3": ["UNREAD"]}


@pytest.mark.local_integration
def test_a_policy_edited_on_the_card_applies_as_it_was_last_judged():
    with _isolated_warehouse() as (warehouse, url):
        _on_the_card(url, "TestAnEditedPolicyShowsItsNewVerdictOnTheCard")
        rows = warehouse._query_dicts(
            """SELECT version, (match_json->'heat_setpoint'->>'min')::int AS least, (limits_json->>'max_per_day')::int AS per_day, approved_by
               FROM @mutation_policies WHERE id = 'example-heating' ORDER BY version""", ())
        events = warehouse._query(
            "SELECT event_type, actor_id FROM @upstream_mutation_request_events WHERE event_type = 'mutation_edited'")

    assert [dict(row) for row in rows] == [
        {"version": 1, "least": 55, "per_day": 8, "approved_by": "app:web"},
        {"version": 2, "least": 50, "per_day": 6, "approved_by": "app:inline"},
    ]
    assert events == [("mutation_edited", "app:inline")] * 2
