"""The contract audit's own SQL, run against a real warehouse.

tests/test_contract_audit.py feeds the checks made-up rows, which proves the
grading and nothing about the queries: a query that could never find a fault
passed there once. Here each check reads seeded relations through its real SQL.
"""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from personal_data_warehouse.relations import CANONICAL_RELATIONS
from scripts import contract_audit
from tests.test_schema_reorg_contract import _provision_everything
from tests.test_schema_reorg_contract import warehouse as warehouse  # noqa: F401

_PHYSICAL = {f"{relation.schema}.{relation.name}": logical for logical, relation in CANONICAL_RELATIONS.items()}
_NAMED_RELATION = re.compile(r"\b((?:base|derived|marts|timeline|ops)\w*\.\w+)\b")


@pytest.fixture()
def audited(warehouse, monkeypatch):  # noqa: F811
    """A provisioned warehouse that answers the audit's `pdw sql` calls."""
    _provision_everything(warehouse)

    def run(intent: str, sql: str, **_: object) -> list[dict]:
        # The test's schemas are namespaced; the audit names production's.
        return warehouse._query_dicts(
            _NAMED_RELATION.sub(lambda m: f"@{_PHYSICAL[m[1]]}" if m[1] in _PHYSICAL else m[1], sql))

    monkeypatch.setattr(contract_audit, "pdw_sql", run)
    return warehouse


def _insert(wh, logical: str, **values: Any) -> None:
    """One row. A value given as ("sql", text) is an expression, not a parameter."""
    slots, params = [], []
    for value in values.values():
        if isinstance(value, tuple):
            slots.append(value[1])
        else:
            slots.append("%s")
            params.append(json.dumps(value) if isinstance(value, dict) else value)
    wh._command(f"INSERT INTO @{logical} ({', '.join(values)}) VALUES ({', '.join(slots)})", tuple(params))


def _ago(interval: str) -> tuple[str, str]:
    return ("sql", f"now() - interval '{interval}'")


def _change(wh, name: str, *, operation: str = "slack.send_message", status: str = "observed",
            payload: dict | None = None, result: dict | None = None, events: tuple[tuple[str, str], ...] = ()) -> None:
    _insert(wh, "upstream_mutations", id=name, request_id=f"req-{name}", operation=operation, account="example",
            status=status, payload_json=payload or {}, result_json=result or {}, approved_at=_ago("2 hours"))
    for index, (event, actor) in enumerate(events):
        _insert(wh, "upstream_mutation_events", mutation_id=name, event_index=index, event_type=event, actor_type=actor)


def _slack_reply(wh, *, asked: str, posted: str, landed: str | None, requested: str | None = None) -> None:
    result = {"team_id": "T1", "conversation_id": "C1", "message_ts": "300.000000", "thread_ts": posted}
    if requested:
        result["thread_ts_requested"] = requested
    _change(wh, "reply", payload={"thread_ts": asked}, result=result, events=(("executed", "dagster"),))
    if landed is not None:
        _insert(wh, "slack_messages", account="example", team_id="T1", conversation_id="C1",
                message_ts="300.000000", thread_ts=landed)


@pytest.mark.parametrize(("asked", "posted", "landed", "requested", "expected"), [
    # Asked for the parent, and it landed there.
    ("100.000000", "100.000000", "100.000000", None, "green"),
    # Asked under a reply: PDW posts under the parent, which is the same thread.
    ("200.000000", "100.000000", "100.000000", "200.000000", "green"),
    # Slack holds it somewhere else, whatever the ledger says was sent.
    ("100.000000", "100.000000", "", None, "red"),
    ("200.000000", "100.000000", "999.000000", "200.000000", "red"),
    # The parent moved without PDW saying it was asked for this reply.
    ("200.000000", "100.000000", "100.000000", None, "red"),
    # Not synced yet: only PDW's word for it, so not proved.
    ("100.000000", "100.000000", None, None, "not graded"),
])
def test_c25_judges_a_slack_reply_by_where_it_landed(audited, asked, posted, landed, requested, expected) -> None:
    _slack_reply(audited, asked=asked, posted=posted, landed=landed, requested=requested)
    verdict = contract_audit.c25_approved_happens_once()
    assert verdict.status == expected, verdict.evidence


@pytest.mark.parametrize(("message", "landed", "expected"), [
    ({"reply_to_thread_id": "t1", "in_reply_to": "<a@example.com>"}, "t1", "green"),
    ({"reply_to_thread_id": "t1", "in_reply_to": "<a@example.com>"}, "t2", "red"),
    # A reply header with no thread: Gmail files it as a new conversation.
    ({"in_reply_to": "<a@example.com>"}, "t2", "red"),
    ({"in_reply_to": "<a@example.com>", "forward_message_id": "m1"}, "t2", "green"),
])
def test_c25_judges_an_email_reply_by_gmails_thread(audited, message, landed, expected) -> None:
    _change(audited, "mail", operation="gmail.send_email", payload={"message": message}, result={"thread_id": landed},
            events=(("executed", "dagster"),))
    verdict = contract_audit.c25_approved_happens_once()
    assert verdict.status == expected, verdict.evidence


@pytest.mark.parametrize(("actor", "reason", "expected"), [
    ("human", None, "green"),
    (None, None, "yellow"),
    ("agent", None, "yellow"),
    ("agent", " ", "yellow"),
    # Its own reason is a claim that Zach asked, not a record of it.
    ("agent", "example reason", "not graded"),
])
def test_c25_is_not_green_when_something_else_cancelled_an_approval(audited, actor, reason, expected) -> None:
    _change(audited, "done", operation="calendar.create_event", events=(("executed", "dagster"),))
    _change(audited, "undone", operation="android_messages.send_message", status="cancelled",
            events=((("approved", "human"), ("cancelled", actor)) if actor else (("approved", "human"),)))
    if reason is not None:
        audited._command("UPDATE @upstream_mutation_events SET event_json = %s WHERE event_type = 'cancelled'",
                         (json.dumps({"reason": reason}),))
    verdict = contract_audit.c25_approved_happens_once()
    assert verdict.status == expected, verdict.evidence
    if expected != "green":
        assert f"android_messages.send_message by {actor or 'nobody named'}" in verdict.evidence
        counts = "1 with a recorded reason, 0 with none" if expected == "not graded" else "0 with a recorded reason, 1 with none"
        assert counts in verdict.evidence
        assert ("a record that Zach asked" in verdict.evidence) == (expected == "not graded")
        assert "example reason" not in verdict.evidence


@pytest.mark.parametrize(("status", "runs", "expected"), [
    ("observed", 1, "green"), ("observed", 2, "red"), ("failed_terminal", 0, "red"), ("approved", 0, "red"),
])
def test_c25_reads_failures_repeats_and_waits_from_the_ledger(audited, status, runs, expected) -> None:
    _change(audited, "one", operation="calendar.create_event", status=status, events=(("executed", "dagster"),) * runs)
    verdict = contract_audit.c25_approved_happens_once()
    assert verdict.status == expected, verdict.evidence


@pytest.mark.parametrize(("actor", "expected"), [("human", "not graded"), ("policy", "not graded"), ("agent", "red")])
def test_c23_finds_a_change_nobody_granted(audited, actor, expected) -> None:
    _change(audited, "one")
    audited._command("UPDATE @upstream_mutations SET executed_at = now() - interval '1 hour'")
    _insert(audited, "upstream_mutation_request_events", request_id="req-one", event_index=0,
            event_type="approved", actor_type=actor)
    assert contract_audit.c23_permission().status == expected


STORED = {"storage_backend": "google_drive", "storage_file_id": "file-1", "content_sha256": "a" * 64}


def _gmail_part(wh, name: str, mime_type: str, size: int, **stored: str) -> None:
    _insert(wh, "gmail_attachments", account="a@example.com", message_id="m1", part_id=name, filename=name,
            mime_type=mime_type, size=size, **stored)


def _notes_part(wh, name: str, revision: str, error: str = "", **stored: str) -> None:
    _insert(wh, "apple_note_attachments", account="a@example.com", note_id="n1", revision_id=revision,
            attachment_id=name, error=error, **stored)


def test_c29_names_a_file_that_was_not_kept(audited) -> None:
    _gmail_part(audited, "kept.pdf", "application/pdf", 10, **STORED)
    _gmail_part(audited, "lost.pdf", "application/pdf", 10)
    verdict = contract_audit.c29_archive()
    assert verdict.status == contract_audit.YELLOW
    assert "gmail lacks 1 of 2" in verdict.evidence


def test_c29_leaves_out_only_what_never_had_a_file(audited) -> None:
    _gmail_part(audited, "kept.pdf", "application/pdf", 10, **STORED)
    _gmail_part(audited, "container", "multipart/mixed", 0)
    _gmail_part(audited, "empty.txt", "text/plain", 0)
    _notes_part(audited, "drawing", "r1", **STORED)
    # An older revision predates the wording that says a table has no file.
    _notes_part(audited, "table", "r1", "attachment file is not locally available")
    _notes_part(audited, "table", "r2", "table attachment has no file; the table is embedded in the note body")
    verdict = contract_audit.c29_archive()
    assert verdict.status == contract_audit.NOT_GRADED, verdict.evidence
    assert "left out: 3 attachments" in verdict.evidence

    # An attached message reads 0 bytes too, and does have content.
    _gmail_part(audited, "attached", "message/rfc822", 0)
    _notes_part(audited, "photo", "r1", "attachment file is not locally available")
    verdict = contract_audit.c29_archive()
    assert verdict.status == contract_audit.YELLOW
    assert "gmail lacks 1 of 2" in verdict.evidence and "apple_notes lacks 1 of 2" in verdict.evidence


def _agent_run(wh, name: str, task: str, subject: str, when: str) -> None:
    _insert(wh, "agent_runs", run_id=name, task_type=task, subject_id=subject, prompt_version="v1",
            model="example", status="completed", started_at=_ago(when))


def _frame(wh, index: int, sha: str, when: str, *, reused: int = 0) -> None:
    _insert(wh, "screen_timelapse_descriptions", device="example", captured_at=_ago(f"{index} days"), display_index=1,
            prompt_version="v1", model="example", content_sha256=sha, status="completed", is_reused=reused,
            created_at=_ago(when))


def _transcription(wh, name: str, sha: str, when: str) -> None:
    _insert(wh, "apple_voice_memos_transcription_runs", source="example", account="a@example.com", recording_id=name,
            content_sha256=sha, provider="example", provider_transcript_id=name, status="completed",
            requested_at=_ago(when))


@pytest.fixture()
def paid_once(audited):
    """This week, everything was paid for once."""
    _transcription(audited, "memo", "a" * 64, "1 day")
    _agent_run(audited, "run-1", "photo_enrichment", "b" * 64, "1 day")
    _agent_run(audited, "run-2", "screen_timelapse_description", "example/frame/1", "1 day")
    _agent_run(audited, "run-3", "receipt_transaction_match", "transaction-1", "1 day")
    _frame(audited, 1, "c" * 64, "1 day")
    return audited


def test_c32_names_what_it_did_not_judge(paid_once) -> None:
    # Copied from an identical frame, so nothing was paid.
    _frame(paid_once, 2, "c" * 64, "1 day", reused=1)
    verdict = contract_audit.c32_enrichment()
    assert verdict.status == contract_audit.NOT_GRADED, verdict.evidence
    assert "receipt_transaction_match (1 runs)" in verdict.evidence
    assert "fixed rules" in verdict.evidence


@pytest.mark.parametrize(("again", "named"), [
    (lambda wh: _transcription(wh, "memo-old", "a" * 64, "60 days"), "transcription"),
    (lambda wh: _agent_run(wh, "run-old", "photo_enrichment", "b" * 64, "60 days"), "photo_enrichment"),
    (lambda wh: _agent_run(wh, "run-old", "screen_timelapse_description", "example/frame/1", "60 days"),
     "screen_timelapse_description"),
    (lambda wh: _frame(wh, 60, "c" * 64, "60 days"), "identical screen frames"),
])
def test_c32_finds_content_first_paid_for_long_ago(paid_once, again, named: str) -> None:
    again(paid_once)
    verdict = contract_audit.c32_enrichment()
    assert verdict.status == contract_audit.RED, verdict.evidence
    assert f"paid for twice: {{'{named}': 1}}" in verdict.evidence


def _screenshot(wh, display: int, **stored: Any) -> None:
    _insert(wh, "screen_timelapse_screenshots", device="example", captured_at=_ago("2 days"), display_index=display,
            **{"content_sha256": "d" * 64, "size_bytes": 10, "storage_file_id": "file-1", **stored})


@pytest.mark.parametrize(("lost", "expected"), [
    ({}, "0 without a stored file"), ({"storage_file_id": ""}, "1 without a stored file"),
    ({"size_bytes": 0}, "1 without a stored file"),
])
def test_s6_counts_screenshots_without_a_stored_file(audited, monkeypatch, lost: dict, expected: str) -> None:
    read = contract_audit.pdw_sql
    # Pipeline health is a collector's snapshot; this test is about the files.
    monkeypatch.setattr(contract_audit, "_source_currency", lambda pipelines: ([contract_audit.GREEN], "current", ""))
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql, **_: (
        [{"files": 1, "without_bytes": 0}] if intent == "photo originals" else read(intent, sql)))
    _screenshot(audited, 1)
    _screenshot(audited, 2, **lost)
    verdict = contract_audit.s6_photos()
    assert f"2 original screenshots, {expected}" in verdict.evidence
    assert verdict.status == (contract_audit.RED if lost else contract_audit.GREEN)


def test_every_new_checks_sql_runs_on_an_empty_warehouse(audited) -> None:
    """A renamed column or relation fails here, not as a yellow in production."""
    for check in contract_audit.CHECKS:
        name = check.__name__.split("_")[0]
        if name in {"c27", "c31"} or not (name in {"s4", "s5", "s6"} or re.fullmatch(r"c(2[3-9]|3\d)", name)):
            continue
        assert check().status != contract_audit.GREEN, name
