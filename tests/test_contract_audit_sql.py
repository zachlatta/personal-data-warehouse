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


def _photo(wh, *stills: str, source: str = "", photo_id: str = "ph1") -> None:
    _insert(wh, "photo_assets", photo_id=photo_id, kind="image", thumbnail_content_sha256="b" * 64,
            thumbnail_source_sha256=source)
    for still in stills:
        _insert(wh, "photo_asset_files", source="example", account="a@example.com", source_native_id=still,
                role="original", content_sha256=still, photo_id=photo_id)


def test_c32_finds_an_original_two_tasks_paid_for(paid_once) -> None:
    _photo(paid_once, "d" * 64, "e" * 64, source="d" * 64)
    # Merged into the same photo, but not the file its thumbnail was made from.
    _agent_run(paid_once, "run-similar", "gmail_attachment_enrichment", "e" * 64, "1 day")
    assert contract_audit.c32_enrichment().status == contract_audit.NOT_GRADED

    _agent_run(paid_once, "run-same", "gmail_attachment_enrichment", "d" * 64, "60 days")
    verdict = contract_audit.c32_enrichment()
    assert verdict.status == contract_audit.RED, verdict.evidence
    assert "paid for twice: {'originals read by two tasks': 1}" in verdict.evidence


def test_c32_does_not_blame_a_thumbnail_two_originals_share(paid_once) -> None:
    # Neither may take the other's reading, so reading both forms is right.
    _photo(paid_once, "d" * 64, source="d" * 64)
    _photo(paid_once, "e" * 64, source="e" * 64, photo_id="ph2")
    _agent_run(paid_once, "run-same", "gmail_attachment_enrichment", "d" * 64, "1 day")
    assert contract_audit.c32_enrichment().status == contract_audit.NOT_GRADED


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


def _event(wh, name: str, text: str, source: str = "claude_code") -> None:
    _insert(wh, "timeline_events", adapter="agent_session_turn", event_id=name, source=source, priority="background",
            occurred_at=_ago("1 day"), search_text=text)


@pytest.fixture()
def guarded(audited, monkeypatch):
    """The suite passed on main and the repository is clean: only the events differ."""
    monkeypatch.setattr(contract_audit, "latest_main_suite_result", lambda: ("success", "abc12345"))
    monkeypatch.setattr(contract_audit, "repo_credentials", lambda: contract_audit.RepoScan(1, 1, (), ()))
    return audited


# Built here so this file never holds a token-shaped literal.
_WHOLE_TOKENS = {
    "slack": "-".join(["xo" + "xc", "1" * 12, "a1B2" * 8]),
    "github": "gh" + "p_" + "a1B2" * 9,
    "hack_club_cdn": "sk" + "_cdn_" + "a1b2" * 8,
    "apx": "ap" + "x_" + "a1B2" * 10,
    "anthropic_or_openai": "sk" + "-ant-" + "a1B2" * 9,
    "pdw": "pd" + "w_" + "abcd2345abcd2345" + "_" + "a1B2" * 9,
    "pdw_approval": "pdw" + "at_" + "abcd2345abcd2345" + "_" + "a1b2" * 16,
    "intelligence": "ir" + "t_" + "a1B2" * 10 + "abA",
    "aws": "AK" + "IA" + "ABCD2345" * 2 + " with " + "a1B2" * 10,
}


def test_c33_searches_for_every_shape_it_names() -> None:
    assert set(_WHOLE_TOKENS) == set(contract_audit.TOKEN_SHAPES)


@pytest.mark.parametrize(("text", "expected"), [
    ("an ordinary turn about xoxo, pdw_query, a task-list and a [REDACTED:password:abc123]", "not graded"),
    # An access key id is in every signed link; it is not a secret.
    ("a link signed by " + "AK" + "IA" + "ABCD2345" * 2, "not graded"),
    ("a turn that prints [REDACTED:slack_token:abc123]", "yellow"),
    ("a turn that prints [REDACTED:intelligence_run_token:abc123]", "yellow"),
    ("a turn that prints [REDACTED:anthropic_key:abc123] and [REDACTED:bearer_token:abc123]", "yellow"),
    # A generic label rule also masks ordinary text, so it is counted, not graded.
    ("a turn that prints [REDACTED:bearer_token:abc123]", "not graded"),
    *((f"a turn that prints {token}", "red") for token in _WHOLE_TOKENS.values()),
], ids=["ordinary", "aws-id", "masked", "masked-run", "masked-key", "bearer", *_WHOLE_TOKENS])
def test_c33_finds_a_token_in_the_weeks_events_without_printing_it(guarded, text: str, expected: str) -> None:
    _event(guarded, "one", text)
    verdict = contract_audit.c33_tokens_never_leak()
    assert verdict.status == expected, verdict.evidence
    assert not any(token in verdict.evidence for token in _WHOLE_TOKENS.values())
    kinds = [kind for kind, token in _WHOLE_TOKENS.items() if token in text]
    assert all(f"{kind} in claude_code: 1" in verdict.evidence for kind in kinds)
    assert ("{'claude_code': 1}" in verdict.evidence) == (expected == "yellow")


BOT, TURN = "00000000-0000-4000-8000-00000000000b", "00000000-0000-4000-8000-000000000001"


def _transcript_report(wh, provider: str, host: str, *, landed: bool = True, seen: str = "1 minute") -> None:
    """The uploader on `host` named its newest event, and PDW holds it or does not."""
    session, account = f"{provider}-{host}", "a@example.com"
    _insert(wh, "source_upstream_observations", pipeline=provider, scope=f"{account}/{host}",
            upstream_newest_at=_ago("2 days"), upstream_newest_id=session, observed_at=_ago(seen))
    _insert(wh, f"{provider}_events", account=account, device=host, session_id=session, event_uuid=session,
            occurred_at=_ago("2 days" if landed else "3 days"))


def _bot_turn(wh, turn: str = TURN, *, session: bool = True, finished: str = "3 hours", host: str = "host-a",
              status: str = "succeeded", agent: str = "agent-1", events: tuple[str, ...] = ("user", "assistant"),
              **values: Any) -> None:
    """A turn a minute long. Its session, named for its agent, opens with the turn's
    header; a later turn of the same agent adds its `events` to that session."""
    started = ("sql", f"now() - interval '{finished}' - interval '1 minute'")
    _insert(wh, "intelligence_bot_turns", account="example", turn_id=turn, bot_id=BOT, kind="message", status=status,
            host=host, agent_id=agent, runtime="paseo", provider="claude", created_at=started, started_at=started,
            finished_at=_ago(finished), **values)
    for index, role in enumerate(events if session else ()):
        _insert(wh, "claude_code_events", source="claude_code", account="a@example.com", device=host,
                session_id=f"session-{agent}",
                event_uuid=f"{turn}-{role}", seq=index, role=role, event_type=role, raw_json="{}",
                cwd=f"/home/example/intelligence/bots/{BOT}",
                text=f"--- Turn {turn} (bot example-bot, message) ---" if role == "user" else "example reply",
                occurred_at=("sql", f"now() - interval '{finished}' - interval '{50 - 10 * index} seconds'"))


def _muse(wh, **values: Any) -> None:
    """The hosted Muse agent's pipeline, healthy but for `values`."""
    wh._command("DELETE FROM @pipeline_health WHERE pipeline = 'muse'")
    _insert(wh, "pipeline_health", **{
        "pipeline": "muse", "collected_at": _ago("1 minute"), "last_write_at": _ago("1 hour"),
        "expected_data_interval_seconds": 86400, "sla_detector": "marts_ops.source_upstream_health",
        "sla_detector_status": "ok", **values})


@pytest.fixture()
def synced_agents(audited, monkeypatch):
    """Two hosts and every coding agent arriving, a bot turn that did, and Muse's kept and new sessions."""
    monkeypatch.setattr(contract_audit, "permanent_hosts", lambda: ("host-a", "host-b"))
    for provider in contract_audit.AGENT_PROVIDERS:
        _transcript_report(audited, provider, "host-a")
    _transcript_report(audited, "claude_code", "host-b")
    _insert(audited, "intelligence_bots", account="example", bot_id=BOT, slug="example-bot")
    _bot_turn(audited)
    for source in contract_audit.KEPT_AGENT_PROVIDERS:
        _insert(audited, "ai_conversation_session_rollups", source=source, session_id=f"kept-{source}",
                started_at=_ago("90 days"))
    _muse(audited)
    return audited


def test_c34_does_not_count_an_inventory_problem_as_a_computer(synced_agents):
    _insert(synced_agents, "intelligence_sync_state", account="example", hosts_error="host list unavailable")
    verdict = contract_audit.c34_agent_sessions()
    assert "2 hosts (host-a, host-b;" in verdict.evidence
    assert "Intelligence host list" in verdict.evidence
    assert verdict.status == "yellow"


def test_c34_names_what_it_compared_and_what_it_cannot_see(synced_agents) -> None:
    verdict = contract_audit.c34_agent_sessions()
    assert verdict.status == contract_audit.NOT_GRADED, verdict.evidence
    # Only Claude Code reports from host-b: the other pairs are named, not passed.
    assert "was ever reported: codex on host-b, pi on host-b, argon on host-b;" in verdict.evidence
    assert "2 hosts (host-a, host-b; 2 of 2 permanent ones)" in verdict.evidence and "missing or late: none" in verdict.evidence
    assert "never uploaded" in verdict.evidence


BOX = "example-box-20260102-0a1b2c"


@pytest.mark.parametrize(("change", "expected", "named"), [
    # Wiped, and everything it reported had landed: not a missing host.
    (lambda wh: _transcript_report(wh, "codex", BOX, seen="3 days"), "not graded", f"1 temporary boxes ({BOX})"),
    (lambda wh: _transcript_report(wh, "codex", BOX, seen="3 days", landed=False), "red",
     f"codex on {BOX}=gone before its newest session landed"),
    (lambda wh: _transcript_report(wh, "codex", BOX, landed=False), "red", f"codex on {BOX}=failing"),
    # What it reported landed, but a container session there was never copied out.
    (lambda wh: (_transcript_report(wh, "codex", BOX, seen="3 days"),
                 _insert(wh, "intelligence_hosts", account="a@example.com", host_name=BOX, first_codex_at=_ago("4 days"),
                         uncopied_sessions=("sql", """'[{"provider": "codex", "state": "lost", "finished_at": "2025-01-01T00:00:00Z"}]'"""))),
     "yellow", f"codex on {BOX}=unknown"),
    # A file reached the box but never made it into the archive.
    (lambda wh: (_transcript_report(wh, "argon", BOX, seen="3 days"),
                 _insert(wh, "intelligence_run_agent_transcripts", account="a@example.com", host=BOX,
                         provider="antigravity", session_id="session", run_id="run", size_bytes=123,
                         copied_at=_ago("4 days"), finished_at=_ago("4 days"))),
     "red", f"argon on {BOX}=failing (1 missing run transcript)"),
    # Any other host that stops reporting is missing until it is explained.
    (lambda wh: _transcript_report(wh, "codex", "host-c", seen="3 days"), "yellow", "codex on host-c=unknown"),
    (lambda wh: _transcript_report(wh, "codex", "host-c", landed=False), "red", "codex on host-c=failing"),
    (lambda wh: wh._command("DELETE FROM @source_upstream_observations WHERE pipeline = 'pi'"), "red", "pi from no host"),
    # A permanent host nothing reports from.
    (lambda wh: wh._command("DELETE FROM @source_upstream_observations WHERE scope LIKE '%/host-b'"), "red",
     "no coding agent reports from ['host-b']"),
    # A host no uploader reports, found because a bot ran there.
    (lambda wh: _bot_turn(wh, TURN[:-1] + "2", host="host-d", agent="agent-2", session=False), "red",
     "claude on host-d: 1 bot turns ran, no session arrived"),
    (lambda wh: wh._command("DELETE FROM @ai_conversation_session_rollups WHERE source = 'muse'"), "red",
     "kept sessions gone: ['muse']"),
    # Muse's kept sessions are there, but new ones do not arrive.
    (lambda wh: _muse(wh, state_rows=1, state_error_rows=1), "red", "new Muse sessions: pipeline failing"),
    (lambda wh: _muse(wh, sla_detector_status="failing"), "red", "pipeline ok, against its source failing"),
    (lambda wh: _muse(wh, last_write_at=_ago("9 days")), "yellow", "new Muse sessions: pipeline stale"),
    (lambda wh: _muse(wh, sla_detector_status="unknown"), "yellow", "pipeline ok, against its source unknown"),
    (lambda wh: _muse(wh, collected_at=_ago("2 days")), "yellow", "new Muse sessions: pipeline unknown"),
    (lambda wh: wh._command("DELETE FROM @pipeline_health WHERE pipeline = 'muse'"), "yellow", "no muse row"),
    # Muse Code is judged by what its uploaders report, and needs no report.
    (lambda wh: _transcript_report(wh, "muse_code", "host-a"), "not graded", "missing or late: none"),
    (lambda wh: _transcript_report(wh, "muse_code", "host-a", landed=False), "red", "muse_code on host-a=failing"),
])
def test_c34_names_each_agent_and_host_that_is_missing(synced_agents, change, expected: str, named: str) -> None:
    change(synced_agents)
    verdict = contract_audit.c34_agent_sessions()
    assert verdict.status == expected, verdict.evidence
    assert named in verdict.evidence


@pytest.fixture()
def bot_logs(audited):
    """One bot whose finished turn has its transcript and metadata, and the newest turn landed."""
    _insert(audited, "intelligence_bots", account="example", bot_id=BOT, slug="example-bot")
    _bot_turn(audited)
    _insert(audited, "source_upstream_observations", pipeline="intelligence", scope="example",
            upstream_newest_at=_ago("4 hours"), observed_at=_ago("1 minute"))
    return audited


SECOND = TURN[:-1] + "2"


@pytest.mark.parametrize(("change", "expected", "named"), [
    (lambda wh: None, "not graded", "missing: none"),
    (lambda wh: _bot_turn(wh, SECOND, agent="agent-2", session=False), "red",
     "example-bot: 1 without a transcript, 0 without metadata"),
    # A reused agent's turns share a session, so the first turn's transcript is not the second's.
    (lambda wh: _bot_turn(wh, SECOND, reused_agent=1, finished="150 minutes"), "not graded", "missing: none"),
    (lambda wh: _bot_turn(wh, SECOND, reused_agent=1, finished="150 minutes", session=False), "red",
     "example-bot: 1 without a transcript, 0 without metadata"),
    # Nor when the second starts as the first ends.
    (lambda wh: _bot_turn(wh, SECOND, reused_agent=1, finished="179 minutes", session=False), "red",
     "example-bot: 1 without a transcript, 0 without metadata"),
    # A prompt with no reply is not a finished turn's transcript.
    (lambda wh: _bot_turn(wh, SECOND, agent="agent-2", events=("user",)), "red", "1 without a transcript"),
    # Two hours are allowed, and an older week is not this check's.
    (lambda wh: _bot_turn(wh, SECOND, agent="agent-2", session=False, finished="1 hour"), "not graded", "missing: none"),
    (lambda wh: _bot_turn(wh, SECOND, agent="agent-2", session=False, finished="8 days"), "not graded", "missing: none"),
    # No agent started, so there is no transcript to miss. A success without one is not that.
    (lambda wh: _bot_turn(wh, SECOND, agent="", session=False, status="failed"), "not graded", "1 never started an agent"),
    (lambda wh: _bot_turn(wh, SECOND, agent="", session=False), "red", "1 without a transcript"),
    (lambda wh: _bot_turn(wh, SECOND, agent="agent-2", trigger_message_id=7), "red", "1 without metadata"),
    (lambda wh: _bot_turn(wh, SECOND, agent="agent-2", replied=1), "red", "1 without metadata"),
    (lambda wh: wh._command("DELETE FROM @intelligence_bots"), "red", f"no slug: {BOT}"),
    # A message names a turn PDW never received.
    (lambda wh: _insert(wh, "intelligence_bot_messages", account="example", message_id=9, bot_id=BOT, turn_id=SECOND,
                        created_at=_ago("3 hours")), "red", "1 turns known only from their messages"),
    (lambda wh: wh._command("UPDATE @source_upstream_observations SET upstream_newest_at = now() - interval '3 hours'"),
     "red", "newest turn against Intelligence: failing"),
])
def test_c35_counts_each_bots_late_turns(bot_logs, change, expected: str, named: str) -> None:
    change(bot_logs)
    verdict = contract_audit.c35_bot_logs()
    assert verdict.status == expected, verdict.evidence
    assert named in verdict.evidence and "never received" in verdict.evidence


@pytest.mark.parametrize(("operation", "actor", "c37", "c38"), [
    ("slack.send_message", "app:inline", "not graded", "not graded"),
    ("calendar.create_event", "app:inline", "not graded", "not graded"),
    ("gmail.archive_threads", "app:inline", "not graded", "not graded"),
    ("example.unknown", "app:inline", "yellow", "not graded"),
    ("slack.send_message", "app:inline:grant:example", "not graded", "not graded"),
    ("slack.send_message", "app:web", "not graded", "yellow"),
])
def test_c37_and_c38_read_kinds_and_where_they_were_decided(audited, operation, actor, c37, c38) -> None:
    _change(audited, "one", operation=operation)
    _insert(audited, "upstream_mutation_request_events", request_id="req-one", event_index=0,
            event_type="approved", actor_type="human", actor_id=actor)
    kinds, chat = contract_audit.c37_every_kind_in_an_app(), contract_audit.c38_requests_show_in_chat()
    assert (kinds.status, chat.status) == (c37, c38), (kinds.evidence, chat.evidence)
    assert ("no editor in the app: ['example.unknown']" in kinds.evidence) == (c37 == "yellow")
    in_chat = actor.startswith("app:inline")
    assert f"{int(in_chat)} of 1 decisions" in chat.evidence
    assert f"at least once: {[operation] if in_chat else 'none'}" in kinds.evidence


def test_every_new_checks_sql_runs_on_an_empty_warehouse(guarded) -> None:
    """A renamed column or relation fails here, not as a yellow in production."""
    for check in contract_audit.CHECKS:
        name = check.__name__.split("_")[0]
        if name in {"c27", "c31", "c36"} or not (name in {"s4", "s5", "s6"} or re.fullmatch(r"c(2[3-9]|3\d)", name)):
            continue
        assert check().status != contract_audit.GREEN, name
