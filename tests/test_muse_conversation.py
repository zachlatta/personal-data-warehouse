"""Muse's daily chat copies become base_muse.events rows."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import re

import pytest

from personal_data_warehouse.agent_sessions_drive_ingest import AgentSessionsDriveIngestRunner
from personal_data_warehouse.muse_conversation import MUSE_CHAT_ENTRYPOINTS, is_conversation_copy, parse_conversation_copy
from personal_data_warehouse.muse_conversation_backfill import backfill
from personal_data_warehouse.pipeline_health import (
    MUSE_COPY_STOPPED_AFTER,
    MUSE_TRANSCRIPTS_MISSING,
    PipelineHealthCollector,
)
from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.test_agent_sessions_drive_ingest import claude_record, envelope

CHAT = "11111111-2222-4333-8444-555555555555"
ACCOUNT = "owner@example.com"
PATH = "workspace/proactivity/hidden_files/1790000000000-abc/conversation.md"
NOON = datetime(2026, 12, 20, 12, tzinfo=UTC)


def _message(number: int, label: str, at: datetime, message_id: str, text: str, *, quoted: bool = True) -> str:
    body = "\n".join(f"> {line}" if quoted else line for line in text.split("\n"))
    return f"## [source:{number}] {label}\n\n{at:%Y-%m-%dT%H:%M:%SZ} (UTC) · message_id: `{message_id}`\n\n{body}\n"


def _copy(*messages: str, title: str = "Main chat") -> str:
    summary = "## Summary of the earlier part\n\n> # Checkpoint\n> \n> Earlier the owner asked about kites.\n"
    return "\n".join([f"# {title}\n\nChat ID: {CHAT}\n", summary, *messages])


ASKED = _message(7, "user", NOON, "m-1", "how high can a kite fly?")
ANSWERED = _message(8, "assistant [NEW]", NOON + timedelta(seconds=9), "assistant-msg-m-1", "About 4,900 m.\n\n## Why\nWind.")
HANDED = _message(9, "Result handed back (scheduled task)", NOON + timedelta(hours=1), "cron-delivery:kites:1", "[HANDOFF] done")


def test_a_copy_parses_into_messages_with_their_own_ids_and_times() -> None:
    asked, answered, handed = parse_conversation_copy(_copy(ASKED, ANSWERED, HANDED))
    assert (asked.chat_id, asked.chat_title, asked.message_id, asked.label) == (CHAT, "Main chat", "m-1", "user")
    assert (asked.at, asked.text) == (NOON, "how high can a kite fly?")
    # "[NEW]" is about the job reading it, and a heading in a message is its text.
    assert (answered.label, answered.text) == ("assistant", "About 4,900 m.\n\n## Why\nWind.")
    assert handed.label == "Result handed back (scheduled task)"
    assert not any("Checkpoint" in m.text or m.truncated for m in (asked, answered, handed))


def test_an_unquoted_copy_with_sections_parses_the_same() -> None:
    content = (
        "# Conversation\n\nMessages since 2026-12-19T00:00:00Z (UTC), oldest first within each chat.\n\n"
        f"# New since the last research run · Side chat - Kites\n\nChat ID: {CHAT}\n\n"
        + _message(1, "assistant", NOON, "a", "first\n\n# not a chat", quoted=False)
        + "\n# Earlier · Main chat\n\nChat ID: other-chat\n\n"
        + _message(2, "user", NOON, "b", "second", quoted=False)
    )
    first, second = parse_conversation_copy(content)
    assert (first.chat_id, first.chat_title, first.text) == (CHAT, "Side chat - Kites", "first\n\n# not a chat")
    assert (second.chat_id, second.chat_title, second.text) == ("other-chat", "Main chat", "second")


def test_cut_text_is_marked_and_seq_survives_renumbering() -> None:
    cut = _message(3, "assistant", NOON, "a", "A long rep...[truncated 512 chars; content_sha256=00ff]")
    [message] = parse_conversation_copy(_copy(cut))
    [renumbered] = parse_conversation_copy(_copy(cut.replace("source:3", "source:44")))
    assert message.truncated and message.seq == renumbered.seq
    [later] = parse_conversation_copy(_copy(_message(1, "user", NOON + timedelta(seconds=1), "b", "x")))
    assert message.seq < later.seq


def test_only_the_copies_path_is_read() -> None:
    assert is_conversation_copy(PATH)
    assert not is_conversation_copy("workspace/goals/kites/files/conversation.md")
    assert not is_conversation_copy("workspace/proactivity/hidden_files/1/sent.md")


# --- through the warehouse ----------------------------------------------------


@pytest.fixture()
def warehouse():
    from tests.test_timeline import _postgres_url

    wh = open_test_warehouse(_postgres_url())
    try:
        wh.ensure_agent_sessions_tables()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


class _Logger:
    def __init__(self) -> None:
        self.warnings: list[str] = []

    def info(self, *args) -> None: ...

    def warning(self, message, *args) -> None:
        self.warnings.append(message % args)


def _file(content: str, *, path: str = PATH, deleted: bool = False, at: datetime = NOON) -> dict:
    return {
        "account": ACCOUNT,
        "device": "muse",
        "exported_at": at.isoformat(),
        "record_type": "muse_file",
        "record": {
            "path": path,
            "is_text": True,
            "content_text": content,
            "modified_at": at.isoformat(),
            "deleted": deleted,
        },
    }


def _event(session: str, seq: int, at: datetime, role: str, text: str, *, source: str = "runtime") -> dict:
    return {
        "account": ACCOUNT,
        "device": "muse",
        "exported_at": at.isoformat(),
        "record_type": "muse_event",
        "record": {
            "tool": "muse",
            "session_id": session,
            "seq": seq,
            "session": {"kind": "chat", "opening_source": source},
            "line": {
                "type": "item",
                "seq": seq,
                "source": source,
                "created_at": at.isoformat(),
                "item": {"type": "message", "role": role, "text": text},
            },
        },
    }


def _ingest(warehouse, *records: dict, now: datetime | None = None, logger: _Logger | None = None):
    return AgentSessionsDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [{"records": list(records)}],
        logger=logger or _Logger(),
        now=(lambda: now) if now else None,
    ).sync()


def _copied(warehouse) -> list[dict]:
    return warehouse._query_dicts(
        "SELECT * FROM @muse_events WHERE entrypoint = 'conversation_copy' ORDER BY seq"
    )


def test_daily_copies_land_once_on_arrival_even_when_deleted_in_the_same_run(warehouse) -> None:
    first = _copy(ASKED, ANSWERED)
    summary = _ingest(warehouse, _file(first), _file("", deleted=True, at=NOON + timedelta(minutes=1)))
    assert summary.events_written == 2
    other = PATH.replace("1790000000000", "1790000000001")
    _ingest(warehouse, _file(_copy(ASKED.replace("source:7", "source:2"), ANSWERED, HANDED), path=other))
    rows = _copied(warehouse)
    assert [(r["role"], r["occurred_at"], r["text"].split("\n")[0]) for r in rows] == [
        ("user", NOON, "how high can a kite fly?"),
        ("assistant", NOON + timedelta(seconds=9), "About 4,900 m."),
        ("system", NOON + timedelta(hours=1), "[HANDOFF] done"),
    ]
    assert {(r["session_id"], r["session_title"], r["account"]) for r in rows} == {
        (CHAT, "Muse Main chat (partial copy)", ACCOUNT)
    }
    assert json.loads(rows[0]["raw_json"])["message_id"] == "m-1"
    assert not any("kites." in r["text"] for r in rows)  # the summary


def test_messages_a_transcript_already_holds_are_left_out(warehouse) -> None:
    posted = _message(10, "assistant", NOON + timedelta(hours=2), "m-9", "Want a kite?")
    _ingest(
        warehouse,
        # The chat's transcript stops after the answer, whose text differs a little.
        _event("chat", 0, NOON + timedelta(milliseconds=300), "user", "how high can a kite fly?"),
        _event("chat", 1, NOON + timedelta(seconds=17), "assistant", "About 4,900 m. [[widget]]"),
        # A background session posted this one into the chat itself.
        _event("loop", 0, NOON + timedelta(hours=2, seconds=1), "assistant", "Want a kite?", source="runtime.feed"),
        # Background work at the time of a message it did not send covers nothing.
        _event("loop", 1, NOON + timedelta(hours=1, seconds=1), "assistant", "other", source="runtime.feed"),
        _file(_copy(ASKED, ANSWERED, HANDED, posted)),
    )
    assert [r["text"] for r in _copied(warehouse)] == ["[HANDOFF] done"]


def test_copied_turns_reach_the_timeline_with_zachs_words_as_self(warehouse) -> None:
    from tests.test_timeline import _engine, _ensure_all_source_tables

    _ensure_all_source_tables(warehouse)
    _ingest(warehouse, _file(_copy(ASKED, ANSWERED)))
    _engine(warehouse).run()
    rows = warehouse._query_dicts(
        "SELECT kind, priority::text AS priority, title, occurred_at FROM @timeline_events"
        " WHERE source = 'muse' AND kind <> 'muse_file' ORDER BY kind, occurred_at"
    )
    assert [(r["kind"], r["priority"], r["title"].split("\n")[0]) for r in rows] == [
        ("agent_session", "self", "Muse Main chat (partial copy)"),
        ("agent_turn", "self", "how high can a kite fly?"),
        ("agent_turn", "background", "About 4,900 m."),
    ]


WHOLE = _message(3, "assistant", NOON, "a", "A long reply about kites and wind.")
CUT = _message(4, "assistant", NOON, "a", "A long rep...[truncated 20 chars; content_sha256=00ff]")


@pytest.mark.parametrize("order", [(WHOLE, CUT), (CUT, WHOLE), (WHOLE, CUT, CUT), (CUT, WHOLE, CUT)])
@pytest.mark.parametrize("how", ["one run", "separate runs", "backfill"])
def test_a_cut_text_never_replaces_the_whole_one(warehouse, order, how) -> None:
    times = [NOON + timedelta(days=day) for day in range(1, len(order) + 1)]
    copies = [_file(_copy(message), at=at) for message, at in zip(order, times, strict=True)]
    if how == "one run":
        _ingest(warehouse, *copies)
    elif how == "separate runs":
        for copy in copies:
            _ingest(warehouse, copy)
    else:
        _ingest(warehouse, _file("", deleted=True))  # names the account and device
        for copy in copies:
            backfill(warehouse, saved=[copy["record"]], apply=True)
    [row] = _copied(warehouse)
    assert (row["text"], row["subtype"]) == ("A long reply about kites and wind.", "message")


def test_backfill_previews_then_writes_once(warehouse) -> None:
    _ingest(warehouse, _file(_copy(ASKED)))
    warehouse._command("DELETE FROM @muse_events")
    saved = [{"path": PATH + "x", "content_text": "", "modified_at": NOON.isoformat()}] + [
        {"path": PATH, "content_text": _copy(ASKED, ANSWERED), "modified_at": NOON.isoformat()}
    ]
    assert backfill(warehouse, saved=saved) == {
        "copies": 2, "messages": 2, "already_held": 0, "new": 2, "written": 0,
    }
    assert _copied(warehouse) == []
    for _ in range(2):
        assert backfill(warehouse, saved=saved, apply=True)["written"] == 2
        assert len(_copied(warehouse)) == 2


# --- health -------------------------------------------------------------------


def _muse_health(warehouse, *, copied_ago: timedelta | None, error: str) -> dict:
    now = datetime.now(tz=UTC)
    if copied_ago is not None:
        # Written now, as a backfill would: only the copy's own time counts.
        copy = _copy(_message(1, "user", now - copied_ago - timedelta(minutes=5), "m", "hello"))
        _ingest(warehouse, _file(copy, at=now - copied_ago), _file("", deleted=True, at=now), now=now)
    warehouse._command(
        "INSERT INTO @uploader_heartbeats"
        " (pipeline, device, ran_at, status, error, exit_code, duration_seconds, updated_at, sync_version)"
        " VALUES ('muse', 'muse', %s, 'error', %s, 1, 2, %s, 1)",
        (now, error, now),
    )
    PipelineHealthCollector(warehouse).run_all()
    return warehouse._query_dicts(
        "SELECT status, last_error FROM @marts_pipeline_health WHERE pipeline = 'muse'"
    )[0]


MISSING = f"pdw ingest muse: {MUSE_TRANSCRIPTS_MISSING}, but earlier runs shipped 9 in all"


@pytest.mark.parametrize(
    ("copied_ago", "error", "status", "says"),
    [
        (timedelta(hours=20), MISSING, "attention", "partial: only the messages in Muse's daily chat copy"),
        (MUSE_COPY_STOPPED_AFTER + timedelta(hours=1), MISSING, "failing", "no readable chat copy in the last 48 h"),
        (None, MISSING, "failing", "no readable chat copy in the last 48 h"),
        (timedelta(hours=20), "pdw ingest muse: http 401", "failing", "http 401"),
    ],
)
def test_a_partial_source_is_never_ok_and_turns_red_when_it_stops(warehouse, copied_ago, error, status, says) -> None:
    from tests.test_pipeline_health import _provision_every_table

    _provision_every_table(warehouse)
    row = _muse_health(warehouse, copied_ago=copied_ago, error=error)
    assert row["status"] == status
    assert row["last_error"].startswith(says) or says in row["last_error"]


UNREADABLE = _copy(ASKED, ANSWERED).replace("message_id:", "msg:")
PARTLY_READABLE = _copy(ASKED, ANSWERED.replace("message_id:", "msg:"))


@pytest.mark.parametrize(
    ("content", "says"),
    [
        (UNREADABLE, "no message in it could be read"),
        ("# Main chat\n", "no message in it could be read"),
        (PARTLY_READABLE, "1 of its 2 messages could not be read"),
    ],
)
def test_a_copy_that_cannot_be_read_is_failing_and_logged(warehouse, content, says) -> None:
    from tests.test_pipeline_health import _provision_every_table

    _provision_every_table(warehouse)
    now, logger = datetime.now(tz=UTC), _Logger()
    # Yesterday's copy was fine, which must not hide today's.
    good = PATH.replace("1790000000000", "1780000000000")
    _ingest(warehouse, _file(_copy(HANDED), path=good, at=now - timedelta(hours=25)), now=now)
    _ingest(warehouse, _file(content, at=now - timedelta(hours=1)), now=now, logger=logger)
    assert [warning.endswith(says) for warning in logger.warnings] == [True]
    row = _muse_health(warehouse, copied_ago=None, error=MISSING)
    assert (row["status"], says in row["last_error"]) == ("failing", True)


@pytest.mark.parametrize(
    "impossible", ["2026-13-20T12:00:09Z", "2026-02-30T12:00:09Z", "2026-12-20T25:00:09Z", "9999-12-31T23:59:59Z"]
)
def test_an_impossible_date_costs_only_its_own_message(warehouse, impossible) -> None:
    from tests.test_pipeline_health import _provision_every_table

    _provision_every_table(warehouse)
    now, logger = datetime.now(tz=UTC), _Logger()
    bad = ANSWERED.replace(f"{NOON + timedelta(seconds=9):%Y-%m-%dT%H:%M:%SZ}", impossible)
    assert impossible in bad
    prompt = {
        "type": "user",
        "message": {"role": "user", "content": "fold a paper kite"},
        "uuid": "u1",
        "timestamp": NOON.isoformat(),
    }
    _ingest(
        warehouse,
        _file(_copy(ASKED, bad, HANDED), at=now - timedelta(hours=1)),
        envelope(claude_record(prompt, seq=0), tool="claude_code"),
        now=now,
        logger=logger,
    )
    [other] = warehouse._query_dicts("SELECT text FROM @claude_code_events")
    assert other["text"] == "fold a paper kite"
    assert [row["text"] for row in _copied(warehouse)] == ["how high can a kite fly?", "[HANDOFF] done"]
    says = "1 of its 3 messages could not be read"
    assert [warning.endswith(says) for warning in logger.warnings] == [True]
    row = _muse_health(warehouse, copied_ago=None, error=MISSING)
    assert (row["status"], says in row["last_error"]) == ("failing", True)


def test_a_copy_whose_messages_are_all_held_still_counts(warehouse) -> None:
    from tests.test_pipeline_health import _provision_every_table

    _provision_every_table(warehouse)
    now, logger = datetime.now(tz=UTC), _Logger()
    _ingest(
        warehouse,
        _event("chat", 0, NOON, "user", "how high can a kite fly?"),
        _file(_copy(ASKED), at=now - timedelta(hours=1)),
        now=now,
        logger=logger,
    )
    assert _copied(warehouse) == [] and logger.warnings == []
    row = _muse_health(warehouse, copied_ago=None, error=MISSING)
    assert row["status"] == "attention"
    assert row["last_error"].startswith("partial:")


def test_the_health_rule_matches_the_uploaders_error() -> None:
    source = Path(__file__).parents[1] / "app/internal/uploaders/muse/missing.go"
    assert f'"{MUSE_TRANSCRIPTS_MISSING}, but' in source.read_text()


def test_the_chat_entrypoints_match_the_uploaders() -> None:
    source = (Path(__file__).parents[1] / "app/internal/uploaders/agentsessions/muse.go").read_text()
    declared = source.split("var museChatSources = map[string]bool{", 1)[1].split("}", 1)[0]
    assert set(re.findall(r'"([^"]+)":', declared)) == set(MUSE_CHAT_ENTRYPOINTS)
