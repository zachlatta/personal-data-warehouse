"""Tests for Intelligence bot metadata, turn joining, container transcripts, and redaction."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import re
from typing import Any

import pytest

from personal_data_warehouse.intelligence_sync import (
    EPOCH,
    IntelligenceSyncRunner,
    intelligence_session_id_for_turn,
    normalize_bot_message_row,
    normalize_bot_row,
    normalize_bot_turn_row,
    normalize_transcript_entry_row,
)
from personal_data_warehouse.schema import AGENT_SESSION_EVENT_COLUMNS
from personal_data_warehouse.timeline import TimelineSyncEngine, adapter_by_name
from tests.local_test_runtime import provisions_template
from tests.test_postgres_warehouse import _default_row, warehouse  # noqa: F401 - fixture

_REDACTED_RE = re.compile(r"\[REDACTED:[a-z_]+:[0-9a-f]{6}\]")

_BOT_A_ID = "11111111-1111-4111-8111-111111111111"
_BOT_B_ID = "22222222-2222-4222-8222-222222222222"
_BOT_C_ID = "33333333-3333-4333-8333-333333333333"
_THREAD_A = "aaaa1111-1111-4111-8111-111111111111"
_ROUTINE_A = "bbbb1111-1111-4111-8111-111111111111"
_TURN_PASEO_1 = "cccc1111-1111-4111-8111-111111111111"
_TURN_PASEO_2 = "cccc2222-2222-4222-8222-222222222222"
_TURN_CONTAINER = "dddd1111-1111-4111-8111-111111111111"
_TURN_GAP_OLD = "eeee1111-1111-4111-8111-111111111111"


class FakeIntelligenceSqlClient:
    """In-memory stub for IntelligenceSqlClient.query()."""

    def __init__(
        self,
        *,
        bots: list[dict[str, Any]] | None = None,
        turns: list[dict[str, Any]] | None = None,
        messages: list[dict[str, Any]] | None = None,
        transcript_entries: list[dict[str, Any]] | None = None,
    ) -> None:
        self.bots = list(bots or [])
        self.turns = list(turns or [])
        self.messages = list(messages or [])
        self.transcript_entries = list(transcript_entries or [])
        self.queries: list[str] = []

    def query(self, sql: str, *, limit: int = 1000) -> tuple[list[dict[str, Any]], bool]:
        self.queries.append(sql)
        normalized = " ".join(sql.split())
        if "FROM bot_turns ORDER BY created_at DESC LIMIT 1" in normalized:
            if not self.turns:
                return [], False
            newest = max(self.turns, key=lambda r: str(r.get("created_at") or ""))
            return [{"id": newest["id"], "created_at": newest["created_at"]}], False
        if "FROM bots" in normalized:
            return self.bots[:limit], len(self.bots) > limit
        if "FROM bot_turns" in normalized:
            # Handle incremental cursor simply by returning matching rows.
            rows = []
            for t in self.turns:
                sort_ts = max(
                    str(t.get(k) or t.get("created_at") or "")
                    for k in ("created_at", "started_at", "finished_at", "settled_at")
                )
                row = dict(t)
                row["sort_ts"] = sort_ts
                rows.append(row)
            rows.sort(key=lambda r: (r["sort_ts"], r["id"]))
            if "WHERE (" in normalized:
                # Extract the cursor tuple if present for pagination tests.
                m = re.search(r"> \('([^']+)'::timestamptz, '([^']*)'\)", normalized)
                if m:
                    c_ts, c_id = m.group(1), m.group(2)
                    rows = [r for r in rows if (r["sort_ts"], r["id"]) > (c_ts, c_id)]
            return rows[:limit], len(rows) > limit
        if "FROM bot_messages" in normalized:
            m = re.search(r"WHERE id > (\d+)", normalized)
            after_id = int(m.group(1)) if m else 0
            rows = [r for r in self.messages if int(r["id"]) > after_id]
            rows.sort(key=lambda r: int(r["id"]))
            return rows[:limit], len(rows) > limit
        if "FROM transcript_entries" in normalized:
            m_agent = re.search(r"agent_id = '([^']+)'", normalized)
            m_seq = re.search(r"seq_start > (-?\d+)", normalized)
            agent_id = m_agent.group(1) if m_agent else ""
            after_seq = int(m_seq.group(1)) if m_seq else -1
            rows = [
                r
                for r in self.transcript_entries
                if r.get("agent_id") == agent_id and int(r.get("seq_start", 0)) > after_seq
            ]
            rows.sort(key=lambda r: (int(r["seq_start"]), int(r["seq_end"])))
            return rows[:limit], len(rows) > limit
        raise AssertionError(f"Unexpected query: {normalized}")


@provisions_template
def _provision(wh):
    wh.ensure_agent_sessions_tables()
    wh.ensure_intelligence_tables()
    wh.ensure_timeline_tables()
    wh.ensure_pipeline_health_tables()


def test_normalizers_redact_credentials_and_preserve_structure() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    fake_secret = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8"

    msg = normalize_bot_message_row(
        {
            "id": 7,
            "bot_id": _BOT_A_ID,
            "thread_id": _THREAD_A,
            "turn_id": _TURN_PASEO_1,
            "role": "user",
            "origin_class": "owner",
            "author": "account:owner",
            "body": f"Please rotate token {fake_secret} now",
            "created_at": "2026-06-01T11:55:00Z",
            "steered_at": None,
        },
        account="owner@example.com",
        now=now,
        sync_version=1,
    )
    assert fake_secret not in msg["body"]
    assert fake_secret not in msg["raw_json"]
    assert _REDACTED_RE.search(msg["body"])
    assert msg["steered_at"] == EPOCH

    turn = {
        "turn_id": _TURN_CONTAINER,
        "bot_id": _BOT_B_ID,
        "kind": "routine",
        "runtime": "container",
        "host": "worker-1",
        "agent_id": "agent-container-1",
        "container_id": "ir-dddd11111111-g1",
        "model": "claude-sonnet-5-5",
        "created_at": now,
    }
    tool_row = normalize_transcript_entry_row(
        {
            "host": "worker-1",
            "agent_id": "agent-container-1",
            "seq_start": 2,
            "seq_end": 2,
            "kind": "tool_call",
            "tool": "bash",
            "item": {
                "type": "tool_call",
                "name": "bash",
                "input": {"cmd": f"export TOKEN={fake_secret}"},
                "output": f"leaked {fake_secret}",
                "status": "completed",
            },
            "at": "2026-06-01T11:56:00Z",
        },
        turn=turn,
        bot_slug="demo-bot",
        account="owner@example.com",
        now=now,
        sync_version=1,
    )
    assert tool_row["source"] == "intelligence"
    assert tool_row["session_id"] == f"bot-turn-{_TURN_CONTAINER}"
    assert tool_row["entrypoint"] == "intelligence_run"
    assert tool_row["is_sidechain"] == 1
    assert tool_row["role"] == "assistant"
    assert tool_row["subtype"] == "tool_use"
    assert tool_row["tool_name"] == "bash"
    assert fake_secret not in tool_row["tool_input_json"]
    assert fake_secret not in tool_row["tool_result_json"]
    assert fake_secret not in tool_row["raw_json"]
    assert _REDACTED_RE.search(tool_row["tool_input_json"])


def test_intelligence_session_id_for_turn_splits_container_and_paseo() -> None:
    assert (
        intelligence_session_id_for_turn({"turn_id": "t1", "runtime": "container", "agent_id": "a1", "host": "h1"})
        == "bot-turn-t1"
    )
    assert (
        intelligence_session_id_for_turn({"turn_id": "t2", "runtime": "paseo", "agent_id": "a2", "host": "h1"})
        == "bot-agent-h1-a2"
    )


def test_sync_joins_v1_paseo_warm_sessions_ingests_v2_container_and_flags_2h_gaps(warehouse) -> None:
    _provision(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t1_start = now - timedelta(minutes=30)
    t1_end = now - timedelta(minutes=28)
    t2_start = now - timedelta(minutes=25)
    t2_end = now - timedelta(minutes=22)
    c_start = now - timedelta(minutes=15)
    c_end = now - timedelta(minutes=14)
    old_start = now - timedelta(hours=4)
    old_end = now - timedelta(hours=3, minutes=55)

    # Seed one warm V1 Paseo Claude Code session covering BOTH _TURN_PASEO_1 and _TURN_PASEO_2,
    # plus one unrelated non-bot session.
    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="paseo-warm-session-1",
                event_uuid="ev-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t1_start + timedelta(seconds=2),
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                model="claude-opus-5-5",
                entrypoint="sdk-cli",
                text="Run turn one check",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="paseo-warm-session-1",
                event_uuid="ev-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t2_end - timedelta(seconds=2),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                model="claude-opus-5-5",
                entrypoint="sdk-cli",
                text="Turn two complete",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="human-session-1",
                event_uuid="ev-h1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t1_start,
                role="user",
                event_type="user",
                subtype="message",
                cwd="/home/dev/projects/example-app",
                model="claude-opus-5-5",
                entrypoint="cli",
                text="Help me refactor tests",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    fake_secret = "sk-testsecretvalue1234567890abcdef"
    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "ops-bot",
                "name": "Ops Bot",
                "role": "Handles operational routines",
                "is_primary": False,
                "template": "monitor",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "model": "claude-opus-5-5",
                "created_at": old_start.isoformat(),
                "updated_at": now.isoformat(),
                "deleted_at": None,
            },
            {
                "id": _BOT_B_ID,
                "slug": "demo-bot",
                "name": "Demo Container Bot",
                "role": "Runs in ephemeral containers",
                "is_primary": False,
                "template": "blank",
                "status": "active",
                "runtime": "container",
                "host": "worker-1",
                "provider": "claude",
                "model": "claude-sonnet-5-5",
                "created_at": old_start.isoformat(),
                "updated_at": now.isoformat(),
                "deleted_at": None,
            },
            {
                "id": _BOT_C_ID,
                "slug": "helper-bot",
                "name": "Helper Bot With Gap",
                "role": "Tests missing transcript alerting",
                "is_primary": False,
                "template": "blank",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "model": "claude-sonnet-5-5",
                "created_at": old_start.isoformat(),
                "updated_at": now.isoformat(),
                "deleted_at": None,
            },
        ],
        turns=[
            {
                "id": _TURN_PASEO_1,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "model_class": "foreground",
                "status": "succeeded",
                "outcome": "replied",
                "replied": True,
                "host": "dev-host",
                "agent_id": "paseo-agent-a",
                "runtime": "paseo",
                "provider": "claude",
                "model": "claude-opus-5-5",
                "reused_agent": False,
                "created_at": t1_start.isoformat(),
                "started_at": t1_start.isoformat(),
                "finished_at": t1_end.isoformat(),
            },
            {
                "id": _TURN_PASEO_2,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "routine",
                "model_class": "background",
                "routine_id": _ROUTINE_A,
                "status": "succeeded",
                "outcome": "no_change",
                "replied": False,
                "host": "dev-host",
                "agent_id": "paseo-agent-a",
                "runtime": "paseo",
                "provider": "claude",
                "model": "claude-opus-5-5",
                "reused_agent": True,
                "created_at": t2_start.isoformat(),
                "started_at": t2_start.isoformat(),
                "finished_at": t2_end.isoformat(),
            },
            {
                "id": _TURN_CONTAINER,
                "bot_id": _BOT_B_ID,
                "thread_id": _THREAD_A,
                "kind": "routine",
                "model_class": "background",
                "routine_id": _ROUTINE_A,
                "status": "succeeded",
                "outcome": "done",
                "replied": True,
                "host": "worker-1",
                "agent_id": "container-agent-b",
                "runtime": "container",
                "container_id": "ir-dddd11111111-g1",
                "provider": "claude",
                "model": "claude-sonnet-5-5",
                "created_at": c_start.isoformat(),
                "started_at": c_start.isoformat(),
                "finished_at": c_end.isoformat(),
            },
            {
                "id": _TURN_GAP_OLD,
                "bot_id": _BOT_C_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "model_class": "foreground",
                "status": "succeeded",
                "outcome": "replied",
                "replied": True,
                "host": "dev-host",
                "agent_id": "",
                "runtime": "paseo",
                "provider": "claude",
                "model": "claude-sonnet-5-5",
                "created_at": old_start.isoformat(),
                "started_at": old_start.isoformat(),
                "finished_at": old_end.isoformat(),
            },
        ],
        messages=[
            {
                "id": 10,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "turn_id": _TURN_PASEO_1,
                "role": "user",
                "origin_class": "owner",
                "author": "account:owner",
                "body": f"Check deploy key {fake_secret}",
                "created_at": t1_start.isoformat(),
                "steered_at": None,
            },
            {
                "id": 11,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "turn_id": _TURN_PASEO_1,
                "role": "bot",
                "origin_class": "bot",
                "author": f"turn:{_TURN_PASEO_1}",
                "body": "Deployment is healthy.",
                "created_at": t1_end.isoformat(),
                "steered_at": None,
            },
        ],
        transcript_entries=[
            {
                "host": "worker-1",
                "agent_id": "container-agent-b",
                "seq_start": 1,
                "seq_end": 1,
                "kind": "user_message",
                "text": "Run container health check",
                "item": {"type": "user_message", "text": "Run container health check"},
                "at": c_start.isoformat(),
            },
            {
                "host": "worker-1",
                "agent_id": "container-agent-b",
                "seq_start": 2,
                "seq_end": 2,
                "kind": "assistant_message",
                "text": f"All checks passed (ignored {fake_secret})",
                "item": {"type": "assistant_message", "text": f"All checks passed (ignored {fake_secret})"},
                "at": c_end.isoformat(),
            },
        ],
    )

    runner = IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com")
    summary = runner.sync(now=now)
    assert summary.bots_written == 3
    assert summary.turns_written == 4
    assert summary.messages_written == 2
    assert summary.events_written == 2
    assert summary.container_turns_synced == 1

    # 1. Verify marts_ai_conversations.sessions tags bot_id / bot_slug cleanly.
    sessions = {
        (r["source"], r["session_id"]): r
        for r in warehouse._query_dicts(
            "SELECT source, session_id, bot_id, bot_slug FROM @clean_agent_sessions"
        )
    }
    assert sessions[("claude_code", "paseo-warm-session-1")]["bot_id"] == _BOT_A_ID
    assert sessions[("claude_code", "paseo-warm-session-1")]["bot_slug"] == "ops-bot"
    assert sessions[("intelligence", f"bot-turn-{_TURN_CONTAINER}")]["bot_id"] == _BOT_B_ID
    assert sessions[("intelligence", f"bot-turn-{_TURN_CONTAINER}")]["bot_slug"] == "demo-bot"
    assert sessions[("claude_code", "human-session-1")]["bot_id"] is None
    assert sessions[("claude_code", "human-session-1")]["bot_slug"] is None

    # 2. Verify marts_ai_conversations.bot_turns joins V1 warm turns AND V2 container turn.
    turns = {
        r["bot_turn_id"]: r
        for r in warehouse._query_dicts("SELECT * FROM @ai_conversation_bot_turns")
    }
    assert turns[_TURN_PASEO_1]["bot_slug"] == "ops-bot"
    assert turns[_TURN_PASEO_1]["session_source"] == "claude_code"
    assert turns[_TURN_PASEO_1]["session_id"] == "paseo-warm-session-1"
    assert turns[_TURN_PASEO_1]["match_method"] == "paseo_cwd_window"
    assert turns[_TURN_PASEO_1]["has_pdw_session"] == 1
    assert turns[_TURN_PASEO_1]["running_at"] is None  # epoch translated to NULL

    assert turns[_TURN_PASEO_2]["bot_slug"] == "ops-bot"
    assert turns[_TURN_PASEO_2]["routine_id"] == _ROUTINE_A
    assert turns[_TURN_PASEO_2]["turn_kind"] == "routine"
    assert turns[_TURN_PASEO_2]["session_id"] == "paseo-warm-session-1"
    assert turns[_TURN_PASEO_2]["has_pdw_session"] == 1

    assert turns[_TURN_CONTAINER]["bot_slug"] == "demo-bot"
    assert turns[_TURN_CONTAINER]["session_source"] == "intelligence"
    assert turns[_TURN_CONTAINER]["session_id"] == f"bot-turn-{_TURN_CONTAINER}"
    assert turns[_TURN_CONTAINER]["match_method"] == "direct_intelligence"
    assert turns[_TURN_CONTAINER]["has_pdw_session"] == 1

    assert turns[_TURN_GAP_OLD]["bot_slug"] == "helper-bot"
    assert turns[_TURN_GAP_OLD]["match_method"] == "unmatched"
    assert turns[_TURN_GAP_OLD]["has_pdw_session"] == 0

    # 3. Verify marts_ai_conversations.bot_session_coverage flags the >2h gap.
    coverage = {
        r["bot_slug"]: r
        for r in warehouse._query_dicts("SELECT * FROM @ai_conversation_bot_session_coverage")
    }
    assert coverage["ops-bot"]["total_turns"] == 2
    assert coverage["ops-bot"]["matched_turns"] == 2
    assert coverage["ops-bot"]["distinct_pdw_sessions"] == 1
    assert coverage["ops-bot"]["unmatched_finished_older_than_2h"] == 0
    assert coverage["ops-bot"]["status"] == "ok"

    assert coverage["demo-bot"]["total_turns"] == 1
    assert coverage["demo-bot"]["matched_turns"] == 1
    assert coverage["demo-bot"]["unmatched_finished_older_than_2h"] == 0
    assert coverage["demo-bot"]["status"] == "ok"

    assert coverage["helper-bot"]["total_turns"] == 1
    assert coverage["helper-bot"]["matched_turns"] == 0
    assert coverage["helper-bot"]["unmatched_finished_older_than_2h"] == 1
    assert coverage["helper-bot"]["status"] == "failing"

    # 4. Verify credential redaction in Postgres rows.
    msg_bodies = [r[0] for r in warehouse._query("SELECT body FROM @intelligence_bot_messages")]
    assert all(fake_secret not in b for b in msg_bodies)
    assert any(_REDACTED_RE.search(b) for b in msg_bodies)

    ev_texts = [r[0] for r in warehouse._query("SELECT text FROM @intelligence_events")]
    assert all(fake_secret not in t for t in ev_texts)
    assert any(_REDACTED_RE.search(t) for t in ev_texts)

    # 5. Verify timeline priority classification:
    #    - container transcript session & turns -> background
    #    - owner bot_message -> self; bot reply -> background
    engine = TimelineSyncEngine(
        source_url=warehouse._database_url,
        source_schema=warehouse._schema,
        dest_schema=warehouse._schema,
        adapters=(
            adapter_by_name("agent_session"),
            adapter_by_name("agent_session_turn"),
            adapter_by_name("intelligence_bot_message"),
        ),
    )
    try:
        engine.run()
    finally:
        engine.close()

    tl_rows = warehouse._query_dicts(
        "SELECT adapter, event_id, priority FROM @timeline_events WHERE adapter IN ('agent_session', 'agent_session_turn', 'intelligence_bot_message')"
    )
    container_rows = [r for r in tl_rows if f"bot-turn-{_TURN_CONTAINER}" in r["event_id"]]
    assert container_rows
    assert all(r["priority"] == "background" for r in container_rows)

    msg_priorities = {
        r["event_id"]: r["priority"]
        for r in tl_rows
        if r["adapter"] == "intelligence_bot_message"
    }
    assert msg_priorities["owner@example.com|10"] == "self"
    assert msg_priorities["owner@example.com|11"] == "background"
