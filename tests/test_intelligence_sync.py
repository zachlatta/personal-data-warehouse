"""Tests for Intelligence bot metadata, turn joining, container transcripts, and redaction."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import re
from typing import Any

import pytest
import requests

from personal_data_warehouse.intelligence_sync import (
    EPOCH,
    IntelligenceError,
    IntelligenceSqlClient,
    IntelligenceSyncRunner,
    intelligence_session_id_for_turn,
    normalize_bot_message_row,
    normalize_bot_row,
    normalize_bot_turn_row,
    normalize_transcript_entry_row,
)
from personal_data_warehouse.schema import AGENT_SESSION_EVENT_COLUMNS
from personal_data_warehouse.timeline import TimelineSyncEngine, adapter_by_name
from tests.test_postgres_warehouse import _default_row, warehouse  # noqa: F401 - fixture
from tests.warehouse_setup import provision_every_table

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
        devboxes: list[dict[str, Any]] | None = None,
    ) -> None:
        self.devboxes = list(devboxes or [])
        self.bots = list(bots or [])
        self.turns = list(turns or [])
        self.messages = list(messages or [])
        self.transcript_entries = list(transcript_entries or [])
        self.queries: list[str] = []

    def query(self, sql: str, *, limit: int = 1000) -> tuple[list[dict[str, Any]], bool]:
        self.queries.append(sql)
        normalized = " ".join(sql.split())
        if "FROM information_schema.columns" in normalized:
            return [{"table_name": "bot_turns", "column_name": name} for name in ("id", "workspace_id")], False
        if "FROM hosts h" in normalized:
            return [], False
        if "FROM bot_turns ORDER BY created_at DESC LIMIT 1" in normalized:
            if not self.turns:
                return [], False
            newest = max(self.turns, key=lambda r: str(r.get("created_at") or ""))
            return [{"id": newest["id"], "created_at": newest["created_at"]}], False
        if "FROM devbox_instances" in normalized:
            return self.devboxes[:limit], len(self.devboxes) > limit
        if "FROM bots" in normalized:
            return self.bots[:limit], len(self.bots) > limit
        if "FROM bot_turns" in normalized:
            rows = []
            for t in self.turns:
                sort_ts = max(
                    str(t.get(k) or t.get("created_at") or "")
                    for k in ("created_at", "started_at", "finished_at", "settled_at")
                )
                row = dict(t)
                row["sort_ts"] = sort_ts
                rows.append(row)
            if "WHERE status IN (" in normalized:
                statuses = set(re.findall(r"'([^']+)'", normalized.split("WHERE status IN (", 1)[1].split(")", 1)[0]))
                rows = [r for r in rows if r.get("status") in statuses]
                if m := re.search(r"id::text > '([^']*)'", normalized):
                    rows = [r for r in rows if r["id"] > m.group(1)]
                rows.sort(key=lambda r: r["id"])
                return rows[:limit], len(rows) > limit
            rows.sort(key=lambda r: (r["sort_ts"], r["id"]))
            if "WHERE (" in normalized:
                # Extract the cursor tuple if present for pagination tests.
                m = re.search(r"> \('([^']+)'::timestamptz, '([^']*)'\)", normalized)
                if m:
                    c_ts, c_id = m.group(1), m.group(2)
                    rows = [r for r in rows if (r["sort_ts"], r["id"]) > (c_ts, c_id)]
            return rows[:limit], len(rows) > limit
        if "FROM bot_messages" in normalized:
            rows = list(self.messages)
            if m := re.search(r"\bid > (\d+)", normalized):
                rows = [r for r in rows if int(r["id"]) > int(m.group(1))]
            if m := re.search(r"\bid <= (\d+)", normalized):
                rows = [r for r in rows if int(r["id"]) <= int(m.group(1))]
            if m := re.search(r"created_at >= '([^']+)'::timestamptz", normalized):
                cutoff = datetime.fromisoformat(m.group(1))
                rows = [r for r in rows if datetime.fromisoformat(str(r["created_at"])) >= cutoff]
            if m := re.search(r"turn_id::text IN \(([^)]*)\)", normalized):
                turn_ids = set(re.findall(r"'([^']+)'", m.group(1)))
                rows = [r for r in rows if r.get("turn_id") in turn_ids]
            if m := re.search(r"\bid IN \(([^)]*)\)", normalized):
                msg_ids = {int(x) for x in re.findall(r"\d+", m.group(1))}
                rows = [r for r in rows if int(r["id"]) in msg_ids]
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


@pytest.mark.parametrize("rows,truncated", [([], False), ([{"name": "host-alpha"}], True), ([{}], False)])
def test_incomplete_host_inventory_is_never_published(rows, truncated):
    class Client:
        def query(self, sql, *, limit):
            return rows, truncated

    class Warehouse:
        def load_intelligence_hosts(self, account):
            return {}

    runner = IntelligenceSyncRunner(warehouse=Warehouse(), client=Client(), account="a@x.test")
    assert "host list" in runner._sync_hosts(datetime(2025, 1, 1, tzinfo=UTC), 1)


@pytest.mark.parametrize("answer", ["refused header", "HTTP 400", "error payload"])
def test_a_client_error_never_carries_the_key(answer):
    key = "example-host-key-0123456789"

    class Response:
        status_code = 400 if answer == "HTTP 400" else 200
        text = f"statement timeout {key}"

        def json(self):
            return {"error": self.text}

    class Session:
        def post(self, url, **_):
            if answer == "refused header":
                raise requests.exceptions.InvalidHeader(f"statement timeout {key}")
            return Response()

    client = IntelligenceSqlClient(base_url="https://intelligence.example.com", api_key=key, session=Session())
    with pytest.raises(IntelligenceError, match="statement timeout") as raised:
        client.query("SELECT 1")
    assert key not in str(raised.value) and raised.value.__cause__ is None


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
    provision_every_table(warehouse)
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


def test_container_claude_and_codex_host_copy_sessions_match_and_tag_without_transcript_entries(
    warehouse,
) -> None:
    """M1: V2 container Claude/Codex transcripts copied to host disk (cwd=/work/bot, plain UUID)
    must match bot_turns, tag marts_ai_conversations.sessions, and satisfy coverage even when
    Intelligence transcript_entries has no rows for the container daemon.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    c1_start = now - timedelta(hours=3)
    c1_end = c1_start + timedelta(minutes=2)
    c2_start = now - timedelta(hours=2, minutes=30)
    c2_end = c2_start + timedelta(minutes=3)
    other_start = now - timedelta(hours=6)
    other_end = other_start + timedelta(minutes=5)

    claude_uuid = "99991111-1111-4111-8111-111111111111"
    codex_uuid = "99992222-2222-4222-8222-222222222222"
    workflow_uuid = "99993333-3333-4333-8333-333333333333"
    turn_claude = "ffff1111-1111-4111-8111-111111111111"
    turn_codex = "ffff2222-2222-4222-8222-222222222222"

    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=claude_uuid,
                event_uuid="cc-1",
                account="owner@example.com",
                device="worker-1",
                seq=1,
                occurred_at=c1_start + timedelta(seconds=3),
                role="user",
                event_type="user",
                subtype="message",
                cwd="/work/bot",
                model="claude-sonnet-5-5",
                entrypoint="sdk-cli",
                text="Run scheduled container check",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=claude_uuid,
                event_uuid="cc-2",
                account="owner@example.com",
                device="worker-1",
                seq=2,
                occurred_at=c1_end - timedelta(seconds=2),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd="/work/bot",
                model="claude-sonnet-5-5",
                entrypoint="sdk-cli",
                text="Container check complete",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="codex",
                session_id=codex_uuid,
                event_uuid="cx-1",
                account="owner@example.com",
                device="worker-1",
                seq=1,
                occurred_at=c2_start + timedelta(seconds=2),
                role="user",
                event_type="user",
                subtype="message",
                cwd="/work/bot",
                model="gpt-5-codex",
                entrypoint="codex_exec",
                text="Inspect repository state",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="codex",
                session_id=codex_uuid,
                event_uuid="cx-2",
                account="owner@example.com",
                device="worker-1",
                seq=2,
                occurred_at=c2_end - timedelta(seconds=1),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd="/work/bot",
                model="gpt-5-codex",
                entrypoint="codex_exec",
                text="State verified",
                ingested_at=now,
                sync_version=1,
            ),
            # Unrelated non-bot V2 workflow container session: must NOT be tagged.
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=workflow_uuid,
                event_uuid="wf-1",
                account="owner@example.com",
                device="worker-1",
                seq=1,
                occurred_at=other_start,
                role="user",
                event_type="user",
                subtype="message",
                cwd="/work/desk",
                model="claude-sonnet-5-5",
                entrypoint="sdk-cli",
                text="Unrelated workflow task",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=workflow_uuid,
                event_uuid="wf-2",
                account="owner@example.com",
                device="worker-1",
                seq=2,
                occurred_at=other_end,
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd="/work/desk",
                model="claude-sonnet-5-5",
                entrypoint="sdk-cli",
                text="Done",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_B_ID,
                "slug": "demo-bot",
                "name": "Demo Container Bot",
                "role": "Container bot",
                "is_primary": False,
                "template": "blank",
                "status": "active",
                "runtime": "container",
                "host": "worker-1",
                "provider": "claude",
                "model": "claude-sonnet-5-5",
                "created_at": other_start.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": turn_claude,
                "bot_id": _BOT_B_ID,
                "thread_id": _THREAD_A,
                "kind": "routine",
                "model_class": "background",
                "status": "succeeded",
                "outcome": "done",
                "host": "worker-1",
                "agent_id": "container-daemon-agent-1",
                "runtime": "container",
                "container_id": "ir-ffff11111111-g1",
                "provider": "claude",
                "model": "claude-sonnet-5-5",
                "created_at": c1_start.isoformat(),
                "started_at": c1_start.isoformat(),
                "finished_at": c1_end.isoformat(),
            },
            {
                "id": turn_codex,
                "bot_id": _BOT_B_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "model_class": "foreground",
                "status": "succeeded",
                "outcome": "replied",
                "host": "worker-1",
                "agent_id": "container-daemon-agent-2",
                "runtime": "container",
                "container_id": "ir-ffff22222222-g1",
                "provider": "codex",
                "model": "gpt-5-codex",
                "created_at": c2_start.isoformat(),
                "started_at": c2_start.isoformat(),
                "finished_at": c2_end.isoformat(),
            },
        ],
        transcript_entries=[],
    )

    summary = IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    assert summary.events_written == 0

    turns = {
        r["bot_turn_id"]: r
        for r in warehouse._query_dicts("SELECT * FROM @ai_conversation_bot_turns")
    }
    assert turns[turn_claude]["session_source"] == "claude_code"
    assert turns[turn_claude]["session_id"] == claude_uuid
    assert turns[turn_claude]["match_method"] == "container_export"
    assert turns[turn_claude]["has_pdw_session"] == 1

    assert turns[turn_codex]["session_source"] == "codex"
    assert turns[turn_codex]["session_id"] == codex_uuid
    assert turns[turn_codex]["match_method"] == "container_export"
    assert turns[turn_codex]["has_pdw_session"] == 1

    sessions = {
        (r["source"], r["session_id"]): r
        for r in warehouse._query_dicts("SELECT source, session_id, bot_id, bot_slug FROM @clean_agent_sessions")
    }
    assert sessions[("claude_code", claude_uuid)]["bot_id"] == _BOT_B_ID
    assert sessions[("claude_code", claude_uuid)]["bot_slug"] == "demo-bot"
    assert sessions[("codex", codex_uuid)]["bot_id"] == _BOT_B_ID
    assert sessions[("codex", codex_uuid)]["bot_slug"] == "demo-bot"
    assert sessions[("claude_code", workflow_uuid)]["bot_id"] is None
    assert sessions[("claude_code", workflow_uuid)]["bot_slug"] is None

    cov = warehouse._query_dicts("SELECT * FROM @ai_conversation_bot_session_coverage WHERE bot_slug = 'demo-bot'")[0]
    assert cov["matched_turns"] == 2
    assert cov["unmatched_finished_older_than_2h"] == 0
    assert cov["status"] == "ok"


def test_overlapping_v1_agents_match_one_to_one_without_duplicate_session_claims(warehouse) -> None:
    """M2: Two warm V1 Paseo agents of the same bot overlapping in time must each map 1:1
    to their own PDW session so all of an agent's turns land on one session and no session
    is claimed by two agents.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=1)

    # Session A: [t0, t0+10m]; Session B: [t0+2m, t0+12m] (8-minute overlap, same bot/host/provider)
    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-overlap-a",
                event_uuid="oa-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + timedelta(seconds=1),
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text="Agent A turn 1",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-overlap-a",
                event_uuid="oa-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(minutes=10) - timedelta(seconds=1),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text="Agent A turn 2 done",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-overlap-b",
                event_uuid="ob-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + timedelta(minutes=2, seconds=1),
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text="Agent B turn 1",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-overlap-b",
                event_uuid="ob-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(minutes=12) - timedelta(seconds=1),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text="Agent B turn 2 done",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "ops-bot",
                "name": "Ops Bot",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": "aa111111-1111-4111-8111-111111111111",
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "paseo-agent-alpha",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + timedelta(minutes=1)).isoformat(),
            },
            {
                "id": "aa222222-2222-4222-8222-222222222222",
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "routine",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "paseo-agent-alpha",
                "runtime": "paseo",
                "provider": "claude",
                "reused_agent": True,
                "created_at": (t0 + timedelta(minutes=9)).isoformat(),
                "started_at": (t0 + timedelta(minutes=9)).isoformat(),
                "finished_at": (t0 + timedelta(minutes=10)).isoformat(),
            },
            {
                "id": "bb111111-1111-4111-8111-111111111111",
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "paseo-agent-beta",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": (t0 + timedelta(minutes=2)).isoformat(),
                "started_at": (t0 + timedelta(minutes=2)).isoformat(),
                "finished_at": (t0 + timedelta(minutes=3)).isoformat(),
            },
            {
                "id": "bb222222-2222-4222-8222-222222222222",
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "routine",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "paseo-agent-beta",
                "runtime": "paseo",
                "provider": "claude",
                "reused_agent": True,
                "created_at": (t0 + timedelta(minutes=11)).isoformat(),
                "started_at": (t0 + timedelta(minutes=11)).isoformat(),
                "finished_at": (t0 + timedelta(minutes=12)).isoformat(),
            },
        ],
    )

    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r
        for r in warehouse._query_dicts("SELECT bot_turn_id, agent_id, session_id, match_method FROM @ai_conversation_bot_turns")
    }
    assert rows["aa111111-1111-4111-8111-111111111111"]["session_id"] == "sess-overlap-a"
    assert rows["aa222222-2222-4222-8222-222222222222"]["session_id"] == "sess-overlap-a"
    assert rows["bb111111-1111-4111-8111-111111111111"]["session_id"] == "sess-overlap-b"
    assert rows["bb222222-2222-4222-8222-222222222222"]["session_id"] == "sess-overlap-b"
    assert len({r["session_id"] for r in rows.values()}) == 2


def test_overlapping_work_desk_workflow_session_is_never_claimed_by_container_bot_turn(
    warehouse,
) -> None:
    """M5: A /work/desk workflow session running at the exact same time on the same host
    and provider as a container bot turn must NEVER be tagged as a bot session or claimed
    by the container bot turn when no /work/bot session exists.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    turn_start = now - timedelta(hours=3)
    turn_end = turn_start + timedelta(minutes=3)
    workflow_uuid = "88881111-1111-4111-8111-111111111111"
    missing_bot_turn = "88882222-2222-4222-8222-222222222222"

    # Seed an unrelated /work/desk workflow session at the EXACT same window/host/provider.
    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=workflow_uuid,
                event_uuid="wd-1",
                account="owner@example.com",
                device="worker-1",
                seq=1,
                occurred_at=turn_start + timedelta(seconds=1),
                role="user",
                event_type="user",
                subtype="message",
                cwd="/work/desk",
                model="claude-sonnet-5-5",
                entrypoint="sdk-cli",
                text="Workflow task in /work/desk",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=workflow_uuid,
                event_uuid="wd-2",
                account="owner@example.com",
                device="worker-1",
                seq=2,
                occurred_at=turn_end - timedelta(seconds=1),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd="/work/desk",
                model="claude-sonnet-5-5",
                entrypoint="sdk-cli",
                text="Workflow task finished",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_B_ID,
                "slug": "demo-bot",
                "name": "Demo Container Bot",
                "status": "active",
                "runtime": "container",
                "host": "worker-1",
                "provider": "claude",
                "created_at": turn_start.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": missing_bot_turn,
                "bot_id": _BOT_B_ID,
                "thread_id": _THREAD_A,
                "kind": "routine",
                "status": "succeeded",
                "host": "worker-1",
                "agent_id": "container-daemon-missing",
                "runtime": "container",
                "container_id": "ir-888822222222-g1",
                "provider": "claude",
                "model": "claude-sonnet-5-5",
                "created_at": turn_start.isoformat(),
                "started_at": turn_start.isoformat(),
                "finished_at": turn_end.isoformat(),
            }
        ],
        transcript_entries=[],
    )

    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)

    wf_sess = warehouse._query_dicts(
        "SELECT bot_id, bot_slug FROM @clean_agent_sessions WHERE session_id = %s",
        (workflow_uuid,),
    )[0]
    assert wf_sess["bot_id"] is None
    assert wf_sess["bot_slug"] is None

    bt = warehouse._query_dicts(
        "SELECT session_id, match_method, has_pdw_session FROM @ai_conversation_bot_turns WHERE bot_turn_id = %s",
        (missing_bot_turn,),
    )[0]
    assert bt["session_id"] is None
    assert bt["match_method"] == "unmatched"
    assert bt["has_pdw_session"] == 0


def test_overlapping_bot_sessions_match_by_turn_header_even_when_times_favor_wrong_pairing(
    warehouse,
) -> None:
    """Two overlapping sessions of one bot (covering both legacy and per-thread cwd layouts)
    whose timestamps favor the swapped pairing must still match by the exact Turn header line,
    and an exact-matched session must not be claimed by a third agent that has no session.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=1)
    turn_a = "10101010-1111-4111-8111-111111111111"
    turn_b = "20202020-2222-4222-8222-222222222222"
    turn_c = "30303030-3333-4333-8333-333333333333"
    lane_b = "40404040-4444-4444-8444-444444444444"

    # Session A has turn_a's header, but its timestamps are closer to turn_b (and turn_c).
    # Session B has turn_b's header (in the new /threads/<lane_id> folder), with timestamps closer to turn_a.
    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-exact-a",
                event_uuid="ea-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + timedelta(seconds=20),
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text=f"# You are Bot Alpha\n\n--- Turn {turn_a} (bot bot-alpha, message) ---\n\nHello",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-exact-a",
                event_uuid="ea-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(seconds=80),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text="Done A",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-exact-b",
                event_uuid="eb-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + timedelta(seconds=0),
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}/threads/{lane_b}",
                text=f"# You are Bot Alpha\n\n--- Turn {turn_b} (bot bot-alpha, routine) ---\n\nCheck status",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-exact-b",
                event_uuid="eb-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(seconds=60),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}/threads/{lane_b}",
                text="Done B",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            # Turn A's window [t0, t0+60s] matches Session B's timestamps exactly, NOT Session A's!
            {
                "id": turn_a,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_exact_a",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + timedelta(seconds=60)).isoformat(),
            },
            # Turn B's window [t0+20s, t0+80s] matches Session A's timestamps exactly, NOT Session B's!
            {
                "id": turn_b,
                "bot_id": _BOT_A_ID,
                "thread_id": lane_b,
                "kind": "routine",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_exact_b",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": (t0 + timedelta(seconds=20)).isoformat(),
                "started_at": (t0 + timedelta(seconds=20)).isoformat(),
                "finished_at": (t0 + timedelta(seconds=80)).isoformat(),
            },
            # Turn C has no session of its own and overlaps Session A identically; must NOT steal Session A.
            {
                "id": turn_c,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_no_session_c",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": (t0 + timedelta(seconds=20)).isoformat(),
                "started_at": (t0 + timedelta(seconds=20)).isoformat(),
                "finished_at": (t0 + timedelta(seconds=80)).isoformat(),
            },
        ],
    )

    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id, match_method FROM @ai_conversation_bot_turns")
    }
    assert rows[turn_a]["session_id"] == "sess-exact-a"
    assert rows[turn_a]["match_method"] == "paseo_turn_header"
    assert rows[turn_b]["session_id"] == "sess-exact-b"
    assert rows[turn_b]["match_method"] == "paseo_turn_header"
    assert rows[turn_c]["session_id"] is None
    assert rows[turn_c]["match_method"] == "unmatched"

    # Both legacy and new /threads/<lane_id> cwds must tag bot_id and bot_slug on sessions.
    sessions = {
        r["session_id"]: r
        for r in warehouse._query_dicts("SELECT session_id, bot_id, bot_slug FROM @clean_agent_sessions")
    }
    assert sessions["sess-exact-a"]["bot_id"] == _BOT_A_ID
    assert sessions["sess-exact-a"]["bot_slug"] == "bot-alpha"
    assert sessions["sess-exact-b"]["bot_id"] == _BOT_A_ID
    assert sessions["sess-exact-b"]["bot_slug"] == "bot-alpha"


def test_prompt_quoting_another_turn_id_does_not_misattribute_session(warehouse) -> None:
    """Quoting another turn's UUID in message authors/history or across bots must never
    create an exact identity match; only the anchored Turn header line for the same bot matches.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=1)
    turn_real = "50505050-1111-4111-8111-111111111111"
    turn_quoted = "60606060-2222-4222-8222-222222222222"
    turn_other_bot = "70707070-3333-4333-8333-333333333333"

    warehouse.insert_agent_session_events(
        [
            # Session for Bot A: quotes turn_quoted in author/body, has turn_real as its real header.
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-quotes-other",
                event_uuid="qo-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0,
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text=(
                    f"[external_untrusted (turn:{turn_quoted}), 2026-06-01T10:00:00Z]\n"
                    f"Following up on turn {turn_quoted}.\n\n"
                    f"--- Turn {turn_real} (bot bot-alpha, message) ---\n\n"
                    f"Answer the follow-up about {turn_quoted}."
                ),
                ingested_at=now,
                sync_version=1,
            ),
            # Session in Bot B's directory whose header has turn_other_bot (belongs to Bot A!) — cross-bot must not match.
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-wrong-bot",
                event_uuid="wb-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + timedelta(hours=2),
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_B_ID}",
                text=f"--- Turn {turn_other_bot} (bot bot-beta, message) ---\n\nCross-bot text",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            },
            {
                "id": _BOT_B_ID,
                "slug": "bot-beta",
                "name": "Bot Beta",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            },
        ],
        turns=[
            {
                "id": turn_quoted,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_quoted",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + timedelta(seconds=30)).isoformat(),
            },
            {
                "id": turn_real,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_real",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": (t0 + timedelta(minutes=5)).isoformat(),
                "started_at": (t0 + timedelta(minutes=5)).isoformat(),
                "finished_at": (t0 + timedelta(minutes=6)).isoformat(),
            },
            {
                "id": turn_other_bot,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_other_bot",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": (t0 + timedelta(hours=2)).isoformat(),
                "started_at": (t0 + timedelta(hours=2)).isoformat(),
                "finished_at": (t0 + timedelta(hours=2, minutes=1)).isoformat(),
            },
        ],
    )

    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id, match_method FROM @ai_conversation_bot_turns")
    }
    assert rows[turn_real]["session_id"] == "sess-quotes-other"
    assert rows[turn_real]["match_method"] == "paseo_turn_header"
    assert rows[turn_quoted]["session_id"] is None
    assert rows[turn_quoted]["match_method"] == "unmatched"
    assert rows[turn_other_bot]["session_id"] is None
    assert rows[turn_other_bot]["match_method"] == "unmatched"


def test_reused_agent_with_several_turns_and_headerless_fallback_coexist(warehouse) -> None:
    """All turns of a reused Paseo agent map to its one header-matched session, while a
    co-running session with no header still falls back to the time window cleanly.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=1)
    lane_id = "91919191-1111-4111-8111-111111111111"
    t_warm_1 = "92929292-1111-4111-8111-111111111111"
    t_warm_2 = "92929292-2222-4222-8222-222222222222"
    t_warm_3 = "92929292-3333-4333-8333-333333333333"
    t_legacy = "93939393-1111-4111-8111-111111111111"

    warehouse.insert_agent_session_events(
        [
            # Warm agent session: only the first turn header is in first_prompt.
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-warm",
                event_uuid="w-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0,
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}/threads/{lane_id}",
                text=f"--- Turn {t_warm_1} (bot bot-alpha, message) ---\n\nFirst prompt",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-warm",
                event_uuid="w-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(minutes=15),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}/threads/{lane_id}",
                text="Third reply",
                ingested_at=now,
                sync_version=1,
            ),
            # Headerless legacy session overlapping in time.
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-no-header",
                event_uuid="nh-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + timedelta(minutes=2),
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text="Legacy prompt without turn header",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-no-header",
                event_uuid="nh-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(minutes=4),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text="Legacy reply",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": t_warm_1,
                "bot_id": _BOT_A_ID,
                "thread_id": lane_id,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_warm",
                "runtime": "paseo",
                "provider": "claude",
                "reused_agent": False,
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + timedelta(minutes=1)).isoformat(),
            },
            {
                "id": t_warm_2,
                "bot_id": _BOT_A_ID,
                "thread_id": lane_id,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_warm",
                "runtime": "paseo",
                "provider": "claude",
                "reused_agent": True,
                "created_at": (t0 + timedelta(minutes=5)).isoformat(),
                "started_at": (t0 + timedelta(minutes=5)).isoformat(),
                "finished_at": (t0 + timedelta(minutes=6)).isoformat(),
            },
            {
                "id": t_warm_3,
                "bot_id": _BOT_A_ID,
                "thread_id": lane_id,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_warm",
                "runtime": "paseo",
                "provider": "claude",
                "reused_agent": True,
                "created_at": (t0 + timedelta(minutes=14)).isoformat(),
                "started_at": (t0 + timedelta(minutes=14)).isoformat(),
                "finished_at": (t0 + timedelta(minutes=15)).isoformat(),
            },
            {
                "id": t_legacy,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "routine",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_legacy",
                "runtime": "paseo",
                "provider": "claude",
                "reused_agent": False,
                "created_at": (t0 + timedelta(minutes=2)).isoformat(),
                "started_at": (t0 + timedelta(minutes=2)).isoformat(),
                "finished_at": (t0 + timedelta(minutes=4)).isoformat(),
            },
        ],
    )

    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id, match_method FROM @ai_conversation_bot_turns")
    }
    for tid in (t_warm_1, t_warm_2, t_warm_3):
        assert rows[tid]["session_id"] == "sess-warm"
        assert rows[tid]["match_method"] == "paseo_turn_header"
    assert rows[t_legacy]["session_id"] == "sess-no-header"
    assert rows[t_legacy]["match_method"] == "paseo_cwd_window"


def test_overlapping_container_turns_match_by_turn_header_in_both_views(warehouse) -> None:
    """Two overlapping container bot turns on the same host and provider in /work/bot
    whose times favor the wrong pairing must still match by Turn header in both
    marts_ai_conversations.bot_turns and marts_ai_conversations.sessions.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=1)
    cturn_a = "c1c1c1c1-1111-4111-8111-111111111111"
    cturn_b = "c2c2c2c2-2222-4222-8222-222222222222"

    warehouse.insert_agent_session_events(
        [
            # Session for Bot A's container turn, timestamps matching Bot B's turn window.
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="csess-a",
                event_uuid="ca-1",
                account="owner@example.com",
                device="worker-1",
                seq=1,
                occurred_at=t0 + timedelta(seconds=15),
                role="user",
                event_type="user",
                subtype="message",
                cwd="/work/bot",
                text=f"--- Turn {cturn_a} (bot bot-alpha, message) ---\n\nContainer A",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="csess-a",
                event_uuid="ca-2",
                account="owner@example.com",
                device="worker-1",
                seq=2,
                occurred_at=t0 + timedelta(seconds=75),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd="/work/bot",
                text="Reply A",
                ingested_at=now,
                sync_version=1,
            ),
            # Session for Bot B's container turn, timestamps matching Bot A's turn window.
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="csess-b",
                event_uuid="cb-1",
                account="owner@example.com",
                device="worker-1",
                seq=1,
                occurred_at=t0,
                role="user",
                event_type="user",
                subtype="message",
                cwd="/work/bot",
                text=f"--- Turn {cturn_b} (bot bot-beta, message) ---\n\nContainer B",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="csess-b",
                event_uuid="cb-2",
                account="owner@example.com",
                device="worker-1",
                seq=2,
                occurred_at=t0 + timedelta(seconds=60),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd="/work/bot",
                text="Reply B",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": "container",
                "host": "worker-1",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            },
            {
                "id": _BOT_B_ID,
                "slug": "bot-beta",
                "name": "Bot Beta",
                "status": "active",
                "runtime": "container",
                "host": "worker-1",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            },
        ],
        turns=[
            {
                "id": cturn_a,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "worker-1",
                "agent_id": "container-ag-a",
                "runtime": "container",
                "container_id": "ir-c1c1c1c1c1c1-g1",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + timedelta(seconds=60)).isoformat(),
            },
            {
                "id": cturn_b,
                "bot_id": _BOT_B_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "worker-1",
                "agent_id": "container-ag-b",
                "runtime": "container",
                "container_id": "ir-c2c2c2c2c2c2-g1",
                "provider": "claude",
                "created_at": (t0 + timedelta(seconds=15)).isoformat(),
                "started_at": (t0 + timedelta(seconds=15)).isoformat(),
                "finished_at": (t0 + timedelta(seconds=75)).isoformat(),
            },
        ],
    )

    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    turns = {
        r["bot_turn_id"]: r
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id FROM @ai_conversation_bot_turns")
    }
    assert turns[cturn_a]["session_id"] == "csess-a"
    assert turns[cturn_b]["session_id"] == "csess-b"

    sessions = {
        r["session_id"]: r
        for r in warehouse._query_dicts("SELECT session_id, bot_id, bot_slug FROM @clean_agent_sessions")
    }
    assert sessions["csess-a"]["bot_id"] == _BOT_A_ID
    assert sessions["csess-a"]["bot_slug"] == "bot-alpha"
    assert sessions["csess-b"]["bot_id"] == _BOT_B_ID
    assert sessions["csess-b"]["bot_slug"] == "bot-beta"


def test_bot_messages_resyncs_changed_rows_in_window_late_retry_and_one_time_repair(warehouse) -> None:
    """_sync_bot_messages picks up turn_id and steered_at updates inside the recent window,
    via a late manual Retry outside the window (through changed turns), and once for
    already-stale historical rows, updating rows in place without moving messages_last_id
    backwards and propagating updates to timeline.events. Also verifies _sync_bot_turns
    picks up a failed turn moved back to queued with cleared timestamps.
    """
    provision_every_table(warehouse)
    now = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
    old_ts = now - timedelta(days=10)
    recent_ts = now - timedelta(hours=2)

    turn_old_failed = "f1f1f1f1-1111-4111-8111-111111111111"
    turn_late_retry = "f2f2f2f2-2222-4222-8222-222222222222"
    turn_recent_old = "f3f3f3f3-3333-4333-8333-333333333333"
    turn_recent_new = "f4f4f4f4-4444-4444-8444-444444444444"
    turn_stale_hist = "f5f5f5f5-5555-4555-8555-555555555555"

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "created_at": old_ts.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": turn_old_failed,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "failed",
                "outcome": "failed",
                "host": "dev-host",
                "agent_id": "",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": old_ts.isoformat(),
                "started_at": old_ts.isoformat(),
                "finished_at": (old_ts + timedelta(seconds=5)).isoformat(),
            },
            {
                "id": turn_recent_old,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "failed",
                "outcome": "failed",
                "host": "dev-host",
                "agent_id": "",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": recent_ts.isoformat(),
                "started_at": recent_ts.isoformat(),
                "finished_at": (recent_ts + timedelta(seconds=5)).isoformat(),
            },
        ],
        messages=[
            {
                "id": 1,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "turn_id": turn_old_failed,
                "role": "user",
                "origin_class": "owner",
                "author": "account:owner",
                "body": "Old message for late retry",
                "created_at": old_ts.isoformat(),
                "steered_at": None,
            },
            {
                "id": 2,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "turn_id": turn_recent_old,
                "role": "user",
                "origin_class": "owner",
                "author": "account:owner",
                "body": "Recent message that moves turn",
                "created_at": recent_ts.isoformat(),
                "steered_at": None,
            },
            {
                "id": 3,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "turn_id": turn_recent_old,
                "role": "user",
                "origin_class": "owner",
                "author": "account:owner",
                "body": "Recent steered message",
                "created_at": (recent_ts + timedelta(minutes=1)).isoformat(),
                "steered_at": None,
            },
        ],
    )

    def _run_timeline() -> None:
        engine = TimelineSyncEngine(
            source_url=warehouse._database_url,
            source_schema=warehouse._schema,
            dest_schema=warehouse._schema,
            adapters=(adapter_by_name("intelligence_bot_message"),),
        )
        try:
            engine.run()
        finally:
            engine.close()

    runner = IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com")
    runner.sync(now=now)
    _run_timeline()

    # Mutate upstream:
    # 1. Recent message 2 moves to turn_recent_new; message 3 gets steered_at.
    # 2. Old message 1 (10 days old!) moves to new turn_late_retry (late manual Retry).
    # 3. Old failed turn_old_failed transitions back from failed -> queued with cleared timestamps!
    now2 = now + timedelta(minutes=5)
    client.turns[0]["status"] = "queued"
    client.turns[0]["outcome"] = ""
    client.turns[0]["started_at"] = None
    client.turns[0]["finished_at"] = None
    client.turns[0]["settled_at"] = None
    client.turns.append(
        {
            "id": turn_late_retry,
            "bot_id": _BOT_A_ID,
            "thread_id": _THREAD_A,
            "kind": "goal",
            "status": "queued",
            "host": "dev-host",
            "agent_id": "",
            "runtime": "paseo",
            "provider": "claude",
            "created_at": now2.isoformat(),
        }
    )
    client.messages[0]["turn_id"] = turn_late_retry
    client.messages[1]["turn_id"] = turn_recent_new
    client.messages[2]["steered_at"] = now2.isoformat()

    runner.sync(now=now2)
    _run_timeline()

    msgs = {
        r["message_id"]: r
        for r in warehouse._query_dicts("SELECT message_id, turn_id, steered_at FROM @intelligence_bot_messages")
    }
    assert len(msgs) == 3  # updated in place, no duplicates
    assert msgs[1]["turn_id"] == turn_late_retry
    assert msgs[2]["turn_id"] == turn_recent_new
    assert msgs[3]["steered_at"] == now2

    # Check failed -> queued turn was picked up despite cleared timestamps.
    t_row = warehouse._query_dicts(
        "SELECT status, outcome FROM @intelligence_bot_turns WHERE turn_id = %s",
        (turn_old_failed,),
    )[0]
    assert t_row["status"] == "queued"
    assert t_row["outcome"] == ""

    # Check messages_last_id never moved backwards.
    state = warehouse.load_intelligence_sync_state(account="owner@example.com")
    assert state["messages_last_id"] == 3

    # Check timeline.events reflects updated turn_id.
    tl_rows = {
        r["event_id"]: r["metadata"]
        for r in warehouse._query_dicts(
            "SELECT event_id, metadata FROM @timeline_events WHERE adapter = 'intelligence_bot_message'"
        )
    }
    assert tl_rows["owner@example.com|1"]["turn_id"] == turn_late_retry
    assert tl_rows["owner@example.com|2"]["turn_id"] == turn_recent_new

    # Simulate an already-stale historical row (pre-existing state before one-time repair ran).
    client.messages[0]["turn_id"] = turn_stale_hist
    warehouse._command(
        "UPDATE @intelligence_sync_state SET messages_repaired_at = '1970-01-01 00:00:00+00'::timestamptz WHERE account = %s",
        ("owner@example.com",),
    )
    now3 = now2 + timedelta(minutes=5)
    repair_scan = "WHERE id > 0 AND id <= 3 ORDER BY"
    queries_before = len(client.queries)
    runner.sync(now=now3)
    assert any(repair_scan in " ".join(q.split()) for q in client.queries[queries_before:])
    msg1 = warehouse._query_dicts(
        "SELECT turn_id FROM @intelligence_bot_messages WHERE message_id = 1"
    )[0]
    assert msg1["turn_id"] == turn_stale_hist
    state_after = warehouse.load_intelligence_sync_state(account="owner@example.com")
    assert state_after["messages_last_id"] == 3
    assert state_after["messages_repaired_at"] == now3

    # A subsequent sync must NOT re-run the full historical repair scan.
    queries_before = len(client.queries)
    runner.sync(now=now3 + timedelta(minutes=5))
    new_queries = client.queries[queries_before:]
    assert not any(repair_scan in " ".join(q.split()) for q in new_queries)


def test_resync_pages_past_one_page_of_active_turns_and_changed_turn_messages(warehouse) -> None:
    """Every re-read follows the page limit to the end: more active turns, or more
    messages on one changed turn, than fit in a page are all picked up.
    """
    provision_every_table(warehouse)
    now = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
    old_ts = now - timedelta(days=10)
    page_size = 10
    count = page_size * 2 + 3
    turn_ids = [f"f6f6f6f6-0000-4000-8000-{n:012d}" for n in range(count)]
    retry_turn = "f7f7f7f7-7777-4777-8777-777777777777"
    turn = {
        "bot_id": _BOT_A_ID,
        "thread_id": _THREAD_A,
        "kind": "message",
        "host": "dev-host",
        "agent_id": "",
        "runtime": "paseo",
        "provider": "claude",
    }
    client = FakeIntelligenceSqlClient(
        bots=[{"id": _BOT_A_ID, "slug": "bot-alpha", "updated_at": now.isoformat()}],
        turns=[
            {
                **turn,
                "id": turn_id,
                "status": "failed",
                "created_at": old_ts.isoformat(),
                "finished_at": (now - timedelta(hours=1)).isoformat(),
            }
            for turn_id in turn_ids
        ],
        messages=[
            {
                "id": n + 1,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "turn_id": turn_ids[0],
                "role": "user",
                "body": f"Message {n}",
                "created_at": old_ts.isoformat(),
            }
            for n in range(count)
        ],
    )
    runner = IntelligenceSyncRunner(
        warehouse=warehouse, client=client, account="owner@example.com", page_size=page_size
    )
    runner.sync(now=now)

    # Every old turn is requeued, and every old message moves to one new turn.
    now2 = now + timedelta(minutes=5)
    for row in client.turns:
        row.update(status="queued", finished_at=None)
    client.turns.append({**turn, "id": retry_turn, "status": "queued", "created_at": now2.isoformat()})
    for row in client.messages:
        row["turn_id"] = retry_turn
    runner.sync(now=now2)

    turns = warehouse._query_dicts("SELECT turn_id, status FROM @intelligence_bot_turns")
    assert len(turns) == count + 1
    assert {r["status"] for r in turns} == {"queued"}
    messages = warehouse._query_dicts("SELECT turn_id FROM @intelligence_bot_messages")
    assert len(messages) == count
    assert {r["turn_id"] for r in messages} == {retry_turn}


def test_bot_session_coverage_ignores_never_started_turns_but_flags_real_gaps_and_unexpected_succeeded(
    warehouse,
) -> None:
    """Failed/canceled turns with no agent_id never started and must not fail coverage or
    lower coverage_pct, while remaining visible in never_started_turns. Finished turns with
    an agent_id (or succeeded turns with no agent_id) older than 2h must still be failing.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    old = now - timedelta(hours=4)

    turn_ok = "d1d1d1d1-1111-4111-8111-111111111111"
    turn_never_failed = "d2d2d2d2-2222-4222-8222-222222222222"
    turn_never_canceled = "d3d3d3d3-3333-4333-8333-333333333333"
    turn_real_gap = "d4d4d4d4-4444-4444-8444-444444444444"
    turn_unexpected_ok = "d5d5d5d5-5555-4555-8555-555555555555"

    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-cov-ok",
                event_uuid="cov-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=old,
                role="user",
                event_type="user",
                subtype="message",
                cwd=f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}",
                text=f"--- Turn {turn_ok} (bot bot-alpha, message) ---\n\nHi",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "created_at": old.isoformat(),
                "updated_at": now.isoformat(),
            },
            {
                "id": _BOT_B_ID,
                "slug": "bot-beta",
                "name": "Bot Beta",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "created_at": old.isoformat(),
                "updated_at": now.isoformat(),
            },
            {
                "id": _BOT_C_ID,
                "slug": "bot-gamma",
                "name": "Bot Gamma",
                "status": "active",
                "runtime": "paseo",
                "host": "dev-host",
                "provider": "claude",
                "created_at": old.isoformat(),
                "updated_at": now.isoformat(),
            },
        ],
        turns=[
            # Bot A: 1 matched turn + 2 never-started turns (failed & canceled, no agent_id) -> OK, 100%
            {
                "id": turn_ok,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag_cov_ok",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": old.isoformat(),
                "started_at": old.isoformat(),
                "finished_at": (old + timedelta(minutes=1)).isoformat(),
            },
            {
                "id": turn_never_failed,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "failed",
                "outcome": "failed",
                "host": "",
                "agent_id": "",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": old.isoformat(),
                "finished_at": (old + timedelta(minutes=1)).isoformat(),
            },
            {
                "id": turn_never_canceled,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "routine",
                "status": "canceled",
                "outcome": "canceled",
                "host": "",
                "agent_id": "",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": old.isoformat(),
                "finished_at": (old + timedelta(minutes=1)).isoformat(),
            },
            # Bot B: 1 finished turn WITH agent_id and no session > 2h old -> FAILING
            {
                "id": turn_real_gap,
                "bot_id": _BOT_B_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "failed",
                "outcome": "failed",
                "host": "dev-host",
                "agent_id": "ag_cov_missing",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": old.isoformat(),
                "started_at": old.isoformat(),
                "finished_at": (old + timedelta(minutes=1)).isoformat(),
            },
            # Bot C: 1 SUCCEEDED turn with NO agent_id > 2h old -> unexpected, must NOT be hidden -> FAILING
            {
                "id": turn_unexpected_ok,
                "bot_id": _BOT_C_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "outcome": "replied",
                "host": "dev-host",
                "agent_id": "",
                "runtime": "paseo",
                "provider": "claude",
                "created_at": old.isoformat(),
                "started_at": old.isoformat(),
                "finished_at": (old + timedelta(minutes=1)).isoformat(),
            },
        ],
    )

    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    cov = {
        r["bot_slug"]: r
        for r in warehouse._query_dicts("SELECT * FROM @ai_conversation_bot_session_coverage")
    }

    assert cov["bot-alpha"]["status"] == "ok"
    assert cov["bot-alpha"]["total_turns"] == 3
    assert cov["bot-alpha"]["matched_turns"] == 1
    assert cov["bot-alpha"]["never_started_turns"] == 2
    assert cov["bot-alpha"]["unmatched_turns"] == 0
    assert cov["bot-alpha"]["unmatched_finished_older_than_2h"] == 0
    assert float(cov["bot-alpha"]["coverage_pct"]) == 100.0

    assert cov["bot-beta"]["status"] == "failing"
    assert cov["bot-beta"]["never_started_turns"] == 0
    assert cov["bot-beta"]["unmatched_turns"] == 1
    assert cov["bot-beta"]["unmatched_finished_older_than_2h"] == 1
    assert float(cov["bot-beta"]["coverage_pct"]) == 0.0

    assert cov["bot-gamma"]["status"] == "failing"
    assert cov["bot-gamma"]["never_started_turns"] == 0
    assert cov["bot-gamma"]["unmatched_turns"] == 1
    assert cov["bot-gamma"]["unmatched_finished_older_than_2h"] == 1
    assert float(cov["bot-gamma"]["coverage_pct"]) == 0.0


@pytest.mark.parametrize(
    ("stray_sid", "real_sid"),
    [("sess-0-stray", "sess-9-real"), ("sess-9-stray", "sess-0-real")],
)
@pytest.mark.parametrize("runtime", ["paseo", "container"])
def test_retried_turn_with_stray_first_start_picks_time_closest_session(
    warehouse, stray_sid: str, real_sid: str, runtime: str
) -> None:
    """When two sessions carry the same Turn header (e.g., a stray first start that was
    stopped and a later retry that ran the turn), exact matching must choose the session
    closest in time to the turn/agent regardless of session_id sort order.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=3)
    retry_start = t0 + timedelta(hours=1)
    retry_end = retry_start + timedelta(minutes=5)
    turn_id = "e1e1e1e1-1111-4111-8111-111111111111"
    cwd = "/work/bot" if runtime == "container" else f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}"
    hdr = f"# You are Bot Alpha\n\n--- Turn {turn_id} (bot bot-alpha, message) ---\n\nHi"

    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=stray_sid,
                event_uuid=f"{stray_sid}-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=hdr,
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=stray_sid,
                event_uuid=f"{stray_sid}-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(seconds=10),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="stopped",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=real_sid,
                event_uuid=f"{real_sid}-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=retry_start,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=hdr,
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id=real_sid,
                event_uuid=f"{real_sid}-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=retry_end,
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="done",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": runtime,
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": turn_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-real",
                "runtime": runtime,
                "container_id": "ir-e1e1e1e1e1e1-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": retry_start.isoformat(),
                "finished_at": retry_end.isoformat(),
            }
        ],
    )

    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    row = warehouse._query_dicts(
        "SELECT session_id, match_method FROM @ai_conversation_bot_turns WHERE bot_turn_id = %s",
        (turn_id,),
    )[0]
    assert row["session_id"] == real_sid


@pytest.mark.parametrize("quote_position", ["before", "after"])
@pytest.mark.parametrize("runtime", ["paseo", "container"])
def test_quoted_full_header_line_before_or_after_real_header_does_not_hijack_session(
    warehouse, quote_position: str, runtime: str
) -> None:
    """A full `--- Turn <uuid> (bot <slug>, <kind>) ---` line quoted in chat history (before
    the real header) or in a new message (after the real header) must not hijack the session
    away from its real turn, for both Paseo and container turns.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=3)
    s2 = t0 + timedelta(hours=1)
    t1_id = "a1a1a1a1-1111-4111-8111-111111111111"
    t2_id = "a2a2a2a2-2222-4222-8222-222222222222"
    cwd = "/work/bot" if runtime == "container" else f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}"
    q_hdr = f"--- Turn {t1_id} (bot bot-alpha, message) ---"
    real_hdr = f"--- Turn {t2_id} (bot bot-alpha, message) ---"
    if quote_position == "before":
        prompt_2 = (
            "# Bot\n\n## Recent conversation history\n\n[owner, 2026-06-01T10:00:00Z]\n"
            f"{q_hdr}\nwhat was this?\n\n{real_hdr}\n\nNew messages in your thread:\n\nHi"
        )
    else:
        prompt_2 = f"# Bot\n\n{real_hdr}\n\nNew messages in your thread:\n\n{q_hdr}\n"

    # Intentionally name sess-a-second alphabetically before sess-b-first so sort order cannot mask bugs.
    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-b-first",
                event_uuid="qf-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=f"# Bot\n\n{q_hdr}\n\nHi",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-b-first",
                event_uuid="qf-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(minutes=1),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-a-second",
                event_uuid="qs-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=s2,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=prompt_2,
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="sess-a-second",
                event_uuid="qs-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=s2 + timedelta(minutes=1),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )

    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": runtime,
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": t1_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-1",
                "runtime": runtime,
                "container_id": "ir-a1a1a1a1a1a1-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + timedelta(minutes=1)).isoformat(),
            },
            {
                "id": t2_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-2",
                "runtime": runtime,
                "container_id": "ir-a2a2a2a2a2a2-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": s2.isoformat(),
                "started_at": s2.isoformat(),
                "finished_at": (s2 + timedelta(minutes=1)).isoformat(),
            },
        ],
    )

    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id FROM @ai_conversation_bot_turns")
    }
    assert (rows[t1_id]["session_id"], rows[t2_id]["session_id"]) == ("sess-b-first", "sess-a-second")

    sessions = {
        r["session_id"]: r
        for r in warehouse._query_dicts("SELECT session_id, bot_id, bot_slug FROM @clean_agent_sessions")
    }
    assert sessions["sess-b-first"]["bot_id"] == _BOT_A_ID
    assert sessions["sess-a-second"]["bot_id"] == _BOT_A_ID


@pytest.mark.parametrize("runtime", ["paseo", "container"])
@pytest.mark.parametrize(("stray_sid", "real_sid"), [("s-0", "s-9"), ("s-9", "s-0")])
@pytest.mark.parametrize("old_turn_known", [True, False])
def test_retry_whose_prompt_quotes_a_header_picks_time_closest_real_session(
    warehouse, runtime: str, stray_sid: str, real_sid: str, old_turn_known: bool
) -> None:
    """A retried turn whose real session prompt quotes another turn's header (while the
    stray first start did not) must still match the time-closest real session regardless
    of session_id sort order or whether the quoted turn is in bot_turns.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=5)
    r0 = t0 + timedelta(hours=1)
    old_id = "aaaaaaa0-0000-4000-8000-000000000000"
    t1_id = "aaaaaaa1-1111-4111-8111-111111111111"
    cwd = "/work/bot" if runtime == "container" else f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}"
    h_old = f"--- Turn {old_id} (bot bot-alpha, message) ---"
    h_t1 = f"--- Turn {t1_id} (bot bot-alpha, message) ---"

    events = [
        _default_row(
            AGENT_SESSION_EVENT_COLUMNS,
            source="claude_code",
            session_id=stray_sid,
            event_uuid=f"{stray_sid}-1",
            account="owner@example.com",
            device="dev-host",
            seq=1,
            occurred_at=t0,
            role="user",
            event_type="user",
            subtype="message",
            cwd=cwd,
            text=f"# Bot\n\n{h_t1}\n\nHi",
            ingested_at=now,
            sync_version=1,
        ),
        _default_row(
            AGENT_SESSION_EVENT_COLUMNS,
            source="claude_code",
            session_id=stray_sid,
            event_uuid=f"{stray_sid}-2",
            account="owner@example.com",
            device="dev-host",
            seq=2,
            occurred_at=t0 + timedelta(seconds=10),
            role="assistant",
            event_type="assistant",
            subtype="message",
            cwd=cwd,
            text="stopped",
            ingested_at=now,
            sync_version=1,
        ),
        _default_row(
            AGENT_SESSION_EVENT_COLUMNS,
            source="claude_code",
            session_id=real_sid,
            event_uuid=f"{real_sid}-1",
            account="owner@example.com",
            device="dev-host",
            seq=1,
            occurred_at=r0,
            role="user",
            event_type="user",
            subtype="message",
            cwd=cwd,
            text=f"# Bot\n\nhistory\n{h_old}\n\n{h_t1}\n\nHi",
            ingested_at=now,
            sync_version=1,
        ),
        _default_row(
            AGENT_SESSION_EVENT_COLUMNS,
            source="claude_code",
            session_id=real_sid,
            event_uuid=f"{real_sid}-2",
            account="owner@example.com",
            device="dev-host",
            seq=2,
            occurred_at=r0 + timedelta(minutes=5),
            role="assistant",
            event_type="assistant",
            subtype="message",
            cwd=cwd,
            text="ok",
            ingested_at=now,
            sync_version=1,
        ),
    ]
    turns = [
        {
            "id": t1_id,
            "bot_id": _BOT_A_ID,
            "thread_id": _THREAD_A,
            "kind": "message",
            "status": "succeeded",
            "host": "dev-host",
            "agent_id": "ag-real",
            "runtime": runtime,
            "container_id": "ir-aaaaaaa1-g1" if runtime == "container" else "",
            "provider": "claude",
            "created_at": t0.isoformat(),
            "started_at": r0.isoformat(),
            "finished_at": (r0 + timedelta(minutes=5)).isoformat(),
        }
    ]
    if old_turn_known:
        o = t0 - timedelta(hours=2)
        events.extend(
            [
                _default_row(
                    AGENT_SESSION_EVENT_COLUMNS,
                    source="claude_code",
                    session_id="s-5-old",
                    event_uuid="old-1",
                    account="owner@example.com",
                    device="dev-host",
                    seq=1,
                    occurred_at=o,
                    role="user",
                    event_type="user",
                    subtype="message",
                    cwd=cwd,
                    text=f"# Bot\n\n{h_old}\n\nHi",
                    ingested_at=now,
                    sync_version=1,
                ),
                _default_row(
                    AGENT_SESSION_EVENT_COLUMNS,
                    source="claude_code",
                    session_id="s-5-old",
                    event_uuid="old-2",
                    account="owner@example.com",
                    device="dev-host",
                    seq=2,
                    occurred_at=o + timedelta(minutes=1),
                    role="assistant",
                    event_type="assistant",
                    subtype="message",
                    cwd=cwd,
                    text="ok",
                    ingested_at=now,
                    sync_version=1,
                ),
            ]
        )
        turns.append(
            {
                "id": old_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-old",
                "runtime": runtime,
                "container_id": "ir-aaaaaaa0-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": o.isoformat(),
                "started_at": o.isoformat(),
                "finished_at": (o + timedelta(minutes=1)).isoformat(),
            }
        )

    warehouse.insert_agent_session_events(events)
    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": runtime,
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=turns,
    )
    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r["session_id"]
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id FROM @ai_conversation_bot_turns")
    }
    assert rows[t1_id] == real_sid


@pytest.mark.parametrize("runtime", ["paseo", "container"])
def test_overlapping_turns_where_second_quotes_first_header_and_times_favor_swap(
    warehouse, runtime: str
) -> None:
    """Two overlapping turns where turn 2's session quotes turn 1's header AND has times
    closer to turn 1 must still pair each turn to its own session (for both Paseo and container).
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=3)
    m = timedelta(minutes=1)
    t1_id = "bbbbbbb1-1111-4111-8111-111111111111"
    t2_id = "bbbbbbb2-2222-4222-8222-222222222222"
    cwd = "/work/bot" if runtime == "container" else f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}"
    h1 = f"--- Turn {t1_id} (bot bot-alpha, message) ---"
    h2 = f"--- Turn {t2_id} (bot bot-alpha, message) ---"

    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-1",
                event_uuid="ov-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + m,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=f"# Bot\n\n{h1}\n\nNew messages in your thread:\n\nHi",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-1",
                event_uuid="ov-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + 9 * m,
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-2",
                event_uuid="ov-3",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + m,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=f"# Bot\n\n{h1}\nq\n{h2}\n\nNew messages in your thread:\n\nHi",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-2",
                event_uuid="ov-4",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + 10 * m,
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )
    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": runtime,
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": t1_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-1",
                "runtime": runtime,
                "container_id": "ir-bbbbbbb1-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": (t0 + m).isoformat(),
                "started_at": (t0 + m).isoformat(),
                "finished_at": (t0 + 10 * m).isoformat(),
            },
            {
                "id": t2_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-2",
                "runtime": runtime,
                "container_id": "ir-bbbbbbb2-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + 11 * m).isoformat(),
            },
        ],
    )
    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r["session_id"]
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id FROM @ai_conversation_bot_turns")
    }
    assert (rows[t1_id], rows[t2_id]) == ("s-1", "s-2")


def _prompt_with_quotes(real_turn_id: str, *quoted_turn_ids: str) -> str:
    """Build a realistic Intelligence BuildPrompt string where earlier turn headers are
    quoted in history and the real Turn header is followed by a BuildPrompt body line.
    """
    parts = ["# Bot"]
    if quoted_turn_ids:
        parts.append(
            "## Recent conversation history\n\n"
            + "\n".join(f"--- Turn {qid} (bot bot-alpha, message) ---\nquoted text" for qid in quoted_turn_ids)
        )
    parts.append(f"--- Turn {real_turn_id} (bot bot-alpha, message) ---\n\nNew messages in your thread:\n\nHi")
    return "\n\n".join(parts)


@pytest.mark.parametrize("runtime", ["paseo", "container"])
def test_retry_quotes_old_turn_whose_session_is_missing(warehouse, runtime: str) -> None:
    """A retried turn whose real session quotes an older turn whose own session is missing
    must still match the time-closest real session (not the stray first start), and the
    missing older turn must stay unmatched.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=5)
    r0 = t0 + timedelta(hours=1)
    old_at = t0 - timedelta(hours=2)
    old_id = "ccccccc0-0000-4000-8000-000000000000"
    t1_id = "ccccccc1-1111-4111-8111-111111111111"
    cwd = "/work/bot" if runtime == "container" else f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}"

    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-0",
                event_uuid="rm-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=_prompt_with_quotes(t1_id),
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-0",
                event_uuid="rm-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(seconds=10),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="stopped",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-9",
                event_uuid="rm-3",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=r0,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=_prompt_with_quotes(t1_id, old_id),
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-9",
                event_uuid="rm-4",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=r0 + timedelta(minutes=5),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )
    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": runtime,
                "host": "dev-host",
                "provider": "claude",
                "created_at": old_at.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": t1_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-real",
                "runtime": runtime,
                "container_id": "ir-ccccccc1-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": r0.isoformat(),
                "finished_at": (r0 + timedelta(minutes=5)).isoformat(),
            },
            {
                "id": old_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-old",
                "runtime": runtime,
                "container_id": "ir-ccccccc0-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": old_at.isoformat(),
                "started_at": old_at.isoformat(),
                "finished_at": (old_at + timedelta(minutes=1)).isoformat(),
            },
        ],
    )
    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r["session_id"]
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id FROM @ai_conversation_bot_turns")
    }
    assert rows[t1_id] == "s-9"
    assert rows[old_id] is None


@pytest.mark.parametrize("runtime", ["paseo", "container"])
def test_sequential_chain_old_session_missing_does_not_steal_later_session(
    warehouse, runtime: str
) -> None:
    """An old turn whose session is missing must never steal a later turn's session just
    because that later turn quotes the old turn's header (and a third turn quotes the second).
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=5)
    old_at = t0 - timedelta(hours=2)
    s2 = t0 + timedelta(hours=1)
    old_id = "ddddddd0-0000-4000-8000-000000000000"
    t1_id = "ddddddd1-1111-4111-8111-111111111111"
    t2_id = "ddddddd2-2222-4222-8222-222222222222"
    cwd = "/work/bot" if runtime == "container" else f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}"

    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-1",
                event_uuid="sc-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=_prompt_with_quotes(t1_id, old_id),
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-1",
                event_uuid="sc-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + timedelta(minutes=1),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-2",
                event_uuid="sc-3",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=s2,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=_prompt_with_quotes(t2_id, t1_id),
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-2",
                event_uuid="sc-4",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=s2 + timedelta(minutes=1),
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )
    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": runtime,
                "host": "dev-host",
                "provider": "claude",
                "created_at": old_at.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": old_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-old",
                "runtime": runtime,
                "container_id": "ir-ddddddd0-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": old_at.isoformat(),
                "started_at": old_at.isoformat(),
                "finished_at": (old_at + timedelta(minutes=1)).isoformat(),
            },
            {
                "id": t1_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-1",
                "runtime": runtime,
                "container_id": "ir-ddddddd1-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + timedelta(minutes=1)).isoformat(),
            },
            {
                "id": t2_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-2",
                "runtime": runtime,
                "container_id": "ir-ddddddd2-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": s2.isoformat(),
                "started_at": s2.isoformat(),
                "finished_at": (s2 + timedelta(minutes=1)).isoformat(),
            },
        ],
    )
    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r["session_id"]
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id FROM @ai_conversation_bot_turns")
    }
    assert (rows[old_id], rows[t1_id], rows[t2_id]) == (None, "s-1", "s-2")


@pytest.mark.parametrize("runtime", ["paseo", "container"])
def test_three_overlapping_turns_chain_matches_real_buildprompt_headers(
    warehouse, runtime: str
) -> None:
    """Three overlapping turns where each prompt quotes the earlier turns' headers and
    timestamps look closer to the later session must still pair each turn to its own session.
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=3)
    m = timedelta(minutes=1)
    t1_id = "eeeeeee1-1111-4111-8111-111111111111"
    t2_id = "eeeeeee2-2222-4222-8222-222222222222"
    t3_id = "eeeeeee3-3333-4333-8333-333333333333"
    cwd = "/work/bot" if runtime == "container" else f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}"

    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-1",
                event_uuid="tc-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + 3 * m,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=_prompt_with_quotes(t1_id),
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-1",
                event_uuid="tc-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + 10 * m,
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-2",
                event_uuid="tc-3",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + 2 * m,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=_prompt_with_quotes(t2_id, t1_id),
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-2",
                event_uuid="tc-4",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + 10 * m,
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-3",
                event_uuid="tc-5",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0 + m,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text=_prompt_with_quotes(t3_id, t1_id, t2_id),
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-3",
                event_uuid="tc-6",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + 10 * m,
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )
    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": runtime,
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": tid,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": f"ag-{idx}",
                "runtime": runtime,
                "container_id": f"ir-eeeeeee{idx}-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + 10 * m).isoformat(),
            }
            for idx, tid in enumerate((t1_id, t2_id, t3_id), 1)
        ],
    )
    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r["session_id"]
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id FROM @ai_conversation_bot_turns")
    }
    assert [rows[tid] for tid in (t1_id, t2_id, t3_id)] == ["s-1", "s-2", "s-3"]


_MISSED_NOTE_BODY = (
    "\n\nEarlier messages in your thread that were NOT ANSWERED, because the turn that had them failed. "
    "If one is still wanted and nothing since covers it, deal with it in this turn too (first check what may "
    "already be done):\n\n[owner, 2026-06-01T09:00:00Z]\nearlier\n\n"
    "New messages in your thread:\n\n[owner, 2026-06-01T10:00:00Z]\nHi\n"
)


@pytest.mark.parametrize("runtime", ["paseo", "container"])
def test_missed_note_three_overlapping_turns_chain(warehouse, runtime: str) -> None:
    """When BuildPrompt's missedNote() sits between the real Turn header and 'New messages in
    your thread:', three overlapping turns quoting earlier bare headers must still match their
    own sessions (for both Paseo and container).
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=3)
    m = timedelta(minutes=1)
    t1_id = "f1000001-1111-4111-8111-111111111111"
    t2_id = "f1000002-2222-4222-8222-222222222222"
    t3_id = "f1000003-3333-4333-8333-333333333333"
    cwd = "/work/bot" if runtime == "container" else f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}"

    events = []
    for k, ids in enumerate([(t1_id,), (t1_id, t2_id), (t1_id, t2_id, t3_id)], 1):
        prompt = "# Bot\n\n" + "\nq\n".join(f"--- Turn {i} (bot bot-alpha, message) ---" for i in ids) + _MISSED_NOTE_BODY
        events.extend(
            [
                _default_row(
                    AGENT_SESSION_EVENT_COLUMNS,
                    source="claude_code",
                    session_id=f"s-{k}",
                    event_uuid=f"mn-{k}-1",
                    account="owner@example.com",
                    device="dev-host",
                    seq=1,
                    occurred_at=t0 + (4 - k) * m,
                    role="user",
                    event_type="user",
                    subtype="message",
                    cwd=cwd,
                    text=prompt,
                    ingested_at=now,
                    sync_version=1,
                ),
                _default_row(
                    AGENT_SESSION_EVENT_COLUMNS,
                    source="claude_code",
                    session_id=f"s-{k}",
                    event_uuid=f"mn-{k}-2",
                    account="owner@example.com",
                    device="dev-host",
                    seq=2,
                    occurred_at=t0 + 10 * m,
                    role="assistant",
                    event_type="assistant",
                    subtype="message",
                    cwd=cwd,
                    text="ok",
                    ingested_at=now,
                    sync_version=1,
                ),
            ]
        )
    warehouse.insert_agent_session_events(events)
    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": runtime,
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": tid,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": f"ag-{idx}",
                "runtime": runtime,
                "container_id": f"ir-f100000{idx}-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + 10 * m).isoformat(),
            }
            for idx, tid in enumerate((t1_id, t2_id, t3_id), 1)
        ],
    )
    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r["session_id"]
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id FROM @ai_conversation_bot_turns")
    }
    assert [rows[tid] for tid in (t1_id, t2_id, t3_id)] == ["s-1", "s-2", "s-3"]


@pytest.mark.parametrize("runtime", ["paseo", "container"])
def test_missed_note_when_history_quotes_earlier_full_prompt(warehouse, runtime: str) -> None:
    """When turn 2's history quotes turn 1's full prompt (header + 'New messages...') AND
    turn 2's own real header is followed by BuildPrompt's missedNote(), both turns must
    still match their own sessions (for both Paseo and container).
    """
    provision_every_table(warehouse)
    now = datetime.now(tz=UTC).replace(microsecond=0)
    t0 = now - timedelta(hours=3)
    s2 = t0 + timedelta(hours=1)
    m = timedelta(minutes=1)
    t1_id = "f2000001-1111-4111-8111-111111111111"
    t2_id = "f2000002-2222-4222-8222-222222222222"
    cwd = "/work/bot" if runtime == "container" else f"/home/dev/.local/share/intelligence/bots/{_BOT_A_ID}"
    new_body = "\n\nNew messages in your thread:\n\n[owner, 2026-06-01T10:00:00Z]\nHi\n"
    h1 = f"--- Turn {t1_id} (bot bot-alpha, message) ---"
    h2 = f"--- Turn {t2_id} (bot bot-alpha, message) ---"

    warehouse.insert_agent_session_events(
        [
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-1",
                event_uuid="mf-1",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=t0,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text="# Bot\n\n" + h1 + new_body,
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-1",
                event_uuid="mf-2",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=t0 + m,
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-2",
                event_uuid="mf-3",
                account="owner@example.com",
                device="dev-host",
                seq=1,
                occurred_at=s2,
                role="user",
                event_type="user",
                subtype="message",
                cwd=cwd,
                text="# Bot\n\n" + h1 + new_body + "\n" + h2 + _MISSED_NOTE_BODY,
                ingested_at=now,
                sync_version=1,
            ),
            _default_row(
                AGENT_SESSION_EVENT_COLUMNS,
                source="claude_code",
                session_id="s-2",
                event_uuid="mf-4",
                account="owner@example.com",
                device="dev-host",
                seq=2,
                occurred_at=s2 + m,
                role="assistant",
                event_type="assistant",
                subtype="message",
                cwd=cwd,
                text="ok",
                ingested_at=now,
                sync_version=1,
            ),
        ]
    )
    client = FakeIntelligenceSqlClient(
        bots=[
            {
                "id": _BOT_A_ID,
                "slug": "bot-alpha",
                "name": "Bot Alpha",
                "status": "active",
                "runtime": runtime,
                "host": "dev-host",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "updated_at": now.isoformat(),
            }
        ],
        turns=[
            {
                "id": t1_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-1",
                "runtime": runtime,
                "container_id": "ir-f2000001-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": t0.isoformat(),
                "started_at": t0.isoformat(),
                "finished_at": (t0 + m).isoformat(),
            },
            {
                "id": t2_id,
                "bot_id": _BOT_A_ID,
                "thread_id": _THREAD_A,
                "kind": "message",
                "status": "succeeded",
                "host": "dev-host",
                "agent_id": "ag-2",
                "runtime": runtime,
                "container_id": "ir-f2000002-g1" if runtime == "container" else "",
                "provider": "claude",
                "created_at": s2.isoformat(),
                "started_at": s2.isoformat(),
                "finished_at": (s2 + m).isoformat(),
            },
        ],
    )
    IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    rows = {
        r["bot_turn_id"]: r["session_id"]
        for r in warehouse._query_dicts("SELECT bot_turn_id, session_id FROM @ai_conversation_bot_turns")
    }
    assert [rows[t1_id], rows[t2_id]] == ["s-1", "s-2"]


def test_dev_box_lifecycles_are_copied_and_follow_the_box_to_its_wipe(warehouse) -> None:
    """How PDW learns a burst dev box was wiped (marts_ops.source_upstream_health)."""
    provision_every_table(warehouse)
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    box = {
        "id": "f3000001-1111-4111-8111-111111111111",
        "host_name": "example-devbox-20260601-abcdef",
        "state": "ready",
        "delete_reason": "",
        "wipe_method": "",
        "created_at": (now - timedelta(hours=2)).isoformat(),
        "last_active_at": now.isoformat(),
        "wipe_verified_at": None,
        "deleted_at": None,
    }
    client = FakeIntelligenceSqlClient(devboxes=[box])
    runner = IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com")

    def stored() -> list[dict[str, Any]]:
        return warehouse._query_dicts("SELECT * FROM @intelligence_devboxes")

    runner.sync(now=now)
    [row] = stored()
    assert (row["account"], row["host_name"], row["state"]) == ("owner@example.com", box["host_name"], "ready")
    assert (row["last_active_at"], row["wipe_verified_at"], row["deleted_at"]) == (now, EPOCH, EPOCH)

    ended_at = now + timedelta(hours=1)
    client.devboxes = [{**box, "state": "deleted", "delete_reason": "idle", "wipe_method": "blkdiscard",
                        "wipe_verified_at": ended_at.isoformat(), "deleted_at": ended_at.isoformat()}]
    runner.sync(now=ended_at + timedelta(minutes=5))
    [row] = stored()
    assert (row["state"], row["wipe_verified_at"], row["deleted_at"]) == ("deleted", ended_at, ended_at)


def test_unreadable_dev_boxes_do_not_stop_the_bot_sync(warehouse, caplog) -> None:
    provision_every_table(warehouse)

    class NoDevboxes(FakeIntelligenceSqlClient):
        def query(self, sql: str, *, limit: int = 1000):
            if "devbox_instances" in sql:
                raise IntelligenceError("column does not exist")
            return super().query(sql, limit=limit)

    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    client = NoDevboxes(bots=[{"id": _BOT_A_ID, "slug": "bot-alpha", "updated_at": now.isoformat()}])
    summary = IntelligenceSyncRunner(warehouse=warehouse, client=client, account="owner@example.com").sync(now=now)
    assert summary.bots_written == 1
    # This fake has no Channels either, which the state names ("partial"); the boxes add nothing.
    state = warehouse.load_intelligence_sync_state(account="owner@example.com")
    assert state["status"] != "error"
    assert "devbox" not in state["error"]
    assert "Could not read Intelligence dev boxes" in caplog.text
