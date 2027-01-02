"""``duet_backfill --scrub-apx``: one kind of key, out of every table that copied it, and nothing else."""

from contextlib import contextmanager
from datetime import UTC, datetime
import json
from types import SimpleNamespace

import pytest

from personal_data_warehouse import duet_backfill
from personal_data_warehouse.agent_sessions_drive_ingest import _base_row
from personal_data_warehouse.schema import AGENT_SESSION_EVENT_COLUMNS
from tests.credential_redaction_properties import expand
from tests.test_timeline import warehouse  # noqa: F401

KEY = expand("<<apx>>")
MASK = expand("<<mask:apx_key:apx>>")
OTHER = expand("<<prose43>>")
# Names, a run glued inside a longer encoding, and a secret of another kind.
KEPT = "apx_ apx_client_configuration_value Zz9" + KEY + " password: " + OTHER
WHEN = datetime(2025, 1, 1, tzinfo=UTC)
TABLES = ("claude_duet_events", "ai_conversation_session_rollups", "agent_run_events", "agent_run_tool_calls")


def event(i, sid, source="claude_duet", **fields):
    row = _base_row(
        source=source, session_id=sid, account="test@example.com", device="web", seq=i, line={},
        event_uuid=f"{sid}_{i}", occurred_at=WHEN, ingested_at=WHEN,
    )
    return row | fields


def seed(wh):
    wh.ensure_agent_sessions_tables()
    wh.ensure_agent_tables()
    post = f"Use this key: {KEY} please"
    events = [
        event(1, "chan_test", role="user", event_type="channel_message", text=post, raw_json=json.dumps({"body": post})),
        event(1, "cse_work", role="user", event_type="user", text="Start", session_title=f"About {KEY}",
              raw_json=json.dumps({"payload": {"nested": json.dumps({"out": f"a\n{KEY}\n"}), "nul": "a\x00b"}})),
        event(2, "cse_work", role="tool", event_type="user", subtype="tool_result", raw_json="{}",
              tool_result_json=json.dumps({"content": f"{KEY}{{cut"})[:-3], tool_input_json=json.dumps({"api_key": KEY})),
        event(3, "cse_work", role="user", event_type="user", text=KEPT, raw_json=json.dumps({"body": KEPT})),
        event(4, "cse_work", role="user", event_type="user", text="", raw_json=""),
    ]
    # Straight to the table: the ordinary writer would mask them.
    wh._insert_rows("claude_duet_events", events, AGENT_SESSION_EVENT_COLUMNS)
    wh._insert_rows("claude_code_events", [event(1, "code", source="claude_code", role="user", text=KEY)], AGENT_SESSION_EVENT_COLUMNS)
    base = dict(run_id="run_one", stream="stdout", event_type="item", created_at=WHEN, sync_version=1)
    wh.insert_agent_run_events([
        base | dict(event_index=1, event_json=json.dumps({"result": [{"text": f"got {KEY}"}]}), text=f"got {KEY}"),
        base | dict(event_index=2, event_json=json.dumps({"result": KEPT}), text=KEPT),
        base | dict(event_index=3, event_json="", text="apx_"),
    ])
    call = dict(run_id="run_one", tool_name="query", started_at=WHEN, completed_at=WHEN, sync_version=1)
    wh.insert_agent_run_tool_calls([
        call | dict(event_index=1, arguments_json="{}", result_json=json.dumps({"rows": [[KEY]]}), error=""),
        call | dict(event_index=2, arguments_json=json.dumps({"q": KEY}), result_json="", error=f"failed: {KEY}"),
        call | dict(event_index=3, arguments_json=KEPT, result_json="null", error=""),
    ])
    return wh


def stored(wh):
    return {t: dict(wh._query(f"SELECT ctid::text || xmin::text, t::text FROM @{t} t")) for t in (*TABLES, "claude_code_events")}


def rows(counts):
    return {table: found["rows"] for table, found in counts.items()}


def test_counting_writes_nothing_and_applying_leaves_no_copy(warehouse):  # noqa: F811
    seed(warehouse)
    before = stored(warehouse)
    counted = duet_backfill.scrub_keys(warehouse)
    assert stored(warehouse) == before
    assert rows(counted) == {
        "base_claude_duet.events": 3,
        "derived_ai_conversations.sessions": 2,
        "ops.ai_processing_agent_run_events": 1,
        "ops.ai_processing_agent_run_tool_calls": 2,
    }
    assert counted["base_claude_duet.events"]["columns"] == {
        "raw_json": 2, "session_title": 1, "text": 1, "tool_input_json": 1, "tool_result_json": 1
    }
    assert counted["derived_ai_conversations.sessions"]["columns"] == {"first_prompt": 1, "opening_prompt_text": 1, "title": 1}
    assert KEY not in json.dumps(counted)
    assert duet_backfill.scrub_keys(warehouse, apply=True) == counted
    after = stored(warehouse)
    for table in TABLES:
        # Another tool's session and its summary are not this repair's to change, and
        # the only copy left in Duet's is the run glued inside a longer encoding, which is not a key.
        assert not any(KEY in text.replace("Zz9" + KEY, "") for text in after[table].values() if "claude_code" not in text), table
    assert after["claude_code_events"] == before["claude_code_events"]
    again = stored(warehouse)
    assert rows(duet_backfill.scrub_keys(warehouse, apply=True)) == dict.fromkeys(rows(counted), 0)
    assert stored(warehouse) == again


def test_only_the_key_changes_in_a_repaired_row(warehouse):  # noqa: F811
    seed(warehouse)
    read = "SELECT event_uuid, {} FROM @claude_duet_events ORDER BY 1"
    whole = read.format(", ".join(c for c in AGENT_SESSION_EVENT_COLUMNS if c not in ("ingested_at", "sync_version")))
    versions = read.format("ingested_at, sync_version")
    before, old = warehouse._query(whole), dict((r[0], r[1:]) for r in warehouse._query(versions))
    duet_backfill.scrub_keys(warehouse, apply=True)
    new = dict((r[0], r[1:]) for r in warehouse._query(versions))
    # The run inside a longer encoding, as it is written in KEPT, stays.
    masked = lambda v: v.replace("Zz9" + KEY, "GLUED").replace(KEY, MASK).replace("GLUED", "Zz9" + KEY) if isinstance(v, str) else v
    assert warehouse._query(whole) == [tuple(map(masked, row)) for row in before]
    # Readers that follow ingested_at see the repaired rows again, and only those.
    assert {k for k in new if new[k] != old[k]} == {"chan_test_1", "cse_work_1", "cse_work_2"}
    assert all(new[k][0] > old[k][0] and new[k][1] > old[k][1] for k in new if new[k] != old[k])
    assert warehouse._query("SELECT text, event_json, sync_version FROM @agent_run_events WHERE event_index=2") == [
        (KEPT, json.dumps({"result": KEPT}), 1)
    ]
    assert warehouse._query("SELECT arguments_json, error FROM @agent_run_tool_calls WHERE event_index=2") == [
        (json.dumps({"q": MASK}), f"failed: {MASK}")
    ]


def test_a_summary_left_behind_by_its_events_is_rebuilt(warehouse):  # noqa: F811
    seed(warehouse)
    duet_backfill.scrub_keys(warehouse, apply=True)
    summary = "SELECT first_prompt, opening_prompt_text, event_count FROM @ai_conversation_session_rollups WHERE session_id='chan_test'"
    right = warehouse._query(summary)
    assert right == [(f"Use this key: {MASK} please",) * 2 + (1,)]
    warehouse._command("UPDATE @ai_conversation_session_rollups SET first_prompt=%s WHERE session_id='chan_test'", (KEY,))
    assert rows(duet_backfill.scrub_keys(warehouse, apply=True))["derived_ai_conversations.sessions"] == 1
    assert warehouse._query(summary) == right


def test_a_row_another_writer_changed_meanwhile_is_not_overwritten(warehouse, monkeypatch):  # noqa: F811
    seed(warehouse)
    original, raced = duet_backfill.mask_keys, []

    def mask(value):
        raced.append(value == f"got {KEY}")
        if raced[-1] and sum(raced) == 2:  # the first reading only counts
            warehouse._command("UPDATE @agent_run_events SET text='newer' WHERE event_index=1")
        return original(value)

    monkeypatch.setattr(duet_backfill, "mask_keys", mask)
    with pytest.raises(RuntimeError, match="ops.ai_processing_agent_run_events: 1"):
        duet_backfill.scrub_keys(warehouse, apply=True)
    assert warehouse._query("SELECT text FROM @agent_run_events WHERE event_index=1") == [("newer",)]
    duet_backfill.scrub_keys(warehouse, apply=True)
    assert not sum(rows(duet_backfill.scrub_keys(warehouse)).values())


def test_empty_and_missing_tables_count_zero(warehouse):  # noqa: F811
    warehouse.ensure_agent_sessions_tables()
    warehouse.ensure_agent_tables()
    warehouse._command("DROP TABLE @agent_run_tool_calls CASCADE")
    assert set(rows(duet_backfill.scrub_keys(warehouse, apply=True)).values()) == {0}


@pytest.mark.parametrize("value", ["", None, "apx_", "null", "{", KEPT, "password: " + OTHER, '{"token": "' + OTHER + '"}'])
def test_values_without_a_key_are_returned_as_they_are(value):
    assert duet_backfill.mask_keys(value) is value or duet_backfill.mask_keys(value) == value


def test_a_key_behind_a_bearer_header_is_still_this_key():
    assert KEY not in duet_backfill.mask_keys(f"Authorization: Bearer {KEY}")


@pytest.mark.parametrize("arguments, applied", [(["--scrub-apx"], False), (["--scrub-apx", "--apply"], True)])
def test_the_command_scrubs_under_the_poll_lock_and_leaves_labels_alone(monkeypatch, capsys, arguments, applied):
    seen = []

    @contextmanager
    def lock(**options):
        seen.append(options["postgres_lock_id"])
        yield True

    wh = SimpleNamespace(close=lambda: seen.append("closed"))
    monkeypatch.setattr("personal_data_warehouse.sync_locks.exclusive_sync_lock", lock)
    monkeypatch.setattr("personal_data_warehouse.config.load_settings", lambda **_: None)
    monkeypatch.setattr("personal_data_warehouse.warehouse.warehouse_from_settings", lambda _: wh)
    monkeypatch.setattr(duet_backfill, "scrub_keys", lambda w, apply: seen.append(apply) or {"table": {"rows": 0}})
    monkeypatch.setattr(duet_backfill, "backfill", lambda *_, **__: pytest.fail("labels are another repair"))
    duet_backfill.main(arguments)
    assert seen == [duet_backfill.LOCK_ID, applied, "closed"]
    assert json.loads(capsys.readouterr().out) == {"applied": applied, "table": {"rows": 0}}
