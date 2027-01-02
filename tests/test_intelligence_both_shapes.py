"""Intelligence merges and renames the tables the sync reads, a family a release: no row of the warehouse may move.

Each release copies the rows to their new place at once and leaves the old tables as they were, frozen, for one release
more (``Upstream.release`` and ``drop_what_was_left``). ``test_intelligence_channels.py`` runs everything else the sync
does on both shapes; this is about the time in between.
"""

from __future__ import annotations

from datetime import timedelta
import json
import uuid

import pytest
from psycopg2.extras import Json

from personal_data_warehouse.intelligence_sync import IntelligenceError, IntelligenceSyncRunner
from tests.test_intelligence_channels import (
    ACCOUNT, ALPHA, BETA, CHANNEL, COMMS, EPOCH, MOVES, NOW, OTHER_BLOBS, THREAD, TOPIC, TURN, Upstream,
    _container_session, _rows, _seed_fleet, _state, _sync,
)
from tests.warehouse_setup import provision_every_table
from tests.test_postgres_warehouse import warehouse  # noqa: F401 - fixture

RELEASED = NOW + timedelta(minutes=90)
#: When a row was read, and not what.
READ_AT = ("ingested_at", "sync_version", "offline_observed_at")
STORED = ("bots", "bot_turns", "bot_messages", "hosts", "run_agent_transcripts", "events", *COMMS)
OLD_CHANNEL = str(uuid.UUID(int=7))
LONE_TURN, AWAY_TURN, CONTAINER_TURN = (f"eeee{n}111-1111-4111-8111-111111111111" for n in (2, 3, 4))


@pytest.fixture()
def upstream(warehouse):  # noqa: F811 - pytest fixture injection
    """Intelligence as it is today, with something in every table the sync reads."""
    provision_every_table(warehouse)
    stand_in = Upstream(warehouse._database_url)
    try:
        stand_in.add_bot(ALPHA, "alpha")
        stand_in.add_bot(BETA, "beta")
        _seed_fleet(stand_in)
        _fill(stand_in)
        yield stand_in
    finally:
        stand_in.close()


def _fill(stand_in: Upstream) -> None:
    stand_in.add_channels()
    later = NOW + timedelta(seconds=7, microseconds=123456)
    stand_in.run("UPDATE comms_topics SET status = 'resolved', owner_bot_id = %s, decision_summary = 'Thursday',"
                 " bot_turns_used = 2, waiting_since = %s, resolved_at = %s", (BETA, later, later))
    stand_in.add("comms_channels", id=OLD_CHANNEL, slug="old", name="Old", created_by="owner", created_at=later,
                 archived_at=later)
    for who in (ALPHA, None):  # a bot that is gone has no id
        stand_in.add("comms_reactions", message_id=1, actor_type="bot", actor_bot_id=who, emoji="✅", created_at=later)
    stand_in.add("comms_reads", topic_id=TOPIC, reader_type="bot", reader_bot_id=ALPHA, last_read_message_id=3, updated_at=later)
    stand_in.add("bot_messages", id=1, bot_id=ALPHA, thread_id=THREAD, turn_id=LONE_TURN, role="user", body="Hello", created_at=NOW)

    ran = dict(host="host-alpha", runtime="paseo")
    stand_in.add_turn(LONE_TURN, kind="routine", **ran, agent_id="one", workspace_id="room", gate_summary="Wind is up",
                      reused_agent=True)
    stand_in.add_turn(AWAY_TURN, kind="message", **ran, agent_id="gone", workspace_id="attic", gate_summary="", reused_agent=False)
    stand_in.add_turn(CONTAINER_TURN, kind="message", host="host-alpha", runtime="container", container_id="box", agent_id="guest",
                      workspace_id="", gate_summary="", reused_agent=False)
    stand_in.run("UPDATE bot_turns SET workspace_id = '', gate_summary = '', reused_agent = false WHERE id = %s", (TURN,))
    stand_in.add("agents", host="host-alpha", id="one", workspace_id="room")
    stand_in.add("agents", host="host-alpha", id="guest", workspace_id=f"bot-turn-{CONTAINER_TURN}")
    stand_in.add("bot_turn_agents", host="host-alpha", agent_id="gone", workspace_id="attic")

    stand_in.add("transcripts", host="host-alpha", agent_id="one", synced_at=NOW)
    stand_in.add("transcript_entries", host="host-alpha", agent_id="one", seq_start=1, seq_end=1, kind="tool_call",
                 provider="claude", at=NOW, item={"name": "ls"})
    stand_in.add("workflow_runs", id=ALPHA)
    stand_in.add("workflow_runs", id=BETA)
    _container_session(stand_in, "copied")
    _container_session(stand_in, "waiting", run=BETA)
    # Each of these two never called a model with a name of its own. Only the second may have work to copy.
    for name, kind in (("checkpoint", "checkpoint"), ("nameless", "agent")):
        run = str(uuid.uuid4())
        stand_in.add("workflow_runs", id=run)
        _container_session(stand_in, name, run=run, provider="antigravity", asked=False)
        stand_in.add("gateway_requests", run_id=run, provider="antigravity", output_tokens=9, generation_kind=kind)
    stand_in.add("run_agent_transcripts", run_id=ALPHA, provider="codex", host="host-beta", session_id="rollout",
                 client_session="copied", bytes=12, first_copied_at=NOW, copied_at=NOW)
    stand_in.add("run_agent_transcripts", run_id=ALPHA, provider="claude", host="host-beta", session_id="side", bytes=3,
                 first_copied_at=NOW, copied_at=NOW)


def _stored(warehouse) -> dict[str, list[dict]]:  # noqa: F811
    """Every row of the warehouse's tables, but for when it was read, and for the thread of a topic's turn.

    Those turns hung on a hidden thread, which Intelligence deletes: from then on their thread is the topic.
    """
    out = {}
    for name in STORED:
        rows = [{k: v for k, v in row.items() if k not in READ_AT} for row in _rows(warehouse, f"intelligence_{name}")]
        for row in rows:
            if name == "bot_turns" and row["topic_id"]:
                row |= {"thread_id": "", "raw_json": json.dumps(json.loads(row["raw_json"]) | {"thread_id": ""})}
        out[name] = sorted(rows, key=str)
    return out


def _read_all_again(warehouse) -> None:  # noqa: F811
    warehouse._command("UPDATE @intelligence_sync_state SET turns_updated_at = %s, hosts_synced_at = %s", (EPOCH, EPOCH))


@pytest.mark.parametrize("moved", [
    ("settings",), ("settings", "topics"), ("settings", "topics", "turns"), ("transcripts",), ("receipts",), ("requests",), MOVES,
], ids=" ".join)
def test_a_move_changes_no_row_while_the_old_tables_are_there_nor_when_they_go(warehouse, upstream, moved) -> None:  # noqa: F811
    first = _sync(warehouse, upstream)
    assert (first.comms_errors, _state(warehouse)["hosts_error"]) == ({}, "")
    before = _stored(warehouse)
    assert all(before.values())
    assert {row["workspace_id"] for row in before["bot_turns"]} == {"room", "attic", ""}
    assert {s["session_id"] for row in before["hosts"] for s in row["uncopied_sessions"]} == {"waiting", "nameless"}

    upstream.release(*moved)
    for minutes in (5, 10):
        _read_all_again(warehouse)
        again = _sync(warehouse, upstream, minutes=minutes)
        assert (again.comms_errors, set(again.comms_changed.values())) == ({}, {0})
        assert (_state(warehouse)["status"], _state(warehouse)["hosts_error"]) == ("ok", "")
        after = _stored(warehouse)
        for name in STORED:
            assert after[name] == before[name], name
        if minutes == 5:
            upstream.drop_what_was_left(*moved)


@pytest.mark.parametrize("dropped", [False, True])
def test_what_is_written_after_the_moves_arrives(warehouse, upstream, dropped) -> None:  # noqa: F811
    """The old tables of that time answer without an error, and have none of this."""
    _sync(warehouse, upstream)
    upstream.release(*MOVES)
    if dropped:
        upstream.drop_what_was_left(*MOVES)
    topic, turn = str(uuid.uuid4()), str(uuid.uuid4())
    upstream.add("threads", id=topic, account_id=1, kind="topic", channel="general", title="Rain", status="open", decision_summary="",
                 bot_turns_used=0, max_bot_turns=12, created_by="owner", created_at=RELEASED, last_message_at=RELEASED,
                 owner_read_id=0)
    upstream.run("UPDATE threads SET owner_read_id = 3, owner_read_at = %s WHERE id = %s", (RELEASED, TOPIC))
    upstream.add("cursors", account_id=1, worker="topic_reader", key=f"{TOPIC}/{BETA}", seen_at=RELEASED, state=Json({"read": 2}))
    upstream.run("UPDATE comms_messages SET reactions = jsonb_build_array(jsonb_build_object('by', %s::text, 'emoji', '👀', 'at',"
                 " %s::timestamptz)) WHERE id = 2", (BETA, RELEASED))
    upstream.run("UPDATE settings SET value = '{\"paused\": false}', updated_at = %s WHERE scope = 'channels'", (RELEASED,))
    upstream.run("INSERT INTO settings SELECT 1, 'channel', 'new', jsonb_build_object('id', %s::text, 'name', 'New', 'created_at', now()),"
                 " 'owner', now()", (str(uuid.UUID(int=8)),))
    upstream.add("bot_turns", id=turn, bot_id=ALPHA, thread_id=topic, kind="comms", status="succeeded", host="host-alpha",
                 agent_id="two", runtime="paseo", container_id="", created_at=RELEASED, finished_at=RELEASED,
                 state=Json({"gate_summary": "Rain is near", "reused_agent": True}))
    upstream.add("agents", host="host-alpha", id="two", workspace_id="porch", transcript_epoch="b", transcript_synced_at=RELEASED)
    upstream.add("transcript_entries", host="host-alpha", agent_id="two", seq_start=1, seq_end=1, kind="tool_call",
                 provider="codex", at=RELEASED)
    upstream.add("blobs", kind="session_file", run_id=BETA, host="host-beta", name="two", bytes=7, created_at=RELEASED,
                 stored_at=RELEASED, data=Json({"provider": "codex", "session_id": "file", "client_session": "waiting"}))
    upstream.run("UPDATE blobs SET bytes = 99, stored_at = %s WHERE data->>'session_id' = 'side'", (RELEASED,))
    summary = _sync(warehouse, upstream, minutes=60)
    assert (summary.comms_errors, _state(warehouse)["hosts_error"]) == ({}, "")

    rows = {name: _rows(warehouse, f"intelligence_{name}") for name in STORED}
    assert {row["title"]: row["channel_id"] for row in rows["comms_topics"]} == {"Kite schedule": CHANNEL, "Rain": CHANNEL}
    assert {row["slug"] for row in rows["comms_channels"]} == {"general", "old", "new"}
    assert {(row["topic_id"], row["reader_bot_id"]): row["last_read_message_id"] for row in rows["comms_reads"]} == {
        (TOPIC, ""): 3, (TOPIC, ALPHA): 3, (TOPIC, BETA): 2}
    assert {(row["message_id"], row["actor_type"], row["actor_bot_id"], row["emoji"]) for row in rows["comms_reactions"]} == {
        (1, "bot", ALPHA, "✅"), (1, "bot", "", "✅"), (2, "bot", BETA, "👀")}  # the owner's own was taken back
    assert [(row["bot_comms_paused"], row["updated_at"]) for row in rows["bot_comms_settings"]] == [(0, RELEASED)]
    [late] = [row for row in rows["bot_turns"] if row["turn_id"] == turn]
    assert {k: late[k] for k in ("topic_id", "gate_summary", "reused_agent", "workspace_id")} == {
        "topic_id": topic, "gate_summary": "Rain is near", "reused_agent": 1, "workspace_id": "porch"}
    hosts = {row["host_name"]: row for row in rows["hosts"]}
    assert hosts["host-alpha"]["first_codex_at"] == RELEASED
    assert {s["session_id"] for s in hosts["host-beta"]["uncopied_sessions"]} == {"nameless"}
    # Each once, as it is now: what the old table has of them is not read beside it.
    assert {(row["session_id"], row["size_bytes"], row["copied_at"]) for row in rows["run_agent_transcripts"]} == {
        ("file", 7, RELEASED), ("side", 99, RELEASED), ("rollout", 12, NOW)}
    asked = [query for query in upstream.queries if "AS file_id" in query][-1]
    assert sorted(row["session_id"] for row in upstream.query(asked)[0]) == ["file", "rollout", "side"]


def test_files_of_other_kinds_are_no_sign_that_the_receipts_moved(warehouse, upstream) -> None:  # noqa: F811
    """``blobs`` is there some releases before the receipts go into it."""
    upstream.run(f"CREATE TABLE blobs (kind, run_id, host, name, bytes, created_at, stored_at, data) AS {OTHER_BLOBS}")
    _sync(warehouse, upstream)
    assert _state(warehouse)["hosts_error"] == ""
    assert len(_rows(warehouse, "intelligence_run_agent_transcripts")) == 2


@pytest.mark.parametrize("released", [False, True])
def test_with_neither_place_the_sync_says_so(warehouse, upstream, released) -> None:  # noqa: F811
    if released:
        upstream.release(*MOVES)
        upstream.drop_what_was_left(*MOVES)
        upstream.run("DROP TABLE settings, threads, blobs; ALTER TABLE comms_messages DROP COLUMN reactions")
    else:
        upstream.run("DROP TABLE bot_comms_settings, comms_reads, comms_reactions, run_agent_transcripts;"
                     " DROP TABLE comms_topics, comms_channels CASCADE")
    summary = _sync(warehouse, upstream)
    assert set(summary.comms_errors) == set(COMMS) - {"comms_messages"}
    assert all("no such table" in error for error in summary.comms_errors.values())
    assert _state(warehouse)["status"] == "partial"
    assert _state(warehouse)["hosts_error"] == "host list could not be read"
    assert len(_rows(warehouse, "intelligence_bot_turns")) == 4


@pytest.mark.parametrize("released", [False, True])
def test_one_failed_look_at_the_tables_changes_nothing(warehouse, upstream, released) -> None:  # noqa: F811
    """It is the first request of a sync, and all that is stored hangs on it: a dropped connection is tried again."""
    upstream.run("UPDATE bots SET comms_wakes_enabled = true")
    _sync(warehouse, upstream)
    before = _stored(warehouse)
    if released:
        upstream.release(*MOVES)
    upstream.broken, upstream.failures = "information_schema.columns", 1
    again = _sync(warehouse, upstream, minutes=5)
    assert (again.turns_written, again.comms_errors) == (4, {})
    state = _state(warehouse)
    assert (state["status"], state["hosts_error"], state["hosts_synced_at"]) == ("ok", "", NOW + timedelta(minutes=65))
    after = _stored(warehouse)
    for name in STORED:
        assert after[name] == before[name], name


@pytest.mark.parametrize("released", [False, True])
def test_a_sync_that_cannot_tell_the_shape_stores_nothing(warehouse, upstream, released) -> None:  # noqa: F811
    """The next one reads what it left, however long ago that ended."""
    upstream.run("UPDATE bots SET comms_wakes_enabled = true")
    _sync(warehouse, upstream)
    before, state = _stored(warehouse), _state(warehouse)
    if released:
        upstream.release(*MOVES)
    gate = {"state": Json({"gate_summary": "Hail"})} if released else {"gate_summary": "Hail"}
    turn = str(uuid.uuid4())
    upstream.add("bot_turns", id=turn, bot_id=ALPHA, thread_id=THREAD, kind="routine", status="succeeded", created_at=RELEASED,
                 finished_at=RELEASED, container_id="", **gate)
    upstream.broken = "information_schema.columns"
    with pytest.raises(IntelligenceError, match="57014"):
        _sync(warehouse, upstream, minutes=300)
    blind = _state(warehouse)
    assert blind["status"] == "error" and "could not be read" in blind["hosts_error"]
    for name in ("turns_updated_at", "messages_last_id", "hosts_synced_at", "comms_synced_at", "last_success_at"):
        assert blind[name] == state[name], name
    after = _stored(warehouse)
    for name in STORED:
        assert after[name] == before[name], name

    upstream.broken = ""
    _sync(warehouse, upstream, minutes=301)
    assert (_state(warehouse)["status"], _state(warehouse)["hosts_error"]) == ("ok", "")
    gates = {row["turn_id"]: row["gate_summary"] for row in _rows(warehouse, "intelligence_bot_turns")}
    assert (gates[turn], gates[LONE_TURN]) == ("Hail", "Wind is up")


def test_a_topic_whose_channel_is_missing_is_a_broken_read(warehouse, upstream) -> None:  # noqa: F811
    """No key ties the two in the new shape. Left out, such a topic would be deleted here."""
    other = str(uuid.uuid4())
    upstream.add("comms_topics", id=other, channel_id=OLD_CHANNEL, title="Snow", created_at=NOW, last_message_at=NOW)
    _sync(warehouse, upstream)
    upstream.release(*MOVES)
    upstream.run("DELETE FROM settings WHERE key = 'old'")
    summary = _sync(warehouse, upstream, minutes=5)
    assert set(summary.comms_errors) == {"comms_topics"}
    assert {row["topic_id"]: row["channel_id"] for row in _rows(warehouse, "intelligence_comms_topics")} == {
        TOPIC: CHANNEL, other: OLD_CHANNEL}


def test_a_topic_turn_stored_without_its_topic_gets_it_in_the_new_shape(warehouse, upstream) -> None:  # noqa: F811
    _sync(warehouse, upstream)
    upstream.release(*MOVES)
    warehouse._command("UPDATE @intelligence_bot_turns SET topic_id = ''")
    warehouse._command("UPDATE @intelligence_sync_state SET turns_updated_at = %s", (NOW + timedelta(days=1),))
    _sync(warehouse, upstream, minutes=5)
    assert {row["turn_id"]: row["topic_id"] for row in _rows(warehouse, "intelligence_bot_turns") if row["topic_id"]} == {TURN: TOPIC}


def test_the_upstream_is_looked_at_once_a_run_and_anew_in_the_next(warehouse, upstream) -> None:  # noqa: F811
    """One runner over a release: it goes on in the new shape."""
    runner = IntelligenceSyncRunner(warehouse=warehouse, client=upstream, account=ACCOUNT)
    for minutes in (0, 5):
        upstream.queries.clear()
        assert runner.sync(now=NOW + timedelta(hours=1, minutes=minutes)).comms_errors == {}
        assert sum("information_schema.columns" in query for query in upstream.queries) == 1
        if not minutes:
            upstream.release(*MOVES)
            upstream.drop_what_was_left(*MOVES)
