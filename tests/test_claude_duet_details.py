"""Routines, files, artifacts, memory, sub-agents and the sessions nobody posted from."""

import base64
from datetime import UTC, datetime
from hashlib import sha256
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from personal_data_warehouse import claude_duet, duet_backfill, duet_store
from personal_data_warehouse.claude_duet import event_row, sync
from personal_data_warehouse.duet_client import Client, ProtocolError, RateLimited, Refused, Unavailable
from personal_data_warehouse.duet_details import note_version, rebuild_notes, routine_record
from personal_data_warehouse.duet_store import DUET_TABLES
from tests.test_claude_duet import LATER, WHEN, WorkSample, message
from tests.test_timeline import warehouse
from tests.warehouse_setup import provision_every_table

SLUG = "00000000-0000-4000-8000-000000000001"
DOCUMENT = "00000000-0000-4000-8000-000000000002"
RUNTIME = b"<!-- frame-runtime --><script>example()</script><!-- /frame-runtime -->"


class Files:
    """An object store that remembers what it was given."""

    def __init__(self):
        self.stored = {}
        self.puts = 0

    def put_file(self, *, path, object_key, content_sha256, content_type, app_properties):
        self.puts += 1
        self.stored[content_sha256] = path.read_bytes()
        return dict(storage_backend="test", storage_key=object_key, storage_file_id=content_sha256, storage_url="")


def routine(rid="trig_daily", **extra):
    return {
        "id": rid,
        "name": "Example routine",
        "cron_expression": "0 9 * * *",
        "enabled": True,
        "created_at": WHEN,
        "updated_at": WHEN,
        "hearth_channel_id": "chan_test",
        "persistent_session_id": "session_owner",
        "derived_state": {"prompt": "Write the example note.", "model": "example-model"},
        "last_run": {"session_id": "cse_silent", "fired_at": WHEN, "status": "ok"},
        "api_token_hint": "hint-to-drop",
        "mcp_connections": [{"headers": {"Authorization": "header-to-drop"}}],
        "session_request": {"environment_variables": {"EXAMPLE": "variable-to-drop"}},
    } | extra


def work_event(i, sid, content, kind="assistant", **payload):
    return dict(
        event_id=f"{sid}_{i}",
        sequence_num=str(i),
        event_type=kind,
        created_at=WHEN,
        source="worker",
        payload={"type": kind, "message": {"content": content}, **payload},
    )


def call(i, sid, name, arguments, answer):
    """A tool call and its answer, as two stored events."""
    used = dict(type="tool_use", id=f"toolu_{sid}_{i}", name=name, input=arguments)
    text = answer if isinstance(answer, str) else json.dumps(answer)
    done = dict(type="tool_result", tool_use_id=used["id"], content=[{"type": "text", "text": text}])
    return [work_event(i, sid, [used]), work_event(i + 1, sid, [done], kind="user")]


class DetailSample(WorkSample):
    def __init__(self):
        super().__init__()
        self.routines = [routine()]
        self.runs = [{"id": "cse_silent", "trigger_id": "trig_daily", "tags": ["example"], "last_event_at": WHEN}]
        self.tagged = []
        self.events = {"cse_silent": [work_event(1, "cse_silent", "Nobody saw this")]}
        self.gone = set()
        self.instructions = "Be brief."
        self.chats = []
        self.project = [dict(path="notes/plan.md", name="plan.md", size_bytes=12, modified_at=WHEN)]
        self.table = "name,value\na,1\n"
        self.page = b"<html><p>First page</p></html>"
        self.artifact = {"live": "1700000001-aaaa", "history": ["1700000001-aaaa"]}
        self.artifact_at = WHEN
        self.old_pages = {}
        self.threads = {}

    def get(self, path, org=None, **params):
        name = path.rsplit("/", 1)[-1]
        if name in self.gone:
            self.calls.append((path, None))
            raise Unavailable("Duet returned HTTP 404")
        if path.startswith("/api/frame/") or path.startswith("/v1/code/triggers") or "chat_conversations" in path:
            self.calls.append((path, None))
            return self.extra(path, name, params)
        if name in self.threads:
            self.calls.append((path, None))
            return {"data": self.threads[name]}
        for run in self.runs + self.tagged:
            if path.endswith("/sessions/" + run["id"]):
                self.calls.append((path, None))
                return {"response_shape": run | {"created_for_hearth_channel_id": run.get("channel", "")}}
            if path.endswith(f"/sessions/{run['id']}/events"):
                self.calls.append((path, params.get("cursor")))
                return {"data": [] if params.get("cursor") else self.events[run["id"]], "resume_cursor": "end"}
        if path.endswith("/config"):
            return {"config": {"system_prompt_addendum": self.instructions, "mcp_servers": ["server-to-drop"]}}
        if path.endswith("/content"):
            return {"type": "file", "data": base64.b64encode(b"attached bytes").decode()}
        if "/attached_outputs/" in path:
            return {"type": "text", "content": self.table, "size_bytes": len(self.table)}
        page = super().get(path, org, **params)
        if path.endswith("/channels"):
            page["data"][0]["channel_session_id"] = "cse_owner"
        if path.endswith("/channels/v1/code/sessions") or path.endswith("/v1/code/sessions"):
            assert params["include_trigger_sessions"] == "true"
            # Duet's plain list leaves out a channel's own work and says nothing about it.
            if params.get("tags"):
                assert "config:aibo" in params["tags"]
                page["data"] = self.tagged
            else:
                page["data"] += self.runs
        if path.endswith("/chan_test/timeline"):
            page["data"].append(
                message(
                    "cmsg_files",
                    attachments=[dict(file_id="file_one", filename="photo.png", mime_type="image/png", size_bytes="14")],
                    attached_outputs=[
                        dict(id="out_one.a", kind="file", filename="table.csv", path="out/table.csv", size_bytes="9"),
                        dict(id="out_two", kind="link", href="https://example.com"),
                    ],
                )
            )
        if path.endswith("/artifacts"):
            page = {"data": [dict(slug=s, title="Example page", updated_at=WHEN) for s in (SLUG, DOCUMENT)]}
        return page

    def extra(self, path, name, params):
        if path == "/v1/code/triggers":
            return {"data": self.routines if params["persistent_session_id"] == "cse_owner" else []}
        if path.startswith("/v1/code/triggers/"):
            return {"trigger": next(r for r in self.routines if r["id"] == name)}
        if path.endswith("/chat_conversations"):
            return self.chats if not params["offset"] else []
        if "chat_conversations" in path:
            return next(c for c in self.chats if c["uuid"] == name)
        if path.endswith("/artifacts"):
            return {"artifacts": [dict(id=s, updated_at=self.artifact_at) for s in (SLUG, DOCUMENT)]}
        if "/versions/" in path:
            about = {v: dict(title="Example page", created_at=WHEN, seq=i) for i, v in enumerate(self.artifact["history"])}
            return self.artifact | {"versions": about}
        version = params.get("ver") or self.artifact["live"]
        view = {"ver": version, "assetToken": "page-token-" + version, "title": "Example page"}
        if name == DOCUMENT:
            return view | {"contentStore": "pages", "files": [dict(path="index.html", src={"slug": "shared-viewer"})]}
        if version == self.artifact["live"]:
            digest = sha256(self.page).hexdigest()
            view["files"] = [dict(path="index.html", contentType="text/html", sha256=digest, size=len(self.page))]
        return view

    def page_file(self, slug, version, path, token):
        assert token == "page-token-" + version
        body = self.page if version == self.artifact["live"] else self.old_pages[version]
        return RUNTIME + body

    def project_files(self, org, channel):
        return {"files": self.project if channel == "chan_test" else []}


@pytest.fixture
def duet(warehouse):
    provision_every_table(warehouse)
    client, files = DetailSample(), Files()
    return SimpleNamespace(
        wh=warehouse,
        client=client,
        files=files,
        sync=lambda: sync(warehouse, client, lambda: files),
        query=warehouse._query,
        # The slow parts are asked for again at once instead of an hour or a day later.
        later=lambda: warehouse._command("UPDATE @claude_duet_checks SET checked_at=now() - interval '2 days'"),
        errors=lambda: warehouse._query("SELECT read_error FROM @source_upstream_observations WHERE pipeline='claude_duet'"),
    )


def every_row(wh):
    return {
        t: wh._query(f"SELECT {', '.join(columns)}, xmin::text FROM @{t} ORDER BY {', '.join(key)}")
        for t, (columns, key) in (DUET_TABLES | {"claude_duet_events": (("event_uuid",), ("event_uuid",))}).items()
    }


def test_a_second_poll_writes_nothing_and_a_restarted_one_ends_the_same(duet):
    duet.sync()
    assert duet.errors() == [("",)]
    first = every_row(duet.wh)
    puts = duet.files.puts
    assert all(first.values())
    duet.sync()
    duet.later()
    duet.sync()
    assert every_row(duet.wh) == first
    assert duet.files.puts == puts

    # Start over, stopping at every later request in turn, and finish once.
    stable = lambda rows: {
        t: [tuple(v for c, v in zip(DUET_TABLES.get(t, (("event_uuid",),))[0], r)
                  if c not in ("ingested_at", "sync_version", "recorded_at", "version_id")) for r in found]
        for t, found in rows.items()
    }
    for table in [*DUET_TABLES, "claude_duet_events", "claude_duet_sync_state", "claude_duet_checks"]:
        duet.wh._command(f"DELETE FROM @{table}")
    original, budget = duet.client.get, 0

    def get(path, org=None, **params):
        nonlocal left
        left -= 1
        if left < 0:
            raise RateLimited()
        return original(path, org, **params)

    duet.client.get = get
    for budget in range(5, 60, 7):
        left = budget
        try:
            duet.sync()
        except RateLimited:
            pass
    duet.client.get = original
    duet.sync()
    assert stable(every_row(duet.wh)) == stable(first)


def test_a_routine_run_nobody_heard_from_is_found_by_the_listing(duet):
    duet.sync()
    assert duet.query("SELECT routine_id, channel_id FROM @claude_duet_sessions WHERE session_id='cse_silent'") == [
        ("trig_daily", "")
    ]
    # A run has no typed prompt, so nothing in it may become a searchable turn.
    assert duet.query("SELECT role, entrypoint, text FROM @claude_duet_events WHERE session_id='cse_silent'") == [
        ("meta", "duet_work", "Nobody saw this")
    ]
    duet.client.runs.append({"id": "cse_late", "trigger_id": "trig_daily", "last_event_at": LATER})
    duet.client.events["cse_late"] = [work_event(1, "cse_late", "Nor this")]
    duet.client.calls.clear()
    duet.sync()
    assert duet.query("SELECT count(*) FROM @claude_duet_events WHERE session_id='cse_late'") == [(1,)]
    # The listing already says what moved, so an unchanged session costs no request.
    assert not any(path.endswith("/cse_silent") for path, _ in duet.client.calls)


def test_channel_work_that_only_the_tagged_listing_names_is_found(duet):
    duet.client.tagged = [{"id": "cse_hidden", "channel": "chan_test", "last_event_at": WHEN}]
    duet.client.events["cse_hidden"] = [work_event(1, "cse_hidden", "Work nobody linked")]
    duet.sync()
    assert duet.query("SELECT channel_id FROM @claude_duet_sessions WHERE session_id='cse_hidden'") == [("chan_test",)]
    assert duet.query("SELECT entrypoint FROM @claude_duet_events WHERE session_id='cse_hidden'") == [("duet_work",)]
    duet.client.calls.clear()
    duet.sync()
    assert not any(path.endswith("/cse_hidden") for path, _ in duet.client.calls)


def test_an_event_added_without_moving_the_session_is_still_read(duet, monkeypatch):
    late = [work_event(2, "cse_silent", None, kind="control_request", request={"subtype": "end_session"})]
    original = duet.client.get

    def get(path, org=None, **params):
        if path.endswith("/cse_silent/events") and params.get("cursor"):
            duet.client.calls.append((path, params["cursor"]))
            return {"data": late, "resume_cursor": "end"}
        return original(path, org, **params)

    ended = datetime.now(UTC).isoformat()
    duet.client.runs[0]["last_event_at"] = ended
    duet.sync()
    stored = "SELECT count(*) FROM @claude_duet_events WHERE event_uuid='cse_silent_2'"
    duet.client.get = get
    duet.sync()
    assert duet.query(stored) == [(0,)]
    duet.later()
    duet.sync()
    assert duet.query(stored) == [(1,)]
    assert duet.errors() == [("",)]

    def asked():
        duet.client.calls.clear()
        duet.sync()
        return [path for path, _ in duet.client.calls if path.endswith("/cse_silent/events")]

    assert not asked()
    # A session imported before this check existed is read once more, however old it is.
    duet.client.runs[0]["last_event_at"] = WHEN
    duet.sync()
    duet.wh._command("DELETE FROM @claude_duet_checks WHERE item='events:cse_silent'")
    monkeypatch.setattr(claude_duet, "TAIL_CHECKS", 0)
    assert not asked()
    monkeypatch.undo()
    assert asked()
    duet.later()
    assert not asked()


def test_threads_an_agent_opened_are_read_even_when_nobody_posted(duet):
    opened = [("cse_thread", "cmsg_opened"), ("cse_deleted", "cmsg_deleted")]
    events = []
    for i, (sid, root) in enumerate(opened):
        events += call(2 + i * 2, "cse_silent", "mcp__hearthbot__start_thread_session", {}, json.dumps(dict(session_id=sid, thread_id=root)) + " Opened.")
    duet.client.runs[0]["channel"] = "chan_test"
    duet.client.events["cse_silent"] += events
    duet.client.threads = {"cmsg_opened": [message("cmsg_opened", author_agent_id="agent_test")]}
    duet.client.gone = {"cse_deleted", "cmsg_deleted"}
    original = duet.client.get

    def get(path, org=None, **params):
        # Not in the listing: only the tool's answer names it.
        if path.endswith("/cse_thread"):
            return {"response_shape": {"id": "cse_thread", "last_event_at": WHEN}}
        if path.endswith("/cse_thread/events"):
            return {"data": [work_event(1, "cse_thread", "Thread work")], "resume_cursor": "end"}
        return original(path, org, **params)

    duet.client.get = get
    duet.sync()
    duet.sync()
    assert duet.query("SELECT channel_id FROM @claude_duet_sessions WHERE session_id='cse_thread'") == [("chan_test",)]
    assert duet.query("SELECT count(*) FROM @claude_duet_events WHERE event_uuid='cmsg_opened'") == [(1,)]
    # A deleted one is recorded, is not an error, and is not asked for on every poll.
    assert duet.query(
        "SELECT item, answer FROM @claude_duet_checks WHERE item LIKE '%%deleted' ORDER BY 1"
    ) == [("cse_deleted", "Duet returned HTTP 404"), ("thread:chan_test/cmsg_deleted", "Duet returned HTTP 404")]
    assert duet.errors() == [("",)]
    duet.client.calls.clear()
    duet.sync()
    assert not any("deleted" in path for path, _ in duet.client.calls)
    duet.later()
    duet.client.gone = set()
    duet.client.runs.append({"id": "cse_deleted", "last_event_at": WHEN})
    duet.client.events["cse_deleted"] = []
    duet.sync()
    assert duet.query("SELECT count(*) FROM @claude_duet_sessions WHERE session_id='cse_deleted'") == [(1,)]


def test_changed_routine_keeps_every_wording_and_a_deleted_one_stays(duet):
    duet.sync()
    for day, prompt in ((2, "Write a longer example note."), (3, "Write the example note.")):
        duet.client.routines = [
            routine(updated_at=f"2025-01-0{day}T00:00:00Z", derived_state={"prompt": prompt, "model": "example-model"})
        ]
        duet.sync()
        duet.sync()
    wordings = "SELECT content, settings, provenance FROM @claude_duet_versions WHERE kind='routine' ORDER BY recorded_at"
    assert duet.query(wordings) == [
        ("Write the example note.", "0 9 * * *", "provider"),
        ("Write a longer example note.", "0 9 * * *", "provider"),
        ("Write the example note.", "0 9 * * *", "provider"),
    ]
    # Another run moves the routine's times, which is not another wording.
    duet.client.routines[0] |= dict(updated_at="2025-01-04T00:00:00Z", next_run_at="2025-01-05T09:00:00Z")
    duet.sync()
    assert len(duet.query(wordings)) == 3
    duet.client.routines[0] |= dict(updated_at="2025-01-05T00:00:00Z", cron_expression="0 10 * * *")
    duet.sync()
    assert duet.query(wordings)[-1][1] == "0 10 * * *"
    duet.client.routines, duet.client.gone = [], {"trig_daily"}
    duet.sync()
    state = "SELECT is_deleted, prompt, cron_expression, last_run_session_id, session_id FROM @claude_duet_routines"
    assert duet.query(state) == [(1, "Write the example note.", "0 10 * * *", "cse_silent", "cse_owner")]
    assert duet.errors() == [("",)]
    duet.client.calls.clear()
    duet.sync()
    assert not any("trig_daily" in path for path, _ in duet.client.calls)


def test_a_request_duet_no_longer_understands_is_an_error_not_a_deletion(duet):
    duet.sync()
    duet.client.routines = []
    original = duet.client.get

    def get(path, org=None, **params):
        if path.endswith(("/trig_daily", "/cse_work", "/threads/cmsg_root")):
            raise Refused("Duet returned HTTP 400")
        return original(path, org, **params)

    duet.client.get = get
    duet.client.activity = LATER
    duet.sync()
    assert duet.query("SELECT is_deleted FROM @claude_duet_routines") == [(0,)]
    assert not duet.query("SELECT 1 FROM @claude_duet_checks WHERE answer LIKE '%%400'")
    assert {part.split(" reads")[0] for part in duet.errors()[0][0].split(", ")} == {"routine", "session", "thread"}


def test_a_failed_routine_read_does_not_delete_it(duet):
    duet.sync()
    duet.client.routines = []
    duet.client.broken = "/trig_daily"
    original = duet.client.extra
    duet.client.extra = lambda path, name, params: (
        (_ for _ in ()).throw(ProtocolError("HTTP 500")) if name == "trig_daily" else original(path, name, params)
    )
    duet.sync()
    assert duet.query("SELECT is_deleted FROM @claude_duet_routines") == [(0,)]
    assert "routine" in duet.errors()[0][0]


def test_routine_settings_that_can_hold_a_credential_are_never_stored(duet):
    duet.sync()
    stored = repr(every_row(duet.wh))
    assert "Write the example note." in stored and "Be brief." in stored
    assert "to-drop" not in stored
    assert "anything_new" not in routine_record(routine(anything_new="x"))


def test_earlier_and_deleted_routines_come_back_from_stored_tool_answers(duet):
    old = routine(updated_at="2024-12-01T00:00:00Z", derived_state={"prompt": "The first wording."})
    lost = routine("trig_lost", derived_state={"prompt": "A deleted routine."}, last_run=None)
    duet.client.events["cse_silent"] += call(2, "cse_silent", "mcp__claude-code-remote__list_triggers", {}, json.dumps({"data": [old, lost]}) + "\nTimes are UTC.")
    duet.client.events["cse_silent"] += call(4, "cse_silent", "mcp__claude-code-remote__get_trigger", {}, "not json")
    duet.client.gone = {"trig_lost"}
    duet.sync()
    assert duet.query(
        "SELECT content, provenance FROM @claude_duet_versions WHERE kind='routine' ORDER BY item_id, recorded_at"
    ) == [
        ("The first wording.", "tool_result"),
        ("Write the example note.", "provider"),
        ("A deleted routine.", "tool_result"),
    ]
    assert duet.query("SELECT routine_id, is_deleted, prompt FROM @claude_duet_routines ORDER BY 1") == [
        ("trig_daily", 0, "Write the example note."),
        ("trig_lost", 1, "A deleted routine."),
    ]


def sub_agent_events(sid):
    agent = dict(agent_id="agent_1", parent_tool_use_id="toolu_main", subagent_type="Explore", task_description="Look around")
    return [
        work_event(1, sid, [dict(type="thinking", thinking="A plan.")]),
        work_event(2, sid, [dict(type="tool_use", id="toolu_main", name="Agent", input={})]),
        work_event(3, sid, "Look at the example", kind="user", **agent),
        work_event(4, sid, [dict(type="tool_use", id="toolu_sub", name="Read", input={})], **agent),
        dict(work_event(5, sid, "", kind="system"), payload=dict(type="system", agent_id="agent_1")),
    ]


def test_thinking_is_readable_and_sub_agent_work_names_its_parent(duet):
    duet.client.events["cse_silent"] = sub_agent_events("cse_silent")
    duet.sync()
    assert duet.query(
        "SELECT role, subtype, text, is_sidechain, parent_uuid FROM @claude_duet_events WHERE session_id='cse_silent' ORDER BY seq"
    ) == [
        ("meta", "thinking", "A plan.", 0, ""),
        ("tool", "tool_use", "", 0, ""),
        ("system", "message", "Look at the example", 1, "toolu_main"),
        ("tool", "tool_use", "", 1, "toolu_main"),
        ("system", "", "", 1, ""),
    ]
    assert duet.query(
        """SELECT a.agent_id, a.subagent_type, a.task_description, a.event_count, p.tool_name
           FROM @marts_ai_conversations_duet_subagents a
           JOIN @claude_duet_events p ON p.session_id = a.session_id AND p.turn_id = a.parent_tool_use_id"""
    ) == [("agent_1", "Explore", "Look around", 3, "Agent")]


def test_thinking_in_a_standalone_session_is_not_a_conversation_turn():
    event = work_event(1, "cse_test", [dict(type="thinking", thinking="A plan."), dict(type="thinking", thinking="")])
    row = event_row(event, {"id": "cse_test"}, "test@example.com", "")
    assert (row["role"], row["subtype"], row["text"]) == ("meta", "thinking", "A plan.")
    event = work_event(1, "cse_test", [dict(type="thinking", thinking="A plan."), dict(type="text", text="An answer")])
    row = event_row(event, {"id": "cse_test"}, "test@example.com", "")
    assert (row["role"], row["text"]) == ("assistant", "An answer")


def test_backfill_gives_old_rows_the_current_labels_once(duet):
    duet.client.events["cse_silent"] = sub_agent_events("cse_silent")
    duet.sync()
    query = "SELECT event_uuid, role, text, is_sidechain, parent_uuid, entrypoint FROM @claude_duet_events ORDER BY 1"
    expected = duet.query(query)
    duet.wh._command(
        "UPDATE @claude_duet_events SET text='', is_sidechain=0, parent_uuid='' WHERE session_id='cse_silent' AND text <> 'Look at the example'"
    )
    duet.wh._command("UPDATE @claude_duet_events SET is_sidechain=0, parent_uuid='' WHERE session_id='cse_silent'")
    duet.wh._command("UPDATE @claude_duet_sessions SET routine_id=''")
    damaged = duet.query(query)
    counted = duet_backfill.backfill(duet.wh, size=2)
    assert duet.query(query) == damaged != expected
    assert (counted["thinking_text"], counted["sub_agent"], counted["sessions_with_a_routine"]) == (1, 3, 1)
    assert duet_backfill.backfill(duet.wh, apply=True, size=2) == counted
    assert duet.query(query) == expected
    assert duet.query("SELECT routine_id FROM @claude_duet_sessions WHERE session_id='cse_silent'") == [("trig_daily",)]
    assert "changed" not in duet_backfill.backfill(duet.wh, apply=True)


def test_files_keep_their_bytes_or_the_reason_there_are_none(duet):
    provision_every_table(duet.wh)
    duet.client.gone = {"out_one.a"}
    duet.sync()
    rows = duet.query(
        """SELECT attachment_id, parent_id, mime_type, is_stored, is_deleted, not_stored_reason, size_bytes
           FROM @marts_files_attachments WHERE source='claude_duet' ORDER BY 1"""
    )
    assert rows == [
        (f"{SLUG}/index.html@1700000001-aaaa", SLUG, "text/html", 1, 0, "", len(duet.client.page)),
        ("chan_test:notes/plan.md", "chan_test", "text/markdown", 0, 0, "listing_only", 12),
        ("file_one", "cmsg_files", "image/png", 1, 0, "", 14),
        ("out_one.a", "cmsg_files", "text/csv", 0, 0, "Duet returned HTTP 404", 9),
    ]
    assert b"attached bytes" in duet.files.stored.values()
    # A missing file is asked for again a day later, not on every poll.
    duet.client.calls.clear()
    duet.client.gone = set()
    duet.sync()
    missing = "SELECT storage_file_id = '' FROM @claude_duet_files WHERE kind='output'"
    assert duet.query(missing) == [(True,)]
    duet.client.project = []
    duet.later()
    duet.sync()
    assert duet.query(missing) == [(False,)]
    assert duet.query("SELECT is_deleted FROM @claude_duet_files WHERE kind='project_file'") == [(1,)]


def test_a_project_file_named_by_a_message_keeps_each_version_it_is_seen_in(duet):
    duet.client.project = [dict(path="out/table.csv", name="table.csv", size_bytes=15, modified_at=WHEN)]
    duet.sync()
    duet.client.table = "name,value\na,2\n"
    duet.client.project[0]["modified_at"] = LATER
    duet.later()
    duet.sync()
    stored = "SELECT version_id, content_sha256, is_deleted FROM @claude_duet_files WHERE kind='project_file' ORDER BY 1"
    hashes = [sha256(t.encode()).hexdigest() for t in ("name,value\na,1\n", "name,value\na,2\n")]
    assert duet.query(stored) == [(WHEN, hashes[0], 0), (LATER, hashes[1], 0)]
    listing, duet.client.project = duet.client.project, []
    duet.later()
    duet.sync()
    assert [row[2] for row in duet.query(stored)] == [1, 1]
    duet.client.project = listing
    duet.later()
    duet.sync()
    assert [row[2] for row in duet.query(stored)] == [0, 0]


def test_a_cut_off_file_is_retried_not_stored(duet):
    original = duet.client.get

    def get(path, org=None, **params):
        page = original(path, org, **params)
        return page | {"size_bytes": 99} if "/attached_outputs/" in path else page

    duet.client.get = get
    duet.sync()
    assert not duet.query("SELECT 1 FROM @claude_duet_files WHERE kind='output'")
    assert "file" in duet.errors()[0][0]
    duet.client.get = original
    duet.sync()
    assert duet.query("SELECT size_bytes FROM @claude_duet_files WHERE kind='output'") == [(15,)]


def test_a_broken_file_store_does_not_stop_the_conversations(duet):
    def broken():
        raise RuntimeError("no file store")

    with pytest.raises(RuntimeError):
        sync(duet.wh, duet.client, broken)
    assert duet.query("SELECT count(*) FROM @claude_duet_routines") == [(1,)]
    assert duet.query("SELECT count(*) FROM @claude_duet_channels") == [(2,)]
    duet.sync()
    assert duet.files.stored


def test_an_edited_artifact_keeps_each_version(duet):
    duet.sync()
    duet.client.old_pages = {"1700000001-aaaa": duet.client.page, "1700000002-bbbb": b"<p>Between polls</p>"}
    duet.client.page = b"<p>Third page</p>"
    duet.client.artifact = {"live": "1700000003-cccc", "history": ["1700000001-aaaa", "1700000002-bbbb", "1700000003-cccc"]}
    duet.sync()
    pages = "SELECT version_id, content FROM @claude_duet_versions WHERE kind='artifact' AND item_id=%s ORDER BY 1"
    assert len(duet.query(pages, (SLUG,))) == 1, "an unchanged listing time costs no artifact read"
    duet.client.artifact_at = LATER
    duet.sync()
    assert duet.query(pages, (SLUG,)) == [
        ("1700000001-aaaa", "<html><p>First page</p></html>"),
        ("1700000002-bbbb", "<p>Between polls</p>"),
        ("1700000003-cccc", "<p>Third page</p>"),
    ]
    # A Claude Docs page is only the shared viewer: say so instead of storing the viewer as its text.
    assert {(text, why) for text, why in duet.query(
        "SELECT content, provenance FROM @claude_duet_versions WHERE kind='artifact' AND item_id=%s", (DOCUMENT,)
    )} == {("", "document_text_not_served")}
    assert "token" not in repr(every_row(duet.wh))


def test_an_artifact_version_without_pages_says_so_and_a_missing_live_page_is_an_error(duet):
    original = duet.client.page_file

    def page_file(slug, version, path, token):
        if version == "1700000000-0000":
            raise Unavailable("Duet returned HTTP 404")
        return original(slug, version, path, token)

    duet.client.page_file = page_file
    duet.client.artifact["history"].insert(0, "1700000000-0000")
    duet.sync()
    assert duet.query(
        "SELECT version_id, provenance FROM @claude_duet_versions WHERE kind='artifact' AND item_id=%s ORDER BY 1", (SLUG,)
    ) == [("1700000000-0000", "pages_not_served"), ("1700000001-aaaa", "provider")]
    duet.client.page_file = Mock(side_effect=Unavailable("Duet returned HTTP 404"))
    duet.client.artifact = {"live": "1700000009-9999", "history": ["1700000009-9999"]}
    duet.client.artifact_at = LATER
    duet.sync()
    assert "artifact" in duet.errors()[0][0]


def test_text_postgres_cannot_hold_breaks_no_read(duet):
    """A NUL in one event must not stop the reads of every other."""
    odd = "a\x00b \U0001f600 c:\\u0000"
    duet.client.runs.append({"id": "cse_lead", "trigger_id": "trig_daily", "title": "cut\x00", "last_event_at": WHEN})
    duet.client.events["cse_lead"] = [
        work_event(1, "cse_lead", [{"type": "text", "text": odd}], agent_id="agent_one", parent_tool_use_id="toolu_parent",
                   task_description="Smile \U0001f600")
    ]
    original = duet.client.get

    def get(path, org=None, **params):
        page = original(path, org, **params)
        if path.endswith("/chan_test/timeline"):
            page["data"][-1]["body"] = odd
        return page

    duet.client.get = get
    duet.sync()
    assert duet.errors() == [("",)]
    assert duet.query("SELECT agent_id, task_description FROM @marts_ai_conversations_duet_subagents") == [
        ("agent_one", "Smile \U0001f600")
    ]
    assert duet.query("SELECT count(*) FROM @claude_duet_files WHERE kind='output' AND storage_file_id<>''") == [(1,)]
    assert duet_backfill.backfill(duet.wh, apply=True)["scanned"] and not duet_backfill.backfill(duet.wh).get("changed")


def test_half_an_emoji_does_not_reach_the_warehouse():
    body = {"cut": "a\ud83d", "low": "\ude00b", "whole": "\U0001f600", "typed": "\\ud83d"}
    transport = SimpleNamespace(get=Mock(return_value=answer(json.dumps(body).encode())))
    assert Client("sample-login", transport=transport, pages=transport).get("/api/account") == body | {
        "cut": "a\ufffd", "low": "\ufffdb"
    }


def test_an_artifact_version_that_is_gone_does_not_hide_the_live_one(duet):
    original = duet.client.get

    def get(path, org=None, **params):
        if params.get("ver") == "1700000000-0000":
            raise Unavailable("Duet returned HTTP 404")
        return original(path, org, **params)

    duet.client.get = get
    duet.client.artifact["history"].insert(0, "1700000000-0000")
    duet.sync()
    assert duet.query(
        "SELECT version_id, provenance FROM @claude_duet_versions WHERE kind='artifact' AND item_id=%s ORDER BY 1", (SLUG,)
    ) == [("1700000000-0000", "pages_not_served"), ("1700000001-aaaa", "provider")]


def test_another_organization_does_not_receive_this_ones_notes(duet):
    duet.client.events["cse_silent"] += call(
        2, "cse_silent", "mcp__memory__memory_write", {"path": "/notes/example.md", "content": "Example"}, saved("Example")
    )
    duet.sync()
    assert len(list(duet_store.tool_results(duet.wh, "org_test", "memory_write"))) == 1
    assert not list(duet_store.tool_results(duet.wh, "org_other", "memory_write"))


def test_an_artifact_page_that_fails_its_hash_is_not_stored(duet):
    duet.client.page_file = lambda *_: b"something else"
    duet.sync()
    assert not duet.query("SELECT 1 FROM @claude_duet_files WHERE kind='artifact_page'")
    assert "artifact" in duet.errors()[0][0]


def note(name, arguments, answer):
    return dict(
        tool_name="mcp__memory__memory_" + name, channel_id="chan_test", session_id="cse_test", event_uuid=f"event_{name}",
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC), call={"path": "/notes/a.md"} | arguments, result=answer,
    )


def saved(text):
    return f"Saved. [version: {note_version(text)}] (pass as if_version)"


def test_memory_notes_are_replayed_and_only_proven_text_is_kept():
    first, second, third = "one\n", "one\ntwo\n", "1\ntwo\n"
    wrapped = (f"[version: {note_version(third)}] (pass)\n<own-project-notes nonce=\"ab12\" untrusted=\"true\">\n"
               f"Stored text follows.\n{third}\n</own-project-notes nonce=\"ab12\">")
    calls = [
        note("write", {"content": first}, saved(first)),
        note("append", {"content": "two\n", "if_version": note_version(first)}, saved(second)),
        note("str_replace", {"old_str": "one", "new_str": "1", "if_version": note_version(second)}, saved(third)),
        note("read", {}, wrapped),
        note("str_replace", {"old_str": "x", "new_str": "y", "if_version": "000000000000"}, saved("unknown base")),
        note("append", {"content": "!", "if_version": note_version(third)}, saved("not what this edit gives")),
        note("read", {"path": "/account/me.md"}, "[version: 0123456789ab] (pass)\nShown differently"),
        note("read", {}, "memory_read failed: not found"),
    ]
    found = [(n["item"], n["text"], n["provenance"]) for n in rebuild_notes(calls)]
    assert found == [
        ("chan_test:/notes/a.md", first, "rebuilt"),
        ("chan_test:/notes/a.md", second, "rebuilt"),
        ("chan_test:/notes/a.md", third, "rebuilt"),
        ("chan_test:/notes/a.md", "", "not_rebuilt"),
        ("chan_test:/notes/a.md", "", "not_rebuilt"),
        ("/account/me.md", "Shown differently", "read_result"),
    ]
    # A later full read supplies the base an earlier edit was missing.
    late = [calls[1], note("read", {}, f"[version: {note_version(first)}] (pass)\n{first}")]
    assert [n["provenance"] for n in rebuild_notes(late)] == ["rebuilt", "rebuilt"]


def test_memory_and_document_reads_land_as_versions(duet):
    page = {"rev": 3, "data": {"rev": 3, "complete": True, "xml": "<doc node='n'><p>Example</p></doc>"}}
    partial = {"rev": 4, "data": {"rev": 4, "complete": False, "xml": "<doc node='n'>cut</doc>"}}
    target = {"container": {"id": DOCUMENT, "kind": "project"}, "ref": {"id": "n", "object": "node"}}
    events = call(2, "cse_silent", "mcp__memory__memory_write", {"path": "/a.md", "content": "one\n"}, saved("one\n"))
    events += call(4, "cse_silent", "mcp__Claude_Docs__read", target, json.dumps(page) + "\nA note for the agent")
    events += call(6, "cse_silent", "mcp__Claude_Docs__read", target, partial)
    duet.client.events["cse_silent"] += events
    duet.sync()
    assert duet.query(
        "SELECT kind, item_id, content, provenance FROM @claude_duet_versions WHERE kind IN ('memory_note', 'document') ORDER BY 1"
    ) == [
        ("document", f"{DOCUMENT}/n", "<doc node='n'><p>Example</p></doc>", "read_result"),
        ("memory_note", ":/a.md", "one\n", "rebuilt"),
    ]


def test_changed_channel_instructions_keep_the_old_ones(duet):
    duet.sync()
    duet.client.instructions = "Be thorough."
    duet.sync()
    wordings = "SELECT content FROM @claude_duet_versions WHERE kind='channel_settings' AND item_id='chan_test' ORDER BY recorded_at"
    assert duet.query(wordings) == [("Be brief.",)], "settings are read hourly, not on every poll"
    duet.later()
    duet.sync()
    assert duet.query(wordings) == [("Be brief.",), ("Be thorough.",)]


def test_ordinary_chats_land_without_the_desktop_login(duet):
    duet.client.chats = [
        dict(
            uuid="00000000-0000-4000-8000-00000000000c", name="Example chat", updated_at=WHEN, created_at=WHEN,
            chat_messages=[
                dict(uuid="m1", sender="human", created_at=WHEN, content=[{"type": "text", "text": "A question"}]),
                dict(uuid="m2", sender="assistant", created_at=WHEN, content=[{"type": "thinking", "thinking": "Hm."}]),
                dict(uuid="m3", sender="assistant", created_at=WHEN, content=[{"type": "text", "text": "An answer"}]),
            ],
        )
    ]
    duet.sync()
    assert duet.query(
        "SELECT role, text, source FROM @ai_conversation_events WHERE entrypoint='claude_chat' AND event_type='message' ORDER BY seq"
    ) == [("user", "A question", "claude_duet"), ("meta", "Hm.", "claude_duet"), ("assistant", "An answer", "claude_duet")]
    duet.client.calls.clear()
    duet.sync()
    assert sum("chat_conversations" in path for path, _ in duet.client.calls) == 1
    assert duet.wh.read_latest_claude_desktop_credential() is None


def answer(body=b"{}", status=200):
    return SimpleNamespace(status_code=status, content=body, text=body.decode(), json=lambda: json.loads(body))


def test_the_login_never_leaves_claude_ai(monkeypatch):
    monkeypatch.setattr("personal_data_warehouse.duet_client.time.sleep", lambda _: None)
    transport, pages = Mock(), Mock()
    transport.get.return_value = transport.post.return_value = answer(b'{"files": []}')
    pages.get.return_value = answer(b"page")
    client = Client("login-value", transport=transport, pages=pages)
    client.get("/v1/code/triggers", "org_test", persistent_session_id="cse_owner")
    assert "ccr-triggers-2026-01-30" in transport.get.call_args.kwargs["headers"]["anthropic-beta"]
    client.get("/api/frame/" + SLUG, "org_test")
    assert transport.get.call_args.kwargs["params"] == {"org": "org_test"}
    client.project_files("org_test", "chan_test")
    assert client.page_file(SLUG, "1-a", "a b/index.html", "page-token") == b"page"
    for called in [*transport.get.call_args_list, *transport.post.call_args_list]:
        assert called.args[0].startswith("https://claude.ai/") and called.kwargs["allow_redirects"] is False
    assert transport.post.call_args.args == ("https://claude.ai/v1/code/aibo/channels/chan_test/files/list",)
    assert pages.get.call_args.args == (f"https://{SLUG}.frame.claudeusercontent.com/_f/1-a/a%20b/index.html",)
    assert pages.get.call_args.kwargs["allow_redirects"] is False
    assert "login-value" not in repr(pages.mock_calls) and "Cookie" not in repr(pages.mock_calls)


@pytest.mark.parametrize("slug,version,path", [
    ("example.com/x", "1-a", "index.html"), (SLUG + "\n", "1-a", "index.html"), (SLUG, "../1", "index.html"),
    (SLUG, "1-a", "../index.html"), (SLUG, "1-a", "/index.html"), (SLUG, "1-a", "a//b"), (SLUG, "1-a", None),
])
def test_page_addresses_are_built_only_from_checked_parts(slug, version, path):
    pages = Mock()
    with pytest.raises(ProtocolError):
        Client("login-value", transport=Mock(), pages=pages).page_file(slug, version, path, "page-token")
    assert not pages.mock_calls


@pytest.mark.parametrize("path", [
    "/v1/code/channels/chan_test/stream", "/v1/code/channels/chan_test/attachments/file_one",
    "/v1/code/triggers/trig_daily/run", "/api/organizations/org_test/users",
    "/v1/code/aibo/channels/chan_test/files/list", "/v1/code/triggers/../channels",
])
def test_unlisted_addresses_are_refused(path):
    transport = Mock()
    client = Client("login-value", transport=transport)
    with pytest.raises(ProtocolError):
        client.get(path, "org_test")
    assert not transport.mock_calls


def test_a_page_host_answer_is_checked_like_any_other(monkeypatch):
    monkeypatch.setattr("personal_data_warehouse.duet_client.time.sleep", lambda _: None)
    for status, error in ((302, ProtocolError), (400, Refused), (403, ProtocolError), (404, Unavailable), (429, RateLimited)):
        pages = Mock()
        pages.get.return_value = answer(status=status)
        with pytest.raises(error):
            Client("login-value", transport=Mock(), pages=pages).page_file(SLUG, "1-a", "index.html", "page-token")
        pages.get.assert_called_once()
