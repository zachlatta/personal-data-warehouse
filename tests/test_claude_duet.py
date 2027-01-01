from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from personal_data_warehouse.claude_duet import (
    Client,
    LoginRequired,
    ProtocolError,
    RateLimited,
    poll,
    sync,
    should_wait,
)
from tests.test_timeline import _engine, _ensure_all_source_tables, warehouse
from personal_data_warehouse.timeline import adapter_by_name

WHEN = "2025-01-01T00:00:00Z"


@pytest.mark.parametrize(
    "status,error",
    [
        (301, ProtocolError),
        (307, ProtocolError),
        (401, ProtocolError),
        (403, ProtocolError),
        (429, RateLimited),
    ],
)
def test_duet_client_never_follows_a_redirect_or_leaves_its_paths(status, error):
    transport = Mock()
    transport.get.return_value = SimpleNamespace(
        status_code=status, headers={"Location": "https://example.com"}
    )
    client = Client("example", transport=transport)
    with pytest.raises(error) as caught:
        client.get("/v1/code/channels", "org_test")
    assert "example" not in str(caught.value)
    assert not isinstance(caught.value, LoginRequired)
    transport.get.assert_called_once()
    args, kwargs = transport.get.call_args
    assert args == ("https://claude.ai/v1/code/channels",)
    assert kwargs["allow_redirects"] is False
    assert kwargs["headers"]["anthropic-client-app"] == "com.anthropic.aibo.web"
    for path in ("//example.com", "/v1/code/channels/../watch", "/v1/code/sessions/test/ping", "/stream"):
        with pytest.raises(ProtocolError):
            client.get(path, "org_test")
    assert transport.get.call_count == 1


def test_repeated_and_malformed_pages_fail():
    client = Client("test")
    client.get = Mock(return_value={"data": [{"id": "chan_test"}], "next_cursor": "repeat"})
    with pytest.raises(ProtocolError):
        list(client.pages("/v1/code/channels", "org"))
    assert client.get.call_count == 2
    client.get = Mock(return_value={})
    with pytest.raises(ProtocolError):
        list(client.pages("/v1/code/channels", "org"))


def message(key, **extra):
    return dict(id=key, created_at=WHEN, body="Synthetic note") | extra


class Sample(Client):
    def __init__(self):
        self.activity = WHEN
        self.fail = True
        self.paths = []
        self.organizations = [{"uuid": "org_test"}]

    def get(self, path, org=None, **params):
        self.paths.append(path)
        if path == "/api/account":
            return {"tagged_id": "me", "email_address": "test@example.com"}
        if path == "/api/organizations":
            return self.organizations
        if path.endswith("/channels"):
            assert params["include_archived"] == "true"
            return {
                "data": [
                    {
                        "id": "chan_test",
                        "name": "Example",
                        "last_activity_at": self.activity,
                        "archived_at": WHEN,
                    }
                ]
            }
        if path.endswith("/chan_test"):
            return {"channel": {"id": "chan_test", "archived_at": WHEN, "last_activity_at": self.activity}}
        if path.endswith("/tasks"):
            return {"tasks": [{"id": "task_test", "data": {"threadRootId": "cmsg_root", "title": "Test"}}]}
        if path.endswith("/artifacts"):
            return {"data": [{"slug": "demo", "thread_ids": ["cmsg_root"]}]}
        if path.endswith("/timeline"):
            return {"data": [message("cmsg_user", author_account_id="me")]}
        if "/threads/" in path:
            if self.fail:
                raise RateLimited()
            if params.get("cursor"):
                return {"data": [message("cmsg_peer", author_account_id="peer", thread_root_id="cmsg_root")]}
            return {
                "data": [
                    message("cmsg_root", author_routine_id="routine_test", author_account_id="me"),
                    message(
                        "cmsg_user",
                        author_account_id="me",
                        thread_root_id="cmsg_root",
                        body="Changed" if self.activity != WHEN else "Synthetic note",
                    ),
                ],
                "next_cursor": "more",
            }
        if path.endswith("/sessions"):
            return {
                "data": [
                    {"id": "cse_test", "tags": ["aibo-app-start"], "updated_at": WHEN},
                    {"id": "cse_other", "tags": ["other"], "updated_at": WHEN},
                ]
            }
        if path.endswith("/cse_other"):
            return {"response_shape": {"id": "cse_other", "updated_at": WHEN}}
        if path.endswith("/cse_other/events") or path.endswith("/triggers"):
            return {"data": []}
        if path.endswith("/chat_conversations"):
            return []
        if path.endswith("/config"):
            return {"config": {}}
        if path.endswith("/cse_test"):
            return {"response_shape": {"id": "cse_test", "updated_at": WHEN}}
        if path.endswith("/events"):

            def event(i, kind, content, **extra):
                return {
                    "event_id": f"event_{i}",
                    "sequence_num": str(i),
                    "event_type": kind,
                    "created_at": WHEN,
                    "source": "client",
                    "payload": {"type": kind, "message": {"content": content}, **extra},
                }

            return {
                "data": [
                    event(1, "user", "A standalone prompt"),
                    event(2, "user", "<wake />"),
                    event(
                        3,
                        "assistant",
                        [
                            {
                                "type": "tool_use",
                                "name": "mcp__hearthbot__post_message",
                                "input": {"body": "Synthetic note"},
                            }
                        ],
                    ),
                    event(4, "assistant", [{"type": "text", "text": "An answer"}]),
                ],
                "resume_cursor": "done",
            }
        raise AssertionError(path)

    def project_files(self, org, channel):
        return {"files": []}


def test_recovery_marts_and_timeline(warehouse):
    _ensure_all_source_tables(warehouse)
    client = Sample()
    with pytest.raises(RateLimited):
        sync(warehouse, client)
    assert warehouse._query("SELECT count(*) FROM @claude_duet_channels") == [(0,)]
    client.fail = False
    sync(warehouse, client)
    client.paths.clear()
    before = warehouse._query("SELECT event_uuid, xmin::text FROM @claude_duet_events ORDER BY 1")
    sync(warehouse, client)
    assert not any(p.endswith(("/events", "/timeline")) for p in client.paths)
    assert warehouse._query("SELECT event_uuid, xmin::text FROM @claude_duet_events ORDER BY 1") == before
    client.activity = "2025-01-02T00:00:00Z"
    sync(warehouse, client)
    assert warehouse._query(
        "SELECT text,parent_uuid FROM @ai_conversation_events WHERE event_uuid='cmsg_user'"
    ) == [("Changed", "cmsg_root")]
    assert warehouse._query("SELECT count(*) FROM @claude_duet_events") == [(7,)]
    assert warehouse._query("SELECT count(*) FROM @claude_duet_channels WHERE is_archived=1") == [(1,)]
    engine = _engine(
        warehouse, adapters=[adapter_by_name("agent_session"), adapter_by_name("agent_session_turn")]
    )
    try:
        engine.run()
    finally:
        engine.close()
    assert sorted(
        warehouse._query(
            "SELECT source_pk->>'event_uuid',priority::text FROM @timeline_events WHERE adapter='agent_session_turn'"
        )
    ) == [
        ("cmsg_peer", "direct"),
        ("cmsg_root", "background"),
        ("cmsg_user", "self"),
        ("event_1", "self"),
        ("event_4", "background"),
    ]
    hits = warehouse._query(
        "SELECT ref FROM @search_text_exact('Changed', 10, sources => ARRAY['agent_session'])"
    )
    assert len(hits) == 1
    context = warehouse._query("SELECT snippet FROM @timeline_context(%s, 5, 5)", hits[0])
    assert sorted(context) == [("Changed",), ("Synthetic note",), ("Synthetic note",)]


def test_missing_login_rotation_and_empty_orgs(warehouse):
    warehouse.ensure_agent_sessions_tables()
    with pytest.raises(LoginRequired):
        poll(warehouse)
    warehouse._command("UPDATE @claude_duet_credentials SET session_key='synthetic'")
    sample = Sample()
    sample.organizations = []
    with pytest.raises(ProtocolError) as err:
        poll(warehouse, factory=lambda key: sample)
    assert not isinstance(err.value, LoginRequired)
    assert warehouse._query("SELECT status FROM @claude_duet_credentials") == [("error",)]
    with pytest.raises(LoginRequired):
        poll(warehouse, factory=Mock(side_effect=LoginRequired()))
    row = warehouse._query_dicts("SELECT * FROM @claude_duet_credentials")[0]
    assert row["status"] == "action_required"
    assert should_wait(row)
    assert not should_wait(dict(row, updated_at=datetime.now(UTC) - timedelta(hours=2)))
    assert not should_wait(dict(row, session_key="different"))
    assert warehouse.read_latest_claude_desktop_credential() is None


def test_backdated_message_keeps_existing_turn_references(warehouse):
    warehouse.ensure_agent_sessions_tables()
    sample = Sample()
    sample.fail = False
    sync(warehouse, sample)
    before = dict(warehouse._query("SELECT event_uuid,seq FROM @claude_duet_events"))
    original = sample.get

    def get(path, org=None, **params):
        page = original(path, org, **params)
        if path.endswith("/timeline"):
            page["data"].append(message("cmsg_added", author_account_id="me"))
        return page

    sample.get = get
    sample.activity = "2025-01-03T00:00:00Z"
    sync(warehouse, sample)
    after = dict(warehouse._query("SELECT event_uuid,seq FROM @claude_duet_events"))
    assert len(after) == len(before) + 1
    assert before.items() <= after.items()


def test_interrupted_event_page_resumes_at_committed_cursor(warehouse):
    warehouse.ensure_agent_sessions_tables()
    sample = Sample()
    sample.fail = False
    original = sample.get
    calls = []

    def get(path, org=None, **params):
        page = original(path, org, **params)
        if not path.endswith("/cse_test/events"):
            return page
        calls.append(params.get("cursor"))
        if len(calls) == 2:
            raise RateLimited()
        if not params.get("cursor"):
            return {"data": page["data"][:2], "next_cursor": "page_two"}
        return {"data": page["data"][2:], "resume_cursor": "end"}

    sample.get = get
    with pytest.raises(RateLimited):
        sync(warehouse, sample)
    assert warehouse._query("SELECT page_cursor FROM @claude_duet_sync_state") == [("page_two",)]
    sync(warehouse, sample)
    assert calls == [None, "page_two", "page_two"]
    assert warehouse._query("SELECT count(*) FROM @claude_duet_events") == [(7,)]


def test_missing_login_surfaces_as_attention_like_desktop(warehouse):
    from personal_data_warehouse.pipeline_health import PipelineHealthCollector

    _ensure_all_source_tables(warehouse)
    warehouse._command("""
        INSERT INTO @claude_desktop_credentials (account,session_key,status,error)
        VALUES ('test@example.com','synthetic','action_required','desktop sign-in required')
    """)
    with pytest.raises(LoginRequired):
        poll(warehouse)
    PipelineHealthCollector(warehouse).run_all()
    desktop, duet = warehouse._query("""
        SELECT status,state_attention_rows,state_error_rows,expected_run_interval_seconds,last_error
        FROM @marts_pipeline_health
        WHERE pipeline IN ('claude_desktop','claude_duet') ORDER BY pipeline
    """)
    assert desktop[:4] == duet[:4] == ("attention", 1, 0, 3 * 3600)
    assert desktop[4] == "desktop sign-in required"
    assert "pdw ingest claude-duet --stdin" in duet[4]


def test_invalid_page_cannot_complete_a_channel(warehouse):
    warehouse.ensure_agent_sessions_tables()
    sample = Sample()
    sample.fail = False
    original = sample.get

    def get(path, org=None, **params):
        if path.endswith("/artifacts"):
            return {"data": [{"slug": "example"}], "total": 2}
        return original(path, org, **params)

    sample.get = get
    with pytest.raises(ProtocolError):
        sync(warehouse, sample)
    assert warehouse._query("SELECT count(*) FROM @claude_duet_channels") == [(0,)]


def test_session_cursor_is_validated_before_saving(warehouse):
    warehouse.ensure_agent_sessions_tables()
    sample = Sample()
    sample.fail = False
    original = sample.get

    def get(path, org=None, **params):
        result = original(path, org, **params)
        if path.endswith("/events"):
            result["resume_cursor"] = 123
        return result

    sample.get = get
    with pytest.raises(ProtocolError):
        sync(warehouse, sample)
    assert not warehouse._query("SELECT * FROM @claude_duet_sync_state")


def test_standalone_plain_assistant_and_invalid_time():
    from personal_data_warehouse.claude_duet import activity, event_row

    event = dict(
        event_type="assistant",
        event_id="event_test",
        sequence_num="3",
        created_at=WHEN,
        payload={"message": {"content": "Example answer"}},
    )
    row = event_row(event, {"id": "cse_test"}, "test@example.com", "")
    assert row["role"] == "assistant" and row["text"] == "Example answer"
    assert event_row(event, {"id": "cse_test"}, "test@example.com", "chan_test")["role"] == "meta"
    with pytest.raises(ProtocolError):
        activity({})
    with pytest.raises(ProtocolError):
        event_row(dict(event, created_at="invalid"), {"id": "cse_test"}, "test@example.com", "")


def test_an_old_poll_cannot_reject_a_rotated_login(warehouse):
    from personal_data_warehouse import duet_store

    warehouse.ensure_agent_sessions_tables()
    warehouse._command("INSERT INTO @claude_duet_credentials (session_key) VALUES ('old')")

    def rotate(key):
        warehouse._command("UPDATE @claude_duet_credentials SET session_key='new', status='pending'")
        raise LoginRequired()

    with pytest.raises(LoginRequired):
        poll(warehouse, rotate)
    assert duet_store.login(warehouse)["status"] == "pending"
    assert warehouse.read_latest_claude_desktop_credential() is None


def test_failed_walk_is_visible_until_newest_channel_lands(warehouse):
    _ensure_all_source_tables(warehouse)
    sample = Sample()
    sample.activity = (datetime.now(UTC) - timedelta(hours=3)).isoformat()

    def status():
        return warehouse._query(
            "SELECT status FROM @marts_ops_source_upstream_health WHERE pipeline='claude_duet'"
        )

    with pytest.raises(RateLimited):
        sync(warehouse, sample)
    assert status() == [("late",)]
    sample.fail = False
    sync(warehouse, sample)
    assert status() == [("ok",)]


def test_sensor_is_registered_and_retries_only_after_backoff(monkeypatch):
    from dagster import DagsterInstance, RunRequest, SkipReason, build_sensor_context
    from personal_data_warehouse.claude_duet import fingerprint
    from personal_data_warehouse.definitions import defs
    from personal_data_warehouse.defs import claude_duet

    repository = defs().get_repository_def()
    sensor = repository.get_sensor_def("claude_duet_sensor")
    assert repository.has_job("claude_duet_job")
    schedules = {s.name: s.default_status.value for s in repository.schedule_defs if s.name.startswith("claude_duet_")}
    assert schedules == {"claude_duet_file_enrichment_hourly": "RUNNING", "claude_duet_file_text_hourly": "RUNNING"}
    assert sensor.minimum_interval_seconds == 300
    assert sensor.default_status.value == "RUNNING"
    db = Mock()
    rejected = dict(
        session_key="example",
        status="action_required",
        rejected_session_sha256=fingerprint("example"),
        updated_at=datetime.now(UTC),
    )
    db._query_dicts.return_value = [rejected]
    monkeypatch.setattr(claude_duet, "warehouse_from_settings", lambda _: db)
    monkeypatch.setattr(claude_duet, "load_settings", lambda **_: None)
    with DagsterInstance.ephemeral() as instance:
        context = build_sensor_context(instance=instance)
        assert isinstance(sensor(context), SkipReason)
        rejected["updated_at"] -= timedelta(hours=2)
        assert isinstance(sensor(context), RunRequest)
    assert db.close.call_count == 2


def test_new_org_and_reply_without_reimporting_quiet_channels(warehouse):
    warehouse.ensure_agent_sessions_tables()
    sample = Sample()
    sample.fail = False
    sync(warehouse, sample)
    original = sample.get
    sample.organizations.append({"uuid": "org_more"})
    sample.activity = "2025-02-03T04:05:06Z"

    def get(path, org=None, **params):
        if org == "org_more":
            if path.endswith("/channels"):
                return {"data": [{"id": "chan_more", "created_at": WHEN}]}
            if path.endswith("/chan_more"):
                return {"channel": {"id": "chan_more"}}
            if path.endswith("/tasks"):
                return {"tasks": []}
            if path.endswith("/timeline"):
                return {
                    "data": [message("cmsg_more", author_account_id="me", has_attachments=True, body=None)]
                }
            return {"data": []}
        result = original(path, org, **params)
        if "/threads/" in path and params.get("cursor"):
            result["data"].append(
                message("cmsg_reply", thread_root_id="cmsg_root", author_agent_id="agent_test")
            )
        return result

    sample.get = get
    sync(warehouse, sample)
    assert warehouse._query("SELECT count(*) FROM @claude_duet_channels") == [(2,)]
    assert warehouse._query("SELECT text FROM @claude_duet_events WHERE event_uuid='cmsg_more'") == [
        ("[attachment]",)
    ]
    assert warehouse._query("SELECT parent_uuid FROM @claude_duet_events WHERE event_uuid='cmsg_reply'") == [
        ("cmsg_root",)
    ]
    sample.paths.clear()
    sync(warehouse, sample)
    assert not any(path.endswith("/timeline") for path in sample.paths)


LATER = "2025-01-01T05:00:00Z"


class WorkSample(Sample):
    def __init__(self):
        super().__init__()
        self.fail = False
        self.work_at = self.task_at = self.as_of = WHEN
        self.status = "idle"
        self.broken = ""
        self.failure = ProtocolError("Duet returned HTTP 404")
        self.calls = []

    def get(self, path, org=None, **params):
        self.calls.append((path, params.get("cursor")))
        if self.broken and path.endswith(self.broken):
            raise self.failure
        if path.endswith("/chan_next"):
            return {"channel": {"id": "chan_next"}}
        if "/chan_next/" in path and not path.endswith("/config"):
            if path.endswith("/tasks"):
                return {"tasks": []}
            if path.endswith("/timeline"):
                return {"data": [message("cmsg_next", author_session_id="cse_next")]}
            return {"data": []}
        for sid in ("cse_work", "cse_next", "cse_new"):
            if path.endswith("/" + sid):
                return {"response_shape": {"id": sid, "last_event_at": self.work_at, "status": self.status}}
            if path.endswith("/" + sid + "/events"):
                n = 2 if params.get("cursor") else 1
                return {
                    "data": [
                        dict(
                            event_id=f"{sid}_{n}",
                            sequence_num=str(n),
                            event_type="assistant",
                            created_at=self.work_at,
                            payload={"message": {"content": "Example work"}},
                        )
                    ],
                    "resume_cursor": f"resume_{n}",
                }
        page = super().get(path, org, **params)
        if path.endswith("/channels"):
            page["data"].append(dict(id="chan_next", last_activity_at=WHEN))
        if path.endswith("/timeline"):
            page["data"].append(message("cmsg_work", author_session_id="cse_work"))
            if self.activity != WHEN:
                page["data"].append(message("cmsg_new", author_session_id="cse_new"))
        if path.endswith("/tasks"):
            task = page["tasks"][0]
            task["updated_at"] = self.task_at
            task["data"].update(done=self.task_at != WHEN, threadState={"asOf": self.as_of})
        return page


def test_quiet_channel_work_task_and_new_post(warehouse):
    _ensure_all_source_tables(warehouse)
    client = WorkSample()
    sync(warehouse, client)

    def versions():
        return [
            warehouse._query(f"SELECT xmin::text FROM @claude_duet_{t} ORDER BY 1")
            for t in ("channels", "events", "sessions", "tasks", "artifacts")
        ]

    initial = versions()
    client.as_of = LATER
    client.calls.clear()
    sync(warehouse, client)
    assert versions() == initial
    assert len(client.calls) == 10
    assert not any(p.endswith(("/timeline", "/events")) for p, _ in client.calls)
    client.status = "archived"
    sync(warehouse, client)
    # Duet adds the closing events of a session without moving its last-event time.
    assert ("/v1/code/sessions/cse_work/events", "resume_1") in client.calls
    client.work_at = LATER
    sync(warehouse, client)
    assert ("/v1/code/sessions/cse_work/events", "resume_1") in client.calls
    assert warehouse._query("SELECT count(*) FROM @claude_duet_events WHERE event_uuid='cse_work_2'") == [
        (1,)
    ]
    assert not any(p.endswith("/timeline") for p, _ in client.calls)
    client.task_at = "2025-01-02T00:00:00Z"
    sync(warehouse, client)
    assert warehouse._query("SELECT status FROM @claude_duet_tasks") == [("done",)]
    assert warehouse._query(
        "SELECT status FROM @marts_ops_source_upstream_health WHERE pipeline='claude_duet'"
    ) == [("ok",)]
    warehouse._command("DELETE FROM @claude_duet_tasks")
    assert warehouse._query(
        "SELECT status FROM @marts_ops_source_upstream_health WHERE pipeline='claude_duet'"
    ) == [("failing",)]
    client.activity = LATER
    sync(warehouse, client)
    assert ("/v1/code/channels/chan_test/timeline", None) in client.calls
    assert warehouse._query("SELECT channel_id FROM @claude_duet_sessions WHERE session_id='cse_new'") == [
        ("chan_test",)
    ]


@pytest.mark.parametrize(
    "failure",
    [
        ProtocolError("Duet returned HTTP 404"),
        LoginRequired("forbidden"),
        ProtocolError("Duet transport failure"),
    ],
)
def test_session_failure_retries_without_blocking_other_sources(warehouse, failure, caplog):
    _ensure_all_source_tables(warehouse)
    warehouse._command("INSERT INTO @claude_duet_credentials (session_key) VALUES ('synthetic')")
    client = WorkSample()
    client.failure = failure
    client.broken = "/cse_work"
    poll(warehouse, lambda _: client)
    assert "session" in caplog.text
    assert "cse_work" not in caplog.text
    assert warehouse._query("SELECT status FROM @claude_duet_credentials") == [("ok",)]
    assert warehouse._query("SELECT count(*) FROM @claude_duet_channels") == [(2,)]
    assert warehouse._query("SELECT session_id FROM @claude_duet_sessions ORDER BY 1") == [
        ("cse_next",),
        ("cse_other",),
        ("cse_test",),
    ]
    client.broken = ""
    client.calls.clear()
    poll(warehouse, lambda _: client)
    assert not any(p.endswith("/timeline") for p, _ in client.calls)
    assert warehouse._query("SELECT count(*) FROM @claude_duet_events WHERE event_uuid='cse_work_1'") == [
        (1,)
    ]
    client.work_at = LATER
    client.broken = "/cse_work/events"
    poll(warehouse, lambda _: client)
    assert warehouse._query(
        "SELECT page_cursor FROM @claude_duet_sync_state WHERE session_id='cse_work'"
    ) == [("resume_1",)]
    assert warehouse._query(
        "SELECT status FROM @marts_ops_source_upstream_health WHERE pipeline='claude_duet'"
    ) == [("failing",)]
    client.broken = ""
    poll(warehouse, lambda _: client)
    assert warehouse._query(
        "SELECT status FROM @marts_ops_source_upstream_health WHERE pipeline='claude_duet'"
    ) == [("ok",)]
    assert warehouse._query(
        "SELECT page_cursor FROM @claude_duet_sync_state WHERE session_id='cse_work'"
    ) == [("resume_2",)]


@pytest.mark.parametrize(
    "path", ["/channels", "/chan_test/tasks", "/threads/cmsg_root", "/chan_test/artifacts"]
)
def test_resource_forbidden_is_not_auth_rejection(warehouse, path):
    warehouse.ensure_agent_sessions_tables()
    warehouse._command("INSERT INTO @claude_duet_credentials (session_key) VALUES ('synthetic')")
    client = WorkSample()
    client.broken = path
    client.failure = LoginRequired("forbidden")
    poll(warehouse, lambda _: client)
    assert warehouse._query("SELECT status FROM @claude_duet_credentials") == [("ok",)]
    assert warehouse._query("SELECT count(*) FROM @claude_duet_sessions WHERE session_id='cse_test'") == [
        (1,)
    ]
    if path != "/channels":
        assert warehouse._query(
            "SELECT count(*) FROM @claude_duet_channels WHERE channel_id='chan_next'"
        ) == [(1,)]
    client.broken = ""
    poll(warehouse, lambda _: client)
    assert warehouse._query("SELECT count(*) FROM @claude_duet_events WHERE event_uuid='cmsg_peer'") == [(1,)]
    assert warehouse._query("SELECT count(*) FROM @claude_duet_tasks") == [(1,)]


@pytest.mark.parametrize("path", ["/api/account", "/api/organizations"])
@pytest.mark.parametrize("status", [401, 403])
def test_account_rejection_requires_action(warehouse, path, status, monkeypatch):
    warehouse.ensure_agent_sessions_tables()
    warehouse._command("INSERT INTO @claude_duet_credentials (session_key) VALUES ('synthetic')")
    transport = Mock()
    identity = SimpleNamespace(
        status_code=200, text='{"tagged_id": "me", "email_address": "test@example.com"}'
    )
    transport.get.side_effect = ([identity] if path.endswith("organizations") else []) + [
        SimpleNamespace(status_code=status)
    ]
    monkeypatch.setattr("personal_data_warehouse.duet_client.time.sleep", lambda _: None)
    with pytest.raises(LoginRequired):
        poll(warehouse, lambda key: Client(key, transport=transport))
    assert transport.get.call_args.args[0] == "https://claude.ai" + path
    assert warehouse._query("SELECT status FROM @claude_duet_credentials") == [("action_required",)]


def test_incomplete_new_task_thread_on_quiet_channel_is_retried(warehouse):
    warehouse.ensure_agent_sessions_tables()
    client = WorkSample()
    sync(warehouse, client)
    original = client.get
    interrupted = True

    def get(path, org=None, **params):
        if path.endswith("/threads/cmsg_task"):
            if not params.get("cursor"):
                return {"data": [message("cmsg_task")], "next_cursor": "next"}
            if interrupted:
                raise TimeoutError()
            return {"data": [message("cmsg_answer", thread_root_id="cmsg_task")]}
        page = original(path, org, **params)
        if path.endswith("/chan_test/tasks"):
            page["tasks"][0]["data"]["threadRootId"] = "cmsg_task"
        return page

    client.get = get
    sync(warehouse, client)
    interrupted = False
    sync(warehouse, client)
    assert warehouse._query("SELECT count(*) FROM @claude_duet_events WHERE parent_uuid='cmsg_task'") == [
        (2,)
    ]


def test_sla_compares_latest_work_with_its_own_completed_import(warehouse):
    _ensure_all_source_tables(warehouse)
    client = WorkSample()
    sync(warehouse, client)
    original = client.get

    def get(path, org=None, **params):
        result = original(path, org, **params)
        if path.endswith("/cse_work"):
            result["response_shape"]["last_event_at"] = LATER
        return result

    client.get = get
    sync(warehouse, client)
    health = """SELECT upstream_newest_id,status FROM @marts_ops_source_upstream_health
                WHERE pipeline='claude_duet'"""
    assert warehouse._query(health) == [("cse_work", "ok")]
    warehouse._command(
        "UPDATE @claude_duet_sessions SET last_event_at=%s WHERE session_id='cse_work'", (WHEN,)
    )
    assert warehouse._query(health) == [("cse_work", "failing")]
    sync(warehouse, client)
    assert warehouse._query(health) == [("cse_work", "ok")]
