"""Account changes agents make in a browser: the record beside the mutation
ledger (app/internal/mutations/browser_changes.go) and the view that says which
browser sessions left one. All data here is invented."""

from __future__ import annotations

import json
import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from personal_data_warehouse.agent_sessions_drive_ingest import raw_json
from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.warehouse_source import warehouse_method_source

ROOT = Path(__file__).resolve().parents[1]


def _normalize(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def test_python_declares_exactly_the_go_ddl() -> None:
    go = (ROOT / "app/internal/mutations/browser_changes.go").read_text()
    block = go.split("var browserChangeSchemaStatements = []string{", 1)[1]
    statements = [_normalize(s) for s in re.findall(r"`(.*?)`", block, re.S)]
    method = warehouse_method_source("ensure_upstream_mutation_browser_change_table")
    declared = [_normalize(a or b) for a, b in re.findall(r'"""(.*?)"""|"(CREATE [^"]*)"', method, re.S)]
    assert len(statements) == 3
    assert [s for s in declared if s.startswith("CREATE")] == statements


@pytest.fixture()
def warehouse():
    wh = PostgresWarehouse(os.environ["POSTGRES_DATABASE_URL"], schema=make_test_schema("browser_changes"))
    try:
        wh.ensure_agent_sessions_tables()
        wh.ensure_upstream_mutation_tables()
        wh.ensure_pipeline_health_tables()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def _event(wh, session: str, *, at: datetime, tool: str = "Bash", command: str = "", raw: str = "", table="claude_code_events"):
    seq = wh._query(f"SELECT count(*) FROM @{table}")[0][0]
    wh._command(
        f"INSERT INTO @{table} (source, session_id, event_uuid, seq, occurred_at, tool_name, tool_input_json, ingested_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, now())",
        (table.removesuffix("_events"), session, f"event-{seq}", seq, at, tool, raw or json.dumps({"command": command})),
    )


def _record(wh, session: str, *, kind: str = "message", ref: str = "bot_message:1", no_change: bool = False,
            changed_at: datetime, recorded_at: datetime | None = None):
    wh._command(
        "INSERT INTO @upstream_mutation_browser_changes (id, session_id, site, action, permission_kind,"
        " permission_ref, no_change, changed_at, recorded_at)"
        " VALUES (gen_random_uuid()::text, %s, %s, %s, %s, %s, %s, %s, %s)",
        (session, "" if no_change else "portal.example.com", "" if no_change else "Changed the delivery address",
         "" if no_change else kind, "" if no_change else ref, no_change, changed_at, recorded_at or changed_at),
    )


def _health(wh) -> dict[str, dict]:
    return {r["session_id"]: r for r in wh._query_dicts("SELECT * FROM @marts_ops_browser_change_health")}


CALL = "pdw call porygon_cua__js --data '{\"code\":\"x\"}'"


@pytest.mark.local_integration
def test_each_browser_session_reads_as_recorded_or_names_its_gap(warehouse) -> None:
    now = datetime.now(tz=UTC)
    used = now - timedelta(hours=3)
    for session in ("silent-0001", "changed-001", "nochange-01", "gap-unclear", "gap-none-01", "reused-0001", "old-use-001"):
        _event(warehouse, session, at=now - timedelta(days=8) if session.startswith("old") else used, command=CALL)
    _event(warehouse, "reused-0001", at=now - timedelta(hours=1), command=CALL)
    _event(warehouse, "changed-001", at=used + timedelta(minutes=10), command=CALL)  # closing the tab
    _record(warehouse, "changed-001", changed_at=used)
    _record(warehouse, "nochange-01", no_change=True, changed_at=used)
    _record(warehouse, "changed-001", kind="unclear", changed_at=now - timedelta(days=9))  # aged out
    _record(warehouse, "gap-unclear", kind="unclear", changed_at=used)
    _record(warehouse, "gap-none-01", kind="none", ref="", changed_at=used)
    _record(warehouse, "reused-0001", changed_at=used)
    # Another browser, no porygon_cua call: the record alone makes the row.
    _record(warehouse, "other-browser", changed_at=used)
    _record(warehouse, "old-record-1", changed_at=now - timedelta(days=9))

    rows = _health(warehouse)
    assert {session: (row["finding"], row["status"]) for session, row in rows.items()} == {
        "silent-0001": ("no_record", "attention"),
        "changed-001": ("recorded", "ok"),
        "nochange-01": ("no_change", "ok"),
        "gap-unclear": ("permission_gap", "attention"),
        "gap-none-01": ("permission_gap", "attention"),
        "reused-0001": ("used_after_record", "attention"),
        "other-browser": ("recorded", "ok"),
    }
    assert rows["changed-001"]["browser_calls"] == 2
    assert rows["changed-001"]["source"] == "claude_code"
    assert rows["other-browser"]["browser_calls"] == 0
    assert rows["silent-0001"]["last_recorded_at"] is None
    assert rows["other-browser"]["last_call_at"] is None


@pytest.mark.local_integration
def test_a_session_counts_when_it_calls_the_browser_not_when_it_names_it(warehouse) -> None:
    at = datetime.now(tz=UTC) - timedelta(hours=1)
    calls = {
        "shell-00001": {"command": CALL},
        "stdin-00001": {"command": "timeout 50 pdw call porygon_cua__js < req.json"},
        "wrapped-001": {"command": "t(){ pdw call \"$@\"; }; t porygon_cua__get_app_state --data '{}'"},
        "continued-1": {"command": "pdw call porygon_cua__js \\\n  --data @req.json"},
        "script-0001": {"command": "python3 - <<'E'\nsubprocess.run([\"pdw\", \"call\", \"porygon_cua__click\", \"--data\", d])\nE"},
        "single-0001": {"command": "run(['pdw','call','porygon_cua__js','--data',d])"},
        "mcp-tool-01": {"tool": "mcp__pdw__porygon_cua__js", "raw": "{}"},
        "mcp-conn-01": {"tool": "mcp__pdw__connection_call", "raw": '{"tool":"porygon_cua__js","arguments":{}}'},
    }
    mentions = {
        "mention-001": {"command": "echo 'agents use pdw call porygon_cua__js, see the docs'"},
        "describe-01": {"command": "pdw describe porygon_cua__js"},
        "grep-000001": {"command": "rg porygon_cua__js docs"},
        "sql-0000001": {"command": "pdw sql \"SELECT 1 WHERE 'x' LIKE '%porygon_cua__%'\""},
    }
    for session, event in {**calls, **mentions}.items():
        _event(warehouse, session, at=at, **event)
    _event(warehouse, "argon-00001", at=at, command=CALL, table="argon_events")
    assert set(_health(warehouse)) == {*calls, "argon-00001"}


HANDOFF = "Open the listing yourself:\n\n    pdw call porygon_cua__js --data @req.json\n"
LIST_APPS = "pdw call porygon_cua__list_apps --data '{}'"


@pytest.mark.local_integration
def test_a_probe_or_a_written_handoff_is_not_a_browser_call(warehouse) -> None:
    """The three shapes that open no browser. Whoever a handoff is for has a
    transcript of their own, where their calls count."""
    at = datetime.now(tz=UTC) - timedelta(hours=1)
    for session, event in {
        "list-apps-1": {"command": f"{LIST_APPS} --output text | grep -i chrome"},
        "list-apps-2": {"tool": "mcp__openai-computer-use__list_apps", "raw": "{}"},
        "list-apps-3": {"tool": "mcp__pdw__connection_call", "raw": '{"tool":"porygon_cua__list_apps","arguments":{}}'},
        "turn-ended1": {"command": "pdw call porygon_cua__turn_ended --data '{}'"},
        "handoff-001": {"tool": "write_file", "raw": json.dumps({"Content": HANDOFF, "Path": "/work/brief.md"})},
        "handoff-002": {"tool": "Write", "raw": json.dumps({"file_path": "/work/plan.md", "content": HANDOFF})},
        "handoff-003": {"tool": "edit_file", "raw": json.dumps({"Path": "/work/SKILL.md", "Edits": [{"New": HANDOFF}]}, separators=(",", ":"))},
    }.items():
        _event(warehouse, session, at=at, **event)
    assert _health(warehouse) == {}


@pytest.mark.local_integration
def test_narrowing_the_probes_hides_no_call_that_could_drive_a_browser(warehouse) -> None:
    at = datetime.now(tz=UTC) - timedelta(hours=1)
    script = "import subprocess\nsubprocess.run(['pdw','call','porygon_cua__js','--data',d])\n"
    write = {"args": {"Content": HANDOFF, "Path": "/work/brief.md"}, "name": "write_file"}
    for session, event in {
        "bash-c-0001": {"command": f"bash -c {json.dumps(CALL)}"},
        "ssh-000001": {"command": f"ssh host.example.com 'bash -lc \"{CALL}\"'"},
        "subshell-01": {"command": f"out=$(timeout 60 {CALL} 2>&1 | tail -1)"},
        "native-0001": {"tool": "mcp__openai-cua__js", "raw": '{"code":"x"}'},
        "native-0002": {"tool": "mcp__openai-computer-use__click", "raw": '{"app":"Example"}'},
        # A probe beside a call, or beside a name only the shell can finish.
        "probe-call1": {"command": f"{LIST_APPS}; {CALL}"},
        "probe-call2": {"command": f"{CALL}; {LIST_APPS}"},
        "probe-var-1": {"command": f"{LIST_APPS}; T=js; pdw call porygon_cua__$T --data @r.json"},
        "probe-var-2": {"command": f"{LIST_APPS}; C=porygon_cua; pdw call ${{C}}__js --data @r.json"},
        "probe-name1": {"command": "pdw call porygon_cua__list_apps_and_click --data '{}'"},
        # A written script is often run in the next step, which names no tool.
        "script-0001": {"tool": "Write", "raw": json.dumps({"file_path": "/work/go.py", "content": script})},
        "script-0002": {"tool": "write_file", "raw": json.dumps({"Content": script + '# {"Path": "x.md"}', "Path": "/work/go.sh"})},
        "script-0003": {"tool": "Write", "raw": json.dumps({"content": script})},
        # One event can hold several calls; the first names the row.
        "batch-00001": {"tool": "write_file", "raw": json.dumps({"tool_calls": [write, {"args": {"CommandLine": CALL}, "name": "run_command"}]})},
        # A shell can write prose and act in one command.
        "heredoc-001": {"command": f"cat > brief.md <<'E'\n{HANDOFF}E\n{CALL}"},
        "heredoc-002": {"command": f"cat > brief.md <<'E'\n{HANDOFF}E"},
    }.items():
        _event(warehouse, session, at=at, **event)
        rows = _health(warehouse)
        assert session in rows and rows[session]["finding"] == "no_record", session


@pytest.mark.local_integration
def test_a_probe_hides_no_other_call_in_its_event(warehouse) -> None:
    """A batch is one event named after its first call, as Argon and Muse send it, and
    a native tool goes by its own server's name in the input, not porygon_cua."""
    at = datetime.now(tz=UTC) - timedelta(hours=1)

    def batch(*calls: tuple[str, dict]) -> dict[str, str]:
        return {"tool": calls[0][0], "raw": raw_json({"tool_calls": [{"args": args, "name": name} for name, args in calls]})}

    cua, computer = "mcp__openai-cua__", "mcp__openai-computer-use__"
    shell_probe, shell_call = ("run_command", {"CommandLine": LIST_APPS}), ("run_command", {"CommandLine": CALL})
    counted = {
        "native-native": batch((f"{cua}list_apps", {}), (f"{cua}click", {"x": 1})),
        "native-shell1": batch((f"{cua}list_apps", {}), shell_call),
        "shell-native1": batch(shell_probe, (f"{cua}click", {"x": 1})),
        "turn-native-1": batch((f"{computer}turn_ended", {}), (f"{computer}js", {})),
        "call-first-01": batch((f"{cua}click", {"x": 1}), (f"{cua}list_apps", {})),
        "shell-shell-1": batch(shell_probe, shell_call),
        "shell-native2": batch(shell_probe, ("mcp__openai_computer_use__screenshot", {})),
        "shell-native3": batch(shell_probe, (f"{computer}click", {})),
        "code-mode-001": {"tool": "exec", "raw": json.dumps({"input": f'await sh("{LIST_APPS}"); await tools.mcp__openai_cua__js({{}})'})},
        # Nothing tells this batch of probes from the ones above by its name, so it stays.
        "native-probes": batch((f"{cua}list_apps", {}), (f"{cua}list_apps", {})),
    }
    left_out = {
        "alone-list-01": {"tool": f"{cua}list_apps", "raw": "{}"},
        "alone-list-02": {"tool": "mcp__openai_computer_use__list_apps", "raw": "{}"},
        "alone-turn-01": {"tool": f"{computer}turn_ended", "raw": "{}"},
        "shell-turn-01": {"command": "pdw call porygon_cua__turn_ended --data '{}'"},
        # The skill shares the native server's name; reading it calls nothing.
        "skill-list-01": {"command": f"pdw call skills__skill_read --data '{{\"name\":\"openai-computer-use\"}}'; {LIST_APPS}"},
        "shell-probes1": batch(shell_probe, shell_probe),
    }
    for session, event in {**counted, **left_out}.items():
        _event(warehouse, session, at=at, **event)
    assert set(_health(warehouse)) == set(counted)


@pytest.mark.local_integration
def test_a_probe_neither_reopens_a_record_nor_hides_a_later_call(warehouse) -> None:
    now = datetime.now(tz=UTC)
    for session in ("probed-0001", "reused-0001"):
        _event(warehouse, session, at=now - timedelta(hours=3), command=CALL)
        _record(warehouse, session, no_change=True, changed_at=now - timedelta(hours=3))
        _event(warehouse, session, at=now - timedelta(hours=1), command=LIST_APPS)
    _event(warehouse, "reused-0001", at=now - timedelta(minutes=50), command=CALL)
    rows = _health(warehouse)
    assert (rows["probed-0001"]["finding"], rows["probed-0001"]["browser_calls"]) == ("no_change", 1)
    assert (rows["reused-0001"]["finding"], rows["reused-0001"]["browser_calls"]) == ("used_after_record", 2)


@pytest.mark.local_integration
def test_a_record_is_beside_the_ledger_and_never_claimable(warehouse) -> None:
    _record(warehouse, "changed-001", changed_at=datetime.now(tz=UTC))
    assert warehouse.claim_approved_upstream_mutations(claimed_by="test", limit=10) == []
    assert warehouse._query("SELECT count(*) FROM @upstream_mutations")[0][0] == 0
    columns = {
        row[0]
        for row in warehouse._query(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s",
            (warehouse.physical_schema_name("ops"), "upstream_mutation_browser_changes"),
        )
    }
    assert columns and not columns & {"status", "approved_by", "approved_at", "claimed_by"}
