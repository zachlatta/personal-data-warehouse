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

from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import cleanup_test_warehouse, make_test_schema

ROOT = Path(__file__).resolve().parents[1]


def _normalize(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def test_python_declares_exactly_the_go_ddl() -> None:
    go = (ROOT / "app/internal/mutations/browser_changes.go").read_text()
    block = go.split("var browserChangeSchemaStatements = []string{", 1)[1]
    statements = [_normalize(s) for s in re.findall(r"`(.*?)`", block, re.S)]
    python = (ROOT / "src/personal_data_warehouse/postgres.py").read_text()
    method = python.split("def ensure_upstream_mutation_browser_change_table(self)", 1)[1].split("\n    def ", 1)[0]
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
        "wrapped-001": {"command": "t(){ pdw call \"$@\"; }; t porygon_cua__list_apps --data '{}'"},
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
