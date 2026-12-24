"""Account changes agents make in a browser: the record beside the mutation
ledger (app/internal/mutations/browser_changes.go). All data here is invented."""

from __future__ import annotations

import os
import re
from datetime import UTC, datetime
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


def _record(wh, session: str, *, kind: str = "message", ref: str = "bot_message:1", no_change: bool = False,
            changed_at: datetime, recorded_at: datetime | None = None):
    wh._command(
        "INSERT INTO @upstream_mutation_browser_changes (id, session_id, site, action, permission_kind,"
        " permission_ref, no_change, changed_at, recorded_at)"
        " VALUES (gen_random_uuid()::text, %s, %s, %s, %s, %s, %s, %s, %s)",
        (session, "" if no_change else "portal.example.com", "" if no_change else "Changed the delivery address",
         "" if no_change else kind, "" if no_change else ref, no_change, changed_at, recorded_at or changed_at),
    )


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
