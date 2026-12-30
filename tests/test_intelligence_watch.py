"""The app's watch on Intelligence keeps its state in Postgres (docs/agents/mutations-and-app/intelligence-watch.md)."""
from __future__ import annotations

import os
import re
from pathlib import Path

import pytest

from personal_data_warehouse.notifications import WATCH_TABLE_SQL
from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import cleanup_test_warehouse, make_test_schema


def test_the_watch_table_is_the_one_the_go_app_creates():
    """The Go app deploys before the Python ensure runs, so both create it."""
    go = (Path(__file__).resolve().parents[1] / "app/internal/intelwatch/store.go").read_text()
    match = re.search(r"const watchStateDDL = `([^`]*)`", go)
    assert match, "store.go no longer declares watchStateDDL"
    assert match.group(1).split() == WATCH_TABLE_SQL.split()


@pytest.mark.local_integration
def test_two_copies_of_the_go_watch_alert_once():
    url = os.environ["POSTGRES_DATABASE_URL"]
    warehouse = PostgresWarehouse(url, schema=make_test_schema("intelwatch"))
    try:
        table = warehouse.sql_relation("intelligence_watch_state")
        # The Go app creates the table itself; only its schema must exist.
        warehouse._command(f"CREATE SCHEMA IF NOT EXISTS {table.rsplit('.', 1)[0]}")
        from tests.go_test_runner import run_go_test

        result = run_go_test(
            "./internal/intelwatch",
            run_pattern="^TestPostgresTwoCopiesAlertOnce$",
            env={**os.environ, "PDW_INTELWATCH_TEST_URL": url, "PDW_INTELWATCH_TEST_TABLE": table},
            verbose=True,
            timeout=120,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert "--- PASS: TestPostgresTwoCopiesAlertOnce" in result.stdout, result.stdout
        # Python's ensure then finds the same table and leaves it alone.
        warehouse._command(WATCH_TABLE_SQL)
        assert warehouse._query("SELECT count(*) FROM @intelligence_watch_state") == [(0,)]
    finally:
        cleanup_test_warehouse(warehouse)
