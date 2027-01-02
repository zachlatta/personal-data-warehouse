"""Legacy destructive schema migrations extracted out of postgres.py."""

from __future__ import annotations

import ast
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from personal_data_warehouse import schema_migrations
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.schema_migrations import SchemaMigrations
from tests.warehouse_setup import provision_every_table
from tests.warehouse_source import WAREHOUSE_SOURCE_FILES, warehouse_method_source

MIGRATION_METHODS = (
    "_drop_retired_whoop_workout_heart_rate_samples",
    "_event_ts_column_kind",
    "_migrate_event_ts_to_occurred_at",
    "_migrate_slack_cookie_expiry_to_a_time",
)


def test_the_schema_migrations_module_never_imports_postgres() -> None:
    tree = ast.parse(Path(schema_migrations.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, "name the module in full, so this test can see it"
            imported.add(node.module or "")
            imported.update(f"{node.module}.{alias.name}" for alias in node.names)
    assert "personal_data_warehouse.postgres" not in imported


def test_importing_the_schema_migrations_module_does_not_load_postgres() -> None:
    code = (
        "import sys, personal_data_warehouse.schema_migrations\n"
        "sys.exit('personal_data_warehouse.postgres' in sys.modules)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0


@pytest.mark.parametrize("name", MIGRATION_METHODS)
def test_the_warehouse_runs_the_schema_migrations_own_methods(name: str) -> None:
    assert name not in vars(PostgresWarehouse), f"postgres.py defines its own {name}"
    assert getattr(PostgresWarehouse, name) is vars(SchemaMigrations)[name]


def test_a_text_reading_test_sees_schema_migrations() -> None:
    assert Path(schema_migrations.__file__).resolve() in WAREHOUSE_SOURCE_FILES
    assert "RENAME COLUMN event_ts TO occurred_at" in warehouse_method_source(
        "_migrate_event_ts_to_occurred_at"
    )


def _slack_sessions_as_text(warehouse: PostgresWarehouse, *expiries: str) -> str:
    """The table as production has it: made by the warehouse, written by the app."""
    table = warehouse.sql_relation("slack_sessions")
    warehouse._raw_command(f"ALTER TABLE {table} ALTER COLUMN cookie_expires_at DROP DEFAULT")
    warehouse._raw_command(f"ALTER TABLE {table} ALTER COLUMN cookie_expires_at TYPE text")
    warehouse._raw_command(f"ALTER TABLE {table} ALTER COLUMN cookie_expires_at SET DEFAULT ''")
    for i, expiry in enumerate(expiries):
        warehouse._raw_command(
            f"INSERT INTO {table} (account, session_key, session_token, cookie_expires_at) VALUES ('example', %s, %s, %s)",
            (str(i), f"token-{i}", expiry),
        )
    return table


def _expiry_column(warehouse: PostgresWarehouse, table: str) -> tuple[str, list[tuple]]:
    rows = warehouse._query(f"SELECT session_token, cookie_expires_at FROM {table} ORDER BY session_key")
    return warehouse._query(f"SELECT format_type(atttypid, NULL) FROM pg_attribute WHERE attrelid = '{table}'::regclass AND attname = 'cookie_expires_at'")[0][0], rows


def test_the_slack_cookie_expiry_becomes_a_time_and_keeps_every_value(warehouse) -> None:
    provision_every_table(warehouse)
    table = _slack_sessions_as_text(
        warehouse, "1970-01-01 00:00:00 +0000 UTC", "2027-01-02 03:04:05.5 +0000 UTC", "2027-01-02T03:04:05Z", ""
    )
    epoch, later = datetime(1970, 1, 1, tzinfo=UTC), datetime(2027, 1, 2, 3, 4, 5, tzinfo=UTC)
    for _ in range(2):  # every later run finds nothing to do
        warehouse.ensure_slack_tables()
        assert _expiry_column(warehouse, table) == (
            "timestamp with time zone",
            [("token-0", epoch), ("token-1", later.replace(microsecond=500_000)), ("token-2", later), ("token-3", epoch)],
        )
    warehouse._raw_command(f"INSERT INTO {table} (account, session_key, session_token) VALUES ('example', '4', 'token-4')")
    assert _expiry_column(warehouse, table)[1][-1] == ("token-4", epoch)


def test_a_slack_cookie_expiry_that_is_not_a_time_is_left_alone(warehouse) -> None:
    provision_every_table(warehouse)
    table = _slack_sessions_as_text(warehouse, "1970-01-01 00:00:00 +0000 UTC", "next spring")
    warehouse.ensure_slack_tables()
    assert _expiry_column(warehouse, table) == (
        "text", [("token-0", "1970-01-01 00:00:00 +0000 UTC"), ("token-1", "next spring")]
    )
