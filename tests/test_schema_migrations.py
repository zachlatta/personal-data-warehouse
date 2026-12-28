"""Legacy destructive schema migrations extracted out of postgres.py."""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

from personal_data_warehouse import schema_migrations
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.schema_migrations import SchemaMigrations
from tests.warehouse_source import WAREHOUSE_SOURCE_FILES, warehouse_method_source

MIGRATION_METHODS = (
    "_drop_retired_whoop_workout_heart_rate_samples",
    "_event_ts_column_kind",
    "_migrate_event_ts_to_occurred_at",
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
