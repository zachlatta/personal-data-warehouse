"""The pipeline health views' own module, and the list that keeps text-reading tests
looking at it. What the views say is tested in tests/test_pipeline_health.py and beside
each measure (docs/agents/pipeline-health.md names the one command)."""

from __future__ import annotations

import ast
import inspect
import subprocess
import sys
from pathlib import Path

import pytest

from personal_data_warehouse import pipeline_health_views
from personal_data_warehouse.pipeline_health_views import PipelineHealthViews
from personal_data_warehouse.postgres import PostgresWarehouse
from tests.warehouse_source import WAREHOUSE_SOURCE_FILES, warehouse_method_source

VIEW_METHODS = ("_ensure_pipeline_health_mart_views", "_ensure_device_inventory_health_view")


def test_the_views_module_never_imports_postgres() -> None:
    tree = ast.parse(Path(pipeline_health_views.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, "name the module in full, so this test can see it"
            imported.add(node.module or "")
            imported.update(f"{node.module}.{alias.name}" for alias in node.names)
    assert "personal_data_warehouse.postgres" not in imported


def test_importing_the_views_module_does_not_load_postgres() -> None:
    """Nor may anything it imports: that would be the same cycle, one step longer."""
    code = (
        "import sys, personal_data_warehouse.pipeline_health_views\n"
        "sys.exit('personal_data_warehouse.postgres' in sys.modules)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0


@pytest.mark.parametrize("name", VIEW_METHODS)
def test_the_warehouse_runs_the_views_modules_own_methods(name: str) -> None:
    assert name not in vars(PostgresWarehouse), f"postgres.py defines its own {name}"
    assert getattr(PostgresWarehouse, name) is vars(PipelineHealthViews)[name]


def test_every_module_the_warehouse_inherits_from_is_read_by_the_text_tests() -> None:
    inherited = {Path(inspect.getfile(cls)).resolve() for cls in PostgresWarehouse.__mro__ if cls is not object}
    assert Path(pipeline_health_views.__file__).resolve() in inherited
    assert inherited <= set(WAREHOUSE_SOURCE_FILES), "add the new module to tests/warehouse_source.py"


def test_a_method_is_found_in_whichever_file_defines_it() -> None:
    assert "@marts_pipeline_health AS" in warehouse_method_source("_ensure_pipeline_health_mart_views")
    assert "PIPELINE_HEALTH_SNAPSHOT_TABLES" in warehouse_method_source("ensure_pipeline_health_tables")
    with pytest.raises(AssertionError, match="defined 0 times"):
        warehouse_method_source("no_such_method")
