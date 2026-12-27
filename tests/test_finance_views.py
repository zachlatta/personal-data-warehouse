"""The finance views' own module: who defines what. What the views say is tested beside
each source (docs/agents/finance.md names the one command)."""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

from personal_data_warehouse import finance_views
from personal_data_warehouse.finance_views import FinanceViews
from personal_data_warehouse.postgres import PostgresWarehouse
from tests.warehouse_source import WAREHOUSE_SOURCE_FILES, warehouse_method_source

VIEW_METHODS = (
    "_ensure_plaid_finance_mart_views",
    "_ensure_simplefin_health_view",
    "_ensure_finance_ledger_mart_views",
    "_ensure_account_freshness_mart_view",
    "_ensure_receipt_mart_views",
)


def test_the_finance_module_never_imports_postgres() -> None:
    tree = ast.parse(Path(finance_views.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, "name the module in full, so this test can see it"
            imported.add(node.module or "")
            imported.update(f"{node.module}.{alias.name}" for alias in node.names)
    assert "personal_data_warehouse.postgres" not in imported


def test_importing_the_finance_module_does_not_load_postgres() -> None:
    """Nor may anything it imports: that would be the same cycle, one step longer."""
    code = (
        "import sys, personal_data_warehouse.finance_views\n"
        "sys.exit('personal_data_warehouse.postgres' in sys.modules)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0


@pytest.mark.parametrize("name", VIEW_METHODS)
def test_the_warehouse_runs_the_finance_modules_own_methods(name: str) -> None:
    assert name not in vars(PostgresWarehouse), f"postgres.py defines its own {name}"
    assert getattr(PostgresWarehouse, name) is vars(FinanceViews)[name]


def test_the_module_holds_only_the_methods_listed_here() -> None:
    """A new one is a decision: it publishes a finance view and does nothing else."""
    assert {name for name, value in vars(FinanceViews).items() if callable(value)} == set(VIEW_METHODS)


def test_a_text_reading_test_sees_the_finance_views() -> None:
    assert Path(finance_views.__file__).resolve() in WAREHOUSE_SOURCE_FILES
    assert "@marts_finance_net_worth AS" in warehouse_method_source("_ensure_finance_ledger_mart_views")
