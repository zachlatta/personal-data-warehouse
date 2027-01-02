"""The search functions' own module: who defines what, and where a setting is changed.

What the generated SQL returns is tested in tests/test_postgres_warehouse.py,
tests/test_search_text_dated.py and tests/test_search_index.py
(docs/agents/search.md names the one command)."""

from __future__ import annotations

import ast
import inspect
import subprocess
import sys
from pathlib import Path

import pytest

import personal_data_warehouse.postgres as postgres_module
from personal_data_warehouse import search_functions
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.search_functions import SearchFunctions
from tests.test_postgres_warehouse import _search_text_function_sql
from tests.warehouse_source import warehouse_method_source

METHODS = ("_search_schema_signature", "_ensure_search_text_function")


def _top_level_names(module) -> set[str]:
    names: set[str] = set()
    for node in ast.parse(Path(module.__file__).read_text(encoding="utf-8")).body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names.update(target.id for target in targets if isinstance(target, ast.Name))
    return names


@pytest.fixture()
def warehouse(monkeypatch: pytest.MonkeyPatch) -> PostgresWarehouse:
    """A warehouse without a connection, enough to ask for its signature."""
    warehouse = object.__new__(PostgresWarehouse)
    monkeypatch.setattr(warehouse, "pgvector_available", lambda: True, raising=False)
    monkeypatch.setattr(warehouse, "_relation_exists", lambda _table: True, raising=False)
    return warehouse


def test_the_search_module_never_imports_postgres() -> None:
    tree = ast.parse(Path(search_functions.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, "name the module in full, so this test can see it"
            imported.add(node.module or "")
            imported.update(f"{node.module}.{alias.name}" for alias in node.names)
    assert "personal_data_warehouse.postgres" not in imported


def test_importing_the_search_module_does_not_load_postgres() -> None:
    """Nor may anything it imports: that would be the same cycle, one step longer."""
    code = (
        "import sys, personal_data_warehouse.search_functions\n"
        "sys.exit('personal_data_warehouse.postgres' in sys.modules)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0


@pytest.mark.parametrize("name", METHODS)
def test_the_warehouse_runs_the_search_modules_own_methods(name: str) -> None:
    assert name not in vars(PostgresWarehouse), f"postgres.py defines its own {name}"
    assert getattr(PostgresWarehouse, name) is vars(SearchFunctions)[name]


@pytest.mark.parametrize("name", METHODS)
def test_a_text_reading_test_sees_the_whole_method_and_nothing_after_it(name: str) -> None:
    """The generator is the last method of its file, with no next ``def`` to stop at."""
    source = inspect.getsource(getattr(PostgresWarehouse, name))
    assert source.split(f"def {name}(", 1)[1].rstrip("\n") == warehouse_method_source(name).rstrip("\n")


def test_postgres_reexports_the_search_names_and_defines_none_of_them() -> None:
    defined = _top_level_names(search_functions)
    assert not defined & _top_level_names(postgres_module), "defined twice"
    reexported = {name for name in defined if hasattr(postgres_module, name)}
    assert {"SEARCH_EMBEDDING_DIMENSIONS", "SearchFunctions"} <= reexported
    for name in reexported:
        assert getattr(postgres_module, name) is getattr(search_functions, name), name


@pytest.mark.parametrize("name", ["SEARCH_TEXT_DATED_SLICE_CAP", "SEARCH_EMBEDDING_DIMENSIONS"])
def test_a_setting_changed_here_moves_the_sql_and_the_signature_and_restoring_it_undoes_both(
    warehouse: PostgresWarehouse, name: str
) -> None:
    signature, sql = warehouse._search_schema_signature(), _search_text_function_sql(include_all=True)
    assert signature
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(search_functions, name, 7)
        assert warehouse._search_schema_signature() != signature
        assert _search_text_function_sql(include_all=True) != sql
    assert warehouse._search_schema_signature() == signature
    assert _search_text_function_sql(include_all=True) == sql


def test_a_setting_changed_on_the_postgres_copy_moves_neither(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Never one without the other: that would skip a rebuild, or force one that changes nothing."""
    signature, sql = warehouse._search_schema_signature(), _search_text_function_sql(include_all=True)
    monkeypatch.setattr(postgres_module, "SEARCH_EMBEDDING_DIMENSIONS", 7)
    assert warehouse._search_schema_signature() == signature
    assert _search_text_function_sql(include_all=True) == sql


@pytest.mark.parametrize("error", [OSError, TypeError])
def test_the_signature_is_empty_when_the_source_cannot_be_read(
    warehouse: PostgresWarehouse, monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    """An empty signature never matches the stored one, so the functions are rebuilt."""

    def unreadable(_method: object) -> str:
        raise error("no source")

    monkeypatch.setattr(search_functions.inspect, "getsource", unreadable)
    assert warehouse._search_schema_signature() == ""
