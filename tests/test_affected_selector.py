"""Unit tests for scripts/test_affected.py."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT_PATH = REPO_ROOT / "scripts" / "test_affected.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("pdw_test_affected", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _write(root: Path, rel: str, content: str) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")


def _make_mini_repo(tmp_path: Path) -> Path:
    _write(tmp_path, "src/pkg/__init__.py", "")
    _write(tmp_path, "src/pkg/leaf.py", "def value(): return 1\n")
    _write(tmp_path, "src/pkg/mid.py", "from pkg.leaf import value\ndef doubled(): return value() * 2\n")
    _write(tmp_path, "src/pkg/other.py", "def unrelated(): return 42\n")
    _write(tmp_path, "src/pkg/untested.py", "def lonely(): return 0\n")
    _write(tmp_path, "tests/helpers.py", "from pkg.mid import doubled\n")
    _write(tmp_path, "tests/test_leaf_chain.py", "from tests.helpers import doubled\ndef test_ok(): assert doubled() == 2\n")
    _write(tmp_path, "tests/test_other.py", "from pkg.other import unrelated\ndef test_other(): assert unrelated() == 42\n")
    _write(tmp_path, "tests/test_no_agent_output_tracked.py", "def test_clean(): pass\n")
    _write(tmp_path, "tests/test_landing_files.py", "def test_landing(): pass\n")
    return tmp_path


def test_transitive_reverse_imports_select_only_affected_tests(tmp_path: Path) -> None:
    mod = _load_module()
    root = _make_mini_repo(tmp_path)

    plan = mod.select_plan(root, ["src/pkg/leaf.py"])
    assert not plan.full_python
    assert not plan.run_go_tests
    assert plan.python_tests == ("tests/test_leaf_chain.py",)


def test_unrelated_module_selects_only_its_own_test(tmp_path: Path) -> None:
    mod = _load_module()
    root = _make_mini_repo(tmp_path)

    plan = mod.select_plan(root, ["src/pkg/other.py"])
    assert not plan.full_python
    assert plan.python_tests == ("tests/test_other.py",)


def test_docs_only_change_selects_baseline_tests_only(tmp_path: Path) -> None:
    mod = _load_module()
    root = _make_mini_repo(tmp_path)

    plan = mod.select_plan(root, ["docs/agents/something.md"])
    assert not plan.full_python
    assert not plan.run_go_lint
    assert plan.python_tests == ("tests/test_landing_files.py", "tests/test_no_agent_output_tracked.py")


def test_go_only_change_runs_go_checks_without_full_python_suite(tmp_path: Path) -> None:
    mod = _load_module()
    root = _make_mini_repo(tmp_path)

    plan = mod.select_plan(root, ["app/internal/warehouse/query.go"])
    assert not plan.full_python
    assert plan.run_go_tests
    assert plan.run_go_lint
    assert plan.python_tests == ()


def test_full_suite_triggers_force_full_pytest(tmp_path: Path) -> None:
    mod = _load_module()
    root = _make_mini_repo(tmp_path)

    for trigger in (
        "pyproject.toml",
        "tests/conftest.py",
        "tests/sub/conftest.py",
        "src/personal_data_warehouse/postgres.py",
        "src/personal_data_warehouse/schema_migrations.py",
        "src/personal_data_warehouse/warehouse_catalog.json",
        ".intelligence/gates.yaml",
    ):
        plan = mod.select_plan(root, [trigger])
        assert plan.full_python, f"expected full suite for {trigger}"


def test_unmapped_src_file_falls_back_to_full_suite(tmp_path: Path) -> None:
    mod = _load_module()
    root = _make_mini_repo(tmp_path)

    plan = mod.select_plan(root, ["src/pkg/untested.py"])
    assert plan.full_python


def test_unresolvable_diff_falls_back_to_full_suite(tmp_path: Path) -> None:
    mod = _load_module()
    root = _make_mini_repo(tmp_path)

    plan = mod.select_plan(root, None)
    assert plan.full_python
    assert plan.run_go_tests
    assert plan.run_go_lint
