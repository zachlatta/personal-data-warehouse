"""Unit tests for scripts/test_affected.py."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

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
    assert plan.full_go and plan.go_packages == ("./...",)


@pytest.fixture
def go_repo(tmp_path: Path) -> Path:
    root = _make_mini_repo(tmp_path)
    _write(root, "app/go.mod", "module example.test/app\n\ngo 1.22\n")
    for package, dependency in (
        ("lib", ""), ("lib/child", ""), ("mid", "lib"), ("top", "mid"),
        ("client", ""), ("external", ""), ("other", "client"), ("unused", "external"),
    ):
        body = f"package {Path(package).name}\n"
        if dependency:
            body += f'import _ "example.test/app/{dependency}"\n'
        _write(root, f"app/{package}/main.go", body)
    for package, name in (("client", "client"), ("external", "external_test")):
        _write(root, f"app/{package}/main_test.go", f'package {name}\nimport _ "example.test/app/mid"\n')
    _write(root, "app/lib/main_test.go", "package lib\n")
    return root


LIB_AFFECTED = ("./client", "./external", "./lib", "./mid", "./top")


@pytest.mark.parametrize("path,expected", [
    ("app/internal/query/postgres.go", ("./cmd/client", "./internal/pgpool", "./internal/query")),
    ("app/internal/query/deleted.go", ("./cmd/client", "./internal/pgpool", "./internal/query")),
    ("app/internal/uploaders/screentimelapse/screentimelapse_test.go", ("./internal/uploaders/screentimelapse",)),
    ("app/internal/query/testdata/fixture", ("./cmd/client", "./internal/query")),
    ("README.md", ()),
])
def test_pgpool_scans_all_production_go_sources_but_its_callers_do_not(go_repo, path, expected):
    _write(go_repo, "app/internal/pgpool/pool.go", "package pgpool\n")
    _write(go_repo, "app/consumer/main.go", 'package consumer\nimport _ "example.test/app/internal/pgpool"\n')
    _write(go_repo, "app/internal/query/postgres.go", "package query\n")
    _write(go_repo, "app/cmd/client/main.go", 'package main\nimport _ "example.test/app/internal/query"\n')
    _write(go_repo, "app/internal/uploaders/screentimelapse/screentimelapse_test.go", "package screentimelapse\n")
    assert _load_module().select_plan(go_repo, [path]).go_packages == expected


@pytest.mark.parametrize("package,field", [("lib", "TestEmbedFiles"), ("lib_test", "XTestEmbedFiles")])
@pytest.mark.parametrize("asset", ["child/mock.mjs", "child/fixture_test.go", "main_test.go", "page.html"])
def test_test_embeds_select_the_reader_without_its_importers(go_repo, package, field, asset):
    mod = _load_module()
    path = f"app/lib/{asset}"
    if asset != "main_test.go":
        _write(go_repo, path, "package child\n" if asset.endswith(".go") else "fixture")
    _write(go_repo, "app/lib/embed_test.go",
           f'package {package}\nimport _ "embed"\n//go:embed {asset}\nvar data string\n')
    listed = subprocess.check_output(
        ["go", "-C", "app", "list", "-test", "-f", "{{." + field + "}}", "./lib"],
        cwd=go_repo, text=True, timeout=60,
    )
    assert listed.splitlines()[0] == f"[{asset}]"
    expected = ("./lib", "./lib/child") if asset.startswith("child/") else ("./lib",)
    assert mod.select_plan(go_repo, [path]).go_packages == expected
    _write(go_repo, "app/lib/child/unrelated.txt", "fixture")
    assert mod.select_plan(go_repo, ["app/lib/child/unrelated.txt"]).go_packages == ("./lib/child",)
    assert mod.select_plan(go_repo, ["app/lib/embed_test.go"]).go_packages == ("./lib",)


@pytest.mark.parametrize("asset", ["main_test.go", "child/fixture_test.go"])
def test_production_embed_of_test_source_reaches_importers(go_repo, asset):
    mod = _load_module()
    path = f"app/lib/{asset}"
    if asset.startswith("child/"):
        _write(go_repo, path, "package child\n")
    owner = "./lib/child" if asset.startswith("child/") else "./lib"
    assert mod.select_plan(go_repo, [path]).go_packages == (owner,)
    _write(go_repo, "app/lib/embed.go", f'package lib\nimport _ "embed"\n//go:embed {asset}\nvar data string\n')
    assert mod.select_plan(go_repo, [path]).go_packages == tuple(sorted({*LIB_AFFECTED, owner}))


@pytest.mark.parametrize("package,field", [("lib", "TestEmbedFiles"), ("lib_test", "XTestEmbedFiles")])
def test_test_embed_of_assembly_preserves_production_importers(go_repo, package, field):
    _write(go_repo, "app/lib/fixture.s", "// Assembly input\n")
    _write(go_repo, "app/lib/fixture.txt", "test data")
    _write(go_repo, "app/lib/embed_test.go",
           f'package {package}\nimport "embed"\n//go:embed fixture.s fixture.txt\nvar data embed.FS\n')
    listed = subprocess.check_output(
        ["go", "-C", "app", "list", "-test", "-f", "{{.SFiles}} {{." + field + "}}", "./lib"],
        cwd=go_repo, text=True, timeout=60,
    )
    assert listed.splitlines()[0] == "[fixture.s] [fixture.s fixture.txt]"
    mod = _load_module()
    assert mod.select_plan(go_repo, ["app/lib/fixture.txt"]).go_packages == ("./lib",)
    assert mod.select_plan(go_repo, ["app/lib/fixture.s"]).go_packages == LIB_AFFECTED


def test_test_embed_does_not_hide_production_inputs(go_repo):
    _write(go_repo, "app/lib/embed_test.go",
           'package lib\nimport "embed"\n//go:embed main.go main_test.go\nvar data embed.FS\n')
    _write(go_repo, "app/lib/embed.go", 'package lib\nimport _ "embed"\n//go:embed main_test.go\nvar data2 string\n')
    mod = _load_module()
    for path in ("app/lib/main.go", "app/lib/main_test.go"):
        assert mod.select_plan(go_repo, [path]).go_packages == LIB_AFFECTED


@pytest.mark.parametrize("name", ["main_test.go", "deleted_test.go"])
def test_go_test_change_stops_at_its_package(go_repo, name):
    plan = _load_module().select_plan(go_repo, [f"app/lib/{name}"])
    assert plan.go_packages == ("./lib",)
    assert plan.run_go_tests and plan.run_go_lint and not plan.full_go
    assert not plan.full_python and not plan.python_tests


@pytest.mark.parametrize("name", ["main.go", "deleted.go", "page.html", "templates/page.html", "testdata/sub/item"])
def test_go_library_reaches_callers_but_test_imports_are_terminal(go_repo, name):
    plan = _load_module().select_plan(go_repo, [f"app/lib/{name}"])
    assert plan.go_packages == LIB_AFFECTED
    assert not plan.full_go


def test_mixed_changes_combine_seeds_with_one_go_list(go_repo, monkeypatch):
    mod = _load_module()
    run = Mock(wraps=subprocess.run)
    monkeypatch.setattr(subprocess, "run", run)
    plan = mod.select_plan(go_repo, [
        "app/lib/main_test.go", "app/lib/main.go", "app/client/main.go", "src/pkg/leaf.py",
    ])
    assert plan.go_packages == tuple(sorted((*LIB_AFFECTED, "./other")))
    assert plan.python_tests == ("tests/test_leaf_chain.py",)
    assert plan.run_go_lint and plan.run_go_tests
    run.assert_called_once()
    assert run.call_args.args[0][:4] == ["go", "-C", "app", "list"]
    assert 0 < run.call_args.kwargs["timeout"] <= 300


def test_go_package_boundaries_and_reload(go_repo):
    mod = _load_module()
    _write(go_repo, "app/main.go", "package root\n")
    assert mod.select_plan(go_repo, ["app/main.go"]).go_packages == (".",)
    path = "app/lib/child/main.go"
    assert mod.select_plan(go_repo, [path]).go_packages == ("./lib/child",)
    (go_repo / path).unlink()
    assert mod.select_plan(go_repo, [path]).full_go
    (go_repo / "app/lib/child").rmdir()
    assert mod.select_plan(go_repo, [path]).full_go


def test_embedded_asset_in_subdirectory_and_across_package_boundary(go_repo):
    mod = _load_module()
    path = "app/lib/static/index.html"
    _write(go_repo, path, "page")
    _write(go_repo, "app/lib/embed.go", 'package lib\nimport "embed"\n//go:embed static\nvar pages embed.FS\n')
    assert mod.select_plan(go_repo, [path]).go_packages == LIB_AFFECTED
    _write(go_repo, "app/lib/static/main.go", "package static\n")
    assert mod.select_plan(go_repo, [path]).go_packages == tuple(sorted((*LIB_AFFECTED, "./lib/static")))
    assert mod.select_plan(go_repo, ["app/lib/static/deleted.html"]).full_go
    assert mod.select_plan(go_repo, ["./app/lib/child/main.go"]).go_packages == ("./lib/child",)


def test_module_files_stay_global_even_with_a_root_package_embedding_assets(go_repo):
    _write(go_repo, "app/main.go", 'package root\nimport _ "embed"\n//go:embed page.html\nvar page string\n')
    _write(go_repo, "app/page.html", "page")
    mod = _load_module()
    assert mod.select_plan(go_repo, ["app/page.html"]).go_packages == (".",)
    assert mod.select_plan(go_repo, ["app/Dockerfile"]).full_go
    assert mod.select_plan(go_repo, ["app/lib/child/go.mod"]).full_go


def test_diff_keeps_both_sides_of_moves_and_unquoted_asset_paths(go_repo):
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=go_repo, text=True).strip()

    git("init", "-q")
    git("add", "app")
    base = git("write-tree")
    git("mv", "app/lib/main.go", "moved.txt")
    asset = "app/mid/testdata/two\twords"
    _write(go_repo, asset, "fixture")
    git("add", asset)
    mod = _load_module()
    changed = mod.detect_changed_files(go_repo, base)
    assert set(changed) == {"app/lib/main.go", asset, "moved.txt"}
    assert mod.select_plan(go_repo, changed).go_packages == LIB_AFFECTED


@pytest.mark.parametrize("name", ["Dockerfile.dev", "README.md", "web/index.html", "deleted/p_test.go", "lib/../x.go"])
def test_unmapped_app_change_forces_full_go(go_repo, name):
    plan = _load_module().select_plan(go_repo, ["app/lib/main_test.go", f"app/{name}"])
    assert plan.full_go and plan.go_packages == ("./...",)


def test_symlinked_asset_cannot_be_assigned_by_its_apparent_parent(go_repo):
    (go_repo / "app/lib/alias").symlink_to("../mid")
    assert _load_module().select_plan(go_repo, ["app/lib/alias/page.html"]).full_go
    (go_repo / "app/lib/loop").symlink_to("loop")
    assert _load_module().select_plan(go_repo, ["app/lib/loop"]).full_go


def test_a_package_reached_through_both_kinds_of_import_still_propagates(go_repo):
    _write(go_repo, "app/client/normal.go", 'package client\nimport _ "example.test/app/top"\n')
    _write(go_repo, "app/lib/main_test.go", 'package lib_test\nimport _ "example.test/app/client"\n')
    mod = _load_module()
    assert mod.select_plan(go_repo, ["app/lib/main.go"]).go_packages == tuple(sorted((*LIB_AFFECTED, "./other")))
    assert mod.select_plan(go_repo, ["app/client/normal.go"]).go_packages == ("./client", "./lib", "./other")


def test_catalog_still_runs_full_pytest_including_go_suite(go_repo):
    mod = _load_module()
    catalog = "src/personal_data_warehouse/warehouse_catalog.json"
    assert mod.select_plan(go_repo, [catalog]).full_python
    plan = mod.select_plan(go_repo, [catalog, "app/lib/main_test.go"])
    assert plan.full_python and plan.go_packages == ("./lib",)


@pytest.mark.parametrize("trigger", [
    "app/go.mod", "app/go.sum", "app/.golangci.yml", "scripts/go_lint.sh",
    "scripts/test_affected.py", ".intelligence/gates.yaml", ".intelligence/environment.yaml",
])
def test_shared_go_triggers_bypass_listing(go_repo, trigger, monkeypatch):
    monkeypatch.setattr(subprocess, "run", Mock(side_effect=AssertionError("unexpected go list")))
    plan = _load_module().select_plan(go_repo, ["app/lib/main_test.go", trigger])
    assert plan.full_go and plan.go_packages == ("./...",)
    assert plan.run_go_tests and plan.run_go_lint
    assert plan.full_python == (trigger.startswith(".intelligence/") or trigger == "scripts/test_affected.py")


@pytest.mark.parametrize("result", [
    FileNotFoundError(), subprocess.TimeoutExpired("go", 30),
    subprocess.CompletedProcess([], 1, ""), subprocess.CompletedProcess([], 0, ""),
    subprocess.CompletedProcess([], 0, "broken output\n"),
])
def test_go_list_failure_falls_back_to_full_go(go_repo, result, monkeypatch):
    monkeypatch.setattr(subprocess, "run", Mock(side_effect=[result]))
    plan = _load_module().select_plan(go_repo, ["app/lib/main.go"])
    assert plan.full_go and plan.go_packages == ("./...",)


@pytest.mark.parametrize("files", [[], ["docs/example.md"], ["src/pkg/leaf.py"], ["tests/conftest.py"]])
def test_non_go_changes_skip_both_commands(go_repo, files, monkeypatch):
    monkeypatch.setattr(subprocess, "run", Mock(side_effect=AssertionError("unexpected go list")))
    plan = _load_module().select_plan(go_repo, files)
    assert plan.go_packages == ()
    assert not plan.run_go_tests and not plan.run_go_lint and not plan.full_go


@pytest.mark.parametrize("args,command", [
    ([], ["go", "-C", "app", "test"]),
    (["--go-lint-if-needed"], ["bash", "scripts/go_lint.sh"]),
])
@pytest.mark.parametrize("path,packages,display", [
    ("app/lib/main.go", LIB_AFFECTED, " ".join(LIB_AFFECTED)),
    ("app/.golangci.yml", ("./...",), "./... (full Go)"),
    ("tests/test_other.py", (), "skipped"),
])
def test_go_command_and_dry_run(go_repo, monkeypatch, capsys, args, command, path, packages, display):
    mod = _load_module()
    plan = mod.select_plan(go_repo, [path])
    monkeypatch.setattr(mod, "REPO_ROOT", go_repo)
    monkeypatch.setattr(mod, "detect_changed_files", lambda *_: [path])
    monkeypatch.setattr(mod, "select_plan", lambda *_: plan)
    run = Mock(return_value=subprocess.CompletedProcess([], 7))
    monkeypatch.setattr(subprocess, "run", run)
    assert mod.main([*args, "--dry-run"]) == 0
    assert f"  go: {display}" in capsys.readouterr().out.splitlines()
    run.assert_not_called()
    if packages:
        assert mod.main(args) == 7
        run.assert_called_once_with([*command, *packages], cwd=go_repo, check=False)
    elif args:
        assert mod.main(args) == 0
        run.assert_not_called()
    else:
        assert mod.main(args) == 7
        run.assert_called_once_with(["uv", "run", "--frozen", "pytest", "-q", "-rs", path], cwd=go_repo, check=False)
