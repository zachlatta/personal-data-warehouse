"""The selection rules of bin/pytest-fast (tests/incremental.py) that need no pytest run."""

from __future__ import annotations

from tests.incremental import (
    MODULE,
    NON_PYTHON,
    ParsedFile,
    glob_matches,
    module_name,
    program_prefixes,
)

SOURCE = '''
import os
from personal_data_warehouse import relations

LIMIT = 3


def helper(x):
    # a comment
    return x + 1


class Store:
    size = 2

    def put(self, value):
        from personal_data_warehouse.config import load
        return value

    def outer(self):
        def inner():
            return 1
        return inner()


@functools.cache
def memoised():
    return LIMIT
'''


def blocks(source: str) -> dict[str, str]:
    return ParsedFile("src/personal_data_warehouse/sample.py", source).blocks


def test_each_function_body_is_a_block_and_the_rest_is_the_module():
    found = blocks(SOURCE)
    assert set(found) == {MODULE, "helper", "Store.put", "Store.outer", "Store.outer.<locals>.inner"}


def test_comments_and_blank_lines_are_not_changes():
    edited = SOURCE.replace("    # a comment\n", "\n    # another comment\n\n")
    assert blocks(edited) == blocks(SOURCE)


def test_a_body_edit_changes_only_that_block():
    before, after = blocks(SOURCE), blocks(SOURCE.replace("return x + 1", "return x + 2"))
    assert {k for k in before if before[k] != after[k]} == {"helper"}


def test_a_nested_function_edit_leaves_its_parent_block_alone():
    before, after = blocks(SOURCE), blocks(SOURCE.replace("            return 1", "            return 2"))
    assert {k for k in before if before[k] != after[k]} == {"Store.outer.<locals>.inner"}


def test_constants_signatures_and_class_bodies_are_the_module_block():
    for edit in (("LIMIT = 3", "LIMIT = 4"), ("def helper(x):", "def helper(x, y=1):"), ("size = 2", "size = 3")):
        before, after = blocks(SOURCE), blocks(SOURCE.replace(*edit))
        assert {k for k in before if before[k] != after[k]} == {MODULE}, edit


def test_a_memoised_function_body_is_the_module_block():
    before, after = blocks(SOURCE), blocks(SOURCE.replace("return LIMIT", "return LIMIT + 1"))
    assert "memoised" not in before
    assert {k for k in before if before[k] != after[k]} == {MODULE}


def test_function_level_imports_stay_with_their_function():
    parsed = ParsedFile("src/personal_data_warehouse/sample.py", SOURCE)
    assert "personal_data_warehouse.config.load" in parsed.imports["Store.put"]
    assert "personal_data_warehouse.relations" in parsed.imports[MODULE]
    assert "personal_data_warehouse.config" not in parsed.imports[MODULE]


def test_code_objects_map_to_their_enclosing_block():
    parsed = ParsedFile("src/personal_data_warehouse/sample.py", SOURCE)
    assert parsed.block_for("helper") == ["helper"]
    assert parsed.block_for("Store.outer.<locals>.inner") == ["Store.outer.<locals>.inner"]
    assert parsed.block_for("helper.<locals>.<genexpr>") == ["helper"]
    assert parsed.block_for("Store") == [MODULE]
    assert parsed.block_for("memoised") == [MODULE]
    assert parsed.block_for("<module>") == [MODULE]


def test_module_names_follow_the_src_layout():
    assert module_name("src/personal_data_warehouse/postgres.py") == "personal_data_warehouse.postgres"
    assert module_name("src/personal_data_warehouse/defs/__init__.py") == "personal_data_warehouse.defs"
    assert module_name("tests/test_comma.py") == "tests.test_comma"


def test_programs_depend_on_what_they_can_read():
    assert NON_PYTHON in program_prefixes({("/usr/bin/go", "test", "./...", "cwd=/x/app")})
    assert program_prefixes({("git", "ls-files", "-z", "cwd=")}) == {""}
    assert program_prefixes({("/usr/bin/python3", "-c", "pass", "cwd=")}) == {""}
    # a system tool given only flags and outside paths reads nothing in the repository
    assert program_prefixes({("file", "-b", "/usr/bin/python3", "cwd=")}) == set()


def test_non_python_prefix_matches_every_path_but_python_files():
    assert glob_matches(NON_PYTHON, "tests/fixtures/cases.json")
    assert glob_matches(NON_PYTHON, "app/internal/feed/feed.go")
    assert not glob_matches(NON_PYTHON, "src/personal_data_warehouse/postgres.py")
    assert glob_matches("", "anything/at/all.py")


# --- selection over a synthetic map: every rule errs toward running more ------------

import json
import sqlite3

import pytest

import tests.incremental as incremental
from tests.incremental import FILE_PREFIX, LISTING, SCHEMA, WHOLE, _is_shared, select


class Tree:
    """A fake checkout: path -> content (None = absent), and the git candidates."""

    def __init__(self, files: dict[str, str | None]) -> None:
        self.files = dict(files)
        self.changed: set[str] = set()

    def edit(self, path: str, content: str | None) -> None:
        self.files[path] = content
        self.changed.add(path)

    def hash(self, path: str) -> str:
        content = self.files.get(path)
        return "absent" if content is None else incremental.sha(content)


@pytest.fixture
def tree(monkeypatch):
    t = Tree({
        "src/personal_data_warehouse/sample.py": SOURCE,
        "tests/test_sample.py": "def test_a():\n    pass\n",
        "tests/fixtures/data.json": "{}",
        "app/internal/feed/feed.go": "package feed\n",
        "docs/notes.md": "notes",
    })
    monkeypatch.setattr(incremental, "file_hash", t.hash)
    monkeypatch.setattr(incremental, "listing_hash", lambda d: incremental.sha(
        "\0".join(sorted(p.rsplit("/", 1)[-1] for p, c in t.files.items() if c is not None and p.startswith(d + "/")))))
    monkeypatch.setattr(incremental, "infra_fingerprint", lambda: "infra")
    monkeypatch.setattr(incremental, "candidate_paths", lambda db: ("head", set(t.changed)))
    incremental._PARSED.clear()
    monkeypatch.setattr(incremental, "parsed", lambda p: (
        incremental.ParsedFile(p, t.files[p]) if p.endswith(".py") and t.files.get(p) is not None else None))
    return t


def _map(tree: Tree, tests: dict[str, list[tuple[str, str]]], *, globs=(), infra=(), shared=(), import_blocks=(),
         outcomes=None) -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.executescript(SCHEMA)
    db.execute("INSERT INTO meta VALUES ('head', 'head'), ('infra', 'infra')")
    for path, content in tree.files.items():
        if content is None:
            continue
        db.execute("INSERT INTO known VALUES (?)", (path,))
        db.execute("INSERT INTO files VALUES (?, ?, 0)", (path, tree.hash(path)))
        if path.endswith(".py"):
            for block, digest in incremental.ParsedFile(path, content).blocks.items():
                db.execute("INSERT INTO blocks VALUES (?, ?, ?)", (path, block, digest))
    for nodeid, deps in tests.items():
        db.execute("INSERT INTO tests VALUES (?, ?, ?, 1, 0.1)",
                   (nodeid, nodeid.split("::")[0], (outcomes or {}).get(nodeid, "passed")))
        db.executemany("INSERT INTO deps VALUES (?, ?, ?)", [(nodeid, p, b) for p, b in deps])
    db.executemany("INSERT INTO globs VALUES (?, ?)", list(globs))
    db.executemany("INSERT INTO infra VALUES (?, ?)", list(infra))
    db.executemany("INSERT INTO shared VALUES (?, ?)", list(shared))
    db.executemany("INSERT INTO import_blocks VALUES (?, ?)", list(import_blocks))
    listing = {d for deps in tests.values() for p, b in deps if b == LISTING for d in [p]}
    for directory in listing:
        db.execute("INSERT INTO listings VALUES (?, ?)", (directory, incremental.listing_hash(directory)))
    return db


SAMPLE = "src/personal_data_warehouse/sample.py"
TEST_FILE = "tests/test_sample.py"
SCOPE = {TEST_FILE, "tests/test_other.py"}


def test_no_map_means_a_full_run(tree):
    db = sqlite3.connect(":memory:")
    db.executescript(SCHEMA)
    assert select(db, SCOPE).full_reason == "no map yet"


def test_a_changed_environment_or_runner_means_a_full_run(tree, monkeypatch):
    db = _map(tree, {})
    monkeypatch.setattr(incremental, "infra_fingerprint", lambda: "other")
    assert select(db, SCOPE).full_reason == "test infrastructure or environment changed"


@pytest.mark.parametrize("path", ["tests/conftest.py", "tests/formal/conftest.py", "conftest.py",
                                  "src/personal_data_warehouse/warehouse_catalog.json"])
def test_any_conftest_or_the_catalog_forces_a_full_run(tree, path):
    tree.files[path] = "x = 1\n"
    db = _map(tree, {f"{TEST_FILE}::test_a": [(SAMPLE, "helper")]})
    tree.edit(path, "x = 2\n")
    assert select(db, SCOPE).full_reason == f"{path} changed"


@pytest.mark.parametrize("path", ["src/personal_data_warehouse/new_module.py", "tests/fixtures/new.json",
                                  "tests/helpers_new.py", "migrations/0002.sql", "app/internal/feed/new.go"])
def test_a_file_the_map_has_never_seen_forces_a_full_run(tree, path):
    db = _map(tree, {f"{TEST_FILE}::test_a": [(SAMPLE, "helper")]})
    tree.edit(path, "new")
    assert select(db, SCOPE).full_reason == f"{path} is new to the map"


def test_a_new_test_file_runs_whole(tree):
    db = _map(tree, {f"{TEST_FILE}::test_a": [(SAMPLE, "helper")]})
    tree.edit("tests/test_other.py", "def test_b():\n    pass\n")
    selection = select(db, SCOPE)
    assert selection.full_reason is None
    assert selection.files == {"tests/test_other.py"}


def test_a_body_edit_selects_exactly_the_tests_that_entered_it(tree):
    db = _map(tree, {
        f"{TEST_FILE}::test_helper": [(SAMPLE, "helper"), (SAMPLE, incremental.MODULE)],
        f"{TEST_FILE}::test_put": [(SAMPLE, "Store.put"), (SAMPLE, incremental.MODULE)],
    })
    tree.edit(SAMPLE, SOURCE.replace("return x + 1", "return x + 2"))
    assert select(db, SCOPE).nodeids == {f"{TEST_FILE}::test_helper"}


def test_a_module_level_edit_selects_every_importer(tree):
    db = _map(tree, {
        f"{TEST_FILE}::test_helper": [(SAMPLE, "helper"), (SAMPLE, incremental.MODULE)],
        f"{TEST_FILE}::test_put": [(SAMPLE, "Store.put"), (SAMPLE, incremental.MODULE)],
        f"{TEST_FILE}::test_unrelated": [("src/personal_data_warehouse/other.py", incremental.MODULE)],
    })
    tree.edit(SAMPLE, SOURCE.replace("LIMIT = 3", "LIMIT = 4"))
    assert select(db, SCOPE).nodeids == {f"{TEST_FILE}::test_helper", f"{TEST_FILE}::test_put"}


def test_an_edit_to_code_that_ran_at_import_is_a_module_change(tree):
    db = _map(tree, {
        f"{TEST_FILE}::test_first_importer": [(SAMPLE, "helper"), (SAMPLE, incremental.MODULE)],
        # this test imported the module after helper had already run at import
        f"{TEST_FILE}::test_later_importer": [(SAMPLE, incremental.MODULE)],
    }, import_blocks=[(SAMPLE, "helper")])
    tree.edit(SAMPLE, SOURCE.replace("return x + 1", "return x + 2"))
    assert select(db, SCOPE).nodeids == {f"{TEST_FILE}::test_first_importer", f"{TEST_FILE}::test_later_importer"}


def test_session_code_or_a_session_read_changing_forces_a_full_run(tree):
    db = _map(tree, {}, infra=[(SAMPLE, "helper"), ("tests/fixtures/data.json", WHOLE)])
    tree.edit(SAMPLE, SOURCE.replace("return x + 1", "return x + 2"))
    assert select(db, SCOPE).full_reason == f"session code changed: {SAMPLE}"
    tree.changed.clear()
    tree.edit("tests/fixtures/data.json", '{"a": 1}')
    assert select(db, SCOPE).full_reason == "session input changed: tests/fixtures/data.json"


def test_a_data_file_read_at_import_selects_every_importer_of_the_reader(tree):
    db = _map(tree, {
        f"{TEST_FILE}::test_imports_reader": [(SAMPLE, incremental.MODULE)],
        f"{TEST_FILE}::test_other": [("src/personal_data_warehouse/other.py", incremental.MODULE)],
    }, shared=[("tests/fixtures/data.json", SAMPLE)])
    tree.edit("tests/fixtures/data.json", '{"a": 1}')
    assert select(db, SCOPE).nodeids == {f"{TEST_FILE}::test_imports_reader"}


def test_a_go_edit_selects_tests_that_run_go_or_a_cached_go_binary(tree):
    go_prefixes = incremental.program_prefixes({("/usr/bin/go", "test", "./...", "cwd=/x/app")})
    binary_prefixes = incremental.program_prefixes(
        {(str(incremental.ROOT / ".pytest_cache/pdw-go-bins/internal_server-abc.test"), "-test.run", "X",
          f"cwd={incremental.ROOT}/app/internal/server")})
    assert binary_prefixes == go_prefixes
    db = _map(tree, {
        f"{TEST_FILE}::test_go_suite": [],
        f"{TEST_FILE}::test_cached_binary": [],
        f"{TEST_FILE}::test_python_only": [(SAMPLE, "helper")],
    }, globs=[(f"{TEST_FILE}::test_go_suite", p) for p in go_prefixes]
       + [(f"{TEST_FILE}::test_cached_binary", p) for p in binary_prefixes])
    tree.edit("app/internal/feed/feed.go", "package feed\n// edit\n")
    assert select(db, SCOPE).nodeids == {f"{TEST_FILE}::test_go_suite", f"{TEST_FILE}::test_cached_binary"}


def test_programs_that_can_read_anything_depend_on_everything():
    venv_script = (str(incremental.ROOT / ".venv/bin/personal-data-warehouse-agent-auth"), "status", "cwd=")
    for program in (("git", "ls-files", "cwd="), ("/bin/sh", "-c", "git ls-files", "cwd="),
                    ("docker", "build", ".", "cwd="),
                    ("uv", "run", "x", "cwd="), venv_script):
        assert incremental.program_prefixes({program}) == {""}, program


def test_docker_run_depends_only_on_the_repository_paths_it_is_given():
    assert incremental.program_prefixes({("docker", "inspect", "-f", "{{.State.Running}}", "pdw-test-pg-1000",
                                          "cwd=")}) == set()
    mounted = incremental.program_prefixes(
        {("docker", "run", "-v", f"{incremental.ROOT}/tests/fixtures:/data", "image", "cwd=")})
    assert mounted == {"tests/fixtures/"}


def test_a_new_file_in_a_listed_directory_selects_the_listers_only_after_the_unmapped_rule(tree):
    # The never-seen rule fires first; a deletion of a known file is a change
    # to its directory listing.
    db = _map(tree, {
        f"{TEST_FILE}::test_lists_fixtures": [("tests/fixtures", LISTING)],
        f"{TEST_FILE}::test_other": [(SAMPLE, "helper")],
    })
    tree.edit("tests/fixtures/data.json", None)
    assert f"{TEST_FILE}::test_lists_fixtures" in select(db, SCOPE).nodeids


def test_failed_and_unmapped_tests_run_again(tree):
    db = _map(tree, {f"{TEST_FILE}::test_failed": [], f"{TEST_FILE}::test_unmapped": [], f"{TEST_FILE}::test_ok": []},
              outcomes={f"{TEST_FILE}::test_failed": "failed", f"{TEST_FILE}::test_unmapped": "unmapped"})
    assert select(db, SCOPE).nodeids == {f"{TEST_FILE}::test_failed", f"{TEST_FILE}::test_unmapped"}


def test_a_whole_file_read_selects_its_readers(tree):
    db = _map(tree, {f"{TEST_FILE}::test_reads_docs": [("docs/notes.md", WHOLE)],
                     f"{TEST_FILE}::test_other": [(SAMPLE, "helper")]})
    tree.edit("docs/notes.md", "changed")
    assert select(db, SCOPE).nodeids == {f"{TEST_FILE}::test_reads_docs"}


def test_a_single_file_glob_matches_only_that_file():
    assert incremental.glob_matches(FILE_PREFIX + "a/b.py", "a/b.py")
    assert not incremental.glob_matches(FILE_PREFIX + "a/b.py", "a/b.pyc")


@pytest.mark.parametrize(("body", "shared"), [
    ("_CACHE[key] = value", True),
    ("_CACHE.setdefault(key, value)", True),
    ("_REGISTRY.append(key)", True),
    ("del _CACHE[key]", True),
    ("global _STATE\n    _STATE = key", True),
    ("_CACHE = {}\n    _CACHE[key] = value", False),  # a local that shadows the module name
    ("result = {}\n    result[key] = value", False),
    ("return _CACHE.get(key)", False),
])
def test_a_function_that_fills_a_module_level_container_is_module_state(body, shared):
    import ast

    source = f"_CACHE = {{}}\n_REGISTRY = []\n_STATE = None\n\n\ndef remember(key, value=None):\n    {body}\n"
    tree = ast.parse(source)
    function = tree.body[-1]
    assert _is_shared(function, incremental._module_level_names(tree)) is shared
    parsed = incremental.ParsedFile(SAMPLE, source)
    assert ("remember" in parsed.shared) is shared
    assert (parsed.block_for("remember") == [incremental.MODULE]) is shared


def test_the_runtime_knows_which_functions_are_module_state(tmp_path):
    path = tmp_path / "mod.py"
    path.write_text("import functools\n\n@functools.cache\ndef memo():\n    return 1\n\ndef plain():\n    return 2\n")
    assert incremental._runtime_shared_names(str(path)) == frozenset({"memo"})


def test_reads_made_only_to_fingerprint_a_cache_are_not_inputs():
    assert "tests/local_test_runtime.py::_hash_file" in incremental.FINGERPRINT_OPENERS


# --- template builds are charged to the tests that clone the template -------------

PG = "src/personal_data_warehouse/postgres.py"
ENSURE = "PostgresWarehouse.ensure_pipeline_health_tables"


def _payload(run_dir, worker: str, *, tests: dict, codes: dict) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / f"{worker}.json").write_text(json.dumps({
        "worker": worker, "codes": codes, "opens": {}, "listings": {}, "programs": {}, "import_codes": [],
        "tests": tests}))


def _record(templates: dict[str, str]) -> dict:
    return {"outcome": "passed", "duration": 0.1, "fixtures": [], "file": "tests/test_collation_health.py",
            "pg": True, "templates": templates}


def test_a_template_built_in_an_earlier_run_still_charges_its_build_to_later_cloners(tmp_path):
    db = sqlite3.connect(":memory:")
    db.executescript(SCHEMA)
    key, name = "tests.test_collation_health._provision_pipeline_health", "pdw_tmpl_p_aaaa"
    first, second = "tests/test_collation_health.py::test_built", "tests/test_collation_health.py::test_cloned"
    # Run 1: a worker builds the template inside the first test.
    _payload(tmp_path / "r1", "gw0", tests={first: _record({key: name})},
             codes={f"@template:{key}": [[PG, ENSURE]], f"@test:{first}": []})
    incremental.merge_run(db, tmp_path / "r1", head="h", scope_files=None, full=False, synced_candidates=set())
    # Run 2: the cluster already has it; a test only clones it.
    _payload(tmp_path / "r2", "gw0", tests={second: _record({key: name})}, codes={f"@test:{second}": []})
    incremental.merge_run(db, tmp_path / "r2", head="h", scope_files=None, full=False, synced_candidates=set())
    for nodeid in (first, second):
        assert db.execute("SELECT 1 FROM deps WHERE nodeid = ? AND path = ? AND block = ?",
                          (nodeid, PG, ENSURE)).fetchone(), nodeid
        assert db.execute("SELECT outcome FROM tests WHERE nodeid = ?", (nodeid,)).fetchone() == ("passed",)


def test_a_template_whose_build_was_never_recorded_leaves_its_cloners_unmapped(tmp_path):
    db = sqlite3.connect(":memory:")
    db.executescript(SCHEMA)
    key = "tests.test_collation_health._provision_pipeline_health"
    nodeid = "tests/test_collation_health.py::test_cloned"
    _payload(tmp_path / "r1", "gw0", tests={nodeid: _record({key: "pdw_tmpl_p_aaaa"})},
             codes={f"@template:{key}": [[PG, ENSURE]]})
    incremental.merge_run(db, tmp_path / "r1", head="h", scope_files=None, full=False, synced_candidates=set())
    # The code changed, so the template's name did; this run cloned a copy
    # some other (unrecorded) run built: the stored deps are for the old name.
    _payload(tmp_path / "r2", "gw0", tests={nodeid: _record({key: "pdw_tmpl_p_bbbb"})}, codes={})
    incremental.merge_run(db, tmp_path / "r2", head="h", scope_files=None, full=False, synced_candidates=set())
    assert db.execute("SELECT outcome FROM tests WHERE nodeid = ?", (nodeid,)).fetchone() == ("unmapped",)


def test_the_runner_hands_pytest_the_template_builds_it_has_recorded(tmp_path, monkeypatch):
    db = sqlite3.connect(":memory:")
    db.executescript(SCHEMA)
    db.execute("INSERT INTO template_deps VALUES ('k', 'pdw_tmpl_p_aaaa', 'p', 'b')")
    seen = {}

    def fake_run(command, cwd, env, check):
        seen.update(json.loads(Path(env[incremental.TEMPLATES_ENV]).read_text()))
        return subprocess.CompletedProcess(command, 0)

    import subprocess
    from pathlib import Path

    monkeypatch.setattr(incremental.subprocess, "run", fake_run)
    incremental.run_pytest([], tmp_path / "run", db)
    assert seen == {"k": "pdw_tmpl_p_aaaa"}
    seen.clear()
    # A --full run records every template build afresh.
    incremental.run_pytest([], tmp_path / "run2", db, full=True)
    assert seen == {}


def test_a_template_of_a_helper_defined_inside_a_test_is_that_tests_own_code(monkeypatch, tmp_path):
    from tests import local_test_runtime

    calls = []

    class FakeDatabases:
        def template_name(self, provisioner):
            return "pdw_tmpl_ctor_x" if provisioner is None else "pdw_r1234abcd_gw0_p_local"

        def ensure_constructor_template(self, *, private=False):
            return "pdw_tmpl_ctor_x"

        def template_for(self, provisioner, *, private=False, private_base=None):
            calls.append((provisioner, private, private_base))
            return "built"

    recorder = type("R", (), {})()
    recorder.templates = {}
    contexts = []
    recorder.switch = lambda ctx: contexts.append(ctx) or "@test:x"
    monkeypatch.setattr(local_test_runtime, "DisposableDatabases", FakeDatabases)
    incremental._record_template_builds(recorder)

    def local_provisioner(warehouse):
        return None

    assert FakeDatabases().template_for(local_provisioner) == "built"
    # charged to the test (no template context, no template key), never private
    assert recorder.templates == {incremental.CONSTRUCTOR_TEMPLATE: "pdw_tmpl_ctor_x"}
    assert f"@template:{incremental.template_key(local_provisioner)}" not in contexts
    assert calls[-1][1] is False


@pytest.fixture
def scripts(tmp_path, monkeypatch):
    (tmp_path / "bin").mkdir()
    (tmp_path / "ops").mkdir()
    monkeypatch.setattr(incremental, "ROOT", tmp_path)
    monkeypatch.setattr(incremental, "ROOT_PREFIX", str(tmp_path) + "/")
    return tmp_path


def _shell(root, script: str) -> set[str]:
    return incremental.program_prefixes({("/bin/sh", str(root / script), "cwd=")})


def test_a_shell_script_that_starts_no_python_depends_on_non_python_files_and_bin(scripts):
    (scripts / "bin/_lib.sh").write_text("# runs uv run python only in a comment\nlog() { :; }\n")
    (scripts / "ops/wrapper").write_text('. "$REPO_DIR/bin/_lib.sh"\nsource "$REPO_DIR/.env"\n"$PDW_BIN" ingest\n')
    assert _shell(scripts, "ops/wrapper") == {NON_PYTHON, "bin/", "ops/"}


@pytest.mark.parametrize("lib", ["uv run python -m personal_data_warehouse.x\n", "python3 - <<'PY'\nPY\n",
                                 "exec pytest -q\n", "cat helper.py\n"])
def test_a_shell_script_that_sources_something_starting_python_depends_on_everything(scripts, lib):
    (scripts / "bin/_lib.sh").write_text(lib)
    (scripts / "bin/wrapper").write_text('. "$SCRIPT_DIR/_lib.sh"\n')
    assert _shell(scripts, "bin/wrapper") == {""}


def test_a_shell_script_sourcing_a_file_it_cannot_find_depends_on_everything(scripts):
    (scripts / "bin/wrapper").write_text('. "$SOMEWHERE/elsewhere.sh"\n')
    assert _shell(scripts, "bin/wrapper") == {""}


def test_scripts_outside_the_repository_depend_on_everything(scripts, tmp_path_factory):
    outside = tmp_path_factory.mktemp("elsewhere") / "service.sh"
    outside.write_text("echo hi\n")
    assert incremental.program_prefixes({("/bin/sh", str(outside), "cwd=")}) == {""}
    # and so does an inline script sourcing one
    assert incremental.program_prefixes({("/bin/sh", "-c", f'. "{outside}"\necho', "cwd=")}) == {""}


def test_inline_shell_is_judged_like_a_script(scripts):
    (scripts / "bin/_lib.sh").write_text("log() { :; }\n")
    assert incremental.program_prefixes({("/bin/sh", "-c", '. "$REPO_DIR/bin/_lib.sh"\nlog hi\n', "cwd=")}) == {
        NON_PYTHON, "bin/"}
    assert incremental.program_prefixes({("/bin/sh", "-c", "uv run python -c 1", "cwd=")}) == {""}
    assert incremental.program_prefixes({("/bin/sh", "-c", '. "$NOWHERE/x.sh"', "cwd=")}) == {""}


def _bare_recorder():
    from pathlib import Path

    recorder = object.__new__(incremental.Recorder)
    recorder.programs = incremental.defaultdict(set)
    recorder.opens = incremental.defaultdict(set)
    recorder.listings = incremental.defaultdict(set)
    recorder.ctx = "@test:x"
    recorder._self_file = str(Path(incremental.__file__).resolve())
    return recorder


def test_a_child_process_forked_by_repository_code_depends_on_everything():
    # A multiprocessing pool runs repository code in forked children the
    # in-process recorder never sees (a Luhn mutation was missed this way).
    recorder = _bare_recorder()
    recorder._audit("os.fork", ())
    assert recorder.programs["@test:x"] == {("<fork>", "cwd=")}
    assert incremental.program_prefixes(recorder.programs["@test:x"]) == {""}


def test_a_multiprocessing_start_is_audited_whatever_the_start_method(monkeypatch):
    import multiprocessing
    import sys

    events = []
    real_audit = sys.audit
    monkeypatch.setattr(sys, "audit", lambda event, *args: (events.append(event), real_audit(event, *args)))
    incremental._install_child_process_hook()
    incremental._install_child_process_hook()  # idempotent
    # spawn, not fork: forking a multi-threaded xdist worker can deadlock
    # (os.fork itself is covered by the audit-event test above).
    process = multiprocessing.get_context("spawn").Process(target=int)
    process.start()
    process.join()
    assert events.count(incremental.CHILD_PROCESS_EVENT) == 1
    recorder = _bare_recorder()
    recorder._audit(incremental.CHILD_PROCESS_EVENT, ())
    assert recorder.programs["@test:x"] == {("<fork>", "cwd=")}
