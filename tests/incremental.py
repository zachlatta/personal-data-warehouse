"""Incremental test selection: run only the tests whose inputs changed.

`bin/pytest-fast` runs this module. It keeps a map from every test to the
inputs it used on its last run, and on the next run it hands pytest only the
tests whose inputs changed, as explicit node IDs.

What a test's inputs are, recorded while it runs (the `Recorder` plugin below):

- the Python functions it entered, from `sys.monitoring` PY_START/PY_RESUME
  events. Each event fires once per code object, then is disabled; switching
  to the next test calls `restart_events()`, so every test sees every function
  it enters. (coverage.py's sysmon core cannot do this: its dynamic contexts
  miss a line already seen in an earlier context, coverage 7.18 warning
  `no-sysmon-context`.) Code that ran while a non-function-scoped fixture was
  set up, or while the test's module was collected, counts for every test that
  uses that fixture or lives in that module;
- each function's "block": its body as an AST dump, so comments, blank lines
  and moved code do not count as a change. Everything outside function bodies
  (imports, constants, class bodies, decorators, signatures) is the module's
  `<module>` block, and so is the body of a memoised function or one that sets
  globals, and any function that ran while a repository module was importing
  (module-level SQL builders, registries), or that was called from inside a
  memoised or module-state function (one that fills a module-level dict or
  list). A test depends on the `<module>` block of every repository module it
  imported, entered or reached through a static import;
- the build of every template database it was cloned from. Templates outlive
  runs in the persistent test cluster, so the map stores each template's build
  dependencies under the template's cluster name (a hash of every build
  input). A run whose map lacks that exact name builds its own copy inside the
  recorder; a test cloned from a build the map never saw is marked
  `unmapped` and selected again;
- the repository files it opened (an audit hook), the directories it listed,
  and the programs it ran (see the rules below);

A run selects every test with a changed input, every test that failed last
time, and every test file that is new or whose `<module>` block changed.
Anything the map cannot judge forces a full run: no map yet, a change to
pytest configuration, the lock file, any conftest.py, the warehouse catalog,
local_test_runtime.py, this module, `.env`, the test environment, a path the
map has never seen (a new file other than a test file: an existence check is
not a read), or any code or file the session used outside a test (startup,
collection hooks). Programs: `go` and a compiled Go test binary depend on
every non-Python path; a shell running a repository script on every
non-Python path and bin/ (the whole tree if it or anything it sources starts
Python or cannot be resolved); git, uv, docker build and any child Python on
the whole tree, and so does a forked or multiprocessing child (its code runs
where the recorder cannot see it). When in doubt it selects.

The full suite stays the gate before landing and in CI: `bin/pytest-fast
--full` runs everything and rebuilds the map.
"""

from __future__ import annotations

import ast
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import uuid
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ROOT_PREFIX = str(ROOT) + os.sep
STATE_DIR = ROOT / ".pytest_cache" / "pdw-fast"
DB_PATH = STATE_DIR / "map.sqlite"
RUN_DIR_ENV = "PDW_FAST_RUN_DIR"
SCHEMA_VERSION = "2"

# A change to any of these files makes the map untrustworthy: full run.
INFRA_FILES = (
    "pyproject.toml",
    "uv.lock",
    ".python-version",
    ".env",
    "tests/__init__.py",
    "tests/conftest.py",
    "tests/local_test_runtime.py",
    "tests/incremental.py",
    "bin/pytest-fast",
)
# Paths whose change always forces a full run, wherever they appear: pytest
# loads every conftest.py at startup, and the catalog decides every schema,
# template and generated Go file.
FULL_RUN_NAMES = ("conftest.py",)
FULL_RUN_PATHS = ("src/personal_data_warehouse/warehouse_catalog.json",)
TEMPLATES_ENV = "PDW_FAST_TEMPLATES"
# Functions that read files only to fingerprint them for a cache key.
FINGERPRINT_OPENERS = frozenset({"tests/local_test_runtime.py::_hash_file"})
CONSTRUCTOR_TEMPLATE = "@constructor"
# Environment that changes what tests do. PATH is left out on purpose: it
# differs between shells; the programs tests run are pinned by INFRA_PROGRAMS.
INFRA_ENV_PREFIXES = ("PDW_", "POSTGRES_", "CI", "GITHUB_ACTIONS", "PYTEST_")
INFRA_PROGRAMS = ("go", "git", "docker", "java", "javac", "bash", "sh", "zsh")
# Paths never treated as inputs: our own state, caches, the virtualenv.
IGNORED_PREFIXES = (".git/", ".venv/", ".pytest_cache/", ".ruff_cache/", ".factory-scratch/")

MODULE = "<module>"
WHOLE = "*"
LISTING = "@ls"
NON_PYTHON = "~non-python"
FILE_PREFIX = "~file:"
CACHE_DECORATORS = {"cache", "lru_cache", "cached_property", "cache_resource", "cached"}

# Selections up to this many tests, with this much recorded time, run in one
# process: -n 0 skips xdist's worker start and the busy-CPU sample.
SERIAL_MAX_TESTS = 40
SERIAL_MAX_SECONDS = 4.0


def rel(path: str) -> str | None:
    """Repository-relative path of an absolute path inside the checkout, or None."""
    if not path.startswith(ROOT_PREFIX):
        return None
    relative = path[len(ROOT_PREFIX):]
    if relative.startswith(IGNORED_PREFIXES):
        return None
    return relative


def sha(data: bytes | str) -> str:
    if isinstance(data, str):
        data = data.encode()
    return hashlib.blake2b(data, digest_size=12).hexdigest()


# --- Python source: blocks and imports ------------------------------------------


class ParsedFile:
    """A Python file split into function-body blocks plus its `<module>` block."""

    def __init__(self, relpath: str, source: str) -> None:
        self.relpath = relpath
        self.blocks: dict[str, str] = {}
        # block -> modules its statements import (function-level imports stay
        # with their function; module-level ones belong to <module>)
        self.imports: dict[str, set[str]] = defaultdict(set)
        self.package = _package_of(relpath)
        # qualnames whose body is folded into <module> (memoised, global-
        # setting, or filling a module-level container): what they compute
        # serves every later caller, so their callees are module state too.
        self.shared: set[str] = set()
        try:
            tree = ast.parse(source)
        except SyntaxError:
            self.blocks[MODULE] = "syntax-error:" + sha(source)
            return
        self._module_names = _module_level_names(tree)
        self._visit_body(tree.body, prefix="", owner=MODULE)
        self.blocks[MODULE] = sha(ast.dump(tree))

    def _visit_body(self, body: list[ast.stmt], *, prefix: str, owner: str) -> None:
        for statement in body:
            self._visit(statement, prefix=prefix, owner=owner)

    def _visit(self, node: ast.AST, *, prefix: str, owner: str) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            self._visit_function(node, prefix=prefix, owner=owner)
            return
        if isinstance(node, ast.ClassDef):
            for child in node.decorator_list + node.bases + [k.value for k in node.keywords]:
                self._visit(child, prefix=prefix, owner=owner)
            self._visit_body(node.body, prefix=f"{prefix}{node.name}.", owner=owner)
            return
        if isinstance(node, ast.If) and _is_type_checking(node.test):
            self._visit_body(node.orelse, prefix=prefix, owner=owner)
            return
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            self.imports[owner].update(self._modules_of(node))
            return
        for child in ast.iter_child_nodes(node):
            self._visit(child, prefix=prefix, owner=owner)

    def _visit_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef, *, prefix: str, owner: str) -> None:
        # Decorators, defaults and annotations run when the def runs: they
        # belong to the enclosing block, like the def line itself.
        for child in node.decorator_list:
            self._visit(child, prefix=prefix, owner=owner)
        self._visit(node.args, prefix=prefix, owner=owner)
        if node.returns is not None:
            self._visit(node.returns, prefix=prefix, owner=owner)
        qualname = f"{prefix}{node.name}"
        # A memoised function or one that sets module globals runs once and
        # serves every later caller: its body is part of the enclosing block,
        # so a change to it selects everyone who depends on that block.
        if _is_shared(node, getattr(self, "_module_names", frozenset())):
            self.shared.add(qualname)
            self._visit_body(node.body, prefix=f"{qualname}.<locals>.", owner=owner)
            return
        key = qualname
        n = 1
        while key in self.blocks:
            n += 1
            key = f"{qualname}#{n}"
        self.blocks[key] = ""  # reserve before nested blocks take later keys
        self._visit_body(node.body, prefix=f"{qualname}.<locals>.", owner=key)
        self.blocks[key] = sha(ast.dump(ast.Module(body=node.body, type_ignores=[])))
        node.body = []  # the enclosing block sees only the header

    def _modules_of(self, node: ast.Import | ast.ImportFrom) -> set[str]:
        if isinstance(node, ast.Import):
            return {alias.name for alias in node.names}
        base = node.module or ""
        if node.level:
            parts = self.package.split(".") if self.package else []
            if node.level > 1:
                parts = parts[: len(parts) - (node.level - 1)]
            base = ".".join([*parts, base] if base else parts)
        names = {base} if base else set()
        names.update(f"{base}.{alias.name}" if base else alias.name for alias in node.names if alias.name != "*")
        return names

    def block_for(self, qualname: str) -> list[str]:
        """Blocks a code object's qualname runs in (all of them for redefinitions)."""
        parts = qualname.split(".")
        while parts:
            while parts and (parts[-1].startswith("<") and parts[-1] != "<module>"):
                parts.pop()
            name = ".".join(parts)
            if name in self.blocks and name != MODULE:
                found = [name]
                n = 2
                while f"{name}#{n}" in self.blocks:
                    found.append(f"{name}#{n}")
                    n += 1
                return found
            if parts:
                parts.pop()
        return [MODULE]


class StoredFile(ParsedFile):
    """A file's blocks and imports as the map last saw them (no parse)."""

    def __init__(self, relpath: str, blocks: dict[str, str], imports: dict[str, set[str]]) -> None:
        self.relpath = relpath
        self.blocks = blocks
        self.imports = imports
        self.package = _package_of(relpath)
        self.shared = set()


def _is_type_checking(test: ast.expr) -> bool:
    return (isinstance(test, ast.Name) and test.id == "TYPE_CHECKING") or (
        isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"
    )


_MUTATORS = frozenset({"append", "add", "update", "setdefault", "extend", "insert", "pop", "popitem",
                       "remove", "discard", "clear", "__setitem__", "appendleft"})


def _module_level_names(tree: ast.Module) -> frozenset[str]:
    names: set[str] = set()
    for statement in tree.body:
        targets: list[ast.expr] = []
        if isinstance(statement, ast.Assign):
            targets = statement.targets
        elif isinstance(statement, (ast.AnnAssign, ast.AugAssign)):
            targets = [statement.target]
        for target in targets:
            for node in ast.walk(target):
                if isinstance(node, ast.Name):
                    names.add(node.id)
    return frozenset(names)


def _is_shared(node: ast.FunctionDef | ast.AsyncFunctionDef, module_names: frozenset[str] = frozenset()) -> bool:
    """Whether a function's effect outlives the call that made it: memoised,
    setting a global, or filling a module-level container (a cache dict, a
    registry list). Such a body is module state for every later caller."""
    for decorator in node.decorator_list:
        target = decorator.func if isinstance(decorator, ast.Call) else decorator
        name = target.attr if isinstance(target, ast.Attribute) else getattr(target, "id", "")
        if name in CACHE_DECORATORS:
            return True
    body = ast.Module(body=node.body, type_ignores=[])
    local: set[str] = {a.arg for a in ast.walk(node.args) if isinstance(a, ast.arg)}
    for child in ast.walk(body):
        if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Store):
            local.add(child.id)
    for child in ast.walk(body):
        if isinstance(child, ast.Global):
            return True
        container = None
        if isinstance(child, (ast.Subscript, ast.Attribute)) and isinstance(child.ctx, (ast.Store, ast.Del)):
            container = child.value
        elif (isinstance(child, ast.Call) and isinstance(child.func, ast.Attribute)
              and child.func.attr in _MUTATORS):
            container = child.func.value
        if isinstance(container, ast.Name) and container.id in module_names and container.id not in local:
            return True
    return False


def _package_of(relpath: str) -> str:
    module = module_name(relpath) or ""
    if relpath.endswith("__init__.py"):
        return module
    return module.rpartition(".")[0]


def module_name(relpath: str) -> str | None:
    if not relpath.endswith(".py"):
        return None
    path = relpath[:-3]
    if path.startswith("src/"):
        path = path[4:]
    if path.endswith("/__init__"):
        path = path[: -len("/__init__")]
    return path.replace("/", ".")


_LOCAL_TOP_LEVEL = {
    p.name.removesuffix(".py")
    for parent in (ROOT, ROOT / "src")
    if parent.is_dir()
    for p in parent.iterdir()
    if p.suffix == ".py" or (p / "__init__.py").is_file()
}
_MODULE_PATHS: dict[str, str | None] = {}


def module_path(name: str) -> str | None:
    """Repository file for a module name, or None for third-party modules."""
    if name not in _MODULE_PATHS:
        _MODULE_PATHS[name] = _find_module_path(name)
    return _MODULE_PATHS[name]


def _find_module_path(name: str) -> str | None:
    if name.split(".", 1)[0] not in _LOCAL_TOP_LEVEL:
        return None
    base = name.replace(".", "/")
    for candidate in (f"src/{base}.py", f"src/{base}/__init__.py", f"{base}.py", f"{base}/__init__.py"):
        if (ROOT / candidate).is_file():
            return candidate
    return None


# --- recording: the pytest plugin --------------------------------------------------

_SHARED_BY_FILE: dict[str, frozenset[str]] = {}


def _runtime_shared_names(filename: str) -> frozenset[str]:
    """Qualnames of the module-state functions in a repository file (parsed once)."""
    found = _SHARED_BY_FILE.get(filename)
    if found is None:
        try:
            found = frozenset(ParsedFile(filename, Path(filename).read_text()).shared)
        except (OSError, UnicodeDecodeError):
            found = frozenset()
        _SHARED_BY_FILE[filename] = found
    return found



class Recorder:
    """Per-process recorder of what each test (and the session around it) used."""

    TOOL_ID = 4

    def __init__(self, out_dir: Path) -> None:
        self.out_dir = out_dir
        self.codes: dict[str, set[tuple[str, str]]] = defaultdict(set)
        self.opens: dict[str, set[tuple[str, str, str]]] = defaultdict(set)
        self.listings: dict[str, set[str]] = defaultdict(set)
        self.programs: dict[str, set[tuple[str, ...]]] = defaultdict(set)
        self.tests: dict[str, dict] = {}
        self.fixture_ctx: dict[int, str] = {}
        self.import_codes: set[tuple[str, str]] = set()
        # per test: template key -> the cluster template name it resolved to
        self.templates: dict[str, str] = {}
        self.ctx = "@global"
        self._codes = self.codes[self.ctx]
        self._self_file = str(Path(__file__).resolve())
        monitoring = sys.monitoring
        if monitoring.get_tool(self.TOOL_ID) is not None:
            raise RuntimeError(f"sys.monitoring tool id {self.TOOL_ID} is taken")
        monitoring.use_tool_id(self.TOOL_ID, "pdw-fast")
        disable = monitoring.DISABLE
        recorder = self
        self_file = self._self_file
        venv = ROOT_PREFIX + ".venv" + os.sep

        getframe = sys._getframe
        import_codes = self.import_codes
        shared_names = _runtime_shared_names

        def on_code(code, offset):  # noqa: ARG001 - sys.monitoring signature
            filename = code.co_filename
            if filename.startswith(ROOT_PREFIX) and filename != self_file and not filename.startswith(venv):
                key = (filename, code.co_qualname)
                recorder._codes.add(key)
                if code.co_name != "<module>" and key not in import_codes:
                    # Code that runs while a repository module is importing
                    # computes that module's state (SQL strings, registries)
                    # for every later importer, not just this test.
                    frame = getframe(1).f_back
                    while frame is not None:
                        outer = frame.f_code
                        outer_file = outer.co_filename
                        if outer_file.startswith(ROOT_PREFIX) and not outer_file.startswith(venv) and (
                            outer.co_name == "<module>" or outer.co_qualname in shared_names(outer_file)
                        ):
                            # Called while a module imports, or from inside a
                            # memoised / module-state function: its result is
                            # kept for later callers, not just this test.
                            import_codes.add(key)
                            break
                        frame = frame.f_back
            return disable

        events = monitoring.events
        monitoring.register_callback(self.TOOL_ID, events.PY_START, on_code)
        monitoring.register_callback(self.TOOL_ID, events.PY_RESUME, on_code)
        monitoring.set_events(self.TOOL_ID, events.PY_START | events.PY_RESUME)
        sys.addaudithook(self._audit)

    def switch(self, ctx: str) -> str:
        previous = self.ctx
        self.ctx = ctx
        self._codes = self.codes[ctx]
        sys.monitoring.restart_events()
        return previous

    # audit events --------------------------------------------------------------

    def _audit(self, event: str, args: tuple) -> None:
        if event == "open":
            path = args[0]
            if isinstance(path, int) or path is None:
                return
            self._record_open(os.fsdecode(path))
        elif event == "sqlite3.connect":
            # sqlite opens its file in C, past the open hook.
            database = args[0] if args else None
            if isinstance(database, (str, bytes, os.PathLike)) and os.fsdecode(database) not in ("", ":memory:"):
                self._record_open(os.fsdecode(database))
        elif event in ("os.listdir", "os.scandir"):
            path = args[0] if args else "."
            if isinstance(path, int):
                return
            absolute = os.path.abspath(os.fsdecode(path if path is not None else "."))
            relative = rel(absolute)
            if (relative is not None or absolute == str(ROOT)) and self._repo_caller():
                self.listings[self.ctx].add(relative or ".")
        elif event == "glob.glob":
            relative = rel(os.path.abspath(os.fsdecode(args[0])))
            if relative is not None and self._repo_caller():
                self.listings[self.ctx].add(relative.split("*", 1)[0].rsplit("/", 1)[0] or ".")
        elif event in ("os.fork", "os.forkpty", CHILD_PROCESS_EVENT):
            # A forked or multiprocessing child runs repository code this
            # recorder never sees: like a child Python, it can use anything.
            if self._repo_caller(imports_count=True):
                self.programs[self.ctx].add(("<fork>", "cwd="))
        elif event in ("subprocess.Popen", "os.system", "os.posix_spawn", "os.exec"):
            # Only programs repository code started: not xdist's own workers.
            if not self._repo_caller(imports_count=True):
                return
            if event == "subprocess.Popen":
                self._record_program(args[0], args[1], args[2])
            elif event == "os.system":
                self.programs[self.ctx].add(("<shell>", os.fsdecode(args[0])[:200], "cwd="))
            else:
                self._record_program(args[0], args[1], None)

    def _repo_caller(self, *, imports_count: bool = False) -> bool:
        # pytest's own directory walks (rootdir, conftest discovery) and
        # importlib resolving a module are not test inputs: a listing counts
        # only when repository code asked for it.
        frame = sys._getframe(2)  # 0 is this method, 1 is _audit
        while frame is not None:
            filename = frame.f_code.co_filename
            if filename.startswith("<frozen importlib") and not imports_count:
                return False
            if filename != self._self_file and rel(filename) is not None:
                return True
            frame = frame.f_back
        return False

    def _record_open(self, path: str) -> None:
        relative = rel(os.path.abspath(path))
        if relative is None:
            return
        kind = "read"
        opener = ""
        frame = sys._getframe(2)
        while frame is not None:
            filename = frame.f_code.co_filename
            if filename.startswith("<frozen importlib"):
                kind = "import"
            elif filename != self._self_file and rel(filename) is not None:
                opener = f"{rel(filename)}::{frame.f_code.co_qualname}"
                break
            frame = frame.f_back
        if opener in FINGERPRINT_OPENERS:
            # Hashing a file to name a cache entry is not using it: the
            # template names it yields are tracked by name (see
            # _record_template_builds), and a stale entry is never reused.
            return
        if "__pycache__" in relative:
            # importlib reading a bytecode cache: the import of the .py beside it
            directory, _, name = relative.rpartition("/__pycache__/")
            stem = name.split(".", 1)[0]
            relative = f"{directory}/{stem}.py" if directory else f"{stem}.py"
            kind = "import"
        self.opens[self.ctx].add((relative, kind, opener))

    def _record_program(self, executable, argv, cwd) -> None:
        if isinstance(argv, (str, bytes)):
            argv = [argv]
        parts = [os.fsdecode(a) for a in (argv or [])]
        program = os.fsdecode(executable) if executable else (parts[0] if parts else "")
        self.programs[self.ctx].add((program, *parts[1:20], f"cwd={os.fsdecode(cwd) if cwd else ''}"))

    # pytest hooks (wrapped with pytest.hookimpl in _install_plugin_hooks) ---------

    def pytest_make_collect_report(self, collector):
        import pytest

        if not isinstance(collector, (pytest.Module, pytest.Class)):
            return (yield)
        relative = rel(str(collector.path)) or str(collector.path)
        previous = self.switch(f"@collect:{relative}")
        try:
            return (yield)
        finally:
            self.switch(previous)

    def pytest_runtest_protocol(self, item, nextitem):  # noqa: ARG002
        self.templates = {}
        self.switch(f"@test:{item.nodeid}")
        try:
            return (yield)
        finally:
            record_templates = dict(sorted(self.templates.items()))
            fixtures = set()
            info = getattr(item, "_fixtureinfo", None)
            for defs in (info.name2fixturedefs.values() if info else ()):
                for fixturedef in defs:
                    key = self.fixture_ctx.get(id(fixturedef))
                    if key:
                        fixtures.add(key)
            record = self.tests.setdefault(item.nodeid, {"outcome": "passed", "duration": 0.0})
            record["fixtures"] = sorted(fixtures)
            record["file"] = rel(str(item.path)) or str(item.path)
            record["pg"] = item.get_closest_marker("local_integration") is not None
            record["templates"] = record_templates
            self.switch("@global")

    def pytest_fixture_setup(self, fixturedef, request):  # noqa: ARG002
        if fixturedef.scope == "function":
            return (yield)
        key = f"@fixture:{fixturedef.baseid}::{fixturedef.argname}::{fixturedef.scope}"
        self.fixture_ctx[id(fixturedef)] = key
        previous = self.switch(key)
        try:
            return (yield)
        finally:
            self.switch(previous)

    def pytest_runtest_logreport(self, report) -> None:
        record = self.tests.setdefault(report.nodeid, {"outcome": "passed", "duration": 0.0})
        record["duration"] = record.get("duration", 0.0) + float(report.duration)
        if report.failed:
            record["outcome"] = "failed"
        elif report.skipped and record["outcome"] != "failed":
            record["outcome"] = "skipped"
            longrepr = report.longrepr
            record["skip_reason"] = str(longrepr[2] if isinstance(longrepr, tuple) else longrepr)[:300]

    def pytest_sessionfinish(self, session) -> None:  # noqa: ARG002
        self.switch("@end")
        sys.monitoring.set_events(self.TOOL_ID, 0)
        worker = os.environ.get("PYTEST_XDIST_WORKER", "main")
        payload = {
            "worker": worker,
            "codes": {ctx: sorted({(rel(f) or f, q) for f, q in codes}) for ctx, codes in self.codes.items()},
            "opens": {ctx: sorted(v) for ctx, v in self.opens.items()},
            "listings": {ctx: sorted(v) for ctx, v in self.listings.items()},
            "programs": {ctx: sorted(v) for ctx, v in self.programs.items()},
            "import_codes": sorted({(rel(f) or f, q) for f, q in self.import_codes}),
            "tests": self.tests,
        }
        self.out_dir.mkdir(parents=True, exist_ok=True)
        (self.out_dir / f"{worker}.json").write_text(json.dumps(payload))


CHILD_PROCESS_EVENT = "pdw_fast.child_process"


def _install_child_process_hook() -> None:
    """Audit every multiprocessing start: spawn and forkserver children are
    started without an os.fork or subprocess audit event in this process."""
    import multiprocessing.process

    base = multiprocessing.process.BaseProcess
    if getattr(base.start, "_pdw_fast", False):
        return
    original = base.start

    def start(self):
        sys.audit(CHILD_PROCESS_EVENT)
        return original(self)

    start._pdw_fast = True
    base.start = start


def _install_plugin_hooks() -> None:
    import pytest

    wrap = pytest.hookimpl(wrapper=True)
    Recorder.pytest_make_collect_report = wrap(Recorder.pytest_make_collect_report)
    Recorder.pytest_runtest_protocol = wrap(Recorder.pytest_runtest_protocol)
    Recorder.pytest_fixture_setup = wrap(Recorder.pytest_fixture_setup)


_RECORDER: Recorder | None = None
if os.environ.get(RUN_DIR_ENV) and "pytest" in sys.modules:
    # Imported as a plugin (`-p tests.incremental`) before conftest.py, so the
    # session's own startup code is recorded too.
    _install_plugin_hooks()
    _install_child_process_hook()
    _RECORDER = Recorder(Path(os.environ[RUN_DIR_ENV]))


def pytest_configure(config) -> None:
    if _RECORDER is not None:
        config.pluginmanager.register(_RECORDER, "pdw-fast-recorder")
        _record_template_builds(_RECORDER)


def template_key(provisioner) -> str:
    if provisioner is None:
        return CONSTRUCTOR_TEMPLATE
    target = getattr(provisioner, "__wrapped__", provisioner)
    return f"{getattr(target, '__module__', '')}.{getattr(target, '__qualname__', '')}"


def _known_templates() -> dict[str, str]:
    path = os.environ.get(TEMPLATES_ENV, "")
    try:
        return json.loads(Path(path).read_text()) if path else {}
    except (OSError, ValueError):
        return {}


def _record_template_builds(recorder: Recorder) -> None:
    """Charge a template's build code to every test that clones it.

    A template is built once (per cluster, which outlives runs) and later
    tests only clone it, so its build code runs in no test. The map keeps each
    template's build dependencies under the template's cluster name, which
    hashes every input of the build. When the map holds the deps for exactly
    that name they are reused; otherwise this run builds its own copy, inside
    the recorder, and the map learns them."""
    from tests import local_test_runtime

    databases = local_test_runtime.DisposableDatabases
    original = databases.template_for
    if getattr(original, "_pdw_fast", False):
        return
    known = _known_templates()

    def build_in(key: str, call):
        previous = recorder.switch(f"@template:{key}")
        try:
            return call()
        finally:
            recorder.switch(previous)

    def template_for(self, provisioner, **kwargs):
        ctor_name = self.template_name(None)
        recorder.templates[CONSTRUCTOR_TEMPLATE] = ctor_name
        ctor_private = known.get(CONSTRUCTOR_TEMPLATE) != ctor_name
        build_in(CONSTRUCTOR_TEMPLATE, lambda: self.ensure_constructor_template(private=ctor_private))
        if provisioner is None:
            return self.ensure_constructor_template(private=ctor_private)
        key = template_key(provisioner)
        name = self.template_name(provisioner)
        if not name.startswith(local_test_runtime.TEMPLATE_PREFIX):
            # A helper defined inside a test gets a template of its own,
            # built fresh in this process: its build is the test's own code.
            return original(self, provisioner, private_base=ctor_private)
        recorder.templates[key] = name
        private = known.get(key) != name
        return build_in(key, lambda: original(self, provisioner, private=private, private_base=ctor_private))

    template_for._pdw_fast = True
    databases.template_for = template_for


# --- the map ---------------------------------------------------------------------


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS tests (nodeid TEXT PRIMARY KEY, file TEXT, outcome TEXT, pg INTEGER, duration REAL);
CREATE TABLE IF NOT EXISTS deps (nodeid TEXT, path TEXT, block TEXT);
CREATE INDEX IF NOT EXISTS deps_by_input ON deps (path, block);
CREATE INDEX IF NOT EXISTS deps_by_test ON deps (nodeid);
CREATE TABLE IF NOT EXISTS globs (nodeid TEXT, prefix TEXT);
CREATE TABLE IF NOT EXISTS blocks (path TEXT, block TEXT, hash TEXT, PRIMARY KEY (path, block));
CREATE TABLE IF NOT EXISTS imports (path TEXT, block TEXT, target TEXT);
CREATE INDEX IF NOT EXISTS imports_by_path ON imports (path);
CREATE TABLE IF NOT EXISTS files (path TEXT PRIMARY KEY, hash TEXT, always INTEGER);
CREATE TABLE IF NOT EXISTS listings (dir TEXT PRIMARY KEY, hash TEXT);
CREATE TABLE IF NOT EXISTS shared (data TEXT, opener TEXT);
CREATE INDEX IF NOT EXISTS shared_by_data ON shared (data);
CREATE TABLE IF NOT EXISTS import_blocks (path TEXT, block TEXT, PRIMARY KEY (path, block));
CREATE TABLE IF NOT EXISTS infra (path TEXT, block TEXT);
CREATE TABLE IF NOT EXISTS known (path TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS template_deps (template TEXT, name TEXT, path TEXT, block TEXT);
CREATE INDEX IF NOT EXISTS template_deps_by_template ON template_deps (template);
CREATE INDEX IF NOT EXISTS infra_by_path ON infra (path);
"""


def connect() -> sqlite3.Connection:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(DB_PATH)
    db.executescript(SCHEMA)
    return db


def meta(db: sqlite3.Connection, key: str) -> str | None:
    row = db.execute("SELECT v FROM meta WHERE k = ?", (key,)).fetchone()
    return row[0] if row else None


def set_meta(db: sqlite3.Connection, key: str, value: str) -> None:
    db.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)", (key, value))


def file_hash(relpath: str) -> str:
    try:
        return sha((ROOT / relpath).read_bytes())
    except FileNotFoundError:
        return "absent"
    except (IsADirectoryError, PermissionError, NotADirectoryError):
        return "dir"


def listing_hash(relpath: str) -> str:
    try:
        return sha("\0".join(sorted(os.listdir(ROOT / relpath))))
    except (FileNotFoundError, NotADirectoryError):
        return "absent"


def infra_fingerprint() -> str:
    import shutil

    parts = [SCHEMA_VERSION, sys.version, sys.executable]
    parts += [f"{name}={file_hash(name)}" for name in INFRA_FILES]
    parts += sorted(f"{k}={v}" for k, v in os.environ.items() if k.startswith(INFRA_ENV_PREFIXES) and k != RUN_DIR_ENV)
    parts += [f"{p}={shutil.which(p)}" for p in INFRA_PROGRAMS]
    return sha("\n".join(parts))


_PARSED: dict[str, ParsedFile | None] = {}
# During an incremental merge, files that did not change are read back from
# the map instead of parsed again (postgres.py alone is ~0.1 s to parse).
_STORED: dict[str, object] = {"db": None, "fresh": set()}


def parsed(relpath: str) -> ParsedFile | None:
    db = _STORED["db"]
    if relpath not in _PARSED and db is not None and relpath not in _STORED["fresh"]:
        blocks = dict(db.execute("SELECT block, hash FROM blocks WHERE path = ?", (relpath,)).fetchall())
        if blocks:
            imports: dict[str, set[str]] = defaultdict(set)
            for block, target in db.execute("SELECT block, target FROM imports WHERE path = ?", (relpath,)):
                imports[block].add(target)
            _PARSED[relpath] = StoredFile(relpath, blocks, imports)
    if relpath not in _PARSED:
        try:
            source = (ROOT / relpath).read_text()
        except (FileNotFoundError, UnicodeDecodeError, IsADirectoryError, NotADirectoryError):
            _PARSED[relpath] = None
        else:
            _PARSED[relpath] = ParsedFile(relpath, source)
    return _PARSED[relpath]


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout


def dirty_paths() -> set[str]:
    out = git("status", "--porcelain=v1", "-z", "--untracked-files=all")
    paths: set[str] = set()
    entries = out.split("\0")
    i = 0
    while i < len(entries):
        entry = entries[i]
        i += 1
        if len(entry) < 4:
            continue
        status, path = entry[:2], entry[3:]
        paths.add(path)
        if "R" in status or "C" in status:
            paths.add(entries[i])
            i += 1
    return {p for p in paths if not p.startswith(IGNORED_PREFIXES)}


def candidate_paths(db: sqlite3.Connection) -> tuple[str, set[str]]:
    """Paths that may differ from the map's last synced state."""
    head = git("rev-parse", "HEAD").strip()
    candidates = dirty_paths()
    candidates.update(json.loads(meta(db, "dirty") or "[]"))
    synced_head = meta(db, "head")
    if synced_head and synced_head != head:
        try:
            candidates.update(p for p in git("diff", "--name-only", "-z", synced_head, head).split("\0") if p)
        except subprocess.CalledProcessError:
            candidates.add("<unknown-history>")
    candidates.update(row[0] for row in db.execute("SELECT path FROM files WHERE always = 1"))
    return head, candidates


# --- what programs depend on ------------------------------------------------------------

_GO_PY_READS: list[str] = []


def go_python_reads() -> list[str]:
    """Python files that Go sources name by a relative path (e.g. os.ReadFile)."""
    if not _GO_PY_READS:
        pattern = re.compile(r'"([^"\\]*/[^"\\]*\.py)"')
        found = {"<none>"}
        for go_file in (ROOT / "app").rglob("*.go"):
            text = go_file.read_text(errors="replace")
            if '.py"' not in text:
                continue
            for literal in pattern.findall(text):
                target = rel(os.path.abspath(os.path.join(go_file.parent, literal)))
                if target and (ROOT / target).is_file():
                    found.add(target)
        _GO_PY_READS.extend(sorted(found))
    return [p for p in _GO_PY_READS if p != "<none>"]


def glob_matches(prefix: str, path: str) -> bool:
    if prefix == NON_PYTHON:
        return not path.endswith(".py")
    if prefix.startswith(FILE_PREFIX):
        return path == prefix[len(FILE_PREFIX):]
    return path.startswith(prefix)


SHELLS = ("sh", "bash", "zsh", "dash")
# Programs a shell script can start that read Python sources or the whole tree.
_STARTS_PYTHON = re.compile(r"python|\buv\b|pytest|-m\s+personal_data_warehouse|\.py\b|\bgit\b|\bdocker\b|"
                            r"\bmake\b|\beval\b")


def _shell_script(argv: list[str], cwd: str) -> tuple[str, str] | None:
    """What a shell was asked to run: ("file", repo path) or ("inline", text),
    or None (stdin, or a script outside the repository)."""
    for index, arg in enumerate(argv):
        if arg == "-c":
            return ("inline", argv[index + 1]) if index + 1 < len(argv) else None
        if arg.startswith("-"):
            continue
        absolute = os.path.abspath(os.path.join(cwd or str(ROOT), arg))
        relative = rel(absolute)
        return ("file", relative) if relative is not None and os.path.isfile(absolute) else None
    return None


_SOURCE_LINE = re.compile(r"^\s*(?:\.|source)\s+(\S+)")


def _shell_runs_python(kind: str, target: str) -> bool:
    """Whether a script (or inline text) or anything it sources starts Python
    (comments aside). Conservative: any mention counts, and so does a sourced
    file that cannot be resolved to a repository file (in its own directory or
    bin/, or by absolute path). A sourced .env is data, not code."""
    todo: list[tuple[Path | None, str | None]] = [(ROOT / target, None) if kind == "file" else (None, target)]
    seen: set[Path] = set()
    while todo:
        path, text = todo.pop()
        if path is not None:
            if path in seen:
                continue
            seen.add(path)
            try:
                text = path.read_text(errors="replace")
            except OSError:
                return True
        lines = [line for line in (text or "").splitlines() if not line.lstrip().startswith("#")]
        if _STARTS_PYTHON.search("\n".join(lines)):
            return True
        base = path.parent if path is not None else ROOT
        for line in lines:
            match = _SOURCE_LINE.match(line)
            if match is None:
                continue
            raw = match.group(1).strip("\"'")
            name = raw.rsplit("/", 1)[-1]
            if name == ".env":
                continue
            found = []
            if raw.startswith("/") and "$" not in raw:
                if rel(os.path.abspath(raw)) is None or not os.path.isfile(raw):
                    return True  # outside the repository, or missing
                found = [Path(raw)]
            else:
                found = [d / name for d in (base, ROOT / "bin") if (d / name).is_file()]
            if not found:
                return True
            todo.extend((candidate, None) for candidate in found)
    return False


def program_prefixes(programs: set[tuple[str, ...]]) -> set[str]:
    prefixes: set[str] = set()
    for program, *rest in programs:
        name = os.path.basename(program)
        cwd = rest[-1][4:] if rest and rest[-1].startswith("cwd=") else ""
        argv = rest[:-1] if rest and rest[-1].startswith("cwd=") else rest
        cached_go = program.startswith(str(ROOT / ".pytest_cache" / "pdw-go-bins")) or (
            ".pytest_cache/pdw-go-bins/" in program)
        if name == "go" or name.startswith("go1") or cached_go:
            # A compiled Go test binary (tests/go_test_runner.py) is the whole
            # app/ tree and its embeds, like `go` itself.
            # Go tests read fixtures, workflows and the catalog outside app/,
            # and a few name a Python file: every non-.py path, plus those.
            prefixes.add(NON_PYTHON)
            prefixes.update(FILE_PREFIX + path for path in go_python_reads())
        elif name == "docker" and not {"build", "buildx", "compose", "cp"} & set(argv):
            # docker run/inspect/port/exec/rm (the test Postgres): only the
            # repository paths it is handed, like any other program.
            for candidate in argv:
                for piece in str(candidate).split(":"):
                    absolute = os.path.abspath(os.path.join(cwd or str(ROOT), piece)) if piece else ""
                    relative = rel(absolute) if absolute and os.path.exists(absolute) else None
                    if relative:
                        prefixes.add(relative.rstrip("/") + "/" if os.path.isdir(absolute) else FILE_PREFIX + relative)
        elif name in SHELLS and (script := _shell_script(argv, cwd)) is not None:
            # A shell running a repository script (or inline text) reads
            # non-Python files (its libraries, config, fixtures) and runs
            # programs; only one that starts Python can depend on Python sources.
            kind, target = script
            if _shell_runs_python(kind, target):
                prefixes.add("")
            else:
                prefixes.add(NON_PYTHON)
                prefixes.add("bin/")
                if kind == "file" and "/" in target:
                    prefixes.add(target.rsplit("/", 1)[0] + "/")
        elif name in ("git", "docker", "<shell>", "<fork>", "sudo", "uv", "make", "env", *SHELLS) or (
            name.startswith("python") or program == sys.executable
            or program.startswith(str(ROOT / ".venv")) or "/.venv/" in program
        ):
            # (a .venv console script is a child interpreter too)
            # git reads the index and the tree; a child interpreter imports and
            # reads what it likes: everything.
            prefixes.add("")
        else:
            # A repository script, or a program given repository paths: its
            # directory may hold what it sources or reads.
            touched = False
            for candidate in (program, *argv):
                absolute = os.path.abspath(os.path.join(cwd or str(ROOT), candidate)) if candidate else ""
                relative = rel(absolute) if absolute and os.path.exists(absolute) else None
                if relative:
                    prefixes.add(relative.rsplit("/", 1)[0] + "/" if "/" in relative else "")
                    touched = True
            cwd_rel = rel(os.path.abspath(cwd)) if cwd else None
            if cwd_rel is not None and not touched:
                prefixes.add(cwd_rel + "/")
    return prefixes


# --- building the map from a run's recordings ----------------------------------------


def closure(seed_files: set[str], seed_blocks: set[tuple[str, str]]) -> set[str]:
    """Repository modules reached through imports from the seed files and blocks."""
    seen: set[str] = set()
    todo = list(seed_files)
    for path, block in seed_blocks:
        info = parsed(path)
        if info is not None and block != MODULE:
            todo.extend(found for found in map(module_path, info.imports.get(block, ())) if found)
    while todo:
        path = todo.pop()
        if path in seen:
            continue
        seen.add(path)
        # importing a.b.c runs a/__init__.py and a/b/__init__.py first
        parent = path.rsplit("/", 1)[0] if "/" in path else ""
        while parent and parent != "src":
            init = f"{parent}/__init__.py"
            if init not in seen and module_path(module_name(init) or "") == init:
                todo.append(init)
            parent = parent.rsplit("/", 1)[0] if "/" in parent else ""
        info = parsed(path)
        if info is None:
            continue
        todo.extend(found for found in map(module_path, info.imports.get(MODULE, ())) if found and found not in seen)
    return seen


def _reads_for_everyone(opener_file: str, opener_name: str) -> bool:
    """Whether a read may serve later tests too: module-level code, a class
    body, or a memoised or global-setting function (all in the `<module>`
    block). A read inside an ordinary function is that test's own input."""
    info = parsed(opener_file)
    return info is None or MODULE in info.block_for(opener_name)


def merge_run(db: sqlite3.Connection, run_dir: Path, *, head: str, scope_files: set[str] | None,
              full: bool, synced_candidates: set[str] | None) -> dict:
    """Fold one run's recordings into the map. Returns a small summary."""
    payloads = [json.loads(p.read_text()) for p in sorted(run_dir.glob("*.json"))]
    _PARSED.clear()
    _STORED["db"] = None if full else db
    _STORED["fresh"] = set(synced_candidates or ())
    codes: dict[str, set[tuple[str, str]]] = defaultdict(set)
    opens: dict[str, set[tuple[str, str, str]]] = defaultdict(set)
    listings: dict[str, set[str]] = defaultdict(set)
    programs: dict[str, set[tuple[str, ...]]] = defaultdict(set)
    tests: dict[str, dict] = {}
    import_codes: set[tuple[str, str]] = set()
    for payload in payloads:
        import_codes.update(tuple(v) for v in payload.get("import_codes", ()))
        for ctx, values in payload["codes"].items():
            codes[ctx].update(tuple(v) for v in values)
        for ctx, values in payload["opens"].items():
            opens[ctx].update(tuple(v) for v in values)
        for ctx, values in payload["listings"].items():
            listings[ctx].update(values)
        for ctx, values in payload["programs"].items():
            programs[ctx].update(tuple(v) for v in values)
        for nodeid, record in payload["tests"].items():
            # The xdist controller sees only reports; the worker that ran the
            # test also knows its file, markers and fixtures.
            if "file" in record or nodeid not in tests:
                tests[nodeid] = record

    def blocks_of(ctx_codes: set[tuple[str, str]]) -> set[tuple[str, str]]:
        found: set[tuple[str, str]] = set()
        for path, qualname in ctx_codes:
            if not path.endswith(".py") or path.startswith("/"):
                continue
            info = parsed(path)
            for block in (info.block_for(qualname) if info else [MODULE]):
                found.add((path, block))
        return found

    touched_files: set[str] = set()
    data_files: set[str] = set()
    listing_dirs: set[str] = set()

    # Session code outside any test: startup, hooks, collection plumbing.
    infra_rows: set[tuple[str, str]] = set()
    for ctx in ("@global", "@end"):
        infra_rows |= blocks_of(codes.get(ctx, set()))
        for path, kind, _opener in opens.get(ctx, set()):
            infra_rows.add((path, MODULE if kind == "import" and path.endswith(".py") else WHOLE))
        for directory in listings.get(ctx, set()):
            infra_rows.add((directory, LISTING))
            listing_dirs.add(directory)
        if programs.get(ctx):
            infra_rows.update(("~program", prefix) for prefix in program_prefixes(programs[ctx]))
    if full:
        db.execute("DELETE FROM infra")
        db.execute("DELETE FROM shared")
        db.execute("DELETE FROM import_blocks")
    db.executemany("INSERT OR IGNORE INTO import_blocks VALUES (?, ?)",
                   sorted((p, b) for p, b in blocks_of(import_codes) if b != MODULE))
    known_infra = set(db.execute("SELECT path, block FROM infra"))
    db.executemany("INSERT INTO infra VALUES (?, ?)", sorted(infra_rows - known_infra))
    touched_files.update(p for p, b in infra_rows if b != LISTING and not p.startswith("~"))

    shared_rows: set[tuple[str, str]] = set()

    def ctx_deps(ctxs: list[str], seed_files: set[str]) -> tuple[set[tuple[str, str]], set[tuple[str, ...]], set[str], set[str], set[str]]:
        """(dep rows, programs, modules, whole-file reads, listed dirs) of contexts."""
        blocks: set[tuple[str, str]] = set()
        files: set[str] = set(seed_files)
        whole: set[str] = set()
        dirs: set[str] = set()
        progs: set[tuple[str, ...]] = set()
        for ctx in ctxs:
            ctx_blocks = blocks_of(codes.get(ctx, set()))
            blocks |= ctx_blocks
            files.update(p for p, _ in ctx_blocks)
            for path, kind, opener in opens.get(ctx, set()):
                if kind == "import" and path.endswith(".py"):
                    files.add(path)
                else:
                    whole.add(path)
                    opener_file, _, opener_name = opener.partition("::")
                    if opener_file.endswith(".py") and _reads_for_everyone(opener_file, opener_name):
                        shared_rows.add((path, opener_file))
            dirs |= listings.get(ctx, set())
            progs |= programs.get(ctx, set())
        modules = closure(files, blocks)
        rows = {(p, b) for p, b in blocks if b != MODULE} | {(p, MODULE) for p in modules}
        rows |= {(p, WHOLE) for p in whole} | {(d, LISTING) for d in dirs}
        return rows, progs, modules, whole, dirs

    # Templates built in this run: their build is recorded under the cluster
    # name it stands for, replacing what the map held for that template.
    built: dict[str, str] = {}
    for record in tests.values():
        for key, name in (record.get("templates") or {}).items():
            if codes.get(f"@template:{key}") or opens.get(f"@template:{key}"):
                built[key] = name
    for key, name in built.items():
        rows, progs, modules, whole, dirs = ctx_deps([f"@template:{key}"], set())
        db.execute("DELETE FROM template_deps WHERE template = ?", (key,))
        db.executemany("INSERT INTO template_deps VALUES (?, ?, ?, ?)",
                       [(key, name, p, b) for p, b in sorted(rows)] +
                       [(key, name, "~program", prefix) for prefix in sorted(program_prefixes(progs))] +
                       [(key, name, "~none", "~none")])
        touched_files |= modules | whole
        data_files |= whole
        listing_dirs |= dirs
    stored_templates: dict[str, tuple[str, list[tuple[str, str]]]] = {}
    for key, name, path, block in db.execute("SELECT template, name, path, block FROM template_deps"):
        entry = stored_templates.setdefault(key, (name, []))
        if path != "~none":
            entry[1].append((path, block))

    test_rows: list[tuple] = []
    dep_rows: list[tuple[str, str, str]] = []
    glob_rows: list[tuple[str, str]] = []
    for nodeid, record in tests.items():
        test_file = record.get("file") or nodeid.split("::", 1)[0]
        ctxs = [f"@test:{nodeid}", f"@collect:{test_file}", *record.get("fixtures", [])]
        rows, progs, modules, whole, dirs = ctx_deps(ctxs, {test_file})
        prefixes = program_prefixes(progs)
        outcome = record.get("outcome", "passed")
        for key, name in (record.get("templates") or {}).items():
            stored = stored_templates.get(key)
            if stored is None or stored[0] != name:
                # The build this test's database came from was never recorded
                # for this exact template: the map cannot say what it depends
                # on, so the test is selected again next run (which records it).
                outcome = "unmapped"
                continue
            for path, block in stored[1]:
                if path == "~program":
                    prefixes.add(block)
                else:
                    rows.add((path, block))
        dep_rows.extend((nodeid, p, b) for p, b in rows)
        glob_rows.extend((nodeid, prefix) for prefix in prefixes)
        touched_files |= modules | whole
        data_files |= whole
        listing_dirs |= dirs
        test_rows.append((nodeid, test_file, outcome, int(bool(record.get("pg"))),
                          round(float(record.get("duration", 0.0)), 4)))

    if full and scope_files is not None:
        for test_file in scope_files:
            _delete_tests(db, [r[0] for r in db.execute("SELECT nodeid FROM tests WHERE file = ?", (test_file,))])
    _delete_tests(db, list(tests))
    db.executemany("INSERT OR REPLACE INTO tests VALUES (?, ?, ?, ?, ?)", test_rows)
    db.executemany("INSERT INTO deps VALUES (?, ?, ?)", dep_rows)
    db.executemany("INSERT INTO globs VALUES (?, ?)", glob_rows)
    known_shared = set(db.execute("SELECT data, opener FROM shared"))
    db.executemany("INSERT INTO shared VALUES (?, ?)", sorted(shared_rows - known_shared))

    # Snapshot the inputs the map now refers to.
    if full:
        sync_paths = touched_files | set(_all_python_files())
    else:
        sync_paths = touched_files | (synced_candidates or set())
    visible = set(git("ls-files", "-co", "--exclude-standard", "-z").split("\0"))
    # Every path the map has seen: a path it has not is new, and nothing can
    # say what a new file changes (an existence check is not a read).
    if full:
        db.execute("DELETE FROM known")
        db.executemany("INSERT OR IGNORE INTO known VALUES (?)", [(p,) for p in sorted(visible) if p])
    else:
        db.executemany("INSERT OR IGNORE INTO known VALUES (?)",
                       [(p,) for p in sorted(synced_candidates or ()) if p and (ROOT / p).exists()])
    for path in sorted(sync_paths):
        if path.startswith(("/", "<")):
            continue
        if path.endswith(".py") and (full or path in _STORED["fresh"] or not db.execute(
                "SELECT 1 FROM blocks WHERE path = ? LIMIT 1", (path,)).fetchone()):
            _store_python(db, path)
        # git-ignored inputs (.env, generated files) are hashed on every run
        always = int(path not in visible and (path in data_files or path in INFRA_FILES))
        db.execute("INSERT OR REPLACE INTO files VALUES (?, ?, ?)", (path, file_hash(path), always))
    parents = {p.rsplit("/", 1)[0] if "/" in p else "." for p in (synced_candidates or set())}
    for directory in sorted(listing_dirs | parents):
        db.execute("INSERT OR REPLACE INTO listings VALUES (?, ?)", (directory, listing_hash(directory)))
    set_meta(db, "head", head)
    set_meta(db, "dirty", json.dumps(sorted(dirty_paths())))
    set_meta(db, "infra", infra_fingerprint())
    db.commit()
    _STORED["db"] = None
    return {"tests": len(tests), "deps": len(dep_rows)}


def _delete_tests(db: sqlite3.Connection, nodeids: list[str]) -> None:
    for start in range(0, len(nodeids), 500):
        chunk = nodeids[start:start + 500]
        marks = ",".join("?" * len(chunk))
        for table in ("tests", "deps", "globs"):
            db.execute(f"DELETE FROM {table} WHERE nodeid IN ({marks})", chunk)


def _store_python(db: sqlite3.Connection, path: str) -> None:
    db.execute("DELETE FROM blocks WHERE path = ?", (path,))
    db.execute("DELETE FROM imports WHERE path = ?", (path,))
    _PARSED.pop(path, None)
    stored, _STORED["db"] = _STORED["db"], None
    info = parsed(path)
    _STORED["db"] = stored
    if info is None:
        return
    db.executemany("INSERT INTO blocks VALUES (?, ?, ?)", [(path, k, v) for k, v in info.blocks.items()])
    db.executemany("INSERT INTO imports VALUES (?, ?, ?)",
                   [(path, k, t) for k, targets in info.imports.items() for t in targets])


def _all_python_files() -> list[str]:
    files = git("ls-files", "-co", "--exclude-standard", "-z", "--", "*.py").split("\0")
    return [f for f in files if f and not f.startswith(IGNORED_PREFIXES)]


# --- selection -----------------------------------------------------------------------


class Selection:
    def __init__(self) -> None:
        self.full_reason: str | None = None
        self.nodeids: set[str] = set()
        self.files: set[str] = set()
        self.reasons: dict[str, str] = {}
        self.candidates: set[str] = set()
        self.head = ""

    def add(self, nodeids, reason: str) -> None:
        for nodeid in nodeids:
            if nodeid not in self.nodeids:
                self.nodeids.add(nodeid)
                self.reasons.setdefault(nodeid, reason)


def _tests_with(db: sqlite3.Connection, path: str, blocks: list[str]) -> set[str]:
    found: set[str] = set()
    for start in range(0, len(blocks), 500):
        chunk = blocks[start:start + 500]
        marks = ",".join("?" * len(chunk))
        found.update(r[0] for r in db.execute(
            f"SELECT DISTINCT nodeid FROM deps WHERE path = ? AND block IN ({marks})", [path, *chunk]))
    return found


def select(db: sqlite3.Connection, scope_files: set[str]) -> Selection:
    selection = Selection()
    if meta(db, "head") is None:
        selection.full_reason = "no map yet"
        return selection
    if meta(db, "infra") != infra_fingerprint():
        selection.full_reason = "test infrastructure or environment changed"
        return selection
    head, candidates = candidate_paths(db)
    selection.head = head
    selection.candidates = candidates
    if "<unknown-history>" in candidates:
        selection.full_reason = "the map's commit is not in this history"
        return selection
    known_files = {r[0] for r in db.execute("SELECT DISTINCT file FROM tests")}
    infra: dict[str, set[str]] = defaultdict(set)
    for path, block in db.execute("SELECT path, block FROM infra"):
        infra[path].add(block)
    globs = list(db.execute("SELECT nodeid, prefix FROM globs"))
    changed_dirs: set[str] = set()

    known_paths = {r[0] for r in db.execute("SELECT path FROM known")}
    for path in sorted(candidates):
        now = file_hash(path)
        stored = db.execute("SELECT hash FROM files WHERE path = ?", (path,)).fetchone()
        if path.rsplit("/", 1)[-1] in FULL_RUN_NAMES or path in FULL_RUN_PATHS:
            if stored is None or stored[0] != now:
                selection.full_reason = f"{path} changed"
                return selection
            continue
        if (stored is None and path not in known_paths and path not in INFRA_FILES and now != "absent"
                and not (path in scope_files and path.startswith("tests/")
                         and path.rsplit("/", 1)[-1].startswith("test_"))):
            # A new test file runs whole; any other new file is unmapped.
            selection.full_reason = f"{path} is new to the map"
            return selection
        if path in INFRA_FILES:
            if stored is None or stored[0] != now:
                selection.full_reason = f"{path} changed"
                return selection
            continue
        if stored is not None and stored[0] == now:
            continue
        if any(glob_matches(prefix, path) for prefix in infra.get("~program", ())):
            selection.full_reason = f"the session ran a program that reads {path}"
            return selection
        existed = stored is not None and stored[0] != "absent"
        if stored is None or existed != (now != "absent"):
            changed_dirs.add(path.rsplit("/", 1)[0] if "/" in path else ".")
        for nodeid, prefix in globs:
            if glob_matches(prefix, path):
                selection.add([nodeid], f"runs a program over {prefix or 'the tree'}: {path}")
        if path.endswith(".py"):
            info = parsed(path) if now != "absent" else None
            old = dict(db.execute("SELECT block, hash FROM blocks WHERE path = ?", (path,)).fetchall())
            new = info.blocks if info is not None else {}
            changed_blocks = sorted(k for k in set(old) | set(new) if old.get(k) != new.get(k))
            if any(db.execute("SELECT 1 FROM import_blocks WHERE path = ? AND block = ?", (path, k)).fetchone()
                   for k in changed_blocks):
                changed_blocks = sorted(set(changed_blocks) | {MODULE})  # ran at import: module state
            if not old:
                changed_blocks = sorted(set(changed_blocks) | {MODULE})
            if infra.get(path, set()) & ({WHOLE} | set(changed_blocks)):
                selection.full_reason = f"session code changed: {path}"
                return selection
            if path in scope_files and (MODULE in changed_blocks or path not in known_files):
                selection.files.add(path)
            selection.add(_tests_with(db, path, changed_blocks), f"{path}: {', '.join(changed_blocks[:3])}")
        elif WHOLE in infra.get(path, set()):
            selection.full_reason = f"session input changed: {path}"
            return selection
        selection.add(_tests_with(db, path, [WHOLE]), f"read {path}")
        for (opener,) in db.execute("SELECT DISTINCT opener FROM shared WHERE data = ?", (path,)):
            selection.add(_tests_with(db, opener, [MODULE]), f"{opener} reads {path}")

    for directory in sorted(changed_dirs):
        stored = db.execute("SELECT hash FROM listings WHERE dir = ?", (directory,)).fetchone()
        if stored is not None and stored[0] == listing_hash(directory):
            continue
        if LISTING in infra.get(directory, set()):
            selection.full_reason = f"session listed {directory}, which changed"
            return selection
        selection.add(_tests_with(db, directory, [LISTING]), f"lists {directory}")

    # Tests that failed last time, and test files the map has not seen.
    for nodeid, test_file, outcome in db.execute(
            "SELECT nodeid, file, outcome FROM tests WHERE outcome IN ('failed', 'unmapped')"):
        if test_file in scope_files:
            selection.add([nodeid], "failed last run" if outcome == "failed" else "its template's build is not mapped")
    selection.files |= scope_files - known_files
    selection.nodeids = {
        n for n in selection.nodeids
        if n.split("::", 1)[0] in scope_files and n.split("::", 1)[0] not in selection.files
    }
    return selection


# --- the command -----------------------------------------------------------------------


def default_scope() -> set[str]:
    return {p for p in git("ls-files", "-co", "--exclude-standard", "-z", "--", "tests/test_*.py").split("\0") if p}


def run_pytest(args: list[str], run_dir: Path, db: sqlite3.Connection | None = None, *, full: bool = False) -> int:
    env = dict(os.environ)
    env[RUN_DIR_ENV] = str(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    known = {} if full or db is None else dict(db.execute("SELECT DISTINCT template, name FROM template_deps"))
    templates = run_dir / "templates.known"
    templates.write_text(json.dumps(known))
    env[TEMPLATES_ENV] = str(templates)
    command = [sys.executable, "-m", "pytest", "-p", "tests.incremental", *args]
    return subprocess.run(command, cwd=ROOT, env=env, check=False).returncode


def _reported(run_dir: Path) -> dict[str, dict]:
    found: dict[str, dict] = {}
    for payload in run_dir.glob("*.json"):
        found.update(json.loads(payload.read_text())["tests"])
    return found


def main(argv: list[str]) -> int:
    started = time.perf_counter()
    full = explain = dry_run = print_selection = False
    scope_args: list[str] = []
    passthrough: list[str] = []
    args = list(argv)
    while args:
        arg = args.pop(0)
        if arg == "--full":
            full = True
        elif arg == "--explain":
            explain = True
        elif arg == "--dry-run":
            dry_run = True
        elif arg == "--print-selection":
            dry_run = print_selection = True
        elif arg == "--":
            passthrough = args
            break
        else:
            scope_args.append(arg)
    if any(a in passthrough for a in ("-k", "-m", "--deselect", "--lf", "--last-failed")):
        print("pytest-fast: -k/-m/--deselect would hide tests from the map; use uv run pytest", file=sys.stderr)
        return 2
    if any("::" in a for a in scope_args):
        print("pytest-fast: give test files or directories, not node IDs", file=sys.stderr)
        return 2
    scope: set[str] = set()
    for arg in scope_args:
        path = Path(arg)
        if path.is_dir():
            scope |= {p for p in default_scope() if p.startswith(str(path).rstrip("/") + "/")}
        else:
            scope.add(str(path))
    if not scope_args:
        scope = default_scope()

    db = connect()
    if full:
        selection = Selection()
        selection.full_reason = "--full"
    else:
        selection = select(db, scope)
    run_dir = STATE_DIR / "runs" / uuid.uuid4().hex
    select_seconds = time.perf_counter() - started
    if selection.full_reason:
        print(f"pytest-fast: full run ({selection.full_reason}): {len(scope)} files", file=sys.stderr)
        if print_selection:
            print(json.dumps({"full": selection.full_reason, "nodeids": [], "files": sorted(scope)}))
        if dry_run:
            return 0
        head = git("rev-parse", "HEAD").strip()
        code = run_pytest([*passthrough, *sorted(scope)], run_dir, db, full=True)
        if run_dir.exists() and code in (0, 1):
            merge_run(db, run_dir, head=head, scope_files=scope, full=True, synced_candidates=None)
        _cleanup(run_dir)
        return code

    nodeids = sorted(selection.nodeids)
    files = sorted(selection.files)
    rows = {r[0]: r for r in db.execute("SELECT nodeid, file, outcome, pg, duration FROM tests")}
    in_files = [r for r in rows.values() if r[1] in selection.files]
    count = len(nodeids) + len(in_files)
    seconds = sum(rows[n][4] for n in nodeids if n in rows) + sum(r[4] for r in in_files)
    print(f"pytest-fast: {count} tests selected ({len(files)} whole files) from "
          f"{len(selection.candidates)} changed paths in {select_seconds * 1000:.0f} ms", file=sys.stderr)
    if explain:
        for nodeid in nodeids[:200]:
            print(f"  {nodeid}  <- {selection.reasons.get(nodeid, '')}", file=sys.stderr)
        for test_file in files:
            print(f"  {test_file}  <- new or module-level change", file=sys.stderr)
    if print_selection:
        print(json.dumps({"full": None, "nodeids": nodeids, "files": files}))
    if dry_run:
        return 0
    if not nodeids and not files:
        merge_run(db, run_dir, head=selection.head, scope_files=None, full=False, synced_candidates=selection.candidates)
        return 0
    workers = ["-n", "0"] if count <= SERIAL_MAX_TESTS and seconds <= SERIAL_MAX_SECONDS else []
    # Never --unit-only: whether a test needs Postgres is decided by a static
    # detector that misses some fixtures (one reading os.environ[...] without a
    # skip), and the persistent test Postgres makes starting it nearly free.
    code = run_pytest([*workers, *passthrough, *files, *nodeids], run_dir, db)
    complete = run_dir.exists() and code in (0, 1)
    complete = complete and set(nodeids) <= set(_reported(run_dir))
    if complete:
        merged = time.perf_counter()
        merge_run(db, run_dir, head=selection.head, scope_files=None, full=False, synced_candidates=selection.candidates)
        print(f"pytest-fast: map updated in {(time.perf_counter() - merged) * 1000:.0f} ms", file=sys.stderr)
    _cleanup(run_dir)
    return code


def _cleanup(run_dir: Path) -> None:
    import shutil

    shutil.rmtree(run_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
