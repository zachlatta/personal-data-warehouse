from __future__ import annotations

import json
import os
from pathlib import Path
import re
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest
from dotenv import load_dotenv

from tests import ci_parts
from tests.local_test_runtime import (
    DOCKER_TESTS_ENV,
    OWNED_POSTGRES_URL_ENV,
    UNMARKED_DATABASE_URL,
    ActiveDatabase,
    DisposableDatabases,
    LocalTestStartupError,
    PostgresTestRuntime,
    active_database,
    auto_worker_count,
    available_memory_bytes,
    busy_cpus_now,
    callable_requires_postgres,
    container_cpu_limit,
    direct_postgres_url,
    docker_tests_enabled,
    host_cpu_count,
    names_only_files,
    opens_test_database,
    schedule_key,
    set_active_database,
    subscription_tests_enabled,
    subscription_tests_skip_reason,
    target_node_count,
    template_provisioner,
    total_memory_bytes,
    use_worker_database,
    warehouse_database_name,
    worksteal_order,
)

if TYPE_CHECKING:
    from personal_data_warehouse.postgres import PostgresWarehouse


_SUBSCRIPTION_TESTS_ENABLED = pytest.StashKey[bool]()
_DOCKER_TESTS_ENABLED = pytest.StashKey[bool]()
_XDIST_WORKERS = pytest.StashKey[int]()
_POSTGRES_MODE = pytest.StashKey[str]()
_PART_PLAN = pytest.StashKey[ci_parts.PartPlan]()

PROXY_ENVIRONMENT_VARIABLES = tuple(
    spelling
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "GRPC_PROXY")
    for spelling in (name, name.lower())
)


@pytest.fixture(scope="session", autouse=True)
def _ignore_ambient_proxies():
    """Run every test, and every subprocess it starts, without the caller's proxy.

    Sandboxed agents set HTTP(S)_PROXY for their own egress; left in place it made
    httplib2 refuse local test servers. Runs in each xdist worker; a test that
    needs a proxy sets it with monkeypatch.
    """
    with pytest.MonkeyPatch.context() as patch:
        for name in PROXY_ENVIRONMENT_VARIABLES:
            patch.delenv(name, raising=False)
        yield


@pytest.fixture
def query_login(monkeypatch):
    """Provision isolated credentials for tests of the untrusted SQL helper."""
    import secrets
    import psycopg2

    created = []
    def provision(warehouse):
        login = "pdw_reader_" + uuid.uuid4().hex[:16]
        monkeypatch.setenv("PDW_QUERY_POSTGRES_LOGIN", login)
        monkeypatch.setenv("PDW_QUERY_POSTGRES_PASSWORD", secrets.token_urlsafe(32))
        monkeypatch.delenv("PDW_QUERY_POSTGRES_URL", raising=False)
        warehouse._ensure_query_role()
        created.append((warehouse._database_url, login))
    yield provision
    for url, login in created:
        with psycopg2.connect(url) as conn:
            conn.autocommit = True
            with conn.cursor() as cursor:
                cursor.execute(f'DROP ROLE "{login}"')


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--unit-only",
        action="store_true",
        default=False,
        help="Skip disposable Postgres and all local Docker/subscription integration tests.",
    )
    parser.addoption(
        "--part",
        choices=ci_parts.part_names(),
        help="Run only this part of the suite (CI runs every part, one per machine; tests/ci_parts.py).",
    )
    parser.addoption(
        "--part-report",
        metavar="DIR",
        help="With --part: write part-<name>.json, what this part collected, chose and finished.",
    )


def pytest_configure(config: pytest.Config) -> None:
    load_dotenv()
    part = config.getoption("--part")
    if part:
        config.stash[_PART_PLAN] = ci_parts.PartPlan(part)
    unit_only = bool(config.getoption("--unit-only"))
    without_postgres = bool(part) and not ci_parts.needs_postgres(part)
    try:
        enabled = subscription_tests_enabled(os.environ)
        docker_enabled = docker_tests_enabled(os.environ)
        runtime = PostgresTestRuntime(unit_only=unit_only or without_postgres)
        runtime.start()
    except LocalTestStartupError as error:
        raise pytest.UsageError(str(error)) from error

    config.stash[_SUBSCRIPTION_TESTS_ENABLED] = enabled
    config.stash[_DOCKER_TESTS_ENABLED] = docker_enabled
    config.add_cleanup(runtime.close)
    if runtime.owned_container is not None:
        os.environ["POSTGRES_DATABASE_URL"] = direct_postgres_url(
            os.environ["POSTGRES_DATABASE_URL"], runtime.owned_container
        )
        os.environ[OWNED_POSTGRES_URL_ENV] = os.environ["POSTGRES_DATABASE_URL"]
        config.stash[_POSTGRES_MODE] = "owned-tmpfs" if runtime.uses_tmpfs else "owned-ephemeral"
    elif runtime.outside_server:
        os.environ[OWNED_POSTGRES_URL_ENV] = os.environ["POSTGRES_DATABASE_URL"]
        config.stash[_POSTGRES_MODE] = "outside-server"
    elif unit_only:
        config.stash[_POSTGRES_MODE] = "unit-only"
    elif os.environ.get("POSTGRES_DATABASE_URL"):
        config.stash[_POSTGRES_MODE] = "external"
    else:
        config.stash[_POSTGRES_MODE] = "none"
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    try:
        if use_worker_database(os.environ, worker):
            databases = DisposableDatabases.create(os.environ["POSTGRES_DATABASE_URL"], worker=worker)
            config.stash[_DISPOSABLE_DATABASES] = databases
            config.add_cleanup(databases.close)
        elif (
            worker is None
            and not unit_only
            and os.environ.get("POSTGRES_DATABASE_URL")
            and os.environ.get(OWNED_POSTGRES_URL_ENV) == os.environ.get("POSTGRES_DATABASE_URL")
            and not getattr(config.option, "numprocesses", None)
        ):
            databases = DisposableDatabases.create(os.environ["POSTGRES_DATABASE_URL"], worker="main")
            config.stash[_DISPOSABLE_DATABASES] = databases
            config.add_cleanup(databases.close)
    except LocalTestStartupError as error:
        raise pytest.UsageError(str(error)) from error
    if unit_only and not os.environ.get("POSTGRES_DATABASE_URL"):
        os.environ["POSTGRES_DATABASE_URL"] = UNMARKED_DATABASE_URL

        def remove_unit_only_url() -> None:
            if os.environ.get("POSTGRES_DATABASE_URL") == UNMARKED_DATABASE_URL:
                os.environ.pop("POSTGRES_DATABASE_URL", None)

        config.add_cleanup(remove_unit_only_url)


_DISPOSABLE_DATABASES = pytest.StashKey[DisposableDatabases]()


@pytest.fixture(autouse=True)
def _disposable_database(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    """Run each Postgres test in a warm reusable slot (or fresh clone on fresh_db).

    Only in the run's own cluster or on the server PDW_TEST_POSTGRES_SERVER_URL
    names: a configured POSTGRES_DATABASE_URL keeps the shared database and
    per-schema cleanup. The test's warehouse fixtures read the URL from the
    environment, so they reach the slot unchanged. A test the runner did not
    recognise as a Postgres test finds no database there, in any mode.
    """
    databases = request.config.stash.get(_DISPOSABLE_DATABASES, None)
    if request.node.get_closest_marker("local_integration") is None:
        monkeypatch.setenv("POSTGRES_DATABASE_URL", UNMARKED_DATABASE_URL)
        databases = None
    if databases is None:
        yield
        return
    fresh = request.node.get_closest_marker("fresh_db") is not None
    provisioner = None if fresh else _item_provisioner(request.node)
    template = databases.base_template if fresh else databases.template_for(provisioner)
    url = databases.acquire_slot(template, fresh=fresh)
    monkeypatch.setenv("POSTGRES_DATABASE_URL", url)
    set_active_database(
        ActiveDatabase(
            name=url.rsplit("/", 1)[1],
            provisioner=provisioner,
            namespace=databases.namespace,
            fresh_db=fresh,
            builds_schema=request.node.get_closest_marker("builds_schema") is not None,
        )
    )
    try:
        yield
    finally:
        set_active_database(None)
        databases.release_slot(url, fresh=fresh)


def _item_provisioner(item: pytest.Item):
    found = set()
    test_function = getattr(item, "function", None)
    if callable(test_function):
        found.add(template_provisioner(test_function))
    fixture_info = getattr(item, "_fixtureinfo", None)
    for fixture_defs in (fixture_info.name2fixturedefs.values() if fixture_info else ()):
        for fixture_def in fixture_defs:
            found.add(template_provisioner(fixture_def.func))
    found.discard(None)
    return next(iter(found)) if len(found) == 1 else None


# Up to this many explicit `::` node IDs run in this process (as with -n 0):
# starting one xdist worker and sampling busy CPUs for 0.25 s cost more than
# the tests (one unit test: 0.92 s with a worker, 0.37 s without; ditto,
# 2026-11-29).
IN_PROCESS_MAX_NODES = 2


def pytest_xdist_auto_num_workers(config: pytest.Config) -> int:
    target_nodes = target_node_count(config.args, rootdir=Path(config.rootpath))
    if target_nodes is not None and target_nodes <= IN_PROCESS_MAX_NODES:
        return 0
    load_dotenv()
    cpus = host_cpu_count()
    busy = 0.0 if os.environ.get("CI") else busy_cpus_now()
    return auto_worker_count(
        os.environ,
        cpus=cpus,
        busy_cpus=busy,
        cpu_limit=container_cpu_limit(),
        available_bytes=available_memory_bytes(),
        total_bytes=total_memory_bytes(),
        target_nodes=target_nodes,
        named_files=names_only_files(config.args, rootdir=Path(config.rootpath)),
    )


def _item_requires_postgres(item: pytest.Item) -> bool:
    test_function = getattr(item, "function", None)
    if callable(test_function) and callable_requires_postgres(test_function, include_root=False):
        return True
    fixture_info = getattr(item, "_fixtureinfo", None)
    if fixture_info is None:
        return False
    return any(
        fixture_def.argname != "_reap_leaked_test_schemas"
        and (callable_requires_postgres(fixture_def.func) or template_provisioner(fixture_def.func) is not None)
        for fixture_defs in fixture_info.name2fixturedefs.values()
        for fixture_def in fixture_defs
    )


def _runner_summary_line(config: pytest.Config) -> str:
    workers = config.stash.get(_XDIST_WORKERS, 0)
    mode = config.stash.get(_POSTGRES_MODE, "unknown")
    cpus = host_cpu_count()
    limit = container_cpu_limit()
    cpu_label = f"{cpus}" if limit is None else f"{cpus} (container limit {limit:g})"
    worker_label = (
        f"{workers} xdist worker"
        if workers == 1
        else (f"{workers} xdist workers" if workers else "in-process (0 xdist workers)")
    )
    return f"pdw test runner: {worker_label}, cpus={cpu_label}, postgres={mode}"


def pytest_configure_node(node) -> None:
    workercount = int(node.workerinput["workercount"])
    first_node = _XDIST_WORKERS not in node.config.stash
    node.config.stash[_XDIST_WORKERS] = workercount
    if first_node:
        reporter = node.config.pluginmanager.get_plugin("terminalreporter")
        if reporter is not None:
            reporter.ensure_newline()
            reporter.write_line(_runner_summary_line(node.config))
    # xdist resets the worker's own --dist to "no".
    if node.config.option.dist == "worksteal":
        node.workerinput["pdw_worksteal_workers"] = workercount


def pytest_ignore_collect(collection_path: Path, config: pytest.Config) -> bool | None:
    """Another part's file is never imported: collecting the whole suite costs
    each worker several seconds."""
    plan = config.stash.get(_PART_PLAN, None)
    if plan is None or collection_path.suffix != ".py" or collection_path.name == "conftest.py":
        return None
    relpath = collection_path.relative_to(config.rootpath).as_posix()
    return None if plan.owns_file(relpath) else True


# What this part collected and chose, sent by each worker to the controller,
# which writes the report.
_PART_COLLECTED: set[str] = set()
_PART_CHOSEN: set[str] = set()


def _keep_this_parts_tests(config: pytest.Config, items: list[pytest.Item]) -> None:
    plan = config.stash.get(_PART_PLAN, None)
    if plan is None:
        return
    _PART_COLLECTED.update(item.nodeid for item in items)
    chosen = plan.chosen(item.nodeid for item in items)
    _PART_CHOSEN.update(chosen)
    dropped = [item for item in items if item.nodeid not in chosen]
    if dropped:
        config.hook.pytest_deselected(items=dropped)
        items[:] = [item for item in items if item.nodeid in chosen]


def pytest_testnodedown(node, error) -> None:
    output = getattr(node, "workeroutput", {})
    _PART_COLLECTED.update(output.get("pdw_part_collected", ()))
    _PART_CHOSEN.update(output.get("pdw_part_chosen", ()))


def _write_part_report(config: pytest.Config) -> None:
    directory = config.getoption("--part-report")
    part = config.getoption("--part")
    if not directory or not part:
        return
    path = Path(directory)
    path.mkdir(parents=True, exist_ok=True)
    payload = ci_parts.report_payload(part, _PART_COLLECTED, _PART_CHOSEN, _RUN_OUTCOMES, _RUN_DURATIONS)
    (path / f"part-{part}.json").write_text(json.dumps(payload), encoding="utf-8")


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    _keep_this_parts_tests(config, items)
    unit_only = bool(config.getoption("--unit-only"))
    subscription_enabled = config.stash[_SUBSCRIPTION_TESTS_ENABLED]
    unit_only_skip = pytest.mark.skip(reason="--unit-only explicitly disables local integration tests")
    docker_enabled = config.stash[_DOCKER_TESTS_ENABLED]
    docker_skip = pytest.mark.skip(reason=f"{DOCKER_TESTS_ENV}=0 explicitly disables the tests that need Docker")
    subscription_skip = pytest.mark.skip(reason=subscription_tests_skip_reason(os.environ))

    needing_postgres = [item for item in items if _item_requires_postgres(item)]
    part = config.getoption("--part")
    if part and not unit_only:
        try:
            ci_parts.check_postgres_tests(part, [item.nodeid for item in needing_postgres])
        except ValueError as error:
            raise pytest.UsageError(str(error)) from error
    for item in needing_postgres:
        item.add_marker(pytest.mark.local_integration)
    for item in items:
        if unit_only and item.get_closest_marker("local_integration") is not None:
            item.add_marker(unit_only_skip)
        elif not subscription_enabled and item.get_closest_marker("subscription_agent") is not None:
            item.add_marker(subscription_skip)
        elif not docker_enabled and item.get_closest_marker("docker_agent") is not None:
            item.add_marker(docker_skip)

    # Hand xdist the longest tests first, by the last run's durations, so the
    # run does not end with one worker finishing a 20 s test alone. Collection
    # order put the heaviest files (pipeline health, search index, timeline)
    # last: on 2026-10-24 workers went idle from 110s while a few finished
    # them at 137s. Every worker reads the same cache file and the sort is
    # stable, so each still collects the identical order xdist requires.
    cache = getattr(config, "cache", None)  # absent under -p no:cacheprovider
    durations = dict(ci_parts.load_weights()["tests"])  # a fresh checkout has no last run
    durations.update(cache.get(_DURATIONS_CACHE_KEY, {}) if cache is not None else {})
    items.sort(
        key=lambda item: schedule_key(
            item.nodeid,
            requires_postgres=item.get_closest_marker("local_integration") is not None,
            durations=durations,
        )
    )
    workers = getattr(config, "workerinput", {}).get("pdw_worksteal_workers", 1)
    if workers > 1:
        items[:] = worksteal_order(items, workers)


_DURATIONS_CACHE_KEY = "pdw/test-durations"
# This run's per-test seconds (setup + call + teardown), filled on the xdist
# controller or in a serial run; workers skip it so one process writes the cache.
_RUN_DURATIONS: dict[str, float] = {}
# Each test's verdict, only once it is over: a test whose worker died has none.
_RUN_OUTCOMES: dict[str, str] = {}


# Lines a test asks to have printed though it passed: record_property(PRINTED_LINE, line).
PRINTED_LINE = "pdw-printed-line"
_PRINTED_LINES: list[str] = []


def pytest_runtest_logreport(report: pytest.TestReport) -> None:
    if not os.environ.get("PYTEST_XDIST_WORKER"):
        if report.when == "call":
            _PRINTED_LINES.extend(str(line) for name, line in report.user_properties if name == PRINTED_LINE)
        _RUN_DURATIONS[report.nodeid] = _RUN_DURATIONS.get(report.nodeid, 0.0) + float(report.duration)
        if report.failed or (report.when == "teardown" and report.nodeid not in _RUN_OUTCOMES):
            _RUN_OUTCOMES[report.nodeid] = "failed" if report.failed else "passed"
        elif report.skipped:
            _RUN_OUTCOMES.setdefault(report.nodeid, "skipped")


def pytest_sessionfinish(session: pytest.Session) -> None:
    if os.environ.get("PYTEST_XDIST_WORKER"):
        output = session.config.workeroutput
        output["pdw_part_collected"] = sorted(_PART_COLLECTED)
        output["pdw_part_chosen"] = sorted(_PART_CHOSEN)
    else:
        _write_part_report(session.config)
    cache = getattr(session.config, "cache", None)
    if os.environ.get("PYTEST_XDIST_WORKER") or cache is None or not _RUN_DURATIONS:
        return
    durations = dict(cache.get(_DURATIONS_CACHE_KEY, {}))
    durations.update({nodeid: round(seconds, 4) for nodeid, seconds in _RUN_DURATIONS.items()})
    cache.set(_DURATIONS_CACHE_KEY, durations)


def pytest_terminal_summary(terminalreporter, exitstatus: int, config: pytest.Config) -> None:
    if os.environ.get("PYTEST_XDIST_WORKER"):
        return
    for line in _PRINTED_LINES:
        terminalreporter.write_line(line)
    terminalreporter.write_line(_runner_summary_line(config))


# The warehouse tests run against a real (shared) Postgres, one throwaway
# schema per test. A run that dies before teardown — killed terminal, dropped
# tailnet connection — leaks its schemas into that shared database forever,
# polluting information_schema for every other client. Embedding a UTC
# timestamp in each schema name lets the next test run reap anything old
# enough that its run is certainly dead.
_TEST_SCHEMA_TIMESTAMP = re.compile(r"^pdw_test_(\d{14})_")
_TEST_SCHEMA_MAX_AGE = timedelta(hours=12)


def make_test_schema(label: str = "") -> str:
    active = active_database()
    if active is not None and not active.fresh_db and not label and not active.namespace_taken:
        # The test's database was cloned from a template already initialized in
        # this namespace (schemas, query-role grants, schema comments, and any
        # @provisions_template tables); its first warehouse is that warehouse.
        active.namespace_taken = True
        return active.namespace
    stamp = datetime.now(tz=UTC).strftime("%Y%m%d%H%M%S")
    suffix = f"{label}_" if label else ""
    return f"pdw_test_{stamp}_{suffix}{uuid.uuid4().hex}"


@opens_test_database
def open_test_warehouse(url: str) -> PostgresWarehouse:
    """The first warehouse in a clone already has schemas, grants and comments."""
    from psycopg2.extensions import parse_dsn
    from personal_data_warehouse.postgres import PostgresWarehouse

    schema = make_test_schema()
    active = active_database()
    initialized = (
        active is not None
        and schema == active.namespace
        and parse_dsn(url).get("dbname") == active.name
    )
    return PostgresWarehouse(url, schema=schema, initialize=not initialized)


def cleanup_test_warehouse(warehouse: PostgresWarehouse) -> None:
    """Drop every schema owned by a test warehouse, then close it.

    In a disposable per-test database the whole database is dropped after the
    test, so only the connection needs closing.
    """
    active = active_database()
    if active is not None and warehouse_database_name(warehouse) == active.name:
        warehouse.close()
        return
    try:
        schema_names = [
            *warehouse.physical_schema_names(include_hidden=True),
            warehouse.schema_namespace,
        ]
        for schema_name in schema_names:
            warehouse._raw_command(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
    finally:
        warehouse.close()


@opens_test_database
def postgres_url() -> str:
    return os.environ["POSTGRES_DATABASE_URL"]


@pytest.fixture
def warehouse() -> Iterator[PostgresWarehouse]:
    """The warehouse the constructor sets up, with no table yet.

    A file whose tests all need tables overrides this one:
    ``def warehouse(warehouse): provision_every_table(warehouse); return warehouse``.
    """
    opened = open_test_warehouse(postgres_url())
    try:
        yield opened
    finally:
        cleanup_test_warehouse(opened)


def reap_stale_test_schemas(connection) -> list[str]:
    cutoff = datetime.now(tz=UTC) - _TEST_SCHEMA_MAX_AGE
    dropped: list[str] = []
    with connection.cursor() as cursor:
        cursor.execute("SELECT nspname FROM pg_namespace WHERE nspname LIKE 'pdw\\_test\\_%'")
        for (schema,) in cursor.fetchall():
            match = _TEST_SCHEMA_TIMESTAMP.match(schema)
            if match is None:
                continue
            stamp = datetime.strptime(match.group(1), "%Y%m%d%H%M%S").replace(tzinfo=UTC)
            if stamp >= cutoff:
                continue
            cursor.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            dropped.append(schema)
    return dropped


@pytest.fixture(scope="session", autouse=True)
def _reap_leaked_test_schemas(pytestconfig: pytest.Config):
    if pytestconfig.getoption("--unit-only"):
        yield
        return
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if url:
        import psycopg2

        try:
            connection = psycopg2.connect(url)
        except psycopg2.Error as error:
            print(f"schema reaper: could not connect, skipping ({error})")
        else:
            connection.autocommit = True
            try:
                dropped = reap_stale_test_schemas(connection)
                if dropped:
                    print(f"schema reaper: dropped {len(dropped)} stale test schemas")
            finally:
                connection.close()
    yield
