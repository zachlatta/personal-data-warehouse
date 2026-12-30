"""The suite on a host without Docker: an outside throwaway Postgres server
(PDW_TEST_POSTGRES_SERVER_URL) and the explicit no-Docker switch (PDW_TEST_DOCKER=0)."""

from __future__ import annotations

import inspect
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlsplit, urlunsplit

import psycopg2
import pytest

from tests import local_test_runtime, test_agent_runner_live
from tests.local_test_runtime import (
    DEFAULT_PERSISTENT_LOCK_DIR,
    DOCKER_TESTS_ENV,
    OUTSIDE_SERVER_URL_ENV,
    OWNED_POSTGRES_URL_ENV,
    RUN_ID_ENV,
    TEMPLATE_GC_LOCK_KEY,
    LocalTestStartupError,
    PostgresTestRuntime,
    active_database,
    callable_requires_postgres,
    collect_stale_templates,
    docker_tests_enabled,
    refuse_live_server,
    run_is_alive,
)

ROOT = Path(__file__).resolve().parents[1]
SERVER_URL = "postgresql://postgres:hunter2@db.example:5432/pdw"
# The real lock directory: with any other, the collector would take every live
# run on this server for a crashed one and drop its databases.
LOCK_DIR = Path(os.environ.get("PDW_TEST_PG_LOCK_DIR", DEFAULT_PERSISTENT_LOCK_DIR))


def _postgres_url() -> str:
    """This test's database, on a server the run owns or was given to throw away.

    The callers start a run there as an outside server's, which creates and drops
    databases and changes every role's settings. A POSTGRES_DATABASE_URL somebody
    configured is theirs, so it is never used for that.
    """
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    if active_database() is None:
        pytest.skip("a configured POSTGRES_DATABASE_URL is not a throwaway server")
    return url


def _no_docker(command, **_kwargs):
    raise AssertionError(f"an outside server must not need a command: {command}")


def _runtime(env: dict[str, str], **kwargs) -> PostgresTestRuntime:
    return PostgresTestRuntime(env=env, runner=_no_docker, which=lambda _name: None, **kwargs)


def _run_databases(url: str, run_id: str) -> set[str]:
    connection = psycopg2.connect(url)
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT datname FROM pg_database WHERE starts_with(datname, %s)", (f"pdw_r{run_id}_",))
            return {row[0] for row in cursor.fetchall()}
    finally:
        connection.close()


def test_a_configured_server_is_never_used_as_a_throwaway_one(monkeypatch) -> None:
    used = []

    def refuse(*args, **_kwargs):
        used.append(args)  # a run's start swallows the error
        raise AssertionError("a configured server was used")

    module = sys.modules[__name__]
    monkeypatch.setenv("POSTGRES_DATABASE_URL", SERVER_URL)
    monkeypatch.setattr(module, "active_database", lambda: None)
    monkeypatch.setattr(psycopg2, "connect", refuse)
    monkeypatch.setattr(subprocess, "Popen", refuse)
    needing_a_server = {
        name: test
        for name, test in vars(module).items()
        if name.startswith("test_") and callable_requires_postgres(test)
    }
    assert "test_starting_on_an_outside_server_collects_what_a_crashed_run_left" in needing_a_server
    for test in needing_a_server.values():
        with pytest.raises(pytest.skip.Exception, match="not a throwaway server"):
            test(**dict.fromkeys(inspect.signature(test).parameters))

    # Nor does a run on it change its settings: it opens no session of its own.
    env = {"POSTGRES_DATABASE_URL": SERVER_URL}
    runtime = _runtime(env, connect=refuse, probe_configured_url=lambda _url: None)
    assert runtime.start() == SERVER_URL
    runtime.close()
    assert env == {"POSTGRES_DATABASE_URL": SERVER_URL}
    assert used == []


def test_two_runs_on_one_outside_server_are_named_locked_and_clean_up_only_their_own() -> None:
    url = _postgres_url()
    preset = {OUTSIDE_SERVER_URL_ENV: url, RUN_ID_ENV: "0badc0de", "POSTGRES_DATABASE_URL": "postgresql://other/pdw"}
    first_env, second_env = dict(preset), dict(preset)
    first, second = _runtime(first_env, lock_dir=LOCK_DIR), _runtime(second_env, lock_dir=LOCK_DIR)
    admin = psycopg2.connect(url)
    admin.autocommit = True
    try:
        assert first.start() == url == first_env["POSTGRES_DATABASE_URL"]
        assert second.start() == url
        assert first.outside_server and first.owned_container is None
        ids = [first_env[RUN_ID_ENV], second_env[RUN_ID_ENV]]
        assert len({*ids, "0badc0de"}) == 3, "a preset id is never used"
        assert all(run_is_alive(LOCK_DIR, run_id) for run_id in ids)
        with admin.cursor() as cursor:
            for run_id in ids:
                cursor.execute(f"CREATE DATABASE pdw_r{run_id}_gw0 TEMPLATE template0")

        first.close()
        assert not run_is_alive(LOCK_DIR, ids[0])
        assert _run_databases(url, ids[0]) == set()
        assert _run_databases(url, ids[1]) == {f"pdw_r{ids[1]}_gw0"}
        assert first_env == {key: value for key, value in preset.items() if key != RUN_ID_ENV}
    finally:
        first.close()
        second.close()
        admin.close()
    assert _run_databases(url, ids[1]) == set()


# The start opens sessions of its own in the server's `postgres` database, and in
# the URL's: a server named by its `postgres` database gets them all in one.
@pytest.mark.parametrize("database", [None, "postgres"], ids=["own-database", "postgres-database"])
def test_starting_on_an_outside_server_collects_what_a_crashed_run_left(monkeypatch, database) -> None:
    url = _postgres_url()
    if database is not None:
        url = urlunsplit(urlsplit(url)._replace(path=f"/{database}"))
    crashed = os.urandom(4).hex()
    # A start skips its round while a template build holds the collector's lock,
    # and on a busy host some worker is always building. So its collection runs in
    # a session that got the lock first, behind the builds in progress. Holding it
    # also keeps another run's collector away from the database this one must drop.
    collector = psycopg2.connect(urlunsplit(urlsplit(url)._replace(path="/postgres")))
    collector.autocommit = True

    def collect(_cursor, **kwargs):
        with collector.cursor() as cursor:
            return collect_stale_templates(cursor, **kwargs)

    monkeypatch.setattr(local_test_runtime, "collect_stale_templates", collect)
    runtime = _runtime({OUTSIDE_SERVER_URL_ENV: url}, lock_dir=LOCK_DIR)
    try:
        with collector.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_lock(%s)", (TEMPLATE_GC_LOCK_KEY,))
            cursor.execute(f"CREATE DATABASE pdw_r{crashed}_gw0 TEMPLATE template0")
        assert _run_databases(url, crashed) == {f"pdw_r{crashed}_gw0"}
        runtime.start()
        assert _run_databases(url, crashed) == set(), "the crashed run's database was not collected"
    finally:
        runtime.close()
        collector.close()
        admin = psycopg2.connect(url)
        admin.autocommit = True
        with admin.cursor() as cursor:
            cursor.execute(f"DROP DATABASE IF EXISTS pdw_r{crashed}_gw0 WITH (FORCE)")
        admin.close()


def test_the_production_guard_always_runs_and_nothing_starts_after_a_refusal(tmp_path) -> None:
    def refuse(url: str) -> None:
        raise LocalTestStartupError(f"live warehouse {url == SERVER_URL}")

    # Equal URLs are how a worker knows its controller's server; by hand they
    # must not get a server past the guard.
    env = {OUTSIDE_SERVER_URL_ENV: SERVER_URL, "POSTGRES_DATABASE_URL": SERVER_URL, OWNED_POSTGRES_URL_ENV: SERVER_URL}
    before = dict(env)
    with pytest.raises(LocalTestStartupError, match="live warehouse True"):
        _runtime(env, probe_server_url=refuse, lock_dir=tmp_path).start()
    assert env == before
    assert list(tmp_path.iterdir()) == []


def test_the_guard_looks_in_every_database_but_the_ones_runs_create() -> None:
    names = ["app data", "pdw", "pdw_gw1", "pdw_r0badc0de_gw0_s1", "pdw_tb_0123456789ab", "pdw_test_x", "pdw_tmpl_a"]

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_exc) -> None:
            return None

        cursor = close = lambda self: self

        def execute(self, _sql) -> None:
            pass

        def fetchall(self):
            return [(name,) for name in names]

    options = []

    def connect(_url, **kwargs):
        options.append(kwargs["options"])
        return Connection()

    probed = []
    refuse_live_server(SERVER_URL, connect=connect, probe=lambda url, **_kwargs: probed.append(url.rsplit("/", 1)[1]))

    assert probed == ["pdw", "app%20data"]
    assert options == ["-c default_transaction_read_only=on"]


@pytest.mark.parametrize("url", ["db.example:5432/pdw", "postgresql://db.example:5432", "mysql://db.example/pdw"])
def test_an_unusable_server_url_is_refused_with_the_shape_it_needs(url, tmp_path) -> None:
    with pytest.raises(LocalTestStartupError, match=f"{OUTSIDE_SERVER_URL_ENV} must look like"):
        _runtime({OUTSIDE_SERVER_URL_ENV: url}, lock_dir=tmp_path).start()


def test_an_unreachable_server_names_the_setting_and_not_the_password(tmp_path) -> None:
    url = "postgresql://postgres:hunter2@127.0.0.1:1/pdw"
    with pytest.raises(LocalTestStartupError, match=OUTSIDE_SERVER_URL_ENV) as refused:
        _runtime({OUTSIDE_SERVER_URL_ENV: url}, lock_dir=tmp_path).start()
    assert "hunter2" not in str(refused.value)


def test_a_worker_keeps_the_run_its_controller_named(tmp_path) -> None:
    env = {
        OUTSIDE_SERVER_URL_ENV: SERVER_URL,
        "POSTGRES_DATABASE_URL": SERVER_URL,
        OWNED_POSTGRES_URL_ENV: SERVER_URL,
        RUN_ID_ENV: "0badc0de",
        "PYTEST_XDIST_WORKER": "gw0",
    }
    before = dict(env)
    runtime = _runtime(env, probe_server_url=lambda _url: pytest.fail("a worker probed"), lock_dir=tmp_path)
    assert runtime.start() == SERVER_URL
    runtime.close()
    assert env == before


def test_a_preset_run_id_is_dropped_because_nobody_holds_its_lock(tmp_path) -> None:
    """The collector test ran on the suite's own server, found the preset id's
    lock free, and dropped the databases the suite was using."""
    url = "postgresql://db.example/pdw"
    env = {"POSTGRES_DATABASE_URL": url, OWNED_POSTGRES_URL_ENV: url, RUN_ID_ENV: "0badc0de"}
    _runtime(env, lock_dir=tmp_path).start()
    assert RUN_ID_ENV not in env


def _nested_pytest(url: str, *args: str, **settings: str) -> subprocess.Popen:
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("PYTEST_", "PDW_FAST_", "PDW_TEST_")) and key != "POSTGRES_DATABASE_URL"
    }
    env |= {OUTSIDE_SERVER_URL_ENV: url, "PDW_TEST_PG_LOCK_DIR": str(LOCK_DIR), **settings}
    return subprocess.Popen(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q", "-rs", *args],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def test_two_pytests_at_once_pass_on_one_server_even_with_the_same_preset_run_id() -> None:
    url = _postgres_url()
    # The collector test is the one that dropped its own suite's databases; the
    # last file's tests all want one shared template. None compiles Go, which
    # takes minutes on a container's one CPU.
    tests = [
        "tests/test_local_test_runtime.py::test_the_collector_drops_a_dead_runs_databases_in_the_real_cluster",
        "tests/test_local_test_runtime.py::test_disposable_databases_clone_a_template_per_test_and_drop_it",
        "tests/test_slack_file_fingerprints_warehouse.py",
    ]
    runs = [_nested_pytest(url, "-n", "2", *tests, **{RUN_ID_ENV: "0badc0de"}) for _ in range(2)]
    try:
        outputs = [run.communicate(timeout=300)[0] for run in runs]
    finally:
        for run in runs:
            run.kill()
    for run, output in zip(runs, outputs):
        assert run.returncode == 0, output[-4000:]
        assert "postgres=outside-server" in output
        assert "skipped" not in output


DOCKER_TESTS = {
    "test_live_agent_image_has_clis_and_no_socket",
    "test_live_agent_builtin_cli_tools_are_available_on_path",
    "test_live_agent_pdw_cli_reaches_the_warehouse_through_the_host_proxy",
    "test_live_agent_pdw_cli_cannot_reach_blocked_tools",
    "test_live_gateway_run_works_end_to_end_and_never_shows_the_token",
    "test_live_gateway_run_that_reads_the_token_file_is_redacted_and_fails",
    "test_live_gateway_refusal_is_a_failed_run_and_not_a_skip[401]",
    "test_live_gateway_refusal_is_a_failed_run_and_not_a_skip[500]",
}


def test_the_docker_switch_skips_the_marked_tests_and_says_why() -> None:
    marked = {
        name
        for name, value in vars(test_agent_runner_live).items()
        if any(mark.name == "docker_agent" for mark in getattr(value, "pytestmark", ()))
    }
    assert marked == {name.partition("[")[0] for name in DOCKER_TESTS}

    run = _nested_pytest(
        _postgres_url(),
        *("-n", "0", "tests/test_agent_runner_live.py"),
        **{DOCKER_TESTS_ENV: "0", "RUN_LIVE_AGENT_TESTS": "0"},
    )
    output = run.communicate(timeout=300)[0]
    assert run.returncode == 0, output[-4000:]
    skipped = re.findall(r"^SKIPPED \[(\d+)\] .*PDW_TEST_DOCKER=0 explicitly disables", output, re.M)
    assert sum(map(int, skipped)) == len(DOCKER_TESTS)
    assert f"{len(DOCKER_TESTS) + 2} skipped" in output


def test_missing_docker_still_fails_unless_the_switch_is_set(monkeypatch) -> None:
    assert docker_tests_enabled({}) is True
    assert docker_tests_enabled({"CI": "true", "container": "docker"}) is True
    assert docker_tests_enabled({DOCKER_TESTS_ENV: "1"}) is True
    assert docker_tests_enabled({DOCKER_TESTS_ENV: "0"}) is False
    for ambiguous in ("", "false", "no", "2"):
        with pytest.raises(LocalTestStartupError, match="must be 0 or 1"):
            docker_tests_enabled({DOCKER_TESTS_ENV: ambiguous})

    monkeypatch.setattr(test_agent_runner_live.shutil, "which", lambda _name: None)
    with pytest.raises(pytest.fail.Exception, match="Docker CLI is required"):
        test_agent_runner_live.require_docker()


def test_github_never_turns_the_docker_tests_off() -> None:
    """GitHub is where these tests always have Docker. Scripts a workflow runs count too."""
    workflows = [path for path in (ROOT / ".github/workflows").rglob("*") if path.is_file()]
    assert workflows
    called = {name for path in workflows for name in re.findall(r"scripts/[\w./-]+", path.read_text("utf-8"))}
    files = workflows + [ROOT / name for name in sorted(called) if (ROOT / name).is_file()]
    assert [str(path) for path in files if DOCKER_TESTS_ENV in path.read_text("utf-8")] == []
