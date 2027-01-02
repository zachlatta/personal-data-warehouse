from __future__ import annotations

from datetime import UTC, datetime, timedelta
import os
import re
import subprocess
from types import SimpleNamespace
from urllib.parse import urlsplit, urlunsplit
import uuid

import pytest

from personal_data_warehouse.agent_runner import (
    AgentContainerConfig,
    AgentRunEvent,
    AgentRunRequest,
    AgentRunResult,
)
from tests import ci_parts, conftest, local_test_runtime, warehouse_setup
from tests.conftest import open_test_warehouse
from tests.local_test_runtime import (
    ActiveDatabase,
    DEFAULT_POSTGRES_IMAGE,
    DisposableDatabases,
    MAX_AUTO_WORKERS,
    SubscriptionAuthUnavailableError,
    auto_worker_count,
    available_memory_bytes,
    container_cpu_limit,
    OWNED_POSTGRES_URL_ENV,
    POSTGRES_EXTENSIONS,
    LocalTestStartupError,
    PostgresTestRuntime,
    SuiteSlots,
    UNMARKED_DATABASE_URL,
    callable_requires_postgres,
    direct_postgres_url,
    names_only_files,
    preflight_subscription_auth,
    provisions_template,
    refuse_live_warehouse,
    run_subscription_smoke,
    schedule_key,
    subscription_auth_failure_reason,
    target_node_count,
    template_provisioner,
    subscription_tests_enabled,
    use_worker_database,
)
from tests.test_go_suite import GO_SUITE_SHARES
from tests.warehouse_setup import provision_every_table


class FakeDocker:
    def __init__(
        self,
        *,
        daemon_returncode: int = 0,
        port_output: str = "127.0.0.1:49152\n",
        ready_after: int = 1,
        extension_returncode: int = 0,
        extensions_output: str = "pg_textsearch\npg_trgm\nvector\n",
    ) -> None:
        self.calls: list[list[str]] = []
        self.daemon_returncode = daemon_returncode
        self.port_output = port_output
        self.ready_after = ready_after
        self.extension_returncode = extension_returncode
        self.extensions_output = extensions_output
        self.ready_calls = 0

    def __call__(self, command, **kwargs):
        command = list(command)
        self.calls.append(command)
        if command == ["docker", "info"]:
            return subprocess.CompletedProcess(command, self.daemon_returncode, stdout="", stderr="daemon unavailable")
        if command[:2] == ["docker", "run"]:
            return subprocess.CompletedProcess(command, 0, stdout="container-id\n", stderr="")
        if command[:2] == ["docker", "port"]:
            return subprocess.CompletedProcess(command, 0, stdout=self.port_output, stderr="")
        if "pg_isready" in command:
            self.ready_calls += 1
            code = 0 if self.ready_calls >= self.ready_after else 1
            return subprocess.CompletedProcess(command, code, stdout="", stderr="")
        if "SELECT 1" in " ".join(command):
            return subprocess.CompletedProcess(command, 0, stdout="1\n", stderr="")
        if "CREATE EXTENSION" in " ".join(command):
            return subprocess.CompletedProcess(command, self.extension_returncode, stdout="", stderr="extension failed")
        if "SELECT extname" in " ".join(command):
            return subprocess.CompletedProcess(command, 0, stdout=self.extensions_output, stderr="")
        if command[:3] == ["docker", "logs", "--tail"]:
            return subprocess.CompletedProcess(command, 0, stdout="bounded postgres logs\n", stderr="")
        if command[:3] == ["docker", "rm", "-f"]:
            return subprocess.CompletedProcess(command, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected command: {command}")


class FakeSlots:
    def __init__(self) -> None:
        self.events: list[str] = []

    def acquire(self) -> None:
        self.events.append("acquire")

    def release(self) -> None:
        self.events.append("release")


def runtime(env: dict[str, str], docker: FakeDocker, **kwargs) -> PostgresTestRuntime:
    kwargs.setdefault("probe_configured_url", lambda _url: None)
    # Never a real host slot: these tests must not queue behind real suites.
    kwargs.setdefault("suite_slots", FakeSlots())
    kwargs.setdefault("persistent", False)
    return PostgresTestRuntime(
        env=env,
        runner=docker,
        which=lambda executable: f"/usr/local/bin/{executable}",
        name_factory=lambda: "pdw-tests-owned-123",
        sleep=lambda _seconds: None,
        **kwargs,
    )


def test_existing_database_url_is_preserved_without_docker() -> None:
    env = {"POSTGRES_DATABASE_URL": "postgresql://configured.example/pdw"}
    docker = FakeDocker()
    postgres = runtime(env, docker)

    assert postgres.start() == env["POSTGRES_DATABASE_URL"]
    postgres.close()

    assert docker.calls == []
    assert env["POSTGRES_DATABASE_URL"] == "postgresql://configured.example/pdw"


class FakeProbeCursor:
    def __init__(self, connection: "FakeProbeConnection") -> None:
        self._connection = connection
        self._result: tuple | None = None

    def __enter__(self) -> "FakeProbeCursor":
        return self

    def __exit__(self, *_exc) -> None:
        return None

    def execute(self, statement: str, params=None) -> None:
        self._connection.statements.append(statement)
        if "to_regclass" in statement:
            self._result = (self._connection.timeline_exists,)
        elif "FROM timeline.events" in statement:
            self._result = (self._connection.timeline_has_rows,)
        elif "reltuples" in statement:
            self._connection.schemas_probed = list(params[0])
            self._result = (self._connection.populated_table,)
        else:
            raise AssertionError(f"unexpected probe statement: {statement}")

    def fetchone(self) -> tuple | None:
        return self._result


class FakeProbeConnection:
    def __init__(self, *, timeline_exists=False, timeline_has_rows=False, populated_table=None) -> None:
        self.timeline_exists = timeline_exists
        self.timeline_has_rows = timeline_has_rows
        self.populated_table = populated_table
        self.statements: list[str] = []
        self.schemas_probed: list[str] = []
        self.closed = False

    def cursor(self) -> FakeProbeCursor:
        return FakeProbeCursor(self)

    def close(self) -> None:
        self.closed = True


def _probe(connection: FakeProbeConnection, url: str = "postgresql://admin:hunter2@db.example:6543/postgres"):
    opened: list[tuple[str, dict]] = []

    def connect(dsn, **kwargs):
        opened.append((dsn, kwargs))
        return connection

    refuse_live_warehouse(url, connect=connect)
    return opened


def test_a_configured_url_holding_timeline_rows_is_refused_without_its_password() -> None:
    connection = FakeProbeConnection(timeline_exists=True, timeline_has_rows=True)

    with pytest.raises(LocalTestStartupError) as error:
        _probe(connection)

    message = str(error.value)
    assert "db.example:6543/postgres" in message
    assert "timeline.events" in message
    assert "unset POSTGRES_DATABASE_URL" in message
    assert "hunter2" not in message
    assert connection.closed


def test_a_configured_url_with_rows_in_any_managed_schema_is_refused() -> None:
    connection = FakeProbeConnection(populated_table="base_gmail.messages")

    with pytest.raises(LocalTestStartupError, match="base_gmail.messages"):
        _probe(connection)

    assert "base_gmail" in connection.schemas_probed
    assert "timeline" in connection.schemas_probed
    assert not any(schema.startswith("pdw_test_") for schema in connection.schemas_probed)


def test_an_empty_configured_database_is_accepted_over_a_read_only_connection() -> None:
    connection = FakeProbeConnection(timeline_exists=True, timeline_has_rows=False)

    opened = _probe(connection)

    assert opened == [
        (
            "postgresql://admin:hunter2@db.example:6543/postgres",
            {"connect_timeout": 10, "options": "-c default_transaction_read_only=on"},
        )
    ]
    assert len(connection.statements) == 3
    assert connection.closed


def test_a_configured_url_is_probed_before_it_is_used() -> None:
    probed: list[str] = []
    env = {"POSTGRES_DATABASE_URL": "postgresql://configured.example/pdw"}

    def refuse(url: str) -> None:
        probed.append(url)
        raise LocalTestStartupError("live warehouse")

    with pytest.raises(LocalTestStartupError, match="live warehouse"):
        runtime(env, FakeDocker(), probe_configured_url=refuse).start()

    assert probed == ["postgresql://configured.example/pdw"]


def test_the_runs_own_postgres_is_never_probed() -> None:
    probed: list[str] = []
    url = "postgresql://postgres:postgres@172.17.0.5:5432/pdw"
    env = {"POSTGRES_DATABASE_URL": url, OWNED_POSTGRES_URL_ENV: url}

    assert runtime(env, FakeDocker(), probe_configured_url=probed.append).start() == url
    assert probed == []

    docker = FakeDocker()
    runtime({}, docker, probe_configured_url=probed.append).start()
    assert probed == []


def test_unit_only_never_probes_a_configured_url() -> None:
    probed: list[str] = []
    env = {"POSTGRES_DATABASE_URL": "postgresql://configured.example/pdw"}

    assert runtime(env, FakeDocker(), probe_configured_url=probed.append, unit_only=True).start() is None
    assert probed == []


def test_the_live_warehouse_guard_refuses_a_database_with_timeline_rows() -> None:
    import psycopg2

    url = _owned_postgres_url()
    stamp = datetime.now(tz=UTC).strftime("%Y%m%d%H%M%S")
    name = f"pdw_test_{stamp}_guard_{uuid.uuid4().hex}"
    admin = psycopg2.connect(url)
    admin.autocommit = True
    try:
        with admin.cursor() as cursor:
            # A killed run leaves its database behind and the schema reaper
            # only drops schemas: clear this test's own leftovers older than
            # any live run (the stamp is the run's UTC start).
            cursor.execute("SELECT datname FROM pg_database WHERE datname ~ '^pdw_test_[0-9]{14}_guard_'")
            cutoff = (datetime.now(tz=UTC) - timedelta(hours=12)).strftime("%Y%m%d%H%M%S")
            for (stale,) in cursor.fetchall():
                if stale[len("pdw_test_") : len("pdw_test_") + 14] < cutoff:
                    cursor.execute(f'DROP DATABASE IF EXISTS "{stale}" WITH (FORCE)')
            cursor.execute(f'CREATE DATABASE "{name}"')
        throwaway = urlunsplit(urlsplit(url)._replace(path=f"/{name}"))
        connection = psycopg2.connect(throwaway)
        connection.autocommit = True
        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE SCHEMA timeline")
                cursor.execute("CREATE TABLE timeline.events (event_id text)")
                cursor.execute("INSERT INTO timeline.events VALUES ('seeded')")
            with pytest.raises(LocalTestStartupError, match="timeline.events"):
                refuse_live_warehouse(throwaway)
            with connection.cursor() as cursor:
                cursor.execute("DELETE FROM timeline.events")
                cursor.execute("VACUUM ANALYZE timeline.events")
            refuse_live_warehouse(throwaway)
        finally:
            connection.close()
    finally:
        try:
            with admin.cursor() as cursor:
                cursor.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        finally:
            admin.close()


def test_default_start_launches_extension_complete_postgres_on_a_dynamic_port() -> None:
    env: dict[str, str] = {}
    docker = FakeDocker(ready_after=2)
    postgres = runtime(env, docker)

    assert postgres.start() == "postgresql://postgres:postgres@127.0.0.1:49152/pdw"
    assert env["POSTGRES_DATABASE_URL"] == "postgresql://postgres:postgres@127.0.0.1:49152/pdw"

    run = next(command for command in docker.calls if command[:2] == ["docker", "run"])
    assert run == [
        "docker",
        "run",
        "-d",
        "--name",
        "pdw-tests-owned-123",
        "--memory",
        "1024m",
        "--shm-size",
        "256m",
        "--env",
        "POSTGRES_PASSWORD=postgres",
        "--env",
        "POSTGRES_DB=pdw",
        "--env",
        "PDW_PGBACKREST_ENABLED=false",
        "--publish",
        "127.0.0.1::5432",
        DEFAULT_POSTGRES_IMAGE,
        "postgres",
        "-c",
        "shared_preload_libraries=pg_textsearch",
        # The database is created and destroyed per run, so durability buys
        # nothing; on Docker-for-Mac each fsync is a virtual block device round
        # trip (~1.4 ms measured 2026-09-20), and these three flags took the same
        # 167 DB-heavy tests from 352s to 190s.
        "-c",
        "fsync=off",
        "-c",
        "synchronous_commit=off",
        "-c",
        "full_page_writes=off",
        "-c",
        "shared_buffers=64MB",
        "-c",
        "work_mem=2MB",
        "-c",
        "maintenance_work_mem=32MB",
        "-c",
        "max_wal_size=256MB",
        "-c",
        "io_method=sync",
        "-c",
        "max_parallel_workers=4",
    ]
    assert ["docker", "port", "pdw-tests-owned-123", "5432/tcp"] in docker.calls
    assert docker.ready_calls == 2
    assert any("SELECT 1" in " ".join(command) for command in docker.calls)
    assert any("CREATE EXTENSION IF NOT EXISTS vector" in " ".join(command) for command in docker.calls)
    assert any("SELECT extname" in " ".join(command) for command in docker.calls)

    postgres.close()

    assert docker.calls[-1] == ["docker", "rm", "-f", "-v", "pdw-tests-owned-123"]
    assert "POSTGRES_DATABASE_URL" not in env


def test_postgres_image_can_be_overridden() -> None:
    env = {"PDW_POSTGRES_IMAGE": "registry.example/pdw-postgres:test"}
    docker = FakeDocker()
    postgres = runtime(env, docker)

    postgres.start()

    run = next(command for command in docker.calls if command[:2] == ["docker", "run"])
    assert "registry.example/pdw-postgres:test" in run
    postgres.close()


def test_unit_only_is_the_explicit_no_docker_path() -> None:
    env: dict[str, str] = {}
    docker = FakeDocker()
    postgres = runtime(env, docker, unit_only=True)

    assert postgres.start() is None
    postgres.close()

    assert docker.calls == []
    assert "POSTGRES_DATABASE_URL" not in env


def test_missing_docker_fails_with_the_recovery_command() -> None:
    postgres = PostgresTestRuntime(
        env={},
        runner=FakeDocker(),
        which=lambda _executable: None,
        name_factory=lambda: "pdw-tests-owned-123",
    )

    with pytest.raises(LocalTestStartupError, match=r"Docker CLI.*uv run pytest --unit-only"):
        postgres.start()


def test_unavailable_docker_daemon_fails_with_the_recovery_command() -> None:
    postgres = runtime({}, FakeDocker(daemon_returncode=1))

    with pytest.raises(LocalTestStartupError, match=r"Docker daemon.*uv run pytest --unit-only"):
        postgres.start()


def test_readiness_timeout_removes_the_owned_container_and_reports_bounded_logs() -> None:
    docker = FakeDocker(ready_after=999)
    postgres = runtime({}, docker, readiness_timeout_seconds=0)

    with pytest.raises(LocalTestStartupError, match=r"(?s)did not become ready.*bounded postgres logs"):
        postgres.start()

    assert docker.calls[-1] == ["docker", "rm", "-f", "-v", "pdw-tests-owned-123"]


def test_malformed_dynamic_port_removes_the_exact_owned_container() -> None:
    docker = FakeDocker(port_output="not-a-published-port\n")
    postgres = runtime({}, docker)

    with pytest.raises(LocalTestStartupError, match=r"published port.*uv run pytest --unit-only"):
        postgres.start()

    assert docker.calls[-1] == ["docker", "rm", "-f", "-v", "pdw-tests-owned-123"]


def test_unexpected_interrupt_during_startup_removes_the_exact_owned_container() -> None:
    docker = FakeDocker()

    def interrupted_run(command, **kwargs):
        if list(command)[:2] == ["docker", "port"]:
            raise KeyboardInterrupt
        return docker(command, **kwargs)

    postgres = PostgresTestRuntime(
        env={},
        runner=interrupted_run,
        which=lambda executable: f"/usr/local/bin/{executable}",
        name_factory=lambda: "pdw-tests-owned-123",
        persistent=False,
        # Never a real host slot: this test must not queue behind real suites.
        suite_slots=FakeSlots(),
    )

    with pytest.raises(KeyboardInterrupt):
        postgres.start()

    assert docker.calls[-1] == ["docker", "rm", "-f", "-v", "pdw-tests-owned-123"]


def test_extension_creation_failure_is_actionable_and_cleans_up() -> None:
    docker = FakeDocker(extension_returncode=1)
    postgres = runtime({}, docker)

    with pytest.raises(LocalTestStartupError, match=r"search extensions.*PDW_POSTGRES_IMAGE"):
        postgres.start()

    assert docker.calls[-1] == ["docker", "rm", "-f", "-v", "pdw-tests-owned-123"]


def test_extension_verification_requires_every_extension() -> None:
    docker = FakeDocker(extensions_output="pg_trgm\nvector\n")
    postgres = runtime({}, docker)

    with pytest.raises(LocalTestStartupError, match=r"pg_textsearch"):
        postgres.start()

    assert docker.calls[-1] == ["docker", "rm", "-f", "-v", "pdw-tests-owned-123"]


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, True),
        ({"CI": "true"}, False),
        ({"CI": "true", "RUN_LIVE_AGENT_TESTS": "1"}, True),
        ({"RUN_LIVE_AGENT_TESTS": "1"}, True),
        ({"RUN_LIVE_AGENT_TESTS": "0"}, False),
    ],
)
def test_subscription_selection_is_explicit_and_local_first(env, expected) -> None:
    assert subscription_tests_enabled(env) is expected


@pytest.mark.parametrize("value", ["", "true", "false", "yes", "2"])
def test_subscription_selection_rejects_ambiguous_values(value) -> None:
    with pytest.raises(LocalTestStartupError, match=r"RUN_LIVE_AGENT_TESTS must be 0 or 1"):
        subscription_tests_enabled({"RUN_LIVE_AGENT_TESTS": value})


def test_subscription_auth_preflight_uses_provider_status_without_leaking_output() -> None:
    calls = []

    def fake_run(command, **kwargs):
        calls.append(list(command))
        return subprocess.CompletedProcess(command, 0, stdout="secret status output", stderr="another secret")

    config = AgentContainerConfig(image="pdw-agent:test", provider="codex", auth_volume="pdw-agent-auth")

    preflight_subscription_auth(config, runner=fake_run)

    assert calls[0] == ["docker", "volume", "inspect", "pdw-agent-auth"]
    assert "codex login status" in calls[1][-1]


def test_subscription_auth_preflight_missing_or_invalid_volume_gives_exact_login_command() -> None:
    def missing_volume(command, **kwargs):
        return subprocess.CompletedProcess(command, 1, stdout="credential contents", stderr="credential contents")

    config = AgentContainerConfig(image="pdw-agent:test", provider="claude", auth_volume="missing")

    with pytest.raises(SubscriptionAuthUnavailableError) as exc_info:
        preflight_subscription_auth(config, runner=missing_volume)

    message = str(exc_info.value)
    assert "Claude not logged in: run personal-data-warehouse-agent-auth login claude" in message
    assert "uv run personal-data-warehouse-agent-auth login claude" in message
    assert "credential contents" not in message


def test_subscription_auth_preflight_invalid_status_gives_exact_login_command() -> None:
    calls = 0

    def invalid_status(command, **kwargs):
        nonlocal calls
        calls += 1
        code = 0 if calls == 1 else 1
        return subprocess.CompletedProcess(command, code, stdout="credential contents", stderr="credential contents")

    config = AgentContainerConfig(image="pdw-agent:test", provider="codex", auth_volume="pdw-agent-auth")

    with pytest.raises(SubscriptionAuthUnavailableError) as exc_info:
        preflight_subscription_auth(config, runner=invalid_status)

    message = str(exc_info.value)
    assert "Codex not logged in: run personal-data-warehouse-agent-auth login codex" in message
    assert "uv run personal-data-warehouse-agent-auth login codex" in message
    assert "credential contents" not in message


def test_subscription_auth_preflight_docker_subprocess_failure_does_not_masquerade_as_missing_login() -> None:
    def broken_docker(command, **kwargs):
        raise subprocess.TimeoutExpired(command, timeout=30)

    config = AgentContainerConfig(image="pdw-agent:test", provider="codex", auth_volume="pdw-agent-auth")

    with pytest.raises(LocalTestStartupError) as exc_info:
        preflight_subscription_auth(config, runner=broken_docker)

    assert not isinstance(exc_info.value, SubscriptionAuthUnavailableError)


def _agent_result(
    *,
    status: str = "error",
    error: str = "agent container exited with code 1",
    events: list[AgentRunEvent] | None = None,
) -> AgentRunResult:
    now = datetime.now(tz=UTC)
    return AgentRunResult(
        run_id="run-1",
        provider="codex",
        model="gpt-6.1-sol",
        task_type="live_subscription_smoke_test",
        subject_id="",
        prompt_version="",
        input_sha256="sha",
        status=status,
        final_output_json={"ok": True} if status == "completed" else {},
        error=error,
        exit_code=0 if status == "completed" else 1,
        started_at=now,
        completed_at=now,
        events=events or [],
    )


def test_subscription_auth_failure_reason_detects_expired_codex_login_and_ignores_model_or_tool_text() -> None:
    now = datetime.now(tz=UTC)
    config = AgentContainerConfig(image="pdw-agent:test", provider="codex", auth_volume="pdw-agent-auth")

    expired = _agent_result(
        error="agent container exited with code 1: workspace routing discovery unauthorized (401)",
        events=[
            AgentRunEvent(
                event_index=0,
                stream="stderr",
                event_type="text",
                event_json={"text": "ERROR codex_login::auth::manager: Failed to refresh token: Your access token could not be refreshed. Please log out and sign in again."},
                text="ERROR codex_login::auth::manager: Failed to refresh token: Your access token could not be refreshed. Please log out and sign in again.",
                created_at=now,
            )
        ],
    )
    reason = subscription_auth_failure_reason(config, expired)
    assert reason is not None
    assert "Codex not logged in: run personal-data-warehouse-agent-auth login codex" in reason
    assert "uv run personal-data-warehouse-agent-auth login codex" in reason

    # A tool output or assistant message mentioning "not logged in" or "401" must not turn a real failure into a skip.
    non_auth = _agent_result(
        error="agent did not produce parseable final JSON",
        events=[
            AgentRunEvent(
                event_index=0,
                stream="stdout",
                event_type="item.completed",
                event_json={
                    "type": "item.completed",
                    "item": {
                        "type": "command_execution",
                        "aggregated_output": "Not logged in; workspace routing discovery unauthorized (401)",
                    },
                },
                text='{"type":"item.completed","item":{"type":"command_execution","aggregated_output":"Not logged in; workspace routing discovery unauthorized (401)"}}',
                created_at=now,
            ),
            AgentRunEvent(
                event_index=1,
                stream="stdout",
                event_type="item.completed",
                event_json={
                    "type": "item.completed",
                    "item": {
                        "type": "agent_message",
                        "text": "Failed to refresh token: Your access token could not be refreshed.",
                    },
                },
                text='{"type":"item.completed","item":{"type":"agent_message","text":"Failed to refresh token: Your access token could not be refreshed."}}',
                created_at=now,
            ),
        ],
    )
    assert subscription_auth_failure_reason(config, non_auth) is None
    assert subscription_auth_failure_reason(config, _agent_result(status="completed", error="")) is None


def test_run_subscription_smoke_skips_and_caches_expired_login_without_rerunning_container() -> None:
    config = AgentContainerConfig(image="pdw-agent:test", provider="codex", auth_volume="pdw-agent-auth")
    request = AgentRunRequest(prompt="smoke", schema={"type": "object"})
    runs = 0
    expired_cache: dict[tuple[str, str], str] = {}

    class FakeRunner:
        def __init__(self, _config: AgentContainerConfig) -> None:
            pass

        def run(self, _request: AgentRunRequest) -> AgentRunResult:
            nonlocal runs
            runs += 1
            return _agent_result(
                error="agent container exited with code 1: workspace routing discovery unauthorized (401)"
            )

    with pytest.raises(pytest.skip.Exception) as first_skip:
        run_subscription_smoke(config, request, runner_factory=FakeRunner, expired_cache=expired_cache)
    assert "Codex not logged in: run personal-data-warehouse-agent-auth login codex" in str(first_skip.value)
    assert runs == 1

    with pytest.raises(pytest.skip.Exception) as second_skip:
        run_subscription_smoke(config, request, runner_factory=FakeRunner, expired_cache=expired_cache)
    assert "Codex not logged in: run personal-data-warehouse-agent-auth login codex" in str(second_skip.value)
    assert runs == 1


def test_run_subscription_smoke_returns_result_for_valid_or_non_auth_runs() -> None:
    config = AgentContainerConfig(image="pdw-agent:test", provider="codex", auth_volume="pdw-agent-auth")
    request = AgentRunRequest(prompt="smoke", schema={"type": "object"})
    expected = _agent_result(status="completed", error="")

    result = run_subscription_smoke(
        config,
        request,
        runner_factory=lambda _config: type("R", (), {"run": lambda self, _req: expected})(),
        expired_cache={},
    )
    assert result is expected


def test_callable_postgres_detection_follows_same_module_helpers() -> None:
    def database_url():
        url = os.environ.get("POSTGRES_DATABASE_URL")
        if not url:
            pytest.skip("POSTGRES_DATABASE_URL is not set")
        return url

    def integration_test():
        return database_url()

    def unit_test():
        return "unit"

    assert callable_requires_postgres(integration_test)
    assert not callable_requires_postgres(unit_test)


def test_callable_postgres_detection_does_not_classify_a_pure_env_policy_test() -> None:
    def pure_environment_policy_test():
        url = os.environ.get("POSTGRES_DATABASE_URL")
        if not url:
            pytest.skip("POSTGRES_DATABASE_URL is not set")
        return url

    assert not callable_requires_postgres(pure_environment_policy_test, include_root=False)


def _owned_postgres_url() -> str:
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    return url


def test_a_worker_gets_its_own_extension_complete_database_in_the_owned_cluster() -> None:
    import psycopg2

    url = _owned_postgres_url()
    env = {"POSTGRES_DATABASE_URL": url, OWNED_POSTGRES_URL_ENV: url}

    use_worker_database(env, "gw999")

    worker_url = env["POSTGRES_DATABASE_URL"]
    assert worker_url.rsplit("/", 1) == [url.rsplit("/", 1)[0], "pdw_gw999"]
    connection = psycopg2.connect(worker_url)
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database()")
            assert cursor.fetchone() == ("pdw_gw999",)
            cursor.execute("SELECT extname FROM pg_extension")
            assert POSTGRES_EXTENSIONS <= {row[0] for row in cursor.fetchall()}
            cursor.execute("SHOW jit")
            assert cursor.fetchone() == ("off",)
    finally:
        connection.close()
    admin = psycopg2.connect(url)
    admin.autocommit = True
    try:
        with admin.cursor() as cursor:
            cursor.execute("DROP DATABASE pdw_gw999")
    finally:
        admin.close()


def test_a_configured_database_is_never_split_per_worker() -> None:
    env = {"POSTGRES_DATABASE_URL": "postgresql://configured.example/pdw"}

    use_worker_database(env, "gw0")

    assert env == {"POSTGRES_DATABASE_URL": "postgresql://configured.example/pdw"}


def test_the_controller_and_serial_runs_keep_the_owned_database() -> None:
    env = {"POSTGRES_DATABASE_URL": "postgresql://h/pdw", OWNED_POSTGRES_URL_ENV: "postgresql://h/pdw"}

    use_worker_database(env, None)

    assert env["POSTGRES_DATABASE_URL"] == "postgresql://h/pdw"


def test_an_unexpected_worker_id_is_refused() -> None:
    env = {"POSTGRES_DATABASE_URL": "postgresql://h/pdw", OWNED_POSTGRES_URL_ENV: "postgresql://h/pdw"}

    with pytest.raises(LocalTestStartupError, match="worker id"):
        use_worker_database(env, "gw0; DROP")


def test_auto_workers_are_capped_and_overrideable_via_env() -> None:
    assert MAX_AUTO_WORKERS == 12
    assert auto_worker_count({}, cpus=32) == 12
    assert auto_worker_count({}, cpus=24) == 12
    assert auto_worker_count({}, cpus=16) == 8
    assert auto_worker_count({}, cpus=8) == 4
    assert auto_worker_count({}, cpus=1) == 1
    assert auto_worker_count({"PDW_PYTEST_MAX_WORKERS": "8"}, cpus=24) == 8
    assert auto_worker_count({"PDW_PYTEST_MAX_WORKERS": "4"}, cpus=24) == 4
    assert auto_worker_count({"PDW_PYTEST_MAX_WORKERS": "bogus"}, cpus=32) == 12


def test_auto_workers_size_to_the_cpus_other_runs_leave_idle() -> None:
    # Another agent's suite already keeps 12 of 16 CPUs busy: more workers
    # would only add RAM and contention, not speed.
    assert auto_worker_count({}, cpus=16, busy_cpus=12.0) == 2
    assert auto_worker_count({}, cpus=24, busy_cpus=16.0) == 4
    assert auto_worker_count({}, cpus=16, busy_cpus=16.0) == 1


def test_a_run_that_names_its_files_gets_a_few_workers_on_a_busy_host(tmp_path) -> None:
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "test_a.py").write_text("", encoding="utf-8")
    assert names_only_files(["tests/test_a.py", "tests/test_a.py::test_one"], rootdir=tmp_path)
    assert names_only_files([str(tmp_path / "tests" / "test_a.py")], rootdir=tmp_path)
    # The whole suite, a folder and a mix keep sizing to the idle CPUs.
    for args in ([], ["tests"], [str(tmp_path)], ["tests/test_a.py", "tests"], ["tests/test_gone.py"]):
        assert not names_only_files(args, rootdir=tmp_path), args

    assert auto_worker_count({}, cpus=48, busy_cpus=48.0, named_files=True) == 4
    assert auto_worker_count({}, cpus=48, named_files=True) == 12
    # The other caps still hold.
    assert auto_worker_count({}, cpus=2, busy_cpus=2.0, named_files=True) == 2
    assert auto_worker_count({"PDW_PYTEST_MAX_WORKERS": "2"}, cpus=48, busy_cpus=48.0, named_files=True) == 2
    assert auto_worker_count({}, cpus=48, busy_cpus=48.0, available_bytes=1, named_files=True) == 1
    assert auto_worker_count({}, cpus=48, busy_cpus=48.0, target_nodes=3, named_files=True) == 3


def test_auto_workers_under_ci_use_all_runner_cpus_within_caps() -> None:
    # A CI runner VM is dedicated to this job: use 1 worker per CPU and ignore
    # brief startup CPU noise, while still honouring explicit and memory caps.
    assert auto_worker_count({"CI": "true"}, cpus=4, busy_cpus=1.5) == 4
    assert auto_worker_count({"CI": "true"}, cpus=4, busy_cpus=3.5) == 4
    assert auto_worker_count({"CI": "true", "PDW_PYTEST_MAX_WORKERS": "2"}, cpus=4) == 2
    assert auto_worker_count({"CI": "true"}, cpus=16, available_bytes=2 * 1024**3) == 2
    assert auto_worker_count({"CI": "true"}, cpus=4, target_nodes=2) == 2


def test_auto_workers_leave_half_the_available_memory_alone() -> None:
    # At 350 MiB per worker, 2 GiB available -> half is 1 GiB -> 2 workers.
    assert auto_worker_count({}, cpus=16, available_bytes=2 * 1024**3) == 2
    assert auto_worker_count({}, cpus=16, available_bytes=1) == 1


def test_auto_workers_scale_with_host_cpus_and_ram_while_keeping_small_hosts_capped() -> None:
    from tests.local_test_runtime import HIGH_CAPACITY_MAX_AUTO_WORKERS, max_auto_workers

    gib = 1024**3
    # Small/shared hosts stay at the 12-worker cap (mew-dev 24c/20 GiB, CI 4c/16 GiB).
    assert max_auto_workers({}, cpus=24, total_bytes=20 * gib) == 12
    assert auto_worker_count({}, cpus=24, total_bytes=20 * gib, available_bytes=16 * gib) == 12
    assert auto_worker_count({"CI": "true"}, cpus=4, total_bytes=16 * gib, available_bytes=14 * gib) == 4
    # Medium host (32c / 64 GiB): scales to 16.
    assert max_auto_workers({}, cpus=32, total_bytes=64 * gib) == 16
    assert auto_worker_count({}, cpus=32, total_bytes=64 * gib, available_bytes=56 * gib) == 16
    # High-capacity host (48c / 125 GiB): scales past 12 (24 idle workers, halves when busy).
    assert max_auto_workers({}, cpus=48, total_bytes=125 * gib) == 31
    assert auto_worker_count({}, cpus=48, total_bytes=125 * gib, available_bytes=100 * gib) == 24
    assert auto_worker_count({}, cpus=48, busy_cpus=24.0, total_bytes=125 * gib, available_bytes=100 * gib) == 12
    assert auto_worker_count({"CI": "true"}, cpus=48, total_bytes=125 * gib, available_bytes=100 * gib) == 31
    assert auto_worker_count({"CI": "true"}, cpus=64, total_bytes=128 * gib, available_bytes=120 * gib) == HIGH_CAPACITY_MAX_AUTO_WORKERS
    # Explicit override and available-memory guard still win on large hosts.
    assert auto_worker_count({"PDW_PYTEST_MAX_WORKERS": "10"}, cpus=48, total_bytes=125 * gib, available_bytes=100 * gib) == 10
    assert auto_worker_count({}, cpus=48, total_bytes=125 * gib, available_bytes=2 * gib) == 2


GIB = 1024**3


@pytest.fixture
def big_host(tmp_path, monkeypatch):
    """An idle host with 24 CPUs and 64 GiB free, and a container to write limits for."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(f"MemTotal: {96 * GIB // 1024} kB\nMemAvailable: {64 * GIB // 1024} kB\n", encoding="utf-8")
    cgroup = tmp_path / "cgroup"
    cgroup.mkdir()
    monkeypatch.setattr(local_test_runtime, "MEMINFO_PATH", meminfo)
    monkeypatch.setattr(local_test_runtime, "CGROUP_ROOT", cgroup)
    monkeypatch.setattr(conftest.os, "sched_getaffinity", lambda _pid: set(range(24)), raising=False)
    monkeypatch.setattr(conftest, "busy_cpus_now", lambda: 0.0)
    for name in ("CI", "PDW_PYTEST_MAX_WORKERS"):
        monkeypatch.setenv(name, "")

    def limits(**files: str) -> None:
        for name, content in files.items():
            (cgroup / name.replace("_", ".")).write_text(content + "\n", encoding="utf-8")

    return limits


def automatic_workers(pytestconfig) -> int:
    config = SimpleNamespace(args=["tests"], rootpath=pytestconfig.rootpath)
    return conftest.pytest_xdist_auto_num_workers(config)


def test_a_small_container_on_a_big_host_starts_one_worker(big_host, pytestconfig) -> None:
    assert automatic_workers(pytestconfig) == MAX_AUTO_WORKERS

    big_host(cpu_max="100000 100000", memory_max=str(4 * GIB), memory_current=str(GIB))

    assert automatic_workers(pytestconfig) == 1


def test_a_containers_memory_limit_alone_caps_the_workers(big_host, pytestconfig) -> None:
    big_host(cpu_max="max 100000", memory_max=str(4 * GIB), memory_current=str(GIB))

    assert available_memory_bytes() == 3 * GIB
    assert automatic_workers(pytestconfig) == 4  # half of 3 GiB, at 350 MiB each


@pytest.mark.parametrize(
    ("stat", "available"),
    [
        pytest.param({}, GIB, id="no-file"),
        pytest.param({"memory_stat": f"anon {GIB}\nfile {2 * GIB}"}, GIB, id="no-such-line"),
        pytest.param({"memory_stat": f"anon {GIB}\ninactive_file {2 * GIB}\nactive_file 4096"}, 3 * GIB, id="cache"),
        # The files are read one after the other, so the cache can outgrow the use.
        pytest.param({"memory_stat": f"inactive_file {5 * GIB}"}, 4 * GIB, id="more-cache-than-use"),
    ],
)
def test_a_containers_reclaimable_file_cache_is_available(big_host, stat, available) -> None:
    big_host(memory_max=str(4 * GIB), memory_current=str(3 * GIB), **stat)

    assert available_memory_bytes() == available


def test_a_container_past_its_memory_limit_has_none_left(big_host, pytestconfig) -> None:
    big_host(memory_max=str(GIB), memory_current=str(2 * GIB))

    assert available_memory_bytes() == 0
    assert automatic_workers(pytestconfig) == 1


@pytest.mark.parametrize(
    "files",
    [
        pytest.param({}, id="no-file"),
        pytest.param({"cpu_max": "max 100000", "memory_max": "max", "memory_current": "4096"}, id="no-limit"),
        pytest.param(
            {"cpu_max": "6400000 100000", "memory_max": str(128 * GIB), "memory_current": "4096"},
            id="limit-above-the-host",
        ),
        pytest.param({"cpu_max": "", "memory_max": "?", "memory_current": "?"}, id="unreadable"),
        pytest.param({"memory_max": str(GIB)}, id="no-memory-use"),
    ],
)
def test_without_a_smaller_container_limit_the_host_decides(big_host, pytestconfig, files) -> None:
    big_host(**files)

    assert available_memory_bytes() == 64 * GIB
    assert automatic_workers(pytestconfig) == MAX_AUTO_WORKERS


def test_a_container_cpu_limit_is_its_quota_over_its_period(big_host) -> None:
    assert container_cpu_limit() is None
    big_host(cpu_max="150000 100000")
    assert container_cpu_limit() == 1.5
    big_host(cpu_max="max 100000")
    assert container_cpu_limit() is None


def test_a_cpu_limit_is_compared_with_the_cpus_the_host_has_idle() -> None:
    # Other work keeps 12 of the host's 24 CPUs busy. That leaves more than the
    # container may use, so it takes nothing from the container's 8.
    assert auto_worker_count({}, cpus=24, busy_cpus=12.0, cpu_limit=8.0) == 4
    assert auto_worker_count({}, cpus=24, busy_cpus=20.0, cpu_limit=8.0) == 2
    assert auto_worker_count({"CI": "true"}, cpus=24, cpu_limit=2.0) == 2


def test_naming_files_starts_no_more_workers_than_the_container_has_cpus(big_host, pytestconfig) -> None:
    config = SimpleNamespace(args=["tests/test_local_test_runtime.py"], rootpath=pytestconfig.rootpath)
    big_host(cpu_max="100000 100000", memory_max=str(8 * GIB), memory_current=str(GIB))

    assert conftest.pytest_xdist_auto_num_workers(config) == 1
    assert auto_worker_count({}, cpus=24, cpu_limit=2.5, named_files=True) == 2
    assert auto_worker_count({}, cpus=24, cpu_limit=8.0, busy_cpus=24.0, named_files=True) == 4


def test_auto_workers_cap_only_to_explicit_node_ids(tmp_path) -> None:
    (tmp_path / "tests").mkdir()
    a = tmp_path / "tests" / "test_a.py"
    b = tmp_path / "tests" / "test_b.py"
    a.write_text("", encoding="utf-8")
    b.write_text("", encoding="utf-8")

    # Whole-file, directory, glob, and mixed targets are never capped because
    # `--dist worksteal` distributes individual tests across workers.
    assert target_node_count([], rootdir=tmp_path) is None
    assert target_node_count(["tests"], rootdir=tmp_path) is None
    assert target_node_count(["tests/test_a.py"], rootdir=tmp_path) is None
    assert target_node_count(["tests/test_a.py", "tests/test_b.py"], rootdir=tmp_path) is None
    assert target_node_count(["tests/test_a.py", "tests/test_b.py::test_one"], rootdir=tmp_path) is None
    assert target_node_count(["tests/test_*.py::test_one"], rootdir=tmp_path) is None

    # Explicit `::` node IDs cap workers to the number of distinct node IDs.
    assert target_node_count(["tests/test_a.py::test_one"], rootdir=tmp_path) == 1
    assert target_node_count(["tests/test_a.py::test_one", "tests/test_a.py::test_two"], rootdir=tmp_path) == 2
    assert target_node_count(["tests/test_a.py::test_one", "tests/test_a.py::test_one"], rootdir=tmp_path) == 1

    assert auto_worker_count({}, cpus=24, target_nodes=1) == 1
    assert auto_worker_count({}, cpus=24, target_nodes=2) == 2
    assert auto_worker_count({}, cpus=24, target_nodes=20) == 12


def test_workers_bypass_the_userland_port_proxy_when_the_container_ip_answers() -> None:
    runner = FakeDocker()
    seen: list[tuple[str, int]] = []

    def inspect(command, **kwargs):
        if command[:2] == ["docker", "inspect"]:
            return subprocess.CompletedProcess(command, 0, stdout="172.17.0.9\n", stderr="")
        return runner(command, **kwargs)

    def reachable(address, timeout):
        seen.append(address)
        return True

    url = direct_postgres_url(
        "postgresql://postgres:postgres@127.0.0.1:49152/pdw",
        "pdw-tests-owned-123",
        runner=inspect,
        probe=reachable,
    )

    assert url == "postgresql://postgres:postgres@172.17.0.9:5432/pdw"
    assert seen == [("172.17.0.9", 5432)]


def test_the_published_port_stays_when_the_container_ip_is_unreachable() -> None:
    # Docker Desktop on macOS runs containers in a VM whose bridge IPs the host
    # cannot route to; the published port is the only way in there.
    def inspect(command, **kwargs):
        return subprocess.CompletedProcess(command, 0, stdout="172.17.0.9\n", stderr="")

    def unreachable(address, timeout):
        raise OSError("no route to host")

    url = "postgresql://postgres:postgres@127.0.0.1:49152/pdw"
    assert direct_postgres_url(url, "c", runner=inspect, probe=unreachable) == url


def test_the_published_port_stays_when_docker_reports_no_ip() -> None:
    def inspect(command, **kwargs):
        return subprocess.CompletedProcess(command, 1, stdout="", stderr="no such container")

    url = "postgresql://postgres:postgres@127.0.0.1:49152/pdw"
    assert direct_postgres_url(url, "c", runner=inspect, probe=lambda *_: True) == url


def test_tests_are_scheduled_longest_first_from_the_last_runs_durations() -> None:
    durations = {"a::slow": 20.0, "a::medium": 3.0, "b::fast": 0.01}

    order = sorted(
        ["b::fast", "b::new_unit", "a::medium", "c::new_db", "a::slow"],
        key=lambda nodeid: schedule_key(
            nodeid, requires_postgres=nodeid.endswith("_db"), durations=durations
        ),
    )

    # Measured tests longest first; a test with no history is assumed to cost
    # what a typical Postgres test or unit test does.
    assert order == ["a::slow", "a::medium", "c::new_db", "b::fast", "b::new_unit"]


def test_cold_go_suite_starts_before_ordinary_database_tests() -> None:
    """A fresh checkout has only the checked-in weights, which must name every share."""
    weights = ci_parts.load_weights()["tests"]
    database = schedule_key("new_db", requires_postgres=True, durations=weights)
    for share in range(1, GO_SUITE_SHARES + 1):
        go = f"tests/test_go_suite.py::test_the_go_suite_passes[share-{share}]"
        assert schedule_key(go, requires_postgres=False, durations=weights) < database


class _Needs:
    """Helpers and tests of each kind, in a class so that reading them here needs no database."""

    @staticmethod
    def policy():
        return os.environ.get("POSTGRES_DATABASE_URL")

    @staticmethod
    def unit():
        return "POSTGRES_DATABASE_URL"

    # Opened by name alone, with neither the variable nor a skip in sight.
    opens = staticmethod(lambda url: open_test_warehouse(url))
    provisions = staticmethod(lambda wh: provision_every_table(wh))


def test_a_test_reaching_a_provisioning_helper_is_found_by_its_code() -> None:
    assert template_provisioner(_Needs.provisions) is vars(warehouse_setup)["provision_every_table"]
    assert template_provisioner(_Needs.opens) is None


def test_every_way_to_reach_the_database_is_recognised() -> None:
    def url_fixture():
        return os.environ["POSTGRES_DATABASE_URL"]

    def through_a_fixture():
        return url_fixture()

    for test in (_Needs.opens, _Needs.provisions, through_a_fixture):
        assert callable_requires_postgres(test, include_root=False), test
    assert callable_requires_postgres(url_fixture)  # a fixture is asked about itself
    for test in (_Needs.policy, _Needs.unit):
        assert not callable_requires_postgres(test, include_root=False), test


def test_an_unrecognised_test_finds_no_database_in_any_mode() -> None:
    """Else it passes here on the shared database, slowly, and fails under --unit-only."""
    assert os.environ["POSTGRES_DATABASE_URL"] == UNMARKED_DATABASE_URL


@pytest.mark.parametrize(
    ("database", "namespace", "other_helper", "builds_schema", "calls", "built"),
    [
        ("slot", "ns", False, False, 1, 0),  # served by the template
        ("slot", "ns", False, False, 2, 1),  # a second call on it: ensuring twice is a test's own subject
        ("slot", "ns", True, False, 1, None),  # the test reaches two helpers, or the runner saw none
        ("other", "ns", False, False, 1, None),  # a database of its own
        ("slot", "ns2", False, False, 1, None),  # a second warehouse beside the slot's
        ("other", "ns", False, True, 1, 1),
        ("slot", "ns", True, True, 1, 1),
    ],
)
def test_a_helper_builds_a_schema_only_where_the_test_says_why(
    monkeypatch, database, namespace, other_helper, builds_schema, calls, built
) -> None:
    runs = []
    helper = provisions_template(runs.append)
    active = ActiveDatabase(
        name="slot", provisioner=None if other_helper else helper, namespace="ns", builds_schema=builds_schema
    )
    monkeypatch.setattr(local_test_runtime, "_active", active)
    warehouse = SimpleNamespace(
        schema_namespace=namespace, _connection=SimpleNamespace(info=SimpleNamespace(dbname=database))
    )
    if built is None:
        with pytest.raises(AssertionError, match="builds_schema"):
            helper(warehouse)
        assert runs == []
        return
    for _ in range(calls):
        helper(warehouse)
    assert len(runs) == built


def test_a_helper_builds_in_a_run_without_slots(monkeypatch) -> None:
    runs = []
    monkeypatch.setattr(local_test_runtime, "_active", None)
    provisions_template(runs.append)("warehouse")
    assert runs == ["warehouse"]


def test_disposable_databases_clone_a_template_per_test_and_drop_it() -> None:
    import psycopg2

    url = _owned_postgres_url()
    databases = DisposableDatabases.create(url, worker="gw998")
    try:
        first = databases.clone(databases.template_for(None))
        second = databases.clone(databases.template_for(None))
        assert first != second
        connection = psycopg2.connect(first)
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT extname FROM pg_extension")
                assert POSTGRES_EXTENSIONS <= {row[0] for row in cursor.fetchall()}
                cursor.execute("CREATE TABLE left_behind (id int)")
            connection.commit()
        finally:
            connection.close()
        databases.drop(first)
        databases.drop(second)
        assert databases.existing() == []
    finally:
        databases.close()


def test_a_full_template_is_built_once_by_its_own_helper() -> None:
    built: list[str] = []

    def provision(warehouse) -> None:
        built.append(warehouse.schema_namespace)
        warehouse._raw_command(f'CREATE SCHEMA "{warehouse.schema_namespace}_marker"')

    helper = provisions_template(provision)
    databases = DisposableDatabases.create(_owned_postgres_url(), worker="gw997")
    try:
        template = databases.template_for(helper)
        assert databases.template_for(helper) == template
        assert built == [databases.namespace]
        clone = databases.clone(template)
        import psycopg2

        connection = psycopg2.connect(clone)
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (f"{databases.namespace}_marker",))
                assert cursor.fetchone() == (1,)
        finally:
            connection.close()
        databases.drop(clone)
    finally:
        databases.close()


def test_only_so_many_suites_own_a_postgres_on_one_host_at_once(tmp_path) -> None:
    """2026-11-11 on mew-dev: about ten agents' suites ran at once, load hit
    190, a single `docker run` took 69 s, every suite's Postgres missed its
    readiness timeout, and their ~7 GB of writes each landed on the disk the
    production warehouse reads from. A suite now takes one of a few host-wide
    slots before it starts its Postgres, and waits for one when all are held.
    """
    clock = [0.0]

    def sleep(seconds: float) -> None:
        clock[0] += seconds

    first = SuiteSlots(tmp_path, slots=1, sleep=sleep, monotonic=lambda: clock[0], wait_seconds=60)
    second = SuiteSlots(tmp_path, slots=1, sleep=sleep, monotonic=lambda: clock[0], wait_seconds=60)
    first.acquire()
    with pytest.raises(LocalTestStartupError, match="PDW_TEST_MAX_SUITES"):
        second.acquire()
    assert clock[0] >= 60, "the second suite waited for a slot before giving up"

    first.release()
    second.acquire()  # the freed slot is taken at once
    second.release()


def test_suite_slots_scale_with_host_capacity_and_honor_env_override(monkeypatch) -> None:
    from tests import local_test_runtime as runtime_mod
    from tests.local_test_runtime import default_max_suites

    gib = 1024**3
    assert default_max_suites(cpus=24, total_bytes=20 * gib) == 3
    assert default_max_suites(cpus=4, total_bytes=16 * gib) == 3
    monkeypatch.setattr(runtime_mod, "total_memory_bytes", lambda: None)
    assert default_max_suites(cpus=48) == 3
    assert default_max_suites(cpus=32, total_bytes=64 * gib) == 4
    assert default_max_suites(cpus=48, total_bytes=96 * gib) == 6
    assert default_max_suites(cpus=48, total_bytes=125 * gib) == 6
    assert SuiteSlots.from_env({}, cpus=24, total_bytes=20 * gib)._slots == 3
    assert SuiteSlots.from_env({}, cpus=48, total_bytes=125 * gib)._slots == 6
    assert SuiteSlots.from_env({"PDW_TEST_MAX_SUITES": "5"}, cpus=48, total_bytes=125 * gib)._slots == 5
    assert SuiteSlots.from_env({"PDW_TEST_MAX_SUITES": "2"}, cpus=24, total_bytes=20 * gib)._slots == 2


def test_a_suite_holds_its_slot_from_before_docker_run_until_close() -> None:
    docker = FakeDocker()
    slots = FakeSlots()
    env: dict[str, str] = {}
    postgres = runtime(env, docker, suite_slots=slots)

    postgres.start()
    assert slots.events == ["acquire"]
    postgres.close()
    assert slots.events == ["acquire", "release"]


def test_a_configured_database_url_takes_no_slot() -> None:
    slots = FakeSlots()
    postgres = runtime({"POSTGRES_DATABASE_URL": "postgresql://configured.example/pdw"}, FakeDocker(), suite_slots=slots)
    postgres.start()
    postgres.close()
    assert slots.events == []


def test_persistent_postgres_reuses_healthy_matching_container_and_recreates_on_drift(tmp_path, monkeypatch) -> None:
    from tests import local_test_runtime as runtime_mod
    from tests.local_test_runtime import PERSISTENT_PG_LABEL, persistent_postgres_enabled

    # Fix host capacity to a small host (mew-dev: 24c / 20 GiB) so the default
    # 3g tmpfs / 4096m cgroup assertion is deterministic on any machine.
    monkeypatch.setattr(runtime_mod, "host_cpu_count", lambda: 24)
    monkeypatch.setattr(runtime_mod, "total_memory_bytes", lambda: 20 * 1024**3)

    assert persistent_postgres_enabled({}) is True
    assert persistent_postgres_enabled({"CI": "true"}) is False
    assert persistent_postgres_enabled({"PDW_TEST_PG_EPHEMERAL": "1"}) is False
    assert persistent_postgres_enabled({"PDW_TEST_PG_PERSISTENT": "0"}) is False
    assert persistent_postgres_enabled({"CI": "true", "PDW_TEST_PG_PERSISTENT": "1"}) is True

    class FakePersistentConn:
        def __init__(self) -> None:
            self.autocommit = False

        def cursor(self):
            class Cur:
                def __enter__(self_c):
                    return self_c

                def __exit__(self_c, *_exc):
                    return None

                def execute(self_c, sql, params=None):
                    self_c._sql = str(sql)

                def fetchone(self_c):
                    return (1,)

                def fetchall(self_c):
                    if "pg_extension" in self_c._sql:
                        return [(ext,) for ext in sorted(POSTGRES_EXTENSIONS)]
                    return []

            return Cur()

        def close(self) -> None:
            pass

    state = {"running": False, "label": "", "image_id": "sha256:aaa"}
    calls: list[list[str]] = []

    def fake_runner(command, **kwargs):
        cmd = list(command)
        calls.append(cmd)
        if cmd == ["docker", "info"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if cmd[:3] == ["docker", "image", "inspect"]:
            return subprocess.CompletedProcess(cmd, 0, stdout=state["image_id"] + "\n", stderr="")
        if cmd[:2] == ["docker", "inspect"]:
            if not state["running"]:
                return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="no such container")
            return subprocess.CompletedProcess(cmd, 0, stdout=f"true {state['label']}\n", stderr="")
        if cmd[:2] == ["docker", "run"]:
            state["running"] = True
            for i, arg in enumerate(cmd):
                if arg == "--label" and i + 1 < len(cmd) and cmd[i + 1].startswith(f"{PERSISTENT_PG_LABEL}="):
                    state["label"] = cmd[i + 1].split("=", 1)[1]
            return subprocess.CompletedProcess(cmd, 0, stdout="cid\n", stderr="")
        if cmd[:2] == ["docker", "port"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="127.0.0.1:15433\n", stderr="")
        if cmd[:2] == ["docker", "exec"] or cmd[:2] == ["docker", "logs"]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="not ready")
        if cmd[:3] == ["docker", "rm", "-f"] and cmd[-1] != "pdw-dbfix-unit":
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if cmd[:3] == ["docker", "rm", "-f"]:
            state["running"] = False
            state["label"] = ""
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected command: {cmd}")

    env1 = {"PDW_TEST_PG_CONTAINER": "pdw-dbfix-unit"}
    slots1 = FakeSlots()
    rt1 = PostgresTestRuntime(
        env=env1,
        runner=fake_runner,
        which=lambda x: f"/usr/bin/{x}",
        sleep=lambda _: None,
        suite_slots=slots1,
        connect=lambda *_a, **_kw: FakePersistentConn(),
        persistent=True,
        lock_dir=tmp_path,
    )
    assert rt1.start() == "postgresql://postgres:postgres@127.0.0.1:15433/pdw"
    assert rt1.reused_persistent is False
    run_cmd = next(c for c in calls if c[:2] == ["docker", "run"])
    assert "--tmpfs" in run_cmd
    assert "/var/lib/postgresql:rw,size=3g" in run_cmd
    # tmpfs pages are charged to the cgroup: the cap covers them plus Postgres.
    assert run_cmd[run_cmd.index("--memory") + 1] == "4096m"
    assert run_cmd[run_cmd.index("--shm-size") + 1] == "256m"
    assert "autovacuum=off" in run_cmd
    assert "io_method=sync" in run_cmd
    assert "wal_level=minimal" in run_cmd
    assert "max_wal_senders=0" in run_cmd
    # The run is named, and the name is handed to workers.
    assert re.fullmatch(r"[0-9a-f]{8}", env1["PDW_TEST_RUN_ID"])
    rt1.close()
    # Persistent container is NOT removed on close, but slot IS released.
    assert not any(c[:3] == ["docker", "rm", "-f"] for c in calls)
    assert slots1.events == ["acquire", "release"]

    # Second run with same image digest reuses without docker run.
    calls.clear()
    env2 = {"PDW_TEST_PG_CONTAINER": "pdw-dbfix-unit"}
    rt2 = PostgresTestRuntime(
        env=env2,
        runner=fake_runner,
        which=lambda x: f"/usr/bin/{x}",
        sleep=lambda _: None,
        suite_slots=FakeSlots(),
        connect=lambda *_a, **_kw: FakePersistentConn(),
        persistent=True,
        lock_dir=tmp_path,
    )
    assert rt2.start() == "postgresql://postgres:postgres@127.0.0.1:15433/pdw"
    assert rt2.reused_persistent is True
    assert not any(c[:2] == ["docker", "run"] for c in calls)
    rt2.close()

    # Third run with new image digest recreates the container.
    calls.clear()
    state["image_id"] = "sha256:bbb"
    env3 = {"PDW_TEST_PG_CONTAINER": "pdw-dbfix-unit"}
    rt3 = PostgresTestRuntime(
        env=env3,
        runner=fake_runner,
        which=lambda x: f"/usr/bin/{x}",
        sleep=lambda _: None,
        suite_slots=FakeSlots(),
        connect=lambda *_a, **_kw: FakePersistentConn(),
        persistent=True,
        lock_dir=tmp_path,
    )
    assert rt3.start() == "postgresql://postgres:postgres@127.0.0.1:15433/pdw"
    assert rt3.reused_persistent is False
    assert any(c[:3] == ["docker", "rm", "-f"] for c in calls)
    assert any(c[:2] == ["docker", "run"] for c in calls)
    rt3.close()

    # A drifted container another live run still uses is never replaced:
    # this run gets an ephemeral container of its own instead.
    from tests.local_test_runtime import hold_run_lock

    calls.clear()
    state["image_id"] = "sha256:ccc"
    live = hold_run_lock(tmp_path, "0badc0de")
    try:
        rt4 = PostgresTestRuntime(
            env={"PDW_TEST_PG_CONTAINER": "pdw-dbfix-unit"},
            runner=fake_runner,
            which=lambda x: f"/usr/bin/{x}",
            sleep=lambda _: None,
            suite_slots=FakeSlots(),
            connect=lambda *_a, **_kw: FakePersistentConn(),
            persistent=True,
            lock_dir=tmp_path,
            name_factory=lambda: "pdw-tests-ephemeral-1",
            readiness_timeout_seconds=0,
        )
        try:
            rt4.start()
        except LocalTestStartupError:
            pass  # the fake ephemeral container never answers pg_isready
        assert not any(c[:3] == ["docker", "rm", "-f"] and c[-1] == "pdw-dbfix-unit" for c in calls)
        ephemeral = [c for c in calls if c[:2] == ["docker", "run"]]
        assert ephemeral and "pdw-tests-ephemeral-1" in ephemeral[0]
        rt4.close()
    finally:
        os.close(live)


def test_warm_slot_resets_dirty_tables_triggers_sequences_and_reclones_on_ddl() -> None:
    import psycopg2

    def provision(warehouse) -> None:
        ns = warehouse.schema_namespace
        warehouse._raw_command(f'CREATE SCHEMA "{ns}_app"')
        warehouse._raw_command(f'CREATE SEQUENCE "{ns}_app".item_seq')
        warehouse._raw_command(
            f'CREATE TABLE "{ns}_app".items (id bigint DEFAULT nextval(\'"{ns}_app".item_seq\'), body text)'
        )
        warehouse._raw_command(
            f'CREATE TABLE "{ns}_app".seeded (id int primary key, val text); '
            f'INSERT INTO "{ns}_app".seeded VALUES (1, \'initial\')'
        )
        # Append-only trigger that refuses normal DELETE (like base_feed.item_versions).
        warehouse._raw_command(
            f'CREATE FUNCTION "{ns}_app".deny_delete() RETURNS trigger LANGUAGE plpgsql AS $$ '
            f"BEGIN RAISE EXCEPTION 'append-only'; END; $$; "
            f'CREATE TRIGGER items_append_only BEFORE DELETE ON "{ns}_app".items '
            f'FOR EACH ROW EXECUTE FUNCTION "{ns}_app".deny_delete()'
        )

    helper = provisions_template(provision)
    databases = DisposableDatabases.create(_owned_postgres_url(), worker="gw996")
    try:
        tmpl = databases.template_for(helper)
        ns = databases.namespace

        # First test: inserts a row, advances sequence, triggers append-only guard.
        url1 = databases.acquire_slot(tmpl)
        conn = psycopg2.connect(url1)
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute(f'INSERT INTO "{ns}_app".items (body) VALUES (\'hello\') RETURNING id')
                assert cur.fetchone() == (1,)
                with pytest.raises(psycopg2.Error, match="append-only"):
                    cur.execute(f'DELETE FROM "{ns}_app".items')
        finally:
            conn.close()
        databases.release_slot(url1)

        # Second test reuses the EXACT same warm slot DB, now empty with sequence restarted.
        url2 = databases.acquire_slot(tmpl)
        assert url2 == url1
        conn = psycopg2.connect(url2)
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute(f'SELECT count(*) FROM "{ns}_app".items')
                assert cur.fetchone() == (0,)
                cur.execute(f'INSERT INTO "{ns}_app".items (body) VALUES (\'again\') RETURNING id')
                assert cur.fetchone() == (1,)
                cur.execute(f'SELECT val FROM "{ns}_app".seeded WHERE id = 1')
                assert cur.fetchone() == ("initial",)
                # Now mutate DDL: slot must be discarded and re-cloned.
                cur.execute(f'CREATE TABLE "{ns}_app".extra_ddl (x int)')
        finally:
            conn.close()
        databases.release_slot(url2)

        url3 = databases.acquire_slot(tmpl)
        assert url3 != url2
        conn = psycopg2.connect(url3)
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass(%s)", (f'"{ns}_app".extra_ddl',))
                assert cur.fetchone() == (None,)
                # Mutate seeded row: slot must be discarded and re-cloned.
                cur.execute(f'UPDATE "{ns}_app".seeded SET val = \'mutated\' WHERE id = 1')
        finally:
            conn.close()
        databases.release_slot(url3)

        url4 = databases.acquire_slot(tmpl)
        assert url4 != url3
        conn = psycopg2.connect(url4)
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute(f'SELECT val FROM "{ns}_app".seeded WHERE id = 1')
                assert cur.fetchone() == ("initial",)
        finally:
            conn.close()
        databases.release_slot(url4)
    finally:
        databases.close()


def _unique_worker() -> str:
    # A pseudo-worker per test: parametrized cases run concurrently under
    # xdist and must not share database names.
    return f"gw{900000 + uuid.uuid4().int % 99999}"


def _warm_slot_fixture_template(databases):
    def provision(warehouse) -> None:
        ns = warehouse.schema_namespace
        warehouse._raw_command(f'CREATE SCHEMA "{ns}_app"')
        warehouse._raw_command(f'CREATE TYPE "{ns}_app".tier AS ENUM (\'a\', \'b\')')
        warehouse._raw_command(f'CREATE SEQUENCE "{ns}_app".seeded_seq')
        warehouse._raw_command(
            f'CREATE TABLE "{ns}_app".seeded (id bigint PRIMARY KEY DEFAULT nextval(\'"{ns}_app".seeded_seq\'), '
            f"val text NOT NULL DEFAULT 'x')"
        )
        warehouse._raw_command(f'INSERT INTO "{ns}_app".seeded (val) VALUES (\'one\'), (\'two\')')
        warehouse._raw_command(f'CREATE TABLE "{ns}_app".items (id bigserial PRIMARY KEY, body text)')
        warehouse._raw_command(
            f'CREATE FUNCTION "{ns}_app".answer() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$'
        )
        warehouse._raw_command(f'CREATE VIEW "{ns}_app".item_bodies AS SELECT body FROM "{ns}_app".items')

    return databases.template_for(provisions_template(provision))


def _run_sql(url: str, *statements: str):
    import psycopg2

    conn = psycopg2.connect(url)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            result = None
            for statement in statements:
                cur.execute(statement)
                result = cur.fetchall() if cur.description else None
            return result
    finally:
        conn.close()


# Each mutation is one the prototype's five-part fingerprint (names, relkind,
# column count, check count, trigger names) did not see, so a reused slot
# would have handed the next test a different schema than its template.
_UNDETECTED_BY_A_NAME_FINGERPRINT = {
    "replace_function_body": 'CREATE OR REPLACE FUNCTION "{ns}_app".answer() RETURNS int LANGUAGE sql AS $$ SELECT 2 $$',
    "replace_view": 'CREATE OR REPLACE VIEW "{ns}_app".item_bodies AS SELECT upper(body) AS body FROM "{ns}_app".items',
    "comment": 'COMMENT ON TABLE "{ns}_app".items IS \'changed\'',
    "column_default": 'ALTER TABLE "{ns}_app".seeded ALTER COLUMN val SET DEFAULT \'y\'',
    "column_not_null": 'ALTER TABLE "{ns}_app".items ALTER COLUMN body SET NOT NULL',
    "column_rename": 'ALTER TABLE "{ns}_app".items RENAME COLUMN body TO text_body',
    "enum_value": 'ALTER TYPE "{ns}_app".tier ADD VALUE \'c\'',
    "analyze": 'INSERT INTO "{ns}_app".items (body) SELECT g::text FROM generate_series(1, 50) g; ANALYZE "{ns}_app".items',
    "grant": 'GRANT SELECT ON "{ns}_app".items TO PUBLIC',
    "drop_view": 'DROP VIEW "{ns}_app".item_bodies',
    "index": 'CREATE INDEX ON "{ns}_app".items (body)',
    "database_setting": "ALTER DATABASE {db} SET work_mem = '3MB'",
}


@pytest.mark.parametrize("mutation", sorted(_UNDETECTED_BY_A_NAME_FINGERPRINT))
@pytest.mark.parametrize("earlier_tests", [0, 2])
def test_a_warm_slot_is_recloned_after_any_catalog_change(mutation: str, earlier_tests: int) -> None:
    databases = DisposableDatabases.create(_owned_postgres_url(), worker=_unique_worker())
    try:
        template = _warm_slot_fixture_template(databases)
        ns = databases.namespace
        first = databases.acquire_slot(template)
        for _ in range(earlier_tests):
            _run_sql(first, f'INSERT INTO "{ns}_app".items (body) VALUES (\'a\')')
            databases.release_slot(first)
            assert databases.acquire_slot(template) == first
        db = first.rsplit("/", 1)[1]
        _run_sql(first, _UNDETECTED_BY_A_NAME_FINGERPRINT[mutation].format(ns=ns, db=f'"{db}"'))
        databases.release_slot(first)

        second = databases.acquire_slot(template)
        assert second != first, f"{mutation} left the slot in place"
        assert _run_sql(second, f'SELECT "{ns}_app".answer()') == [(1,)]
        assert _run_sql(second, f"SELECT count(*) FROM pg_description d JOIN pg_class c ON c.oid = d.objoid "
                                f"WHERE c.relname = 'items'") == [(0,)]
        databases.release_slot(second)
    finally:
        databases.close()


def test_only_a_test_that_wrote_a_catalog_row_costs_a_scan_of_every_catalog(monkeypatch) -> None:
    scans = []
    real = local_test_runtime._catalog_state
    monkeypatch.setattr(
        local_test_runtime, "_catalog_state", lambda *a, **k: scans.append(k.get("prepared")) or real(*a, **k)
    )
    databases = DisposableDatabases.create(_owned_postgres_url(), worker=_unique_worker())
    try:
        template = _warm_slot_fixture_template(databases)
        ns = databases.namespace
        slot = databases.acquire_slot(template)
        scans.clear()
        insert = f'INSERT INTO "{ns}_app".items (body) VALUES (\'a\')'
        for _ in range(2):  # a new clone, then one this worker reset itself
            _run_sql(slot, insert)
            databases.release_slot(slot)
            assert databases.acquire_slot(template) == slot
            # What a second of idling does: report whatever this session still holds back.
            with databases._slot_by_url[slot].conn.cursor() as cursor:
                cursor.execute("SELECT pg_stat_force_next_flush()")
        assert scans == ["_pdw_shared_state"] * 2
        # A temporary table writes catalog rows, which go with its session.
        _run_sql(slot, "CREATE TEMP TABLE scratch (x int)")
        databases.release_slot(slot)
        assert databases.acquire_slot(template) == slot
        assert scans[2:] == ["_pdw_catalog_state"]
        # Counters somebody else reset prove nothing.
        _run_sql(slot, f'COMMENT ON TABLE "{ns}_app".items IS \'changed\'')
        _run_sql(slot, "SELECT pg_stat_reset()")
        databases.release_slot(slot)
        assert databases.acquire_slot(template) != slot
    finally:
        databases.close()


def test_a_warm_slot_restores_seeded_sequences_and_keeps_plain_dml_warm() -> None:
    databases = DisposableDatabases.create(_owned_postgres_url(), worker=_unique_worker())
    try:
        template = _warm_slot_fixture_template(databases)
        ns = databases.namespace
        first = databases.acquire_slot(template)
        _run_sql(
            first,
            f'INSERT INTO "{ns}_app".items (body) VALUES (\'a\'), (\'b\')',
            # A sequence the template advanced, advanced further by the test.
            f'SELECT nextval(\'"{ns}_app".seeded_seq\')',
            # A temporary table lives and dies with its backend.
            "CREATE TEMP TABLE scratch (x int)",
            "INSERT INTO scratch VALUES (1)",
        )
        databases.release_slot(first)

        second = databases.acquire_slot(template)
        assert second == first, "plain DML and a temp table must not cost a re-clone"
        assert _run_sql(second, f'SELECT count(*) FROM "{ns}_app".items') == [(0,)]
        assert _run_sql(second, f'INSERT INTO "{ns}_app".items (body) VALUES (\'c\') RETURNING id') == [(1,)]
        # The seeded table's sequence is back where the template left it (2),
        # not restarted at 1 — a restart would collide with seeded id 1.
        assert _run_sql(second, f'INSERT INTO "{ns}_app".seeded (val) VALUES (\'three\') RETURNING id') == [(3,)]
        databases.release_slot(second)

        third = databases.acquire_slot(template)
        assert third != second, "the insert into a seeded table re-clones"
        assert _run_sql(third, f'SELECT id, val FROM "{ns}_app".seeded ORDER BY id') == [(1, "one"), (2, "two")]
        databases.release_slot(third)
    finally:
        databases.close()


@pytest.mark.parametrize("terminated,still_listed,ended", [(True, 0, True), (None, 0, True), (False, 0, True), (False, 1, False)])
def test_a_session_that_ended_before_its_signal_does_not_cost_the_slot(terminated, still_listed, ended) -> None:
    # pg_terminate_backend says false for a session that is already gone and
    # for one that would not go; only the second leaves the slot unclean.
    class Cursor:
        answers = [(terminated,), (still_listed,)]

        def execute(self, _sql) -> None:
            pass

        def fetchone(self):
            return self.answers.pop(0)

    assert local_test_runtime._end_other_sessions(Cursor()) is ended


def test_other_sessions_cannot_take_the_parallel_workers_a_test_reserves() -> None:
    import psycopg2

    if local_test_runtime.active_database() is None:
        pytest.skip("a configured POSTGRES_DATABASE_URL holds no workers back")
    connection = psycopg2.connect(_owned_postgres_url())
    connection.autocommit = True

    def workers(cursor) -> tuple[int, int]:
        cursor.execute("EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(*) FROM shared_out")
        gather = cursor.fetchone()[0][0]["Plan"]["Plans"][0]
        return gather["Workers Planned"], gather["Workers Launched"]

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "CREATE TABLE shared_out AS SELECT generate_series(1, 1000) AS n;"
                " ALTER TABLE shared_out SET (parallel_workers = 8);"
                " SET max_parallel_workers_per_gather = 8; SET parallel_setup_cost = 0;"
                " SET parallel_tuple_cost = 0"
            )
            planned, launched = workers(cursor)
            assert planned > local_test_runtime.SHARED_PARALLEL_WORKERS >= launched
            with local_test_runtime.reserved_parallel_workers(cursor):
                assert workers(cursor)[1] >= local_test_runtime.RESERVED_PARALLEL_WORKERS
            assert workers(cursor)[1] <= local_test_runtime.SHARED_PARALLEL_WORKERS
    finally:
        connection.close()


def test_the_collector_drops_old_templates_staging_and_dead_runs_and_keeps_the_rest() -> None:
    from tests.local_test_runtime import plan_collection

    hour = 3600
    mb = 1024 * 1024
    databases = [
        ("pdw_tmpl_ctor_old", 20 * mb, 7 * hour),  # past the TTL
        ("pdw_tmpl_ctor_cur", 20 * mb, 30),
        ("pdw_tmpl_p_unseen", 20 * mb, None),  # ledger has no row yet: just built
        ("pdw_tb_0123456789ab", 5 * mb, None),  # a crashed builder's staging copy
        ("pdw_rdeadbeef_gw0", 8 * mb, None),  # a run that crashed
        ("pdw_rdeadbeef_gw0_s1", 8 * mb, None),
        ("pdw_rfeedface_gw3", 8 * mb, None),  # a live run
        ("pdw", 8 * mb, None),
        ("pdw_gw1", 8 * mb, None),  # an ephemeral-mode name: never ours to drop
    ]
    doomed = plan_collection(
        databases, ttl=6 * hour, budget=10**12, run_alive=lambda run_id: run_id == "feedface"
    )
    assert sorted(doomed) == sorted(
        ["pdw_tmpl_ctor_old", "pdw_tb_0123456789ab", "pdw_rdeadbeef_gw0", "pdw_rdeadbeef_gw0_s1"]
    )
    # keep= protects what this run is about to use, staging included.
    assert "pdw_tb_0123456789ab" not in plan_collection(
        databases, ttl=6 * hour, budget=10**12, keep=frozenset({"pdw_tb_0123456789ab"}), run_alive=lambda _: True
    )


def test_over_budget_the_collector_evicts_least_recently_used_idle_templates_only() -> None:
    from tests.local_test_runtime import TEMPLATE_MIN_IDLE_SECONDS, plan_collection

    mb = 1024 * 1024
    idle = TEMPLATE_MIN_IDLE_SECONDS
    databases = [
        ("pdw_tmpl_a", 100 * mb, idle + 50),  # oldest
        ("pdw_tmpl_b", 100 * mb, idle + 10),
        ("pdw_tmpl_c", 100 * mb, idle - 1),  # used too recently to evict
        ("pdw_tmpl_d", 100 * mb, 0),
    ]
    # 400 MB against a 250 MB budget: evict the oldest until under it.
    assert plan_collection(databases, ttl=10**9, budget=250 * mb, run_alive=lambda _: True) == [
        "pdw_tmpl_a",
        "pdw_tmpl_b",
    ]
    # Even if still over budget, recently used templates stay.
    assert plan_collection(databases, ttl=10**9, budget=0, run_alive=lambda _: True) == [
        "pdw_tmpl_a",
        "pdw_tmpl_b",
    ]


def test_a_run_is_alive_exactly_while_its_lock_is_held(tmp_path) -> None:
    from tests.local_test_runtime import any_run_alive, hold_run_lock, run_is_alive, run_lock_path

    assert run_is_alive(tmp_path, "abcd1234") is False
    assert any_run_alive(tmp_path) is False
    fd = hold_run_lock(tmp_path, "abcd1234")
    try:
        assert run_is_alive(tmp_path, "abcd1234") is True
        assert any_run_alive(tmp_path) is True
    finally:
        os.close(fd)
    assert run_is_alive(tmp_path, "abcd1234") is False
    # Checking a dead run removes its lock file.
    assert not run_lock_path(tmp_path, "abcd1234").exists()


def test_the_collector_drops_a_dead_runs_databases_in_the_real_cluster() -> None:
    from pathlib import Path

    import psycopg2

    from tests.local_test_runtime import (
        DEFAULT_PERSISTENT_LOCK_DIR,
        TEMPLATE_GC_LOCK_KEY,
        collect_stale_templates,
        hold_run_lock,
    )

    # The real lock directory: with any other, this run (and every other live
    # run sharing the cluster) would look dead and lose its databases.
    lock_dir = Path(os.environ.get("PDW_TEST_PG_LOCK_DIR", DEFAULT_PERSISTENT_LOCK_DIR))
    url = _owned_postgres_url()
    admin_url = url.rsplit("/", 1)[0] + "/postgres"
    dead, live = uuid.uuid4().hex[:8], uuid.uuid4().hex[:8]
    names = [f"pdw_r{dead}_gw0", f"pdw_r{live}_gw0"]
    conn = psycopg2.connect(admin_url)
    conn.autocommit = True
    fd = hold_run_lock(lock_dir, live)
    try:
        with conn.cursor() as cursor:
            # Held from before the databases exist, so another run's collector
            # on this server cannot drop the dead one first. This session may
            # take it again.
            cursor.execute("SELECT pg_advisory_lock(%s)", (TEMPLATE_GC_LOCK_KEY,))
            for name in names:
                cursor.execute(f'CREATE DATABASE "{name}" TEMPLATE template0')
            # Other workers' template builds hold the lock shared; a startup
            # round would skip, this one waits its turn.
            vacuums = "SELECT pg_stat_get_vacuum_count('pg_catalog.pg_shdepend'::regclass)"
            cursor.execute(vacuums)
            vacuumed = cursor.fetchone()[0]
            dropped = collect_stale_templates(cursor, lock_dir=lock_dir, env={}, wait=True)
            # Or the shared catalogs grow with every clone until the tmpfs is full.
            cursor.execute("SELECT pg_stat_force_next_flush()")
            cursor.execute(vacuums)
            assert cursor.fetchone()[0] > vacuumed
            cursor.execute("SELECT datname FROM pg_database WHERE datname = ANY(%s)", (names,))
            remaining = {row[0] for row in cursor.fetchall()}
        assert f"pdw_r{dead}_gw0" in dropped
        assert remaining == {f"pdw_r{live}_gw0"}
    finally:
        os.close(fd)
        with conn.cursor() as cursor:
            for name in names:
                cursor.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        conn.close()


def test_shared_memory_holds_the_bm25_cache_inside_the_containers_memory_cap(monkeypatch) -> None:
    """Docker's own 64 MB held one pg_textsearch cache's segments only up to
    30 MB of them: the next two are 16 MB each."""
    from tests import local_test_runtime
    from tests.local_test_runtime import _persistent_memory_limit, _shm_size

    def megabytes(size: str) -> int:
        return int(size.removesuffix("m"))

    assert _shm_size(None) == "256m"
    assert _shm_size("3g") == "256m"
    assert _shm_size("12g") == "512m"
    for tmpfs, tmpfs_mb in ((None, 0), ("1536m", 1536), ("3g", 3072), ("6g", 6144), ("12g", 12288)):
        # /dev/shm is charged to the same cgroup: a full one must leave room.
        room = megabytes(_persistent_memory_limit({}, tmpfs)) - tmpfs_mb
        assert megabytes(_shm_size(tmpfs)) * 4 == room

    # A container made with another size is replaced once no run uses it.
    postgres = runtime({}, FakeDocker())
    monkeypatch.setattr(postgres, "_image_digest", lambda image: image)
    before = postgres._persistent_config_hash("image", "3g")
    monkeypatch.setattr(local_test_runtime, "_shm_size", lambda _tmpfs: "64m")
    assert postgres._persistent_config_hash("image", "3g") != before


def test_the_persistent_cgroup_cap_covers_the_tmpfs_plus_postgres_itself() -> None:
    from tests.local_test_runtime import (
        _persistent_memory_limit,
        _persistent_postgres_args,
        _persistent_tmpfs_size,
        warm_slots_per_worker,
    )

    gib = 1024**3
    assert _persistent_memory_limit({}, "3g") == "4096m"
    assert _persistent_memory_limit({}, "1536m") == "2560m"
    assert _persistent_memory_limit({}, "6g") == "8192m"
    assert _persistent_memory_limit({}, "12g") == "14336m"
    assert _persistent_memory_limit({}, None) == "1024m"
    assert _persistent_memory_limit({"PDW_TEST_PG_MEMORY": "6g"}, "3g") == "6g"

    # Small host (mew-dev 24c / 20 GiB) keeps conservative 3g / 300 / 64MB / 2 warm slots.
    assert _persistent_tmpfs_size({}, total_bytes=20 * gib) == "3g"
    small_args = _persistent_postgres_args(persistent=True, cpus=24, total_bytes=20 * gib)
    assert "max_connections=300" in small_args
    assert "shared_buffers=64MB" in small_args
    assert warm_slots_per_worker({}, total_bytes=20 * gib) == 2

    # Medium host (32c / 64 GiB) scales to 6g / 600 / 256MB / 4 warm slots.
    assert _persistent_tmpfs_size({}, total_bytes=64 * gib) == "6g"
    med_args = _persistent_postgres_args(persistent=True, cpus=32, total_bytes=64 * gib)
    assert "max_connections=600" in med_args
    assert "shared_buffers=256MB" in med_args
    assert warm_slots_per_worker({}, total_bytes=64 * gib) == 4

    # High-capacity host (48c / 125 GiB) scales to 12g / 600 / 256MB / 6 warm slots.
    assert _persistent_tmpfs_size({}, total_bytes=125 * gib) == "12g"
    large_args = _persistent_postgres_args(persistent=True, cpus=48, total_bytes=125 * gib)
    assert "max_connections=600" in large_args
    assert "shared_buffers=256MB" in large_args
    assert warm_slots_per_worker({}, total_bytes=125 * gib) == 6
    # Ephemeral containers keep 64MB shared_buffers inside their 1024m cgroup cap.
    assert "shared_buffers=64MB" in _persistent_postgres_args(persistent=False, cpus=48, total_bytes=125 * gib)

    # Explicit overrides always win.
    assert _persistent_tmpfs_size({"PDW_TEST_PG_TMPFS_SIZE": "4g"}, total_bytes=125 * gib) == "4g"
    assert _persistent_tmpfs_size({"PDW_TEST_PG_TMPFS_SIZE": "0"}, total_bytes=125 * gib) is None
    assert "max_connections=400" in _persistent_postgres_args(
        persistent=True, env={"PDW_TEST_PG_MAX_CONNECTIONS": "400"}, cpus=48, total_bytes=125 * gib
    )
    assert "max_connections=300" in _persistent_postgres_args(
        persistent=True, env={"PDW_TEST_PG_MAX_CONNECTIONS": "bogus"}, cpus=24, total_bytes=20 * gib
    )
    assert warm_slots_per_worker({"PDW_TEST_PG_TMPFS_SIZE": "3g"}, total_bytes=125 * gib) == 2
    assert warm_slots_per_worker({"PDW_TEST_WARM_SLOTS_PER_WORKER": "3"}, total_bytes=125 * gib) == 3


def test_the_template_hash_covers_every_file_under_src(tmp_path, monkeypatch) -> None:
    import tests.local_test_runtime as runtime

    (tmp_path / "src" / "pkg").mkdir(parents=True)
    (tmp_path / "tests").mkdir()
    for relpath in runtime._TEMPLATE_INFRA_RELPATHS:
        (tmp_path / relpath).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / relpath).write_text("x")
    module = tmp_path / "src" / "pkg" / "timeline_like.py"
    module.write_text("SQL = 'CREATE VIEW v AS SELECT 1'\n")
    data = tmp_path / "src" / "pkg" / "catalog.json"
    data.write_text("{}")
    monkeypatch.setattr(runtime, "_REPO_ROOT", tmp_path)

    def digest() -> str:
        runtime.warehouse_schema_hash.cache_clear()
        return runtime.warehouse_schema_hash()

    try:
        first = digest()
        module.write_text("SQL = 'CREATE VIEW v AS SELECT 2'\n")
        second = digest()
        data.write_text('{"a": 1}')
        third = digest()
        (tmp_path / "src" / "pkg" / "new_module.py").write_text("")
        fourth = digest()
        monkeypatch.setenv("PDW_QUERY_POSTGRES_ROLE", "other_role")
        fifth = digest()
        assert len({first, second, third, fourth, fifth}) == 5
        # bytecode caches are not inputs
        (tmp_path / "src" / "pkg" / "__pycache__").mkdir()
        (tmp_path / "src" / "pkg" / "__pycache__" / "x.cpython-312.pyc").write_bytes(b"\0")
        assert digest() == fifth
    finally:
        monkeypatch.undo()
        runtime.warehouse_schema_hash.cache_clear()


def test_source_tests_expose_their_database_helpers_to_the_runner() -> None:
    from pathlib import Path

    from tests import local_test_runtime, test_muse_conversation, test_pipeline_health, test_search_text_dated
    from tests import test_file_attachment_enrichment as attachments
    from tests import test_postgres_warehouse as postgres
    from tests import test_priority_benchmark, warehouse_setup
    from tests.warehouse_setup import provision_every_table

    # A local import hides the call from both template selection and cache invalidation.
    assert callable_requires_postgres(
        attachments.test_attachment_parent_timeline_lookup_sql_executes_against_timeline_events_for_every_source
    )
    assert template_provisioner(
        test_muse_conversation.test_a_partial_source_is_never_ok_and_turns_red_when_it_stops
    ) is provision_every_table
    assert template_provisioner(
        test_priority_benchmark.test_gmail_direct_demotion_synthetic_benchmark_cases
    ) is provision_every_table
    for test in (
        test_pipeline_health.test_slack_dm_landing_leaves_out_quiet_dms_waking_inside_their_poll_interval,
        postgres.test_slack_conversation_health_judges_dm_landing_latency,
        postgres.test_slack_conversation_health_reads_late_dms_as_late_and_quiet_dms_as_unknown,
    ):
        assert template_provisioner(test) is provision_every_table
    # A helper that calls another is keyed by both files.
    sources = local_test_runtime._provisioner_source_files(test_search_text_dated._provision_history.__wrapped__)
    assert Path(warehouse_setup.__file__).resolve() in sources


def test_a_provisioner_template_key_covers_the_test_helpers_it_calls() -> None:
    from pathlib import Path

    import tests.local_test_runtime as runtime
    from tests.warehouse_setup import provision_every_table

    files = runtime._provisioner_source_files(getattr(provision_every_table, "__wrapped__"))
    assert Path(runtime.__file__).resolve().parent / "warehouse_setup.py" in files
    # A helper's own module is part of its key: editing it builds a new template.
    key, shared = runtime._provisioner_template_key(provision_every_table)
    assert shared is True and len(key) == 12


def test_a_reset_slot_is_physically_fresh_no_dead_tuples_no_wal_no_counters() -> None:
    # A DELETE-based reset left dead tuples: the next test's scan pruned them
    # and wrote WAL, failing a Go test that asserts an idle refresh writes none.
    databases = DisposableDatabases.create(_owned_postgres_url(), worker=_unique_worker())
    try:
        template = _warm_slot_fixture_template(databases)
        ns = databases.namespace
        first = databases.acquire_slot(template)
        _run_sql(first, f'INSERT INTO "{ns}_app".items (body) SELECT g::text FROM generate_series(1, 500) g')
        databases.release_slot(first)

        second = databases.acquire_slot(template)
        assert second == first
        assert _run_sql(second, f"SELECT pg_relation_size(to_regclass('{ns}_app.items'))") == [(0,)]
        plan = _run_sql(second, f'EXPLAIN (ANALYZE, WAL, FORMAT JSON) DELETE FROM "{ns}_app".items')[0][0]
        assert plan[0]["Plan"].get("WAL Records", 0) == 0, plan
        assert _run_sql(
            second,
            f"SELECT n_tup_ins + n_tup_del FROM pg_stat_user_tables WHERE schemaname = '{ns}_app' AND relname = 'items'",
        ) == [(0,)]
        databases.release_slot(second)
    finally:
        databases.close()


def test_a_reset_truncates_tables_that_reference_a_dirty_one_and_reclones_if_one_is_seeded() -> None:
    def provision(warehouse) -> None:
        ns = warehouse.schema_namespace
        warehouse._raw_command(f'CREATE SCHEMA "{ns}_fk"')
        warehouse._raw_command(f'CREATE TABLE "{ns}_fk".parent (id int PRIMARY KEY)')
        warehouse._raw_command(f'CREATE TABLE "{ns}_fk".child (id int REFERENCES "{ns}_fk".parent (id))')
        warehouse._raw_command(f'CREATE TABLE "{ns}_fk".seeded_parent (id int PRIMARY KEY)')
        warehouse._raw_command(
            f'CREATE TABLE "{ns}_fk".seeded_child (id int REFERENCES "{ns}_fk".seeded_parent (id))')
        warehouse._raw_command(f'INSERT INTO "{ns}_fk".seeded_parent VALUES (1)')
        warehouse._raw_command(f'INSERT INTO "{ns}_fk".seeded_child VALUES (1)')

    databases = DisposableDatabases.create(_owned_postgres_url(), worker=_unique_worker())
    try:
        template = databases.template_for(provisions_template(provision))
        ns = databases.namespace
        first = databases.acquire_slot(template)
        _run_sql(first, f'INSERT INTO "{ns}_fk".parent VALUES (1)', f'INSERT INTO "{ns}_fk".child VALUES (1)')
        databases.release_slot(first)
        second = databases.acquire_slot(template)
        assert second == first
        assert _run_sql(second, f'SELECT (SELECT count(*) FROM "{ns}_fk".parent), (SELECT count(*) FROM "{ns}_fk".child)') == [(0, 0)]
        # Only the parent dirty: its referencing child (empty) joins the truncate.
        _run_sql(second, f'INSERT INTO "{ns}_fk".parent VALUES (2)')
        databases.release_slot(second)
        third = databases.acquire_slot(template)
        assert third == first
        assert _run_sql(third, f'SELECT count(*) FROM "{ns}_fk".parent') == [(0,)]
        # A dirty table a seeded table references: truncating would empty the
        # seeded rows, so the slot is cloned again instead.
        _run_sql(third, f'INSERT INTO "{ns}_fk".seeded_parent VALUES (2)')
        databases.release_slot(third)
        fourth = databases.acquire_slot(template)
        assert fourth != third
        assert _run_sql(fourth, f'SELECT id FROM "{ns}_fk".seeded_child') == [(1,)]
        databases.release_slot(fourth)
    finally:
        databases.close()


def test_warm_slot_recovers_when_its_persistent_helper_connection_is_terminated() -> None:
    databases = DisposableDatabases.create(_owned_postgres_url(), worker=_unique_worker())
    try:
        template = _warm_slot_fixture_template(databases)
        ns = databases.namespace
        first = databases.acquire_slot(template)
        # First release opens and prepares the slot's persistent helper connection.
        databases.release_slot(first)
        assert databases._slot_by_url[first].conn is not None

        second = databases.acquire_slot(template)
        assert second == first
        # Simulate a test that kills every other backend in its database (including
        # our idle helper connection) and then writes rows.
        _run_sql(
            second,
            "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity "
            "WHERE datname = current_database() AND pid <> pg_backend_pid()",
            f'INSERT INTO "{ns}_app".items (body) VALUES (\'after-kill\')',
        )
        databases.release_slot(second)

        third = databases.acquire_slot(template)
        assert third == first
        assert _run_sql(third, f'SELECT count(*) FROM "{ns}_app".items') == [(0,)]
        databases.release_slot(third)
    finally:
        databases.close()


@pytest.mark.parametrize("size,workers", [(13, 4), (12, 4), (3, 5), (0, 2), (5, 1)])
def test_worksteal_starts_the_longest_items_on_distinct_workers(size, workers):
    from tests.local_test_runtime import worksteal_order

    # xdist hands each worker floor(remaining items / remaining workers).
    pending = worksteal_order(list(range(size)), workers)
    starts = []
    assert sorted(pending) == list(range(size))
    for remaining in range(workers, 0, -1):
        count = len(pending) // remaining
        chunk, pending = pending[:count], pending[count:]
        assert chunk == sorted(chunk)
        if chunk:
            starts.append(chunk[0])
    assert sorted(starts) == list(range(min(workers, size)))


def test_reclone_reuses_template_snapshot_but_takes_a_new_xid_floor(monkeypatch):
    from unittest.mock import MagicMock
    from tests import local_test_runtime as runtime

    monkeypatch.setenv("PDW_TEST_WARM_SLOTS", "1")
    databases = DisposableDatabases(MagicMock(), "postgresql://localhost/test", "gw1", "ns")
    baseline = runtime._TemplateBaseline({}, {}, {})
    snapshot = MagicMock(return_value=(baseline, 10))
    monkeypatch.setattr(runtime, "_snapshot_template_baseline", snapshot)
    monkeypatch.setattr(runtime, "_next_xid", lambda cursor: 20)
    first = databases.acquire_slot("template")
    databases._discard_slot(databases._slot_by_url[first])
    second = databases.acquire_slot("template")
    assert second != first
    snapshot.assert_called_once_with(first)
    assert databases._slot_by_url[second].xid_floor == 20


def test_only_the_cloned_warehouse_can_skip_constructor_ddl(monkeypatch):
    from unittest.mock import patch
    from tests import conftest
    from tests.local_test_runtime import ActiveDatabase

    url = "postgresql://localhost/owned"
    active = ActiveDatabase(name="owned", namespace="pdw_test_tmpl_example", provisioner=None)
    monkeypatch.setattr(conftest, "active_database", lambda: active)
    with patch("personal_data_warehouse.postgres.PostgresWarehouse") as constructor:
        conftest.open_test_warehouse(url)
        constructor.assert_called_once_with(url, schema=active.namespace, initialize=False)
        conftest.open_test_warehouse(url)
        assert constructor.call_args.kwargs["initialize"]
        assert constructor.call_args.kwargs["schema"] != active.namespace
        active.namespace_taken = False
        conftest.open_test_warehouse("postgresql://localhost/another")
        assert constructor.call_args.kwargs["initialize"]
        active.namespace_taken = False
        active.fresh_db = True
        conftest.open_test_warehouse(url)
        assert constructor.call_args.kwargs["initialize"]


def test_terminal_summary_reports_worker_count_and_postgres_mode(monkeypatch) -> None:
    from types import SimpleNamespace
    from tests import conftest

    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    lines: list[str] = []
    reporter = SimpleNamespace(write_line=lines.append)
    stash = {conftest._XDIST_WORKERS: 4, conftest._POSTGRES_MODE: "owned-tmpfs"}
    config = SimpleNamespace(stash=stash)

    conftest.pytest_terminal_summary(reporter, 0, config)

    assert len(lines) == 1
    assert "4 xdist workers" in lines[0]
    assert "postgres=owned-tmpfs" in lines[0]

    # Workers themselves never duplicate the summary line.
    lines.clear()
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw0")
    conftest.pytest_terminal_summary(reporter, 0, config)
    assert lines == []
