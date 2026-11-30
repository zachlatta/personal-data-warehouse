from __future__ import annotations

from datetime import UTC, datetime, timedelta
import os
import subprocess
from urllib.parse import urlsplit, urlunsplit
import uuid

import pytest

from personal_data_warehouse.agent_runner import (
    AgentContainerConfig,
    AgentRunEvent,
    AgentRunRequest,
    AgentRunResult,
)
from tests.local_test_runtime import (
    DEFAULT_POSTGRES_IMAGE,
    DisposableDatabases,
    MAX_AUTO_WORKERS,
    SubscriptionAuthUnavailableError,
    auto_worker_count,
    OWNED_POSTGRES_URL_ENV,
    POSTGRES_EXTENSIONS,
    LocalTestStartupError,
    PostgresTestRuntime,
    SuiteSlots,
    callable_requires_postgres,
    direct_postgres_url,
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


def test_auto_workers_leave_half_the_available_memory_alone() -> None:
    # At 350 MiB per worker, 2 GiB available -> half is 1 GiB -> 2 workers.
    assert auto_worker_count({}, cpus=16, available_bytes=2 * 1024**3) == 2
    assert auto_worker_count({}, cpus=16, available_bytes=1) == 1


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


def _make_full(wh) -> None:
    wh.calls.append("full")


_full = provisions_template(_make_full)


def _test_that_provisions_fully() -> None:
    _full(object())


def _test_that_does_not() -> None:
    assert True


def test_a_test_reaching_a_provisioning_helper_is_found_by_its_code() -> None:
    assert template_provisioner(_test_that_provisions_fully) is _full
    assert template_provisioner(_test_that_does_not) is None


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


def test_persistent_postgres_reuses_healthy_matching_container_and_recreates_on_drift(tmp_path) -> None:
    from tests.local_test_runtime import PERSISTENT_PG_LABEL, persistent_postgres_enabled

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
    assert "/var/lib/postgresql:rw,size=1g" in run_cmd
    assert "autovacuum=off" in run_cmd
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
