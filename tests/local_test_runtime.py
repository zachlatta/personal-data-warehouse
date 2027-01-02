"""Local pytest integration bootstrap helpers.

This module lives under ``tests`` deliberately: it provisions disposable test
infrastructure and must never become part of the warehouse runtime.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, MutableMapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime
import fcntl
import functools
import hashlib
import inspect
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import time
from urllib.parse import quote, urlsplit, urlunsplit
import uuid

from dotenv import dotenv_values
import psycopg2
import psycopg2.sql
import pytest

from personal_data_warehouse.agent_runner import (
    AgentContainerConfig,
    AgentGatewayConfig,
    AgentRunRequest,
    AgentRunResult,
    ContainerAgentRunner,
    agent_gateway_token_error,
    auth_docker_command,
)
from personal_data_warehouse.relations import physical_schema_names

DEFAULT_POSTGRES_IMAGE = "ghcr.io/zachlatta/personal-data-warehouse-postgres-pgbackrest:latest"
POSTGRES_EXTENSIONS = frozenset({"vector", "pg_trgm", "pg_textsearch"})
_UNIT_ONLY_COMMAND = "uv run pytest --unit-only"
_POSTGRES_URL_MARKER = "POSTGRES_DATABASE_URL"
# A throwaway Postgres server somebody else started, for hosts without Docker.
OUTSIDE_SERVER_URL_ENV = "PDW_TEST_POSTGRES_SERVER_URL"
DOCKER_TESTS_ENV = "PDW_TEST_DOCKER"


class LocalTestStartupError(RuntimeError):
    """A local integration prerequisite could not be made ready."""


class SubscriptionAuthUnavailableError(LocalTestStartupError):
    """A subscription provider login is missing or expired on this host."""


_SUBSCRIPTION_AUTH_FAILURE_MARKERS = (
    "failed to refresh token",
    "your access token could not be refreshed",
    "please log out and sign in again",
    "please try signing in again",
    "could not parse your authentication token",
    "workspace routing discovery unauthorized (401)",
    "oauth token has expired",
    "refresh_token_expired",
    "not logged in",
    "missing codex agent credential",
    "missing claude agent credential",
)
_SUBSCRIPTION_AUTH_EXPIRED_REASONS: dict[tuple[str, str], str] = {}


def subscription_auth_login_message(provider: str) -> str:
    normalized = provider.strip().lower()
    display = "Codex" if normalized == "codex" else "Claude"
    return (
        f"{display} not logged in: run personal-data-warehouse-agent-auth login {normalized} "
        f"(`uv run personal-data-warehouse-agent-auth login {normalized}`)"
    )


def refuse_live_warehouse(
    url: str,
    *,
    connect: Callable[..., object] = psycopg2.connect,
    setting: str = _POSTGRES_URL_MARKER,
) -> None:
    """Refuse a configured test URL whose database already holds the warehouse.

    Tests only ever build ``pdw_test_*``-prefixed warehouses, so the managed
    schemas under their real names holding rows means the URL is a live
    warehouse. On 2026-10-24 a checkout whose ``.env`` was symlinked to one
    holding the production URL built six test warehouses (384 schemas) in
    production. The probe connection is read-only: it can only look.
    """
    connection = connect(url, connect_timeout=10, options="-c default_transaction_read_only=on")
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT to_regclass('timeline.events') IS NOT NULL")
            populated = None
            if cursor.fetchone()[0]:
                cursor.execute("SELECT EXISTS (SELECT 1 FROM timeline.events)")
                if cursor.fetchone()[0]:
                    populated = "timeline.events"
            if populated is None:
                cursor.execute(
                    """
                    SELECT n.nspname || '.' || c.relname
                    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = ANY(%s) AND c.relkind IN ('r', 'p') AND c.reltuples > 0
                    ORDER BY 1 LIMIT 1
                    """,
                    (physical_schema_names(include_hidden=True),),
                )
                row = cursor.fetchone()
                populated = row[0] if row else None
    finally:
        connection.close()
    if populated is not None:
        parts = urlsplit(url)
        where = f"{parts.hostname}:{parts.port or 5432}{parts.path}"
        raise LocalTestStartupError(
            f"{setting} points at a live warehouse ({where}: {populated} has rows). "
            f"Tests never need a production URL: unset {setting} (check .env) and "
            "`uv run pytest` provisions its own Postgres."
        )


# Databases only test runs create; another run may drop one at any moment.
_SUITE_DATABASE = re.compile(r"pdw_(r[0-9a-f]{4,16}_|tmpl_|tb_|test_|gw\d+)")


def refuse_live_server(
    url: str,
    *,
    connect: Callable[..., object] = psycopg2.connect,
    probe: Callable[..., None] = refuse_live_warehouse,
) -> None:
    """Refuse an outside test server that holds the warehouse in any database.

    A run given a server creates and drops databases and changes roles across
    all of it, so the database the URL names is not enough to look at.
    """
    connection = connect(url, connect_timeout=10, options="-c default_transaction_read_only=on")
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate ORDER BY datname")
            names = [row[0] for row in cursor.fetchall()]
    finally:
        connection.close()
    probe(url, connect=connect, setting=OUTSIDE_SERVER_URL_ENV)
    for name in names:
        database_url = urlunsplit(urlsplit(url)._replace(path=f"/{quote(name, safe='')}"))
        if database_url != url and not _SUITE_DATABASE.match(name):
            probe(database_url, connect=connect, setting=OUTSIDE_SERVER_URL_ENV)


def subscription_tests_enabled(env: Mapping[str, str]) -> bool:
    """Select real subscription smokes without ambiguous truthy parsing."""
    if "RUN_LIVE_AGENT_TESTS" in env:
        value = env["RUN_LIVE_AGENT_TESTS"]
        if value == "1":
            return True
        if value == "0":
            return False
        raise LocalTestStartupError("RUN_LIVE_AGENT_TESTS must be 0 or 1 when set")
    return not bool(env.get("CI"))


def subscription_tests_skip_reason(env: Mapping[str, str]) -> str:
    if env.get("RUN_LIVE_AGENT_TESTS") == "0":
        return "RUN_LIVE_AGENT_TESTS=0 explicitly disables subscription-backed agent tests"
    return "subscription-backed agent tests default off under CI; set RUN_LIVE_AGENT_TESTS=1 to enable them"


def docker_tests_enabled(env: Mapping[str, str]) -> bool:
    """Whether the tests marked ``docker_agent`` run. Only an explicit 0 turns them
    off: a container is never detected, so a missing Docker still fails."""
    value = env.get(DOCKER_TESTS_ENV, "1")
    if value not in {"0", "1"}:
        raise LocalTestStartupError(f"{DOCKER_TESTS_ENV} must be 0 or 1 when set")
    return value == "1"


def preflight_subscription_auth(
    config: AgentContainerConfig,
    *,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> None:
    """Verify a provider login without exposing the status command's output."""
    provider = config.normalized_provider
    login_command = f"uv run personal-data-warehouse-agent-auth login {provider}"
    login_message = subscription_auth_login_message(provider)
    try:
        volume = runner(
            ["docker", "volume", "inspect", config.auth_volume],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise LocalTestStartupError(
            f"Could not inspect the subscription auth volume. Run `{login_command}` once, then retry."
        ) from error
    if int(getattr(volume, "returncode", 1)) != 0:
        raise SubscriptionAuthUnavailableError(
            f"Subscription auth volume {config.auth_volume!r} is missing. {login_message}"
        )

    try:
        status = runner(
            auth_docker_command(provider=provider, action="status", config=config, interactive=False),
            capture_output=True,
            text=True,
            check=False,
            timeout=120,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise LocalTestStartupError(
            f"Could not verify {provider} subscription auth. Run `{login_command}` once, then retry."
        ) from error
    if int(getattr(status, "returncode", 1)) != 0:
        raise SubscriptionAuthUnavailableError(login_message)


# The live agent tests reach their model through a gateway when these are set.
# They name a private address and a credential's path, so they live outside the
# repository: in the environment, or in a per-user file every worktree shares.
GATEWAY_BASE_URL_ENV = "PDW_TEST_AGENT_GATEWAY_BASE_URL"
GATEWAY_TOKEN_FILE_ENV = "PDW_TEST_AGENT_GATEWAY_TOKEN_FILE"
# Codex waits for the network without limit, and production's half hour per test
# would hold a whole suite on a gateway outage.
GATEWAY_RUN_TIMEOUT_SECONDS = 300
GATEWAY_SETTINGS_FILE = Path("~/.config/pdw/live-agent-gateway.env")


def live_agent_gateway(
    env: Mapping[str, str],
    *,
    settings_file: Path = GATEWAY_SETTINGS_FILE,
) -> AgentGatewayConfig | None:
    """The gateway the live tests use, or None when nobody configured one.

    With no token set this raises the error that skips, naming what is missing.
    Once a token is there, anything wrong raises the error that fails.
    """
    saved = dotenv_values(settings_file.expanduser(), interpolate=False)
    base_url, token_path = (
        (env.get(name) or saved.get(name) or "").strip() for name in (GATEWAY_BASE_URL_ENV, GATEWAY_TOKEN_FILE_ENV)
    )
    if not base_url and not token_path:
        return None
    token_file = Path(token_path).expanduser()
    missing = [] if base_url else [f"{GATEWAY_BASE_URL_ENV} is not set"]
    if not token_path:
        raise SubscriptionAuthUnavailableError(f"No agent gateway token: {GATEWAY_TOKEN_FILE_ENV} is not set")
    if not os.path.lexists(token_file):
        missing.insert(0, f"{GATEWAY_TOKEN_FILE_ENV} names {token_file}, which does not exist")
        raise SubscriptionAuthUnavailableError(f"No agent gateway token: {'; '.join(missing)}")
    if missing:
        raise LocalTestStartupError(f"An agent gateway token is set but {missing[0]}")
    try:
        gateway = AgentGatewayConfig(base_url=base_url, token_file=token_file)
    except ValueError as error:
        raise LocalTestStartupError(f"{GATEWAY_BASE_URL_ENV}: {error}") from None
    problem = agent_gateway_token_error(gateway)
    if problem:
        raise LocalTestStartupError(problem)
    return gateway


def prepare_subscription_agent(
    config: AgentContainerConfig,
    env: Mapping[str, str],
    *,
    settings_file: Path = GATEWAY_SETTINGS_FILE,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> AgentContainerConfig:
    """Point the live tests at the gateway when one is configured, else check the login."""
    if config.normalized_provider != "codex":
        # The gateway serves Codex only.
        preflight_subscription_auth(config, runner=runner)
        return config
    gateway = live_agent_gateway(env, settings_file=settings_file)
    if gateway is not None:
        timeout_seconds = min(config.timeout_seconds, GATEWAY_RUN_TIMEOUT_SECONDS)
        return replace(config, gateway=gateway, timeout_seconds=timeout_seconds)
    try:
        preflight_subscription_auth(config, runner=runner)
    except SubscriptionAuthUnavailableError as error:
        raise SubscriptionAuthUnavailableError(
            f"{error}; or use a model gateway: set {GATEWAY_BASE_URL_ENV} and {GATEWAY_TOKEN_FILE_ENV} "
            f"in the environment or {settings_file}"
        ) from None
    return config


def subscription_auth_failure_reason(
    config: AgentContainerConfig,
    result: AgentRunResult,
) -> str | None:
    """Return a skip reason when a live agent run failed because its login expired."""
    if result.status == "completed":
        return None
    diagnostics = [result.error]
    for event in result.events:
        if event.stream == "stderr" or event.event_type in {"error", "turn.failed", "fatal"}:
            diagnostics.append(event.text)
    haystack = "\n".join(diagnostics).lower()
    if any(marker in haystack for marker in _SUBSCRIPTION_AUTH_FAILURE_MARKERS):
        return f"{subscription_auth_login_message(config.normalized_provider)} (login expired)"
    return None


def run_subscription_smoke(
    config: AgentContainerConfig,
    request: AgentRunRequest,
    *,
    runner_factory: Callable[[AgentContainerConfig], object] = ContainerAgentRunner,
    expired_cache: MutableMapping[tuple[str, str], str] = _SUBSCRIPTION_AUTH_EXPIRED_REASONS,
) -> AgentRunResult:
    """Run a subscription smoke test, skipping if the provider login has expired.

    A gateway run never skips: the gateway holds the login, so its failure is the
    test's failure.
    """
    if config.gateway is not None:
        return runner_factory(config).run(request)
    cache_key = (config.auth_volume, config.normalized_provider)
    cached_reason = expired_cache.get(cache_key)
    if cached_reason is not None:
        pytest.skip(cached_reason)
    result = runner_factory(config).run(request)
    reason = subscription_auth_failure_reason(config, result)
    if reason is not None:
        expired_cache[cache_key] = reason
        pytest.skip(reason)
    return result


_OPENS_TEST_DATABASE = "_pdw_opens_test_database"
#: What a test that is not marked local_integration finds in POSTGRES_DATABASE_URL,
#: in a full run as in --unit-only: nothing a connection can reach.
UNMARKED_DATABASE_URL = "postgresql://unit-only.invalid/pdw"


def opens_test_database(function: Callable[..., object]) -> Callable[..., object]:
    """Mark a helper whose callers need the run's database, whatever they name it."""
    setattr(function, _OPENS_TEST_DATABASE, True)
    return function


def callable_requires_postgres(
    function: Callable[..., object],
    *,
    include_root: bool = True,
) -> bool:
    """Whether a test/fixture reaches something that opens the run's database.

    That is a helper or fixture that reads POSTGRES_DATABASE_URL, or one that
    builds or opens a test warehouse. A test's own body reading the URL is not
    enough: a policy test only looks at it. One missed here fails on its first
    connection (UNMARKED_DATABASE_URL), so it cannot quietly go without a slot.
    """
    module_name = getattr(function, "__module__", "")
    seen: set[int] = set()

    def visit(candidate: object, *, is_root: bool = False) -> bool:
        if not inspect.isfunction(candidate) or id(candidate) in seen:
            return False
        seen.add(id(candidate))
        code = candidate.__code__
        reads_postgres_url = "environ" in code.co_names and any(
            _POSTGRES_URL_MARKER in value
            for value in code.co_consts
            if isinstance(value, str)
        )
        if (include_root or not is_root) and (
            reads_postgres_url or getattr(candidate, _OPENS_TEST_DATABASE, False)
        ):
            return True

        for name in code.co_names:
            referenced = candidate.__globals__.get(name)
            if inspect.isfunction(referenced) and (
                getattr(referenced, "__module__", "") == module_name
                or getattr(referenced, "__module__", "").startswith("tests.")
            ):
                if visit(referenced):
                    return True

        if candidate.__closure__:
            for cell in candidate.__closure__:
                try:
                    referenced = cell.cell_contents
                except ValueError:
                    continue
                if inspect.isfunction(referenced) and visit(referenced):
                    return True
        return False

    return visit(function, is_root=True)


# Set by the controller to the URL of the Postgres it launched, so a worker can
# tell its own disposable cluster from a configured database it must not touch.
OWNED_POSTGRES_URL_ENV = "PDW_TEST_OWNED_POSTGRES_URL"
RUN_ID_ENV = "PDW_TEST_RUN_ID"
PERSISTENT_PG_LABEL = "pdw.test.config_hash"
# Sized for -n 16 with room to spare: each worker holds its own database
# plus up to MAX_WARM_SLOTS_PER_WORKER slots (8-30 MB each), shared templates
# are capped by PDW_TEST_TEMPLATE_BUDGET (512m), and WAL by max_wal_size. At
# 1g, -n 16 filled it (ENOSPC, a crashed postmaster, ~200 errors; 2026-11-29).
# tmpfs pages cost RAM only once written.
DEFAULT_PERSISTENT_TMPFS_SIZE = "3g"
DEFAULT_PERSISTENT_LOCK_DIR = "/tmp/pdw-test-pg-locks"


# Workers per idle CPU for `-n auto`. Base cap is MAX_AUTO_WORKERS (12) on
# <=32 GiB hosts (e.g. mew-dev 24c/20 GiB, 4c CI runners) and scales up with
# host CPUs + total RAM up to HIGH_CAPACITY_MAX_AUTO_WORKERS (32) on large
# hosts (e.g. 48c/125 GiB). Always overridable via PDW_PYTEST_MAX_WORKERS.
# Under CI the runner VM is dedicated to one job, so use one worker per CPU.
WORKERS_PER_CPU = 0.5
CI_WORKERS_PER_CPU = 1.0
MAX_AUTO_WORKERS = 12
HIGH_CAPACITY_MAX_AUTO_WORKERS = 32
_GIB = 1024**3
# A run that names its test files is somebody waiting for one area's answer. On
# a busy host half the idle CPUs came to 1-3 workers, and the area took minutes.
MIN_NAMED_FILE_WORKERS = 4


# What one worker costs while the suite runs: its Python process (~180-220 MB
# after importing test modules) plus its Postgres backends (~100-150 MB).
WORKER_BYTES = 350 * 1024**2


MEMINFO_PATH = Path("/proc/meminfo")
# A container sees its own cgroup (v2) here. The host's root has none of these
# files, and /proc/self/cgroup is not followed: the limits of the service that
# starts agents on a shared host are not a container's.
CGROUP_ROOT = Path("/sys/fs/cgroup")


def host_cpu_count() -> int:
    """CPUs available to this process (respecting CPU affinity when present)."""
    return len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1


def _cgroup_memory_limit_bytes() -> int | None:
    """Finite cgroup memory cap in bytes, or None when unbounded/unavailable."""
    for path in (CGROUP_ROOT / "memory.max", CGROUP_ROOT / "memory" / "memory.limit_in_bytes"):
        try:
            raw = path.read_text(encoding="utf-8").strip()
        except OSError:
            continue
        if not raw or raw == "max":
            continue
        try:
            limit = int(raw)
        except ValueError:
            continue
        # cgroup v1 reports ~2^63 when unlimited; ignore unbounded sentinels.
        if 0 < limit < (1 << 60):
            return limit
    return None


def total_memory_bytes() -> int | None:
    """Total RAM available to this host/cgroup in bytes, or None where unavailable."""
    mem_total: int | None = None
    try:
        with MEMINFO_PATH.open(encoding="ascii") as meminfo:
            for line in meminfo:
                if line.startswith("MemTotal:"):
                    mem_total = int(line.split()[1]) * 1024
                    break
    except (OSError, ValueError):
        mem_total = None
    cgroup_limit = _cgroup_memory_limit_bytes()
    if mem_total is None:
        return cgroup_limit
    if cgroup_limit is not None:
        return min(mem_total, cgroup_limit)
    return mem_total


def max_auto_workers(
    env: Mapping[str, str],
    *,
    cpus: int | None = None,
    total_bytes: int | None = None,
) -> int:
    raw = env.get("PDW_PYTEST_MAX_WORKERS", "").strip()
    if raw.isdigit() and int(raw) >= 1:
        return int(raw)
    if cpus is None or total_bytes is None or total_bytes < 64 * _GIB:
        return MAX_AUTO_WORKERS
    ram_cap = total_bytes // (4 * _GIB)
    cpu_cap = max(MAX_AUTO_WORKERS, round(cpus * (2 / 3)))
    return min(HIGH_CAPACITY_MAX_AUTO_WORKERS, max(MAX_AUTO_WORKERS, min(ram_cap, cpu_cap)))


def target_node_count(args: Sequence[str], *, rootdir: Path | None = None) -> int | None:
    """Count explicit `file.py::node` IDs when every positional arg is one.

    Whole-file arguments (e.g. `tests/test_postgres_warehouse.py`) are not
    capped because `--dist worksteal` distributes individual tests across
    workers. Returns None when no positional args were given or when any arg is
    a whole file, directory, glob, or non-`.py` selector.
    """
    positional = [arg for arg in args if arg and not arg.startswith("-")]
    if not positional:
        return None
    nodes: set[tuple[Path, str]] = set()
    for arg in positional:
        if "::" not in arg:
            return None
        raw_path, node_suffix = arg.split("::", 1)
        if not raw_path or not node_suffix or any(ch in raw_path for ch in "*?["):
            return None
        candidate = Path(raw_path)
        if not candidate.is_absolute() and rootdir is not None:
            candidate = rootdir / candidate
        if candidate.is_dir() or candidate.suffix != ".py":
            return None
        nodes.add((candidate.resolve(), node_suffix))
    return len(nodes) if nodes else None


def names_only_files(args: Sequence[str], *, rootdir: Path | None = None) -> bool:
    """Whether every positional arg is a test file or a node in one."""
    positional = [arg.split("::", 1)[0] for arg in args if arg and not arg.startswith("-")]
    return bool(positional) and all(
        path.endswith(".py") and ((rootdir or Path()) / path).is_file() for path in positional
    )


def auto_worker_count(
    env: Mapping[str, str],
    *,
    cpus: int,
    busy_cpus: float = 0.0,
    cpu_limit: float | None = None,
    available_bytes: int | None = None,
    total_bytes: int | None = None,
    target_nodes: int | None = None,
    named_files: bool = False,
) -> int:
    """What `-n auto` means on this host right now.

    Many agents run the suite on one machine at once. A run sizes itself to the
    CPUs the others leave idle, or to its container's `cpu_limit` when that is
    smaller, caps at max_auto_workers(env, cpus, total_bytes)
    (12 on <=32 GiB hosts, scaling up to 32 on high-CPU/RAM hosts, or
    PDW_PYTEST_MAX_WORKERS), takes at most half of the memory still available,
    and never spawns more workers than explicit `::` node IDs when every target
    is one. A run that names its files gets MIN_NAMED_FILE_WORKERS however busy
    the host is, within those same caps and the container's `cpu_limit`.
    """
    limit = float(cpus) if cpu_limit is None else min(float(cpus), cpu_limit)
    if env.get("CI"):
        # A CI runner VM is dedicated to this job: use every CPU instead of
        # halving for shared-host neighbours, and ignore brief startup CPU
        # spikes right after dependency sync.
        workers = max(1, round(max(1.0, limit) * CI_WORKERS_PER_CPU))
    else:
        idle = max(1.0, min(cpus - busy_cpus, limit))
        workers = max(1, round(idle * WORKERS_PER_CPU))
        if named_files:
            workers = max(workers, min(MIN_NAMED_FILE_WORKERS, max(1, int(limit))))
    ram_bytes = total_bytes if total_bytes is not None else available_bytes
    workers = min(workers, max_auto_workers(env, cpus=cpus, total_bytes=ram_bytes))
    if available_bytes is not None:
        workers = min(workers, max(1, available_bytes // (2 * WORKER_BYTES)))
    if target_nodes is not None:
        workers = min(workers, max(1, target_nodes))
    return workers


def busy_cpus_now(sample_seconds: float = 0.25) -> float:
    """CPUs busy over a short sample of /proc/stat; 0 where it is unavailable.

    Not the load average: that decays over a minute, so a run started right
    after the last one finished would mistake its predecessor for a neighbour.
    """
    def snapshot() -> tuple[int, int] | None:
        try:
            with open("/proc/stat") as stat:
                fields = [int(value) for value in stat.readline().split()[1:9]]
        except (OSError, ValueError):
            return None
        return fields[3] + fields[4], sum(fields)

    before = snapshot()
    if before is None:
        return 0.0
    time.sleep(sample_seconds)
    after = snapshot()
    if after is None or after[1] <= before[1]:
        return 0.0
    idle_share = (after[0] - before[0]) / (after[1] - before[1])
    return max(0.0, (1.0 - idle_share) * (os.cpu_count() or 1))


def _cgroup_values(name: str) -> list[int] | None:
    """The numbers in one cgroup file; None for no file or no limit ("max")."""
    try:
        return [int(value) for value in (CGROUP_ROOT / name).read_text(encoding="ascii").split()] or None
    except (OSError, ValueError):
        return None


def container_cpu_limit() -> float | None:
    """The CPUs this container may use, None without a limit.

    Neither sched_getaffinity nor /proc shows it: both describe the host.
    """
    match _cgroup_values("cpu.max"):
        case [quota, period] if period > 0:
            return quota / period
    return None


def _reclaimable_file_cache_bytes() -> int:
    """`inactive_file` of memory.stat, 0 where it is unavailable."""
    try:
        for line in (CGROUP_ROOT / "memory.stat").read_text(encoding="ascii").splitlines():
            match line.split():
                case ["inactive_file", size]:
                    return int(size)
    except (OSError, ValueError):
        return 0
    return 0


def container_available_memory_bytes() -> int | None:
    """The container's memory limit less what it uses, None without a limit.

    File cache the kernel can drop is not use, as in the host's MemAvailable:
    installing and compiling fill a container with it.
    """
    match _cgroup_values("memory.max"), _cgroup_values("memory.current"):
        case [limit], [used]:
            return max(0, limit - max(0, used - _reclaimable_file_cache_bytes()))
    return None


def available_memory_bytes() -> int | None:
    """The smaller of the host's and the container's, None where neither is known."""
    known = [value for value in (_host_available_memory_bytes(), container_available_memory_bytes()) if value is not None]
    return min(known, default=None)


def _host_available_memory_bytes() -> int | None:
    """MemAvailable from /proc/meminfo, None where it is unavailable."""
    try:
        with MEMINFO_PATH.open(encoding="ascii") as meminfo:
            for line in meminfo:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError):
        return None
    return None


# What a test with no recorded duration is assumed to cost: about what an
# average Postgres-backed test and an average unit test took on 2026-10-25.
_UNMEASURED_POSTGRES_TEST_SECONDS = 1.0
_UNMEASURED_UNIT_TEST_SECONDS = 0.005


def schedule_key(nodeid: str, *, requires_postgres: bool, durations: Mapping[str, float]) -> float:
    """Sort key that hands xdist the longest tests first (longest-processing-time).

    Started late, one 20 s test kept a single worker busy while the other 23
    sat idle for the last ~10 s of a 74 s run. Durations come from the previous
    run, or from ci_part_weights.json before there is one; a test in neither
    gets a typical cost for its kind.
    """
    default = _UNMEASURED_POSTGRES_TEST_SECONDS if requires_postgres else _UNMEASURED_UNIT_TEST_SECONDS
    return -float(durations.get(nodeid, default))


def worksteal_order(items: list, workers: int) -> list:
    """Stripe longest-first items across xdist's contiguous initial queues.

    Worksteal gives the *last* workers one extra item when the division
    is uneven. Put the short slices first to match those boundaries.
    """
    return [item for start in range(workers - 1, -1, -1) for item in items[start::workers]]


def direct_postgres_url(
    url: str,
    container: str,
    *,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
    probe: Callable[..., object] = socket.create_connection,
) -> str:
    """The URL of the container's own address, when the host can reach it.

    The published 127.0.0.1 port goes through docker-proxy, a userspace copy
    that adds two process wakeups to every query: removing it took ~6% off a
    full run on mew-dev (2026-10-25). Docker Desktop cannot route to bridge
    IPs, so anything but a working direct connection keeps the given URL.
    """
    try:
        inspected = runner(
            ["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", container],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return url
    address = str(getattr(inspected, "stdout", "") or "").strip()
    if int(getattr(inspected, "returncode", 1)) != 0 or not re.fullmatch(r"\d{1,3}(\.\d{1,3}){3}", address):
        return url
    try:
        connection = probe((address, 5432), timeout=1)
    except OSError:
        return url
    close = getattr(connection, "close", None)
    if callable(close):
        close()
    parts = urlsplit(url)
    credentials = parts.netloc.rpartition("@")[0]
    netloc = f"{credentials}@{address}:5432" if credentials else f"{address}:5432"
    return urlunsplit(parts._replace(netloc=netloc))


def use_worker_database(env: MutableMapping[str, str], worker: str | None) -> bool:
    """Point an xdist worker at its own database in the disposable cluster.

    Two costs scale with how many workers share one database, and on
    2026-10-25 (mew-dev, 16 vCPUs) they were the suite's limit. Every DDL
    statement broadcasts catalog invalidations that each backend in the same
    database must replay, so workers creating and dropping schemas taxed each
    other's CPU: more workers made the suite slower. And advisory locks are
    per database, so the warehouse's serialised ensure_* steps queued every
    worker behind the others. A database per worker removes both, and 24
    workers became faster than 16 instead of slower. A configured
    POSTGRES_DATABASE_URL is never split; neither is a serial run.
    """
    url = env.get("POSTGRES_DATABASE_URL", "")
    if worker is None or not url or env.get(OWNED_POSTGRES_URL_ENV) != url:
        return False
    if not re.fullmatch(r"gw\d+", worker):
        raise LocalTestStartupError(f"unexpected xdist worker id {worker!r}")
    run_id = env.get(RUN_ID_ENV, "").strip()
    if run_id and not re.fullmatch(r"[0-9a-f]{4,16}", run_id):
        raise LocalTestStartupError(f"unexpected test run id {run_id!r}")
    database = f"pdw_r{run_id}_{worker}" if run_id else f"pdw_{worker}"
    worker_url = urlunsplit(urlsplit(url)._replace(path=f"/{database}"))
    try:
        admin = psycopg2.connect(url)
        admin.autocommit = True
        try:
            with admin.cursor() as cursor:
                name = psycopg2.sql.Identifier(database)
                cursor.execute(psycopg2.sql.SQL("DROP DATABASE IF EXISTS {}").format(name))
                cursor.execute(psycopg2.sql.SQL("CREATE DATABASE {} TEMPLATE template0").format(name))
                # The warehouse's big views carry cost estimates that trip JIT
                # even over empty test tables: one marts probe spent 275 ms
                # compiling for a query that returned no rows. Tests hold a
                # few rows, so JIT can only cost time. Set on the role, not the
                # database: a database cloned from a template does not inherit
                # the template's settings. Every worker of every run alters this one
                # role, and two at once fail with "tuple concurrently updated".
                cursor.execute("SELECT pg_advisory_lock(hashtext('pdw_test_role_settings'))")
                cursor.execute("ALTER ROLE CURRENT_USER SET jit = off")
        finally:
            admin.close()
        connection = psycopg2.connect(worker_url)
        connection.autocommit = True
        try:
            with connection.cursor() as cursor:
                for extension in sorted(POSTGRES_EXTENSIONS):
                    cursor.execute(f"CREATE EXTENSION IF NOT EXISTS {extension}")
        finally:
            connection.close()
    except psycopg2.Error as error:
        raise LocalTestStartupError(
            f"Local integration startup failed: could not create worker database {database}: {error}. "
            f"Retry `uv run pytest`, or explicitly run `{_UNIT_ONLY_COMMAND}`."
        ) from error
    env["POSTGRES_DATABASE_URL"] = worker_url
    return True


# --- one database per Postgres test ------------------------------------------
#
# Building a test warehouse is ~2,100 statements (1.2 s) and dropping its 64
# schemas another ~0.3 s; a full run built ~680 of them, ~70% of its database
# time (mew-dev, 2026-10-25). Cloning a database from a template takes 10-60 ms
# and dropping one 5-30 ms, so in the run's own cluster each Postgres test gets
# a fresh database cloned from a per-worker template, and a test whose helper
# provisions the whole warehouse starts from a clone of a template that same
# helper built once. Contracts are unchanged: a test still sees exactly the
# state its own code would have built, and nothing it creates outlives it.

_PROVISIONS_TEMPLATE = "_pdw_provisions_template"
# FILE_COPY avoids writing ~23 MB per clone through WAL; on tmpfs with
# fsync=off / full_page_writes=off it is ~1.7x faster than WAL_LOG.
CLONE_STRATEGY = os.environ.get("PDW_TEST_CLONE_STRATEGY", "FILE_COPY").strip().upper() or "FILE_COPY"

_REPO_ROOT = Path(__file__).resolve().parent.parent
# Files outside src/ that decide what a template holds: this module builds
# them, and the dependency pins decide the driver and library versions.
_TEMPLATE_INFRA_RELPATHS = ("tests/local_test_runtime.py", "pyproject.toml", "uv.lock")
# Environment the ensure path reads while it builds a warehouse.
_TEMPLATE_ENV_VARS = ("PDW_QUERY_POSTGRES_ROLE",)


def _hash_file(hasher, path: Path) -> None:
    hasher.update(str(path.relative_to(_REPO_ROOT)).encode("utf-8") + b"\0")
    try:
        hasher.update(path.read_bytes())
    except OSError:
        hasher.update(b"<unreadable>")
    hasher.update(b"\0")


@functools.lru_cache(maxsize=1)
def warehouse_schema_hash() -> str:
    """Short hash of everything a template's DDL can depend on.

    Templates outlive a run in the persistent cluster, so a stale one would
    hand later runs a schema their code no longer builds. Rather than guess
    which modules the ensure path reaches, this covers every file under
    src/ (code, the catalog JSON, any data file), the runtime that builds
    templates, the dependency lock, the extension list and the environment
    the ensure path reads. Any edit there builds new templates; GC drops the
    old ones (``collect_stale_templates``).
    """
    hasher = hashlib.sha256()
    hasher.update(",".join(sorted(POSTGRES_EXTENSIONS)).encode("utf-8"))
    for name in _TEMPLATE_ENV_VARS:
        hasher.update(f"{name}={os.environ.get(name, '')}".encode("utf-8"))
    for path in sorted((_REPO_ROOT / "src").rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts and path.suffix != ".pyc":
            _hash_file(hasher, path)
    for relpath in _TEMPLATE_INFRA_RELPATHS:
        _hash_file(hasher, _REPO_ROOT / relpath)
    return hasher.hexdigest()[:12]


def _advisory_lock_key(name: str) -> int:
    raw = hashlib.sha256(f"pdw_tmpl_lock:{name}".encode("utf-8")).digest()[:8]
    return int.from_bytes(raw, "big", signed=True)


def _provisioner_source_files(raw: Callable[..., object]) -> list[Path]:
    """The test modules a provisioner's code can reach: its own module and
    that of every repository test function it calls, transitively."""
    files: set[Path] = set()
    seen: set[int] = set()
    todo: list[object] = [raw]
    while todo:
        candidate = todo.pop()
        if not inspect.isfunction(candidate) or id(candidate) in seen:
            continue
        seen.add(id(candidate))
        filename = getattr(candidate.__code__, "co_filename", "")
        try:
            path = Path(filename).resolve()
        except OSError:
            continue
        if not path.is_relative_to(_REPO_ROOT / "tests"):
            continue
        files.add(path)
        for name in candidate.__code__.co_names:
            todo.append(candidate.__globals__.get(name))
        for const in candidate.__code__.co_consts:
            if inspect.iscode(const):
                for name in const.co_names:
                    todo.append(candidate.__globals__.get(name))
        for cell in candidate.__closure__ or ():
            try:
                todo.append(cell.cell_contents)
            except ValueError:
                continue
    return sorted(files)


def _provisioner_template_key(provisioner: Callable[..., object]) -> tuple[str, bool]:
    """Return (short_hash, is_shared_cluster_template) for a provisioner.

    A shared template is keyed by the warehouse schema hash plus the full
    text of every test module the provisioner reaches, so editing a helper
    it calls builds a new template instead of reusing the old one.
    """
    raw = getattr(provisioner, "__wrapped__", provisioner)
    is_local = bool(getattr(raw, "__closure__", None)) or "<locals>" in getattr(raw, "__qualname__", "")
    hasher = hashlib.sha256()
    hasher.update(warehouse_schema_hash().encode("utf-8"))
    hasher.update(f"{getattr(raw, '__module__', '')}.{getattr(raw, '__qualname__', '')}".encode("utf-8"))
    for path in _provisioner_source_files(raw):
        _hash_file(hasher, path)
    if is_local:
        hasher.update(f"{os.getpid()}:{id(raw)}:{uuid.uuid4().hex}".encode("utf-8"))
        return hasher.hexdigest()[:12], False
    return hasher.hexdigest()[:12], True


# --- the persistent cluster's garbage collector --------------------------------
#
# A persistent cluster outlives every run, so what runs leave behind must be
# collected or the tmpfs fills: templates for code that has since changed
# (each edit under src/ builds a new set), databases of runs that crashed
# before close(), and half-built staging databases. Workers record when they
# last used a template; the controller collects at startup.

TEMPLATE_PREFIX = "pdw_tmpl_"
STAGING_PREFIX = "pdw_tb_"
TEMPLATE_USAGE_TABLE = "pdw_test_template_usage"
# Builders hold this shared while a staging database exists; the collector
# takes it exclusively (and skips a round rather than wait).
TEMPLATE_GC_LOCK_KEY = int.from_bytes(hashlib.sha256(b"pdw_tmpl_gc").digest()[:8], "big", signed=True)
DEFAULT_TEMPLATE_TTL_SECONDS = 6 * 3600
DEFAULT_TEMPLATE_BUDGET_BYTES = 512 * 1024 * 1024
# Never evict for space a template some run used this recently.
TEMPLATE_MIN_IDLE_SECONDS = 600
# A worker re-stamps a template it keeps cloning at most this often.
TEMPLATE_TOUCH_INTERVAL_SECONDS = 60
_RUN_DATABASE = re.compile(r"pdw_r([0-9a-f]{4,16})_")


# Every session in the cluster takes parallel workers from one pool, and a plan
# that finds it empty runs in its own process without a word. Of the pool's 8
# (max_worker_processes, one of them the replication launcher's) every session
# may together use 4, which leaves 3 for reserved_parallel_workers().
RESERVED_PARALLEL_WORKERS = 3
SHARED_PARALLEL_WORKERS = 4
_PARALLEL_RESERVE_LOCK_KEY = int.from_bytes(
    hashlib.sha256(b"pdw_parallel_reserve").digest()[:8], "big", signed=True
)


def hold_back_parallel_workers(cursor) -> None:
    """Cap what the cluster's sessions may use of the pool by default. Its new
    sessions, whatever their role, start with the cap; so did ``cursor``'s, if
    an earlier run set it."""
    cursor.execute("SELECT current_setting('max_parallel_workers')::int")
    if cursor.fetchone()[0] != SHARED_PARALLEL_WORKERS:
        cursor.execute(f"ALTER ROLE ALL SET max_parallel_workers = {SHARED_PARALLEL_WORKERS}")


@contextmanager
def reserved_parallel_workers(session) -> Iterator[None]:
    """Give ``session`` (a cursor) the workers the cluster holds back, for a
    test that must see a plan run on parallel workers.

    One test in the cluster has them at a time; another waits its turn. On a
    configured POSTGRES_DATABASE_URL nothing is held back, so nothing is changed.
    """
    if active_database() is None:
        yield
        return
    turn = psycopg2.connect(urlunsplit(urlsplit(os.environ["POSTGRES_DATABASE_URL"])._replace(path="/postgres")))
    turn.autocommit = True
    try:
        with turn.cursor() as cursor:
            cursor.execute("SELECT current_setting('max_parallel_workers')::int")
            if cursor.fetchone()[0] > SHARED_PARALLEL_WORKERS:
                raise LocalTestStartupError("this cluster holds no parallel workers back for a test that needs them")
            cursor.execute("SELECT pg_advisory_lock(%s)", (_PARALLEL_RESERVE_LOCK_KEY,))
            session.execute(
                f"SET max_parallel_workers = {SHARED_PARALLEL_WORKERS + RESERVED_PARALLEL_WORKERS}"
            )
            try:
                yield
            finally:
                session.execute("RESET max_parallel_workers")
    finally:
        turn.close()


def _env_seconds(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        return max(0, int(raw))
    except ValueError as error:
        raise LocalTestStartupError(f"{name} must be a whole number of seconds, got {raw!r}") from error


def _env_bytes(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, "").strip().lower()
    if not raw:
        return default
    match = re.fullmatch(r"(\d+)([kmg]?)", raw)
    if match is None:
        raise LocalTestStartupError(f"{name} must be a size like 512m, got {raw!r}")
    return int(match.group(1)) * {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3}[match.group(2)]


def ensure_template_usage_table(cursor) -> None:
    """The usage ledger lives in the cluster's `postgres` database."""
    try:
        cursor.execute(
            f"CREATE TABLE IF NOT EXISTS public.{TEMPLATE_USAGE_TABLE} "
            "(name text PRIMARY KEY, last_used timestamptz NOT NULL DEFAULT now())"
        )
    except (psycopg2.errors.UniqueViolation, psycopg2.errors.DuplicateTable):
        # Two sessions raced CREATE TABLE IF NOT EXISTS; the other one won.
        pass


def touch_template(cursor, name: str) -> None:
    cursor.execute(
        f"INSERT INTO public.{TEMPLATE_USAGE_TABLE} (name, last_used) VALUES (%s, now()) "
        "ON CONFLICT (name) DO UPDATE SET last_used = excluded.last_used",
        (name,),
    )


def run_lock_path(lock_dir: Path, run_id: str) -> Path:
    return Path(lock_dir) / f"run-{run_id}.lock"


def hold_run_lock(lock_dir: Path, run_id: str) -> int:
    """Hold an exclusive flock that says this run is alive (fd closes on exit)."""
    Path(lock_dir).mkdir(mode=0o777, parents=True, exist_ok=True)
    fd = os.open(run_lock_path(lock_dir, run_id), os.O_RDWR | os.O_CREAT, 0o666)
    fcntl.flock(fd, fcntl.LOCK_EX)
    return fd


def any_run_alive(lock_dir: Path) -> bool:
    try:
        names = os.listdir(lock_dir)
    except FileNotFoundError:
        return False
    return any(
        run_is_alive(Path(lock_dir), name[len("run-") : -len(".lock")])
        for name in names
        if name.startswith("run-") and name.endswith(".lock")
    )


def run_is_alive(lock_dir: Path, run_id: str) -> bool:
    """A run is alive while some process holds its run lock."""
    path = run_lock_path(lock_dir, run_id)
    try:
        fd = os.open(path, os.O_RDWR)
    except FileNotFoundError:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        try:
            path.unlink()
        except OSError:
            pass
        return False
    finally:
        os.close(fd)


def plan_collection(
    databases: list[tuple[str, int, int | None]],
    *,
    ttl: int,
    budget: int,
    keep: frozenset[str] = frozenset(),
    run_alive: Callable[[str], bool],
) -> list[str]:
    """Which of (name, bytes, seconds idle or None) to drop; see
    ``collect_stale_templates``. A template the ledger has not seen counts as
    just used."""
    doomed: list[str] = []
    templates: list[tuple[str, int, int]] = []
    for name, size, idle in databases:
        if name in keep:
            continue
        if name.startswith(STAGING_PREFIX):
            doomed.append(name)
        elif name.startswith(TEMPLATE_PREFIX):
            idle = 0 if idle is None else idle
            if idle > ttl:
                doomed.append(name)
            else:
                templates.append((name, size, idle))
        else:
            match = _RUN_DATABASE.match(name)
            if match is not None and not run_alive(match.group(1)):
                doomed.append(name)
    total = sum(size for _, size, _ in templates)
    for name, size, idle in sorted(templates, key=lambda row: -row[2]):
        if total <= budget:
            break
        if idle < TEMPLATE_MIN_IDLE_SECONDS:
            continue
        doomed.append(name)
        total -= size
    return doomed


SHARED_CATALOGS = ("pg_shdepend", "pg_database", "pg_db_role_setting", "pg_authid", "pg_auth_members")


def collect_stale_templates(
    cursor,
    *,
    lock_dir: Path,
    env: Mapping[str, str] = os.environ,
    keep: frozenset[str] = frozenset(),
    wait: bool = False,
) -> list[str]:
    """Drop what no live run can still use; returns the dropped names.

    - a template not used for PDW_TEST_TEMPLATE_TTL_SECONDS (default 6 h);
    - while templates exceed PDW_TEST_TEMPLATE_BUDGET (default 512m), the
      least recently used one idle for at least ten minutes;
    - a staging database (no builder can be mid-build: they hold the GC lock
      shared, and this round holds it exclusively or does nothing);
    - a database of a run whose run lock nobody holds (it crashed).
    What it and earlier runs dropped is then vacuumed out of the shared catalogs.
    ``keep`` names databases this run is about to use. A run's startup
    skips a round while any build holds the lock; ``wait`` waits for one.
    """
    ttl = _env_seconds(env, "PDW_TEST_TEMPLATE_TTL_SECONDS", DEFAULT_TEMPLATE_TTL_SECONDS)
    budget = _env_bytes(env, "PDW_TEST_TEMPLATE_BUDGET", DEFAULT_TEMPLATE_BUDGET_BYTES)
    if wait:
        # Queues behind the builds in progress (and ahead of new ones).
        cursor.execute("SELECT pg_advisory_lock(%s), true", (TEMPLATE_GC_LOCK_KEY,))
    else:
        cursor.execute("SELECT pg_try_advisory_lock(%s)", (TEMPLATE_GC_LOCK_KEY,))
    if not cursor.fetchone()[-1]:
        return []
    dropped: list[str] = []
    try:
        ensure_template_usage_table(cursor)
        cursor.execute(
            f"""
            SELECT d.datname, pg_database_size(d.oid),
                   EXTRACT(EPOCH FROM now() - u.last_used)::bigint
            FROM pg_database d
            LEFT JOIN public.{TEMPLATE_USAGE_TABLE} u ON u.name = d.datname
            WHERE starts_with(d.datname, 'pdw_')
            ORDER BY u.last_used NULLS FIRST, d.datname
            """
        )
        rows = cursor.fetchall()
        for name, _size, idle in rows:
            if idle is None and name.startswith(TEMPLATE_PREFIX):
                # Built before the ledger saw it: start its clock now.
                touch_template(cursor, name)
        doomed = plan_collection(
            # size is NULL for a database another session is dropping
            [(name, int(size or 0), None if idle is None else int(idle)) for name, size, idle in rows],
            ttl=ttl,
            budget=budget,
            keep=keep,
            run_alive=lambda run_id: run_is_alive(lock_dir, run_id),
        )
        for name in doomed:
            try:
                cursor.execute(
                    psycopg2.sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                        psycopg2.sql.Identifier(name)
                    )
                )
            except psycopg2.Error:
                continue
            cursor.execute(f"DELETE FROM public.{TEMPLATE_USAGE_TABLE} WHERE name = %s", (name,))
            dropped.append(name)
        # Every clone writes about 540 rows to the shared catalogs and its drop
        # leaves them dead, with autovacuum off: 1.7 GB of a 3 GB tmpfs after
        # four hours of suites (2027-01-02).
        for catalog in SHARED_CATALOGS:
            cursor.execute(f"VACUUM pg_catalog.{catalog}")
    finally:
        cursor.execute("SELECT pg_advisory_unlock(%s)", (TEMPLATE_GC_LOCK_KEY,))
    return dropped


@dataclass
class ActiveDatabase:
    """The disposable database the current test runs against."""

    name: str
    provisioner: Callable[..., object] | None
    namespace: str
    namespace_taken: bool = False
    provisioned: bool = False
    fresh_db: bool = False
    builds_schema: bool = False


# Every per-database catalog a test can change with DDL, GRANT, COMMENT,
# ANALYZE or a large object, plus this database's rows in the two shared
# catalogs that hold per-database state. A warm slot is reused only when none
# of them gained, lost or rewrote a row since the slot was last clean.
_WATCHED_CATALOGS = (
    "pg_aggregate", "pg_am", "pg_amop", "pg_amproc", "pg_attrdef", "pg_attribute", "pg_cast",
    "pg_class", "pg_collation", "pg_constraint", "pg_conversion", "pg_default_acl", "pg_depend",
    "pg_description", "pg_enum", "pg_event_trigger", "pg_extension", "pg_foreign_data_wrapper",
    "pg_foreign_server", "pg_foreign_table", "pg_index", "pg_inherits", "pg_init_privs",
    "pg_language", "pg_largeobject_metadata", "pg_namespace", "pg_opclass", "pg_operator",
    "pg_opfamily", "pg_partitioned_table", "pg_policy", "pg_proc", "pg_publication",
    "pg_publication_namespace", "pg_publication_rel", "pg_range", "pg_rewrite", "pg_seclabel",
    "pg_sequence", "pg_statistic", "pg_statistic_ext", "pg_statistic_ext_data",
    "pg_subscription_rel", "pg_transform", "pg_trigger", "pg_ts_config", "pg_ts_config_map",
    "pg_ts_dict", "pg_ts_parser", "pg_ts_template", "pg_type", "pg_user_mapping",
)
# A backend that used a temporary table leaves its pg_temp_N namespace row
# behind (the objects in it go when the backend exits); that row is not state.
_TEMP_NAMESPACE_FILTER = {
    # %% because this SQL is run with psycopg2 parameters.
    "pg_namespace": "nspname NOT LIKE 'pg\\_temp\\_%%' AND nspname NOT LIKE 'pg\\_toast\\_temp\\_%%'",
}
_SHARED_CATALOG_FILTERS = {
    "pg_database": "oid = (SELECT oid FROM pg_database WHERE datname = current_database())",
    "pg_db_role_setting": "setdatabase = (SELECT oid FROM pg_database WHERE datname = current_database())",
}


def _catalog_state_sql(*, prepared: bool = False, shared_only: bool = False) -> str:
    """One row per watched catalog: live rows, and how many were written by a
    transaction at or after the floor. Catalog tuples copied from the template
    keep the template's xmins, so any DDL since the floor shows up as a young
    tuple and any DROP as a lower count.

    Uses Postgres's stable `age(xid)` (32-bit circular difference from the
    statement's cached `GetStableLatestTransactionId()`) compared against
    `age(floor)` evaluated in the same statement: both sides share the exact
    same reference xid even while other workers advance nextXid, handle 32-bit
    wraparound identically to Postgres's own xid comparison, treat bootstrap/
    frozen xids (1, 2) as old (INT32_MAX), and avoid per-row text formatting
    and bigint parsing across ~60k catalog rows."""
    parts = []
    catalogs = dict(_SHARED_CATALOG_FILTERS)
    if not shared_only:
        catalogs.update({name: _TEMP_NAMESPACE_FILTER.get(name, "true") for name in _WATCHED_CATALOGS})
    threshold = "$1" if prepared else "age(%(floor)s::text::xid)"
    for name, where in sorted(catalogs.items()):
        where_sql = where.replace("%%", "%") if prepared else where
        parts.append(
            f"SELECT '{name}'::text AS catalog, count(*) AS live, "
            f"count(*) FILTER (WHERE age(xmin) <= {threshold}) AS young "
            f"FROM pg_catalog.{name} WHERE {where_sql}"
        )
    return " UNION ALL ".join(parts)


_CATALOG_STATE_SQL = _catalog_state_sql()
# Rows written to this database's own catalogs since its counters were last
# reset, and when that was. A backend reports its counts before it leaves
# pg_stat_activity, so once every other session has ended none is missing.
_CATALOG_WRITES_SQL = (
    "SELECT pg_stat_get_db_stat_reset_time((SELECT oid FROM pg_database WHERE datname = current_database())), "
    "sum(pg_stat_get_tuples_inserted(c) + pg_stat_get_tuples_updated(c) + pg_stat_get_tuples_deleted(c)) "
    "FROM unnest(ARRAY[" + ", ".join(f"'pg_catalog.{name}'" for name in _WATCHED_CATALOGS) + "]::regclass[]) AS c"
)
_NEXT_XID_SQL = "SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint"
_USER_TABLES_SQL = """
SELECT n.nspname, c.relname
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
  AND n.nspname NOT LIKE 'pg\\_temp\\_%'
  AND n.nspname NOT LIKE 'pg\\_toast\\_temp\\_%'
  AND c.relkind IN ('r', 'p')
  AND pg_relation_size(c.oid, 'main') > 0
ORDER BY 1, 2
"""
_FK_EDGES_SQL = """
SELECT cn.nspname, c.relname, pn.nspname, p.relname
FROM pg_constraint k
JOIN pg_class c ON c.oid = k.conrelid
JOIN pg_namespace cn ON cn.oid = c.relnamespace
JOIN pg_class p ON p.oid = k.confrelid
JOIN pg_namespace pn ON pn.oid = p.relnamespace
WHERE k.contype = 'f'
"""
_SEQUENCES_SQL = """
SELECT schemaname, sequencename, last_value, start_value
FROM pg_sequences
WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
"""
_PREPARE_CATALOG_STATE_SQL = "PREPARE _pdw_catalog_state(int4) AS " + _catalog_state_sql(prepared=True)
_PREPARE_SHARED_STATE_SQL = "PREPARE _pdw_shared_state(int4) AS " + _catalog_state_sql(
    prepared=True, shared_only=True
)
_PREPARE_USER_TABLES_SQL = "PREPARE _pdw_user_tables AS " + _USER_TABLES_SQL
_PREPARE_SEQUENCES_SQL = "PREPARE _pdw_sequences AS " + _SEQUENCES_SQL


@dataclass
class _TemplateBaseline:
    """What a fresh clone of a template holds, to compare a used slot with."""

    catalog_counts: dict[str, int]
    seeded_hashes: dict[tuple[str, str], str]
    sequences: dict[tuple[str, str], int | None]
    # Parent (schema, table) -> referencing child (schema, table) tuples.
    # Immutable for any clean slot because _slot_catalog_is_clean checks pg_constraint.
    fk_referencing: dict[tuple[str, str], tuple[tuple[str, str], ...]] = field(default_factory=dict)


@dataclass
class _WarmSlot:
    """A reusable per-worker database cloned from a template."""

    name: str
    url: str
    template: str
    baseline: _TemplateBaseline
    # Next xid when the slot was last known clean: a catalog tuple written at
    # or after it is the work of the test that just ran.
    xid_floor: int = 0
    # When this database's activity counters were last reset (never, in a new clone).
    counters_reset_at: datetime | None = None
    # Reusable autocommit connection for fast reset (warm relcache + prepared
    # catalog/table/sequence statements). Closed on discard, close, or LRU trim.
    conn: object | None = None
    prepared: bool = False


MAX_WARM_SLOTS_PER_WORKER = 2


def warm_slots_per_worker(
    env: Mapping[str, str] = os.environ,
    *,
    total_bytes: int | None = None,
) -> int:
    """Warm slot cache size per worker; scales up on high-RAM hosts with large tmpfs."""
    raw = env.get("PDW_TEST_WARM_SLOTS_PER_WORKER", "").strip()
    if raw.isdigit() and int(raw) >= 1:
        return int(raw)
    tmpfs_override = env.get("PDW_TEST_PG_TMPFS_SIZE", "").strip().lower()
    if tmpfs_override and tmpfs_override not in {"0", "off", "false", "no", "none"}:
        try:
            tmpfs_bytes = _env_bytes({"size": tmpfs_override}, "size", 0)
        except LocalTestStartupError:
            tmpfs_bytes = 0
        if 0 < tmpfs_bytes < 6 * _GIB:
            return MAX_WARM_SLOTS_PER_WORKER
    mem = total_memory_bytes() if total_bytes is None else total_bytes
    if mem is None or mem < 64 * _GIB:
        return MAX_WARM_SLOTS_PER_WORKER
    if mem >= 96 * _GIB:
        return 6
    return 4


def _max_persistent_slot_conns(*, total_bytes: int | None = None) -> int:
    mem = total_memory_bytes() if total_bytes is None else total_bytes
    return 4 if mem is not None and mem >= 64 * _GIB else 2


def warm_slots_enabled(env: Mapping[str, str] = os.environ) -> bool:
    raw = env.get("PDW_TEST_WARM_SLOTS", "").strip().lower()
    if raw in {"0", "false", "no", "off"}:
        return False
    return True


def _xid32(xid_floor: int) -> int:
    xid = xid_floor % 4294967296
    return xid if xid >= 3 else 3


def _next_xid(cursor) -> int:
    cursor.execute(_NEXT_XID_SQL)
    return int(cursor.fetchone()[0])


def _catalog_state(cursor, xid_floor: int, *, prepared: str = "") -> dict[str, tuple[int, int]]:
    floor_str = str(_xid32(xid_floor))
    if prepared:
        cursor.execute(f"EXECUTE {prepared}(age(%s::text::xid))", (floor_str,))
    else:
        cursor.execute(_CATALOG_STATE_SQL, {"floor": floor_str})
    return {catalog: (int(live), int(young)) for catalog, live, young in cursor.fetchall()}


def _table_rows_hash(cursor, schema: str, table: str) -> str:
    ident = psycopg2.sql.SQL("{}.{}").format(
        psycopg2.sql.Identifier(schema),
        psycopg2.sql.Identifier(table),
    )
    cursor.execute(
        psycopg2.sql.SQL(
            "SELECT COALESCE(md5(string_agg(t::text, E'\\n' ORDER BY t::text)), '') FROM {} AS t"
        ).format(ident)
    )
    return str(cursor.fetchone()[0])


def _seeded_hashes_match(cursor, seeded_hashes: Mapping[tuple[str, str], str]) -> bool:
    if not seeded_hashes:
        return True
    if len(seeded_hashes) == 1:
        (schema, table), expected_hash = next(iter(seeded_hashes.items()))
        return _table_rows_hash(cursor, schema, table) == expected_hash
    items = list(seeded_hashes.items())
    query = psycopg2.sql.SQL(" UNION ALL ").join(
        psycopg2.sql.SQL(
            "SELECT {idx} AS idx, COALESCE(md5(string_agg(t::text, E'\\n' ORDER BY t::text)), '') "
            "FROM {ident} AS t"
        ).format(
            idx=psycopg2.sql.Literal(idx),
            ident=psycopg2.sql.Identifier(schema, table),
        )
        for idx, ((schema, table), _) in enumerate(items)
    )
    cursor.execute(query)
    return all(str(row_hash) == items[int(idx)][1] for idx, row_hash in cursor.fetchall())


def _sequence_states(cursor, *, prepared: bool = False) -> dict[tuple[str, str], tuple[int | None, int]]:
    cursor.execute("EXECUTE _pdw_sequences" if prepared else _SEQUENCES_SQL)
    return {(schema, name): (last, start) for schema, name, last, start in cursor.fetchall()}


def _snapshot_template_baseline(url: str) -> tuple[_TemplateBaseline, int]:
    """The baseline of a fresh clone, and the xid floor it was taken at."""
    conn = psycopg2.connect(url, application_name="pdw-test-slot")
    conn.autocommit = True
    try:
        with conn.cursor() as cursor:
            floor = _next_xid(cursor)
            counts = {name: live for name, (live, _) in _catalog_state(cursor, floor).items()}
            cursor.execute(_USER_TABLES_SQL)
            seeded_hashes: dict[tuple[str, str], str] = {}
            for schema, table in cursor.fetchall():
                row_hash = _table_rows_hash(cursor, schema, table)
                if row_hash:
                    seeded_hashes[(schema, table)] = row_hash
            sequences = {key: last for key, (last, _) in _sequence_states(cursor).items()}
            fk_map: dict[tuple[str, str], set[tuple[str, str]]] = {}
            cursor.execute(_FK_EDGES_SQL)
            for child_schema, child, parent_schema, parent in cursor.fetchall():
                fk_map.setdefault((parent_schema, parent), set()).add((child_schema, child))
            fk_referencing = {parent: tuple(sorted(children)) for parent, children in fk_map.items()}
            return (
                _TemplateBaseline(
                    catalog_counts=counts,
                    seeded_hashes=seeded_hashes,
                    sequences=sequences,
                    fk_referencing=fk_referencing,
                ),
                floor,
            )
    finally:
        conn.close()


def _open_slot_connection(url: str):
    conn = psycopg2.connect(url, application_name="pdw-test-slot")
    conn.autocommit = True
    return conn


def _close_slot_connection(slot: "_WarmSlot") -> None:
    conn, slot.conn = slot.conn, None
    slot.prepared = False
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass


def _ensure_slot_prepared(slot: "_WarmSlot", cursor) -> None:
    if slot.prepared:
        return
    cursor.execute(_PREPARE_CATALOG_STATE_SQL)
    cursor.execute(_PREPARE_SHARED_STATE_SQL)
    cursor.execute(_PREPARE_USER_TABLES_SQL)
    cursor.execute(_PREPARE_SEQUENCES_SQL)
    slot.prepared = True


def _slot_catalog_is_clean(cursor, slot: "_WarmSlot") -> bool:
    """Most tests write no catalog row, and the counters say so in about 1 ms.

    Only when they do not (or someone else reset them) are all ~60k catalog
    rows read. The two shared catalogs are always read: their counters are the
    whole server's.
    """
    cursor.execute(_CATALOG_WRITES_SQL)
    reset_at, writes = cursor.fetchone()
    untouched = writes == 0 and reset_at == slot.counters_reset_at
    counts = slot.baseline.catalog_counts
    if not untouched:
        # One added or dropped relation is the usual case, and the cheapest to see.
        cursor.execute("SELECT count(*) FROM pg_catalog.pg_class")
        if cursor.fetchone()[0] != counts["pg_class"]:
            return False
    state = _catalog_state(
        cursor, slot.xid_floor, prepared="_pdw_shared_state" if untouched else "_pdw_catalog_state"
    )
    return set(state) == set(_SHARED_CATALOG_FILTERS if untouched else counts) and all(
        young == 0 and live == counts[name] for name, (live, young) in state.items()
    )


def _end_other_sessions(cursor) -> bool:
    """End every other session in this database and wait for each to exit; False if one is still there."""
    others = "FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
    cursor.execute(f"SELECT bool_and(pg_terminate_backend(pid, 10000)) {others}")
    if cursor.fetchone()[0] is not False:
        return True
    # False also means "no such session": one that was closing when it was
    # listed had gone before its signal, which a busy host makes likely. Only a
    # session that is still listed kept the slot from being cleaned.
    cursor.execute(f"SELECT count(*) {others}")
    return cursor.fetchone()[0] == 0


def _reset_warm_slot(slot: "_WarmSlot") -> bool:
    """Reset a warm slot in place to its template's contents.

    Returns True when the slot is again exactly a fresh clone, or False when
    the test changed something a TRUNCATE cannot undo (DDL, grants,
    comments, statistics, a seeded row, a sequence it cannot restore) and the
    slot must be dropped and cloned again.
    """
    baseline = slot.baseline
    reused_conn = slot.conn is not None and not getattr(slot.conn, "closed", True)
    conn = slot.conn if reused_conn else None
    try:
        if conn is None:
            _close_slot_connection(slot)
            conn = _open_slot_connection(slot.url)
            slot.conn = conn
        # End every other session first and wait for each to exit: an
        # exiting backend drops its temporary objects, and nothing it
        # holds (locks, prepared state, LISTEN) survives into the next test.
        try:
            with conn.cursor() as cursor:
                ended = _end_other_sessions(cursor)
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            if not reused_conn:
                raise
            # A test may have terminated our idle helper backend; reconnect once.
            _close_slot_connection(slot)
            conn = _open_slot_connection(slot.url)
            slot.conn = conn
            with conn.cursor() as cursor:
                ended = _end_other_sessions(cursor)
        if not ended:
            _close_slot_connection(slot)
            return False

        with conn.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()")
            if cursor.fetchone()[0]:
                _close_slot_connection(slot)
                return False

            _ensure_slot_prepared(slot, cursor)
            if not _slot_catalog_is_clean(cursor, slot):
                _close_slot_connection(slot)
                return False

            if not _seeded_hashes_match(cursor, baseline.seeded_hashes):
                _close_slot_connection(slot)
                return False

            # Any other table whose main fork has a page may hold rows (or dead
            # tuples). TRUNCATE gives it fresh empty files, as in a fresh clone:
            # a DELETE left dead tuples whose pruning by the next test's scan
            # wrote WAL (a Go test asserts an idle refresh writes none). A table
            # holding a foreign key to a truncated one must be truncated with
            # it; if that would empty a seeded table, clone the slot again.
            cursor.execute("EXECUTE _pdw_user_tables")
            dirty = {tuple(key) for key in cursor.fetchall()} - set(baseline.seeded_hashes)
            if dirty:
                referencing = baseline.fk_referencing
                todo = list(dirty)
                while todo:
                    for child in referencing.get(todo.pop(), ()):
                        if child not in dirty:
                            dirty.add(child)
                            todo.append(child)
                if dirty & set(baseline.seeded_hashes):
                    _close_slot_connection(slot)
                    return False
                # Replica mode: no user truncate triggers (append-only guards).
                # Single round-trip transaction block; SET LOCAL resets on COMMIT.
                cursor.execute(
                    psycopg2.sql.SQL(
                        "BEGIN; SET LOCAL session_replication_role = 'replica'; TRUNCATE {}; COMMIT"
                    ).format(
                        psycopg2.sql.SQL(", ").join(
                            psycopg2.sql.Identifier(schema, table) for schema, table in sorted(dirty)
                        )
                    )
                )

            # Put every sequence back where the template left it: a template
            # whose provisioner seeded rows has advanced sequences, and
            # restarting those would hand the next test a duplicate key.
            if baseline.sequences:
                current = _sequence_states(cursor, prepared=True)
                if set(current) != set(baseline.sequences):
                    _close_slot_connection(slot)
                    return False
                setval_calls = []
                for (schema, name), (last, start) in current.items():
                    expected = baseline.sequences[(schema, name)]
                    if last == expected:
                        continue
                    ident = psycopg2.sql.Literal(f"{psycopg2.sql.Identifier(schema, name).as_string(cursor)}")
                    if expected is None:
                        setval_calls.append(
                            psycopg2.sql.SQL("setval({}::regclass, {}, false)").format(
                                ident, psycopg2.sql.Literal(start)
                            )
                        )
                    else:
                        setval_calls.append(
                            psycopg2.sql.SQL("setval({}::regclass, {}, true)").format(
                                ident, psycopg2.sql.Literal(expected)
                            )
                        )
                if setval_calls:
                    cursor.execute(
                        psycopg2.sql.SQL("SELECT {}").format(psycopg2.sql.SQL(", ").join(setval_calls))
                    )

            # A fresh clone starts with zero activity counters (n_tup_ins, scans).
            # This session's own (its TRUNCATE) must be reported before the reset,
            # or they would show up after it as the next test's.
            cursor.execute("SELECT pg_stat_force_next_flush()")
            # Capture the new xid floor in the same round-trip, after TRUNCATE/setval.
            cursor.execute("SELECT pg_stat_reset(), pg_snapshot_xmax(pg_current_snapshot())::text::bigint")
            slot.xid_floor = int(cursor.fetchone()[1])
            cursor.execute(_CATALOG_WRITES_SQL)
            slot.counters_reset_at = cursor.fetchone()[0]
        return True
    except Exception:
        _close_slot_connection(slot)
        return False


_active: ActiveDatabase | None = None


def active_database() -> ActiveDatabase | None:
    return _active


def set_active_database(database: ActiveDatabase | None) -> None:
    global _active
    _active = database


def warehouse_database_name(warehouse: object) -> str | None:
    info = getattr(getattr(warehouse, "_connection", None), "info", None)
    return getattr(info, "dbname", None)


def provisions_template(function: Callable[..., object]) -> Callable[..., object]:
    """Mark a helper that provisions a whole test warehouse.

    A test that calls it starts from a database cloned from a template the
    helper itself built, in the namespace make_test_schema() hands that test
    first, so the helper's first call on that warehouse has nothing left to do.
    A second call runs it. So does a call on another database, which costs
    seconds, so the test must say why: @pytest.mark.builds_schema("reason").
    """

    @functools.wraps(function)
    def provision(warehouse, *args, **kwargs):
        active = _active
        in_slot = (
            active is not None
            and active.provisioner is provision
            and getattr(warehouse, "schema_namespace", None) == active.namespace
            and warehouse_database_name(warehouse) == active.name
        )
        if in_slot and not active.provisioned:
            active.provisioned = True
            return None
        # Without slots (a configured database) every call has to build.
        if active is not None and not in_slot and not active.builds_schema:
            raise AssertionError(
                f"{provision.__name__} would build every table for this test instead of cloning its template. "
                "Call it from the test, a fixture or an imported helper, on the first warehouse the test opens, "
                'or state why with @pytest.mark.builds_schema("reason").'
            )
        return function(warehouse, *args, **kwargs)

    setattr(provision, _OPENS_TEST_DATABASE, True)
    setattr(provision, _PROVISIONS_TEMPLATE, True)
    return provision


def template_provisioner(function: Callable[..., object]) -> Callable[..., object] | None:
    """The @provisions_template helper a test or fixture calls, if exactly one."""
    found: set[Callable[..., object]] = set()
    seen: set[int] = set()

    def visit(candidate: object) -> None:
        if not inspect.isfunction(candidate) or id(candidate) in seen:
            return
        seen.add(id(candidate))
        if getattr(candidate, _PROVISIONS_TEMPLATE, False):
            found.add(candidate)
            return
        for name in candidate.__code__.co_names:
            referenced = candidate.__globals__.get(name)
            if inspect.isfunction(referenced) and (
                getattr(referenced, _PROVISIONS_TEMPLATE, False)
                or getattr(referenced, "__module__", "").startswith("tests.")
                or getattr(referenced, "__module__", "") == getattr(function, "__module__", "")
            ):
                visit(referenced)
        for cell in candidate.__closure__ or ():
            try:
                visit(cell.cell_contents)
            except ValueError:
                continue

    visit(function)
    return next(iter(found)) if len(found) == 1 else None


class DisposableDatabases:
    """Cluster-shared templates and per-worker clones in the run's own cluster."""

    def __init__(self, admin, admin_url: str, worker: str, namespace: str, *, run_id: str = "") -> None:
        self._admin = admin
        self._admin_url = admin_url
        self._worker = worker
        self._run_id = run_id
        self._clone_prefix = f"pdw_r{run_id}_{worker}_" if run_id else f"pdw_{worker}_"
        self.namespace = namespace
        ext_hash = hashlib.sha256(",".join(sorted(POSTGRES_EXTENSIONS)).encode("utf-8")).hexdigest()[:8]
        self.base_template = f"pdw_tmpl_ext_{ext_hash}"
        self.constructor_template = f"pdw_tmpl_ctor_{warehouse_schema_hash()}"
        self._template_names: dict[int, str] = {}
        self._resolved: dict[tuple, str] = {}
        self._ephemeral_templates: set[str] = set()
        self._warm_slots: dict[str, _WarmSlot] = {}
        self._slot_by_url: dict[str, _WarmSlot] = {}
        self._baselines: dict[str, _TemplateBaseline] = {}
        self._clones = 0
        self._slot_counter = 0
        self._touched: dict[str, float] = {}
        self._max_persistent_conns = _max_persistent_slot_conns()

    @classmethod
    def create(cls, admin_url: str, *, worker: str, run_id: str | None = None) -> "DisposableDatabases":
        if not re.fullmatch(r"gw\d+|main", worker):
            raise LocalTestStartupError(f"unexpected xdist worker id {worker!r}")
        resolved_run_id = (
            os.environ.get(RUN_ID_ENV, "").strip() if run_id is None else run_id.strip()
        )
        namespace = f"pdw_test_tmpl_{warehouse_schema_hash()}"
        try:
            # Connect the admin handle to the cluster-shared `postgres` database
            # so pg_advisory_lock coordinates template builds across ALL workers
            # and concurrent runs (advisory locks are per-database).
            cluster_admin_url = urlunsplit(urlsplit(admin_url)._replace(path="/postgres"))
            admin = psycopg2.connect(cluster_admin_url)
            admin.autocommit = True
            databases = cls(admin, admin_url, worker, namespace, run_id=resolved_run_id)
            databases._drop_matching(databases._clone_prefix)
            databases._ensure_cluster_template(
                databases.base_template,
                source_template="template0",
                builder=databases._install_template_extensions,
            )
        except psycopg2.Error as error:
            raise LocalTestStartupError(
                f"Local integration startup failed: could not create {worker}'s template database: {error}. "
                f"Retry `uv run pytest`, or explicitly run `{_UNIT_ONLY_COMMAND}`."
            ) from error
        return databases

    def _install_template_extensions(self, url: str) -> None:
        connection = psycopg2.connect(url)
        connection.autocommit = True
        try:
            with connection.cursor() as cursor:
                for extension in sorted(POSTGRES_EXTENSIONS):
                    cursor.execute(f"CREATE EXTENSION IF NOT EXISTS {extension}")
        finally:
            connection.close()

    def _database_exists(self, name: str) -> bool:
        with self._admin.cursor() as cursor:
            cursor.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,))
            return cursor.fetchone() is not None

    def _ensure_cluster_template(
        self,
        name: str,
        *,
        source_template: str,
        builder: Callable[[str], None],
    ) -> str:
        """Build ``name`` once per cluster under a Postgres advisory lock."""
        if self._database_exists(name):
            self._touch(name, force=True)
            return name
        lock_key = _advisory_lock_key(name)
        with self._admin.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
            # Shared GC lock: the collector never drops a staging database
            # (or this template) while it is being built.
            cursor.execute("SELECT pg_advisory_lock_shared(%s)", (TEMPLATE_GC_LOCK_KEY,))
        staging = f"{STAGING_PREFIX}{uuid.uuid4().hex[:12]}"
        published = False
        try:
            if self._database_exists(name):
                self._touch(name, force=True)
                return name
            strategy = f" STRATEGY {CLONE_STRATEGY}" if source_template != "template0" else ""
            self._execute(f"CREATE DATABASE {{}} TEMPLATE {{}}{strategy}", staging, source_template)
            builder(self._url(staging))
            with self._admin.cursor() as cursor:
                cursor.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = %s AND pid <> pg_backend_pid()",
                    (staging,),
                )
            try:
                self._execute("ALTER DATABASE {} RENAME TO {}", staging, name)
            except psycopg2.errors.DuplicateDatabase:
                return name
            published = True
            self._touch(name, force=True)
            return name
        finally:
            if not published:
                try:
                    self._execute("DROP DATABASE IF EXISTS {} WITH (FORCE)", staging)
                except psycopg2.Error:
                    pass
            with self._admin.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock_shared(%s)", (TEMPLATE_GC_LOCK_KEY,))
                cursor.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))

    def _touch(self, name: str, *, force: bool = False) -> None:
        """Stamp a shared template as used, so the collector keeps it."""
        if not name.startswith(TEMPLATE_PREFIX):
            return
        now = time.monotonic()
        if not force and now - self._touched.get(name, float("-inf")) < TEMPLATE_TOUCH_INTERVAL_SECONDS:
            return
        with self._admin.cursor() as cursor:
            ensure_template_usage_table(cursor)
            touch_template(cursor, name)
        self._touched[name] = now

    def template_name(self, provisioner: Callable[..., object] | None) -> str:
        """The cluster-shared name ``template_for`` resolves to, without building it."""
        if provisioner is None:
            return self.constructor_template
        key = id(provisioner)
        if key not in self._template_names:
            prov_hash, is_shared = _provisioner_template_key(provisioner)
            self._template_names[key] = (
                f"{TEMPLATE_PREFIX}p_{prov_hash}" if is_shared else f"{self._clone_prefix}p_{prov_hash}"
            )
        return self._template_names[key]

    def _run_private_name(self, shared_name: str) -> str:
        # One copy per run, shared by its workers (built once under the same
        # advisory lock) and dropped with the run's databases.
        suffix = shared_name.removeprefix(TEMPLATE_PREFIX)
        return f"pdw_r{self._run_id}_t_{suffix}" if self._run_id else f"{self._clone_prefix}t_{suffix}"

    def ensure_constructor_template(self, *, private: bool = False) -> str:
        """Build the constructor-initialized template (schemas + grants + comments) once per cluster.

        ``private`` builds this run's own copy instead of reusing the cluster's,
        so the build's code runs (and is seen) in this run; bin/pytest-fast
        asks for that when its map has not recorded this template's build.
        """
        cache_key = ("ctor", private)
        if cache_key not in self._resolved:
            from personal_data_warehouse.postgres import PostgresWarehouse

            def build(staging_url: str) -> None:
                warehouse = PostgresWarehouse(staging_url, schema=self.namespace)
                warehouse.close()

            name = self._run_private_name(self.constructor_template) if private else self.constructor_template
            # A run-private copy is shared by the run's workers, so no worker
            # drops it at its own close: the controller drops every pdw_r<run>_
            # database when the run ends (and the collector, if it crashed).
            self._ensure_cluster_template(name, source_template=self.base_template, builder=build)
            self._resolved[cache_key] = name
        return self._resolved[cache_key]

    def template_for(
        self,
        provisioner: Callable[..., object] | None,
        *,
        private: bool = False,
        private_base: bool | None = None,
    ) -> str:
        """The constructor-initialized template, or the one ``provisioner`` built.

        ``private`` / ``private_base`` build this run's own copy of the
        provisioner's template / of the constructor template it starts from.
        """
        if provisioner is None:
            return self.ensure_constructor_template(private=private)
        private_base = private if private_base is None else private_base
        cache_key = (id(provisioner), private, private_base)
        if cache_key not in self._resolved:
            from personal_data_warehouse.postgres import PostgresWarehouse

            shared_name = self.template_name(provisioner)
            is_shared = shared_name.startswith(TEMPLATE_PREFIX)
            name = self._run_private_name(shared_name) if private and is_shared else shared_name

            def build(staging_url: str) -> None:
                warehouse = PostgresWarehouse(staging_url, schema=self.namespace)
                try:
                    getattr(provisioner, "__wrapped__", provisioner)(warehouse)
                finally:
                    warehouse.close()

            source = self.ensure_constructor_template(private=private_base)
            self._ensure_cluster_template(name, source_template=source, builder=build)
            if not is_shared:
                self._ephemeral_templates.add(name)
            self._resolved[cache_key] = name
        return self._resolved[cache_key]

    def clone(self, template: str) -> str:
        self._touch(template)
        self._clones += 1
        name = f"{self._clone_prefix}c{self._clones}"
        self._execute(f"CREATE DATABASE {{}} TEMPLATE {{}} STRATEGY {CLONE_STRATEGY}", name, template)
        return self._url(name)

    def drop(self, url: str) -> None:
        self._execute("DROP DATABASE IF EXISTS {} WITH (FORCE)", urlsplit(url).path.lstrip("/"))

    def acquire_slot(self, template: str, *, fresh: bool = False) -> str:
        """Return a database URL for one test, reusing a warm slot when allowed."""
        if fresh or not warm_slots_enabled():
            return self.clone(template)
        slot = self._warm_slots.get(template)
        if slot is not None:
            # Refresh LRU order.
            self._warm_slots[template] = self._warm_slots.pop(template)
            self._trim_slot_connections()
            return slot.url
        limit = warm_slots_per_worker()
        while len(self._warm_slots) >= limit:
            _, evicted = next(iter(self._warm_slots.items()))
            self._discard_slot(evicted)
        self._touch(template)
        self._slot_counter += 1
        name = f"{self._clone_prefix}s{self._slot_counter}"
        self._execute(f"CREATE DATABASE {{}} TEMPLATE {{}} STRATEGY {CLONE_STRATEGY}", name, template)
        url = self._url(name)
        baseline = self._baselines.get(template)
        if baseline is None:
            baseline, floor = _snapshot_template_baseline(url)
            self._baselines[template] = baseline
        else:
            # Clones share the template's immutable contents. Only the xid
            # boundary is new, and transaction IDs are cluster-wide.
            with self._admin.cursor() as cursor:
                floor = _next_xid(cursor)
        slot = _WarmSlot(name=name, url=url, template=template, baseline=baseline, xid_floor=floor)
        self._warm_slots[template] = slot
        self._slot_by_url[url] = slot
        self._trim_slot_connections()
        return url

    def _trim_slot_connections(self) -> None:
        """Keep persistent reset connections only on the hottest warm slots."""
        keep = self._max_persistent_conns
        if len(self._warm_slots) <= keep:
            return
        for slot in list(self._warm_slots.values())[:-keep]:
            _close_slot_connection(slot)

    def release_slot(self, url: str, *, fresh: bool = False) -> None:
        """Reset a warm slot in place, or discard & drop it if DDL/seeded rows mutated."""
        if fresh or not warm_slots_enabled():
            self.drop(url)
            return
        slot = self._slot_by_url.get(url)
        if slot is None:
            self.drop(url)
            return
        if not _reset_warm_slot(slot):
            self._discard_slot(slot)

    def _discard_slot(self, slot: _WarmSlot) -> None:
        _close_slot_connection(slot)
        if self._warm_slots.get(slot.template) is slot:
            self._warm_slots.pop(slot.template, None)
        self._slot_by_url.pop(slot.url, None)
        self.drop(slot.url)

    def existing(self) -> list[str]:
        """This worker's per-test clones still present."""
        with self._admin.cursor() as cursor:
            cursor.execute(
                "SELECT datname FROM pg_database WHERE starts_with(datname, %s) ORDER BY datname",
                (f"{self._clone_prefix}c",),
            )
            return [row[0] for row in cursor.fetchall()]

    def close(self) -> None:
        try:
            for slot in list(self._slot_by_url.values()):
                _close_slot_connection(slot)
            self._warm_slots.clear()
            self._slot_by_url.clear()
            self._drop_matching(self._clone_prefix)
            for name in list(self._ephemeral_templates):
                self._execute("DROP DATABASE IF EXISTS {} WITH (FORCE)", name)
            self._ephemeral_templates.clear()
        finally:
            self._admin.close()

    def _drop_matching(self, prefix: str) -> None:
        with self._admin.cursor() as cursor:
            cursor.execute("SELECT datname FROM pg_database WHERE starts_with(datname, %s)", (prefix,))
            names = [row[0] for row in cursor.fetchall()]
        for name in names:
            self._execute("DROP DATABASE IF EXISTS {} WITH (FORCE)", name)

    def _execute(self, statement: str, *names: str) -> None:
        with self._admin.cursor() as cursor:
            cursor.execute(psycopg2.sql.SQL(statement).format(*map(psycopg2.sql.Identifier, names)))

    def _url(self, database: str) -> str:
        return urlunsplit(urlsplit(self._admin_url)._replace(path=f"/{database}"))


#: Suites that may own a disposable Postgres on one host at once. On
#: 2026-11-11 about ten agents' suites ran together on mew-dev: load reached
#: 190, one `docker run` took 69 s, every suite's Postgres missed its
#: readiness timeout, and each suite's ~7 GB of writes went to the disk the
#: production warehouse reads from. Override with PDW_TEST_MAX_SUITES.
DEFAULT_MAX_SUITES = 3
#: How long a suite waits for a slot before failing with a clear message.
SUITE_SLOT_WAIT_SECONDS = 20 * 60


def default_max_suites(*, cpus: int | None = None, total_bytes: int | None = None) -> int:
    """Host-capacity-aware default concurrent suite cap (3 on <=24c or <=32 GiB)."""
    host_cpus = host_cpu_count() if cpus is None else cpus
    mem = total_memory_bytes() if total_bytes is None else total_bytes
    if mem is None or mem < 64 * _GIB or host_cpus < 32:
        return DEFAULT_MAX_SUITES
    if mem >= 96 * _GIB and host_cpus >= 48:
        return 6
    return 4


class SuiteSlots:
    """A host-wide cap on concurrent suites: one flock-held file per slot.

    The kernel drops a flock when its process exits, so a crashed or killed
    suite never leaks a slot.
    """

    def __init__(
        self,
        directory: str | os.PathLike[str] = "/tmp/pdw-test-suite-slots",
        *,
        slots: int = DEFAULT_MAX_SUITES,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        wait_seconds: float = SUITE_SLOT_WAIT_SECONDS,
    ) -> None:
        self._directory = Path(directory)
        self._slots = max(1, slots)
        self._sleep = sleep
        self._monotonic = monotonic
        self._wait_seconds = wait_seconds
        self._held: int | None = None

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str],
        *,
        cpus: int | None = None,
        total_bytes: int | None = None,
    ) -> "SuiteSlots":
        raw = env.get("PDW_TEST_MAX_SUITES", "").strip()
        slots = int(raw) if raw.isdigit() and int(raw) >= 1 else default_max_suites(cpus=cpus, total_bytes=total_bytes)
        return cls(slots=slots)

    def acquire(self) -> None:
        self._directory.mkdir(mode=0o777, parents=True, exist_ok=True)
        deadline = self._monotonic() + self._wait_seconds
        while True:
            for slot in range(self._slots):
                fd = os.open(self._directory / f"slot-{slot}", os.O_RDWR | os.O_CREAT, 0o666)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    os.close(fd)
                    continue
                self._held = fd
                return
            if self._monotonic() >= deadline:
                raise LocalTestStartupError(
                    f"all {self._slots} test-suite slots on this host stayed busy for "
                    f"{self._wait_seconds:.0f}s; wait for another suite to finish, or raise "
                    "PDW_TEST_MAX_SUITES if this host has room"
                )
            self._sleep(5)

    def release(self) -> None:
        fd, self._held = self._held, None
        if fd is not None:
            os.close(fd)


def persistent_postgres_enabled(env: Mapping[str, str]) -> bool:
    """Whether to reuse a persistent per-host tmpfs test Postgres container."""
    ephemeral = env.get("PDW_TEST_PG_EPHEMERAL", "").strip().lower()
    if ephemeral in {"1", "true", "yes", "on"}:
        return False
    raw = env.get("PDW_TEST_PG_PERSISTENT", "").strip().lower()
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    return not bool(env.get("CI"))


def default_persistent_container_name(env: Mapping[str, str]) -> str:
    override = env.get("PDW_TEST_PG_CONTAINER", "").strip()
    if override:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", override):
            raise LocalTestStartupError(f"invalid PDW_TEST_PG_CONTAINER: {override!r}")
        return override
    uid = os.getuid() if hasattr(os, "getuid") else 0
    return f"pdw-test-pg-{uid}"


def default_persistent_tmpfs_size(*, total_bytes: int | None = None) -> str:
    """Scale persistent tmpfs with host RAM so high-worker hosts never hit ENOSPC."""
    mem = total_memory_bytes() if total_bytes is None else total_bytes
    if mem is None or mem < 64 * _GIB:
        return DEFAULT_PERSISTENT_TMPFS_SIZE
    if mem >= 96 * _GIB:
        return "12g"
    return "6g"


def _persistent_tmpfs_size(env: Mapping[str, str], *, total_bytes: int | None = None) -> str | None:
    if "PDW_TEST_PG_TMPFS_SIZE" in env:
        raw = env["PDW_TEST_PG_TMPFS_SIZE"].strip().lower()
        if raw in {"", "0", "off", "false", "no", "none"}:
            return None
        return raw
    return default_persistent_tmpfs_size(total_bytes=total_bytes)


def _persistent_memory_limit(env: Mapping[str, str], tmpfs_size: str | None) -> str:
    """The container's cgroup cap. tmpfs pages are charged to it, so the
    default is the tmpfs size plus Postgres headroom (1024m on <=3g tmpfs,
    2048m on >=6g tmpfs to cover larger shared_buffers and backend pools)."""
    override = env.get("PDW_TEST_PG_MEMORY", "").strip().lower()
    if override:
        return override
    tmpfs_mb = _env_bytes({"size": tmpfs_size}, "size", 0) // (1024 * 1024) if tmpfs_size else 0
    return f"{tmpfs_mb + _postgres_headroom_mb(tmpfs_size)}m"


def _postgres_headroom_mb(tmpfs_size: str | None) -> int:
    """The memory the container has beside its tmpfs, for Postgres itself."""
    large = tmpfs_size and _env_bytes({"size": tmpfs_size}, "size", 0) >= 6 * _GIB
    return 2048 if large else 1024


def _shm_size(tmpfs_size: str | None) -> str:
    """The container's /dev/shm: a quarter of the headroom, 256m or 512m.

    Every database on the server shares one pg_textsearch cache area there.
    Its segments grow in pairs (1, 1, 2, 2, 4, 4, ... MB), so Docker's 64 MB
    ends at the 16 MB pair, once 30 MB are in use. 256 MB holds every pair up
    to 32 MB (126 MB), and as much again for parallel queries and index
    builds. It is a limit and not a reservation, but what is written counts
    against the container's memory cap: a full /dev/shm fails one statement,
    a full cap kills the server, so most of the headroom stays with Postgres.
    """
    return f"{_postgres_headroom_mb(tmpfs_size) // 4}m"


DEFAULT_PERSISTENT_MAX_CONNECTIONS = 300
DEFAULT_PERSISTENT_SHARED_BUFFERS = "64MB"


def default_persistent_max_connections(
    *,
    cpus: int | None = None,
    total_bytes: int | None = None,
) -> int:
    host_cpus = host_cpu_count() if cpus is None else cpus
    mem = total_memory_bytes() if total_bytes is None else total_bytes
    if mem is not None and mem >= 64 * _GIB and host_cpus >= 32:
        return 600
    return DEFAULT_PERSISTENT_MAX_CONNECTIONS


def _persistent_max_connections(
    env: Mapping[str, str] | None,
    *,
    cpus: int | None = None,
    total_bytes: int | None = None,
) -> int:
    raw = (env or {}).get("PDW_TEST_PG_MAX_CONNECTIONS", "").strip()
    if raw.isdigit() and int(raw) >= 100:
        return int(raw)
    return default_persistent_max_connections(cpus=cpus, total_bytes=total_bytes)


def default_persistent_shared_buffers(*, total_bytes: int | None = None) -> str:
    mem = total_memory_bytes() if total_bytes is None else total_bytes
    if mem is not None and mem >= 64 * _GIB:
        return "256MB"
    return DEFAULT_PERSISTENT_SHARED_BUFFERS


def _persistent_postgres_args(
    *,
    persistent: bool,
    env: Mapping[str, str] | None = None,
    cpus: int | None = None,
    total_bytes: int | None = None,
) -> list[str]:
    shared_buffers = (
        default_persistent_shared_buffers(total_bytes=total_bytes)
        if persistent
        else DEFAULT_PERSISTENT_SHARED_BUFFERS
    )
    args = [
        "postgres",
        "-c",
        "shared_preload_libraries=pg_textsearch",
        # Disposable database: durability buys nothing, and on
        # Docker-for-Mac every fsync is a virtual block device round
        # trip (~1.4 ms measured 2026-09-20). Measured on the same 167
        # DB-heavy tests: 352s with fsync on, 190s with these off.
        "-c",
        "fsync=off",
        "-c",
        "synchronous_commit=off",
        "-c",
        "full_page_writes=off",
        # Bound disposable Postgres memory: test tables hold only a few
        # rows, so smaller buffers cut shared + per-backend RAM cleanly;
        # large persistent hosts get 256MB to avoid cross-worker eviction.
        "-c",
        f"shared_buffers={shared_buffers}",
        "-c",
        "work_mem=2MB",
        "-c",
        "maintenance_work_mem=32MB",
        "-c",
        "max_wal_size=256MB",
        # Postgres 18's I/O workers keep an entry for every file they ever read
        # and walk them all at each DROP DATABASE: after four hours one drop
        # took 130 ms and 290 ms of CPU, against 14 ms without them (2027-01-02).
        "-c",
        "io_method=sync",
    ]
    if persistent:
        args += [
            # WAL lives on the same tmpfs; every FILE_COPY clone checkpoints,
            # so little of it is ever needed.
            "-c",
            "max_wal_size=96MB",
            "-c",
            "min_wal_size=32MB",
            "-c",
            "autovacuum=off",
            # No replication or recovery on this disposable cluster. Avoid
            # logging bulk loads and new relations for standby servers.
            "-c",
            "wal_level=minimal",
            "-c",
            "max_wal_senders=0",
            "-c",
            "jit=off",
            "-c",
            f"max_connections={_persistent_max_connections(env, cpus=cpus, total_bytes=total_bytes)}",
        ]
    else:
        # The persistent cluster gets this from hold_back_parallel_workers().
        args += ["-c", f"max_parallel_workers={SHARED_PARALLEL_WORKERS}"]
    return args


class PostgresTestRuntime:
    """Own or reuse one disposable extension-complete Postgres for a pytest session."""

    def __init__(
        self,
        *,
        env: MutableMapping[str, str] = os.environ,
        runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
        which: Callable[[str], str | None] = shutil.which,
        name_factory: Callable[[], str] = lambda: f"pdw-tests-{uuid.uuid4().hex}",
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        readiness_timeout_seconds: float = 120,
        unit_only: bool = False,
        probe_configured_url: Callable[[str], None] = refuse_live_warehouse,
        probe_server_url: Callable[[str], None] = refuse_live_server,
        suite_slots: SuiteSlots | None = None,
        connect: Callable[..., object] | None = None,
        persistent: bool | None = None,
        lock_dir: str | os.PathLike[str] | None = None,
    ) -> None:
        self._env = env
        self._suite_slots = suite_slots if suite_slots is not None else SuiteSlots.from_env(env)
        self._slot_held = False
        self._probe_configured_url = probe_configured_url
        self._probe_server_url = probe_server_url
        self._runner = runner
        self._which = which
        self._name_factory = name_factory
        self._sleep = sleep
        self._monotonic = monotonic
        self._readiness_timeout_seconds = readiness_timeout_seconds
        self._unit_only = unit_only
        self._connect = connect
        self._persistent = persistent_postgres_enabled(env) if persistent is None else persistent
        self._lock_dir = Path(
            lock_dir
            if lock_dir is not None
            else env.get("PDW_TEST_PG_LOCK_DIR", DEFAULT_PERSISTENT_LOCK_DIR)
        )
        self._owned_container: str | None = None
        self._destroy_on_close: bool = True
        self._injected_url: str | None = None
        self._run_id: str | None = None
        self._run_lock_fd: int | None = None
        self._collected: list[str] = []
        self._reused_persistent: bool = False
        self._outside_server: bool = False
        self._replaced_url: str | None = None

    @property
    def owned_container(self) -> str | None:
        return self._owned_container

    @property
    def outside_server(self) -> bool:
        return self._outside_server

    @property
    def reused_persistent(self) -> bool:
        return self._reused_persistent

    @property
    def run_id(self) -> str | None:
        return self._run_id

    @property
    def uses_tmpfs(self) -> bool:
        return (
            self._owned_container is not None
            and not self._destroy_on_close
            and _persistent_tmpfs_size(self._env) is not None
        )

    def start(self) -> str | None:
        if self._unit_only:
            return None
        if not self._env.get("PYTEST_XDIST_WORKER"):
            # Workers inherit their controller's run id. Any other id was preset
            # by the caller, and nobody holds its lock: the collector would take
            # this run for a crashed one and drop the databases it is using.
            self._env.pop(RUN_ID_ENV, None)
            server_url = self._env.get(OUTSIDE_SERVER_URL_ENV, "").strip()
            if server_url:
                return self._use_outside_server(server_url)
        configured_url = self._env.get("POSTGRES_DATABASE_URL", "").strip()
        if configured_url:
            if configured_url != self._env.get(OWNED_POSTGRES_URL_ENV, "").strip():
                self._probe_configured_url(configured_url)
            return configured_url
        if self._which("docker") is None:
            self._raise_startup_error("Docker CLI is not installed")

        daemon = self._run(["docker", "info"], timeout=30, failure="Docker daemon is unavailable")
        if int(getattr(daemon, "returncode", 1)) != 0:
            self._raise_startup_error("Docker daemon is unavailable")

        # One of a few host-wide slots, held until close(): see SuiteSlots.
        self._suite_slots.acquire()
        self._slot_held = True
        image = self._env.get("PDW_POSTGRES_IMAGE", "").strip() or DEFAULT_POSTGRES_IMAGE
        if self._persistent:
            try:
                return self._start_or_reuse_persistent(image)
            except LocalTestStartupError:
                # Fall back to an ephemeral container if persistent setup fails.
                if not self._slot_held:
                    self._suite_slots.acquire()
                    self._slot_held = True
                self._owned_container = None
                self._destroy_on_close = True
                self._reused_persistent = False
        container = self._name_factory()
        self._owned_container = container
        self._destroy_on_close = True
        try:
            return self._start_owned_container(container, image, persistent=False)
        except BaseException:
            self.close()
            raise

    def _use_outside_server(self, url: str) -> str:
        """Run on a server somebody else started, as on the persistent container.

        Every run that shares the server must share this lock directory: the
        collector drops the databases of a run whose lock it finds free.
        """
        parts = urlsplit(url)
        if parts.scheme not in {"postgres", "postgresql"} or not parts.hostname or not parts.path.strip("/"):
            raise LocalTestStartupError(
                f"{OUTSIDE_SERVER_URL_ENV} must look like postgresql://user:password@host:5432/database"
            )
        try:
            self._probe_server_url(url)
        except psycopg2.Error as error:
            raise LocalTestStartupError(f"could not check the server {OUTSIDE_SERVER_URL_ENV} names: {error}") from error
        self._outside_server = True
        self._replaced_url = self._env.get("POSTGRES_DATABASE_URL")
        self._env["POSTGRES_DATABASE_URL"] = self._injected_url = url
        self._lock_dir.mkdir(mode=0o777, parents=True, exist_ok=True)
        server = hashlib.sha256(f"{parts.hostname}:{parts.port or 5432}".encode("utf-8")).hexdigest()[:12]
        fd = os.open(self._lock_dir / f"server-{server}.lock", os.O_RDWR | os.O_CREAT, 0o666)
        try:
            # Two runs creating the same extension at once fail each other.
            fcntl.flock(fd, fcntl.LOCK_EX)
            self._install_extensions_direct(url)
            self._begin_run(url)
        except BaseException:
            self.close()
            raise
        finally:
            os.close(fd)
        return url

    def _image_digest(self, image: str) -> str:
        inspected = self._run(
            ["docker", "image", "inspect", "-f", "{{.Id}}", image],
            timeout=15,
            failure=f"could not inspect image {image}",
        )
        if int(getattr(inspected, "returncode", 1)) == 0:
            digest = str(getattr(inspected, "stdout", "") or "").strip()
            if digest:
                return digest
        return image

    def _persistent_config_hash(self, image: str, tmpfs_size: str | None) -> str:
        memory = _persistent_memory_limit(self._env, tmpfs_size)
        payload = "\n".join(
            [
                f"image={image}",
                f"digest={self._image_digest(image)}",
                f"tmpfs={tmpfs_size or 'none'}",
                f"memory={memory}",
                f"shm={_shm_size(tmpfs_size)}",
                f"port={self._env.get('PDW_TEST_PG_PORT', '').strip()}",
                f"args={' '.join(_persistent_postgres_args(persistent=True, env=self._env))}",
                f"ext={','.join(sorted(POSTGRES_EXTENSIONS))}",
            ]
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def _probe_live_url(self, url: str) -> bool:
        connect_fn = self._connect if self._connect is not None else psycopg2.connect
        try:
            conn = connect_fn(url, connect_timeout=2)
        except Exception:
            return False
        try:
            conn.autocommit = True
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1")
                if cursor.fetchone() != (1,):
                    return False
                cursor.execute(
                    "SELECT extname FROM pg_extension WHERE extname = ANY(%s)",
                    (sorted(POSTGRES_EXTENSIONS),),
                )
                found = {row[0] for row in cursor.fetchall()}
                return POSTGRES_EXTENSIONS <= found
        except Exception:
            return False
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def _start_or_reuse_persistent(self, image: str) -> str:
        container = default_persistent_container_name(self._env)
        tmpfs_size = _persistent_tmpfs_size(self._env)
        config_hash = self._persistent_config_hash(image, tmpfs_size)
        self._lock_dir.mkdir(mode=0o777, parents=True, exist_ok=True)
        lock_path = self._lock_dir / f"{container}.lock"
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o666)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            inspected = self._run(
                [
                    "docker",
                    "inspect",
                    "-f",
                    f"{{{{.State.Running}}}} {{{{index .Config.Labels \"{PERSISTENT_PG_LABEL}\"}}}}",
                    container,
                ],
                timeout=15,
                failure=f"could not inspect persistent Postgres container {container}",
            )
            if int(getattr(inspected, "returncode", 1)) == 0:
                parts = str(getattr(inspected, "stdout", "") or "").strip().split()
                is_running = len(parts) >= 1 and parts[0] == "true"
                existing_hash = parts[1] if len(parts) >= 2 else ""
                if is_running and existing_hash == config_hash:
                    published = self._run(
                        ["docker", "port", container, "5432/tcp"],
                        timeout=15,
                        failure="could not resolve persistent Postgres port",
                    )
                    port = (
                        self._parse_port(str(getattr(published, "stdout", "") or ""))
                        if int(getattr(published, "returncode", 1)) == 0
                        else None
                    )
                    if port is not None:
                        base_url = f"postgresql://postgres:postgres@127.0.0.1:{port}/pdw"
                        probe_url = (
                            direct_postgres_url(base_url, container, runner=self._runner)
                            if self._connect is None
                            else base_url
                        )
                        if self._probe_live_url(probe_url):
                            self._owned_container = container
                            self._destroy_on_close = False
                            self._reused_persistent = True
                            self._begin_run(probe_url)
                            self._env["POSTGRES_DATABASE_URL"] = base_url
                            self._injected_url = base_url
                            return base_url
                if is_running and any_run_alive(self._lock_dir):
                    # Another run is using it (its checkout builds the
                    # container differently): never pull it out from under
                    # that run. This run falls back to its own container.
                    raise LocalTestStartupError(
                        f"persistent Postgres {container} has a different configuration and a live run"
                    )
                # Stale, stopped, unhealthy, or config-drifted container: replace it.
                self._runner(
                    ["docker", "rm", "-f", "-v", container],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=30,
                )

            self._owned_container = container
            self._destroy_on_close = False
            self._reused_persistent = False
            url = self._start_owned_container(
                container,
                image,
                persistent=True,
                tmpfs_size=tmpfs_size,
                config_hash=config_hash,
            )
            self._begin_run(
                direct_postgres_url(url, container, runner=self._runner) if self._connect is None else url
            )
            return url
        finally:
            os.close(fd)

    def _begin_run(self, admin_url: str) -> None:
        """Name this run, hold its liveness lock, and collect what dead runs
        and old code left in the cluster. Called under the cluster's flock."""
        self._run_id = uuid.uuid4().hex[:8]
        self._run_lock_fd = hold_run_lock(self._lock_dir, self._run_id)
        self._env[RUN_ID_ENV] = self._run_id
        connect_fn = self._connect if self._connect is not None else psycopg2.connect
        try:
            admin = connect_fn(urlunsplit(urlsplit(admin_url)._replace(path="/postgres")), connect_timeout=5)
        except Exception:
            return
        try:
            admin.autocommit = True
            with admin.cursor() as cursor:
                hold_back_parallel_workers(cursor)
                self._collected = collect_stale_templates(cursor, lock_dir=self._lock_dir, env=self._env)
        except psycopg2.Error:
            pass
        finally:
            admin.close()

    def _start_owned_container(
        self,
        container: str,
        image: str,
        *,
        persistent: bool = False,
        tmpfs_size: str | None = None,
        config_hash: str | None = None,
    ) -> str:
        fixed_port = self._env.get("PDW_TEST_PG_PORT", "").strip() if persistent else ""
        publish_spec = f"127.0.0.1:{fixed_port}:5432" if fixed_port else "127.0.0.1::5432"
        memory_limit = _persistent_memory_limit(self._env, tmpfs_size) if persistent else "1024m"
        command = [
            "docker",
            "run",
            "-d",
            "--name",
            container,
            "--memory",
            memory_limit,
            "--shm-size",
            _shm_size(tmpfs_size),
        ]
        if persistent and tmpfs_size:
            command += ["--tmpfs", f"/var/lib/postgresql:rw,size={tmpfs_size}"]
        if config_hash:
            command += ["--label", f"{PERSISTENT_PG_LABEL}={config_hash}"]
        command += [
            "--env",
            "POSTGRES_PASSWORD=postgres",
            "--env",
            "POSTGRES_DB=pdw",
            "--env",
            "PDW_PGBACKREST_ENABLED=false",
            "--publish",
            publish_spec,
            image,
            *_persistent_postgres_args(persistent=persistent, env=self._env),
        ]
        launched = self._run(
            command,
            timeout=300,
            failure=f"could not start the warehouse Postgres image {image}",
        )
        if int(getattr(launched, "returncode", 1)) != 0:
            self._raise_startup_error(
                f"could not start the warehouse Postgres image {image}",
                include_logs=True,
            )

        published = self._run(
            ["docker", "port", container, "5432/tcp"],
            timeout=30,
            failure="could not resolve the disposable Postgres published port",
        )
        if int(getattr(published, "returncode", 1)) != 0:
            self._raise_startup_error(
                "could not resolve the disposable Postgres published port",
                include_logs=True,
            )
        port = self._parse_port(str(getattr(published, "stdout", "") or ""))
        if port is None:
            self._raise_startup_error(
                "Docker returned a malformed published port for disposable Postgres",
                include_logs=True,
            )

        url = f"postgresql://postgres:postgres@127.0.0.1:{port}/pdw"
        if persistent:
            connect_url = (
                direct_postgres_url(url, container, runner=self._runner)
                if self._connect is None
                else url
            )
            self._wait_until_ready_direct(connect_url)
            self._install_extensions_direct(connect_url)
        else:
            self._wait_until_ready()
            self._install_extensions()

        self._env["POSTGRES_DATABASE_URL"] = url
        self._injected_url = url
        return url

    def _wait_until_ready_direct(self, url: str) -> None:
        connect_fn = self._connect if self._connect is not None else psycopg2.connect
        deadline = self._monotonic() + self._readiness_timeout_seconds
        while True:
            try:
                conn = connect_fn(url, connect_timeout=2)
            except Exception:
                conn = None
            if conn is not None:
                try:
                    with conn.cursor() as cursor:
                        cursor.execute("SELECT 1")
                        if cursor.fetchone() == (1,):
                            return
                except Exception:
                    pass
                finally:
                    try:
                        conn.close()
                    except Exception:
                        pass
            if self._monotonic() >= deadline:
                self._raise_startup_error(
                    "disposable Postgres did not become ready before the timeout",
                    include_logs=True,
                )
            self._sleep(0.1)

    def _install_extensions_direct(self, url: str) -> None:
        connect_fn = self._connect if self._connect is not None else psycopg2.connect
        try:
            conn = connect_fn(url, connect_timeout=10)
            conn.autocommit = True
            try:
                with conn.cursor() as cursor:
                    for extension in sorted(POSTGRES_EXTENSIONS):
                        cursor.execute(f"CREATE EXTENSION IF NOT EXISTS {extension}")
                    cursor.execute("ALTER ROLE CURRENT_USER SET jit = off")
                    cursor.execute(
                        "SELECT extname FROM pg_extension WHERE extname = ANY(%s)",
                        (sorted(POSTGRES_EXTENSIONS),),
                    )
                    found = {row[0] for row in cursor.fetchall()}
            finally:
                conn.close()
        except Exception as error:
            self._raise_startup_error(
                f"could not install the warehouse search extensions: {error}",
                include_logs=True,
                cause=error,
            )
        missing = sorted(POSTGRES_EXTENSIONS - found)
        if missing:
            self._raise_startup_error(
                f"warehouse Postgres is missing search extensions: {', '.join(missing)}; verify PDW_POSTGRES_IMAGE",
                include_logs=True,
            )

    def close(self) -> None:
        container = self._owned_container
        destroy = self._destroy_on_close
        run_id = self._run_id
        injected_url = self._injected_url
        self._owned_container = None
        self._run_id = None
        if container is not None and destroy:
            try:
                # -v also removes the anonymous volume the image declares for
                # /var/lib/postgresql; without it every run leaks ~0.5 GB.
                self._runner(
                    ["docker", "rm", "-f", "-v", container],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=30,
                )
            except (OSError, subprocess.SubprocessError):
                pass
        elif run_id and injected_url:
            # The cluster stays running; drop any databases left over from this run.
            self._cleanup_run_databases(self._env.get("POSTGRES_DATABASE_URL") or injected_url, run_id)
        if injected_url is not None and self._env.get("POSTGRES_DATABASE_URL") in {
            injected_url,
            self._env.get(OWNED_POSTGRES_URL_ENV),
        }:
            self._env.pop("POSTGRES_DATABASE_URL", None)
            if self._replaced_url is not None:
                self._env["POSTGRES_DATABASE_URL"] = self._replaced_url
        self._replaced_url = None
        if run_id is not None and self._env.get(RUN_ID_ENV) == run_id:
            self._env.pop(RUN_ID_ENV, None)
        self._injected_url = None
        if self._run_lock_fd is not None:
            # Released only after this run's databases are gone, so the
            # collector never mistakes a closing run for a crashed one.
            try:
                if run_id:
                    run_lock_path(self._lock_dir, run_id).unlink(missing_ok=True)
            finally:
                os.close(self._run_lock_fd)
                self._run_lock_fd = None
        if self._slot_held:
            self._slot_held = False
            self._suite_slots.release()

    def _cleanup_run_databases(self, url: str, run_id: str) -> None:
        connect_fn = self._connect if self._connect is not None else psycopg2.connect
        try:
            admin = connect_fn(url, connect_timeout=5)
            admin.autocommit = True
            try:
                with admin.cursor() as cursor:
                    cursor.execute(
                        "SELECT datname FROM pg_database WHERE starts_with(datname, %s)",
                        (f"pdw_r{run_id}_",),
                    )
                    names = [row[0] for row in cursor.fetchall()]
                    for name in names:
                        cursor.execute(
                            psycopg2.sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                                psycopg2.sql.Identifier(name)
                            )
                        )
            finally:
                admin.close()
        except Exception:
            pass

    def _run(self, command: list[str], *, timeout: float, failure: str) -> subprocess.CompletedProcess:
        try:
            return self._runner(
                command,
                capture_output=True,
                text=True,
                check=False,
                timeout=timeout,
            )
        except (OSError, subprocess.SubprocessError) as error:
            self._raise_startup_error(failure, include_logs=self._owned_container is not None, cause=error)

    @staticmethod
    def _parse_port(output: str) -> int | None:
        lines = [line.strip() for line in output.splitlines() if line.strip()]
        if len(lines) != 1:
            return None
        match = re.fullmatch(r"127\.0\.0\.1:(\d{1,5})", lines[0])
        if match is None:
            return None
        port = int(match.group(1))
        return port if 1 <= port <= 65535 else None

    def _wait_until_ready(self) -> None:
        assert self._owned_container is not None
        deadline = self._monotonic() + self._readiness_timeout_seconds
        while True:
            ready = self._run(
                ["docker", "exec", self._owned_container, "pg_isready", "-U", "postgres", "-d", "pdw"],
                timeout=15,
                failure="could not check disposable Postgres readiness",
            )
            if int(getattr(ready, "returncode", 1)) == 0:
                initialized = self._run(
                    [
                        "docker",
                        "exec",
                        self._owned_container,
                        "psql",
                        "-U",
                        "postgres",
                        "-d",
                        "pdw",
                        "-Atqc",
                        "SELECT 1",
                    ],
                    timeout=15,
                    failure="could not check disposable Postgres database initialization",
                )
                if int(getattr(initialized, "returncode", 1)) == 0 and str(
                    getattr(initialized, "stdout", "") or ""
                ).strip() == "1":
                    return
            if self._monotonic() >= deadline:
                self._raise_startup_error(
                    "disposable Postgres did not become ready before the timeout",
                    include_logs=True,
                )
            self._sleep(2)

    def _install_extensions(self) -> None:
        assert self._owned_container is not None
        sql = " ".join(f"CREATE EXTENSION IF NOT EXISTS {extension};" for extension in sorted(POSTGRES_EXTENSIONS))
        installed = self._run(
            [
                "docker",
                "exec",
                self._owned_container,
                "psql",
                "-U",
                "postgres",
                "-d",
                "pdw",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                sql,
            ],
            timeout=120,
            failure="could not install the warehouse search extensions",
        )
        if int(getattr(installed, "returncode", 1)) != 0:
            self._raise_startup_error(
                "could not install the warehouse search extensions; verify PDW_POSTGRES_IMAGE",
                include_logs=True,
            )

        verified = self._run(
            [
                "docker",
                "exec",
                self._owned_container,
                "psql",
                "-U",
                "postgres",
                "-d",
                "pdw",
                "-At",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                (
                    "SELECT extname FROM pg_extension "
                    "WHERE extname IN ('vector', 'pg_trgm', 'pg_textsearch') "
                    "ORDER BY extname"
                ),
            ],
            timeout=30,
            failure="could not verify the warehouse search extensions",
        )
        found = {line.strip() for line in str(getattr(verified, "stdout", "") or "").splitlines() if line.strip()}
        missing = sorted(POSTGRES_EXTENSIONS - found)
        if int(getattr(verified, "returncode", 1)) != 0 or missing:
            missing_names = ", ".join(missing) or "verification failed"
            detail = (
                f"warehouse Postgres is missing search extensions: {missing_names}; "
                "verify PDW_POSTGRES_IMAGE"
            )
            self._raise_startup_error(detail, include_logs=True)

    def _container_logs(self) -> str:
        if self._owned_container is None:
            return ""
        try:
            completed = self._runner(
                ["docker", "logs", "--tail", "100", self._owned_container],
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
            )
        except (OSError, subprocess.SubprocessError):
            return ""
        output = "\n".join(
            part.strip() for part in (getattr(completed, "stdout", ""), getattr(completed, "stderr", "")) if part
        )
        return output[-4000:]

    def _raise_startup_error(
        self,
        detail: str,
        *,
        include_logs: bool = False,
        cause: BaseException | None = None,
    ) -> None:
        logs = self._container_logs() if include_logs else ""
        self.close()
        remedy = f"Check the server {OUTSIDE_SERVER_URL_ENV} names" if self._outside_server else "Start Docker"
        message = (
            f"Local integration startup failed: {detail}. {remedy} and retry `uv run pytest`, "
            f"or explicitly run `{_UNIT_ONLY_COMMAND}`."
        )
        if logs:
            message += f"\nLast disposable Postgres logs (bounded):\n{logs}"
        error = LocalTestStartupError(message)
        if cause is None:
            raise error
        raise error from cause
