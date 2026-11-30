"""Local pytest integration bootstrap helpers.

This module lives under ``tests`` deliberately: it provisions disposable test
infrastructure and must never become part of the warehouse runtime.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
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
from urllib.parse import urlsplit, urlunsplit
import uuid

import psycopg2
import psycopg2.sql
import pytest

from personal_data_warehouse.agent_runner import (
    AgentContainerConfig,
    AgentRunRequest,
    AgentRunResult,
    ContainerAgentRunner,
    auth_docker_command,
)
from personal_data_warehouse.relations import physical_schema_names

DEFAULT_POSTGRES_IMAGE = "ghcr.io/zachlatta/personal-data-warehouse-postgres-pgbackrest:latest"
POSTGRES_EXTENSIONS = frozenset({"vector", "pg_trgm", "pg_textsearch"})
_UNIT_ONLY_COMMAND = "uv run pytest --unit-only"
_POSTGRES_URL_MARKER = "POSTGRES_DATABASE_URL"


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


def refuse_live_warehouse(url: str, *, connect: Callable[..., object] = psycopg2.connect) -> None:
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
            f"POSTGRES_DATABASE_URL points at a live warehouse ({where}: {populated} has rows). "
            "Tests never need a production URL: unset POSTGRES_DATABASE_URL (check .env) and "
            "`uv run pytest` provisions its own Postgres."
        )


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
    """Run a subscription smoke test, skipping if the provider login has expired."""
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


def callable_requires_postgres(
    function: Callable[..., object],
    *,
    include_root: bool = True,
) -> bool:
    """Whether a test/fixture reaches a helper that skips without the DB URL."""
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
        if (include_root or not is_root) and reads_postgres_url and "skip" in code.co_names:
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
DEFAULT_PERSISTENT_TMPFS_SIZE = "1g"
DEFAULT_PERSISTENT_LOCK_DIR = "/tmp/pdw-test-pg-locks"


# Workers per idle CPU for `-n auto`. Capped at MAX_AUTO_WORKERS (overridable
# via PDW_PYTEST_MAX_WORKERS) so high-core hosts (e.g. 24 vCPUs on mew-dev) do
# not spawn 25-36 Python workers + 60-95 Postgres backends and burn ~10 GiB RAM.
WORKERS_PER_CPU = 0.5
MAX_AUTO_WORKERS = 12


# What one worker costs while the suite runs: its Python process (~180-220 MB
# after importing test modules) plus its Postgres backends (~100-150 MB).
WORKER_BYTES = 350 * 1024**2


def max_auto_workers(env: Mapping[str, str]) -> int:
    raw = env.get("PDW_PYTEST_MAX_WORKERS", "").strip()
    if raw.isdigit() and int(raw) >= 1:
        return int(raw)
    return MAX_AUTO_WORKERS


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


def auto_worker_count(
    env: Mapping[str, str],
    *,
    cpus: int,
    busy_cpus: float = 0.0,
    available_bytes: int | None = None,
    target_nodes: int | None = None,
) -> int:
    """What `-n auto` means on this host right now.

    Many agents run the suite on one machine at once. A run sizes itself to the
    CPUs the others leave idle, caps at MAX_AUTO_WORKERS (or
    PDW_PYTEST_MAX_WORKERS), takes at most half of the memory still available,
    and never spawns more workers than explicit `::` node IDs when every target
    is one.
    """
    idle = max(1.0, cpus - busy_cpus)
    workers = max(1, round(idle * WORKERS_PER_CPU))
    workers = min(workers, max_auto_workers(env))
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


def available_memory_bytes() -> int | None:
    """MemAvailable from /proc/meminfo, None where it is unavailable."""
    try:
        with open("/proc/meminfo") as meminfo:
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
    run, so a test with no history gets a typical cost for its kind.
    """
    default = _UNMEASURED_POSTGRES_TEST_SECONDS if requires_postgres else _UNMEASURED_UNIT_TEST_SECONDS
    return -float(durations.get(nodeid, default))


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
        finally:
            admin.close()
        connection = psycopg2.connect(worker_url)
        connection.autocommit = True
        try:
            with connection.cursor() as cursor:
                for extension in sorted(POSTGRES_EXTENSIONS):
                    cursor.execute(f"CREATE EXTENSION IF NOT EXISTS {extension}")
                # The warehouse's big views carry cost estimates that trip JIT
                # even over empty test tables: one marts probe spent 275 ms
                # compiling for a query that returned no rows. Tests hold a
                # few rows, so JIT can only cost time. Set on the role, not the
                # database: a database cloned from a template does not inherit
                # the template's settings.
                cursor.execute("ALTER ROLE CURRENT_USER SET jit = off")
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

_SCHEMA_INPUT_RELPATHS = (
    "src/personal_data_warehouse/postgres.py",
    "src/personal_data_warehouse/relations.py",
    "src/personal_data_warehouse/schema.py",
    "src/personal_data_warehouse/warehouse_catalog.json",
)


@functools.lru_cache(maxsize=1)
def warehouse_schema_hash() -> str:
    """Short deterministic hash of every file that defines warehouse DDL."""
    repo_root = Path(__file__).resolve().parent.parent
    hasher = hashlib.sha256()
    hasher.update(",".join(sorted(POSTGRES_EXTENSIONS)).encode("utf-8"))
    for relpath in _SCHEMA_INPUT_RELPATHS:
        path = repo_root / relpath
        hasher.update(relpath.encode("utf-8"))
        if path.is_file():
            hasher.update(path.read_bytes())
    return hasher.hexdigest()[:12]


def _advisory_lock_key(name: str) -> int:
    raw = hashlib.sha256(f"pdw_tmpl_lock:{name}".encode("utf-8")).digest()[:8]
    return int.from_bytes(raw, "big", signed=True)


def _provisioner_template_key(provisioner: Callable[..., object]) -> tuple[str, bool]:
    """Return (short_hash, is_shared_cluster_template) for a provisioner."""
    raw = getattr(provisioner, "__wrapped__", provisioner)
    is_local = bool(getattr(raw, "__closure__", None)) or "<locals>" in getattr(raw, "__qualname__", "")
    hasher = hashlib.sha256()
    hasher.update(warehouse_schema_hash().encode("utf-8"))
    hasher.update(f"{getattr(raw, '__module__', '')}.{getattr(raw, '__qualname__', '')}".encode("utf-8"))
    try:
        hasher.update(inspect.getsource(raw).encode("utf-8"))
    except (OSError, TypeError):
        code = getattr(raw, "__code__", None)
        if code is not None:
            hasher.update(code.co_code)
            hasher.update(repr(code.co_consts).encode("utf-8"))
    if is_local:
        hasher.update(f"{os.getpid()}:{id(raw)}:{uuid.uuid4().hex}".encode("utf-8"))
        return hasher.hexdigest()[:12], False
    return hasher.hexdigest()[:12], True


@dataclass
class ActiveDatabase:
    """The disposable database the current test runs against."""

    name: str
    provisioner: Callable[..., object] | None
    namespace: str
    namespace_taken: bool = False
    provisioned: bool = False
    fresh_db: bool = False


@dataclass
class _TemplateBaseline:
    """Immutable catalog and seeded-row snapshot of a freshly cloned template."""

    ddl_fingerprint: tuple[str, str, str, str, str]
    seeded_hashes: dict[tuple[str, str], str]


@dataclass
class _WarmSlot:
    """A reusable per-worker database cloned from a template."""

    name: str
    url: str
    template: str
    baseline: _TemplateBaseline


MAX_WARM_SLOTS_PER_WORKER = 2


def warm_slots_enabled(env: Mapping[str, str] = os.environ) -> bool:
    raw = env.get("PDW_TEST_WARM_SLOTS", "").strip().lower()
    if raw in {"0", "false", "no", "off"}:
        return False
    return True


_DDL_FINGERPRINT_SQL = """
SELECT
    COALESCE((
        SELECT md5(string_agg(nspname, ',' ORDER BY nspname))
        FROM pg_namespace
        WHERE nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
          AND nspname NOT LIKE 'pg_temp_%'
          AND nspname NOT LIKE 'pg_toast_temp_%'
    ), ''),
    COALESCE((
        SELECT md5(string_agg(
            n.nspname || '.' || c.relname || ':' || c.relkind::text || ':' || c.relnatts::text || ':'
            || c.relchecks::text || ':' || c.relhasindex::text || ':' || c.relhastriggers::text
            || ':' || COALESCE(c.relacl::text, ''),
            '|' ORDER BY n.nspname, c.relname
        ))
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
          AND n.nspname NOT LIKE 'pg_temp_%'
          AND n.nspname NOT LIKE 'pg_toast_temp_%'
    ), ''),
    COALESCE((
        SELECT md5(string_agg(
            n.nspname || '.' || p.proname || ':' || p.pronargs::text || ':' || COALESCE(p.proacl::text, ''),
            '|' ORDER BY n.nspname, p.proname, p.oid
        ))
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
          AND n.nspname NOT LIKE 'pg_temp_%'
          AND n.nspname NOT LIKE 'pg_toast_temp_%'
    ), ''),
    COALESCE((
        SELECT md5(string_agg(
            n.nspname || '.' || c.relname || '.' || t.tgname || ':' || t.tgenabled::text,
            '|' ORDER BY n.nspname, c.relname, t.tgname
        ))
        FROM pg_trigger t
        JOIN pg_class c ON c.oid = t.tgrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE NOT t.tgisinternal
    ), ''),
    COALESCE((
        SELECT md5(string_agg(extname, ',' ORDER BY extname))
        FROM pg_extension
    ), '')
"""


def _ddl_fingerprint(cursor) -> tuple[str, str, str, str, str]:
    cursor.execute(_DDL_FINGERPRINT_SQL)
    row = cursor.fetchone()
    return (str(row[0]), str(row[1]), str(row[2]), str(row[3]), str(row[4]))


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


def _snapshot_template_baseline(url: str) -> _TemplateBaseline:
    conn = psycopg2.connect(url)
    conn.autocommit = True
    try:
        with conn.cursor() as cursor:
            fp = _ddl_fingerprint(cursor)
            # Only tables whose main fork is non-empty can hold seeded rows.
            cursor.execute(
                """
                SELECT n.nspname, c.relname
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                  AND n.nspname NOT LIKE 'pg_temp_%'
                  AND n.nspname NOT LIKE 'pg_toast_temp_%'
                  AND c.relkind = 'r'
                  AND pg_relation_size(c.oid, 'main') > 0
                ORDER BY 1, 2
                """
            )
            seeded_hashes: dict[tuple[str, str], str] = {}
            for schema, table in cursor.fetchall():
                row_hash = _table_rows_hash(cursor, schema, table)
                if row_hash:
                    seeded_hashes[(schema, table)] = row_hash
            return _TemplateBaseline(ddl_fingerprint=fp, seeded_hashes=seeded_hashes)
    finally:
        conn.close()


def _reset_warm_slot(url: str, baseline: _TemplateBaseline) -> bool:
    """Reset a warm slot in place via dirty-table DELETE.

    Returns True when the slot is clean and safe to reuse, or False when the
    test mutated DDL, extensions, triggers, or seeded template rows and the
    slot must be discarded and re-cloned.
    """
    conn = psycopg2.connect(url)
    conn.autocommit = True
    try:
        with conn.cursor() as cursor:
            # Close any stray backends left open by the test so locks and
            # transactions cannot block reset or leak into the next test.
            cursor.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )
            if _ddl_fingerprint(cursor) != baseline.ddl_fingerprint:
                return False

            # Verify seeded template tables (e.g. ops.notification_state,
            # ops.search_schema_state) were not modified; if they were, re-clone.
            for (schema, table), expected_hash in baseline.seeded_hashes.items():
                if _table_rows_hash(cursor, schema, table) != expected_hash:
                    return False

            # Any non-seeded table with main fork > 0 bytes may hold rows.
            # Using pg_relation_size is synchronous (no pg_stat flush delay).
            cursor.execute(
                """
                SELECT n.nspname, c.relname
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                  AND n.nspname NOT LIKE 'pg_temp_%'
                  AND n.nspname NOT LIKE 'pg_toast_temp_%'
                  AND c.relkind = 'r'
                  AND pg_relation_size(c.oid, 'main') > 0
                ORDER BY 1, 2
                """
            )
            dirty_tables = [
                (schema, table)
                for schema, table in cursor.fetchall()
                if (schema, table) not in baseline.seeded_hashes
            ]

            if dirty_tables:
                # session_replication_role = 'replica' inside one transaction
                # bypasses append-only / cascading user triggers (e.g.
                # base_feed.item_versions) without ACCESS EXCLUSIVE locks or
                # relcache/plancache invalidation, and reverts on COMMIT.
                conn.autocommit = False
                try:
                    with conn.cursor() as tx:
                        tx.execute("SET LOCAL session_replication_role = 'replica'")
                        for schema, table in dirty_tables:
                            tx.execute(
                                psycopg2.sql.SQL("DELETE FROM {}.{}").format(
                                    psycopg2.sql.Identifier(schema),
                                    psycopg2.sql.Identifier(table),
                                )
                            )
                    conn.commit()
                except Exception:
                    conn.rollback()
                    return False
                finally:
                    conn.autocommit = True

            # Reset any sequences that were advanced during the test.
            cursor.execute(
                """
                SELECT schemaname, sequencename
                FROM pg_sequences
                WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
                  AND last_value IS NOT NULL
                """
            )
            for schema, seq in cursor.fetchall():
                cursor.execute(
                    psycopg2.sql.SQL("ALTER SEQUENCE {}.{} RESTART").format(
                        psycopg2.sql.Identifier(schema),
                        psycopg2.sql.Identifier(seq),
                    )
                )
        return True
    except psycopg2.Error:
        return False
    finally:
        try:
            conn.close()
        except Exception:
            pass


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
    Every other call (another warehouse, a second call, no template) runs it.
    """

    @functools.wraps(function)
    def provision(warehouse, *args, **kwargs):
        active = _active
        if (
            active is not None
            and active.provisioner is provision
            and not active.provisioned
            and getattr(warehouse, "schema_namespace", None) == active.namespace
            and warehouse_database_name(warehouse) == active.name
        ):
            active.provisioned = True
            return None
        return function(warehouse, *args, **kwargs)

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
        self._constructor_ready = False
        self._full_templates: dict[int, str] = {}
        self._ephemeral_templates: set[str] = set()
        self._warm_slots: dict[str, _WarmSlot] = {}
        self._slot_by_url: dict[str, _WarmSlot] = {}
        self._baselines: dict[str, _TemplateBaseline] = {}
        self._clones = 0
        self._slot_counter = 0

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
            return name
        lock_key = _advisory_lock_key(name)
        with self._admin.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
        staging = f"pdw_tb_{uuid.uuid4().hex[:12]}"
        published = False
        try:
            if self._database_exists(name):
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
            return name
        finally:
            if not published:
                try:
                    self._execute("DROP DATABASE IF EXISTS {} WITH (FORCE)", staging)
                except psycopg2.Error:
                    pass
            with self._admin.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))

    def ensure_constructor_template(self) -> str:
        """Build the constructor-initialized template (schemas + grants + comments) once per cluster."""
        if not self._constructor_ready:
            from personal_data_warehouse.postgres import PostgresWarehouse

            def build(staging_url: str) -> None:
                warehouse = PostgresWarehouse(staging_url, schema=self.namespace)
                warehouse.close()

            self._ensure_cluster_template(
                self.constructor_template,
                source_template=self.base_template,
                builder=build,
            )
            self._constructor_ready = True
        return self.constructor_template

    def template_for(self, provisioner: Callable[..., object] | None) -> str:
        """The constructor-initialized template, or the one ``provisioner`` built."""
        if provisioner is None:
            return self.ensure_constructor_template()
        key = id(provisioner)
        if key not in self._full_templates:
            from personal_data_warehouse.postgres import PostgresWarehouse

            prov_hash, is_shared = _provisioner_template_key(provisioner)
            name = f"pdw_tmpl_p_{prov_hash}" if is_shared else f"{self._clone_prefix}p_{prov_hash}"

            def build(staging_url: str) -> None:
                warehouse = PostgresWarehouse(staging_url, schema=self.namespace)
                try:
                    getattr(provisioner, "__wrapped__", provisioner)(warehouse)
                finally:
                    warehouse.close()

            source = self.ensure_constructor_template()
            self._ensure_cluster_template(name, source_template=source, builder=build)
            if not is_shared:
                self._ephemeral_templates.add(name)
            self._full_templates[key] = name
        return self._full_templates[key]

    def clone(self, template: str) -> str:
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
            return slot.url
        while len(self._warm_slots) >= MAX_WARM_SLOTS_PER_WORKER:
            _, evicted = next(iter(self._warm_slots.items()))
            self._discard_slot(evicted)
        self._slot_counter += 1
        name = f"{self._clone_prefix}s{self._slot_counter}"
        self._execute(f"CREATE DATABASE {{}} TEMPLATE {{}} STRATEGY {CLONE_STRATEGY}", name, template)
        url = self._url(name)
        baseline = self._baselines.get(template)
        if baseline is None:
            baseline = _snapshot_template_baseline(url)
            self._baselines[template] = baseline
        slot = _WarmSlot(name=name, url=url, template=template, baseline=baseline)
        self._warm_slots[template] = slot
        self._slot_by_url[url] = slot
        return url

    def release_slot(self, url: str, *, fresh: bool = False) -> None:
        """Reset a warm slot in place, or discard & drop it if DDL/seeded rows mutated."""
        if fresh or not warm_slots_enabled():
            self.drop(url)
            return
        slot = self._slot_by_url.get(url)
        if slot is None:
            self.drop(url)
            return
        if not _reset_warm_slot(slot.url, slot.baseline):
            self._discard_slot(slot)

    def _discard_slot(self, slot: _WarmSlot) -> None:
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
    def from_env(cls, env: Mapping[str, str]) -> "SuiteSlots":
        raw = env.get("PDW_TEST_MAX_SUITES", "").strip()
        return cls(slots=int(raw) if raw.isdigit() else DEFAULT_MAX_SUITES)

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


def _persistent_tmpfs_size(env: Mapping[str, str]) -> str | None:
    raw = env.get("PDW_TEST_PG_TMPFS_SIZE", DEFAULT_PERSISTENT_TMPFS_SIZE).strip().lower()
    if raw in {"", "0", "off", "false", "no", "none"}:
        return None
    return raw


def _persistent_postgres_args(*, persistent: bool) -> list[str]:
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
        # rows, so smaller buffers cut shared + per-backend RAM cleanly.
        "-c",
        "shared_buffers=64MB",
        "-c",
        "work_mem=2MB",
        "-c",
        "maintenance_work_mem=32MB",
        "-c",
        "max_wal_size=256MB",
    ]
    if persistent:
        args += [
            "-c",
            "autovacuum=off",
            "-c",
            "jit=off",
            "-c",
            "max_connections=300",
        ]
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
        suite_slots: SuiteSlots | None = None,
        connect: Callable[..., object] | None = None,
        persistent: bool | None = None,
        lock_dir: str | os.PathLike[str] | None = None,
    ) -> None:
        self._env = env
        self._suite_slots = suite_slots if suite_slots is not None else SuiteSlots.from_env(env)
        self._slot_held = False
        self._probe_configured_url = probe_configured_url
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
        self._reused_persistent: bool = False

    @property
    def owned_container(self) -> str | None:
        return self._owned_container

    @property
    def reused_persistent(self) -> bool:
        return self._reused_persistent

    @property
    def run_id(self) -> str | None:
        return self._run_id

    def start(self) -> str | None:
        if self._unit_only:
            return None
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
        memory = self._env.get("PDW_TEST_PG_MEMORY", "1536m").strip() or "1536m" if tmpfs_size else "1024m"
        payload = "\n".join(
            [
                f"image={image}",
                f"digest={self._image_digest(image)}",
                f"tmpfs={tmpfs_size or 'none'}",
                f"memory={memory}",
                f"port={self._env.get('PDW_TEST_PG_PORT', '').strip()}",
                f"args={' '.join(_persistent_postgres_args(persistent=True))}",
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
                            self._run_id = uuid.uuid4().hex[:8]
                            self._env["POSTGRES_DATABASE_URL"] = base_url
                            self._env[RUN_ID_ENV] = self._run_id
                            self._injected_url = base_url
                            return base_url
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
            self._run_id = uuid.uuid4().hex[:8]
            self._env[RUN_ID_ENV] = self._run_id
            return url
        finally:
            os.close(fd)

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
        memory_limit = (
            self._env.get("PDW_TEST_PG_MEMORY", "1536m").strip() or "1536m"
            if persistent and tmpfs_size
            else "1024m"
        )
        command = [
            "docker",
            "run",
            "-d",
            "--name",
            container,
            "--memory",
            memory_limit,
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
            *_persistent_postgres_args(persistent=persistent),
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
        elif container is not None and run_id and injected_url:
            # Persistent container stays running; drop any databases left over from this run.
            self._cleanup_run_databases(self._env.get("POSTGRES_DATABASE_URL") or injected_url, run_id)
        if injected_url is not None and self._env.get("POSTGRES_DATABASE_URL") in {
            injected_url,
            self._env.get(OWNED_POSTGRES_URL_ENV),
        }:
            self._env.pop("POSTGRES_DATABASE_URL", None)
        if run_id is not None and self._env.get(RUN_ID_ENV) == run_id:
            self._env.pop(RUN_ID_ENV, None)
        self._injected_url = None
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
        message = (
            f"Local integration startup failed: {detail}. Start Docker and retry `uv run pytest`, "
            f"or explicitly run `{_UNIT_ONLY_COMMAND}`."
        )
        if logs:
            message += f"\nLast disposable Postgres logs (bounded):\n{logs}"
        error = LocalTestStartupError(message)
        if cause is None:
            raise error
        raise error from cause
