"""Mutation auto-approval policies: the Go app owns them; these tests hold the
Python twin of their DDL to the Go one and run the Go store's integration tests
against this suite's disposable Postgres (CI's `go test` has no database)."""

from __future__ import annotations

import os
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from tests.warehouse_source import warehouse_source

ROOT = Path(__file__).resolve().parents[1]
GO_POLICY_STORE = ROOT / "app/internal/mutations/policy_store.go"


def _normalize(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def test_python_declares_the_same_policy_ddl_as_the_go_app() -> None:
    go = GO_POLICY_STORE.read_text()
    block = go.split("var mutationPolicySchemaStatements = []string{", 1)[1].split("\n}\n", 1)[0]
    statements = [_normalize(s) for s in re.findall(r"`(.*?)`", block, re.S)]
    assert len(statements) >= 4
    python = _normalize(warehouse_source())
    for statement in statements:
        assert statement in python, f"the warehouse source is missing the Go DDL: {statement[:80]}"


def test_the_claim_time_hand_change_check_is_the_go_query() -> None:
    """The pause after a hand change is judged at propose time in Go and again
    at claim time in Python; both must read the same setpoint history."""
    from personal_data_warehouse.upstream_mutation_policy import THERMOSTAT_MANUAL_CHANGE_SQL

    go = (ROOT / "app/internal/mutations/policy_store.go").read_text()
    query = go.split("const thermostatManualChangeSQL = `", 1)[1].split("`", 1)[0]
    for number, name in (("$1", "account"), ("$2", "device"), ("$3", "since"), ("$4", "pattern")):
        query = query.replace(number, f"%({name})s")
    assert _normalize(query) == _normalize(THERMOSTAT_MANUAL_CHANGE_SQL)


def test_go_declares_the_notification_outbox_exactly_as_python_owns_it() -> None:
    """The Go app creates the outbox table its policy outcome loop writes to,
    for a fresh database where it starts first; Python owns the DDL."""
    go = GO_POLICY_STORE.read_text()
    block = go.split("var notificationOutboxStatements = []string{", 1)[1].split("\n}\n", 1)[0]
    statements = [_normalize(s.replace('"', "'")) for s in re.findall(r'`(.*?)`|"(CREATE INDEX[^"]*)"', block, re.S) for s in s if s]
    assert len(statements) == 2
    python = _normalize((ROOT / "src/personal_data_warehouse/notifications.py").read_text().replace('"', "'"))
    for statement in statements:
        assert statement in python, f"notifications.py does not declare: {statement[:80]}"


# Every Postgres-backed Go test under these roots runs here, whole packages,
# never a hand-kept list: every package whose tests read PDW_TEST_POSTGRES_URL
# is found by discover_go_postgres_packages, so a new one is run (or this
# fails) without editing this file. They skip without the URL, which is how
# the plain `go test ./...` in test_go_suite runs them (it also runs the
# packages' pure unit tests), so a skip here means a test was not exercised.
GO_POSTGRES_ROOTS = ("./internal/mutations", "./internal/mutationworkers")


@pytest.mark.local_integration
def test_every_go_postgres_test_in_the_mutation_packages_runs() -> None:
    import psycopg2
    from psycopg2 import sql
    from psycopg2.extensions import make_dsn

    from tests.conftest import make_test_schema
    from tests.go_test_runner import compiled_go_test_binary, discover_go_postgres_packages, run_go_test

    packages = discover_go_postgres_packages(GO_POSTGRES_ROOTS)
    assert packages, "no Postgres-backed Go mutation packages discovered"

    workers = min(len(packages), 4)
    # Link and run every discovered Go package in parallel, each against its own
    # disposable database so packages never contend on shared tables.
    with ThreadPoolExecutor(max_workers=workers) as linkers:
        list(linkers.map(compiled_go_test_binary, packages))

    admin_url = os.environ["POSTGRES_DATABASE_URL"]
    admin = psycopg2.connect(admin_url)
    admin.autocommit = True
    databases = {pkg: make_test_schema("go_mutations") for pkg in packages}
    created: list[str] = []
    try:
        with admin.cursor() as cursor:
            for database in databases.values():
                cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
                created.append(database)

        def run_package(pkg: str):
            url = make_dsn(admin_url, dbname=databases[pkg])
            env = {**os.environ, "PDW_TEST_POSTGRES_URL": url, "PDW_REQUIRE_BROWSER": "1"}
            return pkg, run_go_test(pkg, env=env, verbose=True, timeout=600)

        passed = 0
        with ThreadPoolExecutor(max_workers=workers) as runners:
            for _pkg, result in runners.map(run_package, packages):
                assert result.returncode == 0, result.stdout[-20000:] + result.stderr
                assert "PDW_TEST_POSTGRES_URL is not set" not in result.stdout, "a Postgres-backed Go test skipped"
                passed += result.stdout.count("--- PASS")
        assert passed >= 10, f"expected >= 10 passing Go tests across {packages}, got {passed}"
    finally:
        with admin.cursor() as cursor:
            for database in created:
                cursor.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(database)))
        admin.close()


@pytest.mark.local_integration
def test_go_policy_outcome_alerts_survive_restart_and_transport_failure() -> None:
    """The outcome is a row in the notification outbox; the Go outbox worker
    delivers it through a failing transport and after a dead worker's lease.
    Its own database at the default layout, which the Go store reads."""
    import psycopg2
    from psycopg2 import sql

    from psycopg2.extensions import make_dsn

    from tests.conftest import make_test_schema
    from personal_data_warehouse.notifications import ensure_notification_tables
    from personal_data_warehouse.postgres import PostgresWarehouse

    admin = psycopg2.connect(os.environ["POSTGRES_DATABASE_URL"])
    admin.autocommit = True
    database = make_test_schema("outbox")
    with admin.cursor() as cursor:
        cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
    wh = None
    try:
        url = make_dsn(os.environ["POSTGRES_DATABASE_URL"], dbname=database)
        wh = PostgresWarehouse(url)
        wh.ensure_upstream_mutation_tables()
        wh.ensure_timeline_tables()
        ensure_notification_tables(wh)
        from tests.go_test_runner import run_go_test

        result = run_go_test(
            "./internal/server",
            run_pattern="^TestPolicyOutcomeAlertsSurviveRestartAndTransportFailure$",
            env={**os.environ, "PDW_POLICY_OUTBOX_TEST_URL": url},
            verbose=True,
            timeout=300,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert "--- PASS: TestPolicyOutcomeAlertsSurviveRestartAndTransportFailure" in result.stdout, result.stdout
    finally:
        if wh is not None:
            wh.close()
        with admin.cursor() as cursor:
            cursor.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database)))
        admin.close()
