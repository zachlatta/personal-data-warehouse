"""The delegated issuer (docs/agents/access-tokens.md, "Delegated issuer").

The Go app owns the issuer and its children (app/internal/accesstokens); the
Python ensure path is the twin of its DDL, so a fresh warehouse has the same
columns whichever starts first, and the Go Postgres test proves the live-child
cap, the cascade and the column round trip against the SQL production runs.
"""

from __future__ import annotations

import os
from pathlib import Path
import re

import pytest

from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.warehouse_source import warehouse_source

from personal_data_warehouse.postgres import PostgresWarehouse

ROOT = Path(__file__).resolve().parents[1]

ISSUER_COLUMNS = {"parent_token_id", "principal", "labels_json", "allowed_principals_json"}


@pytest.fixture()
def warehouse():
    wh = PostgresWarehouse(os.environ["POSTGRES_DATABASE_URL"], schema=make_test_schema("issuer"))
    try:
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def _normalize(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def test_the_go_and_python_ddl_declare_the_same_issuer_columns() -> None:
    go = _normalize((ROOT / "app/internal/accesstokens/postgres.go").read_text())
    python = _normalize(warehouse_source())
    for column in sorted(ISSUER_COLUMNS):
        statement = next(s for s in re.findall(r"ALTER TABLE @app_access_tokens ADD COLUMN IF NOT EXISTS [^`\"]+", go) if f"EXISTS {column} " in s)
        assert statement in python, f"the warehouse source does not declare: {statement}"
    index = re.search(r"CREATE INDEX IF NOT EXISTS app_access_tokens_parent_idx [^`\"]+", go)
    assert index and index.group(0) in python
    go_mutations = _normalize(
        (ROOT / "app/internal/mutations/policy_store.go").read_text() + (ROOT / "app/internal/mutations/postgres.go").read_text()
    )
    for table, column in (("mutation_policy_grants", "principal"), ("upstream_mutation_requests", "requested_by_principal")):
        statement = f"ALTER TABLE @{table} ADD COLUMN IF NOT EXISTS {column} text NOT NULL DEFAULT ''"
        assert statement in go_mutations, f"Go does not declare {statement}"
        assert statement in python, f"the warehouse source does not declare {statement}"


@pytest.mark.local_integration
def test_the_python_ensure_path_adds_the_issuer_columns_to_an_existing_table(warehouse) -> None:
    warehouse.ensure_app_access_token_tables()
    for column in sorted(ISSUER_COLUMNS):
        warehouse._command(f"ALTER TABLE @app_access_tokens DROP COLUMN {column}")
    warehouse.ensure_app_access_token_tables()
    rows = warehouse._query_dicts(
        "SELECT parent_token_id, principal, labels_json, allowed_principals_json FROM @app_access_tokens LIMIT 1"
    )
    assert rows == []


@pytest.mark.local_integration
def test_go_issuer_limits_against_disposable_postgres() -> None:
    from tests.go_test_runner import run_go_test

    result = run_go_test(
        "./internal/accesstokens",
        run_pattern="^TestPostgresStoreEnforcesTheIssuersChildLimits$",
        env={**os.environ, "PDW_TEST_POSTGRES_URL": os.environ["POSTGRES_DATABASE_URL"]},
        verbose=True,
        timeout=300,
    )
    assert result.returncode == 0, result.stdout[-20000:] + result.stderr
    assert "SKIP" not in result.stdout
    assert "--- PASS: TestPostgresStoreEnforcesTheIssuersChildLimits" in result.stdout
