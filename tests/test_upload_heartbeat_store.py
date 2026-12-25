"""Exercise the Go uploader stores against the Python-provisioned tables."""
from __future__ import annotations

import os

import pytest

from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import cleanup_test_warehouse, make_test_schema


@pytest.mark.local_integration
@pytest.mark.parametrize(
    ("table", "go_test"),
    [
        ("uploader_heartbeats", "TestUploaderHeartbeatStoreStreakIntegration"),
        ("source_upstream_observations", "TestSourceObservationStoreIntegration"),
    ],
)
def test_the_apps_store_and_the_python_schema_agree(table, go_test):
    url = os.environ["POSTGRES_DATABASE_URL"]
    warehouse = PostgresWarehouse(url, schema=make_test_schema("uploader_store"))
    try:
        warehouse._ensure_table_group([table])
        from tests.go_test_runner import run_go_test

        result = run_go_test(
            "./internal/server",
            run_pattern=f"^{go_test}$",
            env={
                **os.environ,
                "PDW_HEARTBEAT_TEST_DATABASE_URL": url,
                "PDW_HEARTBEAT_TEST_SCHEMA": warehouse.physical_schema_name("ops"),
            },
            verbose=True,
            timeout=300,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        # The run must have happened, not skipped.
        assert f"--- PASS: {go_test}" in result.stdout, result.stdout
    finally:
        cleanup_test_warehouse(warehouse)
