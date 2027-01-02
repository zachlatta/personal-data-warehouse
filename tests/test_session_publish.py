"""The app creates and writes the session tables; the warehouse reads them."""

from __future__ import annotations

import os

from personal_data_warehouse.relations import relation
from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.go_test_runner import run_go_test
from tests.warehouse_setup import provision_every_table

TABLES = ("chatgpt_sessions", "hacker_news_sessions", "slack_sessions", "whoop_private_sessions")


def test_the_app_publishes_every_session_into_the_warehouses_own_columns() -> None:
    url = os.environ["POSTGRES_DATABASE_URL"]
    warehouse = open_test_warehouse(url)
    try:
        provision_every_table(warehouse)
        # The app writes to the production schema, which a test database does not have.
        result = run_go_test(
            "./internal/sessionpublish",
            run_pattern="^TestPostgresStorePublishesEverySite$",
            env={**os.environ, "PDW_SESSION_TEST_URL": url},
            verbose=True,
            timeout=120,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert "--- SKIP" not in result.stdout

        def columns(schema: str, table: str) -> dict[str, tuple]:
            return {
                name: rest
                for name, *rest in warehouse._query(
                    "SELECT column_name, data_type, is_nullable FROM information_schema.columns"
                    " WHERE table_schema = %s AND table_name = %s", (schema, table)
                )
            }

        for table in TABLES:
            app = relation(table)
            ours = app.with_namespace(warehouse.schema_namespace)
            assert columns(ours.schema, ours.name), table
            assert columns(app.schema, app.name) == columns(ours.schema, ours.name), table
    finally:
        cleanup_test_warehouse(warehouse)
