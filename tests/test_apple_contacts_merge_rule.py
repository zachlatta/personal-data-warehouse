"""The Apple Contacts merge rule's SQL half, against a real warehouse.

The rule itself lives in Go (``app/internal/contactmerge``) and is applied three
times: at proposal and review over ``base_apple_contacts.cards``, and by the Mac
executor over Contacts.app. This test gives the proposal and review half a
database of its own, at the default layout the Go store reads, and runs
``TestAppleContactsMergeRuleAtProposalAndReview`` against it. Every card that
test seeds is synthetic.
"""

from __future__ import annotations

from contextlib import contextmanager
import os

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import make_dsn
import pytest

from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import make_test_schema


@contextmanager
def _isolated_database():
    admin = psycopg2.connect(os.environ["POSTGRES_DATABASE_URL"])
    admin.autocommit = True
    database = make_test_schema("contacts_merge")
    wh = None
    with admin.cursor() as cursor:
        cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
    try:
        url = make_dsn(os.environ["POSTGRES_DATABASE_URL"], dbname=database)
        wh = PostgresWarehouse(url)
        wh.ensure_upstream_mutation_tables()
        wh.ensure_apple_contacts_tables()
        yield url
    finally:
        if wh is not None:
            wh.close()
        with admin.cursor() as cursor:
            cursor.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database)))
        admin.close()


@pytest.mark.local_integration
def test_a_merge_is_proposed_and_reviewed_under_the_merge_rule() -> None:
    with _isolated_database() as url:
        name = "TestAppleContactsMergeRuleAtProposalAndReview"
        from tests.go_test_runner import run_go_test

        result = run_go_test(
            "./internal/mutations",
            run_pattern=f"^{name}$",
            env={**os.environ, "PDW_APPLE_CONTACTS_MERGE_TEST_URL": url},
            verbose=True,
            timeout=180,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        # A skipped Go test exits 0 too; the proposal half must actually run.
        assert f"--- PASS: {name}" in result.stdout, result.stdout + result.stderr
