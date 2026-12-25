"""The review sign-in's grants on a real Postgres.

The Go suite runs the same test against the memory store; this is the SQL that
replaces a refresh token once across processes (app/internal/accesstokens).
"""

from __future__ import annotations

import os

import pytest


@pytest.mark.local_integration
def test_go_review_grants_against_disposable_postgres() -> None:
    from tests.go_test_runner import run_go_test

    result = run_go_test(
        "./internal/accesstokens",
        run_pattern="^TestPostgresStoreKeepsReviewGrants$",
        env={**os.environ, "PDW_TEST_POSTGRES_URL": os.environ["POSTGRES_DATABASE_URL"]},
        verbose=True,
        timeout=300,
    )
    assert result.returncode == 0, result.stdout[-20000:] + result.stderr
    assert "SKIP" not in result.stdout
    assert "--- PASS: TestPostgresStoreKeepsReviewGrants" in result.stdout
