"""Temporary mutation approval tokens: the Go app owns them
(app/internal/mutations/approval_tokens.go); these tests hold the Python twin of
their DDL to the Go one, check the catalog keeps the secrets private, and drive
the Python worker's claim-time revocation check."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import os
from pathlib import Path
import re
import uuid

import pytest

from tests.conftest import cleanup_test_warehouse, make_test_schema

from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.upstream_mutation_policy import (
    APPROVAL_TOKEN_LOCK_PREFIX,
    parse_approval_token_actor,
)
from personal_data_warehouse.warehouse_catalog import CATALOG

ROOT = Path(__file__).resolve().parents[1]
GO_STORE = ROOT / "app/internal/mutations/approval_token_store.go"
TABLES = (
    "mutation_approval_tokens",
    "mutation_approval_token_uses",
    "mutation_approval_token_inline_attempts",
    "mutation_approval_token_secrets",
)
CLAIMER = "resident:test:upstream_mutation_worker"


def _normalize(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def _go_statements() -> list[str]:
    go = GO_STORE.read_text()
    block = go.split("var approvalTokenSchemaStatements = []string{", 1)[1].split("\n}\n", 1)[0]
    return [_normalize(s) for s in re.findall(r"`(.*?)`", block, re.S)]


def test_python_declares_exactly_the_go_approval_token_ddl() -> None:
    statements = _go_statements()
    assert len(statements) == 8
    python = (ROOT / "src/personal_data_warehouse/postgres.py").read_text()
    method = python.split("def ensure_mutation_approval_token_tables(self)", 1)[1].split("\n    def ", 1)[0]
    declared = [_normalize(a or b) for a, b in re.findall(r'"""(.*?)"""|"(CREATE INDEX[^"]*)"', method, re.S)]
    declared = [s for s in declared if s.startswith("CREATE")]
    assert declared == statements


def test_the_go_and_python_lock_and_actor_spellings_agree() -> None:
    go = (ROOT / "app/internal/mutations/approval_tokens.go").read_text()
    assert f'ApprovalTokenLockPrefix = "{APPROVAL_TOKEN_LOCK_PREFIX}"' in go
    queue = (ROOT / "app/internal/mutationworkers/queue/postgres.go").read_text()
    assert "approvalTokenLockPrefix  = mutations.ApprovalTokenLockPrefix" in queue
    assert parse_approval_token_actor("approval-token:abc") == "abc"
    assert parse_approval_token_actor("approval-token:") is None
    assert parse_approval_token_actor("app:phone") is None
    assert parse_approval_token_actor("policy:x@1") is None


def test_the_catalog_keeps_the_secrets_private_and_the_rest_app_only() -> None:
    secrets = CATALOG.object("mutation_approval_token_secrets")
    assert (secrets.layer, secrets.schema, secrets.query_access, secrets.secret) == ("private", "private", "denied", True)
    for logical in TABLES[:3]:
        obj = CATALOG.object(logical)
        assert (obj.layer, obj.schema, obj.query_access, obj.secret) == ("ops", "ops", "app_only", False), logical
    # No secret hash column outside the private table.
    go = "\n".join(_go_statements())
    for statement in _go_statements():
        if "sha256" in statement:
            assert "@mutation_approval_token_secrets" in statement, statement
    assert "sha256" in go


@pytest.fixture()
def warehouse():
    wh = PostgresWarehouse(os.environ["POSTGRES_DATABASE_URL"], schema=make_test_schema("approvaltok"))
    try:
        wh.ensure_upstream_mutation_tables()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


@pytest.mark.local_integration
def test_the_query_role_cannot_read_the_secrets_but_reads_the_audit(warehouse) -> None:
    role = warehouse.query_role
    for logical in TABLES:
        obj = CATALOG.object(logical)
        qualified = f'"{warehouse.physical_schema_name(obj.schema)}"."{obj.name}"'
        readable = warehouse._query("SELECT has_table_privilege(%s, %s, 'SELECT')", (role, qualified))[0][0]
        assert readable == (logical != "mutation_approval_token_secrets"), logical
        public = warehouse._query("SELECT has_table_privilege('public', %s, 'SELECT')", (qualified,))[0][0]
        if logical == "mutation_approval_token_secrets":
            assert not public


def _seed_token(wh: PostgresWarehouse, *, revoked: bool) -> str:
    token_id = uuid.uuid4().hex[:16]
    wh._command(
        """
        INSERT INTO @mutation_approval_tokens (id, status, requested_scope, requested_ttl_seconds, request_expires_at,
                                               token_prefix, expires_at, revoked_at)
        VALUES (%s, %s, 'all_standard', 3600, %s, %s, %s, %s)
        """,
        (
            token_id,
            "revoked" if revoked else "active",
            datetime.now(tz=UTC) + timedelta(days=1),
            "pdwat_" + token_id,
            datetime.now(tz=UTC) + timedelta(hours=1),
            datetime.now(tz=UTC) if revoked else datetime(1970, 1, 1, tzinfo=UTC),
        ),
    )
    return token_id


def _seed_token_approved_request(wh: PostgresWarehouse, token_id: str) -> str:
    request_id = "req_" + uuid.uuid4().hex[:12]
    now = datetime.now(tz=UTC)
    actor = "approval-token:" + token_id
    wh._command(
        """
        INSERT INTO @upstream_mutation_requests (id, status, title, reason, idempotency_key, requested_by, approved_by,
                                                 created_at, updated_at, approved_at)
        VALUES (%s, 'approved', 'Archive', 'triage', %s, 'agent', %s, %s, %s, %s)
        """,
        (request_id, request_id, actor, now, now, now),
    )
    wh._command(
        """
        INSERT INTO @upstream_mutations (id, request_id, request_index, provider, operation, account, status, title,
                                         idempotency_key, requested_by, approved_by, created_at, updated_at, approved_at)
        VALUES (%s, %s, 0, 'gmail', 'gmail.archive_threads', 'zach@example.test', 'approved', 'Archive', '', 'agent', %s, %s, %s, %s)
        """,
        (request_id + "_m0", request_id, actor, now, now, now),
    )
    return request_id


def _claim(wh: PostgresWarehouse) -> list[dict]:
    return wh.claim_approved_upstream_mutations(limit=10, claimed_by=CLAIMER, providers=["gmail"])


@pytest.mark.local_integration
def test_a_request_a_revoked_token_approved_goes_back_to_review(warehouse) -> None:
    token_id = _seed_token(warehouse, revoked=True)
    request_id = _seed_token_approved_request(warehouse, token_id)
    assert _claim(warehouse) == []
    request = warehouse._query_dicts("SELECT * FROM @upstream_mutation_requests WHERE id = %s", (request_id,))[0]
    assert request["status"] == "pending_review"
    assert request["approved_by"] == ""
    assert request["error"] == f"approval token pdwat_{token_id} was revoked before execution"
    mutation = warehouse._query_dicts("SELECT status, approved_by FROM @upstream_mutations WHERE request_id = %s", (request_id,))[0]
    assert (mutation["status"], mutation["approved_by"]) == ("pending_review", "")
    events = warehouse._query_dicts(
        "SELECT event_type, actor_type FROM @upstream_mutation_request_events WHERE request_id = %s", (request_id,)
    )
    assert ("approval_token_revoked", "dagster") in {(row["event_type"], row["actor_type"]) for row in events}


@pytest.mark.local_integration
def test_a_request_whose_token_is_missing_goes_back_to_review(warehouse) -> None:
    request_id = _seed_token_approved_request(warehouse, "nosuchtoken00000")
    assert _claim(warehouse) == []
    request = warehouse._query_dicts("SELECT status, error FROM @upstream_mutation_requests WHERE id = %s", (request_id,))[0]
    assert request["status"] == "pending_review"
    assert "was revoked before execution" in request["error"]


@pytest.mark.local_integration
def test_a_request_a_live_token_approved_is_claimed(warehouse) -> None:
    token_id = _seed_token(warehouse, revoked=False)
    request_id = _seed_token_approved_request(warehouse, token_id)
    claimed = _claim(warehouse)
    assert [row["request_id"] for row in claimed] == [request_id]
    assert claimed[0]["status"] == "executing"
