"""Temporary mutation approval tokens: the Go app owns them
(app/internal/mutations/approval_tokens.go); these tests hold the Python twin of
their DDL to the Go one, check the catalog keeps the secrets private, and drive
the Python worker's claim-time revocation check."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import os
import threading
import time
from pathlib import Path
import re
import uuid

import psycopg2
import psycopg2.errors
import pytest

from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.lock_waits import waits_for_a_lock
from tests.warehouse_source import warehouse_method_source

from personal_data_warehouse.postgres import ADVISORY_LOCK_FUNCTIONS, PostgresWarehouse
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
    assert len(statements) == 14
    method = warehouse_method_source("ensure_mutation_approval_token_tables")
    declared = [_normalize(a or b) for a, b in re.findall(r'"""(.*?)"""|"((?:CREATE|ALTER) [^"]*)"', method, re.S)]
    declared = [s for s in declared if s.startswith(("CREATE", "ALTER"))]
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


def _seed_token_approved_request(wh: PostgresWarehouse, token_id: str, *, steps: int = 1) -> str:
    return _seed_approved_request(wh, "approval-token:" + token_id, steps=steps)


def _seed_approved_request(wh: PostgresWarehouse, actor: str, *, steps: int = 1) -> str:
    request_id = "req_" + uuid.uuid4().hex[:12]
    now = datetime.now(tz=UTC)
    wh._command(
        """
        INSERT INTO @upstream_mutation_requests (id, status, title, reason, idempotency_key, requested_by, approved_by,
                                                 created_at, updated_at, approved_at)
        VALUES (%s, 'approved', 'Archive', 'triage', %s, 'agent', %s, %s, %s, %s)
        """,
        (request_id, request_id, actor, now, now, now),
    )
    for index in range(steps):
        wh._command(
            """
            INSERT INTO @upstream_mutations (id, request_id, request_index, provider, operation, account, status, title,
                                             idempotency_key, requested_by, approved_by, created_at, updated_at, approved_at)
            VALUES (%s, %s, %s, 'gmail', 'gmail.archive_threads', 'zach@example.test', 'approved', 'Archive', '', 'agent', %s, %s, %s, %s)
            """,
            (f"{request_id}_m{index}", request_id, index, actor, now, now, now),
        )
    return request_id


def _claim(wh: PostgresWarehouse) -> list[dict]:
    # As the worker asset claims (defs/upstream_mutations.py): it ensured the
    # tables before, so the claim's own transaction takes no DDL locks.
    return wh.claim_approved_upstream_mutations(limit=10, claimed_by=CLAIMER, providers=["gmail"], ensure_tables=False)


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


def test_every_advisory_lock_function_is_revoked_from_the_query_role() -> None:
    names = {signature.split("(", 1)[0] for signature in ADVISORY_LOCK_FUNCTIONS}
    assert names == {
        f"pg_catalog.pg_{try_}advisory_{xact}lock{shared}"
        for try_ in ("", "try_")
        for xact in ("", "xact_")
        for shared in ("", "_shared")
    }
    assert len(ADVISORY_LOCK_FUNCTIONS) == 16


@pytest.mark.local_integration
def test_the_query_role_cannot_take_an_advisory_lock(warehouse) -> None:
    """A session lock a `pdw sql` read takes survives its rollback on a pooled
    connection and blocks token revokes and worker claims; the query role
    cannot take one, while the warehouse's own login still can."""
    with psycopg2.connect(warehouse._database_url) as connection:
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute("BEGIN")
            cursor.execute(f'SET LOCAL ROLE "{warehouse.query_role}"')
            for signature in ADVISORY_LOCK_FUNCTIONS:
                args = "1, 2" if "integer, integer" in signature else "1"
                cursor.execute("SAVEPOINT attempt")
                with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                    cursor.execute(f"SELECT {signature.split('(', 1)[0]}({args})")
                cursor.execute("ROLLBACK TO SAVEPOINT attempt")
            # The query runner clears a returned connection with this; it must
            # stay callable (it releases only the caller's own locks).
            cursor.execute("SELECT pg_advisory_unlock_all()")
            cursor.execute("ROLLBACK")
    assert warehouse._query("SELECT pg_try_advisory_lock(%s)", (7_100_200_301,))[0][0] is True
    assert warehouse._query("SELECT pg_advisory_unlock(%s)", (7_100_200_301,))[0][0] is True


def _token_lock_holder(wh: PostgresWarehouse, token_id: str):
    connection = psycopg2.connect(wh._database_url)
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (APPROVAL_TOKEN_LOCK_PREFIX + token_id,))
    return connection


@pytest.mark.local_integration
def test_a_busy_token_lock_skips_only_that_tokens_requests(warehouse) -> None:
    token_id = _seed_token(warehouse, revoked=False)
    token_request = _seed_token_approved_request(warehouse, token_id)
    human_request = _seed_approved_request(warehouse, "app:phone")
    # Any wait for a lock is an error here, so the claim succeeds only if it never
    # asks for one, however slowly the machine runs it.
    warehouse._raw_command("SET lock_timeout = '1ms'")
    holder = _token_lock_holder(warehouse, token_id)
    try:
        claimed = {row["request_id"] for row in _claim(warehouse)}
        assert claimed == {human_request}
        status = warehouse._query("SELECT status FROM @upstream_mutations WHERE request_id = %s", (token_request,))
        assert status == [("approved",)]
        # Closing the client returns before the backend necessarily releases
        # its session locks. Wait for PostgreSQL to acknowledge this unlock.
        with holder.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_unlock(hashtextextended(%s, 0))",
                (APPROVAL_TOKEN_LOCK_PREFIX + token_id,),
            )
            assert cursor.fetchone() == (True,)
    finally:
        holder.close()
    assert {row["request_id"] for row in _claim(warehouse)} == {token_request}


@pytest.mark.local_integration
@pytest.mark.parametrize("switch", ["0", "false", "OFF"])
def test_the_kill_switch_leaves_token_requests_unclaimed(warehouse, monkeypatch, switch) -> None:
    token_id = _seed_token(warehouse, revoked=False)
    token_request = _seed_token_approved_request(warehouse, token_id)
    human_request = _seed_approved_request(warehouse, "app:phone")
    monkeypatch.setenv("PDW_APPROVAL_TOKENS_ENABLED", switch)
    assert {row["request_id"] for row in _claim(warehouse)} == {human_request}
    status = warehouse._query("SELECT status FROM @upstream_mutations WHERE request_id = %s", (token_request,))
    assert status == [("approved",)]
    monkeypatch.setenv("PDW_APPROVAL_TOKENS_ENABLED", "1")
    assert {row["request_id"] for row in _claim(warehouse)} == {token_request}


@pytest.mark.local_integration
def test_bouncing_a_revoked_request_never_deadlocks_against_a_cancel(warehouse) -> None:
    """The claim locks only M1 (M0 waits for its not_before), but the bounce
    writes both. A cancel locks a request's rows in (request_index, id) order:
    holding M0 and asking for M1 while the worker held M1 and asked for M0 was
    a 40P01. The bounce takes the whole request NOWAIT and retries next pass."""
    token_id = _seed_token(warehouse, revoked=True)
    request_id = _seed_token_approved_request(warehouse, token_id, steps=2)
    warehouse._command(
        "UPDATE @upstream_mutations SET not_before = now() + interval '1 hour' WHERE id = %s", (request_id + "_m0",)
    )
    mutations = warehouse.sql_relation("upstream_mutations")
    cancel = psycopg2.connect(warehouse._database_url)
    cancel.autocommit = True
    errors: dict[str, BaseException] = {}
    claimed: list[dict] = []

    def claim() -> None:
        try:
            claimed.extend(_claim(warehouse))
        except BaseException as exc:  # noqa: BLE001 - reported below
            errors["worker"] = exc

    try:
        with cancel.cursor() as cursor:
            cursor.execute("BEGIN")
            cursor.execute("SET LOCAL lock_timeout = '10s'")
            cursor.execute(f"SELECT id FROM {mutations} WHERE id = %s FOR UPDATE", (request_id + "_m0",))
            worker = threading.Thread(target=claim)
            worker.start()
            # The claim ends by itself; one that waited for M0 would deadlock below.
            waits_for_a_lock(worker)
            try:
                cursor.execute(f"SELECT id FROM {mutations} WHERE id = %s FOR UPDATE", (request_id + "_m1",))
            except psycopg2.Error as exc:
                errors["cancel"] = exc
            worker.join(timeout=15)
            assert not worker.is_alive()
            cursor.execute("ROLLBACK")
    finally:
        cancel.close()
    assert errors == {}
    assert request_id not in {row["request_id"] for row in claimed}
    # With nothing in the way, the next pass sends the whole request back.
    _claim(warehouse)
    request = warehouse._query_dicts("SELECT status FROM @upstream_mutation_requests WHERE id = %s", (request_id,))[0]
    assert request["status"] == "pending_review"
    statuses = warehouse._query(
        "SELECT status FROM @upstream_mutations WHERE request_id = %s ORDER BY request_index", (request_id,)
    )
    assert statuses == [("pending_review",), ("pending_review",)]
