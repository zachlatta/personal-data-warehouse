"""Exercise the Go 1Password connection store against the Python-provisioned table."""
from __future__ import annotations

import base64
import json
import os

import pytest

from personal_data_warehouse.credential_redaction import redact_credentials
from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import cleanup_test_warehouse, make_test_schema


def test_onepassword_get_credential_output_is_fully_redacted_by_transcript_boundary():
    """Every secret in onepassword_get_credential output must be masked by
    redact_credentials before conversation storage, timeline, or search."""
    secret_bundle = {
        "v": 1,
        "password": "correct horse battery staple",
        "otp_code": "123456",
        "notes": "Recovery PIN: 9876\nBackup code: abcd-efgh",
        "fields": [{"id": "sec1", "title": "Security answer", "type": "CONCEALED", "value": "Fluffy"}],
    }
    encoded = base64.b64encode(json.dumps(secret_bundle).encode("utf-8")).decode("ascii")
    payload = {
        "request_id": "req-123",
        "status": "retrieved",
        "connection": "personal",
        "credential": {
            "item_id": "item-portal",
            "vault_id": "vault-personal",
            "vault_title": "Personal",
            "title": "Example Portal",
            "category": "LOGIN",
            "username": "user@example.com",
            "websites": [{"url": "https://portal.example.com"}],
            "credential_secret_encoding": "base64_json",
            "credential_secret": encoded,
        },
    }
    compact = json.dumps(payload)
    pretty = json.dumps(payload, indent=2)
    wrapped = json.dumps({"role": "tool", "content": pretty})

    for raw in (compact, pretty, wrapped):
        redacted = redact_credentials(raw)
        assert "[REDACTED:secret:" in redacted
        for secret in (encoded, "correct horse battery staple", "123456", "9876", "abcd-efgh", "Fluffy"):
            assert secret not in redacted
        for keep in ("user@example.com", "Example Portal", "vault-personal", "https://portal.example.com"):
            assert keep in redacted


@pytest.mark.local_integration
def test_onepassword_store_persistence_and_python_schema_agree():
    url = os.environ["POSTGRES_DATABASE_URL"]
    warehouse = PostgresWarehouse(url, schema=make_test_schema("onepassword"))
    try:
        warehouse._ensure_table_group(["onepassword_connections"])
        from tests.go_test_runner import run_go_test

        result = run_go_test(
            "./internal/onepassword",
            run_pattern="^TestPostgresStoreIntegration$",
            env={
                **os.environ,
                "PDW_ONEPASSWORD_TEST_DATABASE_URL": url,
                "PDW_ONEPASSWORD_TEST_SCHEMA": warehouse.physical_schema_name("private"),
            },
            verbose=False,
            timeout=120,
        )
        assert result.returncode == 0, result.stdout + result.stderr
    finally:
        cleanup_test_warehouse(warehouse)
