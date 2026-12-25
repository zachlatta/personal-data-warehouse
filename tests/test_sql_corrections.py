"""The names the SQL surfaces correct (warehouse_catalog.json column_synonyms).

A synonym is a promise that two names mean one fact, so each is held to the
live schema, and the Go correction runs here against a real Postgres: it reads
the position and the wording of the server's own errors.
"""

from __future__ import annotations

import os

import pytest

from personal_data_warehouse.postgres import _AI_CONVERSATION_EVENT_TABLES, PostgresWarehouse
from personal_data_warehouse.relations import physical_schema_name
from personal_data_warehouse.warehouse_catalog import CATALOG
from tests.test_postgres_warehouse import warehouse  # noqa: F401 - fixture
from tests.test_schema_reorg_contract import _provision_everything


def test_every_column_synonym_is_a_wrong_name_for_a_real_column(warehouse: PostgresWarehouse) -> None:  # noqa: F811
    _provision_everything(warehouse)
    assert CATALOG.column_synonyms
    for logical_id, names in CATALOG.column_synonyms.items():
        obj = CATALOG.object(logical_id)
        columns = {
            row[0]
            for row in warehouse._query(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s",
                (physical_schema_name(obj.schema, namespace=warehouse.schema_namespace), obj.name),
            )
        }
        assert columns, f"{obj.schema}.{obj.name} has no columns"
        for wrong, real in names.items():
            assert wrong not in columns, f"{obj.schema}.{obj.name}.{wrong} is a real column, not a synonym"
            assert set(real) <= columns, f"{obj.schema}.{obj.name}.{wrong} -> {real} names a missing column"


@pytest.mark.parametrize(
    ("logical_id", "wrong", "why"),
    [
        ("slack_messages", "user_name", "username is the posting app's name, blank for most people"),
        ("gmail_messages", "sent_at", "internal_date is when Gmail received the message"),
        ("marts_messages_messages", "sent_at", "an Android row's message_at is when the phone received it; its source keeps sent_at apart"),
        ("apple_messages", "sent_at", "message_at is the deletion time on a deleted message"),
        ("whatsapp_messages", "sent_at", "message_at is the edit or deletion time on an edited or deleted message"),
        ("marts_voice_memos_recordings", "transcript_text", "transcript is the enriched text; transcript_text is the provider's own"),
        ("marts_pipeline_health", "pipeline_name", "it could be the id (pipeline) or the display name (label)"),
        ("marts_pipeline_health", "last_success_at", "last_write_at is last data write and last_run_at is last run; neither means last success"),
        ("marts_pgbackrest_health", "last_backup_at", "last_clean_backup_at is only the newest backup without corrupt pages; newest backup time is per type (last_full_at, last_diff_at, last_incr_at)"),
        ("finance_transactions", "transaction_date", "posted_at is the posting date; the sources keep the purchase date"),
        ("marts_finance_transactions", "transaction_date", "posted_at is the posting date"),
        ("ai_conversation_events", "turn_index", "seq counts tool rows as well as turns"),
        ("feed_items", "deleted_at", "removed_at is the epoch while live, so deleted_at IS NULL would find nothing"),
    ],
)
def test_a_name_for_a_different_fact_is_refused_not_corrected(logical_id: str, wrong: str, why: str) -> None:
    assert CATALOG.column_synonyms[logical_id][wrong] == (), why


def test_every_base_ai_conversation_events_table_shares_marts_synonyms() -> None:
    expected = CATALOG.column_synonyms["ai_conversation_events"]
    for logical_id in _AI_CONVERSATION_EVENT_TABLES:
        assert CATALOG.column_synonyms.get(logical_id) == expected, (
            f"{logical_id} must carry the same column_synonyms as ai_conversation_events"
        )


def test_the_base_ai_conversation_events_tables_share_one_written_block() -> None:
    owners = {CATALOG.shared_column_synonyms.get(logical_id) for logical_id in _AI_CONVERSATION_EVENT_TABLES}
    assert owners == {"ai_conversation_events"}


@pytest.mark.parametrize(
    ("logical_id", "wrong", "why"),
    [
        ("timeline_events", "text", "it could be snippet (the preview) or search_text (the title and body, indexed)"),
        ("slack_messages", "conversation_type", "type is the message's own type; the conversation's is on base_slack.conversations"),
        ("google_drive_files", "owner_name", "name is the file's name; the owners are in owners_json"),
        ("clean_contact_points", "kind", "it could be point_type (email or phone) or source_kind"),
    ],
)
def test_a_look_alike_of_another_fact_is_not_suggested(logical_id: str, wrong: str, why: str) -> None:
    assert CATALOG.column_synonyms[logical_id][wrong] == (), why


def test_no_warehouse_relation_has_both_synced_at_and_ingested_at(warehouse: PostgresWarehouse) -> None:  # noqa: F811
    _provision_everything(warehouse)
    rows = warehouse._query(
        """
        SELECT table_schema, table_name
        FROM information_schema.columns
        WHERE column_name IN ('synced_at', 'ingested_at')
          AND table_schema NOT IN ('pg_catalog', 'information_schema')
        GROUP BY table_schema, table_name
        HAVING count(DISTINCT column_name) > 1
        """
    )
    assert rows == [], f"relations with both synced_at and ingested_at would make the interchange rule ambiguous: {rows}"


@pytest.mark.local_integration
def test_go_corrects_real_postgres_errors() -> None:
    import psycopg2
    from psycopg2 import sql
    from psycopg2.extensions import make_dsn

    from tests.conftest import make_test_schema
    from tests.go_test_runner import run_go_test

    admin = psycopg2.connect(os.environ["POSTGRES_DATABASE_URL"])
    admin.autocommit = True
    database = make_test_schema("corrections")
    with admin.cursor() as cursor:
        cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
    wh = None
    try:
        url = make_dsn(os.environ["POSTGRES_DATABASE_URL"], dbname=database)
        wh = PostgresWarehouse(url)
        wh.ensure_slack_tables()
        wh.ensure_agent_sessions_tables()
        wh.ensure_intelligence_tables()
        wh.ensure_upstream_mutation_tables()
        wh.ensure_timeline_tables()
        result = run_go_test(
            "./internal/query",
            run_pattern="^TestCorrectionsAgainstPostgres$",
            env={**os.environ, "PDW_CORRECTIONS_TEST_URL": url},
            verbose=True,
            timeout=120,
        )
        assert result.returncode == 0, result.stdout[-8000:] + result.stderr
        assert "--- PASS: TestCorrectionsAgainstPostgres" in result.stdout, result.stdout[-8000:]
    finally:
        if wh is not None:
            wh.close()
        with admin.cursor() as cursor:
            cursor.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database)))
        admin.close()
