"""Legacy destructive schema migrations extracted out of ``postgres.py``.

``PostgresWarehouse`` (``postgres.py``) inherits ``SchemaMigrations`` so these
idempotent one-way drops and column renames remain on the warehouse instance
while ``postgres.py`` stays strictly additive (no ``DROP TABLE``, ``DROP COLUMN``,
or ``RENAME COLUMN`` DDL).

This module never imports ``postgres.py`` (checked by
``tests/test_schema_migrations.py``) and goes ``solo`` in
``.intelligence/queue.txt``.
"""

from __future__ import annotations

from collections.abc import Sequence
import logging

import psycopg2

from personal_data_warehouse.relations import quote_identifier, relation as canonical_relation

logger = logging.getLogger(__name__)

#: How long the event_ts -> occurred_at migration waits for its ACCESS EXCLUSIVE
#: lock before failing the run (a later run retries).
EVENT_TS_RENAME_LOCK_TIMEOUT = "5s"


class EventTsRenameLockTimeout(RuntimeError):
    """The event_ts -> occurred_at migration could not get its lock in time."""


class SchemaMigrations:
    """Idempotent destructive schema transitions inherited by ``PostgresWarehouse``."""

    def _drop_retired_whoop_workout_heart_rate_samples(self) -> None:
        # Retired 2026-08-26: continuous heart rate is collected at the same
        # six-second grain this table held, for every hour rather than only
        # inside a workout, so it was an exact second copy of those readings.
        # "HR during workout X" is marts_health.workout_heart_rate_samples,
        # which joins the one series to the workout's own bounds. Dropped here
        # rather than left orphaned: a table absent from the catalog but present
        # in the database is invisible to every registry that would have noticed
        # it going stale.
        retired_schema = self._object_schema("whoop_private_heart_rate_samples")
        self._raw_command(
            f"DROP TABLE IF EXISTS {quote_identifier(retired_schema)}.workout_heart_rate_samples"
        )

    def _event_ts_column_kind(self, table: str) -> str:
        """``stored``, ``virtual`` or ``absent``: what ``event_ts`` is on ``table`` now."""
        rel = canonical_relation(table).with_namespace(self._schema)
        rows = self._query(
            """
            SELECT a.attgenerated::text
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relname = %s
              AND a.attname = 'event_ts' AND NOT a.attisdropped
            """,
            (rel.schema, rel.name),
        )
        if not rows:
            return "absent"
        return "virtual" if rows[0][0] == "v" else "stored"

    def _migrate_event_ts_to_occurred_at(
        self, tables: Sequence[str], *, companion_sql: Sequence[str] = ()
    ) -> None:
        """Make ``occurred_at`` the time column's only name on ``tables``.

        ``occurred_at`` is what every search function's hits and 13 other
        relations already called it, and ``timeline.events`` was the one place
        it failed (the top agent SQL error in October 2026). A stored
        ``event_ts`` is renamed; the virtual ``event_ts`` alias the first
        deploy of the rename left for readers that had not moved is dropped.
        On PostgreSQL 18 both are catalog-only -- the heap and every index keep
        their files -- but they need ACCESS EXCLUSIVE on a table search reads,
        so they run under a short ``SET LOCAL`` lock timeout in one explicit
        transaction (the connection is autocommit, and a session SET would leak
        into every later statement). A timeout fails this run loudly; the next
        run retries. Code after this point names ``occurred_at``, so carrying
        on without it would only fail later and less clearly.
        ``companion_sql`` -- trigger functions that read the column by name --
        is replaced in the same transaction as a rename.
        """
        kinds = {
            table: self._event_ts_column_kind(table)
            for table in tables
            if self._relation_exists(table)
        }
        pending = {table: kind for table, kind in kinds.items() if kind != "absent"}
        if not pending:
            return
        with self._connection.cursor() as cursor:
            cursor.execute("BEGIN")
            try:
                cursor.execute(f"SET LOCAL lock_timeout = '{EVENT_TS_RENAME_LOCK_TIMEOUT}'")
                for table, kind in pending.items():
                    relation = self.sql_relation(table)
                    if kind == "stored":
                        cursor.execute(f"ALTER TABLE {relation} RENAME COLUMN event_ts TO occurred_at")
                    else:
                        cursor.execute(f"ALTER TABLE {relation} DROP COLUMN event_ts")
                if "stored" in pending.values():
                    for statement in companion_sql:
                        cursor.execute(self._expand_relations(statement))
                cursor.execute("COMMIT")
            except psycopg2.errors.LockNotAvailable as exc:
                cursor.execute("ROLLBACK")
                raise EventTsRenameLockTimeout(
                    f"moving event_ts to occurred_at on {', '.join(pending)} waited more than "
                    f"{EVENT_TS_RENAME_LOCK_TIMEOUT} for its lock; the next run retries"
                ) from exc
            except Exception:
                cursor.execute("ROLLBACK")
                raise
        logger.warning(
            "event_ts -> occurred_at: %s",
            ", ".join(
                f"{table} ({'renamed' if kind == 'stored' else 'alias dropped'})"
                for table, kind in pending.items()
            ),
        )

    def _migrate_slack_cookie_expiry_to_a_time(self) -> None:
        """Make ``slack_sessions.cookie_expires_at`` the timestamp the app declares.

        Whichever side made the table first decided the type, and the warehouse
        once made it text. The app's writes then stored Go's printed form
        (``1970-01-01 00:00:00 +0000 UTC``), which Postgres reads once the zone
        name is off the end. The app writes the same value to either type, so
        this may run before or after it deploys. A value that still does not read
        as a time leaves the column as it is rather than lose it.
        """
        rel = canonical_relation("slack_sessions").with_namespace(self._schema)
        found = self._query(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = %s AND table_name = %s"
            " AND column_name = 'cookie_expires_at' AND data_type = 'text'",
            (rel.schema, rel.name),
        )
        if not found:
            return
        epoch = "1970-01-01 00:00:00+00"
        value = f"COALESCE(NULLIF(regexp_replace(cookie_expires_at, ' UTC$', ''), ''), '{epoch}')"
        if self._query(f"SELECT 1 FROM @slack_sessions WHERE NOT pg_input_is_valid({value}, 'timestamptz') LIMIT 1"):
            logger.warning("slack_sessions.cookie_expires_at holds a value that is not a time; left as text")
            return
        # One statement, so a failure leaves the column exactly as it was.
        self._raw_command(
            f"ALTER TABLE {self.sql_relation('slack_sessions')}"
            " ALTER COLUMN cookie_expires_at DROP DEFAULT,"
            f" ALTER COLUMN cookie_expires_at TYPE timestamptz USING ({value})::timestamptz,"
            f" ALTER COLUMN cookie_expires_at SET DEFAULT '{epoch}'::timestamptz"
        )
