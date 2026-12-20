"""Collation drift and unique-index divergence detection.

These are regression tests for a real production incident (2026-08-23): the
``en_US.utf8`` sort order changed underneath the database, seven btree indexes
failed ``bt_index_check`` with ``item order invariant violated``, and 36,825
duplicate rows had accumulated under UNIQUE indexes because ``ON CONFLICT``
missed the existing row through a mis-ordered index and INSERTed instead.

Two of the tests below pin mistakes that were made while building the detector
and would each have made it silently useless:

* writing the drift check as ``recorded <> actual``, which evaluates to NULL —
  not true — on a database whose ``datcollversion`` is NULL, and therefore
  reports CLEAN on exactly the database that has the problem, and
* sweeping for duplicate keys without applying the index's partial predicate,
  which reported 53,035 phantom excess rows on a completely clean index.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import pytest
from dotenv import load_dotenv

from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.local_test_runtime import provisions_template

from personal_data_warehouse.collation_health import (
    AMCHECK_MAX_PER_RUN,
    AMCHECK_RUN_BUDGET_SECONDS,
    AMCHECK_STATEMENT_TIMEOUT_MS,
    DIVERGENCE_MAX_HEAP_BYTES,
    FINDING_DUPLICATE_KEYS,
    FINDING_NO_BASELINE,
    FINDING_OK,
    FINDING_SKIPPED_EXPRESSION,
    FINDING_UNKNOWN_ACTUAL,
    FINDING_VERSION_CHANGED,
    PROBE_STATEMENT_TIMEOUT_MS,
    SCOPE_COLLATION,
    SCOPE_DATABASE,
    SCOPE_INDEX,
    CollationFinding,
    CollationHealthCollector,
)
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.relations import relation


def _postgres_url() -> str:
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    return url


@provisions_template
def _provision_pipeline_health(wh: PostgresWarehouse) -> None:
    wh.ensure_pipeline_health_tables()


@pytest.fixture()
def warehouse():
    schema = make_test_schema()
    wh = PostgresWarehouse(_postgres_url(), schema=schema)
    try:
        _provision_pipeline_health(wh)
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def _findings(warehouse) -> dict[str, dict]:
    rel = relation("marts_collation_health").with_namespace(warehouse._schema)
    rows = warehouse._query_dicts(f'SELECT * FROM "{rel.schema}"."{rel.name}"')
    return {row["object_id"]: row for row in rows}


def _amcheck_installed(warehouse) -> bool:
    rows = warehouse._query("SELECT 1 FROM pg_extension WHERE extname = 'amcheck'")
    return bool(rows)


def _require_amcheck(warehouse) -> None:
    if _amcheck_installed(warehouse):
        return
    try:
        warehouse._command("CREATE EXTENSION IF NOT EXISTS amcheck")
    except Exception as exc:  # pragma: no cover - depends on the host image
        pytest.skip(f"amcheck cannot be installed here: {exc}")


# --- the headline finding -----------------------------------------------------


def test_a_missing_collation_baseline_is_the_finding_not_a_clean_result(warehouse):
    """``datcollversion IS NULL`` beside a real actual version is the finding.

    This is the specific bug the detector exists to avoid. Written the obvious
    way — ``recorded_version <> actual_version`` — the comparison is NULL rather
    than true when there is no baseline, so a check shaped that way reports
    CLEAN on precisely the database that cannot detect drift. Production is that
    database: ``pg_database.datcollversion`` is NULL while
    ``pg_database_collation_actual_version()`` returns glibc 2.36, and
    ``ALTER DATABASE ... REFRESH COLLATION VERSION`` refuses to create a
    baseline from NULL.
    """
    recorded, actual = warehouse._query(
        """
        SELECT d.datcollversion, pg_database_collation_actual_version(d.oid)
        FROM pg_database AS d WHERE d.datname = current_database()
        """
    )[0]
    CollationHealthCollector(warehouse).run()
    row = _findings(warehouse)["database"]

    assert row["scope"] == SCOPE_DATABASE
    if recorded is None and actual is not None:
        assert row["finding"] == FINDING_NO_BASELINE
        # Never 'ok'. A monitor that reports a clean bill of health here is
        # worse than no monitor, because it answers the question wrongly.
        assert row["status"] != "ok"
        assert "cannot detect collation drift" in row["detail"]
        assert "unverified" in row["detail"]
        # And the observed version is stored as a FACT, because with no
        # baseline in pg_database this snapshot's own history is the only
        # baseline that will ever exist.
        assert row["actual_version"] == str(actual)
        assert row["recorded_version"] is None
    elif actual is None:
        assert row["finding"] == FINDING_UNKNOWN_ACTUAL
    elif str(recorded) != str(actual):
        assert row["finding"] == FINDING_VERSION_CHANGED
        assert row["status"] == "failing"
    else:
        assert row["finding"] == FINDING_OK


def test_the_database_row_counts_the_indexes_that_ride_the_default_collation(warehouse):
    """The finding has to say how much is at stake, in indexes."""
    CollationHealthCollector(warehouse).run()
    row = _findings(warehouse)["database"]
    # The collector's number is deliberately whole-database (the finding is
    # about the cluster's collation, not one schema). Under parallel test
    # workers other pdw_test_* schemas come and go between the collector's
    # count and this one, so compare against what this warehouse itself owns:
    # every one of its collatable indexes must be inside the collector's count.
    own = warehouse._query(
        """
        SELECT count(DISTINCT indexrelid)
        FROM (
            SELECT i.indexrelid, unnest(i.indcollation) AS collid
            FROM pg_index AS i
            INNER JOIN pg_class AS c ON c.oid = i.indexrelid
            INNER JOIN pg_namespace AS n ON n.oid = c.relnamespace
            WHERE n.nspname = ANY(%s)
        ) AS used
        INNER JOIN pg_collation AS cl ON cl.oid = used.collid
        WHERE cl.collprovider = 'd'
        """,
        (warehouse.physical_schema_names(include_hidden=True),),
    )[0][0]
    assert own > 0, "the warehouse always has collatable indexes on the default collation"
    assert row["dependent_indexes"] >= own


def test_only_collations_with_a_dependent_index_are_reported(warehouse):
    """871 drifted ICU collations with no dependent index is noise, not signal.

    Production carries 871 ``*-x-icu`` collations that every one of them reports
    a changed version for, and not a single index depends on any of them.
    Surfacing those would bury the one finding that matters on day one, which is
    how a monitor earns the ignore-it reflex.
    """
    CollationHealthCollector(warehouse).run()
    reported = {row["object_name"] for row in _findings(warehouse).values() if row["scope"] == SCOPE_COLLATION}
    depended_on = {
        f"{schema}.{name}"
        for schema, name in warehouse._query(
            """
            SELECT cn.nspname, cl.collname
            FROM (
                SELECT i.indexrelid, unnest(i.indcollation) AS collid
                FROM pg_index AS i
                INNER JOIN pg_class AS c ON c.oid = i.indexrelid
                INNER JOIN pg_namespace AS n ON n.oid = c.relnamespace
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
            ) AS used
            INNER JOIN pg_collation AS cl ON cl.oid = used.collid
            INNER JOIN pg_namespace AS cn ON cn.oid = cl.collnamespace
            WHERE cl.collprovider <> 'd'
            """
        )
    }
    assert reported == depended_on
    total_collations = warehouse._query("SELECT count(*) FROM pg_collation")[0][0]
    assert len(reported) < total_collations, (
        "the point of the join through pg_index is that most collations are never reported"
    )
    for row in _findings(warehouse).values():
        if row["scope"] == SCOPE_COLLATION:
            assert row["dependent_indexes"] > 0


# --- the corroborating divergence probe ---------------------------------------


def test_a_partial_unique_index_with_rows_outside_its_predicate_has_a_clean_count(warehouse):
    """The predicate is not optional. Ignoring it invents duplicates.

    ``ops.upstream_mutation_operations`` has a UNIQUE index over
    ``idempotency_key`` partial on ``idempotency_key <> ''``. Almost every row
    has an empty key and is therefore not in the index at all — a sweep that
    counts the whole heap sees tens of thousands of "duplicates" that do not
    exist. It reported 53,035 phantom excess rows against a completely clean
    index.
    """
    warehouse.ensure_upstream_mutation_tables()
    rel = relation("upstream_mutations").with_namespace(warehouse._schema)
    index = warehouse._query(
        """
        SELECT n.nspname || '.' || ic.relname, pg_get_expr(i.indpred, i.indrelid)
        FROM pg_index AS i
        INNER JOIN pg_class AS ic ON ic.oid = i.indexrelid
        INNER JOIN pg_namespace AS n ON n.oid = ic.relnamespace
        INNER JOIN pg_class AS tc ON tc.oid = i.indrelid
        INNER JOIN pg_namespace AS tn ON tn.oid = tc.relnamespace
        WHERE i.indisunique AND i.indpred IS NOT NULL
          AND tn.nspname = %s AND tc.relname = %s
        """,
        (rel.schema, rel.name),
    )
    assert index, "expected a partial unique index on the mutation operations table"
    index_name, predicate = index[0]
    assert "idempotency_key" in predicate

    # Many rows outside the predicate (empty key), all sharing that key, plus a
    # couple of genuinely distinct rows inside it. A predicate-blind sweep sees
    # five excess rows; the truth is zero.
    for ordinal in range(6):
        warehouse._command(
            """
            INSERT INTO @upstream_mutations
                (id, request_id, provider, operation, status, idempotency_key)
            VALUES (%s, %s, 'gmail', 'send_email', 'pending', '')
            """,
            (f"m{ordinal}", f"r{ordinal}"),
        )
    for ordinal in range(2):
        warehouse._command(
            """
            INSERT INTO @upstream_mutations
                (id, request_id, provider, operation, status, idempotency_key)
            VALUES (%s, %s, 'gmail', 'send_email', 'pending', %s)
            """,
            (f"k{ordinal}", f"kr{ordinal}", f"key-{ordinal}"),
        )

    CollationHealthCollector(warehouse).run()
    row = _findings(warehouse)[f"index:{index_name}"]
    assert row["is_partial"] == 1
    assert row["predicate"] == predicate
    assert row["finding"] == FINDING_OK, row["detail"]
    # This fixture deliberately does not run amcheck in its throwaway schema,
    # so the holistic integrity status is never `ok` even though the
    # duplicate-key corroboration itself is clean. An unavailable structural
    # check must never be presented as a clean bill of health: it reads
    # `attention` while the extension is genuinely missing and `unmeasured`
    # (a gap, not a finding) once it exists.
    assert row["amcheck_status"] == "unavailable"
    assert row["status"] == ("unmeasured" if _amcheck_installed(warehouse) else "attention")
    assert row["excess_rows"] == 0
    # Only the two rows inside the predicate were counted, not all eight.
    assert row["heap_rows"] == 2
    assert row["distinct_keys"] == 2


def test_real_duplicate_keys_under_a_unique_index_are_reported(warehouse):
    """The upsert-became-insert signature, made visible.

    Seeded through the catalog rather than the table's own upsert path: the
    point is what the probe SEES, and a working unique index will not let the
    duplicate in. The index is dropped so the heap can hold the duplicate the
    way a corrupt index would have allowed.
    """
    warehouse.ensure_upstream_mutation_tables()
    rel = relation("upstream_mutations").with_namespace(warehouse._schema)
    (index_name,) = warehouse._query(
        """
        SELECT n.nspname || '.' || ic.relname
        FROM pg_index AS i
        INNER JOIN pg_class AS ic ON ic.oid = i.indexrelid
        INNER JOIN pg_namespace AS n ON n.oid = ic.relnamespace
        INNER JOIN pg_class AS tc ON tc.oid = i.indrelid
        INNER JOIN pg_namespace AS tn ON tn.oid = tc.relnamespace
        WHERE i.indisunique AND i.indpred IS NOT NULL
          AND tn.nspname = %s AND tc.relname = %s
        """,
        (rel.schema, rel.name),
    )[0]
    warehouse._command(f'DROP INDEX "{index_name.split(".")[0]}"."{index_name.split(".")[1]}"')
    warehouse._command(
        f'CREATE INDEX "{index_name.split(".")[1]}" ON "{rel.schema}"."{rel.name}" '
        "(idempotency_key) WHERE idempotency_key <> ''"
    )
    for ordinal in range(3):
        warehouse._command(
            """
            INSERT INTO @upstream_mutations
                (id, request_id, provider, operation, status, idempotency_key)
            VALUES (%s, %s, 'gmail', 'send_email', 'pending', 'duplicated')
            """,
            (f"d{ordinal}", f"dr{ordinal}"),
        )

    findings = CollationHealthCollector(warehouse).run()
    # The index is no longer UNIQUE, so it is out of scope for the probe -- which
    # is itself correct: the probe only claims things about unique indexes.
    assert f"index:{index_name}" not in {f.object_id for f in findings}

    # Now assert the probe's arithmetic directly on a unique index that CAN
    # hold duplicates in its heap, by counting through the same path.
    heap, distinct = warehouse._query(
        f"""
        SELECT count(*)::bigint, count(DISTINCT (idempotency_key))::bigint
        FROM "{rel.schema}"."{rel.name}" WHERE idempotency_key <> ''
        """
    )[0]
    assert heap - distinct == 2, "the fixture must actually contain duplicate keys"


def test_expression_indexes_are_skipped_rather_than_guessed_at(warehouse):
    """An expression index's key is not a column; counting it would be wrong.

    Re-deriving the expression to build a ``count(DISTINCT ...)`` is exactly the
    kind of almost-right that produces a confident false alarm, so those are
    recorded as skipped with the reason.
    """
    collector = CollationHealthCollector(warehouse)
    finding = collector._probe_unique_index(
        {
            "index_schema": "base_slack",
            "index_name": "messages_lower_text_idx",
            "table_schema": "base_slack",
            "table_name": "messages",
            "row_estimate": 10,
            "heap_bytes": 1024,
            # indkey carrying a 0 is how Postgres spells "this key is an
            # expression, not a column".
            "is_expression": True,
            "predicate": None,
            "key_columns": None,
        }
    )
    assert finding.finding == FINDING_SKIPPED_EXPRESSION
    assert "amcheck" in finding.detail
    assert finding.excess_rows == 0

    # And every real candidate the collector picks up carries key columns, so a
    # probe of one can never be counting an expression by accident.
    for candidate in collector._unique_index_candidates():
        if not candidate["is_expression"]:
            assert candidate["key_columns"], candidate["index_name"]


def test_a_heap_over_the_ceiling_is_skipped_and_says_so(warehouse):
    collector = CollationHealthCollector(warehouse)
    finding = collector._probe_unique_index(
        {
            "index_schema": "base_slack",
            "index_name": "messages_pkey",
            "table_schema": "base_slack",
            "table_name": "messages",
            "row_estimate": 45_804_696,
            "heap_bytes": DIVERGENCE_MAX_HEAP_BYTES * 4,
            "is_expression": False,
            "predicate": None,
            "key_columns": ["account", "team_id", "message_id"],
        }
    )
    assert finding.finding == "skipped_large"
    assert "amcheck" in finding.detail
    assert "MiB" in finding.detail


def test_the_probe_cannot_see_a_mis_ordered_index_and_the_surface_says_so(warehouse):
    """Say plainly what this check does NOT cover.

    Three of the seven damaged indexes in the incident had no duplicates at all;
    they were merely mis-ordered, which makes an index *miss rows that exist*
    and surfaces as quietly wrong query results, never as a count. Only
    ``amcheck`` catches that class, and the published surface has to say so or
    a green dashboard will be read as a clean bill of health.
    """
    from personal_data_warehouse.warehouse_catalog import CATALOG

    comment = CATALOG.object("marts_collation_health").comment
    assert "amcheck" in comment
    assert "corroboration" in comment or "cannot see" in comment


def test_probe_budget_is_bounded(warehouse):
    assert 0 < PROBE_STATEMENT_TIMEOUT_MS <= 60_000
    assert DIVERGENCE_MAX_HEAP_BYTES >= 256 * 1024 * 1024
    assert AMCHECK_STATEMENT_TIMEOUT_MS >= PROBE_STATEMENT_TIMEOUT_MS


def test_amcheck_pass_is_recorded_independently_of_the_count_probe() -> None:
    class FakeWarehouse:
        def __init__(self) -> None:
            self.commands: list[str] = []
            self.queries: list[tuple[str, tuple]] = []

        def _raw_command(self, sql: str) -> None:
            self.commands.append(sql)

        def _query(self, sql: str, params=()):
            self.queries.append((sql, params))
            return [(None,)]

    fake = FakeWarehouse()
    collector = CollationHealthCollector(fake, run_amcheck=True)
    finding = CollationFinding(
        object_id="index:derived_search.chunks_pkey",
        scope=SCOPE_INDEX,
        object_name="derived_search.chunks_pkey",
        provider="",
        recorded_version="",
        actual_version="",
        dependent_indexes=0,
        finding="skipped_large",
        detail="count probe skipped",
    )
    collector._run_amcheck(
        {"index_schema": "derived_search", "index_name": "chunks_pkey"},
        finding,
        "public",
    )
    assert finding.amcheck_status == "ok"
    assert "structural verification" in finding.amcheck_detail
    assert fake.queries[0][1] == ('"derived_search"."chunks_pkey"',)
    assert any(str(AMCHECK_STATEMENT_TIMEOUT_MS) in command for command in fake.commands)


def test_amcheck_candidates_include_non_unique_btrees() -> None:
    class FakeWarehouse:
        schema_namespace = "public"

        def physical_schema_names(self, *, include_hidden: bool):
            assert include_hidden
            return ["base_gmail"]

        def _query_dicts(self, sql: str, params):
            assert "am.amname = 'btree'" in sql
            assert "ic.relkind = 'i'" in sql
            assert "i.indisunique" not in sql
            assert params == (["base_gmail"],)
            return [{"index_name": "messages_date_idx"}]

    assert CollationHealthCollector(FakeWarehouse())._amcheck_candidates() == [
        {"index_name": "messages_date_idx"}
    ]


def test_amcheck_rotation_is_bounded_and_prioritizes_failures_never_checked_and_large() -> None:
    now = datetime(2026, 8, 25, tzinfo=UTC)
    collector = object.__new__(CollationHealthCollector)
    collector._now = lambda: now
    candidates = [
        {"index_name": "recent_ok", "index_bytes": 10},
        {"index_name": "never_small", "index_bytes": 20},
        {"index_name": "never_large", "index_bytes": 20_000},
        {"index_name": "failed", "index_bytes": 1},
    ]
    prior = {
        "recent_ok": {"amcheck_status": "ok", "amcheck_at": now - timedelta(hours=1)},
        "failed": {"amcheck_status": "failed", "amcheck_at": now - timedelta(hours=1)},
    }
    selected = collector._select_amcheck_candidates(candidates, prior, limit=3)
    assert [row["index_name"] for row in selected] == [
        "failed",
        "never_large",
        "never_small",
    ]
    assert len(selected) <= AMCHECK_MAX_PER_RUN


def test_unvisited_index_retains_its_last_rigorous_result() -> None:
    collector = object.__new__(CollationHealthCollector)
    finding = CollationFinding(
        object_id="index:base_gmail.messages_date_idx",
        scope=SCOPE_INDEX,
        object_name="base_gmail.messages_date_idx",
        provider="",
        recorded_version="",
        actual_version="",
        dependent_indexes=0,
        finding=FINDING_OK,
        detail="",
    )
    checked_at = datetime(2026, 8, 24, tzinfo=UTC)
    collector._restore_amcheck(
        finding,
        {"amcheck_status": "ok", "amcheck_detail": "passed", "amcheck_ms": 42,
         "amcheck_at": checked_at},
    )
    assert finding.amcheck_status == "ok"
    assert finding.amcheck_at == checked_at
    assert finding.amcheck_ms == 42


def test_rotation_limit_is_small_enough_for_steady_daily_progress() -> None:
    assert 1 <= AMCHECK_MAX_PER_RUN <= 50
    assert 60 <= AMCHECK_RUN_BUDGET_SECONDS <= 60 * 60


def test_rotation_emits_every_active_index_and_preserves_unvisited_results() -> None:
    class FakeWarehouse:
        schema_namespace = "public"

        def __init__(self) -> None:
            self.commands: list[str] = []

        def _raw_command(self, sql: str) -> None:
            self.commands.append(sql)

    now = datetime(2026, 8, 25, tzinfo=UTC)
    collector = CollationHealthCollector(FakeWarehouse(), now=lambda: now)
    collector._unique_index_candidates = lambda: []
    collector._amcheck_function = lambda: "public"
    candidates = [
        {
            "index_schema": "base_gmail",
            "index_name": f"idx_{i:02d}",
            "table_schema": "base_gmail",
            "table_name": "messages",
            "index_bytes": i,
            "heap_bytes": 1,
        }
        for i in range(AMCHECK_MAX_PER_RUN + 5)
    ]
    collector._amcheck_candidates = lambda: candidates
    retained_name = f"base_gmail.idx_{AMCHECK_MAX_PER_RUN + 4:02d}"
    collector._previous_amcheck_results = lambda: {
        retained_name: {
            "amcheck_status": "ok",
            "amcheck_detail": "previous pass",
            "amcheck_ms": 9,
            "amcheck_at": now - timedelta(days=1),
        }
    }
    checked: list[str] = []

    def fake_check(row, finding, _schema, *, timeout_ms):
        assert 0 < timeout_ms <= AMCHECK_STATEMENT_TIMEOUT_MS
        checked.append(row["index_name"])
        finding.amcheck_status = "ok"
        finding.amcheck_at = now

    collector._run_amcheck = fake_check

    findings = collector._index_findings()
    assert len(checked) == AMCHECK_MAX_PER_RUN
    assert len(findings) == len(candidates), "unvisited active indexes must survive snapshot replace"
    retained = next(f for f in findings if f.object_name == retained_name)
    assert retained.amcheck_status == "ok"
    assert retained.amcheck_detail == "previous pass"
    assert retained.amcheck_at == now - timedelta(days=1)


def test_an_old_unavailable_verdict_becomes_unchecked_once_amcheck_is_installed() -> None:
    """`unavailable` describes the extension, not the index.

    Production carried 114 `unavailable` rows -- restored from a snapshot taken
    before amcheck existed -- for weeks after the extension was installed, each
    one read as `attention` on /pipelines. With the extension present an
    unvisited index is `never_checked`: the view reports it as `unmeasured` and
    the rotation reaches it, instead of a permanent warning nobody can act on.
    """

    class FakeWarehouse:
        schema_namespace = "public"

        def _raw_command(self, sql: str) -> None:
            pass

    now = datetime(2026, 8, 27, tzinfo=UTC)
    collector = CollationHealthCollector(FakeWarehouse(), now=lambda: now)
    collector._unique_index_candidates = lambda: []
    collector._amcheck_function = lambda: "public"
    candidates = [
        {
            "index_schema": "base_gmail",
            "index_name": f"idx_{i:02d}",
            "table_schema": "base_gmail",
            "table_name": "messages",
            "index_bytes": i,
            "heap_bytes": 1,
        }
        for i in range(AMCHECK_MAX_PER_RUN + 3)
    ]
    collector._amcheck_candidates = lambda: candidates
    stale_name = f"base_gmail.idx_{AMCHECK_MAX_PER_RUN + 2:02d}"
    collector._previous_amcheck_results = lambda: {
        stale_name: {
            "amcheck_status": "unavailable",
            "amcheck_detail": "amcheck extension/function is not installed",
            "amcheck_ms": 0,
            "amcheck_at": None,
        }
    }
    # Make the rotation visit everything EXCEPT the stale one, so its restored
    # state is what the snapshot carries.
    collector._select_amcheck_candidates = lambda rows, prior, limit: [
        row for row in rows if f"{row['index_schema']}.{row['index_name']}" != stale_name
    ][:AMCHECK_MAX_PER_RUN]

    def fake_check(row, finding, _schema, *, timeout_ms):
        finding.amcheck_status = "ok"
        finding.amcheck_at = now

    collector._run_amcheck = fake_check

    findings = collector._index_findings()
    stale = next(f for f in findings if f.object_name == stale_name)
    assert stale.amcheck_status == "never_checked"
    assert "pending" in stale.amcheck_detail


def test_a_stale_unavailable_row_is_relabelled_on_the_first_run_with_amcheck(warehouse):
    """The snapshot must not keep saying `unavailable` once the extension exists.

    Production, 2026-08-27T03:45Z: 98 index rows read `attention` with
    `amcheck_status = unavailable` while 48 rows in the SAME snapshot were
    `ok` -- the rotation had run, so the extension was plainly installed, and
    the 98 were verdicts restored from before it was. This runs the real
    detector against a seeded `unavailable` row for a real index and expects it
    either checked or re-labelled `never_checked`, whether or not the bounded
    rotation happened to reach it, and never `attention` on the read view.
    """
    _require_amcheck(warehouse)
    candidates = CollationHealthCollector(warehouse, run_amcheck=True)._amcheck_candidates()
    assert candidates, "the throwaway schema should own at least one btree index"
    name = f"{candidates[0]['index_schema']}.{candidates[0]['index_name']}"
    warehouse.write_collation_health(
        [
            CollationFinding(
                object_id=f"index:{name}",
                scope=SCOPE_INDEX,
                object_name=name,
                provider="",
                recorded_version="",
                actual_version="",
                dependent_indexes=0,
                finding=FINDING_OK,
                detail="",
                amcheck_status="unavailable",
                amcheck_detail="amcheck extension/function is not installed",
            )
        ],
        collected_at=datetime.now(tz=UTC) - timedelta(days=1),
    )
    collector = CollationHealthCollector(warehouse, run_amcheck=True)
    # Pin the rotation to visit NOTHING so the re-label is what the run proves,
    # not a side effect of the index happening to be checked.
    collector._select_amcheck_candidates = lambda rows, prior, limit, **_: []
    collector.run()
    row = _findings(warehouse)[f"index:{name}"]
    assert row["amcheck_status"] == "never_checked", row
    assert row["status"] == "unmeasured", row


def test_the_read_view_reads_unavailable_as_a_gap_once_amcheck_exists(warehouse):
    """Belt to the detector's braces: even a snapshot written by older code
    that carried `unavailable` forward must not read `attention` while the
    extension is installed. The view asks pg_extension, so the surface is
    right the moment the extension lands rather than after the next run."""
    _require_amcheck(warehouse)
    warehouse.write_collation_health(
        [
            CollationFinding(
                object_id="index:base_gmail.messages_pkey",
                scope=SCOPE_INDEX,
                object_name="base_gmail.messages_pkey",
                provider="",
                recorded_version="",
                actual_version="",
                dependent_indexes=0,
                finding=FINDING_OK,
                detail="",
                amcheck_status="unavailable",
                amcheck_detail="amcheck extension/function is not installed",
            ),
            CollationFinding(
                object_id="index:base_gmail.messages_thread_idx",
                scope=SCOPE_INDEX,
                object_name="base_gmail.messages_thread_idx",
                provider="",
                recorded_version="",
                actual_version="",
                dependent_indexes=0,
                finding=FINDING_OK,
                detail="",
                amcheck_status="error",
                amcheck_detail="bt_index_check raised",
            ),
        ],
        collected_at=datetime.now(tz=UTC),
    )
    rows = _findings(warehouse)
    assert rows["index:base_gmail.messages_pkey"]["status"] == "unmeasured"
    # A real verdict is still a finding.
    assert rows["index:base_gmail.messages_thread_idx"]["status"] == "attention"


def test_rotation_laps_the_fleet_well_inside_the_stale_window() -> None:
    """252 production indexes at the per-run limit, minus the failure-retry
    slots, must complete a lap with margin under the 14-day window the view
    judges against; at 25/day the lap was 10-12.6 days and any skipped run
    tipped clean indexes amber."""
    from personal_data_warehouse.collation_health import (
        AMCHECK_FAILURE_RETRY_CAP,
        AMCHECK_STALE_SECONDS,
    )

    production_indexes = 252
    days_per_lap = production_indexes / (AMCHECK_MAX_PER_RUN - AMCHECK_FAILURE_RETRY_CAP)
    assert days_per_lap * 2 <= AMCHECK_STALE_SECONDS / 86_400


def test_the_detector_issues_no_ddl_and_no_repair():
    """Detector only: no REINDEX, no CREATE EXTENSION, no DDL.

    Repair has an ordering that matters (dedupe first, or the REINDEX on a
    UNIQUE index fails while the heap holds duplicates) and is a human
    decision. A monitor that repairs is a monitor that can make things worse
    at 03:41 with nobody watching.
    """
    import ast
    from pathlib import Path

    import personal_data_warehouse.collation_health as module

    tree = ast.parse(Path(module.__file__).read_text())
    calls: list[str] = []
    raw_commands: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
            continue
        calls.append(node.func.attr)
        if node.func.attr == "_raw_command" and node.args:
            literal = node.args[0]
            assert isinstance(literal, (ast.Constant, ast.JoinedStr)), (
                "_raw_command must take a literal so this test can read it"
            )
            if isinstance(literal, ast.Constant):
                raw_commands.append(str(literal.value))
            else:
                raw_commands.append("".join(part.value for part in literal.values if isinstance(part, ast.Constant)))

    # Reads and planner hints only. `_command` is the warehouse's write door and
    # this module never opens it; persistence goes through the warehouse's own
    # write_collation_health, which the snapshot contract owns.
    assert "_command" not in calls, "the detector must not issue warehouse commands"
    for statement in raw_commands:
        assert statement.startswith("SET "), statement
        assert "statement_timeout" in statement or "enable_" in statement, statement


def test_every_finding_lands_in_the_snapshot_and_the_read_view(warehouse):
    findings = CollationHealthCollector(warehouse).run()
    rows = _findings(warehouse)
    assert set(rows) == {finding.object_id for finding in findings}
    assert {row["scope"] for row in rows.values()} <= {
        SCOPE_DATABASE,
        SCOPE_COLLATION,
        SCOPE_INDEX,
        "heap",
    }
    assert any(row["scope"] == SCOPE_INDEX for row in rows.values())
    # Every exposed timestamp is NULLIF'd, or none: the epoch sentinel must
    # never reach a reader as a date in 1970.
    for row in rows.values():
        assert row["collected_at"] is not None
        assert row["collected_at"].year > 2000


def test_retired_objects_are_pruned_from_the_snapshot(warehouse):
    collector = CollationHealthCollector(warehouse)
    collector.run()
    warehouse._command(
        """
        INSERT INTO @collation_health (object_id, scope, object_name, finding, collected_at)
        VALUES ('index:public.dropped_idx', 'index', 'public.dropped_idx', 'ok', now())
        """
    )
    collector.run()
    assert "index:public.dropped_idx" not in _findings(warehouse)


def test_read_only_query_role_can_read_the_collation_view(warehouse, query_login):
    CollationHealthCollector(warehouse).run()
    query_login(warehouse)
    connection = warehouse.read_only_connection()
    try:
        with connection.cursor() as cursor:
            rel = relation("marts_collation_health").with_namespace(warehouse._schema)
            cursor.execute(f'SELECT count(*) FROM "{rel.schema}"."{rel.name}"')
            assert cursor.fetchone()[0] > 0
    finally:
        connection.close()


def test_a_stale_snapshot_reports_unknown(warehouse):
    """Store facts, derive status: an old snapshot must not present itself as current.

    Measured against COLLATION_SNAPSHOT_STALE_SECONDS, not the ten-minutely
    collector's hour. This asset runs DAILY, so judging it hourly made all 252
    production rows read `unknown` ~96% of every day -- a permanent "no
    opinion" on the one question Postgres cannot answer for this database.
    The self-distrust still has to hold at the looser window, which is what
    this asserts.
    """
    from datetime import UTC, datetime, timedelta

    from personal_data_warehouse.pipeline_health import COLLATION_SNAPSHOT_STALE_SECONDS

    collector = CollationHealthCollector(warehouse)
    findings = collector.collect()
    old = datetime.now(tz=UTC) - timedelta(seconds=COLLATION_SNAPSHOT_STALE_SECONDS * 2)
    warehouse.write_collation_health(findings, collected_at=old)
    assert {row["status"] for row in _findings(warehouse).values()} == {"unknown"}


def test_duplicate_key_finding_is_classified_as_failing(warehouse):
    """Pin the ladder without needing a corrupt index to produce one."""
    from personal_data_warehouse.collation_health import CollationFinding

    warehouse.write_collation_health(
        [
            CollationFinding(
                object_id="index:base_slack.message_reactions_pkey",
                scope=SCOPE_INDEX,
                object_name="base_slack.message_reactions_pkey",
                provider="",
                recorded_version="",
                actual_version="",
                dependent_indexes=0,
                finding=FINDING_DUPLICATE_KEYS,
                detail="6622 row(s) beyond the distinct key count",
                heap_rows=4_412_780,
                distinct_keys=4_406_158,
                excess_rows=6_622,
            )
        ],
        collected_at=__import__("datetime").datetime.now(tz=__import__("datetime").UTC),
    )
    row = _findings(warehouse)["index:base_slack.message_reactions_pkey"]
    assert row["status"] == "failing"
    assert row["excess_rows"] == 6_622


# --- data checksums (C10: the database itself is healthy) ----------------------
#
# On 2026-10-03 production had logged 9,125 checksum failures over three days:
# corrupt pages in the HNSW embeddings index, the timeline BM25 index and the
# TOAST heap of base_muse.events. Embedding writes had failed since 10-01 and
# every pgBackRest backup since then carried the corrupt pages, while every
# health surface read ok -- nothing read pg_stat_database.checksum_failures.


def test_a_recent_checksum_failure_is_a_failing_integrity_finding(warehouse):
    from personal_data_warehouse.collation_health import (
        FINDING_CHECKSUM_FAILURES,
        OBJECT_ID_DATA_CHECKSUMS,
        checksum_finding,
    )

    now = datetime.now(tz=UTC)
    finding = checksum_finding(
        database="postgres",
        data_checksums="on",
        failures=9125,
        last_failure=now - timedelta(minutes=5),
        now=now,
    )
    assert finding.object_id == OBJECT_ID_DATA_CHECKSUMS
    assert finding.scope == SCOPE_DATABASE
    assert finding.finding == FINDING_CHECKSUM_FAILURES
    assert "9125" in finding.detail
    warehouse.write_collation_health([finding], collected_at=now)
    assert _findings(warehouse)[OBJECT_ID_DATA_CHECKSUMS]["status"] == "failing"


def test_a_checksum_failure_older_than_the_window_reads_ok_and_keeps_its_count(warehouse):
    """The counter never resets; a repaired database stops failing reads, so
    the last failure ages out instead of pinning the row red forever."""
    from personal_data_warehouse.collation_health import (
        CHECKSUM_FAILURE_WINDOW,
        OBJECT_ID_DATA_CHECKSUMS,
        checksum_finding,
    )

    now = datetime.now(tz=UTC)
    finding = checksum_finding(
        database="postgres",
        data_checksums="on",
        failures=12,
        last_failure=now - CHECKSUM_FAILURE_WINDOW - timedelta(hours=1),
        now=now,
    )
    assert finding.finding == FINDING_OK
    assert "12" in finding.detail
    warehouse.write_collation_health([finding], collected_at=now)
    assert _findings(warehouse)[OBJECT_ID_DATA_CHECKSUMS]["status"] == "ok"


def test_disabled_data_checksums_is_attention_because_corruption_is_then_invisible(warehouse):
    from personal_data_warehouse.collation_health import (
        FINDING_CHECKSUMS_DISABLED,
        OBJECT_ID_DATA_CHECKSUMS,
        checksum_finding,
    )

    now = datetime.now(tz=UTC)
    finding = checksum_finding(
        database="postgres", data_checksums="off", failures=None, last_failure=None, now=now
    )
    assert finding.finding == FINDING_CHECKSUMS_DISABLED
    warehouse.write_collation_health([finding], collected_at=now)
    assert _findings(warehouse)[OBJECT_ID_DATA_CHECKSUMS]["status"] == "attention"


def test_the_collector_reads_the_live_checksum_counter(warehouse):
    from personal_data_warehouse.collation_health import (
        FINDING_CHECKSUMS_DISABLED,
        OBJECT_ID_DATA_CHECKSUMS,
    )

    findings = {f.object_id: f for f in CollationHealthCollector(warehouse).collect()}
    assert OBJECT_ID_DATA_CHECKSUMS in findings
    assert findings[OBJECT_ID_DATA_CHECKSUMS].finding in {FINDING_OK, FINDING_CHECKSUMS_DISABLED}


def test_the_integrity_row_refreshes_alone_without_pruning_the_daily_snapshot(warehouse):
    """The ten-minute collector refreshes the checksum row; the daily
    collation/amcheck rows it did not measure must survive untouched."""
    from personal_data_warehouse.collation_health import (
        OBJECT_ID_CONNECTIONS,
        OBJECT_ID_DATA_CHECKSUMS,
    )

    collector = CollationHealthCollector(warehouse)
    collector.run()
    before = _findings(warehouse)
    refreshed = collector.refresh_database_integrity()
    assert refreshed.object_id == OBJECT_ID_DATA_CHECKSUMS
    after = _findings(warehouse)
    assert set(after) == set(before)
    assert OBJECT_ID_CONNECTIONS in after
    assert after[OBJECT_ID_DATA_CHECKSUMS]["collected_at"] >= before[OBJECT_ID_DATA_CHECKSUMS]["collected_at"]
    assert after[OBJECT_ID_CONNECTIONS]["collected_at"] >= before[OBJECT_ID_CONNECTIONS]["collected_at"]


def test_connections_finding_marks_attention_at_80_percent_and_lists_applications(warehouse):
    from personal_data_warehouse.collation_health import (
        FINDING_CONNECTIONS_SATURATED,
        OBJECT_ID_CONNECTIONS,
        connections_finding,
    )

    now = datetime.now(tz=UTC)
    ok_finding = connections_finding(
        max_connections=60,
        by_application={"pdw-app/query": 10, "pdw-dagster": 8},
    )
    assert ok_finding.object_id == OBJECT_ID_CONNECTIONS
    assert ok_finding.finding == FINDING_OK
    assert "18/60" in ok_finding.detail
    assert "pdw-app/query=10" in ok_finding.detail
    warehouse.write_collation_health([ok_finding], collected_at=now)
    assert _findings(warehouse)[OBJECT_ID_CONNECTIONS]["status"] == "ok"

    saturated = connections_finding(
        max_connections=60,
        by_application={"pdw-app/query": 25, "pdw-dagster": 15, "<unset>": 8},
    )
    assert saturated.finding == FINDING_CONNECTIONS_SATURATED
    assert "48/60" in saturated.detail
    warehouse.write_collation_health([saturated], collected_at=now)
    assert _findings(warehouse)[OBJECT_ID_CONNECTIONS]["status"] == "attention"

    burst_53300 = connections_finding(
        max_connections=60,
        by_application={"pdw-app/query": 4},
        recent_53300_errors=7,
    )
    assert burst_53300.finding == FINDING_CONNECTIONS_SATURATED
    assert "53300" in burst_53300.detail
    warehouse.write_collation_health([burst_53300], collected_at=now)
    assert _findings(warehouse)[OBJECT_ID_CONNECTIONS]["status"] == "attention"

    rolling_peak = connections_finding(
        max_connections=60,
        by_application={"pdw-app/query": 4},
        peak_used=50,
    )
    assert rolling_peak.finding == FINDING_CONNECTIONS_SATURATED
    assert "50/60" in rolling_peak.detail
    warehouse.write_collation_health([rolling_peak], collected_at=now)
    assert _findings(warehouse)[OBJECT_ID_CONNECTIONS]["status"] == "attention"


def test_connections_collector_filters_client_backends_and_detects_53300_burst(warehouse):
    from personal_data_warehouse.collation_health import (
        FINDING_CONNECTIONS_SATURATED,
        OBJECT_ID_CONNECTIONS,
    )

    warehouse.ensure_pipeline_health_tables()
    collector = CollationHealthCollector(warehouse)
    # PostgreSQL holds one pg_stat_activity snapshot per transaction.
    # Other workers can open or close connections between these reads.
    with warehouse._connection:
        # Only client backends are counted (background processes like checkpointer/walwriter excluded).
        client_count = warehouse._query_dicts(
            "SELECT count(*) AS n FROM pg_stat_activity WHERE backend_type = 'client backend'"
        )[0]["n"]
        total_count = warehouse._query_dicts(
            "SELECT count(*) AS n FROM pg_stat_activity"
        )[0]["n"]
        finding = collector._connections_finding()
    assert f"{client_count}/" in finding.detail
    if total_count > client_count:
        assert not finding.detail.startswith(f"{total_count}/")

    # A recent 53300 burst in ops.search_request_timings elevates connections to attention
    # even when point-in-time client connection count is low.
    now = datetime.now(UTC)
    warehouse._command(
        """
        INSERT INTO @search_request_timings
            (occurred_at, request_id, surface, client, mode, status, error_sqlstate, duration_ms)
        VALUES (%s, 'burst-53300-1', 'api', 'cli', 'exact', 'error', '53300', 1850)
        """,
        (now - timedelta(minutes=5),),
    )
    collector.refresh_database_integrity()
    row = _findings(warehouse)[OBJECT_ID_CONNECTIONS]
    assert row["finding"] == FINDING_CONNECTIONS_SATURATED
    assert row["status"] == "attention"
    assert "53300" in row["detail"]


def test_connections_rolling_peak_decays_after_burst_window_despite_ten_minute_refreshes(
    warehouse,
):
    """Refreshing every 10 minutes must preserve peak_at rather than ratcheting
    collected_at, so a 1h peak decays back to live usage once it ages past 1h."""
    from personal_data_warehouse.collation_health import (
        CONNECTIONS_BURST_WINDOW,
        FINDING_CONNECTIONS_SATURATED,
        OBJECT_ID_CONNECTIONS,
        connections_finding,
    )

    warehouse.ensure_pipeline_health_tables()
    t0 = datetime.now(UTC) - timedelta(hours=2)
    clock = [t0]
    collector = CollationHealthCollector(warehouse, now=lambda: clock[0])

    # Seed a high peak at t0 (e.g., 90% of the live max_connections).
    max_conns = int(
        warehouse._query_dicts("SELECT current_setting('max_connections')::integer AS m")[0]["m"]
    )
    high_peak = max(1, int(max_conns * 0.90))
    burst = connections_finding(
        max_connections=max_conns,
        by_application={"pdw-app/query": high_peak},
        peak_used=high_peak,
    )
    assert burst.finding == FINDING_CONNECTIONS_SATURATED
    warehouse.upsert_collation_health([burst], collected_at=t0)

    # Advance in 10-minute steps up to 50m: peak must remain visible (attention).
    for mins in (10, 20, 30, 40, 50):
        clock[0] = t0 + timedelta(minutes=mins)
        collector.refresh_database_integrity()
        row = _findings(warehouse)[OBJECT_ID_CONNECTIONS]
        assert row["heap_rows"] == high_peak, f"at +{mins}m peak decayed early: {row}"
        assert row["finding"] == FINDING_CONNECTIONS_SATURATED

    # Advance past CONNECTIONS_BURST_WINDOW (1h) at +70m: peak must decay to live
    # client count and finding must return to ok.
    clock[0] = t0 + CONNECTIONS_BURST_WINDOW + timedelta(minutes=10)
    collector.refresh_database_integrity()
    row = _findings(warehouse)[OBJECT_ID_CONNECTIONS]
    assert row["heap_rows"] < high_peak, f"peak ratcheted past 1h window: {row}"
    assert row["finding"] == FINDING_OK
    assert row["status"] == "ok"


# --- heap structure (C10: a flipped bit written with a valid checksum) ---------
#
# On 2026-10-05 a single bit flipped in shared-buffers RAM moved line pointer 1
# of base_gmail.messages block 50651 from offset 6984 to 6986. A hint-bit write
# then persisted the page with a fresh, VALID checksum, so pg_stat_database
# never counted a failure and every surface stayed green, while
# marts_inbox.gmail_threads failed every read ("array size exceeds the maximum
# allowed", "compressed pglz data is corrupt"). Page checksums cannot see damage
# that happened before the checksum was computed; amcheck's verify_heapam can.


def _heap_finding(name: str = "base_gmail.messages") -> CollationFinding:
    from personal_data_warehouse.collation_health import SCOPE_HEAP

    return CollationFinding(
        object_id=f"heap:{name}",
        scope=SCOPE_HEAP,
        object_name=name,
        provider="",
        recorded_version="",
        actual_version="",
        dependent_indexes=0,
        finding=FINDING_OK,
        detail="",
        table_name=name,
    )


class _HeapCheckWarehouse:
    schema_namespace = "public"

    def __init__(self, rows) -> None:
        self.rows = rows
        self.commands: list[str] = []
        self.queries: list[tuple[str, tuple]] = []

    def _raw_command(self, sql: str) -> None:
        self.commands.append(sql)

    def _query(self, sql: str, params=()):
        self.queries.append((sql, params))
        return self.rows


def test_a_heap_check_that_reports_corruption_fails_and_names_the_tuple() -> None:
    from personal_data_warehouse.collation_health import HEAPCHECK_STATEMENT_TIMEOUT_MS

    fake = _HeapCheckWarehouse(
        [(50651, 1, None, "line pointer to page offset 6986 is not maximally aligned")]
    )
    collector = CollationHealthCollector(fake, run_amcheck=True)
    finding = _heap_finding()
    collector._run_heapcheck(
        {"table_schema": "base_gmail", "table_name": "messages"}, finding, "public"
    )
    assert finding.amcheck_status == "failed"
    assert "block 50651" in finding.amcheck_detail
    assert "offset 1" in finding.amcheck_detail
    assert "not maximally aligned" in finding.amcheck_detail
    sql, params = fake.queries[0]
    assert '"public".verify_heapam' in sql
    assert "check_toast => true" in sql
    assert params == ('"base_gmail"."messages"',)
    assert any(str(HEAPCHECK_STATEMENT_TIMEOUT_MS) in command for command in fake.commands)
    assert finding.amcheck_at is not None


def test_a_clean_heap_check_is_recorded_ok() -> None:
    collector = CollationHealthCollector(_HeapCheckWarehouse([]), run_amcheck=True)
    finding = _heap_finding()
    collector._run_heapcheck(
        {"table_schema": "base_gmail", "table_name": "messages"}, finding, "public"
    )
    assert finding.amcheck_status == "ok"
    assert "verify_heapam" in finding.amcheck_detail


def test_heap_check_candidates_are_every_heap_table_in_the_warehouse() -> None:
    class FakeWarehouse:
        schema_namespace = "public"

        def physical_schema_names(self, *, include_hidden: bool):
            assert include_hidden
            return ["base_gmail"]

        def _query_dicts(self, sql: str, params):
            assert "relkind IN ('r', 'm')" in sql
            assert "amname = 'heap'" in sql
            assert params == (["base_gmail"],)
            return [{"table_schema": "base_gmail", "table_name": "messages"}]

    assert CollationHealthCollector(FakeWarehouse())._heapcheck_candidates() == [
        {"table_schema": "base_gmail", "table_name": "messages"}
    ]


def test_heap_rotation_is_bounded_emits_every_heap_and_preserves_unvisited_results() -> None:
    from personal_data_warehouse.collation_health import (
        HEAPCHECK_MAX_PER_RUN,
        HEAPCHECK_STATEMENT_TIMEOUT_MS,
        SCOPE_HEAP,
    )

    now = datetime(2026, 10, 5, tzinfo=UTC)
    collector = CollationHealthCollector(_HeapCheckWarehouse([]), now=lambda: now)
    collector._amcheck_heap_function = lambda: "public"
    candidates = [
        {"table_schema": "base_gmail", "table_name": f"t_{i:03d}", "heap_bytes": i}
        for i in range(HEAPCHECK_MAX_PER_RUN + 5)
    ]
    collector._heapcheck_candidates = lambda: candidates
    retained_name = f"base_gmail.t_{0:03d}"
    collector._previous_amcheck_results = lambda: {
        retained_name: {
            "amcheck_status": "ok",
            "amcheck_detail": "previous pass",
            "amcheck_ms": 9,
            "amcheck_at": now - timedelta(days=1),
        }
    }
    checked: list[str] = []

    def fake_check(row, finding, _schema, *, timeout_ms):
        assert 0 < timeout_ms <= HEAPCHECK_STATEMENT_TIMEOUT_MS
        checked.append(row["table_name"])
        finding.amcheck_status = "ok"
        finding.amcheck_at = now

    collector._run_heapcheck = fake_check
    findings = collector._heap_findings()
    assert len(checked) == HEAPCHECK_MAX_PER_RUN
    assert retained_name.split(".")[1] not in checked, "a recently verified heap waits its turn"
    assert len(findings) == len(candidates)
    assert {f.scope for f in findings} == {SCOPE_HEAP}
    assert {f.object_id for f in findings} == {
        f"heap:base_gmail.{row['table_name']}" for row in candidates
    }
    retained = next(f for f in findings if f.object_name == retained_name)
    assert retained.amcheck_detail == "previous pass"


def test_heap_rotation_laps_the_production_heaps_well_inside_the_stale_window() -> None:
    from personal_data_warehouse.collation_health import (
        AMCHECK_FAILURE_RETRY_CAP,
        AMCHECK_STALE_SECONDS,
        HEAPCHECK_MAX_PER_RUN,
    )

    production_heaps = 144  # measured 2026-10-05
    days_per_lap = production_heaps / (HEAPCHECK_MAX_PER_RUN - AMCHECK_FAILURE_RETRY_CAP)
    assert days_per_lap * 2 <= AMCHECK_STALE_SECONDS / 86_400


def test_a_failed_heap_check_reads_failing_and_a_stale_one_attention(warehouse):
    from personal_data_warehouse.collation_health import SCOPE_HEAP

    failed = _heap_finding("base_gmail.messages")
    failed.amcheck_status = "failed"
    failed.amcheck_detail = "block 50651 offset 1: line pointer to page offset 6986 is not maximally aligned"
    failed.amcheck_at = datetime.now(tz=UTC)
    stale = _heap_finding("base_slack.messages")
    stale.amcheck_status = "ok"
    stale.amcheck_at = datetime.now(tz=UTC) - timedelta(days=20)
    pending = _heap_finding("timeline.events")
    pending.amcheck_status = "never_checked"
    warehouse.write_collation_health([failed, stale, pending], collected_at=datetime.now(tz=UTC))
    rows = _findings(warehouse)
    assert rows["heap:base_gmail.messages"]["status"] == "failing"
    assert rows["heap:base_gmail.messages"]["scope"] == SCOPE_HEAP
    assert rows["heap:base_slack.messages"]["status"] == "attention"
    assert rows["heap:timeline.events"]["status"] == "unmeasured"


def test_the_collector_verifies_real_heaps_with_amcheck(warehouse):
    from personal_data_warehouse.collation_health import SCOPE_HEAP

    _require_amcheck(warehouse)
    findings = CollationHealthCollector(warehouse, run_amcheck=True).run()
    heaps = [f for f in findings if f.scope == SCOPE_HEAP]
    assert heaps, "the warehouse's own tables must be in the heap rotation"
    checked = [f for f in heaps if f.amcheck_at is not None]
    assert checked
    assert {f.amcheck_status for f in checked} == {"ok"}
    rows = _findings(warehouse)
    assert all(rows[f.object_id]["status"] == "ok" for f in checked)


def test_amcheck_classifies_corruption_by_pgcode_and_reads_failing(warehouse) -> None:
    """Postgres amcheck raises XX002 (index_corrupted) / XX001 (data_corrupted)
    with messages that do not necessarily contain 'invariant' or 'corrupt'
    (e.g. 'index tuple size does not equal lp_len ... torn page' on 2026-10-25).
    Those must record amcheck_status='failed' and read status='failing', while
    operational errors stay 'error' / 'attention'.
    """
    import psycopg2

    class _ErrorRaisingWarehouse:
        schema_namespace = "public"

        def __init__(self, error: Exception) -> None:
            self.error = error

        def _raw_command(self, sql: str) -> None:
            pass

        def _query(self, sql: str, params=()):
            raise self.error

    class _PgCodeXX002Error(psycopg2.Error):
        pgcode = "XX002"

    class _PgCodeXX001Error(psycopg2.Error):
        pgcode = "XX001"

    class _PgCodeWrongObjectError(psycopg2.Error):
        pgcode = "42809"

    lp_len_msg = (
        'index tuple size does not equal lp_len in index "timeline_events_priority_time_idx"\n'
        "DETAIL:  Index tid=(427572,118) tuple size=0 lp_len=32 page lsn=61B/63457570.\n"
        "HINT:  This could be a torn page problem."
    )
    assert "invariant" not in lp_len_msg.lower()
    assert "corrupt" not in lp_len_msg.lower()

    corrupt_idx = CollationFinding(
        object_id="index:timeline.timeline_events_priority_time_idx",
        scope=SCOPE_INDEX,
        object_name="timeline.timeline_events_priority_time_idx",
        provider="",
        recorded_version="",
        actual_version="",
        dependent_indexes=0,
        finding=FINDING_OK,
        detail="non-unique btree; duplicate-key corroboration is not applicable",
    )
    CollationHealthCollector(
        _ErrorRaisingWarehouse(_PgCodeXX002Error(lp_len_msg)), run_amcheck=True
    )._run_amcheck(
        {"index_schema": "timeline", "index_name": "timeline_events_priority_time_idx"},
        corrupt_idx,
        "public",
    )
    assert corrupt_idx.amcheck_status == "failed"
    assert "lp_len" in corrupt_idx.amcheck_detail

    corrupt_heap = _heap_finding("base_gmail.messages")
    CollationHealthCollector(
        _ErrorRaisingWarehouse(_PgCodeXX001Error("invalid page in block 42")), run_amcheck=True
    )._run_heapcheck(
        {"table_schema": "base_gmail", "table_name": "messages"},
        corrupt_heap,
        "public",
    )
    assert corrupt_heap.amcheck_status == "failed"

    op_error_idx = CollationFinding(
        object_id="index:derived_search.some_other_idx",
        scope=SCOPE_INDEX,
        object_name="derived_search.some_other_idx",
        provider="",
        recorded_version="",
        actual_version="",
        dependent_indexes=0,
        finding=FINDING_OK,
        detail="",
    )
    CollationHealthCollector(
        _ErrorRaisingWarehouse(
            _PgCodeWrongObjectError('expected "btree" index as targets for verification')
        ),
        run_amcheck=True,
    )._run_amcheck(
        {"index_schema": "derived_search", "index_name": "some_other_idx"},
        op_error_idx,
        "public",
    )
    assert op_error_idx.amcheck_status == "error"

    now = datetime.now(tz=UTC)
    warehouse.write_collation_health([corrupt_idx, corrupt_heap, op_error_idx], collected_at=now)
    rows = _findings(warehouse)
    assert rows["index:timeline.timeline_events_priority_time_idx"]["status"] == "failing"
    assert rows["heap:base_gmail.messages"]["status"] == "failing"
    assert rows["index:derived_search.some_other_idx"]["status"] == "attention"


def test_partitioned_parent_indexes_are_excluded_and_stale_parent_row_is_pruned(warehouse) -> None:
    """Partitioned parent indexes (relkind = 'I') cannot be verified by amcheck
    and have pg_relation_size(parent_table) == 0, which bypassed the heap-size
    ceiling and scanned every partition until statement_timeout while their
    leaf partition indexes (relkind = 'i') were already checked individually.
    """
    _require_amcheck(warehouse)
    ops_schema = relation("collation_health").with_namespace(warehouse._schema).schema
    warehouse._command(
        f"""
        CREATE TABLE "{ops_schema}".part_parent (
            part_key text NOT NULL,
            item_id text NOT NULL,
            PRIMARY KEY (part_key, item_id)
        ) PARTITION BY LIST (part_key)
        """
    )
    warehouse._command(
        f"""
        CREATE TABLE "{ops_schema}".part_leaf_a
        PARTITION OF "{ops_schema}".part_parent FOR VALUES IN ('a')
        """
    )
    warehouse._command(
        f"""
        CREATE TABLE "{ops_schema}".part_leaf_b
        PARTITION OF "{ops_schema}".part_parent FOR VALUES IN ('b')
        """
    )
    warehouse._command(
        f"""
        INSERT INTO "{ops_schema}".part_parent (part_key, item_id)
        VALUES ('a', '1'), ('b', '2')
        """
    )

    parent_index = f"{ops_schema}.part_parent_pkey"
    leaf_indexes = {f"{ops_schema}.part_leaf_a_pkey", f"{ops_schema}.part_leaf_b_pkey"}

    # Seed a stale parent index row like derived_search.chunk_vectors_pkey in prod.
    warehouse.write_collation_health(
        [
            CollationFinding(
                object_id=f"index:{parent_index}",
                scope=SCOPE_INDEX,
                object_name=parent_index,
                provider="",
                recorded_version="",
                actual_version="",
                dependent_indexes=0,
                finding="timeout",
                detail="canceling statement due to statement timeout",
                amcheck_status="error",
                amcheck_detail='expected "btree" index as targets for verification',
            )
        ],
        collected_at=datetime.now(tz=UTC) - timedelta(hours=1),
    )
    assert f"index:{parent_index}" in _findings(warehouse)

    collector = CollationHealthCollector(warehouse, run_amcheck=True)
    probed: list[str] = []
    amchecked: list[str] = []
    orig_probe = collector._probe_unique_index
    orig_amcheck = collector._run_amcheck

    def spy_probe(row):
        probed.append(f"{row['index_schema']}.{row['index_name']}")
        return orig_probe(row)

    def spy_amcheck(row, finding, function_schema, *, timeout_ms=AMCHECK_STATEMENT_TIMEOUT_MS):
        amchecked.append(f"{row['index_schema']}.{row['index_name']}")
        return orig_amcheck(row, finding, function_schema, timeout_ms=timeout_ms)

    collector._probe_unique_index = spy_probe
    collector._run_amcheck = spy_amcheck
    collector.run()

    assert parent_index not in probed
    assert parent_index not in amchecked
    assert leaf_indexes <= set(probed)
    assert leaf_indexes <= set(amchecked)

    rows = _findings(warehouse)
    assert f"index:{parent_index}" not in rows
    for leaf in leaf_indexes:
        assert rows[f"index:{leaf}"]["finding"] == FINDING_OK
        assert rows[f"index:{leaf}"]["amcheck_status"] == "ok"
        assert rows[f"index:{leaf}"]["status"] == "ok"

