"""The pipeline health views: what ``marts_ops`` says about each source, mart and search.

``PostgresWarehouse`` (``postgres.py``) inherits ``PipelineHealthViews``, so the
methods here are its own and ``ensure_pipeline_health_tables`` there still decides
when each runs: it creates the snapshot tables these views read, then the views.
A method belongs here when all it does is publish a health view. One that also
creates tables or decides whether a view can be built stays with the ensure paths.

This module never imports ``postgres.py``, not even for a type: that would be a
cycle. ``tests/test_pipeline_health_views.py`` checks it.
"""

from __future__ import annotations

from collections.abc import Callable

from personal_data_warehouse.agent_email_audit import CHANNEL as AGENT_EMAIL_AUDIT_CHANNEL
from personal_data_warehouse.search_benchmark_runner import (
    LATENCY_P50_TARGET_MS,
    LATENCY_P90_TARGET_MS,
    MRR_FLOOR,
    SATURATION_CPU_SOME_AVG10,
    SATURATION_IO_FULL_AVG10,
)
from personal_data_warehouse.answer_benchmark import (
    CORRECT_FAILING_FLOOR as ANSWER_CORRECT_FAILING_FLOOR,
    CORRECT_TARGET as ANSWER_CORRECT_TARGET,
    MEDIAN_SECONDS_TARGET as ANSWER_MEDIAN_SECONDS_TARGET,
    PDW_CALLS_TARGET as ANSWER_PDW_CALLS_TARGET,
    STALE_DAYS as ANSWER_STALE_DAYS,
)
from personal_data_warehouse.agent_usage import (
    NO_SEARCH_REASONS,
    PRIORITY_FILTER_TARGET,
    RIGHT_START_TARGET,
    SEARCH_FIRST_TARGET,
    SQL_ERROR_SESSION_CEILING,
    AGENT_TOP_FAILURES,
)
from personal_data_warehouse.screen_self_audit import (
    SCREEN_SELF_AUDIT_FAILING_COVERAGE,
    SCREEN_SELF_AUDIT_HISTORY_DAYS,
    SCREEN_SELF_AUDIT_MIN_COVERAGE,
    SCREEN_SELF_AUDIT_MIN_EVENTS,
    SCREEN_SELF_AUDIT_MIN_FOLLOW_THROUGH,
    SCREEN_SELF_AUDIT_MIN_FRAMES,
    SCREEN_SELF_AUDIT_STALE_SECONDS,
)
from personal_data_warehouse.pipeline_health import (
    COLLATION_SNAPSHOT_STALE_SECONDS,
    COLLECTOR_STALE_SECONDS,
    DETECTOR_HEALTHY_STATUSES,
    PGBACKREST_SNAPSHOT_STALE_SECONDS,
    PGBACKREST_RESTORE_DRILL_STALE_SECONDS,
    WAL_READY_ATTENTION,
    WAL_READY_FAILING,
    LATE_MULTIPLIER,
    STALE_MULTIPLIER,
    TABLE_PIPELINES,
    pipeline,
)
from personal_data_warehouse.timeline import (
    TIMELINE_ADAPTERS,
)
from personal_data_warehouse.relations import _literal

#: Live-segment share of a BM25 index file below which `marts_ops.search_health`
#: reads `attention`. pg_textsearch spills and merges park displaced pages
#: for deferred reclaim and never truncate: a day after the 2026-09-19 plain
#: REINDEX (6.36 GB) the global index was 13.4 GB on disk with 6.4 GB live,
#: and every prewarm read all 13.4 GB. A plain REINDEX is the repair; a
#: 2x file is the shape to catch.
BM25_INDEX_BLOAT_LIVE_FLOOR = 0.6

#: Shared-buffer residency of the search index set below which
#: `marts_ops.search_health` reads `attention` for `cache_residency` (and the
#: cold-cache guard re-warms). The good-latency days 2026-11-05..07 (real
#: p90 3.4 s) read 0.21-0.51; from 2026-11-08, with p90 6-22 s, 0.05-0.20.
#: Until 2026-11-23 only exactly 0 read attention, so the gauge said ok at 9.9%.
SEARCH_CACHE_RESIDENCY_FLOOR = 0.20
#: The same for `timeline_heap_residency`, the whole timeline heap's share.
#: The attention-tier rows the warm loads sit on ~14% of its pages, so a warm
#: heap reads 15-20% (16.5% right after the 2026-11-12 warm); 5.0% was the
#: cold reading behind 2.6-3.8 s scoped searches on 2026-11-11. Below 10% most
#: attention pages are on disk. The gauge has existed since 2026-11-11, so the
#: 11-05..07 window has no reading of it.
TIMELINE_HEAP_RESIDENCY_FLOOR = 0.10

# marts_ops.search_health reports `late` once the oldest timeline row the chunk
# builder has not reached has waited this long. The builder runs every five
# minutes and converges in one run when the timeline is quiet, so an hour of
# waiting means the semantic corpus is materially behind what search_text
# already sees, not merely one tick behind.
SEARCH_HEALTH_LATE_AFTER_MINUTES = 60

#: marts_ops.search_request_latency reads attention when at least this share of
#: a window's hybrid searches went without the literal leg, given enough of
#: them to mean something. Before 2026-12-11 about 5% a day were cut; after the
#: grace was tightened, 30-40% were.
EXACT_CUT_SHARE_ATTENTION = 0.15
EXACT_CUT_MIN_HYBRID_REQUESTS = 20


#: The graded sessions, aggregates apart, that did not search first.
_NO_SEARCH_FIRST = "pdw_sessions - scheduled_sessions - aggregate_first - first_search"
#: Why, one column per reason, in both agent-usage views. NULL on a row last
#: collected before the reasons were counted: its zeroes do not add up to
#: no_search_first, and reading them as "no such session" would be wrong.
_NO_SEARCH_REASON_COLUMNS = ", ".join(
    f"CASE WHEN {' + '.join(NO_SEARCH_REASONS)} = {_NO_SEARCH_FIRST} THEN {name} END AS {name}"
    for name in NO_SEARCH_REASONS
)


def _failed_run_reason_sql(heartbeat: str) -> str:
    """Why the latest uploader run in ``ops.uploader_heartbeats`` row ``heartbeat``
    failed, or NULL when it did not.

    It never quotes the row's own error, which can hold a path, and so a person's
    or a recording's name. That text stays in the pipeline's ``last_error``.
    """
    return f"""CASE WHEN {heartbeat}.status IN ('error', 'failed') THEN 'the last uploader run failed' || CASE
                    WHEN {heartbeat}.error ~* 'permission denied|operation not permitted|full disk access'
                        THEN ': access was refused'
                    WHEN {heartbeat}.error ~* 'no such file or directory|database is not at'
                        THEN ': the source was not found'
                    WHEN {heartbeat}.exit_code = 124 THEN ': it ran past its time limit'
                    ELSE ' (exit code ' || {heartbeat}.exit_code || ')' END END"""


class PipelineHealthViews:
    """The part of ``PostgresWarehouse`` that publishes the pipeline health views."""

    #: What these methods need from the warehouse that inherits them.
    _ensure_view: Callable[..., bool]
    _relation_exists: Callable[[str], bool]

    def _ensure_device_inventory_health_view(self, source: str, view: str, table: str) -> None:
        """One row per device that uploads ``source``: did what it has land?

        The device posts its newest finished recording with every run, and none
        when it has none. A run that failed may have seen nothing, so it is
        judged before its inventory: a refused read is not an empty device. The
        device's own later success clears it; its silence, or another device,
        does not. A stopped uploader whose last run saw no recording is the
        pipeline's run status to report.
        """
        self._ensure_view(
            view,
            f"""
            CREATE OR REPLACE VIEW @{view} AS
            SELECT h.device, NULLIF(h.newest_finished_at, TIMESTAMPTZ '1970-01-01') AS newest_finished_at,
                   b.newest_landed_at,
                   CASE WHEN judged.failed_run IS NOT NULL OR judged.gap IS NOT NULL THEN 'failing' ELSE 'ok' END AS status,
                   NULLIF(concat_ws('; ', judged.failed_run, judged.gap), '') AS status_reason
            FROM @uploader_heartbeats h
            LEFT JOIN LATERAL (
                SELECT max(COALESCE(NULLIF(r.raw_metadata_json::text, '')::jsonb -> 'recording' ->> 'ended_at', (r.recorded_at + make_interval(secs => r.duration_seconds::float8))::text)::timestamptz) AS newest_landed_at
                FROM @{table} r
                WHERE r.device = h.device AND r.is_deleted = 0 AND r.storage_key <> ''
            ) b ON true
            CROSS JOIN LATERAL (
                SELECT {_failed_run_reason_sql("h")} AS failed_run,
                       CASE WHEN h.newest_finished_at = TIMESTAMPTZ '1970-01-01 00:00:00+00' THEN NULL
                            WHEN h.ran_at < now() - interval '30 minutes'
                                THEN 'no run for over 30 minutes on a device that had a recording'
                            WHEN h.newest_finished_at > COALESCE(b.newest_landed_at, TIMESTAMPTZ '1970-01-01')
                             AND h.newest_finished_at < now() - interval '5 minutes'
                                THEN 'the newest recording on the device has not landed'
                       END AS gap
            ) judged
            WHERE h.pipeline = '{source}'
            """,
        )

    def _ensure_pipeline_health_mart_views(self) -> None:
        """Publish pipeline freshness with a status computed at read time.

        Status has to be derived here rather than stored by the collector: a row
        that said 'ok' when it was written still says 'ok' three days after the
        collector stopped running, which is precisely the failure this dashboard
        exists to catch. So the snapshot stores facts (measured timestamps and
        the declared SLA) and these views compare them against ``now()``,
        including how old the snapshot itself is.
        """
        epoch = "'1970-01-01 00:00:00+00'::timestamptz"
        detector_healthy = ", ".join(f"'{status}'" for status in sorted(DETECTOR_HEALTHY_STATUSES))
        # A pipeline's own SLA drives the thresholds, so a 5-minute poller and a
        # monthly upload are judged on their own terms.
        def freshness_status(at: str, expected: str, *, unmonitored: str) -> str:
            return f"""
            CASE
                WHEN {expected} = 0 THEN
                    CASE WHEN {at} IS NULL THEN '{unmonitored}' ELSE 'manual' END
                WHEN {at} IS NULL THEN 'no_data'
                WHEN now() - {at} > make_interval(
                    secs => {expected} * {STALE_MULTIPLIER}) THEN 'stale'
                WHEN now() - {at} > make_interval(
                    secs => {expected} * {LATE_MULTIPLIER}) THEN 'late'
                ELSE 'ok'
            END
            """

        self._ensure_view(
            "marts_pipeline_health",
            f"""
            CREATE OR REPLACE VIEW @marts_pipeline_health AS
            WITH measured AS (
                SELECT
                    pipeline, label, kind, cadence, transport, note,
                    NULLIF(data_basis, '') AS data_basis,
                    expected_data_interval_seconds,
                    expected_run_interval_seconds,
                    expected_event_interval_seconds,
                    freshness_informational,
                    NULLIF(last_write_at, {epoch}) AS last_write_at,
                    NULLIF(newest_event_at, {epoch}) AS newest_event_at,
                    NULLIF(last_run_at, {epoch}) AS last_run_at,
                    event_tables_probed,
                    row_estimate, byte_size,
                    table_count, tables_probed, tables_skipped,
                    state_table, state_rows, state_error_rows, state_attention_rows,
                    NULLIF(last_error, '') AS last_error,
                    NULLIF(last_error_at, {epoch}) AS last_error_at,
                    NULLIF(collected_at, {epoch}) AS collected_at,
                    NULLIF(sla_detector, '') AS sla_detector,
                    NULLIF(sla_detector_status, '') AS sla_detector_status,
                    NULLIF(sla_detector_reason, '') AS sla_detector_reason,
                    NULLIF(sla_exemption, '') AS sla_exemption,
                    freshness_quiet_when_upstream_agrees
                FROM @pipeline_health
            ),
            judged AS (
                SELECT
                    measured.*,
                    {freshness_status(
                        "last_write_at", "expected_data_interval_seconds", unmonitored="no_data"
                    )} AS raw_data_status,
                    {freshness_status(
                        "last_run_at", "expected_run_interval_seconds", unmonitored="unmonitored"
                    )} AS run_status,
                    -- Event freshness: how old the newest REAL-WORLD event is,
                    -- as opposed to how recently a row was written. Collected,
                    -- stored, shipped over the API and rendered on the page
                    -- since this dashboard shipped, and until 2026-08-23 never
                    -- judged -- which is why alice_voice_recordings showed a
                    -- green dot beside an event 118 days old.
                    --
                    -- 'unmeasured' is a distinct answer from 'no_data' on
                    -- purpose. google_drive and attachment_enrichment DO
                    -- declare an event column; it sits on a 376 MiB / 561 MiB
                    -- heap with no index leading with it, so the collector
                    -- skips the max() by design. Reporting that as "nothing has
                    -- ever arrived" would be a louder and different claim than
                    -- the truth, which is "we did not look".
                    CASE
                        WHEN expected_event_interval_seconds = 0 THEN 'unmonitored'
                        WHEN event_tables_probed = 0 THEN 'unmeasured'
                        WHEN newest_event_at IS NULL THEN 'no_data'
                        WHEN now() - newest_event_at > make_interval(
                            secs => expected_event_interval_seconds
                                    * {STALE_MULTIPLIER}) THEN 'stale'
                        WHEN now() - newest_event_at > make_interval(
                            secs => expected_event_interval_seconds
                                    * {LATE_MULTIPLIER}) THEN 'late'
                        ELSE 'ok'
                    END AS raw_event_status
                FROM measured
            ),
            agreed AS (
                -- A contact book goes quiet because nobody edited a contact.
                -- Its own C11 detector can tell that from a broken sync: the
                -- source's newest item has landed (detector healthy) and the
                -- run heartbeat is current. Anything else -- a missed change,
                -- a blind detector, a stopped run -- is not quiet. A detector
                -- that sees a missed change colours status itself
                -- (upstream_verdict), because the last landed edit can be
                -- recent while a newer one is missing.
                SELECT
                    judged.*,
                    (freshness_informational = 1
                     OR (freshness_quiet_when_upstream_agrees = 1
                         AND run_status = 'ok'
                         AND sla_detector_status IN ({detector_healthy})))
                        AS freshness_quiet_allowed,
                    CASE WHEN freshness_quiet_when_upstream_agrees = 1
                          AND sla_detector_status IN ('failing', 'error') THEN 'failing'
                         WHEN freshness_quiet_when_upstream_agrees = 1
                          AND sla_detector_status IN ('stale', 'late') THEN sla_detector_status
                    END AS upstream_verdict
                FROM judged
            ),
            classified AS (
                -- A usage-driven source (pi, muse_code, argon, Alice) goes quiet
                -- because Zach is not using it, so past its interval its data
                -- and event age read 'quiet', observed but never escalating;
                -- its run heartbeat alone colours status. data=None would
                -- have read 'manual' instead, which claims no cadence at all.
                -- A contact book reads 'quiet' the same way, but only while
                -- its detector agrees (freshness_quiet_allowed above).
                SELECT
                    agreed.*,
                    CASE WHEN freshness_quiet_allowed
                          AND raw_data_status IN ('late', 'stale') THEN 'quiet'
                         ELSE raw_data_status END AS data_status,
                    CASE WHEN freshness_quiet_allowed
                          AND raw_event_status IN ('late', 'stale') THEN 'quiet'
                         ELSE raw_event_status END AS event_status
                FROM agreed
            )
            SELECT
                pipeline,
                label,
                kind,
                cadence,
                transport,
                CASE
                    -- A snapshot this old is evidence about the collector, not
                    -- about the pipelines it describes.
                    WHEN collected_at IS NULL
                      OR now() - collected_at > make_interval(
                            secs => {COLLECTOR_STALE_SECONDS}) THEN 'unknown'
                    -- An errored scope is `failing` only when it is at least
                    -- one percent of the state table's scopes. On a one-row
                    -- table (gmail, a transcription run) or a four-row one
                    -- (whoop) that is still the very first error; on Slack's
                    -- ~24k conversation rows one channel answering
                    -- `fatal_error` forever is `attention`, not a red
                    -- pipeline with eleven red marts behind it (2026-09-19).
                    WHEN state_error_rows > 0
                     AND state_error_rows * 100 >= state_rows THEN 'failing'
                    WHEN upstream_verdict = 'failing' THEN 'failing'
                    WHEN state_error_rows > 0 OR state_attention_rows > 0 THEN 'attention'
                    -- Event lateness escalates exactly like write lateness.
                    -- Only 'late'/'stale' escalate: 'unmonitored', 'unmeasured'
                    -- and 'no_data' are statements about the measurement, and
                    -- a measurement gap must never colour a pipeline red.
                    WHEN 'stale' IN (data_status, run_status, event_status, upstream_verdict) THEN 'stale'
                    WHEN 'late' IN (data_status, run_status, event_status, upstream_verdict) THEN 'late'
                    WHEN data_status = 'no_data'
                     AND run_status IN ('no_data', 'unmonitored') THEN 'no_data'
                    WHEN data_status = 'manual' THEN 'manual'
                    ELSE 'ok'
                END AS status,
                data_status,
                run_status,
                event_status,
                last_write_at,
                newest_event_at,
                last_run_at,
                (EXTRACT(EPOCH FROM now() - last_write_at))::bigint AS data_age_seconds,
                (EXTRACT(EPOCH FROM now() - last_run_at))::bigint AS run_age_seconds,
                (EXTRACT(EPOCH FROM now() - newest_event_at))::bigint AS event_age_seconds,
                expected_data_interval_seconds,
                expected_run_interval_seconds,
                expected_event_interval_seconds,
                event_tables_probed,
                data_basis,
                row_estimate,
                byte_size,
                table_count,
                tables_probed,
                tables_skipped,
                state_table,
                state_rows,
                state_error_rows,
                state_attention_rows,
                last_error,
                last_error_at,
                collected_at,
                (EXTRACT(EPOCH FROM now() - collected_at))::bigint AS snapshot_age_seconds,
                note,
                -- C11, appended so CREATE OR REPLACE keeps the old columns.
                sla_detector,
                -- A detector status older than the snapshot guard is a claim
                -- about the collector, exactly like status above.
                CASE
                    WHEN sla_detector IS NULL THEN NULL
                    WHEN collected_at IS NULL
                      OR now() - collected_at > make_interval(
                            secs => {COLLECTOR_STALE_SECONDS}) THEN 'unknown'
                    ELSE sla_detector_status
                END AS sla_detector_status,
                sla_exemption,
                -- Which rows decided it, and which laptop it was judged without.
                CASE WHEN now() - collected_at <= make_interval(secs => {COLLECTOR_STALE_SECONDS})
                    THEN sla_detector_reason END AS sla_detector_reason
            FROM classified
            """,
        )
        self._ensure_view(
            "marts_pipeline_table_freshness",
            f"""
            CREATE OR REPLACE VIEW @marts_pipeline_table_freshness AS
            SELECT
                table_id,
                pipeline,
                role,
                layer,
                table_schema,
                table_name,
                written_at_column,
                event_at_column,
                NULLIF(last_write_at, {epoch}) AS last_write_at,
                NULLIF(newest_event_at, {epoch}) AS newest_event_at,
                (EXTRACT(EPOCH FROM now() - NULLIF(last_write_at, {epoch})))::bigint
                    AS data_age_seconds,
                row_estimate,
                byte_size,
                probe_status,
                NULLIF(probe_detail, '') AS probe_detail,
                probe_ms,
                NULLIF(collected_at, {epoch}) AS collected_at,
                note
            FROM @pipeline_table_freshness
            """,
        )

        # Level 2 of the health contract: the marts_* read interface itself.
        # Thirty-three views -- the relations every agent is told to start from
        # -- had zero coverage until 2026-08-23: `SELECT layer, count(*) FROM
        # marts_ops.table_freshness GROUP BY 1` returned base/derived/ops/
        # private/timeline and no marts row at all.
        #
        # It is worth being explicit about why they were not simply added to
        # TABLE_PIPELINES: a VIEW HAS NO STAMPED COLUMN TO TAKE A max() OF and
        # no relpages for the cheapness guard to consult, so the existing
        # table-probe mechanism genuinely cannot be pointed at one. What IS
        # cheap and true about a view is measured instead -- input freshness,
        # a bounded non-empty probe, and definition drift -- and the status
        # below is derived from those at read time.
        self._ensure_view(
            "marts_mart_view_health",
            f"""
            CREATE OR REPLACE VIEW @marts_mart_view_health AS
            WITH measured AS (
                SELECT
                    view_id, domain, view_schema, view_name,
                    input_tables, input_pipelines, input_count,
                    NULLIF(stalest_pipeline, '') AS stalest_pipeline,
                    NULLIF(stalest_pipeline_at, {epoch}) AS stalest_pipeline_at,
                    stalest_pipeline_expected_seconds,
                    inputs_unmeasured, has_rows,
                    definition_sha256,
                    NULLIF(first_seen_at, {epoch}) AS first_seen_at,
                    probe_status,
                    NULLIF(probe_detail, '') AS probe_detail,
                    probe_ms,
                    NULLIF(note, '') AS note,
                    NULLIF(collected_at, {epoch}) AS collected_at
                FROM @mart_view_health
            ),
            classified AS (
                SELECT
                    measured.*,
                    input_health.*
                FROM measured
                CROSS JOIN LATERAL (
                    -- Reuse the level-1 verdict for every DECLARED input. That
                    -- keeps the per-pipeline freshness tradeoff in
                    -- _roll_up_inputs / marts_ops.pipeline_health while also
                    -- carrying declared state failures and attention through
                    -- to the mart. A fresh write from one Plaid Item, for
                    -- example, must not hide another Item's action_required
                    -- state from every Plaid-backed mart.
                    SELECT CASE
                        WHEN cardinality(measured.input_pipelines) = 0 THEN 'unmeasured'
                        WHEN bool_or(upstream.status = 'failing') THEN 'failing'
                        WHEN bool_or(upstream.status = 'attention') THEN 'attention'
                        WHEN bool_or(upstream.status = 'stale') THEN 'stale'
                        WHEN bool_or(upstream.status = 'late') THEN 'late'
                        -- A declared dependency with no level-1 row is a gap
                        -- in the health snapshot, not evidence that the input
                        -- is healthy. Unknown level-1 rows mean the same thing.
                        WHEN count(upstream.pipeline)
                             < cardinality(measured.input_pipelines)
                          OR bool_or(upstream.status = 'unknown') THEN 'unknown'
                        -- no_data and manual are not failures. Preserve the
                        -- existing per-pipeline roll-up tradeoff: one healthy
                        -- input keeps a multi-source mart current even when a
                        -- quiet input has never emitted data. Unlike a declared
                        -- failure/attention state, silence must not override a
                        -- fresh successful writer.
                        WHEN bool_or(upstream.status = 'ok') THEN 'ok'
                        WHEN bool_or(upstream.status = 'manual') THEN 'manual'
                        WHEN bool_or(upstream.status = 'no_data') THEN 'no_data'
                        ELSE 'unknown'
                    END AS input_status,
                    -- Which declared inputs carry each non-ok verdict, so the
                    -- row can name the one that coloured it (cause_pipelines).
                    coalesce(array_agg(declared_input.pipeline ORDER BY declared_input.pipeline)
                        FILTER (WHERE upstream.status = 'failing'), '{{}}') AS failing_inputs,
                    coalesce(array_agg(declared_input.pipeline ORDER BY declared_input.pipeline)
                        FILTER (WHERE upstream.status = 'attention'), '{{}}') AS attention_inputs,
                    coalesce(array_agg(declared_input.pipeline ORDER BY declared_input.pipeline)
                        FILTER (WHERE upstream.status = 'stale'), '{{}}') AS stale_inputs,
                    coalesce(array_agg(declared_input.pipeline ORDER BY declared_input.pipeline)
                        FILTER (WHERE upstream.status = 'late'), '{{}}') AS late_inputs,
                    coalesce(array_agg(declared_input.pipeline ORDER BY declared_input.pipeline)
                        FILTER (WHERE upstream.pipeline IS NULL
                                   OR upstream.status = 'unknown'), '{{}}') AS unknown_inputs
                    FROM unnest(measured.input_pipelines)
                        AS declared_input(pipeline)
                    LEFT JOIN @marts_pipeline_health AS upstream
                      ON upstream.pipeline = declared_input.pipeline
                ) AS input_health
            )
            SELECT
                view_id,
                domain,
                view_schema,
                view_name,
                CASE
                    -- Same self-distrust as marts_ops.pipeline_health: a
                    -- snapshot this old is evidence about the collector, not
                    -- about the views it describes.
                    WHEN collected_at IS NULL
                      OR now() - collected_at > make_interval(
                            secs => {COLLECTOR_STALE_SECONDS}) THEN 'unknown'
                    WHEN probe_status IN ('error', 'missing') THEN 'failing'
                    WHEN input_status = 'failing' THEN 'failing'
                    WHEN probe_status = 'timeout' THEN 'attention'
                    WHEN input_status = 'attention' THEN 'attention'
                    WHEN input_status = 'stale' THEN 'stale'
                    WHEN input_status = 'late' THEN 'late'
                    WHEN input_status = 'unknown' THEN 'unknown'
                    WHEN probe_status = 'empty' THEN 'no_data'
                    WHEN input_status = 'no_data' THEN 'no_data'
                    WHEN input_status = 'manual' THEN 'manual'
                    ELSE 'ok'
                END AS status,
                input_status,
                probe_status,
                probe_detail,
                probe_ms,
                has_rows,
                input_tables,
                input_pipelines,
                input_count,
                inputs_unmeasured,
                stalest_pipeline,
                stalest_pipeline_at,
                (EXTRACT(EPOCH FROM now() - stalest_pipeline_at))::bigint
                    AS stalest_pipeline_age_seconds,
                stalest_pipeline_expected_seconds,
                definition_sha256,
                first_seen_at,
                -- How long the current definition has stood. A redefinition
                -- that silently drops a source table changes nothing
                -- measurable about the rows, so the definition is what is
                -- watched; a recent first_seen_at next to a surprising
                -- input_tables list is the shape to look for.
                (EXTRACT(EPOCH FROM now() - first_seen_at))::bigint
                    AS definition_age_seconds,
                collected_at,
                (EXTRACT(EPOCH FROM now() - collected_at))::bigint AS snapshot_age_seconds,
                note,
                -- The inputs responsible for input_status. stalest_pipeline is
                -- the OLDEST input relative to its SLA and says nothing about
                -- the verdict: on 2026-09-30 it named `pi` (ok) beside two
                -- agent-session marts reading attention because of chatgpt.
                CASE input_status
                    WHEN 'failing' THEN failing_inputs
                    WHEN 'attention' THEN attention_inputs
                    WHEN 'stale' THEN stale_inputs
                    WHEN 'late' THEN late_inputs
                    WHEN 'unknown' THEN unknown_inputs
                    ELSE '{{}}'::text[]
                END AS cause_pipelines
            FROM classified
            """,
        )

        # Backups. The one health question with no collector, because the
        # Dagster collector cannot shell out to pgbackrest from another
        # container -- so the backup loop writes this row itself. Two states are
        # reported separately on purpose: whether a RESTORABLE BACKUP EXISTS and
        # whether WAL is still shipping. On 2026-08-25 the second was perfect
        # and the first was `error (no valid backups)` for a day, and you
        # cannot restore from WAL alone.
        self._ensure_view(
            "marts_pgbackrest_health",
            f"""
            CREATE OR REPLACE VIEW @marts_pgbackrest_health AS
            WITH measured AS (
                SELECT
                    stanza,
                    NULLIF(repo_status, '') AS repo_status,
                    NULLIF(repo_message, '') AS repo_message,
                    NULLIF(last_full_at, '1970-01-01 00:00:00+00'::timestamptz) AS last_full_at,
                    NULLIF(last_diff_at, '1970-01-01 00:00:00+00'::timestamptz) AS last_diff_at,
                    NULLIF(last_incr_at, '1970-01-01 00:00:00+00'::timestamptz) AS last_incr_at,
                    NULLIF(last_backup_label, '') AS last_backup_label,
                    NULLIF(last_backup_type, '') AS last_backup_type,
                    backup_count,
                    repo_bytes,
                    NULLIF(wal_min, '') AS wal_min,
                    NULLIF(wal_max, '') AS wal_max,
                    wal_ready_count,
                    archived_count,
                    failed_count,
                    NULLIF(last_archived_at, '1970-01-01 00:00:00+00'::timestamptz) AS last_archived_at,
                    NULLIF(last_attempt_at, '1970-01-01 00:00:00+00'::timestamptz) AS last_attempt_at,
                    NULLIF(last_attempt_type, '') AS last_attempt_type,
                    last_attempt_ok,
                    NULLIF(last_error, '') AS last_error,
                    NULLIF(collected_at, '1970-01-01 00:00:00+00'::timestamptz) AS collected_at,
                    NULLIF(last_restore_verified_at, '1970-01-01 00:00:00+00'::timestamptz)
                        AS last_restore_verified_at,
                    NULLIF(last_restore_label, '') AS last_restore_label,
                    last_restore_rows,
                    NULLIF(last_restore_note, '') AS last_restore_note,
                    NULLIF(last_expire_at, '1970-01-01 00:00:00+00'::timestamptz) AS last_expire_at,
                    last_expire_ok,
                    NULLIF(last_expire_error, '') AS last_expire_error,
                    last_backup_error,
                    error_backup_count,
                    NULLIF(last_clean_backup_label, '') AS last_clean_backup_label,
                    NULLIF(last_clean_backup_at, '1970-01-01 00:00:00+00'::timestamptz)
                        AS last_clean_backup_at
                FROM @pgbackrest_health
            )
            SELECT
                stanza,
                CASE
                    -- Snapshot too old to speak for the present. Store facts,
                    -- derive status -- the same rule the rest of marts_ops uses.
                    WHEN collected_at IS NULL
                      OR collected_at < now() - interval '{PGBACKREST_SNAPSHOT_STALE_SECONDS} seconds'
                        THEN 'unknown'
                    -- No restorable backup at all. This is the state that was
                    -- invisible, and it outranks every other signal.
                    WHEN backup_count = 0 OR last_full_at IS NULL THEN 'failing'
                    WHEN repo_status IS DISTINCT FROM 'ok' THEN 'failing'
                    -- Archiving is losing to WAL generation. pg_wal grows
                    -- without bound and no new backup can complete, because
                    -- `backup stop` waits on the WAL beneath it. This is the
                    -- signal that was missing on 2026-08-26, when the queue
                    -- reached 5,910 segments while archived_count kept rising
                    -- and every other field read healthy.
                    WHEN wal_ready_count >= {WAL_READY_FAILING} THEN 'failing'
                    -- Every retained backup copied corrupt pages: none
                    -- restores clean, which is no restorable backup at all.
                    WHEN last_backup_error = 1 AND last_clean_backup_at IS NULL THEN 'failing'
                    WHEN wal_ready_count >= {WAL_READY_ATTENTION} THEN 'attention'
                    -- The newest backup met corrupt pages (pgBackRest's
                    -- "error(s) detected during backup", exit 0 regardless):
                    -- restoring it restores the corruption. An older clean one
                    -- still stands, named in last_clean_backup_label.
                    WHEN last_backup_error = 1 THEN 'attention'
                    -- WAL archiving broken: the backup is a floor, not a
                    -- recovery point, until shipping resumes. Judged against
                    -- collected_at, NOT now(): last_archived_at is a fact
                    -- captured when the loop reported, and the loop reports
                    -- every six hours, so measuring it against now() means the
                    -- row necessarily ages past any threshold shorter than the
                    -- reporting interval and the view sits at 'attention'
                    -- forever. Observed 2026-08-27 with archiving perfectly
                    -- healthy -- WAL had shipped one second before collection.
                    -- Whether the snapshot is too old to believe at all is a
                    -- separate question, already answered above.
                    WHEN last_archived_at IS NULL
                      OR last_archived_at < collected_at - interval '1 hour' THEN 'attention'
                    WHEN last_full_at < now() - interval '14 days' THEN 'stale'
                    WHEN last_full_at < now() - interval '8 days' THEN 'late'
                    -- The loop is failing while an older good backup still
                    -- stands: not an outage yet, but the clock is running.
                    WHEN last_attempt_ok = 0 THEN 'attention'
                    -- Retention failing: every backup is valid, but the
                    -- repository grows without bound and the policy is not
                    -- what is on disk -- 2.3 TiB and ~8 days of history on
                    -- 2026-09-28 behind a 4-full policy, with this row ok.
                    WHEN last_expire_at IS NOT NULL AND last_expire_ok = 0 THEN 'attention'
                    -- A backup nobody has restored is a hypothesis. The drill
                    -- is recorded here by hand (pgbackrest_restore_drill), so
                    -- an old or missing record is the row saying "unverified",
                    -- not a fact about the repository -- attention, never
                    -- failing, and only after every fact about the backups
                    -- themselves has been judged.
                    WHEN last_restore_verified_at IS NULL
                      OR last_restore_verified_at
                         < now() - interval '{PGBACKREST_RESTORE_DRILL_STALE_SECONDS} seconds'
                        THEN 'attention'
                    ELSE 'ok'
                END AS status,
                CASE
                    WHEN last_restore_verified_at IS NULL THEN 'never'
                    WHEN last_restore_verified_at
                         < now() - interval '{PGBACKREST_RESTORE_DRILL_STALE_SECONDS} seconds'
                        THEN 'stale'
                    ELSE 'ok'
                END AS restore_status,
                last_restore_verified_at,
                last_restore_label,
                last_restore_rows,
                last_restore_note,
                EXTRACT(EPOCH FROM now() - last_restore_verified_at)::bigint AS restore_age_seconds,
                repo_status,
                repo_message,
                last_full_at,
                last_diff_at,
                last_incr_at,
                last_backup_label,
                last_backup_type,
                backup_count,
                repo_bytes,
                wal_min,
                wal_max,
                wal_ready_count,
                archived_count,
                failed_count,
                last_archived_at,
                last_attempt_at,
                last_attempt_type,
                last_attempt_ok,
                last_error,
                collected_at,
                EXTRACT(EPOCH FROM now() - last_full_at)::bigint AS full_age_seconds,
                EXTRACT(EPOCH FROM now() - collected_at)::bigint AS snapshot_age_seconds,
                CASE
                    WHEN last_expire_at IS NULL THEN 'unknown'
                    WHEN last_expire_ok = 0 THEN 'failing'
                    ELSE 'ok'
                END AS expire_status,
                last_expire_at,
                last_expire_error,
                CASE
                    WHEN last_backup_error = 1 AND last_clean_backup_at IS NULL THEN 'no_clean_backup'
                    WHEN last_backup_error = 1 THEN 'errors_detected'
                    -- A loop that predates these columns reports neither.
                    WHEN last_clean_backup_label IS NULL THEN 'unmeasured'
                    ELSE 'ok'
                END AS integrity_status,
                error_backup_count,
                last_clean_backup_label,
                last_clean_backup_at
            FROM measured
            """,
        )

        # Collation drift: the check Postgres cannot do for this database.
        # datcollversion is NULL while the live library reports a version, and
        # REFRESH COLLATION VERSION refuses to create a baseline from NULL, so
        # there will never be a mismatch warning here. Note the finding is
        # written as an explicit NULL test in collation_health.py rather than
        # `recorded <> actual`, which evaluates to NULL and reports CLEAN.
        self._ensure_view(
            "marts_collation_health",
            f"""
            CREATE OR REPLACE VIEW @marts_collation_health AS
            WITH measured AS (
                SELECT
                    object_id, scope, object_name,
                    NULLIF(provider, '') AS provider,
                    NULLIF(recorded_version, '') AS recorded_version,
                    NULLIF(actual_version, '') AS actual_version,
                    dependent_indexes, finding,
                    NULLIF(detail, '') AS detail,
                    NULLIF(table_name, '') AS table_name,
                    is_unique, is_partial,
                    NULLIF(predicate, '') AS predicate,
                    key_columns,
                    heap_rows, distinct_keys, excess_rows, probe_ms,
                    amcheck_status, NULLIF(amcheck_detail, '') AS amcheck_detail,
                    amcheck_ms, NULLIF(amcheck_at, {epoch}) AS amcheck_at,
                    NULLIF(collected_at, {epoch}) AS collected_at
                FROM @collation_health
            )
            SELECT
                object_id,
                scope,
                object_name,
                CASE
                    -- Judged against the COLLATION collector's own cadence, not
                    -- the ten-minutely freshness collector's. That asset runs
                    -- daily at 09:41 because it costs a bounded sequential scan
                    -- of every unique index's heap; measuring it against
                    -- COLLECTOR_STALE_SECONDS (1 hour) made every one of its
                    -- 252 rows read `unknown` for ~96% of each day -- the level
                    -- was structurally dark rather than clean, and a real
                    -- finding would have been indistinguishable from the
                    -- permanent state.
                    WHEN collected_at IS NULL
                      OR now() - collected_at > make_interval(
                            secs => {COLLATION_SNAPSHOT_STALE_SECONDS}) THEN 'unknown'
                    -- Duplicate rows under a UNIQUE index are the loudest
                    -- evidence: a working ON CONFLICT cannot produce them.
                    -- A page failed checksum verification recently: the
                    -- database itself is corrupt (2026-10-03, 9,125 failures
                    -- behind an all-green dashboard).
                    WHEN finding = 'checksum_failures' THEN 'failing'
                    WHEN finding = 'checksums_disabled' THEN 'attention'
                    WHEN finding = 'connections_saturated' THEN 'attention'
                    -- 'heap' is verify_heapam's verdict: a page damaged in
                    -- memory and then written carries a VALID checksum
                    -- (2026-10-05), so only a structural check can see it.
                    WHEN scope IN ('index', 'heap') AND amcheck_status = 'failed' THEN 'failing'
                    WHEN finding = 'duplicate_keys' THEN 'failing'
                    -- A recorded baseline that no longer matches the library.
                    WHEN finding = 'version_changed' THEN 'failing'
                    -- No baseline at all IS the finding, not a neutral state:
                    -- it means this database can never warn about the next
                    -- drift either, and text index ordering is unverified.
                    WHEN finding = 'no_baseline' THEN 'attention'
                    WHEN finding = 'unknown_actual' THEN 'attention'
                    WHEN scope IN ('index', 'heap')
                      AND amcheck_status IN ('timeout', 'error') THEN 'attention'
                    -- `unavailable` describes the EXTENSION, not the index. It
                    -- is only a finding while amcheck is genuinely missing;
                    -- once the extension exists a row still carrying it is a
                    -- verdict recorded before the extension did -- a
                    -- measurement gap, read `unmeasured` like `never_checked`.
                    -- The view asks pg_extension itself rather than trusting
                    -- the snapshot, because on 2026-08-27 production held 98
                    -- such rows as `attention` beside 48 rows the same
                    -- collector had just amchecked `ok`.
                    WHEN scope IN ('index', 'heap') AND amcheck_status = 'unavailable'
                      AND NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'amcheck')
                      THEN 'attention'
                    WHEN scope IN ('index', 'heap')
                      AND amcheck_status IN ('pending', 'never_checked', 'unavailable')
                      THEN 'unmeasured'
                    WHEN scope IN ('index', 'heap') AND amcheck_at IS NOT NULL
                      AND now() - amcheck_at > interval '14 days' THEN 'attention'
                    WHEN finding IN ('timeout', 'error') THEN 'attention'
                    WHEN finding IN ('skipped_expression', 'skipped_large')
                      AND amcheck_status <> 'ok' THEN 'unmeasured'
                    ELSE 'ok'
                END AS status,
                finding,
                detail,
                provider,
                recorded_version,
                actual_version,
                dependent_indexes,
                table_name,
                is_unique,
                is_partial,
                predicate,
                key_columns,
                heap_rows,
                distinct_keys,
                excess_rows,
                probe_ms,
                amcheck_status,
                amcheck_detail,
                amcheck_ms,
                amcheck_at,
                collected_at,
                (EXTRACT(EPOCH FROM now() - collected_at))::bigint AS snapshot_age_seconds
            FROM measured
            """,
        )

        # Search convergence cannot be inferred from max(built_at): a chunk
        # worker or embedder can keep writing recent rows while a backlog grows.
        # `seq_lag` is the backlog in timeline rows; `oldest_pending_at` is when
        # the oldest unprocessed timeline row was written, which is the honest
        # lateness (a re-walk emits millions of rows and the chunker converges
        # at ~70k a run, so a seq threshold would mean nothing).
        self._ensure_view(
            "marts_search_health",
            f"""
            CREATE OR REPLACE VIEW @marts_search_health AS
            WITH measured AS (
                SELECT component, NULLIF(model, '') AS model,
                       configured, pgvector_available,
                       timeline_max_seq, chunk_cursor_seq, caught_up,
                       processed_rows,
                       CASE WHEN pending_count < 0 THEN NULL ELSE pending_count END AS pending_count,
                       resident_bytes, total_bytes, resident_fraction,
                       NULLIF(oldest_pending_at, {epoch}) AS oldest_pending_at,
                       NULLIF(last_success_at, {epoch}) AS last_success_at,
                       NULLIF(last_run_at, {epoch}) AS last_run_at,
                       NULLIF(last_error, '') AS last_error,
                       NULLIF(updated_at, {epoch}) AS updated_at
                FROM @search_health
            )
            SELECT component,
                   CASE
                     WHEN updated_at IS NULL OR now() - updated_at >
                       CASE WHEN component = 'cache_residency' THEN interval '10 days'
                            ELSE interval '30 minutes' END THEN 'unknown'
                     WHEN configured = 0 OR pgvector_available = 0 THEN 'failing'
                     WHEN last_error IS NOT NULL THEN 'failing'
                     -- A cold working set is the usual cause of a slow search
                     -- (C6), so the gauge reads attention below the floor the
                     -- good-latency days held, not only at zero.
                     WHEN component = 'cache_residency'
                      AND resident_fraction < {SEARCH_CACHE_RESIDENCY_FLOOR} THEN 'attention'
                     WHEN component = 'timeline_heap_residency'
                      AND resident_fraction < {TIMELINE_HEAP_RESIDENCY_FLOOR} THEN 'attention'
                     -- bm25_index_bloat: resident_bytes is the LIVE segment size and
                     -- total_bytes the on-disk file; below the floor the file is mostly
                     -- displaced pages every warm still reads (13.4 GB for 6.4 GB live, 2026-09-20).
                     WHEN component = 'bm25_index_bloat'
                      AND resident_fraction < {BM25_INDEX_BLOAT_LIVE_FLOOR} THEN 'attention'
                     WHEN caught_up = 0
                      AND oldest_pending_at < now() - interval '{SEARCH_HEALTH_LATE_AFTER_MINUTES} minutes'
                       THEN 'late'
                     WHEN caught_up = 0 THEN 'backfilling'
                     ELSE 'ok'
                   END AS status,
                   model, configured, pgvector_available,
                   timeline_max_seq, chunk_cursor_seq,
                   GREATEST(0, timeline_max_seq - chunk_cursor_seq) AS seq_lag,
                   caught_up, processed_rows, pending_count,
                   resident_bytes, total_bytes, resident_fraction, oldest_pending_at,
                   (EXTRACT(EPOCH FROM now() - oldest_pending_at))::bigint AS pending_age_seconds,
                   last_success_at, last_run_at, last_error, updated_at,
                   (EXTRACT(EPOCH FROM now() - updated_at))::bigint AS snapshot_age_seconds
            FROM measured
            """,
        )

        # C2 made visible: the tier mix per source over the last seven days.
        # `unclassified` is a fail-loud sentinel, so a row carrying it is a
        # classification outage, not a sixth tier; `share_7d` is what shows a
        # source's mix quietly collapsing into one tier after an adapter edit.
        self._ensure_view(
            "marts_timeline_priority_mix",
            f"""
            CREATE OR REPLACE VIEW @marts_timeline_priority_mix AS
            WITH measured AS (
                SELECT source, priority, events_7d, events_1d,
                       NULLIF(newest_event_at, {epoch}) AS newest_event_at,
                       NULLIF(collected_at, {epoch}) AS collected_at,
                       sum(events_7d) OVER (PARTITION BY source) AS source_events_7d
                FROM @timeline_priority_mix
            )
            SELECT
                source,
                priority,
                CASE
                    WHEN collected_at IS NULL
                      OR now() - collected_at > make_interval(secs => {COLLECTOR_STALE_SECONDS})
                        THEN 'unknown'
                    WHEN priority = 'unclassified' THEN 'failing'
                    ELSE 'ok'
                END AS status,
                events_7d,
                events_1d,
                CASE WHEN source_events_7d > 0
                     THEN round(events_7d::numeric / source_events_7d, 4) ELSE 0 END AS share_7d,
                source_events_7d,
                newest_event_at,
                collected_at,
                (EXTRACT(EPOCH FROM now() - collected_at))::bigint AS snapshot_age_seconds
            FROM measured
            """,
        )

        # C2 against an independent witness: what the screen timelapse shows Zach
        # doing versus his `self` tier, one row per channel per daily run
        # (screen_self_audit.py). Rates and the verdict are derived here, so a
        # run that stops arriving reads `unknown` rather than yesterday's green.
        # The screen sees only what a frame happened to catch, so its matches say
        # nothing about a chat whose start PDW never read, sends of his included.
        # So the Slack row also counts chats whose first message is overdue to
        # be confirmed.
        # Guarded: this can run before ensure_slack_tables has made the table, or
        # widened an older one right after a deploy; the next ensure adds it.
        slack_starts_overdue = (
            self._slack_history_start_overdue_sql()
            if "history_start_pending_at" in self._present_columns("slack_sync_state")
            else "0::bigint"
        )
        self._ensure_view(
            "marts_screen_self_audit",
            f"""
            CREATE OR REPLACE VIEW @marts_screen_self_audit AS
            WITH runs AS (
                SELECT a.*,
                       a.sent_frames + a.draft_frames AS act_frames,
                       a.sent_frames_matched + a.draft_frames_matched AS act_frames_matched,
                       rank() OVER (ORDER BY a.measured_at DESC) AS run_rank
                FROM @screen_self_audit a
                WHERE a.measured_at >= now() - interval '{SCREEN_SELF_AUDIT_HISTORY_DAYS} days'
            ), rated AS (
                SELECT runs.*,
                       -- sent_recall reads the recall window the run chose (the
                       -- narrowest holding enough send frames); a run from before
                       -- that window existed (recall_window_days = 0) reads its own.
                       CASE WHEN recall_window_days > 0 THEN recall_window_days
                            ELSE EXTRACT(DAY FROM window_end_at - window_start_at)::bigint END
                           AS recall_days,
                       CASE WHEN recall_window_days > 0 THEN recall_sent_frames ELSE sent_frames END
                           AS recall_sent,
                       CASE WHEN recall_window_days > 0 THEN recall_sent_frames_matched
                            ELSE sent_frames_matched END AS recall_matched,
                       CASE WHEN recall_window_days > 0 AND recall_sent_frames > 0
                            THEN round(recall_sent_frames_matched::numeric / recall_sent_frames, 4)
                            WHEN recall_window_days = 0 AND sent_frames > 0
                            THEN round(sent_frames_matched::numeric / sent_frames, 4) END AS sent_recall,
                       CASE WHEN act_frames > 0
                            THEN round(act_frames_matched::numeric / act_frames, 4) END AS follow_through,
                       CASE WHEN self_events > 0
                            THEN round(self_events_with_screen::numeric / self_events, 4) END AS screen_coverage
                FROM runs
            ), slack_starts AS MATERIALIZED (
                SELECT {slack_starts_overdue} AS overdue
            )
            SELECT
                measured_at,
                run_rank = 1 AS is_latest,
                channel,
                CASE
                    WHEN now() - measured_at > make_interval(secs => {SCREEN_SELF_AUDIT_STALE_SECONDS})
                        THEN 'unknown'
                    -- Exact evidence, so one email missing or counted twice fails.
                    WHEN channel = '{AGENT_EMAIL_AUDIT_CHANNEL}' THEN CASE
                        WHEN delivered_emails_in_self < delivered_emails OR delivered_emails_duplicated > 0
                            THEN 'failing'
                        WHEN self_emails_unverified > 0 THEN 'attention'
                        WHEN delivered_emails = 0 THEN 'unknown'
                        ELSE 'ok' END
                    WHEN act_frames = 0 AND self_events = 0 THEN 'unknown'
                    WHEN act_frames >= {SCREEN_SELF_AUDIT_MIN_FRAMES} AND act_frames_matched = 0
                        THEN 'failing'
                    WHEN self_events >= {SCREEN_SELF_AUDIT_MIN_EVENTS}
                     AND self_events_with_screen::numeric / self_events < {SCREEN_SELF_AUDIT_FAILING_COVERAGE}
                        THEN 'failing'
                    WHEN act_frames >= {SCREEN_SELF_AUDIT_MIN_FRAMES}
                     AND act_frames_matched::numeric / act_frames < {SCREEN_SELF_AUDIT_MIN_FOLLOW_THROUGH}
                        THEN 'attention'
                    WHEN self_events >= {SCREEN_SELF_AUDIT_MIN_EVENTS}
                     AND self_events_with_screen::numeric / self_events < {SCREEN_SELF_AUDIT_MIN_COVERAGE}
                        THEN 'attention'
                    WHEN channel = 'slack' AND run_rank = 1 AND slack_starts.overdue > 0 THEN 'attention'
                    ELSE 'ok'
                END AS status,
                sent_recall,
                follow_through,
                screen_coverage,
                sent_frames, sent_frames_matched,
                draft_frames, draft_frames_matched,
                self_events, self_events_with_screen,
                recall_days AS recall_window_days,
                recall_sent AS recall_sent_frames,
                recall_matched AS recall_sent_frames_matched,
                string_to_array(adapters, ',') AS adapters,
                window_start_at, window_end_at,
                (EXTRACT(EPOCH FROM now() - measured_at))::bigint AS run_age_seconds,
                delivered_emails,
                delivered_emails - delivered_emails_in_self AS delivered_emails_missing,
                delivered_emails_duplicated,
                self_emails_unverified,
                CASE WHEN channel = 'slack' AND run_rank = 1 THEN slack_starts.overdue END
                    AS slack_history_starts_overdue
            FROM rated CROSS JOIN slack_starts
            """,
        )

        # Contract C3 as a measurement: are agents starting at the timeline and
        # scoping by tier? Rates come from the daily snapshot; the verdict is
        # judged here against the targets so a guidance change shows within
        # days and a regression is a row, not a re-audit.
        self._ensure_view(
            "marts_agent_usage",
            f"""
            CREATE OR REPLACE VIEW @marts_agent_usage AS
            WITH measured AS (
                SELECT *,
                       NULLIF(newest_session_at, {epoch}) AS newest_session,
                       NULLIF(collected_at, {epoch}) AS collected
                FROM @agent_usage
            ),
            rated AS (
                SELECT source, window_days, sessions, pdw_sessions, scheduled_sessions,
                       aggregate_first, first_search, first_schema, first_sql, first_invented,
                       -- The sessions search_first_rate counts as a miss, and
                       -- why: the first question after any schema/columns read.
                       {_NO_SEARCH_FIRST} AS no_search_first,
                       {_NO_SEARCH_REASON_COLUMNS},
                       search_calls, search_with_priority, search_attention_only,
                       search_including_lower_tiers, search_noop_priority,
                       search_invalid_or_failed_priority, bulk_hints_shown,
                       bulk_hint_scoped_retries, bulk_hint_improved_retries,
                       sql_calls, sql_base_only,
                       sql_error_sessions, sql_corrected_sessions, sql_timeouts, invented_calls,
                       admin_calls, connection_calls,
                       newest_session AS newest_session_at,
                       collected AS collected_at,
                       -- The first-move rates divide the sessions that were not
                       -- schedule runs (scheduled_sessions): a sweep opens at the
                       -- mart it watches by design. SQL errors still count them.
                       -- Search-first also leaves out the sessions whose first
                       -- need was an aggregate (aggregate_first): start-here
                       -- sends a count or GROUP BY to SQL first.
                       CASE WHEN pdw_sessions - scheduled_sessions - aggregate_first > 0 THEN round(first_search::numeric / (pdw_sessions - scheduled_sessions - aggregate_first), 3) END AS search_first_rate,
                       CASE WHEN search_calls > 0 THEN round(search_with_priority::numeric / search_calls, 3) END AS priority_filter_rate,
                       CASE WHEN search_calls > 0 THEN round(search_attention_only::numeric / search_calls, 3) END AS attention_scope_rate,
                       CASE WHEN search_calls > 0 THEN round(search_including_lower_tiers::numeric / search_calls, 3) END AS lower_tier_scope_rate,
                       CASE WHEN search_calls > 0 THEN round(search_noop_priority::numeric / search_calls, 3) END AS noop_priority_rate,
                       CASE WHEN search_calls > 0 THEN round(search_invalid_or_failed_priority::numeric / search_calls, 3) END AS invalid_or_failed_priority_rate,
                       CASE WHEN bulk_hints_shown > 0 THEN round(bulk_hint_scoped_retries::numeric / bulk_hints_shown, 3) END AS bulk_hint_retry_rate,
                       CASE WHEN bulk_hint_scoped_retries > 0 THEN round(bulk_hint_improved_retries::numeric / bulk_hint_scoped_retries, 3) END AS bulk_hint_improvement_rate,
                       CASE WHEN sql_calls > 0 THEN round(sql_base_only::numeric / sql_calls, 3) END AS sql_base_only_rate,
                       CASE WHEN pdw_sessions > 0 THEN round(sql_error_sessions::numeric / pdw_sessions, 3) END AS sql_error_session_rate,
                       -- The graded opener: search, timeline SQL, or a schema /
                       -- columns read. Reading a relation's columns before SQL is
                       -- the step the guide teaches, so it is not a wrong start;
                       -- search_first_rate stays beside it as the diagnostic.
                       CASE WHEN pdw_sessions - scheduled_sessions > 0 THEN round((first_search + first_schema)::numeric / (pdw_sessions - scheduled_sessions), 3) END AS right_start_rate
                FROM measured
            )
            SELECT *,
                   CASE
                       WHEN collected_at IS NULL OR now() - collected_at > interval '2 days' THEN 'unknown'
                       WHEN pdw_sessions - scheduled_sessions < 10 THEN 'no_data'
                       WHEN right_start_rate < {RIGHT_START_TARGET}
                         OR search_first_rate < {SEARCH_FIRST_TARGET}
                         OR priority_filter_rate < {PRIORITY_FILTER_TARGET}
                         OR sql_error_session_rate > {SQL_ERROR_SESSION_CEILING} THEN 'attention'
                       ELSE 'ok'
                   END AS status,
                   (EXTRACT(EPOCH FROM now() - collected_at))::bigint AS snapshot_age_seconds
            FROM rated
            """,
        )

        # The same grading by the day a session started. A fortnight's rate
        # moves by a fourteenth of a change a day; this shows it the next day.
        self._ensure_view(
            "marts_agent_usage_daily",
            f"""
            CREATE OR REPLACE VIEW @marts_agent_usage_daily AS
            SELECT day, source, pdw_sessions, scheduled_sessions, aggregate_first,
                   first_search, first_schema, first_sql, first_invented,
                   {_NO_SEARCH_FIRST} AS no_search_first,
                   {_NO_SEARCH_REASON_COLUMNS},
                   sql_calls, sql_error_sessions, sql_corrected_sessions, sql_timeouts, invented_calls,
                   CASE WHEN pdw_sessions - scheduled_sessions - aggregate_first > 0 THEN round(first_search::numeric / (pdw_sessions - scheduled_sessions - aggregate_first), 3) END AS search_first_rate,
                   CASE WHEN pdw_sessions - scheduled_sessions > 0 THEN round((first_search + first_schema)::numeric / (pdw_sessions - scheduled_sessions), 3) END AS right_start_rate,
                   CASE WHEN pdw_sessions > 0 THEN round(sql_error_sessions::numeric / pdw_sessions, 3) END AS sql_error_session_rate,
                   -- 0 for the day it was collected on, which was not over yet.
                   (CASE WHEN day < (collected_at AT TIME ZONE 'UTC')::date THEN 1 ELSE 0 END)::bigint AS complete,
                   NULLIF(collected_at, {epoch}) AS collected_at
            FROM @agent_usage_daily
            """,
        )

        # A measurement, not a contract: each week's failed agent calls by
        # shape, ranked by sessions. A top-three shape is `attention` (fix it
        # in the guide or the CLI this week); one that was also top three the
        # week before is `failing`. Timestamps are epoch-translated.
        self._ensure_view(
            "marts_agent_top_failures",
            f"""
            CREATE OR REPLACE VIEW @marts_agent_top_failures AS
            WITH ranked AS (
                SELECT week_start, shape, kind, sqlstate, sessions, failed_calls, sources, example,
                       NULLIF(first_failed_at, {epoch}) AS first_failed_at,
                       NULLIF(last_failed_at, {epoch}) AS last_failed_at,
                       NULLIF(collected_at, {epoch}) AS collected_at,
                       (row_number() OVER (
                           PARTITION BY week_start ORDER BY sessions DESC, failed_calls DESC, shape
                       ))::bigint AS rank
                FROM @agent_failure_shapes
            )
            SELECT r.week_start, r.rank, r.shape, r.kind, r.sqlstate, r.sessions, r.failed_calls,
                   r.sources, r.example, r.first_failed_at, r.last_failed_at,
                   (CASE WHEN p.shape IS NULL THEN 0 ELSE 1 END)::bigint AS in_previous_top3,
                   CASE
                       WHEN r.rank <= {AGENT_TOP_FAILURES} AND p.shape IS NOT NULL THEN 'failing'
                       WHEN r.rank <= {AGENT_TOP_FAILURES} THEN 'attention'
                       ELSE 'ok'
                   END AS status,
                   r.collected_at
            FROM ranked r
            LEFT JOIN ranked p
              ON p.week_start = r.week_start - 7 AND p.shape = r.shape AND p.rank <= {AGENT_TOP_FAILURES}
            """,
        )

        self._ensure_view(
            "marts_script_runs",
            """
            CREATE OR REPLACE VIEW @marts_script_runs AS
            SELECT date_trunc('day', occurred_at) AS day, client, surface,
                   count(*) AS runs,
                   count(*) FILTER (WHERE outcome = 'ok') AS successful_runs,
                   count(*) FILTER (WHERE outcome <> 'ok') AS failed_runs,
                   sum(jsonb_array_length(coalesce(nullif(operations_json,''),'[]')::jsonb)) AS inner_operations,
                   sum((SELECT count(*) FROM jsonb_array_elements(coalesce(nullif(operations_json,''),'[]')::jsonb) o WHERE o->>'method'='search')) AS search_operations,
                   sum((SELECT count(*) FROM jsonb_array_elements(coalesce(nullif(operations_json,''),'[]')::jsonb) o WHERE o->>'method'='context')) AS context_operations,
                   sum((SELECT count(*) FROM jsonb_array_elements(coalesce(nullif(operations_json,''),'[]')::jsonb) o WHERE o->>'method'='sql')) AS sql_operations,
                   sum(inner_errors) AS inner_errors,
                   sum(bytes_returned) AS bytes_returned,
                   sum(truncated) AS truncated_runs,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) AS duration_p50_ms,
                   percentile_cont(0.9) WITHIN GROUP (ORDER BY duration_ms) AS duration_p90_ms,
                   max(occurred_at) AS newest_run_at, outcome
            FROM @script_runs GROUP BY 1, 2, 3, outcome
            """,
        )

        # C6: read-time windows over recorded real traffic. The timestamp index
        # bounds the shared scan to seven days. Errors remain latency samples;
        # synthetic probes never get to improve (or worsen) the traffic grade.
        # exact_cut_share is the hybrid searches whose literal leg was cut
        # (degraded_legs names exact) over all hybrid searches: a cut keeps a
        # search fast by dropping literal matches, so latency alone hid it.
        self._ensure_view(
            "marts_search_request_latency",
            f"""
            CREATE OR REPLACE VIEW @marts_search_request_latency AS
            WITH windows("window", span) AS (
                VALUES ('rolling_24h', interval '24 hours'),
                       ('rolling_7d', interval '7 days')
            ), traffic AS MATERIALIZED (
                SELECT occurred_at, duration_ms, status, slowest_leg, error_sqlstate,
                       mode = 'hybrid' AS hybrid,
                       'exact' = ANY(string_to_array(degraded_legs, ',')) AS exact_cut,
                       CASE
                           WHEN io_pressure_full_avg10 < 0 OR cpu_pressure_some_avg10 < 0
                             OR load_1m < 0 OR cpu_count < 0 THEN 'unmeasured'
                           WHEN io_pressure_full_avg10 >= {SATURATION_IO_FULL_AVG10} THEN 'io_bound'
                           WHEN cpu_pressure_some_avg10 >= {SATURATION_CPU_SOME_AVG10}
                             OR load_1m >= cpu_count THEN 'cpu_bound'
                           ELSE 'idle'
                       END AS saturation
                FROM @search_request_timings
                WHERE occurred_at >= now() - interval '7 days'
                  AND occurred_at <= now()
                  AND client NOT IN ('search-benchmark', 'contract-audit')
            ), windowed AS MATERIALIZED (
                SELECT w."window", t.* FROM windows w
                JOIN traffic t ON t.occurred_at >= now() - w.span
            ), measured AS (
                SELECT w."window", count(t.duration_ms) AS requests,
                       count(*) FILTER (WHERE t.status = 'error') AS errors,
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY t.duration_ms) AS p50_ms,
                       percentile_cont(0.9) WITHIN GROUP (ORDER BY t.duration_ms) AS p90_ms,
                       count(*) FILTER (WHERE t.duration_ms > 2000) AS slow_requests,
                       count(*) FILTER (WHERE t.duration_ms > 2000 AND t.saturation = 'idle') AS idle_slow_requests,
                       count(*) FILTER (WHERE t.hybrid) AS hybrid_requests,
                       count(*) FILTER (WHERE t.hybrid AND t.exact_cut) AS exact_cut_requests
                FROM windows w LEFT JOIN windowed t USING ("window")
                GROUP BY w."window"
            ), saturation_counts AS (
                SELECT "window", saturation, count(*) AS n
                FROM windowed WHERE duration_ms > 2000 GROUP BY "window", saturation
            ), leg_counts AS (
                SELECT "window", COALESCE(NULLIF(slowest_leg, ''), 'unmeasured') AS leg, count(*) AS n
                FROM windowed WHERE duration_ms > 2000 GROUP BY "window", 2
            ), error_sqlstate_counts AS (
                SELECT "window", COALESCE(NULLIF(error_sqlstate, ''), 'other') AS sqlstate, count(*) AS n
                FROM windowed WHERE status = 'error' GROUP BY "window", 2
            ), rated AS (
                SELECT m.*,
                       slow_requests::numeric / NULLIF(requests, 0) AS share_over_2s,
                       idle_slow_requests::numeric / NULLIF(slow_requests, 0) AS idle_slow_share,
                       exact_cut_requests::numeric / NULLIF(hybrid_requests, 0) AS exact_cut_share,
                       COALESCE((SELECT jsonb_object_agg(saturation, n) FROM saturation_counts s
                                 WHERE s."window" = m."window"), '{{}}'::jsonb) AS saturation_mix,
                       COALESCE((SELECT jsonb_object_agg(leg, n) FROM leg_counts l
                                 WHERE l."window" = m."window"), '{{}}'::jsonb) AS slowest_leg_mix,
                       COALESCE((SELECT jsonb_object_agg(sqlstate, n) FROM error_sqlstate_counts e
                                 WHERE e."window" = m."window"), '{{}}'::jsonb) AS errors_by_sqlstate
                FROM measured m
            )
            SELECT *, CASE
                       WHEN requests < 20 THEN 'no_data'
                       WHEN p50_ms > {LATENCY_P50_TARGET_MS}
                         OR p90_ms > {LATENCY_P90_TARGET_MS}
                         OR (idle_slow_requests >= 5 AND idle_slow_share >= 0.10)
                         OR (hybrid_requests >= {EXACT_CUT_MIN_HYBRID_REQUESTS}
                             AND exact_cut_share >= {EXACT_CUT_SHARE_ATTENTION}) THEN 'attention'
                       ELSE 'ok'
                   END AS status
            FROM rated
            """,
        )

        # Google's own counts against base_*, every weekly run kept. The CASEs
        # repeat what the table's NULLs already say: only a complete listing
        # has a total. A scope no run has reached for ten days reads unknown.
        self._ensure_view(
            "marts_google_reconciliation",
            """
            CREATE OR REPLACE VIEW @marts_google_reconciliation AS
            WITH ranked AS (
                SELECT r.*,
                       row_number() OVER (
                           PARTITION BY source, account, calendar_id ORDER BY run_started_at DESC
                       ) = 1 AS latest
                FROM @google_reconciliation r
            ), judged AS (
                SELECT ranked.*,
                       CASE
                           WHEN latest AND finished_at < now() - interval '10 days' THEN 'unknown'
                           WHEN listing_complete = 0 THEN 'incomplete'
                           WHEN missing_in_pdw > 0 OR missing_at_google > 0
                             OR google_oldest_at IS DISTINCT FROM pdw_oldest_at THEN 'attention'
                           ELSE 'ok'
                       END AS status
                FROM ranked
            )
            SELECT source, account, NULLIF(calendar_id, '') AS calendar_id,
                   latest::int::bigint AS is_latest,
                   status,
                   CASE status
                       WHEN 'unknown' THEN 'not compared for ten days'
                       WHEN 'incomplete' THEN source || ' listing not complete: ' || incomplete_reason
                       WHEN 'attention' THEN format(
                           '%s: %s missing in PDW, %s missing at Google%s', source, missing_in_pdw, missing_at_google,
                           CASE WHEN google_oldest_at IS DISTINCT FROM pdw_oldest_at
                                THEN ', oldest dates differ' ELSE '' END)
                           || CASE WHEN missing_at_google_unchecked > 0
                                   THEN format(' (%s not looked up)', missing_at_google_unchecked) ELSE '' END
                   END AS status_reason,
                   run_started_at, started_at, finished_at,
                   listing_complete, NULLIF(incomplete_reason, '') AS incomplete_reason,
                   pages_read, google_items_read,
                   CASE WHEN listing_complete = 1 THEN google_count END AS google_count,
                   CASE WHEN listing_complete = 1 THEN pdw_count END AS pdw_count,
                   CASE WHEN listing_complete = 1 THEN missing_in_pdw END AS missing_in_pdw,
                   CASE WHEN listing_complete = 1 THEN missing_at_google END AS missing_at_google,
                   CASE WHEN listing_complete = 1 THEN added_in_flight END AS added_in_flight,
                   CASE WHEN listing_complete = 1 THEN removed_in_flight END AS removed_in_flight,
                   CASE WHEN listing_complete = 1 THEN google_cancelled END AS google_cancelled,
                   CASE WHEN listing_complete = 1 THEN pdw_cancelled END AS pdw_cancelled,
                   CASE WHEN listing_complete = 1 THEN pdw_expanded_left_out END AS pdw_expanded_left_out,
                   CASE WHEN listing_complete = 1 THEN google_oldest_at END AS google_oldest_at,
                   CASE WHEN listing_complete = 1 THEN pdw_oldest_at END AS pdw_oldest_at,
                   CASE WHEN listing_complete = 1 THEN missing_at_google_unchecked
                   END AS missing_at_google_unchecked,
                   CASE WHEN listing_complete = 1 THEN pdw_cancelled_series_copies
                   END AS pdw_cancelled_series_copies,
                   -- Empty when the listing was incomplete or the row is older than these.
                   NULLIF(gap_reasons_json, '')::jsonb AS gap_reasons,
                   NULLIF(explained_json, '')::jsonb AS explained
            FROM judged
            """,
        )

        # C8 measured: the weekly benchmark's latency and labeled quality as a
        # health row, judged against the goals (p50 and p90 within two seconds) and the
        # MRR floor. A row older than ten days reads unknown -- the asset is
        # weekly and a benchmark that stopped running must not keep its last
        # green.
        self._ensure_view(
            "marts_search_benchmark",
            f"""
            CREATE OR REPLACE VIEW @marts_search_benchmark AS
            SELECT mode,
                   CASE
                       WHEN collected_at = {epoch} OR now() - collected_at > interval '10 days' THEN 'unknown'
                       WHEN probe_queries = 0 THEN 'no_data'
                       WHEN latency_p50_ms > {LATENCY_P50_TARGET_MS}
                         OR latency_p90_ms > {LATENCY_P90_TARGET_MS} THEN 'attention'
                       WHEN labeled_cases > 0 AND mrr_milli < {int(MRR_FLOOR * 1000)} THEN 'attention'
                       ELSE 'ok'
                   END AS status,
                   probe_queries, latency_p50_ms, latency_p90_ms, latency_max_ms,
                   labeled_cases, found, hit_at_1, hit_at_5, hit_at_10,
                   round(mrr_milli / 1000.0, 3) AS mrr,
                   errors, NULLIF(note, '') AS note,
                   attention_priorities_json, attention_probe_queries,
                   attention_latency_p50_ms, attention_latency_p90_ms,
                   attention_latency_max_ms, attention_labeled_cases,
                   attention_comparable_cases,
                   attention_found, attention_hit_at_1, attention_hit_at_5,
                   attention_hit_at_10,
                   round(attention_mrr_milli / 1000.0, 3) AS attention_mrr,
                   attention_errors, attention_recall_lost,
                   attention_recall_gained, attention_recall_retained,
                   all_relevant_lower_tier,
                   CASE WHEN probe_queries > 0 AND attention_probe_queries > 0
                        THEN attention_latency_p50_ms - latency_p50_ms
                   END AS attention_latency_p50_delta_ms,
                   CASE WHEN attention_recall_lost + attention_recall_retained > 0
                        THEN round(attention_recall_lost::numeric /
                             (attention_recall_lost + attention_recall_retained), 3)
                   END AS attention_recall_loss_rate,
                   io_pressure_full_avg10, cpu_pressure_some_avg10, load_1m, cpu_count,
                   -- C6: was the host being used while the probes ran? io_bound
                   -- and cpu_bound say the machine was busy; `idle` is the case
                   -- C6 says to fix FIRST -- slow (p50 or p90 over target) on a
                   -- machine that was doing nothing, so the query was never
                   -- allowed to use the host. -1 in any sample is unmeasured.
                   CASE
                       WHEN io_pressure_full_avg10 < 0 OR cpu_pressure_some_avg10 < 0
                            OR load_1m < 0 OR cpu_count < 0 THEN 'unmeasured'
                       WHEN io_pressure_full_avg10 >= {SATURATION_IO_FULL_AVG10} THEN 'io_bound'
                       WHEN cpu_pressure_some_avg10 >= {SATURATION_CPU_SOME_AVG10}
                            OR load_1m >= cpu_count THEN 'cpu_bound'
                       WHEN latency_p50_ms > {LATENCY_P50_TARGET_MS}
                         OR latency_p90_ms > {LATENCY_P90_TARGET_MS} THEN 'idle'
                       ELSE 'ok'
                   END AS saturation,
                   (SELECT count(*) FROM @search_benchmark_history h
                    WHERE h.mode = search_benchmark_runs.mode)::bigint AS history_runs,
                   (SELECT h.collected_at FROM @search_benchmark_history h
                    WHERE h.mode = search_benchmark_runs.mode
                      AND h.collected_at < search_benchmark_runs.collected_at
                    ORDER BY h.collected_at DESC LIMIT 1) AS previous_collected_at,
                   (SELECT search_benchmark_runs.latency_p50_ms - h.latency_p50_ms
                    FROM @search_benchmark_history h
                    WHERE h.mode = search_benchmark_runs.mode
                      AND h.collected_at < search_benchmark_runs.collected_at
                    ORDER BY h.collected_at DESC LIMIT 1) AS latency_p50_change_ms,
                   (SELECT round((search_benchmark_runs.mrr_milli - h.mrr_milli) / 1000.0, 3)
                    FROM @search_benchmark_history h
                    WHERE h.mode = search_benchmark_runs.mode
                      AND h.collected_at < search_benchmark_runs.collected_at
                    ORDER BY h.collected_at DESC LIMIT 1) AS mrr_change,
                   NULLIF(collected_at, {epoch}) AS collected_at,
                   (EXTRACT(EPOCH FROM now() - NULLIF(collected_at, {epoch})))::bigint AS snapshot_age_seconds
            FROM @search_benchmark_runs
            """,
        )
        self._ensure_view(
            "marts_search_benchmark_history",
            """
            CREATE OR REPLACE VIEW @marts_search_benchmark_history AS
            SELECT h.*,
                   round(h.mrr_milli / 1000.0, 3) AS mrr,
                   round(h.attention_mrr_milli / 1000.0, 3) AS attention_mrr
            FROM @search_benchmark_history h
            """,
        )

        # A measurement: the latest answer-benchmark run against its targets,
        # with the run before it for a trend. Always one row, so "never run"
        # reads no_data instead of an empty result. A run older than ten days
        # also reads no_data: the run is weekly and a benchmark that stopped
        # must not keep its last green. Rates are over every question asked.
        # Only completed runs count: a run row is written at the start with the
        # epoch as collected_at, so a deploy that kills the run leaves a row the
        # next run resumes, and that row is not a result.
        self._ensure_view(
            "marts_answer_benchmark",
            f"""
            CREATE OR REPLACE VIEW @marts_answer_benchmark AS
            WITH completed AS (
                SELECT * FROM @answer_benchmark_runs WHERE collected_at > {epoch}
            ), ranked AS (
                SELECT r.*, row_number() OVER (ORDER BY r.collected_at DESC) AS recency
                FROM completed r
            ), latest AS (
                SELECT * FROM ranked WHERE recency = 1
            ), previous AS (
                SELECT * FROM ranked WHERE recency = 2
            )
            SELECT
                CASE
                    WHEN l.run_id IS NULL OR l.questions = 0
                      OR now() - l.collected_at > interval '{ANSWER_STALE_DAYS} days' THEN 'no_data'
                    WHEN l.answered = 0
                      OR l.correct::numeric / l.questions < {ANSWER_CORRECT_FAILING_FLOOR} THEN 'failing'
                    WHEN l.correct::numeric / l.questions < {ANSWER_CORRECT_TARGET}
                      OR l.elapsed_p50_ms >= {ANSWER_MEDIAN_SECONDS_TARGET * 1000}
                      OR l.pdw_calls_p50 >= {ANSWER_PDW_CALLS_TARGET}
                      OR l.contaminated > 0 OR l.errors > 0 THEN 'attention'
                    ELSE 'ok'
                END AS status,
                l.run_id, l.provider, l.model, l.prompt_version,
                l.questions, l.answered, l.correct, l.source_correct, l.contaminated, l.errors,
                CASE WHEN l.questions > 0 THEN round(l.correct::numeric / l.questions, 3) END AS correct_rate,
                CASE WHEN l.questions > 0 THEN round(l.source_correct::numeric / l.questions, 3) END
                    AS source_correct_rate,
                l.elapsed_p50_ms, l.elapsed_p90_ms, l.pdw_calls_p50,
                CASE WHEN l.questions > 0 THEN round(l.under_call_target::numeric / l.questions, 3) END
                    AS under_call_target_rate,
                l.invented_calls, l.sql_errors,
                -- Rows the tool proxy hid from the agent (agent sessions, copies
                -- of an answer): prevented leaks, reported, never graded.
                l.proxy_drops, l.runs_with_proxy_drops,
                NULLIF(l.note, '') AS note,
                {ANSWER_CORRECT_TARGET}::numeric AS correct_target,
                {ANSWER_MEDIAN_SECONDS_TARGET * 1000}::bigint AS elapsed_p50_target_ms,
                {ANSWER_PDW_CALLS_TARGET}::bigint AS pdw_calls_target,
                (SELECT count(*) FROM completed)::bigint AS history_runs,
                NULLIF(p.collected_at, {epoch}) AS previous_collected_at,
                CASE WHEN p.questions > 0 AND l.questions > 0
                     THEN round(l.correct::numeric / l.questions - p.correct::numeric / p.questions, 3)
                END AS correct_rate_change,
                NULLIF(l.started_at, {epoch}) AS started_at,
                NULLIF(l.collected_at, {epoch}) AS collected_at,
                (EXTRACT(EPOCH FROM now() - NULLIF(l.collected_at, {epoch})))::bigint AS snapshot_age_seconds
            FROM (SELECT 1) AS one
            LEFT JOIN latest l ON true
            LEFT JOIN previous p ON true
            """,
        )

        # Level 3 of the health contract: "is THIS kind of data current on the
        # timeline?" The pipeline row cannot answer it. `timeline` is a single
        # pipeline whose run heartbeat is a max() over every adapter, so one
        # frozen adapter is arithmetically invisible behind twenty-four healthy
        # ones -- measured 2026-08-23, six adapters had not run in ~60 hours
        # against a 30-minute cadence while the pipeline reported
        # `run_age = 0.00d, ok`.
        #
        # Measure backlog against the adapter's eligible source rows, not raw
        # table freshness: filtered-out writes cannot be timeline backlog.
        # A recent measurement of an empty source differs from no measurement.
        # Guarded: ensure_pipeline_health_tables can run before
        # ensure_timeline_tables has created the state table it reads.
        if not self._relation_exists("timeline_sync_state"):
            return
        adapter_expectations: list[str] = []
        for adapter in TIMELINE_ADAPTERS:
            coverage = TABLE_PIPELINES.get(adapter.source_table)
            if coverage is not None:
                source_pipeline_id = coverage.pipeline
                expected = pipeline(source_pipeline_id).expected_data_interval
            elif adapter.source_table == "ai_conversation_events":
                # A virtual UNION over every agent provider with radically different
                # human-use cadences. Their uploader/poller heartbeats are the
                # real SLA; one aggregate last-data timestamp is not.
                source_pipeline_id = "agent_sources"
                expected = None
            elif adapter.source_table == "marts_voice_memos_recordings":
                # A virtual mart over three raw voice sources plus transcript
                # and enrichment updates; judge it on the enrichment cadence.
                source_pipeline_id = "voice_memo_enrichment"
                expected = pipeline(source_pipeline_id).expected_data_interval
            else:
                raise ValueError(
                    f"timeline adapter {adapter.name!r} has no pipeline coverage for "
                    f"{adapter.source_table!r}"
                )
            expected_sql = (
                str(int(expected.total_seconds())) if expected is not None else "NULL"
            )
            adapter_expectations.append(
                "("
                + _literal(adapter.name)
                + ", "
                + _literal(adapter.source_table)
                + ", "
                + _literal(source_pipeline_id)
                + ", "
                + expected_sql
                + "::bigint)"
            )
        expectation_values = ",\n                    ".join(adapter_expectations)
        self._ensure_view(
            "marts_timeline_adapter_health",
            f"""
            CREATE OR REPLACE VIEW @marts_timeline_adapter_health AS
            SELECT
                s.adapter,
                s.backfill_done,
                s.backfill_rows,
                s.incremental_rows,
                expected.source_pipeline,
                expected.expected_ingest_interval_seconds,
                NULLIF(s.source_newest_ingest_at, {epoch}) AS source_newest_ingest_at,
                NULLIF(s.watermark_ingest_ts, {epoch}) AS watermark_ingest_ts,
                NULLIF(s.last_run_at, {epoch}) AS last_run_at,
                (EXTRACT(EPOCH FROM now() - NULLIF(s.watermark_ingest_ts, {epoch})))::bigint
                    AS watermark_age_seconds,
                CASE
                    WHEN NULLIF(s.source_newest_ingest_at, {epoch}) IS NULL
                      OR NULLIF(s.watermark_ingest_ts, {epoch}) IS NULL THEN NULL
                    ELSE GREATEST(0, EXTRACT(EPOCH FROM (
                        s.source_newest_ingest_at - s.watermark_ingest_ts
                    )))::bigint
                END AS ingest_lag_seconds,
                (EXTRACT(EPOCH FROM now() - NULLIF(s.last_run_at, {epoch})))::bigint
                    AS run_age_seconds,
                CASE
                    WHEN NULLIF(s.last_error, '') IS NOT NULL THEN 'failing'
                    WHEN s.backfill_done = 0 THEN 'backfilling'
                    -- A stopped probe must alarm even when its last sample
                    -- was empty or caught up. Use existing alarm statuses.
                    WHEN now() - NULLIF(s.source_measured_at, {epoch}) > make_interval(secs => {COLLECTOR_STALE_SECONDS * 2})
                        THEN 'failing'
                    WHEN NULLIF(s.source_measured_at, {epoch}) IS NULL
                      OR now() - s.source_measured_at > make_interval(secs => {COLLECTOR_STALE_SECONDS})
                        THEN 'late'
                    WHEN expected.expected_ingest_interval_seconds IS NULL THEN 'ok'
                    -- No source write means there is no adapter backlog. The
                    -- source pipeline's own row judges unexpected absence.
                    WHEN NULLIF(s.source_newest_ingest_at, {epoch}) IS NULL THEN 'ok'
                    WHEN NULLIF(s.watermark_ingest_ts, {epoch}) IS NULL THEN 'failing'
                    WHEN EXTRACT(EPOCH FROM (
                           s.source_newest_ingest_at - s.watermark_ingest_ts
                         ))
                         > expected.expected_ingest_interval_seconds * {STALE_MULTIPLIER}
                        THEN 'failing'
                    WHEN EXTRACT(EPOCH FROM (
                           s.source_newest_ingest_at - s.watermark_ingest_ts
                         ))
                         > expected.expected_ingest_interval_seconds * {LATE_MULTIPLIER}
                        THEN 'late'
                    ELSE 'ok'
                END AS status,
                NULLIF(s.last_error, '') AS last_error,
                NULLIF(s.updated_at, {epoch}) AS updated_at,
                s.adapter_signature
            FROM @timeline_sync_state s
            LEFT JOIN (
                VALUES
                    {expectation_values}
            ) AS expected(
                adapter, source_table, source_pipeline, expected_ingest_interval_seconds
            )
              ON expected.adapter = s.adapter
            """,
        )
