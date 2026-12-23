package server

import (
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/pageheaders"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// The freshness dashboard reads the marts_ops views over the snapshot the
// Dagster pipeline_health asset refreshes every ten minutes. Both views are one
// row per pipeline (~30) and one row per warehouse table (~95), so unlike the
// timeline's sidebar aggregates there is nothing here worth caching: the whole
// payload is two indexless scans of two tiny tables.
const (
	pipelinesMaxRows      = 500
	pipelinesTableMaxRows = 1000
	// The marts layer is ~35 views, the timeline ~25 adapters, and the
	// collation snapshot one row per checked collation plus one per probed
	// unique index (~110 in production). All tiny.
	pipelinesMartMaxRows      = 500
	pipelinesAdapterMaxRows   = 500
	pipelinesCollationMaxRows = 2000
	pipelinesSearchMaxRows    = 10
	pipelinesSlackMaxRows     = 100
	pipelinesSourcesMaxRows   = 200
	pipelinesPlaidMaxRows     = 200
	pipelinesMCPMaxRows       = 200
	pipelinesBackupMaxRows    = 20
	pipelinesPriorityMaxRows  = 500
	pipelinesAgentsMaxRows    = 50
)

var pipelineNotificationHealthSQL = `SELECT enabled,last_run_at,error,status,android_accepted_24h,android_posted_24h,android_missing_24h
FROM ` + warehouse.SQLRelation("marts_notification_health")

// Off-channel skips and per-source alert coverage live in their own view so
// marts_ops.notification_health keeps its original 7 columns and stays
// rollback-safe. Read via optionalRows: Go deploys before Python ensure
// creates the view.
var pipelineNotificationCoverageSQL = `SELECT android_channel_disabled_24h,coverage_summary,source_coverage
FROM ` + warehouse.SQLRelation("marts_notification_coverage")

var pipelineHealthSQL = `
SELECT pipeline, label, kind, cadence, transport, status, data_status, run_status,
       event_status, last_write_at, newest_event_at, last_run_at,
       data_age_seconds, run_age_seconds, event_age_seconds,
       expected_data_interval_seconds, expected_run_interval_seconds,
       expected_event_interval_seconds, event_tables_probed, data_basis,
       row_estimate, byte_size, table_count, tables_probed, tables_skipped,
       state_table, state_rows, state_error_rows, state_attention_rows,
       last_error, last_error_at, collected_at, snapshot_age_seconds, note
FROM ` + warehouse.SQLRelation("marts_pipeline_health") + `
ORDER BY pipeline`

var pipelineTableFreshnessSQL = `
SELECT table_id, pipeline, role, layer, table_schema, table_name,
       written_at_column, event_at_column, last_write_at, newest_event_at,
       data_age_seconds, row_estimate, byte_size,
       probe_status, probe_detail, probe_ms, collected_at, note
FROM ` + warehouse.SQLRelation("marts_pipeline_table_freshness") + `
ORDER BY pipeline, role, table_id`

// Level 2: the marts_* read interface. A view has no stamped column to measure,
// so these rows carry input freshness, a bounded non-empty probe, and the
// definition hash instead.
var pipelineMartHealthSQL = `
SELECT view_id, domain, view_schema, view_name, status, input_status, probe_status,
       probe_detail, probe_ms, has_rows, input_tables, input_pipelines, input_count, inputs_unmeasured,
       stalest_pipeline, stalest_pipeline_at, stalest_pipeline_age_seconds,
       stalest_pipeline_expected_seconds, definition_sha256, first_seen_at,
       definition_age_seconds, collected_at, note, cause_pipelines
FROM ` + warehouse.SQLRelation("marts_mart_view_health") + `
ORDER BY view_schema, view_name`

// Level 3: per-adapter timeline currency. The single `timeline` pipeline row is
// a max() over every adapter, so one frozen adapter hides behind the rest.
var pipelineAdapterHealthSQL = `
SELECT adapter, status, backfill_done, backfill_rows, incremental_rows,
       source_pipeline, expected_ingest_interval_seconds,
       source_newest_ingest_at, watermark_ingest_ts, last_run_at,
       watermark_age_seconds, ingest_lag_seconds,
       run_age_seconds,
       last_error, updated_at
FROM ` + warehouse.SQLRelation("marts_timeline_adapter_health") + `
ORDER BY adapter`

// Level 4: collation drift and unique-index divergence. Postgres cannot warn
// about the former on this database (no recorded baseline, and REFRESH
// COLLATION VERSION refuses to create one from NULL), so this is the only cover.
var pipelineCollationHealthSQL = `
SELECT object_id, scope, object_name, status, finding, detail, provider,
       recorded_version, actual_version, dependent_indexes, table_name,
       is_unique, is_partial, predicate, key_columns, heap_rows, distinct_keys,
       excess_rows, probe_ms, amcheck_status, amcheck_detail, amcheck_ms, amcheck_at, collected_at
FROM ` + warehouse.SQLRelation("marts_collation_health") + `
ORDER BY scope, object_name`

// Level 5: per-source detectors. These exist because level 1 AGGREGATES a
// source into one row and that is exactly how two outages hid. Slack rolls up
// as a single pipeline, and ~19k public-channel messages a day kept it `ok`
// through a total group-DM outage; Plaid rolls up the same way, and a re-link
// that minted a second live Item double-counted net worth while the pipeline
// stayed green. Both had a detector in SQL and neither appeared on this page,
// so the page disagreed with the warehouse about what "healthy" means.
var pipelineSlackConversationHealthSQL = `
SELECT account, team_id, conversation_type, conversation_count, archived_count,
       live_count, refreshed_count, refreshed_fraction,
       history_polled_count, history_polled_fraction, oldest_history_poll_at,
       expected_history_cycle_seconds, history_status,
       oldest_conversation_synced_at, newest_conversation_synced_at,
       discovery_age_seconds, expected_cycle_seconds, discovery_status,
       last_discovery_at, newest_message_at, message_age_seconds,
       landing_sample_24h, landing_p50_seconds, landing_p95_seconds,
       expected_landing_p95_seconds, landing_status, status
FROM ` + warehouse.SQLRelation("marts_ops_slack_conversation_health") + `
ORDER BY status, conversation_type`

// One row per proxied MCP connection: a refresh grant the provider revoked is
// authorization_failed here with its cause (2026-11-22..23 it was ~11 hours
// visible only in agent transcripts). Optional: the app deploys before the
// Python ensure path creates the view.
var pipelineMCPConnectionHealthSQL = `
SELECT connection, status, connection_status, status_changed_at, status_age_seconds, last_error, updated_at
FROM ` + warehouse.SQLRelation("marts_ops_mcp_connection_health") + `
ORDER BY status, connection`

var pipelinePlaidItemHealthSQL = `
SELECT account, item_id, institution_name, linked_at, synced_at,
       error_code, error_type, error_message, status, account_count,
       account_names, newest_transaction_at, transaction_age_seconds
FROM ` + warehouse.SQLRelation("marts_ops_plaid_item_health") + `
ORDER BY status, institution_name`

// Contract C11: a source's own SLA, detected by asking the source. One row
// per (pipeline, scope) comparing what the provider says is its newest item
// with what landed in base_*, plus every source's stated SLA and its detector
// verdict or the reason it has none. Both are read through optionalRows: the
// app deploys before the Python ensure path creates the view and the columns.
// The reasons are read through to_jsonb because this app deploys before the
// Python ensure path adds their columns; until then they are null, not a 500.
var pipelineSourceUpstreamHealthSQL = `
SELECT pipeline, scope, status, landed, upstream_newest_at, upstream_newest_id,
       pdw_newest_at, missing_seconds, tolerance_seconds, observed_at,
       observation_age_seconds, expected_observation_seconds, detail,
       to_jsonb(h) ->> 'status_reason' AS status_reason
FROM ` + warehouse.SQLRelation("marts_ops_source_upstream_health") + ` h
ORDER BY pipeline, scope`

var pipelineSourceSLASQL = `
SELECT pipeline, label, data_basis, sla_detector, sla_detector_status AS status, sla_exemption,
       to_jsonb(h) ->> 'sla_detector_reason' AS status_reason
FROM ` + warehouse.SQLRelation("marts_pipeline_health") + ` h
WHERE kind = 'source'
ORDER BY pipeline`

// Backups. The level with no Dagster collector: only the pgBackRest loop
// inside the Postgres container can ask pgbackrest anything, so it writes its
// own row. Absent from this page until 2026-08-26, which is how production ran
// a day with no valid backup while every other level here read green.
var pipelineBackupHealthSQL = `
SELECT stanza, status, repo_status, repo_message,
       last_full_at, last_diff_at, last_incr_at, last_backup_label, last_backup_type,
       backup_count, repo_bytes, wal_min, wal_max, archived_count, failed_count,
       last_archived_at, last_attempt_at, last_attempt_type, last_attempt_ok,
       last_error, collected_at, full_age_seconds, snapshot_age_seconds,
       restore_status, last_restore_verified_at, last_restore_label,
       last_restore_rows, last_restore_note, restore_age_seconds
FROM ` + warehouse.SQLRelation("marts_pgbackrest_health") + `
ORDER BY stanza`

// Contract C2, per source: the five tiers are only a contract if the mix is
// visible. An `unclassified` row is a classification outage; a source whose
// share collapses into one tier after an adapter edit shows here first.
var pipelinePriorityMixSQL = `
SELECT source, priority, status, events_7d, events_1d, share_7d, source_events_7d,
       newest_event_at, collected_at, snapshot_age_seconds
FROM ` + warehouse.SQLRelation("marts_timeline_priority_mix") + `
ORDER BY source, priority`

// Contract C3, measured: are agents starting at the timeline and scoping by
// tier. Daily from the sessions PDW indexes; a one-off audit decays.
var pipelineAgentUsageSQL = `
SELECT source, status, window_days, sessions, pdw_sessions, scheduled_sessions, first_search, first_schema, first_sql,
       first_invented, search_calls, search_with_priority, sql_calls, sql_base_only,
       search_attention_only, search_including_lower_tiers, search_noop_priority,
       search_invalid_or_failed_priority, bulk_hints_shown, bulk_hint_scoped_retries,
       bulk_hint_improved_retries, sql_error_sessions, sql_timeouts, invented_calls,
       search_first_rate, right_start_rate, priority_filter_rate, attention_scope_rate, lower_tier_scope_rate,
       noop_priority_rate, invalid_or_failed_priority_rate, bulk_hint_retry_rate,
       bulk_hint_improvement_rate,
       sql_base_only_rate, sql_error_session_rate, newest_session_at, collected_at, snapshot_age_seconds
FROM ` + warehouse.SQLRelation("marts_agent_usage") + `
ORDER BY (source = 'all') DESC, source`

// Contract C8, measured weekly: search latency and labeled quality.
var pipelineSearchBenchmarkSQL = `
SELECT mode, status, probe_queries, latency_p50_ms, latency_p90_ms, latency_max_ms,
       labeled_cases, found, hit_at_1, hit_at_5, hit_at_10, mrr, errors, note,
       attention_priorities_json, attention_probe_queries, attention_latency_p50_ms,
       attention_latency_p90_ms, attention_latency_max_ms, attention_labeled_cases,
       attention_comparable_cases, attention_found, attention_hit_at_1,
       attention_hit_at_5, attention_hit_at_10,
       attention_mrr, attention_errors, attention_recall_lost, attention_recall_gained,
       attention_recall_retained, all_relevant_lower_tier,
       attention_latency_p50_delta_ms, attention_recall_loss_rate,
       io_pressure_full_avg10, cpu_pressure_some_avg10, load_1m, cpu_count, saturation,
       history_runs, previous_collected_at, latency_p50_change_ms, mrr_change,
       collected_at, snapshot_age_seconds
FROM ` + warehouse.SQLRelation("marts_search_benchmark") + `
ORDER BY mode`

// Contract C6: rolling real searches, excluding benchmark and audit probes.
// The literal-leg cut columns are read through to_jsonb so they are NULL, not a
// "column does not exist" error that empties the section, on a view the
// Python ensure path has not rebuilt yet: the app deploys first.
var pipelineSearchLatencySQL = `
SELECT "window", status, requests, errors, p50_ms, p90_ms, share_over_2s,
       slow_requests, idle_slow_requests, idle_slow_share, saturation_mix, slowest_leg_mix,
       (to_jsonb(l) ->> 'hybrid_requests')::bigint AS hybrid_requests,
       (to_jsonb(l) ->> 'exact_cut_requests')::bigint AS exact_cut_requests,
       (to_jsonb(l) ->> 'exact_cut_share')::numeric AS exact_cut_share
FROM ` + warehouse.SQLRelation("marts_search_request_latency") + ` l
ORDER BY "window"`

var pipelineSearchHealthSQL = `
SELECT component, status, model, configured, pgvector_available,
       timeline_max_seq, chunk_cursor_seq, seq_lag, caught_up,
       processed_rows, pending_count, resident_bytes, total_bytes, resident_fraction,
       oldest_pending_at,
       last_success_at, last_run_at, last_error, updated_at, snapshot_age_seconds
FROM ` + warehouse.SQLRelation("marts_search_health") + `
ORDER BY component`

type pipelineService struct {
	warehouse timelineQuerier
	logger    *slog.Logger
	now       func() time.Time
}

func newPipelineService(querier timelineQuerier, logger *slog.Logger) *pipelineService {
	return &pipelineService{warehouse: querier, logger: logger, now: time.Now}
}

// handlePipelines serves the whole dashboard payload: every pipeline, every
// table's freshness, and the server's clock. The clock matters — the page
// renders ages relative to it, so a browser with a skewed clock still reports
// the same "3 minutes ago" the warehouse computed.
func (s *pipelineService) handlePipelines(w http.ResponseWriter, r *http.Request) {
	pipelines, err := s.warehouse.QueryArgs(r.Context(), pipelineHealthSQL, nil, pipelinesMaxRows)
	if err != nil {
		// The app and Dagster deploy from the same push, so between the app
		// coming up and the collector's first run the marts_ops views do not
		// exist yet. That is a warming state, not a failure: answer with an
		// empty snapshot so the page renders its "no snapshot yet" message.
		if isMissingRelation(err) {
			s.logger.InfoContext(r.Context(), "pipeline health views not provisioned yet", "error", err)
			writeJSON(w, map[string]any{
				"pipelines":      []map[string]any{},
				"tables":         []map[string]any{},
				"marts":          []map[string]any{},
				"adapters":       []map[string]any{},
				"collation":      []map[string]any{},
				"search":         []map[string]any{},
				"benchmark":      []map[string]any{},
				"search_latency": []map[string]any{},
				"priority":       []map[string]any{},
				"agents":         []map[string]any{},
				"slack":          []map[string]any{},
				"plaid":          []map[string]any{},
				"sources":        []map[string]any{},
				"source_slas":    []map[string]any{},
				"backups":        []map[string]any{},
				"server_now":     s.now().UTC().Format(time.RFC3339Nano),
				"pending":        true,
			})
			return
		}
		s.logger.ErrorContext(r.Context(), "pipeline health query failed", "error", err)
		httpError(w, http.StatusInternalServerError, "pipeline health query failed")
		return
	}
	tables, err := s.warehouse.QueryArgs(r.Context(), pipelineTableFreshnessSQL, nil, pipelinesTableMaxRows)
	if err != nil {
		s.logger.ErrorContext(r.Context(), "pipeline table freshness query failed", "error", err)
		httpError(w, http.StatusInternalServerError, "pipeline table freshness query failed")
		return
	}
	// The levels below the pipeline roll-up degrade independently. Each
	// one is provisioned by a different ensure path and a different collector,
	// so a deploy can legitimately have the pipeline views before the mart or
	// collation snapshot exists. Answering 500 for the whole dashboard because
	// one of them is still warming would hide the four levels that DO work,
	// which is the opposite of what a health page is for.
	marts := s.optionalRows(r, "mart health", pipelineMartHealthSQL, pipelinesMartMaxRows)
	adapters := s.optionalRows(r, "timeline adapter health", pipelineAdapterHealthSQL, pipelinesAdapterMaxRows)
	collation := s.optionalRows(r, "collation health", pipelineCollationHealthSQL, pipelinesCollationMaxRows)
	search := s.optionalRows(r, "search health", pipelineSearchHealthSQL, pipelinesSearchMaxRows)
	benchmark := s.optionalRows(r, "search benchmark", pipelineSearchBenchmarkSQL, pipelinesSearchMaxRows)
	searchLatency := s.optionalRows(r, "real search latency", pipelineSearchLatencySQL, 2)
	priorityMix := s.optionalRows(r, "timeline priority mix", pipelinePriorityMixSQL, pipelinesPriorityMaxRows)
	agents := s.optionalRows(r, "agent usage", pipelineAgentUsageSQL, pipelinesAgentsMaxRows)
	slack := s.optionalRows(r, "slack conversation health", pipelineSlackConversationHealthSQL, pipelinesSlackMaxRows)
	plaid := s.optionalRows(r, "plaid item health", pipelinePlaidItemHealthSQL, pipelinesPlaidMaxRows)
	mcpConnections := s.optionalRows(r, "MCP connection health", pipelineMCPConnectionHealthSQL, pipelinesMCPMaxRows)
	sources := s.optionalRows(r, "source upstream health", pipelineSourceUpstreamHealthSQL, pipelinesSourcesMaxRows)
	sourceSLAs := s.optionalRows(r, "source SLAs", pipelineSourceSLASQL, pipelinesSourcesMaxRows)
	notifications := s.optionalRows(r, "notification health", pipelineNotificationHealthSQL, 1)
	notificationCoverage := s.optionalRows(r, "notification coverage", pipelineNotificationCoverageSQL, 1)
	if len(notifications) > 0 && len(notificationCoverage) > 0 {
		for _, key := range []string{"android_channel_disabled_24h", "coverage_summary", "source_coverage"} {
			if val, ok := notificationCoverage[0][key]; ok {
				notifications[0][key] = val
			}
		}
	}
	backups := s.optionalRows(r, "backup health", pipelineBackupHealthSQL, pipelinesBackupMaxRows)
	writeJSON(w, map[string]any{
		"pipelines":       nonNilRows(pipelines.Rows),
		"tables":          nonNilRows(tables.Rows),
		"marts":           marts,
		"adapters":        adapters,
		"collation":       collation,
		"search":          search,
		"benchmark":       benchmark,
		"search_latency":  searchLatency,
		"priority":        priorityMix,
		"agents":          agents,
		"slack":           slack,
		"plaid":           plaid,
		"mcp_connections": mcpConnections,
		"sources":         sources,
		"source_slas":     sourceSLAs,
		"backups":         backups,
		"notifications":   notifications,
		"server_now":      s.now().UTC().Format(time.RFC3339Nano),
	})
}

// optionalRows runs a supplementary health query, answering with an empty slice
// rather than failing the request when its relation has not been provisioned or
// its query errors. A missing relation is logged at info (a warming deploy); a
// real error is logged at error but still does not take the page down.
func (s *pipelineService) optionalRows(
	r *http.Request, label, sql string, maxRows int,
) []map[string]any {
	result, err := s.warehouse.QueryArgs(r.Context(), sql, nil, maxRows)
	if err != nil {
		if isMissingRelation(err) {
			s.logger.InfoContext(r.Context(), label+" view not provisioned yet", "error", err)
		} else {
			s.logger.ErrorContext(r.Context(), label+" query failed", "error", err)
		}
		return []map[string]any{}
	}
	return nonNilRows(result.Rows)
}

// isMissingRelation recognizes Postgres's undefined_table/undefined_view report.
// The query runner returns the driver's error text rather than a typed error, so
// the SQLSTATE is matched in the message it carries.
func isMissingRelation(err error) bool {
	if err == nil {
		return false
	}
	text := err.Error()
	return strings.Contains(text, "SQLSTATE 42P01") ||
		strings.Contains(text, "42P01") ||
		(strings.Contains(text, "does not exist") && strings.Contains(text, "relation"))
}

func (s *pipelineService) registerRoutes(mux *http.ServeMux, requireAuth func(http.Handler) http.Handler) {
	mux.Handle("/api/pipelines", requireAuth(http.HandlerFunc(s.handlePipelines)))
	_, script, _ := strings.Cut(pipelinesPageHTML, "<script>")
	script, _, _ = strings.Cut(script, "</script>")
	sources := []string{
		// The page's one inline script, by hash.
		"script-src " + pageheaders.ScriptHash(script),
		"style-src 'self'",
		"img-src 'self' data:",
		"connect-src 'self'",
		"form-action 'none'",
	}
	mux.HandleFunc(pipelinesPagePath, func(w http.ResponseWriter, r *http.Request) {
		pageheaders.Set(w, sources...)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		// Same reasoning as the timeline shell: tiny, frequently iterated, and
		// useless if a browser serves a stale copy.
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte(pipelinesPageHTML))
	})
}
