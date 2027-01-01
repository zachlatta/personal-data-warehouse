package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// timelineQuerier is the parameterized-query capability the timeline endpoints
// need. *query.PostgresRunner implements it; the plain fake runner used by
// unrelated tests does not, in which case the timeline endpoints simply are
// not registered.
type timelineQuerier interface {
	QueryArgs(ctx context.Context, statement string, args []any, maxRows int) (query.RawResult, error)
}

const (
	timelineDefaultPageSize   = 60
	timelineMaxPageSize       = 200
	timelineDetailFieldChars  = 50000
	timelineChildRowFieldChar = 4000
)

// timelineMediaSigner mints signed /objects/ download links for inline media
// in the timeline UI. The links are verified by whichever app baseURL points
// at, so the signer's key must be that app's secret: in production this app
// signs for itself; a local development app can sign for the production app
// (which holds the object-store credential) instead.
type timelineMediaSigner struct {
	baseURL string
	signer  *pdwauth.Service
	ttl     time.Duration
	now     func() time.Time
}

func (m *timelineMediaSigner) signURL(fileID string) string {
	if m == nil || m.signer == nil || m.baseURL == "" || fileID == "" {
		return ""
	}
	exp := m.now().Add(m.ttl)
	sig := m.signer.SignObjectDownload(fileID, "", exp)
	return fmt.Sprintf("%s/objects/%s?exp=%d&sig=%s", m.baseURL, fileID, exp.Unix(), sig)
}

type timelineService struct {
	// timeline holds timeline_events/timeline_sync_state; source holds the
	// authoritative per-source tables for detail views. In production they are
	// the same database.
	timeline timelineQuerier
	source   timelineQuerier
	media    *timelineMediaSigner
	logger   *slog.Logger

	// baseURL is this app's public origin, for deep links into its own
	// pages (the mutation review UI).
	baseURL string

	mu             sync.Mutex
	sourcesPayload []byte
	sourcesFetched time.Time
	sourcesFlight  singleflight.Group

	linksMu            sync.Mutex
	slackDomainCache   map[string]string
	slackDomainFetched time.Time
}

func newTimelineService(timeline, source timelineQuerier, media *timelineMediaSigner, logger *slog.Logger) *timelineService {
	return &timelineService{timeline: timeline, source: source, media: media, logger: logger}
}

// --- list -------------------------------------------------------------------

var timelineListSQL = `
SELECT adapter, event_id, source, kind, priority, occurred_at, end_ts, actor, title, snippet, context,
       source_table, source_pk::text AS source_pk, metadata::text AS metadata, seq
FROM ` + warehouse.SQLRelation("timeline_events") + `
WHERE ($1 = '' OR source = ANY(string_to_array($1, ',')))
  AND ($2 = '' OR kind = ANY(string_to_array($2, ',')))
  AND ($3 = '' OR priority::text = ANY(string_to_array($3, ',')))
  AND (occurred_at, seq) < ($4::timestamptz, $5::bigint)
ORDER BY occurred_at DESC, seq DESC
LIMIT $6`

func parseTimelineCursor(raw string) (string, int64, error) {
	if raw == "" {
		return "infinity", math.MaxInt64, nil
	}
	idx := strings.LastIndexByte(raw, '|')
	if idx <= 0 || idx == len(raw)-1 {
		return "", 0, fmt.Errorf("malformed cursor")
	}
	ts := raw[:idx]
	seq, err := strconv.ParseInt(raw[idx+1:], 10, 64)
	if err != nil {
		return "", 0, fmt.Errorf("malformed cursor seq")
	}
	if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
		return "", 0, fmt.Errorf("malformed cursor timestamp")
	}
	return ts, seq, nil
}

var (
	timelineTokenListPattern    = regexp.MustCompile(`^[a-z0-9_,-]*$`)
	timelinePriorityListPattern = regexp.MustCompile(`^[a-z,]*$`)
)

func (s *timelineService) handleList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := timelineDefaultPageSize
	if raw := q.Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			httpError(w, http.StatusBadRequest, "invalid limit")
			return
		}
		limit = min(parsed, timelineMaxPageSize)
	}
	sources := strings.TrimSpace(q.Get("sources"))
	kinds := strings.TrimSpace(q.Get("kinds"))
	if !timelineTokenListPattern.MatchString(sources) || !timelineTokenListPattern.MatchString(kinds) {
		httpError(w, http.StatusBadRequest, "invalid sources/kinds filter")
		return
	}
	priorities := strings.TrimSpace(q.Get("priorities"))
	if !timelinePriorityListPattern.MatchString(priorities) {
		httpError(w, http.StatusBadRequest, "invalid priorities filter")
		return
	}
	cursorTS, cursorSeq, err := parseTimelineCursor(q.Get("before"))
	if err != nil {
		httpError(w, http.StatusBadRequest, err.Error())
		return
	}
	// jump=<RFC3339 or date> starts the page just below a point in time.
	if jump := strings.TrimSpace(q.Get("jump")); jump != "" && q.Get("before") == "" {
		parsed, jerr := parseTimelineJump(jump)
		if jerr != nil {
			httpError(w, http.StatusBadRequest, jerr.Error())
			return
		}
		cursorTS = parsed
	}

	result, err := s.timeline.QueryArgs(r.Context(), timelineListSQL,
		[]any{sources, kinds, priorities, cursorTS, cursorSeq, limit}, limit)
	if err != nil {
		s.logger.ErrorContext(r.Context(), "timeline list query failed", "error", err)
		httpError(w, http.StatusInternalServerError, "timeline query failed")
		return
	}
	items := make([]map[string]any, 0, len(result.Rows))
	env := s.linkEnv(r.Context())
	for _, row := range result.Rows {
		item := timelineItemJSON(row)
		attachDeepLink(item, row, env)
		items = append(items, item)
	}
	response := map[string]any{"items": items, "has_more": len(items) == limit}
	if len(items) == limit {
		last := result.Rows[len(result.Rows)-1]
		response["next_cursor"] = fmt.Sprintf("%v|%v", last["occurred_at"], last["seq"])
	}
	writeJSON(w, response)
}

func parseTimelineJump(raw string) (string, error) {
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02"} {
		if ts, err := time.Parse(layout, raw); err == nil {
			// End of the given instant's day for date-only jumps so the page
			// starts with that day's newest events.
			if layout == "2006-01-02" {
				ts = ts.Add(24 * time.Hour)
			}
			return ts.UTC().Format(time.RFC3339Nano), nil
		}
	}
	return "", fmt.Errorf("invalid jump timestamp")
}

func timelineItemJSON(row map[string]any) map[string]any {
	item := make(map[string]any, len(row))
	for key, value := range row {
		switch key {
		case "source_pk", "metadata":
			if raw, ok := value.(string); ok && raw != "" {
				item[key] = json.RawMessage(raw)
			} else {
				item[key] = json.RawMessage("{}")
			}
		default:
			item[key] = value
		}
	}
	return item
}

// --- sidebar counts -----------------------------------------------------------
//
// The sidebar used to GROUP BY source, kind over the whole timeline: 37 GB of
// heap per call, 332 GB in the 3.5 days to 2026-11-11 and the largest reader
// in the database, and every call pushed the search indexes out of the page
// cache. Its counts are filter-chip labels, so they now come from what
// Postgres already knows:
//
//   - a value common enough to be in the column's most-common-values list is
//     its statistics frequency times the table's row estimate (refreshed by
//     every autoanalyze, ~1.3M changed rows on this table);
//   - a rarer value is counted exactly through an index with the value bound,
//     so it is planned for that value (the smallest MCV entry is ~5k rows, so
//     everything below it is cheap). A rare kind inside a source too large to
//     walk has no count rather than a scan;
//   - oldest/newest are the time index's two endpoints.

// timelineCountStatsSQL returns the planner's statistics for the timeline's
// filter columns: one row per most-common value plus the row estimate.
var timelineCountStatsSQL = `
SELECT s.attname::text AS dimension, m.val AS name,
       round(m.freq * greatest(c.reltuples, 0))::bigint AS count
FROM pg_stats s
JOIN pg_namespace n ON n.nspname = s.schemaname
JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = s.tablename
CROSS JOIN LATERAL unnest(s.most_common_vals::text::text[], s.most_common_freqs) AS m(val, freq)
WHERE c.oid = '` + warehouse.SQLRelation("timeline_events") + `'::regclass
  AND s.attname IN ('source', 'kind', 'priority')
UNION ALL
SELECT 'total', '', greatest(c.reltuples, 0)::bigint
FROM pg_class c
WHERE c.oid = '` + warehouse.SQLRelation("timeline_events") + `'::regclass`

var timelineSourceCountSQL = `
SELECT count(*)::bigint AS count FROM ` + warehouse.SQLRelation("timeline_events") + ` WHERE source = $1`

var timelineSourceKindCountSQL = `
SELECT count(*)::bigint AS count FROM ` + warehouse.SQLRelation("timeline_events") + ` WHERE source = $1 AND kind = $2`

var timelinePriorityCountSQL = `
SELECT count(*)::bigint AS count FROM ` + warehouse.SQLRelation("timeline_events") + `
WHERE priority = $1::` + warehouse.SQLRelation("timeline_priority")

var timelineSpanSQL = `
SELECT min(occurred_at) AS oldest, max(occurred_at) AS newest FROM ` + warehouse.SQLRelation("timeline_events")

var timelineSyncStateSQL = `
SELECT adapter, backfill_done, backfill_cursor_event_ts, backfill_rows, incremental_rows,
       watermark_ingest_ts, last_run_at, last_error
FROM ` + warehouse.SQLRelation("timeline_sync_state") + `
ORDER BY adapter`

// timelineExactKindSourceCeiling bounds the one count that walks heap rows:
// a rare kind inside a source is counted only when the whole source is at
// most this many rows (the slowest such count on 2026-11-11 was 161 ms for a
// 110k-row source).
const timelineExactKindSourceCeiling = 1_000_000

// timelineCountsCacheTTL is how long one set of counts is served. They cost
// tens of milliseconds now; the cache only spares a reloading page.
const timelineCountsCacheTTL = 10 * time.Minute

type timelineFilterCatalogEntry struct {
	source string
	kind   string
}

// The sidebar's filter values. Every one gets a chip even when it has no rows,
// and it is how a rare kind finds the sources to count it in. Keep this list in
// step with the Python timeline adapter registry in
// src/personal_data_warehouse/timeline.py.
var timelineFilterCatalog = []timelineFilterCatalogEntry{
	{source: "android_location", kind: "location"},
	{source: "gmail", kind: "email"},
	{source: "slack", kind: "message"},
	{source: "slack", kind: "file_share"},
	{source: "apple_messages", kind: "message"},
	{source: "whatsapp", kind: "message"},
	{source: "apple_notes", kind: "note_edit"},
	{source: "voice_memos", kind: "voice_memo"},
	{source: "calendar", kind: "event"},
	{source: "google_drive", kind: "file_change"},
	{source: "photos", kind: "photo"},
	{source: "contacts", kind: "contact_update"},
	{source: "contacts", kind: "apple_contact_update"},
	{source: "whoop", kind: "health_cycle"},
	{source: "whoop", kind: "recovery"},
	{source: "whoop", kind: "sleep"},
	{source: "whoop", kind: "workout"},
	{source: "whoop_private", kind: "journal_entry"},
	{source: "whoop_private", kind: "healthspan_update"},
	{source: "whoop_private", kind: "coach_message"},
	{source: "hacker_news", kind: "hn_item"},
	{source: "x", kind: "post"},
	{source: "x", kind: "notification"},
	{source: "x", kind: "follower_event"},
	{source: "x", kind: "post_engagement"},
	{source: "resideo", kind: "thermostat_reading"},
	{source: "comma", kind: "drive"},
	{source: "github", kind: "commit"},
	{source: "github", kind: "issue"},
	{source: "github", kind: "comment"},
	{source: "github", kind: "activity"},
	{source: "intelligence", kind: "bot_message"},
	{source: "intelligence", kind: "channel_message"},
	{source: "browser_history", kind: "visit"},
	{source: "browser_history", kind: "search"},
	{source: "android_notifications", kind: "notification"},
	{source: "android_notifications", kind: "opened"},
	{source: "android_notifications", kind: "notification_action"},
	{source: "android_messages", kind: "message"},
	{source: "screen_timelapse", kind: "screen_capture"},
	{source: "feed", kind: "engagement"},
	{source: "mutations", kind: "mutation"},
	{source: "mutations", kind: "mutation_request"},
	{source: "warehouse", kind: "enrichment_run"},
	{source: "finance", kind: "transaction"},
	{source: "finance", kind: "balance_observation"},
	{source: "finance", kind: "document"},
	{source: "scans", kind: "scan"},
	{source: "muse", kind: "muse_file"},
	{source: "chatgpt", kind: "agent_session"},
	{source: "claude_code", kind: "agent_session"},
	{source: "claude_desktop", kind: "agent_session"},
	{source: "claude_duet", kind: "agent_session"},
	{source: "codex", kind: "agent_session"},
	{source: "openclaw", kind: "agent_session"},
	{source: "pi", kind: "agent_session"},
	{source: "muse_code", kind: "agent_session"},
	{source: "argon", kind: "agent_session"},
	{source: "muse", kind: "agent_session"},
	{source: "intelligence", kind: "agent_session"},
	{source: "chatgpt", kind: "agent_turn"},
	{source: "claude_code", kind: "agent_turn"},
	{source: "claude_desktop", kind: "agent_turn"},
	{source: "claude_duet", kind: "agent_turn"},
	{source: "codex", kind: "agent_turn"},
	{source: "openclaw", kind: "agent_turn"},
	{source: "pi", kind: "agent_turn"},
	{source: "muse_code", kind: "agent_turn"},
	{source: "argon", kind: "agent_turn"},
	{source: "muse", kind: "agent_turn"},
	{source: "intelligence", kind: "agent_turn"},
}

// Timeline priority tiers (the timeline_priority enum labels), highest
// attention first. 'unclassified' is intentionally omitted: every adapter emits
// a real tier, so it only appears transiently on not-yet-synced rows and never
// needs a sidebar filter chip.
var timelinePriorityCatalog = warehouse.TimelinePriorityTierNames()

// handleSources serves the sidebar's filter counts, the timeline's span and
// the adapters' sync state. See timelineCountStatsSQL for why the counts are
// statistics and index counts rather than an aggregate.
func (s *timelineService) handleSources(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	cached := s.sourcesPayload
	fresh := cached != nil && time.Since(s.sourcesFetched) < timelineCountsCacheTTL
	s.mu.Unlock()
	if fresh && r.URL.Query().Get("refresh") == "" {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(cached)
		return
	}
	// Single flight: requests that arrive while a rebuild runs share it
	// rather than each running the count queries. The rebuild is detached
	// from any one caller, so a reader that disconnects cannot fail the rest.
	shared, err, _ := s.sourcesFlight.Do("sources", func() (any, error) {
		payload, err := s.buildSourcesPayload(context.WithoutCancel(r.Context()))
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.sourcesPayload = payload
		s.sourcesFetched = time.Now()
		s.mu.Unlock()
		return payload, nil
	})
	if err != nil {
		// Stale counts beat an empty sidebar: serve the last good payload.
		if cached != nil {
			s.logger.WarnContext(r.Context(), "timeline sources refresh failed; serving the cached counts", "error", err)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(cached)
			return
		}
		s.logger.ErrorContext(r.Context(), "timeline sources query failed", "error", err)
		httpError(w, http.StatusInternalServerError, "timeline sources query failed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(shared.([]byte))
}

// timelineCount is one filter chip's count: nil when it is not known.
type timelineCount struct {
	count     *int64
	estimated bool
}

func (s *timelineService) exactCount(ctx context.Context, statement string, args ...any) (int64, error) {
	result, err := s.timeline.QueryArgs(ctx, statement, args, 1)
	if err != nil {
		return 0, err
	}
	if len(result.Rows) == 0 {
		return 0, nil
	}
	return timelineInt64(result.Rows[0]["count"]), nil
}

func timelineInt64(value any) int64 {
	switch v := value.(type) {
	case int64:
		return v
	case int32:
		return int64(v)
	case int:
		return int64(v)
	case float64:
		return int64(v)
	case string:
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	}
	return 0
}

func (s *timelineService) buildSourcesPayload(ctx context.Context) ([]byte, error) {
	stats, err := s.timeline.QueryArgs(ctx, timelineCountStatsSQL, nil, 10000)
	if err != nil {
		return nil, fmt.Errorf("timeline statistics: %w", err)
	}
	common := map[string]map[string]int64{"source": {}, "kind": {}, "priority": {}}
	var total int64
	for _, row := range stats.Rows {
		dimension, name := fmt.Sprint(row["dimension"]), fmt.Sprint(row["name"])
		if dimension == "total" {
			total = timelineInt64(row["count"])
			continue
		}
		if values, ok := common[dimension]; ok {
			values[name] = timelineInt64(row["count"])
		}
	}

	// Every catalog value gets a chip, plus any common value the catalog
	// does not list yet.
	var sourceNames, kindNames []string
	seenSource, seenKind := map[string]bool{}, map[string]bool{}
	for _, entry := range timelineFilterCatalog {
		if !seenSource[entry.source] {
			seenSource[entry.source] = true
			sourceNames = append(sourceNames, entry.source)
		}
		if !seenKind[entry.kind] {
			seenKind[entry.kind] = true
			kindNames = append(kindNames, entry.kind)
		}
	}
	for _, name := range sortedKeys(common["source"]) {
		if !seenSource[name] {
			seenSource[name] = true
			sourceNames = append(sourceNames, name)
		}
	}
	for _, name := range sortedKeys(common["kind"]) {
		if !seenKind[name] {
			seenKind[name] = true
			kindNames = append(kindNames, name)
		}
	}

	sources := make(map[string]timelineCount, len(sourceNames))
	for _, name := range sourceNames {
		if n, ok := common["source"][name]; ok {
			sources[name] = timelineCount{count: &n, estimated: true}
			continue
		}
		n, err := s.exactCount(ctx, timelineSourceCountSQL, name)
		if err != nil {
			return nil, fmt.Errorf("count source %s: %w", name, err)
		}
		sources[name] = timelineCount{count: &n}
	}

	kinds := make(map[string]timelineCount, len(kindNames))
	for _, name := range kindNames {
		if n, ok := common["kind"][name]; ok {
			kinds[name] = timelineCount{count: &n, estimated: true}
			continue
		}
		var sum int64
		known := true
		for _, entry := range timelineFilterCatalog {
			if entry.kind != name {
				continue
			}
			size := sources[entry.source].count
			if size == nil || *size > timelineExactKindSourceCeiling {
				known = false
				break
			}
			if *size == 0 {
				continue
			}
			n, err := s.exactCount(ctx, timelineSourceKindCountSQL, entry.source, name)
			if err != nil {
				return nil, fmt.Errorf("count kind %s in %s: %w", name, entry.source, err)
			}
			sum += n
		}
		if known {
			kinds[name] = timelineCount{count: &sum}
		} else {
			kinds[name] = timelineCount{}
		}
	}

	priorities := make([]map[string]any, 0, len(timelinePriorityCatalog))
	for _, name := range timelinePriorityCatalog {
		if n, ok := common["priority"][name]; ok {
			priorities = append(priorities, map[string]any{"priority": name, "count": n, "estimated": true})
			continue
		}
		n, err := s.exactCount(ctx, timelinePriorityCountSQL, name)
		if err != nil {
			return nil, fmt.Errorf("count priority %s: %w", name, err)
		}
		priorities = append(priorities, map[string]any{"priority": name, "count": n, "estimated": false})
	}

	span, err := s.timeline.QueryArgs(ctx, timelineSpanSQL, nil, 1)
	if err != nil {
		return nil, fmt.Errorf("timeline span: %w", err)
	}
	var oldest, newest any
	if len(span.Rows) > 0 {
		oldest, newest = span.Rows[0]["oldest"], span.Rows[0]["newest"]
	}
	syncRows, err := s.timeline.QueryArgs(ctx, timelineSyncStateSQL, nil, 1000)
	if err != nil {
		return nil, fmt.Errorf("sync state: %w", err)
	}

	return json.Marshal(map[string]any{
		"sources":    timelineCountRows("source", sourceNames, sources),
		"kinds":      timelineCountRows("kind", kindNames, kinds),
		"priorities": priorities,
		"total":      total,
		"oldest":     oldest,
		"newest":     newest,
		"sync":       nonNilRows(syncRows.Rows),
	})
}

func timelineCountRows(key string, names []string, counts map[string]timelineCount) []map[string]any {
	rows := make([]map[string]any, 0, len(names))
	for _, name := range names {
		count := counts[name]
		row := map[string]any{key: name, "count": nil, "estimated": count.estimated}
		if count.count != nil {
			row["count"] = *count.count
		}
		rows = append(rows, row)
	}
	return rows
}

func sortedKeys(values map[string]int64) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func nonNilRows(rows []map[string]any) []map[string]any {
	if rows == nil {
		return []map[string]any{}
	}
	return rows
}

// --- item detail ---------------------------------------------------------------

var timelineIdentifierPattern = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// timelineChildQuery surfaces a "detail"-classified table's rows inside its
// parent event's inspector. Keep in sync with TIMELINE_TABLE_COVERAGE in
// src/personal_data_warehouse/timeline.py.
type timelineChildQuery struct {
	name     string
	params   []string
	pageSize int
	sql      string
}

var timelineChildQueries = map[string][]timelineChildQuery{
	"gmail_messages": {
		{
			name:   "attachments",
			params: []string{"account", "message_id"},
			sql: `SELECT part_id, filename, mime_type, size, storage_status, storage_file_id, content_sha256
			      FROM ` + warehouse.SQLRelation("gmail_attachments") + ` WHERE account = $1 AND message_id = $2
			      ORDER BY part_id`,
		},
		{
			name:   "attachment_enrichments",
			params: []string{"account", "message_id"},
			sql: `SELECT e.content_sha256, e.ai_model, left(e.text, 4000) AS text
			      FROM ` + warehouse.SQLRelation("file_attachment_enrichments") + ` e
			      JOIN ` + warehouse.SQLRelation("gmail_attachments") + ` a ON a.content_sha256 = e.content_sha256
			      WHERE a.account = $1 AND a.message_id = $2 ORDER BY e.updated_at DESC`,
		},
	},
	"slack_messages": {
		{
			// The per-emoji roll-up, which the reactor list below cannot show:
			// one production message carries 1,043 reaction rows, so a page of
			// 50 reactors is 50 rows of the single most-used emoji and says
			// nothing about the other twenty. This is ~one row per emoji.
			//
			// reaction_count is Slack's own total and is authoritative;
			// reactors_known is how many of those reactors we actually have a
			// row for, because Slack truncates a reaction's users[] list at
			// ~50. Measured across the 2,172,849 (message, emoji) groups in
			// production the two agree 816 times short of it — rare, but it is
			// always the popular message someone asks about, so the two
			// numbers are reported separately instead of implying we know all
			// 452 people who hit :upvote:.
			name:   "reaction_summary",
			params: []string{"account", "team_id", "conversation_id", "message_ts"},
			sql: `SELECT reaction_name, max(reaction_count) AS reaction_count,
			             count(*) AS reactors_known
			      FROM ` + warehouse.SQLRelation("slack_message_reactions") + `
			      WHERE account = $1 AND team_id = $2 AND conversation_id = $3 AND message_ts = $4
			        AND is_deleted = 0
			      GROUP BY reaction_name
			      ORDER BY max(reaction_count) DESC, reaction_name`,
		},
		{
			// One row per (emoji, reactor). Slack keeps three different names
			// per user and in this corpus they genuinely disagree: real_name
			// is a legal-ish full name, name is an unrelated login handle, and
			// display_name is a self-chosen nickname. Rows exist where all
			// three differ and where real_name is the least recognisable of
			// them, so all three are reported rather than silently collapsing
			// into whichever one happens to be set.
			//
			// There is no "when": Slack's message payload gives reactions as
			// {name, count, users[]} with no per-user timestamp, so the column
			// does not exist to surface. The parent message's time is the only
			// real-world time available; synced_at is a pipeline stamp and
			// would be a lie if presented as one.
			//
			// Ordered by reaction_count so the first page is the emoji people
			// actually used; alphabetical order made the 50-row page an
			// arbitrary slice.
			name:   "reactions",
			params: []string{"account", "team_id", "conversation_id", "message_ts"},
			sql: `SELECT r.reaction_name, r.reaction_count,
			             COALESCE(NULLIF(u.real_name, ''), r.user_id) AS reacted_by,
			             NULLIF(u.name, '') AS handle,
			             NULLIF(u.display_name, '') AS display_name,
			             u.is_bot, r.user_id
			      FROM ` + warehouse.SQLRelation("slack_message_reactions") + ` r
			      LEFT JOIN ` + warehouse.SQLRelation("slack_users") + ` u
			        ON u.account = r.account AND u.team_id = r.team_id AND u.user_id = r.user_id
			      WHERE r.account = $1 AND r.team_id = $2 AND r.conversation_id = $3 AND r.message_ts = $4
			        AND r.is_deleted = 0
			      ORDER BY r.reaction_count DESC, r.reaction_name, r.user_id`,
		},
		{
			name:   "thread_replies",
			params: []string{"account", "team_id", "conversation_id", "message_ts"},
			sql: `SELECT m.message_ts, m.message_datetime, m.user_id,
			             COALESCE(NULLIF(u.display_name, ''), NULLIF(u.real_name, ''), m.user_id) AS actor,
			             left(m.text, 1000) AS text
			      FROM ` + warehouse.SQLRelation("slack_messages") + ` m
			      LEFT JOIN ` + warehouse.SQLRelation("slack_users") + ` u ON u.account = m.account AND u.team_id = m.team_id AND u.user_id = m.user_id
			      WHERE m.account = $1 AND m.team_id = $2 AND m.conversation_id = $3 AND m.thread_ts = $4
			        AND m.is_deleted = 0
			      ORDER BY m.message_datetime`,
		},
		{
			// slack_files.file_id is a valid /objects/ file id: the app's Slack
			// store fetches it live from the Slack API.
			name:   "files",
			params: []string{"account", "team_id", "conversation_id", "message_ts"},
			sql: `SELECT file_id AS storage_file_id, name AS filename, title, mimetype AS mime_type, size
			      FROM ` + warehouse.SQLRelation("slack_files") + `
			      WHERE account = $1 AND team_id = $2 AND conversation_id = $3 AND message_ts = $4
			        AND is_deleted = 0
			      ORDER BY file_id`,
		},
	},
	"apple_messages": {
		{
			name:   "attachments",
			params: []string{"account", "message_id"},
			sql: `SELECT attachment_id, transfer_name AS filename,
			             COALESCE(NULLIF(content_type, ''), mime_type) AS content_type,
			             mime_type, total_bytes, is_missing,
			             storage_file_id, content_sha256
			      FROM ` + warehouse.SQLRelation("apple_message_attachments") + ` WHERE account = $1 AND message_id = $2
			      ORDER BY attachment_id`,
		},
		{
			name:   "chats",
			params: []string{"account", "message_id"},
			sql: `SELECT c.chat_id, c.display_name, c.chat_identifier, c.style
			      FROM ` + warehouse.SQLRelation("apple_message_chat_messages") + ` cm
			      JOIN ` + warehouse.SQLRelation("apple_message_chats") + ` c
			        ON c.account = cm.account AND c.chat_id = cm.chat_id
			      WHERE cm.account = $1 AND cm.message_id = $2
			      ORDER BY c.display_name, c.chat_id`,
		},
		{
			name:   "attachment_enrichments",
			params: []string{"account", "message_id"},
			sql: `SELECT e.content_sha256, e.ai_model, left(e.text, 4000) AS text
			      FROM ` + warehouse.SQLRelation("file_attachment_enrichments") + ` e
			      JOIN ` + warehouse.SQLRelation("apple_message_attachments") + ` a
			        ON a.content_sha256 = e.content_sha256
			      WHERE a.account = $1 AND a.message_id = $2
			      ORDER BY e.updated_at DESC`,
		},
	},
	"whatsapp_messages": {
		{
			name:   "media",
			params: []string{"account", "chat_id", "message_id"},
			sql: `SELECT media_type, filename, mime_type, size_bytes, is_missing,
			             storage_file_id, content_sha256
			      FROM ` + warehouse.SQLRelation("whatsapp_media_items") + `
			      WHERE account = $1 AND chat_id = $2 AND message_id = $3 ORDER BY media_type, filename`,
		},
		{
			name:   "attachment_enrichments",
			params: []string{"account", "chat_id", "message_id"},
			sql: `SELECT e.content_sha256, e.ai_model, left(e.text, 4000) AS text
			      FROM ` + warehouse.SQLRelation("file_attachment_enrichments") + ` e
			      JOIN ` + warehouse.SQLRelation("whatsapp_media_items") + ` m
			        ON m.content_sha256 = e.content_sha256
			      WHERE m.account = $1 AND m.chat_id = $2 AND m.message_id = $3
			      ORDER BY e.updated_at DESC`,
		},
	},
	"ai_conversation_events": {
		{
			name:     "events",
			params:   []string{"source", "session_id"},
			pageSize: 100,
			sql: `SELECT seq, occurred_at, role, event_type, tool_name, left(text, 700) AS text
			      FROM ` + warehouse.SQLRelation("ai_conversation_events") + ` WHERE source = $1 AND session_id = $2
			      ORDER BY seq`,
		},
	},
	"apple_note_revisions": {
		{
			name:   "attachments",
			params: []string{"account", "note_id", "revision_id"},
			sql: `SELECT attachment_id, filename, content_type, size_bytes, is_missing, storage_file_id
			      FROM ` + warehouse.SQLRelation("apple_note_attachments") + `
			      WHERE account = $1 AND note_id = $2 AND revision_id = $3 ORDER BY attachment_id`,
		},
	},
	// Voice drill-down hangs off the MART, because that is what the single
	// voice adapter records as source_table. Every query is scoped by source
	// as well: the derived tables serve every voice source and a recording_id
	// is unique only inside its own source.
	"marts_voice_memos_recordings": {
		{
			name:   "enrichments",
			params: []string{"source", "account", "recording_id"},
			sql: `SELECT provider, model, status, title, left(summary, 4000) AS summary,
			             action_items_json, calendar_event_id
			      FROM ` + warehouse.SQLRelation("apple_voice_memos_enrichments") + `
			      WHERE source = $1 AND account = $2 AND recording_id = $3 ORDER BY created_at DESC`,
		},
		{
			name:   "transcription_runs",
			params: []string{"source", "account", "recording_id"},
			sql: `SELECT provider, model, status, requested_at, completed_at, left(error, 500) AS error
			      FROM ` + warehouse.SQLRelation("apple_voice_memos_transcription_runs") + `
			      WHERE source = $1 AND account = $2 AND recording_id = $3 ORDER BY requested_at DESC`,
		},
		{
			name:     "transcript_segments",
			params:   []string{"source", "account", "recording_id"},
			pageSize: 100,
			sql: `SELECT segment_index, speaker_label, start_ms, end_ms, left(text, 700) AS text
			      FROM ` + warehouse.SQLRelation("apple_voice_memos_transcript_segments") + `
			      WHERE source = $1 AND account = $2 AND recording_id = $3 ORDER BY segment_index`,
		},
		{
			// Alice ships per-recording artifacts (the transcript page, the
			// audio); an Apple row simply has none, so this returns nothing
			// rather than needing a second source_table.
			name:   "artifacts",
			params: []string{"account", "recording_id"},
			sql: `SELECT artifact_id, kind, filename, content_type, size_bytes,
			             content_sha256, storage_file_id
			      FROM ` + warehouse.SQLRelation("alice_voice_recording_artifacts") + `
			      WHERE account = $1 AND recording_id = $2 ORDER BY kind, artifact_id`,
		},
	},
	"google_drive_files": {
		{
			name:   "extracted_texts",
			params: []string{"account", "file_id"},
			sql: `SELECT extractor, char_count, truncated, left(text, 4000) AS text
			      FROM ` + warehouse.SQLRelation("google_drive_file_texts") + `
			      WHERE account = $1 AND file_id = $2 ORDER BY extractor`,
		},
	},
	"photo_assets": {
		{
			// Every rendition of the logical photo across sources; rows carry
			// storage_file_id + mime_type so attachMedia signs inline URLs.
			name:   "renditions",
			params: []string{"photo_id"},
			sql: `SELECT source, source_native_id, role, filename, mime_type, size_bytes,
			             width, height, content_sha256, storage_file_id, match_method, match_score
			      FROM ` + warehouse.SQLRelation("photo_files") + `
			      WHERE photo_id = $1 ORDER BY source, role`,
		},
		{
			name:   "enrichments",
			params: []string{"photo_id"},
			sql: `SELECT e.content_sha256, e.ai_model, left(e.text, 4000) AS text
			      FROM ` + warehouse.SQLRelation("file_attachment_enrichments") + ` e
			      JOIN ` + warehouse.SQLRelation("photo_assets") + ` a
			        ON e.content_sha256 IN (a.thumbnail_content_sha256, a.best_file_sha256)
			      WHERE a.photo_id = $1 AND e.text != '' ORDER BY e.updated_at DESC`,
		},
	},
	"upstream_mutations": {
		{
			name:   "events",
			params: []string{"id"},
			sql: `SELECT event_index, event_type, actor_type, actor_id, created_at,
			             left(event_json::text, 2000) AS event_json
			      FROM ` + warehouse.SQLRelation("upstream_mutation_events") + ` WHERE mutation_id = $1
			      ORDER BY event_index`,
		},
	},
	"upstream_mutation_requests": {
		{
			name:   "events",
			params: []string{"id"},
			sql: `SELECT event_index, event_type, actor_type, actor_id, created_at,
			             left(event_json::text, 2000) AS event_json
			      FROM ` + warehouse.SQLRelation("upstream_mutation_request_events") + ` WHERE request_id = $1
			      ORDER BY event_index`,
		},
	},
	"agent_runs": {
		{
			name:   "tool_calls",
			params: []string{"run_id"},
			sql: `SELECT event_index, tool_name, started_at, completed_at, left(error, 500) AS error
			      FROM ` + warehouse.SQLRelation("agent_run_tool_calls") + ` WHERE run_id = $1 ORDER BY event_index`,
		},
		{
			name:   "events",
			params: []string{"run_id"},
			sql: `SELECT event_index, stream, event_type, created_at, left(text, 700) AS text
			      FROM ` + warehouse.SQLRelation("agent_run_events") + ` WHERE run_id = $1 ORDER BY event_index`,
		},
	},
	"finance_transactions": {
		{
			name:   "source_links",
			params: []string{"transaction_id"},
			sql: `SELECT source, source_row_key, match_method, match_score, created_at
			      FROM ` + warehouse.SQLRelation("finance_transaction_links") + `
			      WHERE transaction_id = $1 ORDER BY source, source_row_key`,
		},
	},
	"finance_observations": {},
	"manual_finance_documents": {
		{
			name:   "extractions",
			params: []string{"source_native_id"},
			sql: `SELECT ai_provider, ai_model, ai_prompt_version, status, error,
			             document_type, institution, account_name_hint, account_mask,
			             period_start, period_end, currency, closing_balance,
			             left(summary, 4000) AS summary, uncertainties_json,
			             ai_processed_at, created_at
			      FROM ` + warehouse.SQLRelation("manual_finance_extractions") + `
			      WHERE content_sha256 = $1 ORDER BY created_at DESC`,
		},
	},
	"slack_files":      {},
	"calendar_events":  {},
	"contact_cards":    {},
	"whoop_cycles":     {},
	"whoop_recoveries": {},
	"whoop_sleeps":     {},
	"whoop_workouts":   {},
}

var timelineItemSQL = `
SELECT adapter, event_id, source, kind, priority, occurred_at, end_ts, actor, title, snippet, context,
       source_table, source_pk::text AS source_pk, metadata::text AS metadata, seq,
       ingest_ts, first_seen_at, updated_at
FROM ` + warehouse.SQLRelation("timeline_events") + `
WHERE adapter = $1 AND event_id = $2`

type timelineChildPage struct {
	Rows       []map[string]any `json:"rows"`
	HasMore    bool             `json:"has_more"`
	NextOffset int              `json:"next_offset"`
}

func timelineSourcePointer(row map[string]any) (string, map[string]any) {
	sourceTable, _ := row["source_table"].(string)
	pkRaw, _ := row["source_pk"].(string)
	pk := map[string]any{}
	if err := json.Unmarshal([]byte(pkRaw), &pk); err != nil {
		pk = map[string]any{}
	}
	return sourceTable, pk
}

func timelineChildByName(children []timelineChildQuery, name string) (timelineChildQuery, bool) {
	for _, child := range children {
		if child.name == name {
			return child, true
		}
	}
	return timelineChildQuery{}, false
}

func timelineChildArgs(child timelineChildQuery, pk map[string]any) ([]any, bool) {
	args := make([]any, 0, len(child.params))
	for _, param := range child.params {
		value, ok := pk[param]
		if !ok {
			return nil, false
		}
		args = append(args, value)
	}
	return args, true
}

func (s *timelineService) fetchChildPage(
	ctx context.Context,
	child timelineChildQuery,
	pk map[string]any,
	offset int,
) (timelineChildPage, error) {
	args, ok := timelineChildArgs(child, pk)
	if !ok {
		return timelineChildPage{}, fmt.Errorf("source primary key is missing fields for %s", child.name)
	}
	pageSize := child.pageSize
	if pageSize <= 0 {
		pageSize = 50
	}
	limitParam := len(args) + 1
	offsetParam := len(args) + 2
	statement := fmt.Sprintf("%s LIMIT $%d OFFSET $%d", child.sql, limitParam, offsetParam)
	args = append(args, pageSize+1, offset)
	result, err := s.source.QueryArgs(ctx, statement, args, pageSize+1)
	if err != nil {
		return timelineChildPage{}, err
	}
	hasMore := len(result.Rows) > pageSize
	rows := result.Rows
	if hasMore {
		rows = rows[:pageSize]
	}
	for _, row := range rows {
		s.attachMedia(row)
	}
	return timelineChildPage{
		Rows:       nonNilRows(rows),
		HasMore:    hasMore,
		NextOffset: offset + len(rows),
	}, nil
}

func (s *timelineService) handleItem(w http.ResponseWriter, r *http.Request) {
	adapter := r.URL.Query().Get("adapter")
	eventID := r.URL.Query().Get("event_id")
	if adapter == "" || eventID == "" {
		httpError(w, http.StatusBadRequest, "adapter and event_id are required")
		return
	}
	result, err := s.timeline.QueryArgs(r.Context(), timelineItemSQL, []any{adapter, eventID}, 1)
	if err != nil {
		s.logger.ErrorContext(r.Context(), "timeline item query failed", "error", err)
		httpError(w, http.StatusInternalServerError, "timeline item query failed")
		return
	}
	if len(result.Rows) == 0 {
		// A link saved before its adapter's event_id changed shape:
		// timeline.context() knows the event by the old id too. It raises for
		// an id nothing has, which is this request's 404.
		old, oldErr := s.timeline.QueryArgs(r.Context(), timelineContextSQL, []any{adapter + ":" + eventID, 0, 0}, 1)
		if oldErr == nil && len(old.Rows) == 1 {
			eventID, _ = old.Rows[0]["event_id"].(string)
			result, err = s.timeline.QueryArgs(r.Context(), timelineItemSQL, []any{adapter, eventID}, 1)
			if err != nil {
				s.logger.ErrorContext(r.Context(), "timeline item query failed", "error", err)
				httpError(w, http.StatusInternalServerError, "timeline item query failed")
				return
			}
		} else if oldErr != nil && !strings.Contains(oldErr.Error(), "no timeline event for ref") {
			s.logger.ErrorContext(r.Context(), "timeline item query failed", "error", oldErr)
			httpError(w, http.StatusInternalServerError, "timeline item query failed")
			return
		}
	}
	if len(result.Rows) == 0 {
		httpError(w, http.StatusNotFound, "timeline item not found")
		return
	}
	row := result.Rows[0]
	item := timelineItemJSON(row)
	attachDeepLink(item, row, s.linkEnv(r.Context()))
	sourceTable, pk := timelineSourcePointer(row)
	// Rows written before a catalog rename still carry the historical token.
	sourceTable = warehouse.CurrentSourceTable(sourceTable)

	response := map[string]any{"item": item}
	// The surrounding stream (the channel/chat/thread around a message, the
	// neighboring turns of a session, the same calendar's adjacent events)
	// is what makes one row readable; ship the default window inline so the
	// inspector opens with it rather than after a second round trip.
	if contextPage, ctxErr := s.fetchContext(r.Context(), adapter, eventID, timelineContextDefaultWindow, timelineContextDefaultWindow); ctxErr != nil {
		response["context_error"] = ctxErr.Error()
	} else {
		response["context"] = contextPage
	}
	children, known := timelineChildQueries[sourceTable]
	if !known {
		// A source table the UI does not know children for yet; still return
		// the timeline row and the raw source row below when possible.
		s.logger.WarnContext(r.Context(), "timeline item for unmapped source table", "source_table", sourceTable)
	}

	// The AI-conversation entry point is a cross-source union view, so it has
	// no single source row to fetch — only the child event page below.
	if timelineIdentifierPattern.MatchString(sourceTable) && sourceTable != "ai_conversation_events" {
		if sourceRow, srcErr := s.fetchSourceRow(r.Context(), sourceTable, pk); srcErr != nil {
			response["source_row_error"] = srcErr.Error()
		} else {
			response["source_row"] = sourceRow
		}
	}

	childResults := map[string]any{}
	childMetadata := map[string]any{}
	for _, child := range children {
		if _, ok := timelineChildArgs(child, pk); !ok {
			continue
		}
		page, childErr := s.fetchChildPage(r.Context(), child, pk, 0)
		if childErr != nil {
			childResults[child.name] = map[string]any{"error": childErr.Error()}
			continue
		}
		childResults[child.name] = page.Rows
		childMetadata[child.name] = map[string]any{
			"has_more":    page.HasMore,
			"next_offset": page.NextOffset,
		}
	}
	response["children"] = childResults
	response["children_meta"] = childMetadata
	if media := s.itemMedia(sourceTable, response["source_row"]); media != nil {
		response["item_media"] = media
	}
	writeJSON(w, response)
}

// --- conversation context ---------------------------------------------------

const (
	timelineContextDefaultWindow = 15
	// timeline.context() itself clamps to 50 a side.
	timelineContextMaxWindow = 50
)

var timelineContextSQL = `
SELECT adapter, event_id, source, kind, priority, occurred_at, end_ts, actor, title, snippet, context,
       source_table, source_pk::text AS source_pk, metadata::text AS metadata, seq
FROM ` + warehouse.SQLRelation("timeline_context") + `($1, $2, $3)
ORDER BY occurred_at, seq`

type timelineContextPage struct {
	Items  []map[string]any `json:"items"`
	Before int              `json:"before"`
	After  int              `json:"after"`
}

// fetchContext reads the (source, context) stream around one event through
// timeline.context(), the same function agents call in SQL, and flags the
// anchor row so a UI can scroll to it.
func (s *timelineService) fetchContext(ctx context.Context, adapter, eventID string, before, after int) (timelineContextPage, error) {
	before = max(0, min(before, timelineContextMaxWindow))
	after = max(0, min(after, timelineContextMaxWindow))
	ref := adapter + ":" + eventID
	result, err := s.timeline.QueryArgs(ctx, timelineContextSQL, []any{ref, before, after}, before+after+1)
	if err != nil {
		return timelineContextPage{}, err
	}
	env := s.linkEnv(ctx)
	items := make([]map[string]any, 0, len(result.Rows))
	for _, row := range result.Rows {
		item := timelineItemJSON(row)
		attachDeepLink(item, row, env)
		if a, _ := row["adapter"].(string); a == adapter {
			if e, _ := row["event_id"].(string); e == eventID {
				item["is_anchor"] = true
			}
		}
		items = append(items, item)
	}
	return timelineContextPage{Items: items, Before: before, After: after}, nil
}

func parseContextWindow(raw string, fallback int) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("before/after must be non-negative integers")
	}
	return parsed, nil
}

func (s *timelineService) handleItemContext(w http.ResponseWriter, r *http.Request) {
	adapter := r.URL.Query().Get("adapter")
	eventID := r.URL.Query().Get("event_id")
	if adapter == "" || eventID == "" {
		httpError(w, http.StatusBadRequest, "adapter and event_id are required")
		return
	}
	before, err := parseContextWindow(r.URL.Query().Get("before"), timelineContextDefaultWindow)
	if err != nil {
		httpError(w, http.StatusBadRequest, err.Error())
		return
	}
	after, err := parseContextWindow(r.URL.Query().Get("after"), timelineContextDefaultWindow)
	if err != nil {
		httpError(w, http.StatusBadRequest, err.Error())
		return
	}
	page, err := s.fetchContext(r.Context(), adapter, eventID, before, after)
	if err != nil {
		if strings.Contains(err.Error(), "no timeline event for ref") {
			httpError(w, http.StatusNotFound, "timeline item not found")
			return
		}
		s.logger.ErrorContext(r.Context(), "timeline context query failed", "error", err)
		httpError(w, http.StatusInternalServerError, "timeline context query failed")
		return
	}
	writeJSON(w, page)
}

func (s *timelineService) handleItemChildren(w http.ResponseWriter, r *http.Request) {
	adapter := r.URL.Query().Get("adapter")
	eventID := r.URL.Query().Get("event_id")
	childName := r.URL.Query().Get("child")
	if adapter == "" || eventID == "" || childName == "" {
		httpError(w, http.StatusBadRequest, "adapter, event_id, and child are required")
		return
	}
	offset := 0
	if raw := r.URL.Query().Get("offset"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			httpError(w, http.StatusBadRequest, "offset must be a non-negative integer")
			return
		}
		offset = parsed
	}
	result, err := s.timeline.QueryArgs(r.Context(), timelineItemSQL, []any{adapter, eventID}, 1)
	if err != nil {
		s.logger.ErrorContext(r.Context(), "timeline item query failed", "error", err)
		httpError(w, http.StatusInternalServerError, "timeline item query failed")
		return
	}
	if len(result.Rows) == 0 {
		httpError(w, http.StatusNotFound, "timeline item not found")
		return
	}
	sourceTable, pk := timelineSourcePointer(result.Rows[0])
	// Same normalization handleItem does. Without it a row still carrying a
	// pre-rename source_table returns its children on the first page and then
	// 404s on "load more", which is the confusing half-failure rather than a
	// clean one.
	sourceTable = warehouse.CurrentSourceTable(sourceTable)
	child, ok := timelineChildByName(timelineChildQueries[sourceTable], childName)
	if !ok {
		httpError(w, http.StatusNotFound, "timeline child collection not found")
		return
	}
	page, err := s.fetchChildPage(r.Context(), child, pk, offset)
	if err != nil {
		s.logger.ErrorContext(r.Context(), "timeline child query failed", "error", err)
		httpError(w, http.StatusInternalServerError, "timeline child query failed")
		return
	}
	writeJSON(w, page)
}

// attachMedia decorates a row that references a stored blob with a signed
// download URL and a coarse render kind for the UI.
func (s *timelineService) attachMedia(row map[string]any) {
	fileID, _ := row["storage_file_id"].(string)
	if fileID == "" {
		return
	}
	if missing, ok := row["is_missing"].(int64); ok && missing != 0 {
		return
	}
	url := s.media.signURL(fileID)
	if url == "" {
		return
	}
	contentType := ""
	// content_type is the normalized value for sources such as iMessage;
	// prefer it over a generic provider mime_type fallback.
	for _, key := range []string{"content_type", "mime_type", "mimetype"} {
		if value, ok := row[key].(string); ok && value != "" {
			contentType = value
			break
		}
	}
	row["media_url"] = url
	row["media_kind"] = timelineMediaKind(contentType)
}

func timelineMediaKind(contentType string) string {
	switch {
	case strings.HasPrefix(contentType, "image/"):
		return "image"
	case strings.HasPrefix(contentType, "audio/"):
		return "audio"
	case strings.HasPrefix(contentType, "video/"):
		return "video"
	case contentType == "application/pdf":
		return "pdf"
	default:
		return "file"
	}
}

// itemMedia surfaces the event's own blob (a voice memo's audio, a Slack
// file share's file, a Drive file's stored copy) from the fetched source row.
var timelineItemMediaColumns = map[string][2]string{
	"marts_voice_memos_recordings": {"storage_file_id", "content_type"},
	"manual_finance_documents":     {"storage_file_id", "mime_type"},
	"scan_documents":               {"storage_file_id", "mime_type"},
	"slack_files":                  {"file_id", "mimetype"},
	"google_drive_files":           {"storage_file_id", "mime_type"},
	"photo_assets":                 {"thumbnail_storage_file_id", "thumbnail_content_type"},
}

func (s *timelineService) itemMedia(sourceTable string, sourceRow any) map[string]any {
	columns, ok := timelineItemMediaColumns[sourceTable]
	if !ok {
		return nil
	}
	raw, ok := sourceRow.(json.RawMessage)
	if !ok {
		return nil
	}
	var row map[string]any
	if err := json.Unmarshal(raw, &row); err != nil {
		return nil
	}
	fileID, _ := row[columns[0]].(string)
	if fileID == "" {
		return nil
	}
	url := s.media.signURL(fileID)
	if url == "" {
		return nil
	}
	contentType, _ := row[columns[1]].(string)
	filename, _ := row["filename"].(string)
	if filename == "" {
		filename, _ = row["name"].(string)
	}
	return map[string]any{
		"media_url":  url,
		"media_kind": timelineMediaKind(contentType),
		"mime_type":  contentType,
		"filename":   filename,
	}
}

func (s *timelineService) fetchSourceRow(ctx context.Context, table string, pk map[string]any) (json.RawMessage, error) {
	if len(pk) == 0 {
		return nil, fmt.Errorf("no source primary key recorded")
	}
	keys := make([]string, 0, len(pk))
	for key := range pk {
		if !timelineIdentifierPattern.MatchString(key) {
			return nil, fmt.Errorf("invalid source key %q", key)
		}
		keys = append(keys, key)
	}
	// jsonb object keys come back sorted already, but do not rely on it.
	sortStrings(keys)
	clauses := make([]string, 0, len(keys))
	args := make([]any, 0, len(keys))
	rel, ok := warehouse.DrillDownRelation(table)
	if !ok {
		return nil, fmt.Errorf("unknown source table %q", table)
	}
	for i, key := range keys {
		clauses = append(clauses, fmt.Sprintf("%s = $%d", warehouse.QuoteIdent(key), i+1))
		args = append(args, pk[key])
	}
	sql := fmt.Sprintf("SELECT row_to_json(t)::text AS row FROM %s.%s t WHERE %s LIMIT 1",
		warehouse.QuoteIdent(rel.Schema), warehouse.QuoteIdent(rel.Name), strings.Join(clauses, " AND "))
	result, err := s.source.QueryArgs(ctx, sql, args, 1)
	if err != nil {
		return nil, err
	}
	if len(result.Rows) == 0 {
		return nil, fmt.Errorf("source row not found")
	}
	raw, _ := result.Rows[0]["row"].(string)
	truncated, err := truncateJSONStrings([]byte(raw), timelineDetailFieldChars)
	if err != nil {
		return nil, err
	}
	return truncated, nil
}

// truncateJSONStrings caps every string value in a JSON document so a
// multi-megabyte source row (gmail body_html, drive raw metadata) stays
// inspectable without shipping the whole blob to the browser.
func truncateJSONStrings(raw []byte, maxChars int) (json.RawMessage, error) {
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, err
	}
	capped := capJSONStrings(value, maxChars)
	out, err := json.Marshal(capped)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func capJSONStrings(value any, maxChars int) any {
	switch v := value.(type) {
	case string:
		if len(v) > maxChars {
			return v[:maxChars] + "… (truncated)"
		}
		return v
	case map[string]any:
		for key, item := range v {
			v[key] = capJSONStrings(item, maxChars)
		}
		return v
	case []any:
		for i, item := range v {
			v[i] = capJSONStrings(item, maxChars)
		}
		return v
	default:
		return v
	}
}

func sortStrings(values []string) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}

// --- plumbing -------------------------------------------------------------------

func (s *timelineService) registerRoutes(mux *http.ServeMux, requireAuth func(http.Handler) http.Handler) {
	mux.Handle("/api/timeline", requireAuth(http.HandlerFunc(s.handleList)))
	mux.Handle("/api/timeline/sources", requireAuth(http.HandlerFunc(s.handleSources)))
	mux.Handle("/api/timeline/item", requireAuth(http.HandlerFunc(s.handleItem)))
	mux.Handle("/api/timeline/item/children", requireAuth(http.HandlerFunc(s.handleItemChildren)))
	mux.Handle("/api/timeline/item/context", requireAuth(http.HandlerFunc(s.handleItemContext)))
}

func httpError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
