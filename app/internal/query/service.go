package query

import (
	"bytes"
	"cmp"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

type Options struct {
	// ScriptRecorder is installed by server wiring without coupling query to
	// the script worker package (which consumes this service).
	ScriptRecorder any
	MaxRows        int
	MaxFieldChars  int
	Logger         *slog.Logger
	// SearchEmbedder powers the search tool's hybrid mode. Nil means
	// embeddings are unconfigured and hybrid searches fall back to keyword.
	SearchEmbedder Embedder
	// TimingRecorder stores every search's timings (ops.search_request_timings,
	// contract C6). Nil records nothing.
	TimingRecorder TimingRecorder
}

type Runner interface {
	Query(ctx context.Context, sql string, maxRows int) (RawResult, error)
}

type RawResult struct {
	Columns []string
	Rows    []map[string]any
}

type Statement struct {
	Question string
	SQL      string
	// AllowCorrections runs a corrected statement in place of one refused for
	// a name or type with exactly one meaning (correct.go). Set it only when
	// the caller is shown the response's Corrections beside the rows.
	AllowCorrections bool
}

type statementValidationError struct {
	Message      string
	Index        int
	Question     string
	SQL          string
	HasStatement bool
}

func (e statementValidationError) logFields() []any {
	fields := []any{"error", e.Message}
	if e.HasStatement {
		fields = append(fields, "index", e.Index, "question", e.Question, "sql", e.SQL)
	}
	return fields
}

type Service struct {
	runner   Runner
	opts     Options
	logger   *slog.Logger
	embedder Embedder
	// slowSearchThreshold is the C6 line: a search slower than this logs its
	// leg timings beside the host's CPU and I/O pressure. readHostFile reads
	// /proc for that snapshot; tests replace both.
	slowSearchThreshold time.Duration
	// exactLegGrace and exactLegDeadline bound the hybrid literal leg: it is
	// cut at the later of the other legs' answer plus the grace and the
	// search's start plus the deadline; see runHybridSearch. Tests shorten them.
	exactLegGrace    time.Duration
	exactLegDeadline time.Duration
	readHostFile     func(string) ([]byte, error)
	timingRecorder   TimingRecorder
	// now resolves a relative search since (7d); tests pin it.
	now func() time.Time

	// Cached pg_class.reltuples estimates for rawTextScanHint (10m TTL).
	rowEstMu       sync.Mutex
	rowEstCache    map[string]int64
	rowEstCachedAt time.Time
}

type tableRef struct {
	Schema string
	Name   string
}

func (t tableRef) SQLName() string {
	return warehouse.QuoteIdent(t.Schema) + "." + warehouse.QuoteIdent(t.Name)
}

func (t tableRef) DisplayName() string {
	return t.Schema + "." + t.Name
}

func queryableSchemaArraySQL() string {
	schemas := warehouse.QueryableSchemas()
	quoted := make([]string, 0, len(schemas))
	for _, schema := range schemas {
		quoted = append(quoted, warehouse.SQLString(schema))
	}
	return "ARRAY[" + strings.Join(quoted, ",") + "]"
}

type Response struct {
	Results []Result `json:"results"`
}

// FullQueryRowCap is the safety ceiling ExecuteFull applies to a single
// statement. It exists so a stray `SELECT * FROM huge_table` does not stream
// hundreds of millions of rows into a terminal; callers needing more should
// page with LIMIT/OFFSET.
const FullQueryRowCap = 1_000_000

// FullQueryResponse is the response for a SQL tool. Rows holds the
// formatted body (CSV string, JSON array, or NDJSON string depending on
// Format). No caching, no per-field truncation — that's the whole point of
// this surface.
type FullQueryResponse struct {
	Question string `json:"question"`
	SQL      string `json:"sql"`
	// Corrections is set when SQL was refused and the rows answer CorrectedSQL
	// instead: one entry per change. It precedes the rows so that a reader who
	// stops early has seen it.
	Corrections  []string `json:"corrections,omitempty"`
	CorrectedSQL string   `json:"corrected_sql,omitempty"`
	Format       string   `json:"format"`
	ColumnNames  []string `json:"column_names,omitempty"`
	TotalRows    int      `json:"total_rows"`
	Truncated    bool     `json:"truncated,omitempty"`
	Rows         any      `json:"rows,omitempty"`
	Error        string   `json:"error,omitempty"`
	Hint         string   `json:"hint,omitempty"`
}

// FullQueryBatchResponse is the MCP query surface: one bounded, complete
// result per {question, sql} statement. It deliberately has no query_id or
// cursor follow-up contract; query is the single SQL operation on MCP.
type FullQueryBatchResponse struct {
	Results []FullQueryResponse `json:"results"`
}

type Result struct {
	SQL       string     `json:"sql"`
	CSV       string     `json:"csv,omitempty"`
	Error     string     `json:"error,omitempty"`
	Truncated Truncation `json:"truncated,omitempty"`
}

type Truncation struct {
	Rows          bool              `json:"rows,omitempty"`
	MaxRows       int               `json:"max_rows,omitempty"`
	MaxFieldChars int               `json:"max_field_chars,omitempty"`
	Fields        []FieldTruncation `json:"fields,omitempty"`
}

type FieldTruncation struct {
	Row      int    `json:"row"`
	Column   string `json:"column"`
	Returned int    `json:"returned"`
	Total    int    `json:"total"`
}

func (t Truncation) Empty() bool {
	return !t.Rows && len(t.Fields) == 0
}

func (t Truncation) CSV() string {
	rows := make([]map[string]any, 0, 1+len(t.Fields))
	if t.Rows {
		rows = append(rows, map[string]any{
			"type":            "rows",
			"max_rows":        t.MaxRows,
			"max_field_chars": t.MaxFieldChars,
		})
	}
	for _, field := range t.Fields {
		rows = append(rows, map[string]any{
			"type":            "field",
			"row":             field.Row,
			"column":          field.Column,
			"returned":        field.Returned,
			"total":           field.Total,
			"max_rows":        t.MaxRows,
			"max_field_chars": t.MaxFieldChars,
		})
	}
	out, err := rowsToCSV([]string{"type", "row", "column", "returned", "total", "max_rows", "max_field_chars"}, rows)
	if err != nil {
		return ""
	}
	return out
}

func NewService(runner Runner, opts Options) *Service {
	if opts.MaxRows <= 0 {
		opts.MaxRows = 100000
	}
	if opts.MaxFieldChars <= 0 {
		opts.MaxFieldChars = 4000
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		runner: runner, opts: opts, logger: logger.With("component", "query"), embedder: opts.SearchEmbedder,
		slowSearchThreshold: slowSearchThreshold, exactLegGrace: exactLegGrace, exactLegDeadline: exactLegDeadline, readHostFile: os.ReadFile, now: time.Now,
		timingRecorder: opts.TimingRecorder,
	}
}

func normalizeStatements(statements []Statement) ([]Statement, statementValidationError) {
	if len(statements) == 0 {
		return nil, statementValidationError{Message: "queries must contain at least one {question, sql} statement; legacy sql array input is no longer accepted"}
	}
	normalized := make([]Statement, 0, len(statements))
	for i, statement := range statements {
		question := strings.TrimSpace(statement.Question)
		sql := strings.TrimSpace(statement.SQL)
		if question == "" {
			return nil, statementValidationError{
				Message:      fmt.Sprintf("queries[%d].question must be a concise plain-English question this SQL statement is trying to answer", i),
				Index:        i,
				Question:     question,
				SQL:          sql,
				HasStatement: true,
			}
		}
		if sql == "" {
			return nil, statementValidationError{
				Message:      fmt.Sprintf("queries[%d].sql must contain a read-only Postgres SQL statement", i),
				Index:        i,
				Question:     question,
				SQL:          sql,
				HasStatement: true,
			}
		}
		normalized = append(normalized, Statement{Question: question, SQL: sql, AllowCorrections: statement.AllowCorrections})
	}
	return normalized, statementValidationError{}
}

// ExecuteFull runs a single read-only SQL statement and returns the entire
// result formatted as CSV/JSON/NDJSON. It applies no per-field truncation and
// only enforces the FullQueryRowCap safety
// limit. Used by the CLI-only sql tool. The question is a concise
// plain-English description of what the SQL is trying to answer; it is
// required so that server logs always carry the caller's intent alongside
// the SQL, the same way the MCP query tool does.
func (s *Service) ExecuteFull(ctx context.Context, question, sql, format string) FullQueryResponse {
	return s.executeFull(ctx, Statement{Question: question, SQL: sql}, format, FullQueryRowCap, true, "full SQL")
}

// ExecuteFullCorrected is ExecuteFull for a caller that shows the response's
// Corrections: a statement refused for a name or type with exactly one meaning
// is corrected and run (correct.go).
func (s *Service) ExecuteFullCorrected(ctx context.Context, question, sql, format string) FullQueryResponse {
	return s.executeFull(ctx, Statement{Question: question, SQL: sql, AllowCorrections: true}, format, FullQueryRowCap, true, "full SQL")
}

// ExecuteBatchFull is the sole MCP SQL flow. Results are complete (including
// long fields) and bounded by MCP_MAX_ROWS. There is no cursor follow-up
// flow: one call returns the complete bounded result.
func (s *Service) ExecuteBatchFull(
	ctx context.Context, statements []Statement, format string,
) FullQueryBatchResponse {
	statements, validationErr := normalizeStatements(statements)
	if validationErr.Message != "" {
		s.logger.WarnContext(ctx, "query batch rejected", validationErr.logFields()...)
		return FullQueryBatchResponse{Results: []FullQueryResponse{{Error: validationErr.Message}}}
	}
	results := make([]FullQueryResponse, 0, len(statements))
	for _, statement := range statements {
		results = append(results, s.executeFull(
			ctx,
			statement,
			format,
			s.opts.MaxRows,
			false,
			"MCP query",
		))
	}
	return FullQueryBatchResponse{Results: results}
}

func (s *Service) executeFull(
	ctx context.Context,
	statement Statement,
	format string,
	rowCap int,
	truncateAtCap bool,
	logName string,
) FullQueryResponse {
	question := strings.TrimSpace(statement.Question)
	sql := strings.TrimSpace(statement.SQL)
	format = normalizeFormat(format)
	resp := FullQueryResponse{Question: question, SQL: sql, Format: format}
	if question == "" {
		resp.Error = "question must be a concise plain-English question this SQL statement is trying to answer"
		s.logger.WarnContext(ctx, "sql rejected: missing question", "sql", sql)
		return resp
	}
	if sql == "" {
		resp.Error = "sql must be a non-empty Postgres SQL statement"
		return resp
	}
	if err := ValidateReadOnlySQL(sql); err != nil {
		resp.Error = err.Error()
		s.logger.WarnContext(ctx, "sql rejected by read-only validator", "question", question, "sql", sql, "error", resp.Error)
		return resp
	}
	started := time.Now()
	s.logger.InfoContext(ctx, "sql started", "surface", logName, "question", question, "sql", sql, "format", format, "row_cap", rowCap)
	resp.Hint = s.sqlUsageHint(ctx, sql)
	raw, err := s.runner.Query(ctx, sql, rowCap+1)
	if err != nil {
		run := func(corrected string) (RawResult, error) { return s.runner.Query(ctx, corrected, rowCap+1) }
		if !statement.AllowCorrections {
			run = func(corrected string) (RawResult, error) { return s.checkStatement(ctx, corrected) }
		}
		corrected := s.runCorrected(ctx, sql, err, run)
		if corrected.err == nil && statement.AllowCorrections {
			resp.Corrections, resp.CorrectedSQL = corrected.notes, corrected.sql
			raw = corrected.raw
			s.logger.InfoContext(ctx, "sql corrected", "question", question, "sql", sql, "error", err, "corrected_sql", corrected.sql, "corrections", corrected.notes)
			resp.Hint = s.sqlUsageHint(ctx, corrected.sql)
		} else {
			resp.Error = s.queryErrorMessage(ctx, err.Error(), sql) + s.correctionErrorSuffix(ctx, sql, corrected)
		}
	}
	if resp.Error != "" {
		s.logger.ErrorContext(ctx, "sql failed", "question", question, "sql", sql, "error", err, "duration", time.Since(started))
		return resp
	}
	rows := raw.Rows
	if len(rows) > rowCap {
		if !truncateAtCap {
			resp.Error = fmt.Sprintf(
				"query returned more than MCP_MAX_ROWS (%d) rows; add a LIMIT or narrower WHERE clause and re-run the query",
				rowCap,
			)
			return resp
		}
		rows = rows[:rowCap]
		resp.Truncated = true
	}
	resp.ColumnNames = append([]string(nil), raw.Columns...)
	resp.TotalRows = len(rows)
	formatted, err := formatFullRows(raw.Columns, rows, format)
	if err != nil {
		resp.Error = err.Error()
		s.logger.ErrorContext(ctx, "sql encoding failed", "question", question, "sql", sql, "error", err, "duration", time.Since(started))
		return resp
	}
	resp.Rows = formatted
	s.logger.InfoContext(ctx, "sql completed", "question", question, "sql", sql, "rows", len(rows), "truncated", resp.Truncated, "duration", time.Since(started))
	return resp
}

func formatFullRows(columns []string, rows []map[string]any, format string) (any, error) {
	switch format {
	case "json":
		out := make([]map[string]any, len(rows))
		for i, row := range rows {
			copied := make(map[string]any, len(row))
			for k, v := range row {
				copied[k] = v
			}
			out[i] = copied
		}
		return out, nil
	case "ndjson":
		lines := make([]string, 0, len(rows))
		for _, row := range rows {
			data, err := json.Marshal(row)
			if err != nil {
				return nil, err
			}
			lines = append(lines, string(data))
		}
		return strings.Join(lines, "\n"), nil
	default:
		return rowsToCSV(columns, rows)
	}
}

func (s *Service) formatRows(columns []string, rows []map[string]any, start, end int, format string) (any, []FieldTruncation, error) {
	truncatedRows, truncations := s.truncateRowsForOutput(rows[start:end])
	switch format {
	case "json":
		return truncatedRows, truncations, nil
	case "ndjson":
		lines := make([]string, 0, len(truncatedRows))
		for _, row := range truncatedRows {
			data, err := json.Marshal(row)
			if err != nil {
				return nil, nil, err
			}
			lines = append(lines, string(data))
		}
		return strings.Join(lines, "\n"), truncations, nil
	default:
		csvText, err := rowsToCSV(columns, truncatedRows)
		if err != nil {
			return nil, nil, err
		}
		if len(truncations) > 0 {
			data, err := json.Marshal(truncations)
			if err != nil {
				return nil, nil, err
			}
			csvText += "\n# TRUNCATIONS: " + string(data)
		}
		return csvText, truncations, nil
	}
}

func (s *Service) truncateRowsForOutput(rows []map[string]any) ([]map[string]any, []FieldTruncation) {
	out := make([]map[string]any, 0, len(rows))
	var truncations []FieldTruncation
	for rowIndex, row := range rows {
		copied := make(map[string]any, len(row))
		for column, value := range row {
			switch v := value.(type) {
			case string:
				chars := utf8.RuneCountInString(v)
				if chars > s.opts.MaxFieldChars {
					runes := []rune(v)
					copied[column] = string(runes[:s.opts.MaxFieldChars])
					truncations = append(truncations, FieldTruncation{
						Row:      rowIndex,
						Column:   column,
						Returned: s.opts.MaxFieldChars,
						Total:    chars,
					})
				} else {
					copied[column] = v
				}
			default:
				copied[column] = value
			}
		}
		out = append(out, copied)
	}
	return out, truncations
}

func (s *Service) SchemaOverview(ctx context.Context) Response {
	return s.SchemaOverviewFiltered(ctx, "")
}

// schemaFilterRe accepts a schema name or prefix: a layer (`marts`, `base_`)
// or one schema (`marts_finance`).
var schemaFilterRe = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// SchemaOverviewFiltered lists only the schemas matching filter -- an exact
// schema name or a prefix such as a layer (`marts`, `base_`). The full
// overview is 36 KB on MCP; a caller that already knows the domain it is in
// pays for one schema instead, and the conventions preamble is omitted since
// a filtered call has already read it.
func (s *Service) SchemaOverviewFiltered(ctx context.Context, filter string) Response {
	filter = strings.ToLower(strings.TrimSpace(filter))
	if filter != "" && !schemaFilterRe.MatchString(filter) {
		failure := fmt.Sprintf("schema filter %q must be a schema name or prefix such as marts, marts_finance or base_", filter)
		return Response{Results: []Result{{SQL: "schema_overview", Error: failure, CSV: errorCSV(failure)}}}
	}
	showTablesSQL := schemaRelationsSQL() + " ORDER BY table_schema, table_name"
	const currentDatabaseSQL = "SELECT current_database() AS database"
	started := time.Now()
	schemaResult := Result{SQL: "SELECT current_database() + information_schema.tables + SELECT * FROM <each table> LIMIT 3"}
	s.logger.InfoContext(ctx, "schema overview started")

	databaseResult, err := s.runner.Query(ctx, currentDatabaseSQL, 1)
	if err != nil {
		schemaResult.Error = err.Error()
		schemaResult.CSV = errorCSV(schemaResult.Error)
		s.logger.ErrorContext(ctx, "schema overview database lookup failed", "sql", currentDatabaseSQL, "error", err, "duration", time.Since(started))
		return Response{Results: []Result{schemaResult}}
	}
	database := currentDatabaseName(databaseResult)
	if database == "" {
		database = "default"
	}

	tablesResult, err := s.runner.Query(ctx, showTablesSQL, 0)
	if err != nil {
		schemaResult.Error = err.Error()
		schemaResult.CSV = errorCSV(schemaResult.Error)
		s.logger.ErrorContext(ctx, "schema overview table listing failed", "sql", showTablesSQL, "error", err, "duration", time.Since(started))
		return Response{Results: []Result{schemaResult}}
	}
	tables := schemaTableRefs(tablesResult)
	if filter != "" {
		kept := tables[:0]
		for _, table := range tables {
			if table.Schema == filter || strings.HasPrefix(table.Schema, filter) {
				kept = append(kept, table)
			}
		}
		tables = kept
		if len(tables) == 0 {
			failure := fmt.Sprintf("no queryable schema matches %q; run "+discoveryCall("")+" with no filter for the list", filter)
			if strings.Contains(filter, "__") {
				failure = fmt.Sprintf("%q: that is a connection tool; run `pdw describe %s`", filter, filter)
			} else if filter == "ops" {
				failure = "ops is hidden from schema_overview, but the query role reads these ops relations; describe one with " + discoveryCall("ops.<name>") + ": " + strings.Join(hiddenReadableRelationNames(), ", ")
			}
			schemaResult.Error = failure
			schemaResult.CSV = errorCSV(failure)
			return Response{Results: []Result{schemaResult}}
		}
	}
	s.logger.InfoContext(ctx, "schema overview tables listed", "tables", len(tables), "filter", filter)

	facts := s.overviewCatalog(ctx, tables)

	// timeline.events is the one relation whose columns stay inline: every
	// search result hands back a ref into it, so a caller that has to make a
	// second call before it can follow one is paying for the drill-through on
	// every single search.
	timelineColumns := ""
	for _, table := range tables {
		if table.DisplayName() == "timeline.events" {
			timelineColumns = s.describeTable(ctx, table).CSV
			break
		}
	}

	schemaResult.CSV = s.renderOverview(database, tables, facts, timelineColumns, filter == "")
	s.logger.InfoContext(ctx, "schema overview completed", "database", database, "tables", len(tables), "bytes", len(schemaResult.CSV), "duration", time.Since(started))
	return Response{Results: []Result{schemaResult}}
}

// tableRowEstimates returns a map of schema-qualified table name → planner row estimate
// (pg_class.reltuples) for tables in queryable warehouse schemas. Estimates are O(1)
// catalog lookups and never block on a heap scan, so the schema overview can
// expose rough table sizes without forcing clients to write SELECT COUNT(*).
// Views and tables with no estimate yet (never analyzed) are omitted.
func (s *Service) tableRowEstimates(ctx context.Context) map[string]int64 {
	sql := "SELECT n.nspname AS schema, c.relname AS name, c.reltuples::bigint AS row_estimate " +
		"FROM pg_class c " +
		"JOIN pg_namespace n ON n.oid = c.relnamespace " +
		"WHERE n.nspname = ANY(" + queryableSchemaArraySQL() + ") " +
		"AND c.relkind IN ('r', 'p', 'm') " +
		"AND c.reltuples >= 0"
	started := time.Now()
	result, err := s.runner.Query(ctx, sql, 0)
	if err != nil {
		s.logger.WarnContext(ctx, "schema overview row estimate lookup failed", "sql", sql, "error", err, "duration", time.Since(started))
		return nil
	}
	out := make(map[string]int64, len(result.Rows))
	for _, row := range result.Rows {
		schema, _ := row["schema"].(string)
		name, _ := row["name"].(string)
		if schema == "" || name == "" {
			continue
		}
		key := schema + "." + name
		if estimate, ok := int64Value(row["row_estimate"]); ok {
			out[key] = estimate
		}
	}
	s.logger.DebugContext(ctx, "schema overview row estimates loaded", "tables", len(out), "duration", time.Since(started))
	return out
}

// formatRowCount renders an integer with thousands separators (e.g. 1234567 → "1,234,567").
func formatRowCount(n int64) string {
	if n < 0 {
		return "-" + formatRowCount(-n)
	}
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	first := len(s) % 3
	if first == 0 {
		first = 3
	}
	var b strings.Builder
	b.Grow(len(s) + (len(s)-1)/3)
	b.WriteString(s[:first])
	for i := first; i < len(s); i += 3 {
		b.WriteByte(',')
		b.WriteString(s[i : i+3])
	}
	return b.String()
}

// describeTable returns a table's column catalog: a single CSV header row of
// `name (type)` columns and no data rows. The overview deliberately does NOT
// sample row values — at the previous 15-char-per-field truncation the samples
// were close to noise yet were ~45% of the response, pushing the whole overview
// past MCP token limits so callers could not even read it. The column names and
// their exact Postgres types are the part that stops guessing; for real values,
// query the table directly.
func (s *Service) describeTable(ctx context.Context, table tableRef) Result {
	// Pull each column's precise type via format_type (e.g. text[], bigint,
	// timestamp with time zone) rather than information_schema.data_type, which
	// collapses every array to the unhelpful "ARRAY". Callers use these types to
	// avoid writing predicates the planner rejects, such as `is_deleted = false`
	// against a bigint or `to_addresses ILIKE ...` against a text[].
	describeSQL := describeColumnsSQLFor(table)
	started := time.Now()
	result := Result{SQL: describeSQL}
	s.logger.DebugContext(ctx, "schema overview describe started", "table", table.DisplayName(), "sql", describeSQL)
	describeResult, err := s.runner.Query(ctx, describeSQL, 0)
	if err != nil {
		result.Error = err.Error()
		result.CSV = errorCSV(result.Error)
		s.logger.ErrorContext(ctx, "schema overview describe failed", "table", table.DisplayName(), "sql", describeSQL, "error", err, "duration", time.Since(started))
		return result
	}
	columns := describedColumnNames(describeResult)
	columnTypes := describedColumnTypes(describeResult)
	if len(columns) == 0 {
		result.CSV = ""
		s.logger.DebugContext(ctx, "schema overview describe skipped empty table schema", "table", table.DisplayName(), "duration", time.Since(started))
		return result
	}
	result.CSV, err = rowsToCSVWithHeaders(columnHeadersWithTypes(columns, columnTypes), columns, nil)
	if err != nil {
		result.Error = err.Error()
		result.CSV = errorCSV(result.Error)
		s.logger.ErrorContext(ctx, "schema overview describe encoding failed", "table", table.DisplayName(), "error", err, "duration", time.Since(started))
		return result
	}
	s.logger.DebugContext(ctx, "schema overview table described", "table", table.DisplayName(), "columns", len(columns), "duration", time.Since(started))
	return result
}

func rowsToCSV(columns []string, rows []map[string]any) (string, error) {
	return rowsToCSVWithHeaders(columns, columns, rows)
}

// rowsToCSVWithHeaders is rowsToCSV with a separate header row, so the visible
// column labels (e.g. `is_deleted (bigint)`) can differ from the keys used to
// look up each row's values (e.g. `is_deleted`). headers and columns must be
// the same length and order.
func rowsToCSVWithHeaders(headers, columns []string, rows []map[string]any) (string, error) {
	var buf bytes.Buffer
	writer := csv.NewWriter(&buf)
	if err := writer.Write(headers); err != nil {
		return "", err
	}
	for _, row := range rows {
		record := make([]string, len(columns))
		for i, column := range columns {
			record[i] = csvValue(row[column])
		}
		if err := writer.Write(record); err != nil {
			return "", err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return "", err
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

func csvValue(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case []byte:
		return string(v)
	default:
		if data, err := json.Marshal(value); err == nil {
			return string(data)
		}
		return fmt.Sprint(value)
	}
}

// queryErrorWithHint appends a one-line recovery hint to a Postgres error
// message when the error matches a common agent mistake against this warehouse.
// Schema-guessing is the recurring tax: agents guess the wrong per-source time
// column, the wrong Slack table/column names (slack_channels/channel_id instead
// of slack.conversations/conversation_id), compare a timestamptz column to an
// epoch integer, or ::numeric-cast the text cursor_ts. Each surfaces as an
// opaque Postgres error with no recovery path, so the *next* attempt is another
// blind guess. The hint names the correct table/column at the moment of the
// error — in the agent's own context, every time, regardless of whether it read
// schema_overview — which is the only thing that actually gets it learned. When
// the error is not one of these shapes the message is returned unchanged. The
// originating SQL is threaded in so the hint can name the exact column for the
// table actually queried instead of reciting the whole per-source map.
// queryErrorMessage builds the caller-facing error: the Postgres message (now
// carrying the server's own DETAIL/HINT), our recovery hint, and — for an
// undefined column — the real column list of every relation the statement
// references. The wrong column names are a long tail of one-offs, so the only fix
// that scales is answering each miss with the columns that do exist instead of
// sending the caller back to the catalog.
func (s *Service) queryErrorMessage(ctx context.Context, message, sql string) string {
	return s.queryErrorMessageSkippingColumns(ctx, message, sql, nil)
}

var missingColumnInErrorRe = regexp.MustCompile(`column (?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_$.]*)) does not exist`)

func missingColumnFromError(message string) (qualifier, column string) {
	match := missingColumnInErrorRe.FindStringSubmatch(message)
	if match == nil {
		col := strings.ToLower(quotedIdentifier(message))
		if idx := strings.LastIndex(col, "."); idx >= 0 {
			return col[:idx], col[idx+1:]
		}
		return "", col
	}
	raw := strings.ToLower(match[1] + match[2])
	if idx := strings.LastIndex(raw, "."); idx >= 0 {
		return raw[:idx], raw[idx+1:]
	}
	return "", raw
}

// relationsForAlias returns the known relations bound to alias anywhere in sql.
func relationsForAlias(sql, alias string) []tableRef {
	if alias == "" {
		return nil
	}
	tokens := tokenizeSQL(sql)
	byGroup := map[int][]int{}
	for j, token := range tokens {
		byGroup[token.parent] = append(byGroup[token.parent], j)
	}
	var refs []tableRef
	for _, members := range byGroup {
		for _, item := range fromItems(tokens, members) {
			if item.known && item.alias == alias && !slices.Contains(refs, item.ref) {
				refs = append(refs, item.ref)
			}
		}
	}
	return refs
}

func (s *Service) queryErrorMessageSkippingColumns(ctx context.Context, message, sql string, alreadyListed []tableRef) string {
	out := queryErrorWithHint(message, sql)
	if !strings.Contains(message, "42703") {
		return out
	}
	refs := relationsInSQL(sql)
	if len(refs) == 0 || len(refs) > maxHintRelations {
		return out
	}
	qualifier, missing := missingColumnFromError(message)
	hintRefs := relationsForAlias(sql, qualifier)
	parts := make([]string, 0, len(refs))
	similar := make([]string, 0, 4)
	addSimilar := func(candidate string) {
		if !slices.Contains(similar, candidate) {
			similar = append(similar, candidate)
		}
	}
	for _, ref := range refs {
		columns := s.relationColumnNames(ctx, ref)
		if len(columns) == 0 {
			continue
		}
		if len(hintRefs) == 0 || slices.Contains(hintRefs, ref) {
			if listed, ok := listedSynonyms(ref, missing); ok {
				for _, col := range listed {
					if slices.Contains(columns, col) {
						addSimilar(ref.DisplayName() + "." + col)
					}
				}
			} else if syn := columnSynonyms(ref, missing, columns); len(syn) > 0 {
				for _, col := range syn {
					addSimilar(ref.DisplayName() + "." + col)
				}
			} else {
				for _, column := range similarColumns(missing, columns) {
					addSimilar(ref.DisplayName() + "." + column)
				}
			}
		}
		if !slices.Contains(alreadyListed, ref) {
			displayCols := columns
			if len(displayCols) > maxHintColumns {
				displayCols = append(append([]string(nil), displayCols[:maxHintColumns]...), "...")
			}
			parts = append(parts, fmt.Sprintf("columns on %s: %s", ref.DisplayName(), strings.Join(displayCols, ", ")))
		}
	}
	if len(similar) > 0 {
		out += " (did you mean " + strings.Join(similar, " / ") + "?)"
	}
	if len(parts) > 0 {
		out += " (" + strings.Join(parts, "; ") + ")"
	}
	return out
}

// relationKeyColumn is the <singular>_id column a relation is keyed by
// (messages -> message_id, entries -> entry_id), or "" when it has none.
func relationKeyColumn(relation string, columns []string) string {
	relation = strings.ToLower(relation)
	candidates := []string{relation + "_id"}
	switch {
	case strings.HasSuffix(relation, "ies"):
		candidates = append(candidates, strings.TrimSuffix(relation, "ies")+"y_id")
	case strings.HasSuffix(relation, "s"):
		candidates = append(candidates, strings.TrimSuffix(relation, "s")+"_id")
	}
	for _, column := range columns {
		for _, candidate := range candidates {
			if strings.EqualFold(column, candidate) {
				return column
			}
		}
	}
	return ""
}

type columnKind int

const (
	columnKindOther columnKind = iota
	columnKindID
	columnKindTime
	columnKindBool
)

// columnSemanticKind classifies a column name by its standard warehouse naming
// convention so similarColumns does not suggest a timestamp for an id
// (message_id -> message_at), a boolean for a timestamp (sent_at -> is_sent),
// or an id for a name or type (event_type -> event_id, user_name -> user_id).
func columnSemanticKind(name string) columnKind {
	if strings.HasPrefix(name, "is_") || strings.HasPrefix(name, "has_") {
		return columnKindBool
	}
	if name == "id" || name == "uuid" || name == "key" ||
		strings.HasSuffix(name, "_id") || strings.HasSuffix(name, "_uuid") || strings.HasSuffix(name, "_jid") || strings.HasSuffix(name, "_key") {
		return columnKindID
	}
	if name == "ts" || name == "timestamp" || name == "time" || name == "date" || name == "datetime" ||
		strings.HasSuffix(name, "_at") || strings.HasSuffix(name, "_ts") || strings.HasSuffix(name, "_time") ||
		strings.HasSuffix(name, "_date") || strings.HasSuffix(name, "_datetime") {
		return columnKindTime
	}
	return columnKindOther
}

func compatibleColumnKinds(missingKind, colKind columnKind, want, have map[string]bool) bool {
	if missingKind == colKind {
		return true
	}
	// A bare flag guess like `deleted` matches `is_deleted`, while a timestamp
	// (`sent_at`) or multi-word name never matches an `is_*` flag.
	if missingKind == columnKindOther && colKind == columnKindBool {
		return len(want) > 0 && len(want) == len(have) && wordsSubset(want, have)
	}
	return false
}

// similarColumns names the real columns that share the missing name's words:
// one is the other with a word added or dropped (operation_type -> operation,
// value -> point_value, account_name -> account and name), or the same words
// without the underscore (user_name -> username). That is the shape of the long
// tail of wrong guesses, and it is out of reach of Postgres' own suggestion,
// which only names a column a couple of edits away. At most four, in the
// relation's own column order.
func similarColumns(missing string, columns []string) []string {
	missing = strings.ToLower(strings.TrimSpace(missing))
	if missing == "" {
		return nil
	}
	missingKind := columnSemanticKind(missing)
	want := columnStemWords(missing, missingKind)
	flat := strings.ReplaceAll(missing, "_", "")
	out := make([]string, 0, 4)
	for _, column := range columns {
		lower := strings.ToLower(column)
		if lower == missing || lower == "..." {
			continue
		}
		colKind := columnSemanticKind(lower)
		have := columnStemWords(lower, colKind)
		flatMatch := strings.ReplaceAll(lower, "_", "") == flat
		// For ID and time guesses, never add extra qualifier words (e.g.,
		// message_id -> rcs_message_id or last_backup_at -> last_clean_backup_at),
		// which point at a narrower, different fact.
		wordsMatch := wordsSubset(have, want)
		if missingKind != columnKindID && missingKind != columnKindTime {
			wordsMatch = wordsMatch || wordsSubset(want, have)
		}
		wordMatch := compatibleColumnKinds(missingKind, colKind, want, have) && wordsMatch
		if flatMatch || wordMatch {
			out = append(out, column)
			if len(out) == 4 {
				break
			}
		}
	}
	return out
}

// columnStemWords returns the meaningful words of a column name with its
// semantic kind affixes stripped, so created_at matches created_time and
// message_id matches message_key without cross-kind false positives.
func columnStemWords(name string, kind columnKind) map[string]bool {
	parts := strings.Split(name, "_")
	if len(parts) > 0 {
		switch kind {
		case columnKindBool:
			if parts[0] == "is" || parts[0] == "has" {
				parts = parts[1:]
			}
		case columnKindID:
			switch parts[len(parts)-1] {
			case "id", "uuid", "jid", "key":
				parts = parts[:len(parts)-1]
			}
		case columnKindTime:
			switch parts[len(parts)-1] {
			case "at", "ts", "time", "date", "datetime":
				parts = parts[:len(parts)-1]
			}
		case columnKindOther:
		}
	}
	words := map[string]bool{}
	for _, word := range parts {
		switch word {
		case "", "id", "at", "is", "json":
			continue
		}
		words[word] = true
	}
	return words
}

// columnWords drops the generic suffix words that would make nearly every
// column "similar" to every guess (an _id or _at is shared by half a table).
func columnWords(name string) map[string]bool {
	words := map[string]bool{}
	for _, word := range strings.Split(name, "_") {
		switch word {
		case "", "id", "at", "is", "json":
			continue
		}
		words[word] = true
	}
	return words
}

func wordsSubset(small, big map[string]bool) bool {
	if len(small) == 0 || len(small) > len(big) {
		return false
	}
	for word := range small {
		if !big[word] {
			return false
		}
	}
	return true
}

// maxHintRelations bounds how many relations get their columns inlined. Two or
// three is a join a caller can still read; past that the hint stops being a
// hint and becomes a wall of text, and describe_table is the right tool.
const maxHintRelations = 3

// maxHintColumns bounds the inlined column list. The widest warehouse relation
// is ~51 columns, so this is a guard against a future wide table rather than a
// limit anything hits today.
const maxHintColumns = 80

// rawTextScanRowThreshold is the minimum planner row estimate for a raw
// base_* relation to trigger rawTextScanHint. Small lookup/metadata tables
// (base_feed.items, base_slack.users, base_google_drive.files) are safe to
// filter with ILIKE and must not emit noisy hints.
const rawTextScanRowThreshold int64 = 1_000_000

const rowEstimateCacheTTL = 10 * time.Minute

func (s *Service) cachedRowEstimates(ctx context.Context) map[string]int64 {
	nowFn := s.now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn()
	s.rowEstMu.Lock()
	if s.rowEstCache != nil && now.Sub(s.rowEstCachedAt) < rowEstimateCacheTTL {
		cached := s.rowEstCache
		s.rowEstMu.Unlock()
		return cached
	}
	s.rowEstMu.Unlock()

	estimates := s.tableRowEstimates(ctx)
	if len(estimates) == 0 {
		return nil
	}
	s.rowEstMu.Lock()
	s.rowEstCache = estimates
	s.rowEstCachedAt = now
	s.rowEstMu.Unlock()
	return estimates
}

func rawTextScanCandidate(sql string) ([]string, bool) {
	lower := strings.ToLower(sql)
	if strings.Contains(lower, "timeline.") {
		return nil, false
	}
	// Only a pattern match after the first FROM filters rows; one inside the
	// SELECT list (left(regexp_replace(text, ...))) just formats the output.
	predicates := lower
	if loc := firstFromKeyword.FindStringIndex(lower); loc != nil {
		predicates = lower[loc[0]:]
	}
	if !rawTextScanOp.MatchString(predicates) {
		return nil, false
	}
	refs := rawBaseTableRef.FindAllString(lower, -1)
	if len(refs) == 0 {
		return nil, false
	}
	return refs, true
}

// rawTextScanHint warns BEFORE a statement runs when its shape is the one
// that times out: a pattern match (ILIKE, LIKE, ~, ~*, regexp_*) over a large
// raw base_* table (>= 1M estimated rows) with no timeline reference anywhere
// in the statement. Small raw tables (for example base_feed.items or
// base_slack.users) are safe to scan and get no hint.
func rawTextScanHint(sql string, rowEstimates map[string]int64) string {
	refs, ok := rawTextScanCandidate(sql)
	if !ok {
		return ""
	}
	if len(rowEstimates) > 0 {
		large := false
		for _, ref := range refs {
			if est, found := rowEstimates[ref]; found && est >= rawTextScanRowThreshold {
				large = true
				break
			}
		}
		if !large {
			return ""
		}
	}
	return "(hint: this pattern-matches text in a raw base_* table without going through the timeline. " +
		"That is the query shape that hits the statement timeout on the large sources. For text search use " +
		"timeline.search_text('needle', 50, sources => ARRAY['slack']) or timeline.search_text_exact('needle', 50) " +
		"and drill to the raw row via source_table/source_pk; keep raw-table predicates to indexed columns and a time bound.)"
}

// timelinePriorityHint makes an unscoped timeline read an explicit decision.
// The five-tier contract only helps if callers filter on it; 14 days of real
// sessions showed SQL was the dominant surface while its description and
// results never mentioned priorities.
func timelinePriorityHint(sql string) string {
	if !timelineEventsRef.MatchString(sql) || timelinePriorityPredicate.MatchString(sql) {
		return ""
	}
	return "(hint: this reads timeline.events without a priority predicate. For attention or correspondence add `priority IN ('self','direct','cc')`; use `priority = 'self'` for Zach's own acts, and omit the filter only when broad recall or an unknown tier is intentional.)"
}

// gmailBodyTextRef matches a statement that reads body_text (or body_html)
// from base_gmail.messages. Measured 2026-09-22: a `left(body_text, 3000)`
// on a ticket email was 3 KB of seetickets.us redirect URLs and nothing
// else; body_markdown_clean holds the same message without the tracking.
var gmailBodyTextRef = regexp.MustCompile(`(?is)\bbody_(?:text|html)\b.*\bbase_gmail\.messages\b|\bbase_gmail\.messages\b.*\bbody_(?:text|html)\b`)

func gmailBodyHint(sql string) string {
	if !gmailBodyTextRef.MatchString(sql) || strings.Contains(strings.ToLower(sql), "body_markdown_clean") {
		return ""
	}
	return "(hint: base_gmail.messages.body_text and body_html are the raw MIME parts and are mostly tracking URLs and HTML on bulk mail; read body_markdown_clean for the message as written.)"
}

func (s *Service) sqlUsageHint(ctx context.Context, sql string) string {
	var estimates map[string]int64
	if _, candidate := rawTextScanCandidate(sql); candidate {
		estimates = s.cachedRowEstimates(ctx)
	}
	return sqlUsageHintWithEstimates(sql, estimates)
}

func sqlUsageHintWithEstimates(sql string, estimates map[string]int64) string {
	hints := make([]string, 0, 3)
	if hint := rawTextScanHint(sql, estimates); hint != "" {
		hints = append(hints, hint)
	}
	if hint := gmailBodyHint(sql); hint != "" {
		hints = append(hints, hint)
	}
	if hint := timelinePriorityHint(sql); hint != "" {
		hints = append(hints, hint)
	}
	return strings.Join(hints, " ")
}

var (
	rawBaseTableRef           = regexp.MustCompile(`\bbase_[a-z0-9_]+\.[a-z0-9_]+`)
	firstFromKeyword          = regexp.MustCompile(`\sfrom\s`)
	rawTextScanOp             = regexp.MustCompile(`\bilike\b|\blike\b|\bsimilar to\b|~\*?|\bregexp_(?:matches|like|replace|count)\s*\(|\bposition\s*\(`)
	timelineEventsRef         = regexp.MustCompile(`(?i)(?:"timeline"|timeline)\s*\.\s*(?:"events"|events\b)`)
	timelinePriorityPredicate = regexp.MustCompile(`(?i)(?:[a-z_][a-z0-9_]*\s*\.\s*)?(?:"priority"|priority)\s*(?:=|<>|!=|\bin\s*\()`)
)

func queryErrorWithHint(message, sql string) string {
	if hint := schemaErrorHint(message, sql); hint != "" {
		return message + " " + hint
	}
	return message
}

// timeColumns maps each event-bearing warehouse table to its canonical primary
// time column. Every column here is timestamp with time zone. Sources name this
// column differently, which is the single most common wrong guess, so the order
// is preserved to render a stable per-source list in the fallback hint.
var timeColumns = []struct{ table, column string }{
	{"base_gmail.messages", "internal_date"},
	{"base_slack.messages", "message_datetime"},
	{"base_apple_messages.messages", "message_at"},
	{"base_apple_messages.chat_messages", "message_date"},
	{"base_whatsapp.messages", "message_at"},
	{"marts_ai_conversations.events", "occurred_at"},
	{"base_google_calendar.events", "start_at"},
	{"base_apple_notes.notes", "modified_at"},
	{"base_apple_notes.revisions", "modified_at"},
	{"base_apple_voice_memos.files", "recorded_at"},
	{"base_google_contacts.cards", "source_updated_at"},
	{"base_google_drive.files", "modified_time"},
}

// timeGuessColumns are the generic names agents reach for when they want a
// table's event time. None of them is the real column on the table being
// queried whenever a 42703 fires, so seeing one means "they wanted the time
// column" and we answer with the real one. updated_at/synced_at/created_at are
// included because, while real bookkeeping columns on some tables, an agent
// using them as the event time on a table that lacks them is the same mistake.
var timeGuessColumns = map[string]bool{
	"ts": true, "ts_utc": true, "tsutc": true, "timestamp": true, "timestamptz": true,
	"time": true, "datetime": true, "date": true, "date_unix": true, "date_utc": true,
	"date_ns": true, "created": true, "created_at": true, "created_date": true,
	"createddate": true, "create_time": true, "creation_time": true, "inserted_at": true,
	"event_time": true, "event_at": true, "event_date": true, "sent_at": true,
	"sent_date": true, "received_at": true, "received_date": true, "start_time": true,
	"starttime": true, "last_seen_at": true, "last_seen": true, "occurred": true,
	"occurred_date": true, "message_time": true, "msg_time": true, "epoch": true,
	"unix_time": true, "unix_ts": true, "updated": true, "updated_at": true,
	"synced": true, "synced_at": true,
}

func init() {
	// A source's REAL time column used against a different source dead-ends
	// exactly like an invented name, and the answer is the same one. Deriving
	// these from the per-source map means a new source cannot be forgotten.
	for _, tc := range timeColumns {
		timeGuessColumns[tc.column] = true
	}
}

// columnRemaps point a specific wrong column name at the right one. These are
// structural renames (not time columns) that recur across sessions.
var columnRemaps = map[string]string{
	// timeline.events' and derived_search's time column until 2026-10-25,
	// still typed from habit, old transcripts and old notes.
	"event_ts":   "event_ts was renamed occurred_at on 2026-10-25: timeline.events, derived_search.*, every search hit and marts_ai_conversations.events all use occurred_at",
	"channel_id": "Slack tables use conversation_id, and the channels table is named base_slack.conversations (not slack_channels)",
	"channel":    "Slack tables use conversation_id, and the channels table is named base_slack.conversations (not slack_channels)",
	"chat_jid":   "use chat_id — base_apple_messages.messages/base_whatsapp.messages and their chat tables key on chat_id, not chat_jid",
	"from_email": "base_gmail.messages stores the sender in from_address; to_addresses/cc_addresses/bcc_addresses are text[], so match them with EXISTS (SELECT 1 FROM unnest(to_addresses) a WHERE a ILIKE '%…%')",
	"text_content": "no warehouse relation has a text_content column — timeline.events carries the preview in snippet and the indexed body in search_text, " +
		"the search functions return the matched preview as text, and each source's raw table names its body differently (base_slack.messages.text, base_gmail.messages.body_text, base_whatsapp.messages.body_text)",
	"body_content": "no warehouse relation has a body_content column — timeline.events carries the preview in snippet and the indexed body in search_text; " +
		"raw tables name it per source (base_slack.messages.text, base_gmail.messages.body_text, base_whatsapp.messages.body_text)",
	// The four below were the most common wrong columns in the fortnight to
	// 2026-09-30, `ref` alone in 13 sessions.
	"ref": "a search hit's ref is not a column: it is <adapter>:<event_id>. On timeline.events filter WHERE adapter = '<text before the first colon>' AND event_id = '<the rest>'; " +
		"to read the conversation around a hit use the context tool (pdw context '<ref>') instead of SQL",
	"body": "timeline.events carries the preview in snippet and the indexed body in search_text; raw tables name it per source " +
		"(base_slack.messages.text, base_gmail.messages.body_markdown_clean, base_whatsapp.messages.body_text, marts_ai_conversations.events.text)",
	"content":    "agent-session and chat text is in text (marts_ai_conversations.events.text) or body_text (marts_messages.messages); timeline.events has snippet and search_text",
	"provider":   "agent-session relations name the tool in source (claude_code, codex, chatgpt, claude_desktop, openclaw, pi, muse_code, argon, muse), not provider",
	"turn_index": "agent-session turns are ordered by seq within (source, session_id)",
	// The week to 2026-12-02: Gmail's body columns guessed on agent turns and
	// the timeline, copied from the drill SQL a search hit prints.
	"body_markdown_full": gmailBodyColumnElsewhere,
	"body_markdown":      gmailBodyColumnElsewhere,
	"user_name":          "base_slack.messages.username is blank on most messages people write: join base_slack.users ON (account, team_id, user_id) for real_name / display_name",
	// marts_ops.pipeline_health's most guessed column. It has no equivalent: a
	// run's time says nothing of its success.
	"last_success_at": "no health view has last_success_at: marts_ops.pipeline_health.last_write_at is when data last landed, last_run_at when the pipeline last ran (whatever the result), and status with last_error / last_error_at says whether it is well",
	"last_backup_at":  "marts_ops.pgbackrest_health records backup times per type in last_full_at, last_diff_at, and last_incr_at (last_clean_backup_at is only the newest backup without corrupt pages)",
	// The week to 2026-10-10: operation_type in six sessions, content_text in five.
	"operation_type": "ops.upstream_mutation_operations names the operation in operation (e.g. gmail.send_email) and the system in provider",
	"content_text": "a Google Drive document's text is derived_documents.google_drive_file_texts.text (join on account, file_id), an agent turn's is marts_ai_conversations.events.text, " +
		"and timeline.events has snippet and search_text; base_muse.files is the only relation with a content_text column",
}

const gmailBodyColumnElsewhere = "body_markdown_full and body_markdown_clean exist only on base_gmail.messages: an agent turn's text is marts_ai_conversations.events.text, " +
	"timeline.events has snippet and search_text, and a hit's whole text is the context tool (pdw context '<ref>' --full) rather than SQL"

// tableRemaps point a wrong table name at the right one. The catalog supplies
// one entry per stable logical id (those ids read like table names — they are
// what timeline rows and older docs use — but they are catalog identifiers, not
// SQL), plus the historical timeline source_table tokens. The literals below
// are the recurring human synonyms no catalog can derive.
var tableRemaps = map[string]string{
	"slack_channels":     "base_slack.conversations",
	"slack_channel":      "base_slack.conversations",
	"slack_conversation": "base_slack.conversations",
	"slack_message":      "base_slack.messages",
	"gmail_message":      "base_gmail.messages",
	"apple_message":      "base_apple_messages.messages",
	"marts":              "the marts split by domain: marts_inbox, marts_contacts, marts_messages, marts_ai_conversations, marts_photos, marts_calendar, marts_finance, marts_receipts",
	"search":             "the search functions moved into timeline: timeline.search_text(...) / timeline.search_text_exact(...)",
	"searchable_text":    "timeline.search_text('needle', 50) for ranked search, or timeline.search_text_exact('needle', 50) for literal substrings",
	// Invented in two or more sessions each in the week to 2026-10-12: the
	// reviewed-write queue, the enrichment agent runs, and Gmail as "emails".
	"mutation_requests":             "ops.upstream_mutation_requests (one row per review request; its operations are ops.upstream_mutation_operations)",
	"mutations.requests":            "ops.upstream_mutation_requests (one row per review request; its operations are ops.upstream_mutation_operations)",
	"mutation_operations":           "ops.upstream_mutation_operations (one row per proposed write: request_id, operation, status, error)",
	"mutations.operations":          "ops.upstream_mutation_operations (one row per proposed write: request_id, operation, status, error)",
	"derived_agent_runs.agent_runs": "ops.ai_processing_agent_runs",
	"gmail_emails":                  "base_gmail.messages",
	"gmail.emails":                  "base_gmail.messages",
	"base_gmail.emails":             "base_gmail.messages",
	// Nine sessions in the week to 2026-11-23: there is no calendar events mart.
	"marts_calendar.events": "base_google_calendar.events (meetings with transcripts: marts_calendar.events_with_voice_memos)",
}

func init() {
	for _, obj := range warehouse.Objects {
		// The hidden ops relations the query role reads are named too, so a
		// logical id typed as a table (agent_runs) finds its physical name.
		if !obj.Discoverable && !(obj.QueryAccess == "app_only" && obj.IsRelation()) {
			continue
		}
		if _, manual := tableRemaps[obj.ID]; manual {
			continue
		}
		tableRemaps[obj.ID] = obj.Schema + "." + obj.Name
	}
	for legacy, current := range warehouse.RenamedTimelineSourceTables {
		if _, manual := tableRemaps[legacy]; manual {
			continue
		}
		tableRemaps[legacy] = warehouse.DisplayRelation(current)
	}
	// Pre-reorganization physical names, so a query written against the old
	// layout is answered with the new location instead of a bare "no such
	// relation". This is an error hint only — nothing resolves SQL through it.
	for old, current := range warehouse.PreviousLocations {
		if _, manual := tableRemaps[old]; !manual {
			tableRemaps[old] = current
		}
	}
}

var quotedIdentifierRe = regexp.MustCompile(`"([^"]+)"`)

func schemaErrorHint(message, sql string) string {
	if strings.Contains(message, "invalid repetition count") {
		// PostgreSQL's regex engine caps {m,n} at 255 (RE_DUP_MAX); agents
		// write .{0,300} to grab context around a match.
		return "(hint: PostgreSQL regex repeat counts max out at 255 — use .{0,255}, or take context with substr(col, greatest(1, strpos(lower(col), 'needle') - 300), 600).)"
	}
	if hint := statementTimeoutHint(message); hint != "" {
		return hint
	}
	if hint := datetimeOperatorHint(message); hint != "" {
		return hint
	}
	if hint := jsonArrayMismatchHint(message); hint != "" {
		return hint
	}
	if hint := undefinedFunctionHint(message); hint != "" {
		return hint
	}
	if hint := undefinedTableHint(message); hint != "" {
		return hint
	}
	if hint := undefinedColumnHint(message, sql); hint != "" {
		return hint
	}
	if hint := integerBooleanHint(message); hint != "" {
		return hint
	}
	if hint := textJSONHint(message); hint != "" {
		return hint
	}
	if hint := numericCastHint(message, sql); hint != "" {
		return hint
	}
	if hint := opsPermissionHint(message, sql); hint != "" {
		return hint
	}
	return ambiguousColumnHint(message)
}

var (
	ambiguousColumnRe = regexp.MustCompile(`column reference "([^"]+)" is ambiguous`)
	ambiguousUsingRe  = regexp.MustCompile(`common column name "([^"]+)" appears more than once in left table`)
)

// ambiguousColumnHint says how to write a name two relations share (SQLSTATE
// 42702). Only the author knows which one was meant, so it is never corrected.
func ambiguousColumnHint(message string) string {
	if match := ambiguousColumnRe.FindStringSubmatch(message); match != nil {
		return fmt.Sprintf("(hint: more than one relation in this FROM has %[1]s — write the one you mean with its alias, alias.%[1]s.)", match[1])
	}
	if match := ambiguousUsingRe.FindStringSubmatch(message); match != nil {
		return fmt.Sprintf("(hint: USING needs one %[1]s on its left and an earlier ON join left two — write this join as ON a.%[1]s = b.%[1]s.)", match[1])
	}
	return ""
}

// opsPermissionHint fires when the query role is denied on an ops.* sync-state
// table (SQLSTATE 42501). Pipeline-debugging sessions get pointed at ops.* by
// the operational docs, but most of that schema is deliberately unreadable by
// the query role — 10 sessions in 30 days hit this wall with no recovery path.
// The supported health surfaces answer the same questions.
func opsPermissionHint(message, sql string) string {
	if !strings.Contains(message, "42501") && !strings.Contains(message, "permission denied") {
		return ""
	}
	// Postgres names only the bare relation ("permission denied for table
	// slack_sync_state"), and the caller may have reached it through a quoted
	// name or a view, so the SQL text alone is not a reliable trigger.
	denied := deniedOpsRelation(message)
	if !strings.Contains(strings.ToLower(sql), "ops.") && denied == "" {
		return ""
	}
	specific := ""
	if view := opsReadView(denied); view != "" {
		specific = "ops." + denied + " is read through " + view + ". "
	}
	return "(hint: " + specific + "Most ops.* sync-state tables are internal and not readable by the query role. For pipeline and freshness debugging read marts_ops.table_freshness (per-table last write, newest event, and age), marts_ops.pipeline_health (per-pipeline status + last error), marts_ops.mart_view_health, marts_ops.timeline_adapter_health, and marts_ops.plaid_item_health — those are the supported surfaces, and they answer the same questions.)"
}

// opsRelationNames are the bare table names living in the ops schema, so a
// denial naming only the relation can still be recognized. Built from the
// catalog rather than a literal list, which would rot on the first rename.
var opsRelationNames = map[string]bool{}

func init() {
	for _, obj := range warehouse.Objects {
		if obj.Schema == "ops" {
			opsRelationNames[strings.ToLower(obj.Name)] = true
		}
	}
}

// deniedOpsRelation returns the bare ops relation a permission error names,
// or "" when it names none.
func deniedOpsRelation(message string) string {
	for _, marker := range []string{"permission denied for table ", "permission denied for view ", "permission denied for relation "} {
		_, after, ok := strings.Cut(message, marker)
		if !ok {
			continue
		}
		fields := strings.Fields(after)
		if len(fields) == 0 {
			continue
		}
		name := strings.ToLower(strings.Trim(fields[0], `"`))
		if opsRelationNames[name] {
			return name
		}
	}
	return ""
}

// opsReadViews name the public read view for a denied ops table, where one
// carries the same facts. TestOpsReadViewsNameCatalogRelations holds every
// entry to the catalog. Every *_sync_state table reads through pipeline_health
// (opsReadView), so those need no entry.
var opsReadViews = map[string]string{
	"search_request_timings": "marts_ops.search_request_latency",
	"uploader_heartbeats":    "marts_ops.pipeline_health",
}

func opsReadView(table string) string {
	if view, ok := opsReadViews[table]; ok {
		return view
	}
	if strings.HasSuffix(table, "_sync_state") && opsRelationNames[table] {
		return "marts_ops.pipeline_health"
	}
	return ""
}

var (
	integerAsBooleanArgumentRe   = regexp.MustCompile(`must be type boolean, not type (?:bigint|integer|smallint)\b`)
	integerBooleanComparisonRe   = regexp.MustCompile(`operator does not exist: (?:(?:bigint|integer|smallint) (?:=|<>) boolean|boolean (?:=|<>) (?:bigint|integer|smallint))\b`)
	integerBooleanUnmatchedTypes = regexp.MustCompile(`(?:COALESCE|CASE) types (?:(?:bigint|integer|smallint) and boolean|boolean and (?:bigint|integer|smallint)) cannot be matched`)
)

// integerBooleanHint fires when a caller writes an honest boolean predicate
// against one of the warehouse's boolean-named columns. Every one of them is
// integer 0/1: bigint on the SQLite-derived sources, integer where a view
// computes CASE ... THEN 1 ELSE 0. So NOT flag, flag = true, FILTER (WHERE
// flag) and COALESCE(flag, false) all raise 42804 — or 42883 for the
// `= boolean` comparison — with no indication that the column is the problem.
// Matching only bigint missed `NOT engaged` on marts_feed, 52 sessions in the
// week to 2026-10-25.
func integerBooleanHint(message string) string {
	if !integerAsBooleanArgumentRe.MatchString(message) &&
		!integerBooleanComparisonRe.MatchString(message) &&
		!integerBooleanUnmatchedTypes.MatchString(message) {
		return ""
	}
	return "(hint: warehouse boolean-named columns are integer 0/1 (bigint or integer), not boolean — write `is_from_me = 1` / `is_deleted = 0`, not `NOT is_from_me`, `= true`, `COALESCE(flag, false)`, or `FILTER (WHERE is_read)`. Run " + discoveryCall("<schema.table>") + " for a relation's exact column types.)"
}

// textJSONHint fires when a JSON operator is applied to a column that is stored
// as text. The warehouse is genuinely mixed — the older sources keep JSON in
// text columns and the newer ones use real jsonb — so the caller cannot infer
// this from the column name and has to be told which one they hit.
func textJSONHint(message string) string {
	jsonOperator := strings.Contains(message, "operator does not exist") &&
		strings.Contains(message, "text -") &&
		(strings.Contains(message, "->") || strings.Contains(message, "->>") || strings.Contains(message, "#>"))
	subscript := strings.Contains(message, "cannot subscript type text")
	if !jsonOperator && !subscript {
		return ""
	}
	return "(hint: that column stores JSON as text, not jsonb — cast it first, e.g. raw_json::jsonb ->> 'key'. JSON columns are text on the older sources (slack, gmail, apple_*, whatsapp, the agent-session event tables) and real jsonb on the newer ones (plaid, whoop, google_drive, manual_finance, ...); run " + discoveryCall("<schema.table>") + " to see which one this is.)"
}

// statementTimeoutHint fires when a query exhausts the server's statement
// budget (SQLSTATE 57014). The common cause is text-scanning raw tables, so
// the recovery path names the search layer rather than suggesting a retry.
func statementTimeoutHint(message string) string {
	if !strings.Contains(message, "canceling statement due to statement timeout") {
		return ""
	}
	return "(hint: the query exceeded the server's statement budget and a retry will too. Narrow it with selective indexed predicates (a time bound, priority, source) and LIMIT. For a text, name or identifier lookup use the search tool instead of ILIKE/regex over text columns — `pdw search '<terms>'` on the CLI, `--mode exact` for an id, path or amount. If the timed-out call WAS a search, scope it instead of retrying: --priority self,direct,cc or --source <name> (MCP: priorities, sources), and drop generic words. Do not add a narrow recent --since to a broad search on common words: the ranked scan then walks past every older match (measured 2026-10-10, 0.46s unscoped against past 60s with since three days ago).)"
}

// datetimeOperatorHint fires when a timestamptz column is compared to an epoch
// int, e.g. message_at > 1700000000. Postgres reports SQLSTATE 42883
// ("operator does not exist") naming both sides.
func datetimeOperatorHint(message string) string {
	if strings.Contains(message, "operator does not exist") &&
		strings.Contains(message, "timestamp with time zone") &&
		(strings.Contains(message, "integer") || strings.Contains(message, "bigint") || strings.Contains(message, "numeric")) {
		return "(hint: that column is timestamp with time zone — compare it to a timestamp, not an epoch integer, e.g. message_at >= '2026-01-01' instead of message_at > 1700000000.)"
	}
	return ""
}

var builtinOnJSONRe = regexp.MustCompile(`function [a-z_]+\((?:[a-z ]+, )*jsonb?(?:, [a-z ]+)*\) does not exist`)

// jsonArrayMismatchHint fires when a text function or LIKE meets a jsonb or
// text[] column (SQLSTATE 42883). Those used to fall through to the missing-
// function advice ("schema-qualify warehouse functions"), which answers a
// different mistake; left(jsonb, integer), jsonb ~~ and text[] ~~* recurred in
// eight sessions in the week to 2026-10-10.
func jsonArrayMismatchHint(message string) string {
	if !strings.Contains(message, "does not exist") {
		return ""
	}
	if strings.Contains(message, "operator does not exist: text[] ~~") {
		return "(hint: that column is an array (text[]) — match an element with EXISTS (SELECT 1 FROM unnest(col) a WHERE a ILIKE '%…%'), or the whole list with array_to_string(col, ' ') ILIKE '%…%'.)"
	}
	if strings.Contains(message, "operator does not exist: jsonb ~~") || strings.Contains(message, "operator does not exist: json ~~") ||
		builtinOnJSONRe.MatchString(message) {
		return "(hint: that column is jsonb, and text functions and LIKE take text — cast it (col::text ILIKE '%…%', left(col::text, 200)) or extract a field first (col->>'key').)"
	}
	return ""
}

// functionRemaps point a bare function name at its schema-qualified form. The
// search entry points are the ones agents reach for unqualified, because that
// is how they were callable before the schema reorganization moved them.
var functionRemaps = map[string]string{
	"search_text":         "timeline.search_text",
	"search_text_exact":   "timeline.search_text_exact",
	"search_hybrid":       "timeline.search_hybrid",
	"search_text_sources": "timeline.search_text_sources",
}

// clickHouseFunctions answer the ClickHouse functions agents write against
// PDW (seen 2026-10-13: toString(tuple(*)) to grep a whole row) with the
// PostgreSQL spelling. Keys are lower case, as Postgres reports them.
var clickHouseFunctions = map[string]string{
	"tostring":                "cast with x::text (a whole row: t::text)",
	"tuple":                   "a whole row as text is t::text; a row value is ROW(a, b)",
	"countif":                 "count(*) FILTER (WHERE cond)",
	"sumif":                   "sum(x) FILTER (WHERE cond)",
	"tostartofday":            "date_trunc('day', ts)",
	"tostartofweek":           "date_trunc('week', ts)",
	"tostartofmonth":          "date_trunc('month', ts)",
	"todate":                  "ts::date",
	"todatetime":              "x::timestamptz",
	"formatdatetime":          "to_char(ts, 'YYYY-MM-DD HH24:MI')",
	"arrayjoin":               "unnest(arr)",
	"grouparray":              "array_agg(x) or string_agg(x, ', ')",
	"uniq":                    "count(DISTINCT x)",
	"uniqexact":               "count(DISTINCT x)",
	"argmax":                  "(array_agg(x ORDER BY y DESC))[1]",
	"argmin":                  "(array_agg(x ORDER BY y))[1]",
	"lowerutf8":               "lower(x)",
	"tounixtimestamp":         "extract(epoch FROM ts)",
	"positioncaseinsensitive": "strpos(lower(s), lower(needle))",
}

// searchHitColumns is the exact output shape of timeline.search_text,
// timeline.search_text_exact, and timeline.search_hybrid — mirror of the
// composite type built in postgres.py (hit_type_columns_sql). It drifted once
// already: the 2026-08-19 overhaul added title/source_table/source_pk and the
// hint here kept describing the nine-column shape for a day. Its time column
// is occurred_at, the same name as timeline.events' (the event_ts mirror went
// with the 2026-10-25 rename).
const searchHitColumns = "source, subsource, context, who, occurred_at, account, ref, text, score, title, source_table, source_pk, priority"

// searchFunctionSignatures are printed when a caller misses a search
// function's signature — a wrong named parameter (limit_rows =>) or wrong
// argument shape on an already-qualified call. Telling that caller to
// schema-qualify what they already qualified sends them in circles.
var searchFunctionSignatures = map[string]string{
	"search_text":       "timeline.search_text(query text, max_results integer DEFAULT 50, sources text[] DEFAULT NULL, since timestamptz DEFAULT NULL, priorities text[] DEFAULT NULL)",
	"search_text_exact": "timeline.search_text_exact(query text, max_results integer DEFAULT 50, sources text[] DEFAULT NULL, since timestamptz DEFAULT NULL, priorities text[] DEFAULT NULL)",
	"search_hybrid":     "timeline.search_hybrid(query text, query_embedding text, embedding_model text, max_results integer DEFAULT 50, sources text[] DEFAULT NULL, since timestamptz DEFAULT NULL, priorities text[] DEFAULT NULL)",
}

var undefinedFunctionRe = regexp.MustCompile(`function ([a-zA-Z0-9_."]+)\s*\(`)

// undefinedFunctionHint fires on a missing function (SQLSTATE 42883). Query
// sessions run with Postgres' default '"$user", public' search_path — the same
// reason relations must be schema-qualified — so a bare search_text('needle')
// resolves to nothing. This error is the GOOD outcome: until the pre-schema-
// reorganization public.search_text copy was dropped, that call resolved to a
// stale function whose per-branch exception guard silently returned zero rows,
// so search looked empty instead of misqualified.
func undefinedFunctionHint(message string) string {
	if !strings.Contains(message, "42883") || !strings.Contains(message, "does not exist") {
		return ""
	}
	if strings.Contains(message, "round(double precision, integer)") {
		return "(hint: use round(x::numeric, 2).)"
	}
	match := undefinedFunctionRe.FindStringSubmatch(message)
	if match == nil {
		return ""
	}
	qualified := strings.ToLower(strings.ReplaceAll(match[1], `"`, ""))
	name := qualified
	if idx := strings.LastIndex(name, "."); idx >= 0 {
		name = name[idx+1:]
	}
	if postgres, ok := clickHouseFunctions[name]; ok {
		return "(hint: " + name + "() is ClickHouse — PDW is PostgreSQL 18. " + postgres + ".)"
	}
	if remap, ok := functionRemaps[name]; ok {
		if name == "search_hybrid" {
			// Hybrid search needs query embeddings the caller cannot produce
			// by hand, so printing the seven-argument signature sends an
			// agent to invent an embedding literal. There is one hybrid
			// search: the search tool (pdw search on the CLI). Measured
			// 2026-08-28: six sessions in 14 days tried this from SQL.
			return "(hint: hybrid search is the `search` tool (`pdw search '<terms>'` on the CLI, \"priorities\": [...] / --priority to scope by tier) — it embeds the query for you and fuses the semantic, keyword and literal legs. From SQL, timeline.search_text('needle', 50, priorities => ARRAY['self','direct']) is the ranked keyword path.)"
		}
		signature, hasSignature := searchFunctionSignatures[name]
		if hasSignature && (strings.HasPrefix(qualified, "timeline.") || strings.Contains(message, "=>")) {
			// The caller already qualified the function (or used a named
			// argument): the miss is the signature, not the schema path.
			return fmt.Sprintf("(hint: the signature is %s — the named parameters are max_results, sources, since, priorities — returning (%s).)", signature, searchHitColumns)
		}
		return fmt.Sprintf("(hint: call %s(...) — queries carry no warehouse search_path, so its functions must be schema-qualified just like its tables.)", remap)
	}
	return "(hint: no such function — queries carry no warehouse search_path, so schema-qualify warehouse functions: timeline.search_text('needle', 50) for ranked search, timeline.search_text_exact('needle', 50) for literal substrings. Run " + discoveryCall("") + " for the rest.)"
}

// undefinedTableHint fires on a missing relation (SQLSTATE 42P01). A known
// wrong name (slack_channels) is mapped to the right one; a schema-qualified
// name is answered from the catalog across schemas (catalogRelationHint);
// anything else points at schema_overview for the canonical table list.
func undefinedTableHint(message string) string {
	if !strings.Contains(message, "42P01") || !strings.Contains(message, "does not exist") {
		return ""
	}
	rel := strings.ToLower(quotedIdentifier(message))
	if inventedAgentSessionRelation(rel) {
		return fmt.Sprintf("(hint: there is no %s relation — agent-session turns are marts_ai_conversations.events (one row per turn or tool call: source, session_id, seq, occurred_at, role, text, tool_name), and marts_ai_conversations.sessions has one row per session. Order turns by seq; there is no turn_index.)", rel)
	}
	if remap, ok := tableRemaps[rel]; ok {
		return fmt.Sprintf("(hint: there is no %s relation — use %s. Run "+discoveryCall("")+" for the exact relation names.)", rel, remap)
	}
	if schema, name, qualified := strings.Cut(rel, "."); qualified {
		if hint := catalogRelationHint(schema, name); hint != "" {
			return hint
		}
	}
	return "(hint: no such relation — run " + discoveryCall("") + " for the relation list, or " + discoveryCall("<schema.table>") + " to have the closest matches named for you.)"
}

// catalogRelationHint names the relations closest to a missing schema.name,
// from the catalog alone (no database round trip), across schemas: in the week
// to 2026-11-30 base_calendar.events, marts_slack.messages and
// base_apple_voice_memos.transcript_segments were each answered with "no such
// relation" or "connected warehouses go through pdw call" while the relation
// sat one schema over. Ranking, best first: an authoritative synonym, the same
// name in the requested domain, a close name in the requested schema, a close
// name elsewhere in the domain, then the same name in any other schema. With
// none of those, the requested schema's own relations are listed. Only when
// no catalog relation is close and the schema does not exist does it point at
// the connections. Returns "" when the generic hint is the best answer.
func catalogRelationHint(schema, name string) string {
	type candidate struct{ schema, name string }
	known := false
	var candidates, inSchema []candidate
	for _, obj := range warehouse.Objects {
		if obj.Schema == schema {
			known = true
		}
		if !obj.IsRelation() || obj.QueryAccess == "denied" || (!obj.Discoverable && obj.QueryAccess != "app_only") {
			continue
		}
		c := candidate{obj.Schema, obj.Name}
		candidates = append(candidates, c)
		if obj.Schema == schema {
			inSchema = append(inSchema, c)
		}
	}
	sameDomain := func(other string) bool { return sameSchemaDomain(schema, other) }
	synonym := tableRemaps[strings.TrimPrefix(schema, "base_")+"_"+name]
	tier := func(c candidate) int {
		switch {
		// A synonym leads when it renames the relation (base_slack.channels
		// -> base_slack.conversations); one keeping the requested name is
		// ranked with the other same-name relations, marts first.
		case c.name != name && c.schema+"."+c.name == synonym:
			return 0
		case c.name == name && sameDomain(c.schema):
			return 1
		case c.schema == schema && relationNamesClose(name, c.name):
			return 2
		case sameDomain(c.schema) && relationNamesClose(name, c.name):
			return 3
		case c.name == name:
			return 4
		}
		return -1
	}
	type ranked struct {
		candidate
		tier, distance, layer int
	}
	var matches []ranked
	for _, c := range candidates {
		if t := tier(c); t >= 0 {
			matches = append(matches, ranked{c, t, relationEditDistance(name, c.name), relationLayerRank(c.schema)})
		}
	}
	slices.SortFunc(matches, func(a, b ranked) int {
		return cmp.Or(cmp.Compare(a.tier, b.tier), cmp.Compare(a.distance, b.distance), cmp.Compare(a.layer, b.layer),
			cmp.Compare(a.schema, b.schema), cmp.Compare(a.name, b.name))
	})
	display := func(rs []ranked) string {
		names := make([]string, 0, 3)
		for _, r := range rs[:min(3, len(rs))] {
			names = append(names, r.schema+"."+r.name)
		}
		return strings.Join(names, ", ")
	}
	prefix := "no such relation"
	if !known {
		prefix = "PDW has no schema " + schema
	}
	// Tier 4 (the same name in an unrelated schema) only leads when nothing
	// in the requested schema or domain is close.
	if len(matches) > 0 && matches[0].tier < 4 {
		return "(hint: " + prefix + " — suggestion: " + display(matches) + ". Run " + discoveryCall("") + " for exact relation names.)"
	}
	if len(inSchema) > 0 {
		slices.SortFunc(inSchema, func(a, b candidate) int { return cmp.Compare(a.name, b.name) })
		listed := make([]string, 0, 3)
		for _, c := range inSchema[:min(3, len(inSchema))] {
			listed = append(listed, schema+"."+c.name)
		}
		holds := strings.Join(listed, ", ")
		if more := len(inSchema) - len(listed); more > 0 {
			holds += fmt.Sprintf(" and %d more", more)
		}
		elsewhere := ""
		if len(matches) > 0 {
			elsewhere = "; " + name + " exists as " + display(matches)
		}
		return "(hint: no such relation — " + schema + " holds " + holds + elsewhere + ". Run schema_overview with that schema (`pdw schema " + schema + "`) for its whole list.)"
	}
	if len(matches) > 0 {
		return "(hint: " + prefix + " — suggestion: " + display(matches) + ". Run " + discoveryCall("") + " for exact relation names.)"
	}
	if !known {
		return fmt.Sprintf("(hint: PDW has no schema %s and no catalog relation is close; connected warehouses go through `pdw call <connection>__<tool>` (`pdw list`).)", schema)
	}
	return ""
}

// relationNamesClose reports whether a guessed relation name is near a real
// one: a typo (two edits), the same words with or without underscores, or one
// name's words a subset of the other's once plurals are folded
// (upstream_mutations ~ upstream_mutation_operations).
func relationNamesClose(want, have string) bool {
	if relationEditDistance(want, have) <= 2 || len(similarColumns(want, []string{have})) > 0 {
		return true
	}
	singular := func(name string) map[string]bool {
		words := map[string]bool{}
		for word := range columnWords(name) {
			if len(word) > 3 {
				word = strings.TrimSuffix(word, "s")
			}
			words[word] = true
		}
		return words
	}
	a, b := singular(want), singular(have)
	return len(a) > 0 && len(b) > 0 && (wordsSubset(a, b) || wordsSubset(b, a))
}

// relationLayerRank orders equally close relations the way C5 tells a
// consumer to read: timeline, then marts, derived and base.
func relationLayerRank(schema string) int {
	switch {
	case schema == "timeline":
		return 0
	case strings.HasPrefix(schema, "marts_"):
		return 1
	case strings.HasPrefix(schema, "derived_"):
		return 2
	case strings.HasPrefix(schema, "base_"):
		return 3
	}
	return 4
}

// inventedAgentSessionRelation recognizes the agent-session tables models
// invent: agent_sessions.turns (with turn_index) recurred in four sessions in
// the week to 2026-10-10, and nothing in the catalog is spelled like it.
func inventedAgentSessionRelation(rel string) bool {
	schema, name, qualified := strings.Cut(rel, ".")
	if !qualified {
		name, schema = rel, ""
	}
	if strings.Contains(schema, "agent_session") {
		return true
	}
	return strings.HasPrefix(name, "agent_session") || name == "turns" || name == "session_turns"
}

// undefinedColumnHint fires on a missing column (SQLSTATE 42703). A structural
// rename is corrected by name; a time-column guess is answered with the exact
// time column for the table actually queried (or the full per-source list when
// the table is ambiguous); anything else points at schema_overview.
func undefinedColumnHint(message, sql string) string {
	if !strings.Contains(message, "42703") || !strings.Contains(message, "does not exist") {
		return ""
	}
	if (strings.Contains(sql, "ops.upstream_mutation_requests") || strings.Contains(sql, "ops.upstream_mutation_operations")) && (quotedIdentifier(message) == "request_id" || quotedIdentifier(message) == "mutation_type" || strings.Contains(message, "column request_id ")) {
		return "(hint: the key is id; operations link to requests with request_id. Read topic mutations for the status query.)"
	}
	if hint := searchResultColumnHint(sql); hint != "" {
		return hint
	}
	col := strings.ToLower(quotedIdentifier(message))
	if hint := timelineEventsColumnHint(col, sql); hint != "" {
		return hint
	}
	if remap, ok := columnRemaps[col]; ok {
		return "(hint: " + remap + ". Run " + discoveryCall("<schema.table>") + " for the full column list.)"
	}
	if timeGuessColumns[col] {
		if table, column := soleTimeTable(sql); table != "" {
			return fmt.Sprintf("(hint: the primary time column on %s is %s (timestamp with time zone) — sources name it differently, so don't guess. Run %s for the rest.)", table, column, discoveryCall(table))
		}
		return "(hint: each source names its primary time column differently — " + timeColumnsList() + ", all timestamp with time zone. Run " + discoveryCall("<schema.table>") + " for the exact columns.)"
	}
	// Postgres computes its own Levenshtein suggestion and we now surface it
	// verbatim. When it fired, it is strictly better than this generic advice —
	// it names the actual column — so don't append a second, vaguer hint after it.
	if strings.Contains(message, "HINT: Perhaps you meant") {
		return ""
	}
	return "(hint: column names differ per source — run " + discoveryCall("<schema.table>") + " for the exact columns and their (type) annotations.)"
}

// searchHitOnlyColumns exist on a search FUNCTION's result and nowhere on
// timeline.events. They are the single most confused pair in the warehouse:
// the table and the functions describe the same events under different names.
var searchHitOnlyColumns = map[string]bool{
	"text": true, "score": true, "subsource": true,
	"account": true, "ref": true, "who": true,
}

// timelineEventsColumnHint fires when a search-hit column name is used against
// timeline.events itself. The generic "column names differ per source" advice
// is true and useless here, because the caller did not confuse two sources —
// they confused the table with the function that searches it.
func timelineEventsColumnHint(col, sql string) string {
	if !searchHitOnlyColumns[col] {
		return ""
	}
	lower := strings.ToLower(sql)
	if !containsWord(lower, "timeline.events") || searchFunctionCallRe.MatchString(sql) {
		return ""
	}
	hint := fmt.Sprintf(
		"(hint: %q is a column of the search FUNCTIONS' result, not of timeline.events. The table uses occurred_at (time, the same name as the hits'), actor (who), title, snippet (preview) and search_text (the indexed body), plus priority/source/source_table/source_pk. "+
			"timeline.search_text('needle', 50) returns (%s) instead — pick the one whose names you want.)",
		col, searchHitColumns)
	if col == "ref" {
		// The most common wrong column of the fortnight to 2026-09-30 (13
		// sessions): the caller holds a hit's ref and wants its row.
		hint = strings.TrimSuffix(hint, ")") + " " + columnRemaps["ref"] + ".)"
	}
	return hint
}

var searchFunctionCallRe = regexp.MustCompile(`(?i)(?:"?timeline"?\s*\.\s*)?"?(search_text(?:_exact)?|search_hybrid)"?\s*\(`)

// searchResultColumnHint keeps cross-source search inside SQL while making its
// table-valued function contract recoverable at the exact point callers guess
// a relation-style column (title/body/event_time are the recurring examples).
// describe_table cannot help here because search_text* are functions, not
// relations, so the generic undefined-column advice sends callers in circles.
func searchResultColumnHint(sql string) string {
	// Once a search hit is joined to another relation, the missing column may
	// belong to either side. Fall back to the generic relation guidance rather
	// than confidently attributing it to the function result.
	if containsWord(strings.ToLower(sql), "join") {
		return ""
	}
	match := searchFunctionCallRe.FindStringSubmatch(sql)
	if match == nil {
		return ""
	}
	function := "timeline." + strings.ToLower(match[1])
	return fmt.Sprintf(
		"(hint: %s() returns exactly (%s) — use occurred_at for time, text for the matched preview, and title for the headline; source_table + source_pk drill straight to the source row, and timeline.context(ref) fetches the surrounding events.)",
		function,
		searchHitColumns,
	)
}

// numericCastHint catches the classic Slack sync-state trap: cursor_ts is text
// and is often the empty string, so ::numeric raises SQLSTATE 22P02 on it.
func numericCastHint(message, sql string) string {
	if !strings.Contains(message, "22P02") || !strings.Contains(message, "numeric") {
		return ""
	}
	if !strings.Contains(strings.ToLower(sql), "cursor_ts") {
		return ""
	}
	return "(hint: ops.slack_sync_state.cursor_ts is text and is often '' (empty), which breaks ::numeric — guard it with NULLIF(cursor_ts, '')::numeric.)"
}

// soleTimeTable returns the table and its primary time column when the SQL
// references exactly one known event-bearing table. When zero or several
// appear (e.g. a join), it returns empty so the caller falls back to the full
// per-source list rather than risk naming the wrong table's column.
func soleTimeTable(sql string) (string, string) {
	lower := strings.ToLower(sql)
	table, column := "", ""
	for _, tc := range timeColumns {
		if !containsWord(lower, tc.table) {
			continue
		}
		if table != "" && table != tc.table {
			return "", ""
		}
		table, column = tc.table, tc.column
	}
	return table, column
}

func containsWord(haystack, word string) bool {
	re := regexp.MustCompile(`(^|[^a-z0-9_])` + regexp.QuoteMeta(word) + `($|[^a-z0-9_])`)
	return re.MatchString(haystack)
}

func timeColumnsList() string {
	parts := make([]string, 0, len(timeColumns))
	for _, tc := range timeColumns {
		parts = append(parts, tc.table+"."+tc.column)
	}
	return strings.Join(parts, ", ")
}

func quotedIdentifier(message string) string {
	m := quotedIdentifierRe.FindStringSubmatch(message)
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

func errorCSV(message string) string {
	out, err := rowsToCSV([]string{"error"}, []map[string]any{{"error": message}})
	if err != nil {
		return "error\n" + message
	}
	return out
}

func schemaTableRefs(result RawResult) []tableRef {
	tables := make([]tableRef, 0, len(result.Rows))
	for _, row := range result.Rows {
		schema := rowString(row, "schema")
		name := rowString(row, "name")
		if schema != "" && name != "" {
			tables = append(tables, tableRef{Schema: schema, Name: name})
		}
	}
	return tables
}

func describedColumnNames(result RawResult) []string {
	columns := make([]string, 0, len(result.Rows))
	for _, row := range result.Rows {
		name := rowString(row, "name")
		if name != "" {
			columns = append(columns, name)
		}
	}
	return columns
}

func describedColumnTypes(result RawResult) map[string]string {
	types := make(map[string]string, len(result.Rows))
	for _, row := range result.Rows {
		name := rowString(row, "name")
		if name == "" {
			continue
		}
		types[name] = rowString(row, "type")
	}
	return types
}

// columnHeadersWithTypes renders the per-table CSV header so each column name
// carries its Postgres type inline in parentheses, e.g. `is_deleted (bigint)`,
// `to_addresses (text[])`. Callers see the exact type on the column itself
// instead of guessing from truncated sample values, which is what led them to
// write predicates the planner rejects (`is_deleted = false` against a bigint,
// `to_addresses ILIKE ...` against a text[]).
func columnHeadersWithTypes(columns []string, types map[string]string) []string {
	headers := make([]string, len(columns))
	for i, column := range columns {
		typeName := types[column]
		if typeName == "" {
			typeName = "unknown"
		}
		headers[i] = column + " (" + typeName + ")"
	}
	return headers
}

func currentDatabaseName(result RawResult) string {
	if len(result.Rows) == 0 {
		return ""
	}
	name := rowString(result.Rows[0], "database")
	if name == "" && len(result.Columns) == 1 {
		name = rowString(result.Rows[0], result.Columns[0])
	}
	return name
}

func rowString(row map[string]any, column string) string {
	value, ok := row[column]
	if !ok || value == nil {
		return ""
	}
	return csvValue(value)
}

func normalizeFormat(format string) string {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "json", "ndjson":
		return strings.ToLower(strings.TrimSpace(format))
	default:
		return "csv"
	}
}

// hiddenReadableRelationNames lists the ops relations the query role may read.
func hiddenReadableRelationNames() []string {
	var names []string
	for _, rel := range warehouse.QueryReadableHiddenRelations() {
		names = append(names, rel.Schema+"."+rel.Name)
	}
	slices.Sort(names)
	return names
}

// discoveryCall gives the MCP and CLI spelling together on either surface.
func discoveryCall(relation string) string {
	if relation == "" {
		return "schema_overview (`pdw schema`)"
	}
	return "describe_table (`pdw columns " + relation + "`)"
}

// relationEditDistance bounds typo suggestions to two character edits.
func relationEditDistance(a, b string) int {
	previous := make([]int, len(b)+1)
	for j := range previous {
		previous[j] = j
	}
	for i := 1; i <= len(a); i++ {
		current := make([]int, len(b)+1)
		current[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 0
			if a[i-1] != b[j-1] {
				cost = 1
			}
			current[j] = min(current[j-1]+1, previous[j]+1, previous[j-1]+cost)
		}
		previous = current
	}
	return previous[len(b)]
}
