package query

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/zachlatta/personal-data-warehouse/app/internal/logsafe"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
)

// queryParallelWorkersPerGather is the per-statement parallel worker budget for
// every query the app runs (the agent SQL surface and search). See C6.
const queryParallelWorkersPerGather = 16

type PostgresRunner struct {
	db           *sql.DB
	queryTimeout time.Duration
	queryRole    string
}

const (
	tooManyConnectionsSQLState = "53300"
	tooManyConnectionsMessage  = "the warehouse is out of database connections; retry in a few seconds and do not fan out parallel searches; use one SQL query or `pdw run` for bulk lookups"
)

var tooManyConnectionsBackoff = []time.Duration{
	100 * time.Millisecond,
	250 * time.Millisecond,
	500 * time.Millisecond,
	1000 * time.Millisecond,
}

func NewPostgresRunner(databaseURL string, timeout time.Duration) (*PostgresRunner, error) {
	return NewPostgresRunnerWithRole(databaseURL, timeout, "pdw_query")
}

func NewPostgresRunnerWithRole(databaseURL string, timeout time.Duration, queryRole string) (*PostgresRunner, error) {
	return NewPostgresRunnerWithSpec(databaseURL, timeout, queryRole, pgpool.PoolQuery)
}

// NewPostgresRunnerWithSpec opens a query runner using a named pgpool.Spec
// (for example pgpool.PoolTimeline for a dedicated timeline database).
func NewPostgresRunnerWithSpec(databaseURL string, timeout time.Duration, queryRole string, spec pgpool.Spec) (*PostgresRunner, error) {
	if _, err := queryRoleSQL(queryRole); err != nil {
		return nil, err
	}
	logger := slog.Default().With("component", "postgres")
	started := time.Now()
	logger.Info("opening Postgres connection", "pool", spec.Name, "timeout", timeout)
	db, err := pgpool.Open(databaseURL, spec)
	if err != nil {
		logger.Error("Postgres open failed", "pool", spec.Name, "error", err)
		return nil, err
	}
	effectiveTimeout := timeout
	if effectiveTimeout <= 0 {
		effectiveTimeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), effectiveTimeout)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		logger.Error("Postgres ping failed", "pool", spec.Name, "error", err, "duration", time.Since(started))
		return nil, err
	}
	logger.Info("Postgres connection ready", "pool", spec.Name, "duration", time.Since(started))
	return &PostgresRunner{db: db, queryTimeout: effectiveTimeout, queryRole: queryRole}, nil
}

func (r *PostgresRunner) Close() error {
	if r == nil || r.db == nil {
		return nil
	}
	err := r.db.Close()
	if err != nil {
		slog.Default().With("component", "postgres").Error("Postgres close failed", "error", err)
	} else {
		slog.Default().With("component", "postgres").Info("Postgres connection closed")
	}
	return err
}

func (r *PostgresRunner) Query(ctx context.Context, statement string, maxRows int) (RawResult, error) {
	return r.QueryArgs(ctx, statement, nil, maxRows)
}

// QueryArgs runs a parameterized statement ($1-style placeholders). App-owned
// SQL (like the timeline endpoints) uses this so caller-supplied values ride
// as bind parameters instead of being spliced into SQL text.
func (r *PostgresRunner) QueryArgs(ctx context.Context, statement string, args []any, maxRows int) (RawResult, error) {
	logger := slog.Default().With("component", "postgres")
	logger = logger.With(logsafe.SQL(statement)...)
	started := time.Now()
	logger.DebugContext(ctx, "Postgres query dispatch", "max_rows", maxRows)

	// The read holds one pooled connection for its whole life, so the
	// connection can be cleaned after the transaction ends and before it goes
	// back to the pool (releaseQueryConn).
	var conn *sql.Conn
	tx, err := beginReadOnlyTxWithRetry(ctx, func(c context.Context) (*sql.Tx, error) {
		cn, err := r.db.Conn(c)
		if err != nil {
			return nil, err
		}
		tx, err := cn.BeginTx(c, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			_ = cn.Close()
			return nil, err
		}
		conn = cn
		return tx, nil
	}, sleepWithContext)
	if err != nil {
		logger.ErrorContext(ctx, "Postgres begin read-only tx failed", "error", err, "duration", time.Since(started))
		return RawResult{}, err
	}
	// Deferred first, so it runs after the rollback below.
	defer releaseQueryConn(conn)
	defer func() { _ = tx.Rollback() }()
	if err := checkQuerySession(ctx, tx, r.queryRole); err != nil {
		logger.ErrorContext(ctx, "unsafe query database login refused", "error", err)
		return RawResult{}, err
	}

	timeoutMs := r.queryTimeout.Milliseconds()
	if timeoutMs <= 0 {
		timeoutMs = 30000
	}
	// SET LOCAL is effective here because every query runs inside an explicit
	// transaction; under autocommit it would only affect the SET statement.
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", timeoutMs)); err != nil {
		logger.ErrorContext(ctx, "Postgres set statement_timeout failed", "error", err, "duration", time.Since(started))
		return RawResult{}, err
	}
	// C6: a slow statement should use the host, not 5 of its 28 vCPUs (the
	// server default of 4 workers per Gather). Measured 2026-10-03: searches of
	// 7.6 s and 9.0 s ran at load 7/28 with zero CPU pressure. The cluster-wide
	// max_parallel_workers still bounds the total across concurrent callers;
	// the planner only reaches this many workers on the large relations.
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL max_parallel_workers_per_gather = %d", queryParallelWorkersPerGather)); err != nil {
		logger.ErrorContext(ctx, "Postgres set max_parallel_workers_per_gather failed", "error", err, "duration", time.Since(started))
		return RawResult{}, err
	}
	if roleSQL, err := queryRoleSQL(r.queryRole); err != nil {
		return RawResult{}, err
	} else if roleSQL != "" {
		if _, err := tx.ExecContext(ctx, roleSQL); err != nil {
			logger.ErrorContext(ctx, "Postgres assume query role failed", "role", r.queryRole, "error", err, "duration", time.Since(started))
			return RawResult{}, err
		}
	}

	rows, err := tx.QueryContext(ctx, statement, args...)
	if err != nil {
		err = withPostgresDiagnostics(err)
		logger.ErrorContext(ctx, "Postgres query dispatch failed", "error_class", logsafe.ErrorClass(err), "duration", time.Since(started))
		return RawResult{}, err
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		logger.ErrorContext(ctx, "Postgres columns read failed", "error_class", logsafe.ErrorClass(err), "duration", time.Since(started))
		return RawResult{}, err
	}
	// The scanned time.Time cannot tell a timestamptz from a wall-clock
	// timestamp or a date, so render by the column's declared type.
	dbTypes := make([]string, len(columns))
	if columnTypes, err := rows.ColumnTypes(); err == nil {
		for i, columnType := range columnTypes {
			dbTypes[i] = columnType.DatabaseTypeName()
		}
	}
	result := RawResult{Columns: columns}
	for rows.Next() {
		if maxRows > 0 && len(result.Rows) >= maxRows {
			break
		}
		values := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			logger.ErrorContext(ctx, "Postgres row scan failed", "error_class", logsafe.ErrorClass(err), "duration", time.Since(started))
			return RawResult{}, err
		}
		row := make(map[string]any, len(columns))
		for i, column := range columns {
			row[column] = normalizeValue(values[i], dbTypes[i])
		}
		result.Rows = append(result.Rows, row)
	}
	if err := rows.Err(); err != nil {
		logger.ErrorContext(ctx, "Postgres rows iteration failed", "error_class", logsafe.ErrorClass(err), "duration", time.Since(started))
		return RawResult{}, err
	}
	logger.DebugContext(ctx, "Postgres query returned", "rows", len(result.Rows), "columns", len(result.Columns), "duration", time.Since(started))
	return result, nil
}

// releaseQueryConn hands a read's connection back to the pool with no
// advisory lock held. A session-level lock survives the read-only
// transaction's rollback, and on a pooled connection it would block a token
// revoke or a mutation worker claim for as long as the connection idles. The
// query login cannot call the lock functions (postgres.py
// ADVISORY_LOCK_FUNCTIONS) and the SQL guard refuses them by name, but a
// function running as its owner still could, so every connection is cleared
// on the way back. pg_advisory_unlock_all stays callable by the login and
// releases only this session's own locks. DISCARD ALL would also drop pgx's
// prepared statement cache. A connection that cannot be cleared is closed,
// never reused, and the read's own result is unaffected.
func releaseQueryConn(conn *sql.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := conn.ExecContext(ctx, `SELECT pg_catalog.pg_advisory_unlock_all()`); err != nil {
		slog.Default().With("component", "postgres").Warn("query connection discarded: releasing its advisory locks failed", "error", err)
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	_ = conn.Close()
}

func isTooManyConnections(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == tooManyConnectionsSQLState {
		return true
	}
	return strings.Contains(err.Error(), "SQLSTATE "+tooManyConnectionsSQLState)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// beginReadOnlyTxWithRetry retries transient SQLSTATE 53300 connection
// exhaustion with short backoff (~1.85s total) before returning an
// agent-readable error that still wraps the underlying PgError for SQLSTATE
// telemetry.
func beginReadOnlyTxWithRetry(
	ctx context.Context,
	begin func(context.Context) (*sql.Tx, error),
	sleep func(context.Context, time.Duration) error,
) (*sql.Tx, error) {
	tx, err := begin(ctx)
	if err == nil || !isTooManyConnections(err) {
		return tx, err
	}
	lastErr := err
	for _, delay := range tooManyConnectionsBackoff {
		if sleepErr := sleep(ctx, delay); sleepErr != nil {
			return nil, &postgresError{err: lastErr, text: tooManyConnectionsMessage}
		}
		tx, err = begin(ctx)
		if err == nil {
			return tx, nil
		}
		if !isTooManyConnections(err) {
			return nil, err
		}
		lastErr = err
	}
	return nil, &postgresError{err: lastErr, text: tooManyConnectionsMessage}
}

// postgresError carries a Postgres error whose text has been widened to
// include the server's own DETAIL and HINT.
type postgresError struct {
	err  error
	text string
}

func (e *postgresError) Error() string { return e.text }
func (e *postgresError) Unwrap() error { return e.err }

// withPostgresDiagnostics restores the diagnostics pgx drops on the floor.
// pgconn.PgError.Error() renders only "severity: message (SQLSTATE code)", so
// the server's DETAIL and — far more usefully — its HINT never reached callers.
// Postgres computes a Levenshtein-based suggestion for undefined columns and
// tables ("Perhaps you meant to reference the column messages.message_at"),
// which is exactly the answer for the long tail of one-off wrong column names
// that no hand-maintained remap table can cover. It was there all along and we
// were discarding it.
func withPostgresDiagnostics(err error) error {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return err
	}
	var extra []string
	if pgErr.Detail != "" {
		extra = append(extra, "DETAIL: "+pgErr.Detail)
	}
	if pgErr.Hint != "" {
		extra = append(extra, "HINT: "+pgErr.Hint)
	}
	if len(extra) == 0 {
		return err
	}
	return &postgresError{err: err, text: pgErr.Error() + " " + strings.Join(extra, " ")}
}

var postgresRoleIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// CheckQuerySafety also gates scripts which do not issue SQL. QueryArgs checks
// again on the actual transaction/connection before every warehouse read.
func (r *PostgresRunner) CheckQuerySafety(ctx context.Context) error {
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return checkQuerySession(ctx, tx, r.queryRole)
}

func checkQuerySession(ctx context.Context, tx *sql.Tx, role string) error {
	if role == "" {
		return fmt.Errorf("query role is not configured; configure PDW_QUERY_POSTGRES_ROLE and PDW_QUERY_POSTGRES_URL")
	}
	var safe bool
	// A restricted effective role is insufficient: SQL can RESET ROLE or call
	// set_config. The authenticated login must have no route to another role.
	// pg_has_role(...,'MEMBER') includes indirect/admin memberships, even when
	// their SET option is currently disabled. Reject those conservatively too.
	err := tx.QueryRowContext(ctx, `SELECT
 NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r
   WHERE (r.rolname=session_user OR r.rolname=$1)
   AND (r.rolsuper OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication OR r.rolbypassrls))
 AND EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=$1)
 AND session_user <> $1
 AND pg_catalog.pg_has_role(session_user,$1,'MEMBER')
 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname NOT IN (session_user,$1)
                 AND pg_catalog.pg_has_role(session_user,r.oid,'MEMBER'))
 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_shdepend WHERE refclassid='pg_catalog.pg_authid'::regclass
   AND refobjid=(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=session_user)
   AND (deptype='o' OR (deptype='a' AND classid<>'pg_catalog.pg_database'::regclass)))`, role).Scan(&safe)
	if err != nil {
		return fmt.Errorf("cannot verify query login safety: %w", err)
	}
	if !safe {
		return fmt.Errorf("unsafe query database login: use PDW_QUERY_POSTGRES_URL with an unprivileged login that belongs only to the configured query role")
	}
	return nil
}

func queryRoleSQL(role string) (string, error) {
	if role == "" {
		return "", nil
	}
	if !postgresRoleIdentifier.MatchString(role) {
		return "", fmt.Errorf("query Postgres role must be a valid identifier")
	}
	return `SET LOCAL ROLE "` + role + `"`, nil
}

// normalizeValue renders a scanned value for JSON. dbType is the Postgres
// type name of the column. Only timestamptz is an instant, so only it gets a
// "Z"; a timestamp without time zone (what AT TIME ZONE 'America/Denver'
// returns) is a wall-clock reading and keeps no zone suffix, and a date is a
// bare day. A local 09:17 rendered as "09:17:00Z" reads as an instant, so an
// agent converts it to the zone a second time and reports the wrong hour.
func normalizeValue(value any, dbType string) any {
	switch v := value.(type) {
	case nil:
		return nil
	case []byte:
		return string(v)
	case time.Time:
		switch dbType {
		case "TIMESTAMP":
			return v.Format("2006-01-02T15:04:05.999999999")
		case "DATE":
			return v.Format("2006-01-02")
		}
		return v.UTC().Format(time.RFC3339Nano)
	}
	if _, err := json.Marshal(value); err == nil {
		return value
	}
	return fmt.Sprint(value)
}
