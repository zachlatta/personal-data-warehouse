package query

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// scriptedDB is a database that passes the runner's safety check and answers
// any other statement with one row, or with an error that repeats it.
type scriptedDB struct{ refuse bool }

func (d scriptedDB) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d scriptedDB) Driver() driver.Driver                        { return nil }
func (d scriptedDB) Prepare(string) (driver.Stmt, error)          { return nil, driver.ErrSkip }
func (d scriptedDB) Close() error                                 { return nil }
func (d scriptedDB) Begin() (driver.Tx, error)                    { return d, nil }
func (d scriptedDB) Commit() error                                { return nil }
func (d scriptedDB) Rollback() error                              { return nil }
func (d scriptedDB) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return d, nil
}

func (d scriptedDB) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.ResultNoRows, nil
}

func (d scriptedDB) QueryContext(_ context.Context, statement string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(statement, "pg_shdepend") {
		return &oneRow{value: true}, nil
	}
	if d.refuse {
		return nil, &pgconn.PgError{Severity: "ERROR", Code: "42703", Message: "no column in " + statement, Detail: statement}
	}
	return &oneRow{value: "amber lantern seven quartz"}, nil
}

type oneRow struct {
	value any
	read  bool
}

func (r *oneRow) Columns() []string { return []string{"value"} }
func (r *oneRow) Close() error      { return nil }
func (r *oneRow) Next(dest []driver.Value) error {
	if r.read {
		return io.EOF
	}
	r.read, dest[0] = true, r.value
	return nil
}

func TestThePostgresRunnerLogsAStatementByFingerprint(t *testing.T) {
	const statement = "SELECT 'cobalt harbor nine willow' AS value"
	for _, refuse := range []bool{false, true} {
		var logs bytes.Buffer
		before := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		t.Cleanup(func() { slog.SetDefault(before) })

		db := sql.OpenDB(scriptedDB{refuse: refuse})
		runner := &PostgresRunner{db: db, queryRole: "sample_reader"}
		result, err := runner.Query(context.Background(), statement, 5)
		_ = db.Close()
		if refuse && (err == nil || !strings.Contains(err.Error(), statement)) {
			t.Fatalf("the caller was told %v", err)
		}
		if !refuse && (err != nil || result.Rows[0]["value"] != "amber lantern seven quartz") {
			t.Fatalf("%v %v", result, err)
		}
		for _, words := range []string{"cobalt harbor", "amber lantern"} {
			if strings.Contains(logs.String(), words) {
				t.Errorf("a log line carries %q:\n%s", words, logs.String())
			}
		}
		// The first 12 hex digits of the statement's SHA-256.
		if !strings.Contains(logs.String(), `"sql_sha256":"`) || !strings.Contains(logs.String(), `"sql_chars":43`) {
			t.Errorf("no line names the statement by fingerprint:\n%s", logs.String())
		}
		if refuse && !strings.Contains(logs.String(), `"error_class":"sqlstate_42703"`) {
			t.Errorf("no line says why it failed:\n%s", logs.String())
		}
	}
}
