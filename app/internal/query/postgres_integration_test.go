package query

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func postgresURLForIntegrationTest(t *testing.T) string {
	t.Helper()
	postgresURL := os.Getenv("PDW_QUERY_POSTGRES_URL")
	if postgresURL == "" {
		t.Skip("PDW_QUERY_POSTGRES_URL is not set; integration reads require a dedicated unprivileged login")
	}
	return postgresURL
}

func TestQueryRoleSQLQuotesValidatedRole(t *testing.T) {
	got, err := queryRoleSQL("pdw_query")
	if err != nil {
		t.Fatalf("queryRoleSQL: %v", err)
	}
	if got != `SET LOCAL ROLE "pdw_query"` {
		t.Fatalf("queryRoleSQL = %q", got)
	}
}

func TestQueryRoleSQLRejectsInjection(t *testing.T) {
	if _, err := queryRoleSQL(`pdw_query"; RESET ROLE; --`); err == nil {
		t.Fatal("expected unsafe role to be rejected")
	}
}

func TestPostgresRunnerUsesRealPostgresDatabaseURL(t *testing.T) {
	runner, err := NewPostgresRunner(postgresURLForIntegrationTest(t), 5*time.Second)
	if err != nil {
		t.Fatalf("NewPostgresRunner returned error: %v", err)
	}
	defer runner.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := runner.Query(ctx, "SELECT 1 AS ok", 2)
	if err != nil {
		t.Fatalf("real Postgres query failed: %v", err)
	}
	if len(result.Rows) != 1 || result.Rows[0]["ok"] == nil {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestPostgresRunnerAssumesRestrictedRoleAndCannotReadPrivatePlaidTokens(t *testing.T) {
	role := os.Getenv("PDW_QUERY_POSTGRES_ROLE")
	if role == "" {
		t.Skip("PDW_QUERY_POSTGRES_ROLE is not set")
	}
	runner, err := NewPostgresRunnerWithRole(postgresURLForIntegrationTest(t), 5*time.Second, role)
	if err != nil {
		t.Fatalf("NewPostgresRunnerWithRole returned error: %v", err)
	}
	defer runner.Close()

	result, err := runner.Query(context.Background(), "SELECT current_user AS role", 1)
	if err != nil {
		t.Fatalf("query through restricted role failed: %v", err)
	}
	if len(result.Rows) != 1 || result.Rows[0]["role"] != role {
		t.Fatalf("query ran as %#v, want %q", result.Rows, role)
	}
	if _, err := runner.Query(context.Background(), "SELECT count(*) FROM base_plaid.accounts", 1); err != nil {
		t.Fatalf("restricted query role could not read a queryable Plaid table: %v", err)
	}
	if _, err := runner.Query(context.Background(), "SELECT access_token FROM private.plaid_item_tokens LIMIT 1", 1); err == nil {
		t.Fatal("restricted query role could select private Plaid tokens")
	}
}

func TestPostgresRunnerRejectsWrites(t *testing.T) {
	runner, err := NewPostgresRunner(postgresURLForIntegrationTest(t), 5*time.Second)
	if err != nil {
		t.Fatalf("NewPostgresRunner returned error: %v", err)
	}
	defer runner.Close()

	_, err = runner.Query(context.Background(), "CREATE TEMP TABLE pdw_ro_probe (x int)", 1)
	if err == nil {
		t.Fatal("expected read-only transaction to reject CREATE TEMP TABLE")
	}

	if _, err := runner.Query(context.Background(), "SELECT 1", 1); err != nil {
		t.Fatalf("read query failed after rejected write: %v", err)
	}
}

func TestPostgresRunnerAppliesStatementTimeout(t *testing.T) {
	runner, err := NewPostgresRunner(postgresURLForIntegrationTest(t), 5*time.Second)
	if err != nil {
		t.Fatalf("NewPostgresRunner returned error: %v", err)
	}
	defer runner.Close()
	runner.queryTimeout = 100 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = runner.Query(ctx, "SELECT pg_sleep(1)", 1)
	if err == nil {
		t.Fatal("expected pg_sleep query to be canceled by statement_timeout")
	}
	if !strings.Contains(err.Error(), "statement timeout") && !strings.Contains(err.Error(), "SQLSTATE 57014") {
		t.Fatalf("expected statement_timeout error, got %v", err)
	}
}

// C6: a response over two seconds uses the whole host before anyone optimizes
// further. The server default gives one statement 4 parallel workers on a
// 28-vCPU host; on 2026-10-03 slow searches ran at load 7/28 with zero CPU
// pressure. The query surface asks for more per statement (the cluster-wide
// max_parallel_workers still caps the total).
func TestPostgresRunnerRaisesParallelWorkersPerStatement(t *testing.T) {
	runner, err := NewPostgresRunner(postgresURLForIntegrationTest(t), 5*time.Second)
	if err != nil {
		t.Fatalf("NewPostgresRunner returned error: %v", err)
	}
	defer runner.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := runner.Query(ctx, "SELECT current_setting('max_parallel_workers_per_gather') AS n", 2)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if got := fmt.Sprint(result.Rows[0]["n"]); got != fmt.Sprint(queryParallelWorkersPerGather) {
		t.Fatalf("max_parallel_workers_per_gather = %s, want %d", got, queryParallelWorkersPerGather)
	}
}

func TestQueryParallelWorkersPerGatherUsesMostOfTheHost(t *testing.T) {
	if queryParallelWorkersPerGather < 12 {
		t.Fatalf("queryParallelWorkersPerGather = %d; the production host has 28 vCPUs", queryParallelWorkersPerGather)
	}
}

func TestPostgresRunnerRendersTimestampsByColumnType(t *testing.T) {
	runner, err := NewPostgresRunner(postgresURLForIntegrationTest(t), 5*time.Second)
	if err != nil {
		t.Fatalf("NewPostgresRunner returned error: %v", err)
	}
	result, err := runner.Query(context.Background(), `SELECT
		timestamptz '2026-10-12 18:30:00+00' AS tz,
		timestamptz '2026-10-12 18:30:00+00' AT TIME ZONE 'America/Chicago' AS local,
		date '2026-10-12' AS day`, 1)
	if err != nil {
		t.Fatalf("Query returned error: %v", err)
	}
	row := result.Rows[0]
	if row["tz"] != "2026-10-12T18:30:00Z" || row["local"] != "2026-10-12T13:30:00" || row["day"] != "2026-10-12" {
		t.Fatalf("row = %#v", row)
	}
}

// The query login has no EXECUTE on the advisory lock functions (postgres.py
// ADVISORY_LOCK_FUNCTIONS): a session lock a read took would outlive the
// read-only transaction's rollback on the pooled connection.
func TestPostgresRunnerCannotTakeAnAdvisoryLock(t *testing.T) {
	runner, err := NewPostgresRunner(postgresURLForIntegrationTest(t), 5*time.Second)
	if err != nil {
		t.Fatalf("NewPostgresRunner returned error: %v", err)
	}
	defer runner.Close()
	ctx := context.Background()
	for _, statement := range []string{
		"SELECT pg_advisory_lock(424242)",
		"SELECT pg_catalog.pg_try_advisory_lock(424242)",
		"SELECT pg_advisory_lock_shared(4242, 42)",
		"SELECT pg_advisory_xact_lock(424242)",
	} {
		if _, err := runner.Query(ctx, statement, 1); err == nil || !strings.Contains(err.Error(), "permission denied") {
			t.Fatalf("%s: want permission denied, got %v", statement, err)
		}
	}
	// The connection is still good for ordinary reads afterwards.
	for i := 0; i < 20; i++ {
		if _, err := runner.Query(ctx, "SELECT 1 AS ok", 1); err != nil {
			t.Fatalf("read %d after a refused lock: %v", i, err)
		}
	}
}

// Whatever a read managed to lock anyway (here through a SECURITY DEFINER
// function a superuser made, the one route the privilege does not close) is
// released before its connection goes back to the pool.
func TestPostgresRunnerReleasesAdvisoryLocksBeforeReturningTheConnection(t *testing.T) {
	queryURL := postgresURLForIntegrationTest(t)
	adminURL := strings.TrimSpace(os.Getenv("PDW_TEST_POSTGRES_URL"))
	if adminURL == "" {
		t.Skip("PDW_TEST_POSTGRES_URL is not set; the test needs a superuser to make the locking function")
	}
	ctx := context.Background()
	admin, err := sql.Open("pgx", adminURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := fmt.Sprintf("pdw_lock_hygiene_%d", time.Now().UnixNano())
	for _, statement := range []string{
		`CREATE SCHEMA ` + schema,
		`CREATE FUNCTION ` + schema + `.take_lock(key bigint) RETURNS boolean LANGUAGE sql SECURITY DEFINER AS 'SELECT pg_catalog.pg_try_advisory_lock(key)'`,
		`GRANT USAGE ON SCHEMA ` + schema + ` TO pdw_query`,
	} {
		if _, err := admin.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	t.Cleanup(func() { _, _ = admin.ExecContext(context.Background(), `DROP SCHEMA `+schema+` CASCADE`) })

	runner, err := NewPostgresRunner(queryURL, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPostgresRunner returned error: %v", err)
	}
	defer runner.Close()
	const key = 7310042
	result, err := runner.Query(ctx, fmt.Sprintf("SELECT %s.take_lock(%d) AS locked", schema, key), 1)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(result.Rows) != 1 || result.Rows[0]["locked"] != true {
		t.Fatalf("the function did not take the lock: %#v", result.Rows)
	}
	var held int
	if err := admin.QueryRowContext(ctx, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = $1 AND classid = 0 AND granted`, key).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if held != 0 {
		t.Fatalf("a returned query connection still holds %d advisory lock(s)", held)
	}
	var free bool
	if err := admin.QueryRowContext(ctx, `SELECT pg_try_advisory_lock($1::bigint)`, key).Scan(&free); err != nil {
		t.Fatal(err)
	}
	if !free {
		t.Fatal("the lock a read took is still held after the read returned")
	}
	_, _ = admin.ExecContext(ctx, `SELECT pg_advisory_unlock($1::bigint)`, key)
}
