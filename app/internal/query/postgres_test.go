package query

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
)

func TestPostgresPoolIsBoundedAndKeepsConnectionsWarm(t *testing.T) {
	t.Parallel()
	db, err := pgpool.Open("postgres://user@127.0.0.1:1/postgres", pgpool.PoolQuery)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	stats := db.Stats()
	if stats.MaxOpenConnections != pgpool.PoolQuery.MaxOpen {
		t.Fatalf("MaxOpenConnections = %d, want %d", stats.MaxOpenConnections, pgpool.PoolQuery.MaxOpen)
	}
	if pgpool.PoolQuery.MaxOpen <= 0 || pgpool.PoolQuery.MaxOpen >= 60 {
		t.Fatalf("open cap %d must be positive and well under the server's max_connections", pgpool.PoolQuery.MaxOpen)
	}
	if pgpool.PoolQuery.MaxIdle < 4 || pgpool.PoolQuery.MaxIdle > pgpool.PoolQuery.MaxOpen {
		t.Fatalf("idle cap %d must keep connections warm without exceeding the open cap", pgpool.PoolQuery.MaxIdle)
	}
	if pgpool.DefaultConnMaxLifetime <= 0 || pgpool.DefaultConnMaxIdleTime <= 0 {
		t.Fatalf("connections must be recycled and idle-evicted")
	}
}

func TestBeginTxRetriesSQLState53300ThenReturnsAgentReadableError(t *testing.T) {
	t.Parallel()
	pgErr := &pgconn.PgError{
		Severity: "FATAL",
		Code:     "53300",
		Message:  "remaining connection slots are reserved for roles with the SUPERUSER attribute",
	}
	attempts := 0
	var slept time.Duration
	_, err := beginReadOnlyTxWithRetry(
		context.Background(),
		func(context.Context) (*sql.Tx, error) {
			attempts++
			return nil, pgErr
		},
		func(_ context.Context, d time.Duration) error {
			slept += d
			return nil
		},
	)
	if err == nil {
		t.Fatalf("expected error after exhausting retries")
	}
	if attempts < 3 {
		t.Fatalf("expected multiple retry attempts on 53300, got %d", attempts)
	}
	if slept <= 0 || slept > 3*time.Second {
		t.Fatalf("expected total backoff around ~2s, got %s", slept)
	}
	const wantMsg = "the warehouse is out of database connections; retry in a few seconds and do not fan out parallel searches; use one SQL query or `pdw run` for bulk lookups"
	if !strings.Contains(err.Error(), wantMsg) {
		t.Fatalf("error = %q, want to contain %q", err.Error(), wantMsg)
	}
	var unwrapped *pgconn.PgError
	if !errors.As(err, &unwrapped) || unwrapped.Code != "53300" {
		t.Fatalf("expected error to wrap *pgconn.PgError with code 53300, got %v", err)
	}
}

func TestBeginTxRetriesSQLState53300AndSucceedsOnRecovery(t *testing.T) {
	t.Parallel()
	pgErr := &pgconn.PgError{Code: "53300", Message: "too many connections"}
	attempts := 0
	wantTx := &sql.Tx{}
	got, err := beginReadOnlyTxWithRetry(
		context.Background(),
		func(context.Context) (*sql.Tx, error) {
			attempts++
			if attempts < 3 {
				return nil, pgErr
			}
			return wantTx, nil
		},
		func(context.Context, time.Duration) error { return nil },
	)
	if err != nil {
		t.Fatalf("unexpected error after transient 53300: %v", err)
	}
	if got != wantTx || attempts != 3 {
		t.Fatalf("got tx=%v attempts=%d, want wantTx and 3 attempts", got, attempts)
	}
}

func TestBeginTxDoesNotRetryNon53300Error(t *testing.T) {
	t.Parallel()
	otherErr := &pgconn.PgError{Code: "42P01", Message: "undefined table"}
	attempts := 0
	_, err := beginReadOnlyTxWithRetry(
		context.Background(),
		func(context.Context) (*sql.Tx, error) {
			attempts++
			return nil, otherErr
		},
		func(context.Context, time.Duration) error { return nil },
	)
	if !errors.Is(err, otherErr) || attempts != 1 {
		t.Fatalf("got err=%v attempts=%d, want otherErr in 1 attempt", err, attempts)
	}
}
