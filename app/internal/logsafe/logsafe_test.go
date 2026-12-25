package logsafe

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestErrorClass(t *testing.T) {
	for want, err := range map[string]error{
		"":               nil,
		"sqlstate_42601": fmt.Errorf("leg: %w", &pgconn.PgError{Code: "42601", Message: "near sample words"}),
		"sqlstate_57014": errors.New("ERROR: canceling statement (SQLSTATE 57014)"),
		"timeout":        fmt.Errorf("read: %w", context.DeadlineExceeded),
		"canceled":       context.Canceled,
		"connection":     driver.ErrBadConn,
		"error":          errors.New("sample words"),
	} {
		if got := ErrorClass(err); got != want {
			t.Errorf("ErrorClass(%v) = %q, want %q", err, got, want)
		}
	}
}

func TestSQLNamesAStatementByFingerprintAndLength(t *testing.T) {
	// printf 'SELECT 1' | shasum -a 256
	if got := fmt.Sprint(SQL("SELECT 1")...); got != fmt.Sprint("sql_sha256", "e004ebd5b553", "sql_chars", 8) {
		t.Fatal(got)
	}
}
