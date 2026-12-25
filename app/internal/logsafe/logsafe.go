// Package logsafe says in a log line what a statement or an error was, without
// its words. A statement, an error that repeats one and the rows it read are
// the caller's; a log line carries only what these functions return.
package logsafe

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"net"
	"regexp"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
)

// SQL is the log fields that name a statement: a short fingerprint, the same
// for every run of the same text, and its length.
func SQL(statement string) []any {
	sum := sha256.Sum256([]byte(statement))
	return []any{"sql_sha256", hex.EncodeToString(sum[:])[:12], "sql_chars", utf8.RuneCountInString(statement)}
}

// ErrorClass is what kind of error err is, "" for none. Postgres names its own
// kinds; https://www.postgresql.org/docs/current/errcodes-appendix.html lists them.
func ErrorClass(err error) string {
	if err == nil {
		return ""
	}
	if state := SQLState(err); state != "" {
		return "sqlstate_" + state
	}
	var network net.Error
	var connect *pgconn.ConnectError
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.As(err, &connect), errors.As(err, &network), errors.Is(err, driver.ErrBadConn):
		return "connection"
	}
	return "error"
}

var sqlState = regexp.MustCompile(`SQLSTATE ([0-9A-Z]{5})`)

// SQLState is the SQLSTATE of a Postgres error, "" for any other.
func SQLState(err error) string {
	if err == nil {
		return ""
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code != "" {
		return pgErr.Code
	}
	if match := sqlState.FindStringSubmatch(err.Error()); match != nil {
		return match[1]
	}
	return ""
}
