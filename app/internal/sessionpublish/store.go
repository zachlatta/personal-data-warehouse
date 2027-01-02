// Package sessionpublish stores the site sessions that the local
// `pdw <site> publish-session` helpers capture, so the server-side pollers and
// the Slack writer can sign in. Each goes in its own private table, one row per
// (account, session_key).
//
// The tables are the ones the Python warehouse manages; the CREATE here is the
// idempotent twin, so the first publish works before any poll has run.
package sessionpublish

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// Site is one service whose session can be published. A field has the same name
// in the request and in the table; one that ends in _expires_at is a time.
type Site struct {
	Name     string
	Endpoint string
	Table    string // catalog id
	Pool     pgpool.Spec

	Columns      string   // the table's own columns, besides the shared ones
	AddedColumns []string // columns a table made before them still lacks

	Fields     []string
	Required   []string
	Hashed     string // the secret that identifies the session, as HashColumn
	HashColumn string
	Acked      []string // the fields that are no secret, returned to the client

	// ClearsHealth resets status and error: a publish is an explicit repair by
	// hand, so it always wins over whatever the poller last recorded.
	ClearsHealth bool
	Validate     func(Credential) error
}

// Credential is a captured session, by field name.
type Credential map[string]string

// Ack is the secret-free acknowledgement returned to the client.
type Ack map[string]any

// Store upserts a session credential keyed by (account, session_key).
type Store interface {
	Upsert(ctx context.Context, account, sessionKey string, credential Credential, now time.Time) (Ack, error)
}

// PostgresStore is the production Store.
type PostgresStore struct {
	site    Site
	db      *sql.DB
	timeout time.Duration
}

// NewPostgresStore opens a lazy connection pool (it does not dial until first
// use, so constructing one is safe even when the DB is unreachable).
func NewPostgresStore(site Site, databaseURL string, timeout time.Duration) (*PostgresStore, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	db, err := pgpool.Open(databaseURL, site.Pool)
	if err != nil {
		return nil, err
	}
	return &PostgresStore{site: site, db: db, timeout: timeout}, nil
}

func (s *PostgresStore) Close() error { return s.db.Close() }

// ensureSQL takes the schema from the catalog rather than restating it, so a
// catalog move cannot leave the app provisioning an orphan schema.
func (site Site) ensureSQL() []string {
	relation := warehouse.SQLRelation(site.Table)
	statements := []string{
		"CREATE SCHEMA IF NOT EXISTS " + warehouse.QuoteIdent(warehouse.SchemaOf(site.Table)),
		"CREATE TABLE IF NOT EXISTS " + relation + ` (
    account text NOT NULL,
    session_key text NOT NULL DEFAULT 'default',` + site.Columns + `
    published_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now(),
    sync_version bigint NOT NULL DEFAULT 1,
    PRIMARY KEY (account, session_key)
)`,
	}
	for _, column := range site.AddedColumns {
		statements = append(statements, "ALTER TABLE "+relation+" ADD COLUMN IF NOT EXISTS "+column)
	}
	return statements
}

func (s *PostgresStore) Upsert(ctx context.Context, account, sessionKey string, credential Credential, now time.Time) (Ack, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for _, statement := range s.site.ensureSQL() {
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return nil, fmt.Errorf("ensure %s: %w", s.site.Table, err)
		}
	}
	sum := sha256.Sum256([]byte(credential[s.site.Hashed]))
	hash := hex.EncodeToString(sum[:])
	now = now.UTC()

	columns := []string{"account", "session_key"}
	values := []any{account, sessionKey}
	set := func(column string, value any) {
		columns = append(columns, column)
		values = append(values, value)
	}
	for _, field := range s.site.Fields {
		set(field, credential.value(field))
	}
	set(s.site.HashColumn, hash)
	set("published_at", now)
	set("updated_at", now)
	set("sync_version", now.UnixMicro())
	if s.site.ClearsHealth {
		set("status", "ok")
		set("error", "")
	}
	parameters := make([]string, len(columns))
	updates := make([]string, 0, len(columns))
	for i, column := range columns {
		parameters[i] = fmt.Sprintf("$%d", i+1)
		if i >= 2 {
			updates = append(updates, column+" = EXCLUDED."+column)
		}
	}
	upsert := "INSERT INTO " + warehouse.SQLRelation(s.site.Table) + " (" + strings.Join(columns, ", ") +
		") VALUES (" + strings.Join(parameters, ", ") +
		") ON CONFLICT (account, session_key) DO UPDATE SET " + strings.Join(updates, ", ")
	if _, err := s.db.ExecContext(ctx, upsert, values...); err != nil {
		return nil, fmt.Errorf("upsert %s: %w", s.site.Table, err)
	}

	ack := Ack{"account": account, "session_key": sessionKey, s.site.HashColumn: hash, "updated_at": now}
	for _, field := range s.site.Acked {
		ack[field] = credential.value(field)
	}
	return ack, nil
}

// value is a field as it is stored. A missing or unreadable expiry becomes the
// warehouse's epoch sentinel: rejecting a good credential over it would be a
// much worse failure than an unknown expiry.
func (c Credential) value(field string) any {
	if !strings.HasSuffix(field, "_expires_at") {
		return c[field]
	}
	parsed, err := time.Parse(time.RFC3339, c[field])
	if err != nil {
		return time.Unix(0, 0).UTC()
	}
	return parsed.UTC()
}
