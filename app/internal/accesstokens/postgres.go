package accesstokens

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// epoch is the warehouse's "never" (see "Absence is the epoch, not NULL").
var epoch = time.Unix(0, 0).UTC()

// The Python warehouse creates the same table in
// ensure_app_access_token_tables (postgres.py); this is the idempotent twin so
// the first token works before any Dagster run.
var ensureStatements = []string{
	"CREATE SCHEMA IF NOT EXISTS " + warehouse.QuoteIdent(warehouse.SchemaOf("app_access_tokens")),
	`CREATE TABLE IF NOT EXISTS @app_access_tokens (
		id text PRIMARY KEY,
		kind text NOT NULL,
		scope text NOT NULL,
		client_name text NOT NULL DEFAULT '',
		label text NOT NULL DEFAULT '',
		created_by text NOT NULL DEFAULT '',
		secret_sha256 text NOT NULL,
		created_at timestamptz NOT NULL DEFAULT now(),
		last_used_at timestamptz NOT NULL DEFAULT now(),
		idle_timeout_seconds bigint NOT NULL DEFAULT 0,
		expires_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		revoked_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		grant_ttl_seconds bigint NOT NULL DEFAULT 0,
		redeemed_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		redeemed_token_id text NOT NULL DEFAULT '',
		updated_at timestamptz NOT NULL DEFAULT now()
	)`,
	`ALTER TABLE @app_access_tokens ADD COLUMN IF NOT EXISTS request_count bigint NOT NULL DEFAULT 0`,
	`CREATE INDEX IF NOT EXISTS app_access_tokens_updated_idx ON @app_access_tokens (updated_at)`,
	// The delegated issuer (2026-12-04): a child names the issuer that minted
	// it, the principal the issuer asserted and its run labels; an issuer
	// lists the principals the master secret lets it assert. The Python
	// ensure path declares the same columns and index.
	`ALTER TABLE @app_access_tokens ADD COLUMN IF NOT EXISTS parent_token_id text NOT NULL DEFAULT ''`,
	`ALTER TABLE @app_access_tokens ADD COLUMN IF NOT EXISTS principal text NOT NULL DEFAULT ''`,
	`ALTER TABLE @app_access_tokens ADD COLUMN IF NOT EXISTS labels_json jsonb NOT NULL DEFAULT '{}'::jsonb`,
	`ALTER TABLE @app_access_tokens ADD COLUMN IF NOT EXISTS allowed_principals_json jsonb NOT NULL DEFAULT '[]'::jsonb`,
	`CREATE INDEX IF NOT EXISTS app_access_tokens_parent_idx ON @app_access_tokens (parent_token_id, created_at) WHERE parent_token_id <> ''`,
}

const tokenColumns = `id, kind, scope, client_name, label, created_by, secret_sha256, created_at, last_used_at,
	idle_timeout_seconds, expires_at, revoked_at, grant_ttl_seconds, redeemed_at, redeemed_token_id, request_count,
	parent_token_id, principal, labels_json, allowed_principals_json`

// PostgresStore keeps tokens in private.app_access_tokens.
type PostgresStore struct {
	db       *sql.DB
	timeout  time.Duration
	ensureMu sync.Mutex
	ensured  bool
}

func NewPostgresStore(databaseURL string, timeout time.Duration) (*PostgresStore, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	db, err := pgpool.Open(databaseURL, pgpool.PoolAccessTokens)
	if err != nil {
		return nil, err
	}
	return &PostgresStore{db: db, timeout: timeout}, nil
}

func (s *PostgresStore) Close() error { return s.db.Close() }

// EnsureTables creates the table once per process.
func (s *PostgresStore) EnsureTables(ctx context.Context) error {
	s.ensureMu.Lock()
	defer s.ensureMu.Unlock()
	if s.ensured {
		return nil
	}
	for _, statement := range ensureStatements {
		if _, err := s.db.ExecContext(ctx, warehouse.ExpandRelations(statement)); err != nil {
			return fmt.Errorf("ensure app_access_tokens: %w", err)
		}
	}
	s.ensured = true
	return nil
}

func (s *PostgresStore) begin(ctx context.Context) (context.Context, context.CancelFunc, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	if err := s.EnsureTables(ctx); err != nil {
		cancel()
		return nil, nil, err
	}
	return ctx, cancel, nil
}

func (s *PostgresStore) Insert(ctx context.Context, token Token, hash string) error {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	return insertToken(ctx, s.db, token, hash)
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func insertToken(ctx context.Context, db execer, token Token, hash string) error {
	_, err := execInsertToken(ctx, db, token, hash, "")
	return err
}

func execInsertToken(ctx context.Context, db execer, token Token, hash, onConflict string) (sql.Result, error) {
	return db.ExecContext(ctx, warehouse.ExpandRelations(`
		INSERT INTO @app_access_tokens (`+tokenColumns+`, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19::jsonb, $20::jsonb, $8)`+onConflict),
		token.ID, token.Kind, string(token.Scope), token.ClientName, token.Label, token.CreatedBy, hash,
		token.CreatedAt.UTC(), token.LastUsedAt.UTC(), int64(token.IdleTimeout/time.Second),
		toDB(token.ExpiresAt), toDB(token.RevokedAt), int64(token.GrantTTL/time.Second),
		toDB(token.RedeemedAt), token.RedeemedTokenID, token.RequestCount,
		token.ParentTokenID, token.Principal, labelsJSON(token.Labels), principalsJSON(token.AllowedPrincipals))
}

func labelsJSON(labels map[string]string) string {
	if len(labels) == 0 {
		return "{}"
	}
	out, _ := json.Marshal(labels)
	return string(out)
}

func principalsJSON(principals []string) string {
	if len(principals) == 0 {
		return "[]"
	}
	out, _ := json.Marshal(principals)
	return string(out)
}

type scanner interface{ Scan(dest ...any) error }

func scanToken(row scanner) (Token, string, error) {
	var t Token
	var scope, hash string
	var idle, grant int64
	var expires, revoked, redeemed time.Time
	var labels, principals []byte
	if err := row.Scan(&t.ID, &t.Kind, &scope, &t.ClientName, &t.Label, &t.CreatedBy, &hash, &t.CreatedAt, &t.LastUsedAt,
		&idle, &expires, &revoked, &grant, &redeemed, &t.RedeemedTokenID, &t.RequestCount,
		&t.ParentTokenID, &t.Principal, &labels, &principals); err != nil {
		return Token{}, "", err
	}
	if err := json.Unmarshal(labels, &t.Labels); err != nil {
		return Token{}, "", fmt.Errorf("token %s labels: %w", t.ID, err)
	}
	if err := json.Unmarshal(principals, &t.AllowedPrincipals); err != nil {
		return Token{}, "", fmt.Errorf("token %s allowed principals: %w", t.ID, err)
	}
	if len(t.Labels) == 0 {
		t.Labels = nil
	}
	if len(t.AllowedPrincipals) == 0 {
		t.AllowedPrincipals = nil
	}
	t.Scope = pdwauth.Scope(scope)
	t.IdleTimeout = time.Duration(idle) * time.Second
	t.GrantTTL = time.Duration(grant) * time.Second
	t.ExpiresAt, t.RevokedAt, t.RedeemedAt = fromDB(expires), fromDB(revoked), fromDB(redeemed)
	t.CreatedAt, t.LastUsedAt = t.CreatedAt.UTC(), t.LastUsedAt.UTC()
	return t, hash, nil
}

func (s *PostgresStore) Get(ctx context.Context, id string) (Token, string, error) {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return Token{}, "", err
	}
	defer cancel()
	token, hash, err := scanToken(s.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT `+tokenColumns+` FROM @app_access_tokens WHERE id = $1`), id))
	if errors.Is(err, sql.ErrNoRows) {
		return Token{}, "", ErrNotFound
	}
	return token, hash, err
}

func (s *PostgresStore) Touch(ctx context.Context, id string, at time.Time) error {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	_, err = s.db.ExecContext(ctx, warehouse.ExpandRelations(
		`UPDATE @app_access_tokens SET last_used_at = $2, updated_at = $2 WHERE id = $1 AND last_used_at < $2`), id, at.UTC())
	return err
}

func (s *PostgresStore) List(ctx context.Context) ([]Token, error) {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	rows, err := s.db.QueryContext(ctx, warehouse.ExpandRelations(`SELECT `+tokenColumns+` FROM @app_access_tokens ORDER BY created_at DESC, id`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Token
	for rows.Next() {
		token, _, err := scanToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, token)
	}
	return out, rows.Err()
}

func (s *PostgresStore) Revoke(ctx context.Context, id string, at time.Time) error {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	var found bool
	err = s.db.QueryRowContext(ctx, warehouse.ExpandRelations(`
		WITH target AS (SELECT id FROM @app_access_tokens WHERE id = $1),
		updated AS (
			-- Revoking an issuer revokes every child it minted, in one statement.
			-- Every ordinary token's parent_token_id is '', so an empty id must
			-- match no child.
			UPDATE @app_access_tokens SET revoked_at = $2, updated_at = $2
			WHERE (id = $1 OR (parent_token_id = $1 AND parent_token_id <> '')) AND revoked_at = '1970-01-01 00:00:00+00'::timestamptz
		)
		SELECT EXISTS (SELECT 1 FROM target)`), id, at.UTC()).Scan(&found)
	if err != nil {
		return err
	}
	if !found {
		return ErrNotFound
	}
	return nil
}

// Redeem holds the code's row lock across the check, the insert of the minted
// token and the redeemed stamp, so of concurrent redemptions exactly one mints.
func (s *PostgresStore) Redeem(ctx context.Context, codeID string, mint func(Token, string) (Token, error), mintedHash string, at time.Time) (Token, error) {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return Token{}, err
	}
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Token{}, err
	}
	defer func() { _ = tx.Rollback() }()
	code, hash, err := scanToken(tx.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT `+tokenColumns+` FROM @app_access_tokens WHERE id = $1 FOR UPDATE`), codeID))
	if errors.Is(err, sql.ErrNoRows) {
		return Token{}, ErrNotFound
	}
	if err != nil {
		return Token{}, err
	}
	minted, err := mint(code, hash)
	if err != nil {
		return Token{}, err
	}
	if err := insertToken(ctx, tx, minted, mintedHash); err != nil {
		return Token{}, err
	}
	if _, err := tx.ExecContext(ctx, warehouse.ExpandRelations(
		`UPDATE @app_access_tokens SET redeemed_at = $2, redeemed_token_id = $3, updated_at = $2 WHERE id = $1`),
		codeID, at.UTC(), minted.ID); err != nil {
		return Token{}, err
	}
	if err := tx.Commit(); err != nil {
		return Token{}, err
	}
	return minted, nil
}

// liveChildSQL counts a parent's children still active at $2: the same rule
// as Token.Status, in SQL.
const liveChildSQL = `SELECT count(*) FROM @app_access_tokens
	WHERE parent_token_id = $1
	  AND kind = 'access'
	  AND revoked_at = '1970-01-01 00:00:00+00'::timestamptz
	  AND (expires_at = '1970-01-01 00:00:00+00'::timestamptz OR expires_at > $2)
	  AND (idle_timeout_seconds <= 0 OR last_used_at + make_interval(secs => idle_timeout_seconds) > $2)`

// InsertChild holds the issuer's row lock across the count and the insert, so
// concurrent mints for one issuer serialize and never pass the cap.
func (s *PostgresStore) InsertChild(ctx context.Context, child Token, hash string, now time.Time, check func(Token, int) error) error {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return storeError(err)
	}
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return storeError(err)
	}
	defer func() { _ = tx.Rollback() }()
	parent, _, err := scanToken(tx.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT `+tokenColumns+` FROM @app_access_tokens WHERE id = $1 FOR UPDATE`), child.ParentTokenID))
	if errors.Is(err, sql.ErrNoRows) {
		return ErrIssuerInactive
	}
	if err != nil {
		return storeError(err)
	}
	var live int
	if err := tx.QueryRowContext(ctx, warehouse.ExpandRelations(liveChildSQL), child.ParentTokenID, now.UTC()).Scan(&live); err != nil {
		return storeError(err)
	}
	if err := check(parent, live); err != nil {
		return err
	}
	if err := insertToken(ctx, tx, child, hash); err != nil {
		return storeError(err)
	}
	if err := tx.Commit(); err != nil {
		return storeError(err)
	}
	return nil
}

func (s *PostgresStore) ListChildren(ctx context.Context, parentID string, limit int) ([]Token, error) {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	rows, err := s.db.QueryContext(ctx, warehouse.ExpandRelations(`SELECT `+tokenColumns+` FROM @app_access_tokens
		WHERE parent_token_id = $1 AND parent_token_id <> '' ORDER BY created_at DESC, id LIMIT $2`), parentID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Token
	for rows.Next() {
		token, _, err := scanToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, token)
	}
	return out, rows.Err()
}

func (s *PostgresStore) SetAllowedPrincipals(ctx context.Context, id string, principals []string, at time.Time) error {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	result, err := s.db.ExecContext(ctx, warehouse.ExpandRelations(
		`UPDATE @app_access_tokens SET allowed_principals_json = $2::jsonb, updated_at = $3 WHERE id = $1`), id, principalsJSON(principals), at.UTC())
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err == nil && n == 0 {
		return ErrNotFound
	}
	return nil
}

func toDB(t time.Time) time.Time {
	if t.IsZero() {
		return epoch
	}
	return t.UTC()
}

func fromDB(t time.Time) time.Time {
	if !t.After(epoch) {
		return time.Time{}
	}
	return t.UTC()
}

func (s *PostgresStore) RecordFeedUse(ctx context.Context, id string, at time.Time) error {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	_, err = s.db.ExecContext(ctx, warehouse.ExpandRelations(`UPDATE @app_access_tokens SET request_count=request_count+1,last_used_at=GREATEST(last_used_at,$2) WHERE id=$1`), id, at)
	return err
}
