package externalfeeds

import (
	"context"
	"database/sql"
	"encoding/json"
	"sync"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// ensureStatements mirrors Python's TableSpec and ensure_external_feed_tables.
var ensureStatements = []string{
	"CREATE SCHEMA IF NOT EXISTS " + warehouse.QuoteIdent(warehouse.SchemaOf("external_feed_items")),
	`CREATE SEQUENCE IF NOT EXISTS @external_feed_seq`,
	`CREATE TABLE IF NOT EXISTS @external_feed_items (
 feed text NOT NULL DEFAULT '',item_key text NOT NULL DEFAULT '',sync_version bigint NOT NULL DEFAULT 0,
 payload_json text NOT NULL DEFAULT '',recorded_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00',
 PRIMARY KEY(feed,item_key))`,
	`CREATE INDEX IF NOT EXISTS external_feed_items_cursor_idx ON @external_feed_items(feed,sync_version)`,
}

// DefaultRefreshInterval bounds how often one app process re-projects a
// feed's source into ops.external_feed_items. Between refreshes a poll is a
// cursor read of the stored projection. Every poll used to re-run the whole
// projection (the voice memo mart over five tables, every row serialized,
// diffed, upserted and pruned) under a global advisory lock, once a second
// per consumer, which made it the warehouse's largest consumer of database
// time in a pg_stat_statements audit. A watermark such as max(enriched_at)
// cannot replace the clock: the same refresh deletes items that aged out of
// the window or were tombstoned, and neither advances any timestamp.
const DefaultRefreshInterval = 20 * time.Second

type PostgresStore struct {
	db      *sql.DB
	mu      sync.Mutex
	ensured bool

	refreshEvery time.Duration
	now          func() time.Time
	// refreshMu serializes this process's refreshes so concurrent polls at
	// expiry run one projection, not one each.
	refreshMu   sync.Mutex
	refreshedAt map[string]time.Time
}

func NewPostgresStore(url string) (*PostgresStore, error) {
	db, err := pgpool.Open(url, pgpool.PoolExternalFeeds)
	if err != nil {
		return nil, err
	}
	return &PostgresStore{db: db, refreshEvery: DefaultRefreshInterval, now: time.Now, refreshedAt: map[string]time.Time{}}, nil
}
func (s *PostgresStore) Close() error { return s.db.Close() }
func (s *PostgresStore) ensure(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ensured {
		return nil
	}
	for _, q := range ensureStatements {
		if _, err := s.db.ExecContext(ctx, warehouse.ExpandRelations(q)); err != nil {
			return err
		}
	}
	s.ensured = true
	return nil
}

func (s *PostgresStore) Page(ctx context.Context, feed Definition, since uint64, limit int) ([]map[string]any, uint64, bool, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, since, false, err
	}
	if err := s.refreshIfDue(ctx, feed); err != nil {
		return nil, since, false, err
	}
	// The read needs no advisory lock: arrival numbers are allocated only under
	// it and every refresh commits before the next one takes it, so a reader
	// never sees a number while a smaller one is still uncommitted.
	result, err := s.db.QueryContext(ctx, warehouse.ExpandRelations(`SELECT sync_version,payload_json FROM @external_feed_items WHERE feed=$1 AND sync_version>$2 ORDER BY sync_version LIMIT $3`), feed.Scope, since, limit+1)
	if err != nil {
		return nil, since, false, err
	}
	defer result.Close()
	rows := []map[string]any{}
	more := false
	for result.Next() {
		var n uint64
		var raw string
		if err := result.Scan(&n, &raw); err != nil {
			return nil, since, false, err
		}
		if len(rows) == limit {
			more = true
			break
		}
		var row map[string]any
		if err := json.Unmarshal([]byte(raw), &row); err != nil {
			return nil, since, false, err
		}
		rows = append(rows, row)
		since = n
	}
	if err := result.Err(); err != nil {
		return nil, since, false, err
	}
	return rows, since, more, nil
}

// refreshIfDue re-projects the feed when this process has not done so within
// refreshEvery. A failed refresh is not recorded, so the next poll retries.
func (s *PostgresStore) refreshIfDue(ctx context.Context, feed Definition) error {
	s.refreshMu.Lock()
	defer s.refreshMu.Unlock()
	started := s.now()
	if last, ok := s.refreshedAt[feed.Scope]; ok && started.Sub(last) < s.refreshEvery {
		return nil
	}
	if err := s.refresh(ctx, feed); err != nil {
		return err
	}
	s.refreshedAt[feed.Scope] = started
	return nil
}

func (s *PostgresStore) refresh(ctx context.Context, feed Definition) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Every refresh takes the same transaction lock BEFORE allocating arrival
	// numbers. A later reader cannot advance past an earlier uncommitted arrival.
	// Scope the lock by physical table so isolated warehouses do not contend.
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, warehouse.SQLRelation("external_feed_items")); err != nil {
		return err
	}
	// Materialize the source ONCE, and compare before inserting. ON CONFLICT's
	// WHERE alone would still lock unchanged tuples and evaluate nextval, writing
	// WAL on every idle poll. Neither happens when changed is empty.
	if _, err = tx.ExecContext(ctx, refreshSQL(feed.SourceSQL), feed.Scope, warehouse.SQLRelation("external_feed_seq")); err != nil {
		return err
	}
	return tx.Commit()
}

func refreshSQL(source string) string {
	return warehouse.ExpandRelations(`WITH eligible AS MATERIALIZED (` + source + `),
 changed AS MATERIALIZED (
  SELECT e.* FROM eligible e LEFT JOIN @external_feed_items old
   ON old.feed=$1 AND old.item_key=e.item_key
  WHERE old.item_key IS NULL OR old.payload_json IS DISTINCT FROM e.payload_json
 ), upserted AS (
  INSERT INTO @external_feed_items AS old(feed,item_key,sync_version,payload_json,recorded_at)
  SELECT $1,item_key,nextval($2::regclass),payload_json,recorded_at FROM changed
  ON CONFLICT(feed,item_key) DO UPDATE SET sync_version=EXCLUDED.sync_version,
   payload_json=EXCLUDED.payload_json,recorded_at=EXCLUDED.recorded_at
 ) DELETE FROM @external_feed_items stored WHERE feed=$1 AND NOT EXISTS
 (SELECT 1 FROM eligible WHERE eligible.item_key=stored.item_key)`)
}
