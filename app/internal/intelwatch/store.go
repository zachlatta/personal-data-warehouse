package intelwatch

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// Store holds the state every copy of the app shares.
type Store interface {
	// Update applies change to the named watch's state while no other copy can.
	Update(ctx context.Context, name string, change func(State) State) error
	// Reset forgets the named watch.
	Reset(ctx context.Context, name string) error
}

// PostgresStore keeps each watch in one row of ops.intelligence_watch_state.
type PostgresStore struct {
	db *sql.DB
	// Expand is overridden only by integration tests with isolated schemas.
	Expand   func(string) string
	ensureMu sync.Mutex
	ensured  bool
}

// NewPostgresStoreWithDB borrows an existing pool: a check needs a connection
// for a few milliseconds a minute, and never holds one while it sends.
func NewPostgresStoreWithDB(db *sql.DB) *PostgresStore { return &PostgresStore{db: db} }

// The Go app deploys before the Python ensure path runs, so both create this
// table (src/personal_data_warehouse/notifications.py, WATCH_TABLE_SQL); a test
// pins the two.
const watchStateDDL = `CREATE TABLE IF NOT EXISTS @intelligence_watch_state (
        name text PRIMARY KEY,
        failing_since timestamptz NOT NULL DEFAULT 'epoch',
        alerted_since timestamptz NOT NULL DEFAULT 'epoch',
        recovered_at timestamptz NOT NULL DEFAULT 'epoch',
        sending_until timestamptz NOT NULL DEFAULT 'epoch',
        last_checked_at timestamptz NOT NULL DEFAULT 'epoch',
        updated_at timestamptz NOT NULL DEFAULT now()
    )`

func (s *PostgresStore) q(statement string) string {
	if s.Expand != nil {
		return s.Expand(statement)
	}
	return warehouse.ExpandRelations(statement)
}

func (s *PostgresStore) ensure(ctx context.Context) error {
	s.ensureMu.Lock()
	defer s.ensureMu.Unlock()
	if s.ensured {
		return nil
	}
	if s.Expand == nil {
		if _, err := s.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+warehouse.QuoteIdent(warehouse.SchemaOf("intelligence_watch_state"))); err != nil {
			return fmt.Errorf("ensure ops schema: %w", err)
		}
	}
	if _, err := s.db.ExecContext(ctx, s.q(watchStateDDL)); err != nil {
		return fmt.Errorf("ensure intelligence_watch_state: %w", err)
	}
	s.ensured = true
	return nil
}

func (s *PostgresStore) Update(ctx context.Context, name string, change func(State) State) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, s.q(`INSERT INTO @intelligence_watch_state (name) VALUES ($1) ON CONFLICT (name) DO NOTHING`), name); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var state State
	columns := []*time.Time{&state.FailingSince, &state.AlertedSince, &state.RecoveredAt, &state.SendingUntil, &state.LastCheckedAt}
	if err := tx.QueryRowContext(ctx, s.q(`SELECT failing_since, alerted_since, recovered_at, sending_until, last_checked_at
		FROM @intelligence_watch_state WHERE name = $1 FOR UPDATE`), name).Scan(columns[0], columns[1], columns[2], columns[3], columns[4]); err != nil {
		return err
	}
	for _, column := range columns {
		*column = fromStored(*column)
	}
	state = change(state)
	if _, err := tx.ExecContext(ctx, s.q(`UPDATE @intelligence_watch_state SET failing_since = $2, alerted_since = $3,
		recovered_at = $4, sending_until = $5, last_checked_at = $6, updated_at = now() WHERE name = $1`),
		name, toStored(state.FailingSince), toStored(state.AlertedSince), toStored(state.RecoveredAt), toStored(state.SendingUntil), toStored(state.LastCheckedAt)); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *PostgresStore) Reset(ctx context.Context, name string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, s.q(`DELETE FROM @intelligence_watch_state WHERE name = $1`), name)
	return err
}

// The warehouse stores "never" as the epoch, not NULL.
func fromStored(t time.Time) time.Time {
	if t.Unix() == 0 {
		return time.Time{}
	}
	return t.UTC()
}

func toStored(t time.Time) time.Time {
	if t.IsZero() {
		return time.Unix(0, 0).UTC()
	}
	return t.UTC()
}
