package x

import (
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// State is the uploader's memory between runs: which (stream, post) relations
// it has already shipped, and when it first saw each (X stamps no time on a
// like or a bookmark, so that first sighting is the time the warehouse keeps),
// and how far each stream's history backfill has walked.
type State struct {
	db *common.StateDB
}

// DefaultStateFile is the state path.
func DefaultStateFile() string {
	return common.DefaultStateFile("x-upload-state.sqlite")
}

// OpenState opens the state for the account.
func OpenState(path, account string) (*State, error) {
	db, err := common.OpenStateDB(path, []string{
		`CREATE TABLE IF NOT EXISTS seen (
			stream TEXT NOT NULL,
			post_id TEXT NOT NULL,
			discovered_at TEXT NOT NULL,
			PRIMARY KEY (stream, post_id)
		)`,
		`CREATE TABLE IF NOT EXISTS backfill (
			stream TEXT PRIMARY KEY,
			cursor TEXT NOT NULL DEFAULT '',
			done INTEGER NOT NULL DEFAULT 0,
			updated_at TEXT NOT NULL DEFAULT '',
			operation TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS catchup (
			stream TEXT NOT NULL,
			cursor TEXT NOT NULL,
			created_at TEXT NOT NULL,
			operation TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (stream, cursor)
		)`,
		`CREATE TABLE IF NOT EXISTS cooldown (
			scope TEXT PRIMARY KEY,
			until TEXT NOT NULL,
			reason TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS followers (
			user_id TEXT PRIMARY KEY,
			screen_name TEXT NOT NULL DEFAULT '',
			name TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'following',
			first_seen_at TEXT NOT NULL,
			last_seen_at TEXT NOT NULL,
			unfollowed_at TEXT NOT NULL DEFAULT '',
			follow_count INTEGER NOT NULL DEFAULT 1,
			last_sweep_id TEXT NOT NULL DEFAULT '',
			raw_json TEXT NOT NULL DEFAULT '{}'
		)`,
		`CREATE TABLE IF NOT EXISTS follower_sweep (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			sweep_id TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'idle',
			cursor TEXT NOT NULL DEFAULT '',
			started_at TEXT NOT NULL DEFAULT '',
			updated_at TEXT NOT NULL DEFAULT '',
			pages_read INTEGER NOT NULL DEFAULT 0,
			users_seen INTEGER NOT NULL DEFAULT 0,
			consecutive_empty INTEGER NOT NULL DEFAULT 0,
			has_completed_baseline INTEGER NOT NULL DEFAULT 0,
			last_completed_at TEXT NOT NULL DEFAULT '',
			last_completed_count INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS follower_sweep_seen (
			sweep_id TEXT NOT NULL,
			user_id TEXT NOT NULL,
			PRIMARY KEY (sweep_id, user_id)
		)`,
	}, map[string]string{"schema_version": "1", "account": account}, []string{
		"seen", "backfill", "catchup", "cooldown", "followers", "follower_sweep", "follower_sweep_seen",
	})
	if err != nil {
		return nil, err
	}
	s := &State{db: db}
	if err := s.ensureOperationColumns(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// ensureOperationColumns adds additive columns to existing state databases
// created before per-operation cursor tracking or consecutive-empty sweep tracking.
func (s *State) ensureOperationColumns() error {
	migrations := []struct {
		table  string
		column string
		ddl    string
	}{
		{"backfill", "operation", "ALTER TABLE backfill ADD COLUMN operation TEXT NOT NULL DEFAULT ''"},
		{"catchup", "operation", "ALTER TABLE catchup ADD COLUMN operation TEXT NOT NULL DEFAULT ''"},
		{"follower_sweep", "consecutive_empty", "ALTER TABLE follower_sweep ADD COLUMN consecutive_empty INTEGER NOT NULL DEFAULT 0"},
	}
	for _, m := range migrations {
		rows, err := common.Query(s.db.DB, "PRAGMA table_info("+m.table+")")
		if err != nil {
			return err
		}
		hasCol := false
		for _, row := range rows {
			if row.String("name") == m.column {
				hasCol = true
				break
			}
		}
		if !hasCol {
			if _, err := s.db.DB.Exec(m.ddl); err != nil {
				return err
			}
		}
	}
	return nil
}

// Close releases the database.
func (s *State) Close() error { return s.db.Close() }

// Discovered is when the uploader first shipped (stream, post), if it has.
func (s *State) Discovered(stream, postID string) (time.Time, bool, error) {
	rows, err := common.Query(s.db.DB, "SELECT discovered_at FROM seen WHERE stream = ? AND post_id = ?", stream, postID)
	if err != nil || len(rows) == 0 {
		return time.Time{}, false, err
	}
	at, err := time.Parse(time.RFC3339Nano, rows[0].String("discovered_at"))
	if err != nil {
		return time.Time{}, false, nil
	}
	return at.UTC(), true, nil
}

// MarkDiscovered records a shipped relation (first sighting wins).
func (s *State) MarkDiscovered(stream, postID string, at time.Time) error {
	_, err := s.db.DB.Exec(`INSERT INTO seen (stream, post_id, discovered_at) VALUES (?, ?, ?)
		ON CONFLICT(stream, post_id) DO NOTHING`, stream, postID, at.UTC().Format(time.RFC3339Nano))
	return err
}

// BackfillState is one stream's walk into its history.
type BackfillState struct {
	Started   bool
	Cursor    string
	Done      bool
	Operation string
}

// Backfill reads one stream's backfill position.
func (s *State) Backfill(stream string) (BackfillState, error) {
	rows, err := common.Query(s.db.DB, "SELECT cursor, done, operation FROM backfill WHERE stream = ?", stream)
	if err != nil || len(rows) == 0 {
		return BackfillState{}, err
	}
	return BackfillState{
		Started:   true,
		Cursor:    rows[0].String("cursor"),
		Done:      rows[0].Int("done") != 0,
		Operation: rows[0].String("operation"),
	}, nil
}

// SetBackfill records where a stream's backfill stands, tagged with the GraphQL
// operation that produced the cursor.
func (s *State) SetBackfill(stream, cursor, operation string, done bool, now time.Time) error {
	doneFlag := 0
	if done {
		doneFlag = 1
	}
	_, err := s.db.DB.Exec(`INSERT INTO backfill (stream, cursor, done, updated_at, operation) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(stream) DO UPDATE SET cursor = excluded.cursor, done = excluded.done, updated_at = excluded.updated_at, operation = excluded.operation`,
		stream, cursor, doneFlag, common.ISOFormat(now), operation)
	return err
}

// CatchupGap is an open catch-up cursor and the operation that produced it.
type CatchupGap struct {
	Cursor    string
	Operation string
}

// Catchups are a stream's open gaps, oldest first: cursors a run stopped at
// while its pages still held items it had never shipped.
func (s *State) Catchups(stream string) ([]CatchupGap, error) {
	rows, err := common.Query(s.db.DB, "SELECT cursor, operation FROM catchup WHERE stream = ? ORDER BY created_at, cursor", stream)
	if err != nil {
		return nil, err
	}
	out := make([]CatchupGap, 0, len(rows))
	for _, row := range rows {
		out = append(out, CatchupGap{Cursor: row.String("cursor"), Operation: row.String("operation")})
	}
	return out, nil
}

// ReplaceCatchup moves a gap's position (old "" opens a new gap), keeping
// when it opened so the oldest gap is resumed first.
func (s *State) ReplaceCatchup(stream, old, next, operation string, now time.Time) error {
	created := common.ISOFormat(now)
	if old != "" {
		rows, err := common.Query(s.db.DB, "SELECT created_at FROM catchup WHERE stream = ? AND cursor = ?", stream, old)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			created = rows[0].String("created_at")
		}
		if _, err := s.db.DB.Exec("DELETE FROM catchup WHERE stream = ? AND cursor = ?", stream, old); err != nil {
			return err
		}
	}
	_, err := s.db.DB.Exec(`INSERT INTO catchup (stream, cursor, created_at, operation) VALUES (?, ?, ?, ?)
		ON CONFLICT(stream, cursor) DO UPDATE SET operation = excluded.operation`, stream, next, created, operation)
	return err
}

// RemoveCatchup closes a gap: its walk reached items already shipped.
func (s *State) RemoveCatchup(stream, cursor string) error {
	_, err := s.db.DB.Exec("DELETE FROM catchup WHERE stream = ? AND cursor = ?", stream, cursor)
	return err
}

// ClearCatchupsOtherThan removes open gaps written by another operation (or
// untagged legacy rows) so cursors are never passed across incompatible
// GraphQL endpoints.
func (s *State) ClearCatchupsOtherThan(stream, operation string) error {
	_, err := s.db.DB.Exec("DELETE FROM catchup WHERE stream = ? AND operation != ?", stream, operation)
	return err
}

// RunScope is the cooldown scope that holds every request, not one stream's.
const RunScope = "run"

// Cooldown is when a scope (a stream, or RunScope) may next call x.com, and why.
func (s *State) Cooldown(scope string) (time.Time, string, error) {
	rows, err := common.Query(s.db.DB, "SELECT until, reason FROM cooldown WHERE scope = ?", scope)
	if err != nil || len(rows) == 0 {
		return time.Time{}, "", err
	}
	until, err := time.Parse(time.RFC3339Nano, rows[0].String("until"))
	if err != nil {
		return time.Time{}, "", nil
	}
	return until.UTC(), rows[0].String("reason"), nil
}

// SetCooldown holds a scope off x.com until a time.
func (s *State) SetCooldown(scope string, until time.Time, reason string) error {
	_, err := s.db.DB.Exec(`INSERT INTO cooldown (scope, until, reason) VALUES (?, ?, ?)
		ON CONFLICT(scope) DO UPDATE SET until = excluded.until, reason = excluded.reason`,
		scope, until.UTC().Format(time.RFC3339Nano), reason)
	return err
}

// ClearCooldown lifts a scope's cooldown (after signing back in).
func (s *State) ClearCooldown(scope string) error {
	_, err := s.db.DB.Exec("DELETE FROM cooldown WHERE scope = ?", scope)
	return err
}

// ResetBackfill starts a stream's history walk over (`--mode full`).
func (s *State) ResetBackfill(stream string) error {
	_, err := s.db.DB.Exec("DELETE FROM backfill WHERE stream = ?", stream)
	return err
}

// StoredFollower is one row in the local followers table.
type StoredFollower struct {
	UserID       string
	ScreenName   string
	Name         string
	Status       string // "following" or "unfollowed"
	FirstSeenAt  time.Time
	LastSeenAt   time.Time
	UnfollowedAt time.Time
	FollowCount  int64
	LastSweepID  string
	RawJSON      string
}

// FollowerSweepState is the current or last completed follower sweep.
type FollowerSweepState struct {
	SweepID              string
	Status               string // "idle" or "active"
	Cursor               string
	StartedAt            time.Time
	PagesRead            int
	UsersSeen            int
	ConsecutiveEmpty     int
	HasCompletedBaseline bool
	LastCompletedAt      time.Time
	LastCompletedCount   int
}

// Follower reads one stored follower by user_id.
func (s *State) Follower(userID string) (StoredFollower, bool, error) {
	rows, err := common.Query(s.db.DB,
		`SELECT user_id, screen_name, name, status, first_seen_at, last_seen_at,
		        unfollowed_at, follow_count, last_sweep_id, raw_json
		 FROM followers WHERE user_id = ?`, userID)
	if err != nil || len(rows) == 0 {
		return StoredFollower{}, false, err
	}
	return scanFollowerRow(rows[0]), true, nil
}

func scanFollowerRow(row common.Row) StoredFollower {
	f := StoredFollower{
		UserID:      row.String("user_id"),
		ScreenName:  row.String("screen_name"),
		Name:        row.String("name"),
		Status:      row.String("status"),
		FollowCount: row.Int("follow_count"),
		LastSweepID: row.String("last_sweep_id"),
		RawJSON:     row.String("raw_json"),
	}
	if t, err := time.Parse(time.RFC3339Nano, row.String("first_seen_at")); err == nil {
		f.FirstSeenAt = t.UTC()
	}
	if t, err := time.Parse(time.RFC3339Nano, row.String("last_seen_at")); err == nil {
		f.LastSeenAt = t.UTC()
	}
	if t, err := time.Parse(time.RFC3339Nano, row.String("unfollowed_at")); err == nil {
		f.UnfollowedAt = t.UTC()
	}
	return f
}

// UpsertFollower records a follower's latest state locally.
func (s *State) UpsertFollower(f StoredFollower) error {
	unfollowed := ""
	if !f.UnfollowedAt.IsZero() {
		unfollowed = f.UnfollowedAt.UTC().Format(time.RFC3339Nano)
	}
	_, err := s.db.DB.Exec(
		`INSERT INTO followers (
			user_id, screen_name, name, status, first_seen_at, last_seen_at,
			unfollowed_at, follow_count, last_sweep_id, raw_json
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(user_id) DO UPDATE SET
			screen_name = excluded.screen_name,
			name = excluded.name,
			status = excluded.status,
			first_seen_at = excluded.first_seen_at,
			last_seen_at = excluded.last_seen_at,
			unfollowed_at = excluded.unfollowed_at,
			follow_count = excluded.follow_count,
			last_sweep_id = excluded.last_sweep_id,
			raw_json = excluded.raw_json`,
		f.UserID, f.ScreenName, f.Name, f.Status,
		f.FirstSeenAt.UTC().Format(time.RFC3339Nano),
		f.LastSeenAt.UTC().Format(time.RFC3339Nano),
		unfollowed, f.FollowCount, f.LastSweepID, f.RawJSON,
	)
	return err
}

// MarkSweepFollowerSeen records that userID was observed during sweepID.
func (s *State) MarkSweepFollowerSeen(sweepID, userID string) error {
	_, err := s.db.DB.Exec(
		`INSERT INTO follower_sweep_seen (sweep_id, user_id) VALUES (?, ?)
		 ON CONFLICT(sweep_id, user_id) DO NOTHING`,
		sweepID, userID,
	)
	return err
}

// SweepSeenCount returns the number of distinct users seen in sweepID.
func (s *State) SweepSeenCount(sweepID string) (int, error) {
	rows, err := common.Query(s.db.DB,
		"SELECT count(*) AS n FROM follower_sweep_seen WHERE sweep_id = ?", sweepID)
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	return int(rows[0].Int("n")), nil
}

// MissingFollowersForSweep returns every active follower not seen in sweepID.
func (s *State) MissingFollowersForSweep(sweepID string) ([]StoredFollower, error) {
	rows, err := common.Query(s.db.DB,
		`SELECT f.user_id, f.screen_name, f.name, f.status, f.first_seen_at, f.last_seen_at,
		        f.unfollowed_at, f.follow_count, f.last_sweep_id, f.raw_json
		 FROM followers f
		 WHERE f.status = 'following'
		   AND NOT EXISTS (
		       SELECT 1 FROM follower_sweep_seen s
		       WHERE s.sweep_id = ? AND s.user_id = f.user_id
		   )
		 ORDER BY f.user_id`, sweepID)
	if err != nil {
		return nil, err
	}
	out := make([]StoredFollower, 0, len(rows))
	for _, row := range rows {
		out = append(out, scanFollowerRow(row))
	}
	return out, nil
}

// FollowerSweep reads the current follower sweep state.
func (s *State) FollowerSweep() (FollowerSweepState, error) {
	rows, err := common.Query(s.db.DB,
		`SELECT sweep_id, status, cursor, started_at, pages_read, users_seen,
		        consecutive_empty, has_completed_baseline, last_completed_at, last_completed_count
		 FROM follower_sweep WHERE id = 1`)
	if err != nil || len(rows) == 0 {
		return FollowerSweepState{Status: "idle"}, err
	}
	row := rows[0]
	st := FollowerSweepState{
		SweepID:              row.String("sweep_id"),
		Status:               row.String("status"),
		Cursor:               row.String("cursor"),
		PagesRead:            int(row.Int("pages_read")),
		UsersSeen:            int(row.Int("users_seen")),
		ConsecutiveEmpty:     int(row.Int("consecutive_empty")),
		HasCompletedBaseline: row.Int("has_completed_baseline") != 0,
		LastCompletedCount:   int(row.Int("last_completed_count")),
	}
	if st.Status == "" {
		st.Status = "idle"
	}
	if t, err := time.Parse(time.RFC3339Nano, row.String("started_at")); err == nil {
		st.StartedAt = t.UTC()
	}
	if t, err := time.Parse(time.RFC3339Nano, row.String("last_completed_at")); err == nil {
		st.LastCompletedAt = t.UTC()
	}
	return st, nil
}

// StartFollowerSweep begins a new sweep and clears any previous sweep's seen set.
func (s *State) StartFollowerSweep(sweepID string, now time.Time) (FollowerSweepState, error) {
	prev, err := s.FollowerSweep()
	if err != nil {
		return FollowerSweepState{}, err
	}
	if _, err := s.db.DB.Exec("DELETE FROM follower_sweep_seen"); err != nil {
		return FollowerSweepState{}, err
	}
	st := FollowerSweepState{
		SweepID:              sweepID,
		Status:               "active",
		Cursor:               "",
		StartedAt:            now.UTC(),
		PagesRead:            0,
		UsersSeen:            0,
		HasCompletedBaseline: prev.HasCompletedBaseline,
		LastCompletedAt:      prev.LastCompletedAt,
		LastCompletedCount:   prev.LastCompletedCount,
	}
	return st, s.SaveFollowerSweep(st, now)
}

// SaveFollowerSweep persists an in-progress or idle follower sweep.
func (s *State) SaveFollowerSweep(st FollowerSweepState, now time.Time) error {
	baseline := 0
	if st.HasCompletedBaseline {
		baseline = 1
	}
	started := ""
	if !st.StartedAt.IsZero() {
		started = st.StartedAt.UTC().Format(time.RFC3339Nano)
	}
	lastCompleted := ""
	if !st.LastCompletedAt.IsZero() {
		lastCompleted = st.LastCompletedAt.UTC().Format(time.RFC3339Nano)
	}
	_, err := s.db.DB.Exec(
		`INSERT INTO follower_sweep (
			id, sweep_id, status, cursor, started_at, updated_at,
			pages_read, users_seen, consecutive_empty, has_completed_baseline,
			last_completed_at, last_completed_count
		) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			sweep_id = excluded.sweep_id,
			status = excluded.status,
			cursor = excluded.cursor,
			started_at = excluded.started_at,
			updated_at = excluded.updated_at,
			pages_read = excluded.pages_read,
			users_seen = excluded.users_seen,
			consecutive_empty = excluded.consecutive_empty,
			has_completed_baseline = excluded.has_completed_baseline,
			last_completed_at = excluded.last_completed_at,
			last_completed_count = excluded.last_completed_count`,
		st.SweepID, st.Status, st.Cursor, started, common.ISOFormat(now),
		st.PagesRead, st.UsersSeen, st.ConsecutiveEmpty, baseline, lastCompleted, st.LastCompletedCount,
	)
	return err
}

// CompleteFollowerSweep marks the sweep finished, updates baseline metadata,
// and clears the temporary seen set.
func (s *State) CompleteFollowerSweep(sweepID string, totalSeen int, now time.Time) error {
	st, err := s.FollowerSweep()
	if err != nil {
		return err
	}
	if _, err := s.db.DB.Exec("DELETE FROM follower_sweep_seen WHERE sweep_id = ?", sweepID); err != nil {
		return err
	}
	st.Status = "idle"
	st.Cursor = ""
	st.ConsecutiveEmpty = 0
	st.UsersSeen = totalSeen
	st.HasCompletedBaseline = true
	st.LastCompletedAt = now.UTC()
	st.LastCompletedCount = totalSeen
	return s.SaveFollowerSweep(st, now)
}

// AbortFollowerSweep resets an active sweep to idle without modifying baseline
// or marking any followers unfollowed (used when a sweep looks suspiciously
// truncated).
func (s *State) AbortFollowerSweep(sweepID string, now time.Time) error {
	st, err := s.FollowerSweep()
	if err != nil {
		return err
	}
	if _, err := s.db.DB.Exec("DELETE FROM follower_sweep_seen WHERE sweep_id = ?", sweepID); err != nil {
		return err
	}
	st.Status = "idle"
	st.Cursor = ""
	st.ConsecutiveEmpty = 0
	return s.SaveFollowerSweep(st, now)
}
