package macscreenshots

import (
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// State is the ledger of answered files: per native id, the bytes the app
// answered for, the stat they were read at, and why it refused them, if it did.
// The app dedups each claim, so a lost ledger costs a resend, never a duplicate.
type State struct {
	db *common.StateDB
}

type answered struct {
	SizeBytes     int64
	ModifiedNS    int64
	ContentSHA256 string
	Withheld      string // "" when it landed
}

// DefaultStateFile is the ledger path.
func DefaultStateFile() string {
	return common.DefaultStateFile("mac-screenshots-upload-state.sqlite")
}

// OpenState opens the ledger.
func OpenState(path string) (*State, error) {
	db, err := common.OpenStateDB(path, []string{
		`CREATE TABLE IF NOT EXISTS answered (
			native_id TEXT PRIMARY KEY,
			size_bytes INTEGER NOT NULL,
			mtime_ns INTEGER NOT NULL,
			content_sha256 TEXT NOT NULL,
			withheld TEXT NOT NULL DEFAULT '',
			answered_at TEXT NOT NULL DEFAULT ''
		)`,
	}, map[string]string{"schema_version": "1"}, []string{"answered"})
	if err != nil {
		return nil, err
	}
	return &State{db: db}, nil
}

// Close releases the database.
func (s *State) Close() error { return s.db.Close() }

func (s *State) entry(nativeID string) (answered, bool, error) {
	rows, err := common.Query(s.db.DB, "SELECT size_bytes, mtime_ns, content_sha256, withheld FROM answered WHERE native_id = ?", nativeID)
	if err != nil || len(rows) == 0 {
		return answered{}, false, err
	}
	return answered{
		SizeBytes:     rows[0].Int("size_bytes"),
		ModifiedNS:    rows[0].Int("mtime_ns"),
		ContentSHA256: rows[0].String("content_sha256"),
		Withheld:      rows[0].String("withheld"),
	}, true, nil
}

func (s *State) record(nativeID string, a answered, now time.Time) error {
	_, err := s.db.DB.Exec(`INSERT INTO answered (native_id, size_bytes, mtime_ns, content_sha256, withheld, answered_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(native_id) DO UPDATE SET size_bytes = excluded.size_bytes, mtime_ns = excluded.mtime_ns,
			content_sha256 = excluded.content_sha256, withheld = excluded.withheld, answered_at = excluded.answered_at`,
		nativeID, a.SizeBytes, a.ModifiedNS, a.ContentSHA256, a.Withheld, common.ISOFormat(now))
	return err
}
