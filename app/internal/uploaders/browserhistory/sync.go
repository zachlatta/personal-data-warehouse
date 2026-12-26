package browserhistory

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// DefaultBatchSize is the visits per uploaded batch. A first backfill of a
// heavily used browser is a few hundred thousand visits; 5,000 keeps each
// gzipped batch around a megabyte and each Dagster promotion small.
const DefaultBatchSize = 5000

// State is the per-profile upload mark: the last visit shipped from each
// (browser, profile) history database. Visit ids are AUTOINCREMENT in both
// Chromium and Safari, so within one database everything above the mark is new
// -- including visits a browser's sync delivered from another device.
//
// An id alone does not say which database it is from: Chromium drops and
// creates its visits table again when all history is cleared, and ids restart
// at 1. So the mark keeps its visit's time and URL too.
type State struct {
	db *common.StateDB
}

// Mark is the last uploaded visit of one profile; the zero Mark means never
// uploaded. VisitedAt and URL are empty in a mark stored before they were kept.
type Mark struct {
	VisitID   int64
	VisitedAt string
	URL       string
}

func markOf(visit Visit) Mark {
	return Mark{VisitID: visit.VisitID, VisitedAt: common.ISOFormat(visit.VisitedAt), URL: visit.URL}
}

// DefaultStateFile is the state path.
func DefaultStateFile() string {
	return common.DefaultStateFile("browser-history-upload-state.sqlite")
}

// OpenState opens the state for (account, device).
func OpenState(path, account, device string) (*State, error) {
	db, err := common.OpenStateDB(path, []string{
		`CREATE TABLE IF NOT EXISTS upload_state (
			browser TEXT NOT NULL,
			profile TEXT NOT NULL,
			last_visit_id INTEGER NOT NULL DEFAULT 0,
			last_success_at TEXT NOT NULL DEFAULT '',
			last_visited_at TEXT NOT NULL DEFAULT '',
			last_url TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (browser, profile)
		)`,
	}, map[string]string{"schema_version": "1", "account": account, "device": device}, []string{"upload_state"})
	if err != nil {
		return nil, err
	}
	// Older state files hold only the id.
	columns, err := db.ColumnsOf("upload_state")
	if err != nil {
		db.Close()
		return nil, err
	}
	for _, column := range []string{"last_visited_at", "last_url"} {
		if columns[column] {
			continue
		}
		if _, err := db.DB.Exec("ALTER TABLE upload_state ADD COLUMN " + column + " TEXT NOT NULL DEFAULT ''"); err != nil {
			db.Close()
			return nil, err
		}
	}
	return &State{db: db}, nil
}

// Close releases the database.
func (s *State) Close() error { return s.db.Close() }

// Mark is the profile's upload mark.
func (s *State) Mark(browser, profile string) (Mark, error) {
	rows, err := common.Query(s.db.DB, "SELECT last_visit_id, last_visited_at, last_url FROM upload_state WHERE browser = ? AND profile = ?", browser, profile)
	if err != nil || len(rows) == 0 {
		return Mark{}, err
	}
	return Mark{VisitID: rows[0].Int("last_visit_id"), VisitedAt: rows[0].String("last_visited_at"), URL: rows[0].String("last_url")}, nil
}

// SetMark records an uploaded batch's last visit.
func (s *State) SetMark(browser, profile string, mark Mark, now time.Time) error {
	_, err := s.db.DB.Exec(`INSERT INTO upload_state (browser, profile, last_visit_id, last_visited_at, last_url, last_success_at) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(browser, profile) DO UPDATE SET last_visit_id = excluded.last_visit_id, last_visited_at = excluded.last_visited_at,
			last_url = excluded.last_url, last_success_at = excluded.last_success_at`,
		browser, profile, mark.VisitID, mark.VisitedAt, mark.URL, common.ISOFormat(now))
	return err
}

// Summary is the run's counts.
type Summary struct {
	Profiles        int
	VisitsUploaded  int
	Searches        int
	BatchesUploaded int
	Deferred        bool
	Failed          []string
}

// Uploader is what the runner needs from the ingest client.
type Uploader interface {
	UploadBrowserHistoryBatch(gzipBytes []byte, exportedAt string) (ingestclient.StoredObject, error)
}

// Runner uploads new visits from every discovered profile.
type Runner struct {
	Account           string
	Device            string
	Home              string
	Browsers          []Browser
	Client            Uploader
	Logger            common.Logger
	State             *State
	Now               func() time.Time
	Mode              string
	Limit             int
	BatchSize         int
	BeforeUploadCheck func() string
	// Observe posts this device's own newest visit across every profile
	// (contract C11); nil disables it.
	Observe ingestclient.ObservationPoster
}

// newestVisitWindow is how many of a profile's highest visit ids are read to
// find its newest visit time (contract C11).
const newestVisitWindow = 50

// ErrProfilesFailed is returned (wrapped) when some profile could not be
// read; the readable profiles were still uploaded.
var ErrProfilesFailed = errors.New("some browser profiles could not be read")

// errUploadUnfinished marks a profile whose history was read and whose upload,
// or its mark, failed: the run fails, but nothing was unreadable.
var errUploadUnfinished = errors.New("the upload did not finish")

// Sync runs one pass.
func (r *Runner) Sync() (Summary, error) {
	if r.Client == nil {
		return Summary{}, errors.New("ingest client is required")
	}
	if r.Mode == "" {
		r.Mode = "incremental"
	}
	if r.Mode != "incremental" && r.Mode != "full" {
		return Summary{}, errors.New("mode must be 'full' or 'incremental'")
	}
	if r.Now == nil {
		r.Now = func() time.Time { return time.Now().UTC() }
	}
	if r.BatchSize <= 0 {
		r.BatchSize = DefaultBatchSize
	}
	browsers := r.Browsers
	if browsers == nil {
		browsers = DefaultBrowsers
	}
	profiles, unreadable, err := DiscoverProfiles(r.Home, browsers)
	if err != nil {
		return Summary{}, err
	}
	summary := Summary{Profiles: len(profiles)}
	for _, failure := range unreadable {
		r.Logger.Warningf("Browser history %v", failure)
		summary.Failed = append(summary.Failed, failure.Error())
	}
	tempDir, err := os.MkdirTemp("", "pdw-browser-history-")
	if err != nil {
		return summary, err
	}
	defer os.RemoveAll(tempDir)

	unread := slices.Clone(summary.Failed)
	run := &profileRun{runner: r, remaining: r.Limit}
	for index, profile := range profiles {
		// Every profile, even once the guard or the limit stopped the uploads:
		// the observation below claims to have looked at all of them.
		if err := run.sync(profile, filepath.Join(tempDir, fmt.Sprint(index))); err != nil {
			r.Logger.Warningf("Browser history %s/%s failed: %v", profile.Browser, profile.Key, err)
			failure := fmt.Sprintf("%s/%s: %v", profile.Browser, profile.Key, err)
			summary.Failed = append(summary.Failed, failure)
			if !errors.Is(err, errUploadUnfinished) {
				unread = append(unread, failure)
			}
		}
	}
	ingestclient.ObservePartial(r.Observe, r.Logger, "browser_history", r.Account+"/"+r.Device, run.newest.VisitedAt,
		run.newestKey, fmt.Sprintf("History databases: the newest visit across %d profiles", len(profiles)),
		strings.Join(unread, "; "), r.Now())
	summary.VisitsUploaded = run.uploaded
	summary.Searches = run.searches
	summary.BatchesUploaded = run.batches
	summary.Deferred = run.deferred
	if len(summary.Failed) > 0 {
		return summary, fmt.Errorf("%w: %s", ErrProfilesFailed, strings.Join(summary.Failed, "; "))
	}
	return summary, nil
}

// profileRun carries one Sync's running totals across profiles.
type profileRun struct {
	runner    *Runner
	remaining int
	guarded   bool
	deferred  bool
	uploaded  int
	searches  int
	batches   int
	// newest is the device's own newest visit across profiles (C11), read
	// before each profile uploads anything.
	newest    Visit
	newestKey string
}

// stopped reports whether this run may upload nothing more.
func (p *profileRun) stopped() bool {
	return p.deferred || (p.runner.Limit > 0 && p.remaining <= 0)
}

// sync reads the profile's newest visit and, unless the run is stopped,
// uploads its new ones.
func (p *profileRun) sync(profile Profile, dir string) error {
	r := p.runner
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	snapshot, err := Snapshot(profile.HistoryPath, dir)
	if err != nil {
		return err
	}
	db, err := common.OpenSQLite(snapshot)
	if err != nil {
		return err
	}
	defer db.Close()
	maxID, err := MaxVisitID(db, profile.Engine)
	if err != nil {
		return fmt.Errorf("read %s: %w", profile.HistoryPath, err)
	}
	// The newest visits have the highest ids; their times go through the same
	// conversion as every uploaded visited_at, and a visit with no time (which
	// never ships) is skipped by ScanVisits.
	recent, err := ScanVisits(db, profile.Engine, max(0, maxID-newestVisitWindow), newestVisitWindow)
	if err != nil {
		return fmt.Errorf("read %s: %w", profile.HistoryPath, err)
	}
	for _, visit := range recent {
		if visit.VisitedAt.After(p.newest.VisitedAt) {
			p.newest = visit
			p.newestKey = fmt.Sprintf("%s/%s/%d", profile.Browser, profile.Key, visit.VisitID)
		}
	}
	if p.stopped() {
		return nil
	}
	after := int64(0)
	if r.Mode == "incremental" && r.State != nil {
		mark, err := r.State.Mark(profile.Browser, profile.Key)
		if err != nil {
			return fmt.Errorf("%w: %w", errUploadUnfinished, err)
		}
		if mark != (Mark{}) {
			// Only a database that still holds the mark's visit is known to be
			// the one the mark was made in. Any other (history cleared, the
			// visit deleted or expired, a mark from before its visit was kept)
			// is read from the start. The warehouse upserts by visit id and
			// time, so a re-send never duplicates or replaces another visit,
			// and it moves the mark to a visit that is there, so the next run
			// does not repeat it.
			found, err := ScanVisits(db, profile.Engine, mark.VisitID-1, 1)
			if err != nil {
				return fmt.Errorf("read %s: %w", profile.HistoryPath, err)
			}
			if len(found) == 1 && markOf(found[0]) == mark {
				after = mark.VisitID
			} else {
				r.Logger.Warningf("Browser history %s/%s no longer holds the last uploaded visit (id %d); re-reading it from the start", profile.Browser, profile.Key, mark.VisitID)
			}
		}
	}
	for {
		size := r.BatchSize
		if r.Limit > 0 && p.remaining < size {
			size = p.remaining
		}
		if size <= 0 {
			return nil
		}
		visits, err := ScanVisits(db, profile.Engine, after, size)
		if err != nil {
			return fmt.Errorf("read %s: %w", profile.HistoryPath, err)
		}
		if len(visits) == 0 {
			return nil
		}
		if !p.guarded && r.BeforeUploadCheck != nil {
			if reason := r.BeforeUploadCheck(); reason != "" {
				r.Logger.Warningf("Skipping browser history upload: %s", reason)
				p.deferred = true
				return nil
			}
		}
		p.guarded = true
		exportedAt := r.Now()
		records := make([]map[string]any, 0, len(visits))
		for _, visit := range visits {
			if visit.SearchTerm != "" {
				p.searches++
			}
			records = append(records, Envelope(r.Account, exportedAt, VisitPayload(r.Device, profile, visit)))
		}
		body, err := common.GzipJSONL(records)
		if err != nil {
			return err
		}
		stored, err := r.Client.UploadBrowserHistoryBatch(body, common.ISOFormat(exportedAt))
		if err != nil {
			return fmt.Errorf("%w: %w", errUploadUnfinished, err)
		}
		p.batches++
		p.uploaded += len(visits)
		p.remaining -= len(visits)
		last := visits[len(visits)-1]
		after = last.VisitID
		r.Logger.Infof("Uploaded browser history batch %s with %d %s/%s visits", stored.StorageKey, len(visits), profile.Browser, profile.Key)
		if r.State != nil {
			if err := r.State.SetMark(profile.Browser, profile.Key, markOf(last), exportedAt); err != nil {
				return fmt.Errorf("%w: %w", errUploadUnfinished, err)
			}
		}
		if len(visits) < size {
			return nil
		}
	}
}

// VisitPayload is the record shipped for one visit.
func VisitPayload(device string, profile Profile, visit Visit) map[string]any {
	raw := visit.Raw
	if raw == nil {
		raw = map[string]any{}
	}
	return map[string]any{
		"device":            device,
		"browser":           profile.Browser,
		"profile":           profile.Key,
		"profile_name":      profile.Name,
		"visit_id":          fmt.Sprint(visit.VisitID),
		"url_id":            fmt.Sprint(visit.URLID),
		"url":               visit.URL,
		"host":              visit.Host,
		"title":             visit.Title,
		"visited_at":        common.ISOFormat(visit.VisitedAt),
		"transition":        visit.Transition,
		"transition_raw":    visit.RawTransit,
		"is_redirect":       visit.IsRedirect,
		"is_synced":         visit.IsSynced,
		"from_visit_id":     fmt.Sprint(visit.FromVisitID),
		"visit_duration_ms": visit.DurationMS,
		"search_term":       visit.SearchTerm,
		"raw":               raw,
	}
}

// Envelope wraps one record for the batch.
func Envelope(account string, exportedAt time.Time, record map[string]any) map[string]any {
	return map[string]any{
		"schema_version": int64(1),
		"source":         "browser_history",
		"account":        account,
		"exported_at":    common.ISOFormat(exportedAt),
		"record_type":    "visit",
		"record":         record,
	}
}
