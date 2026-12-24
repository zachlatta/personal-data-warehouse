// Package screentimelapse is `pdw ingest screen-timelapse`: it ships the
// screen timelapse -- the periodic whole-screen images and accessibility trees
// the capture loops write -- to the app one file at a time.
//
// A capture file is immutable once its loop has renamed it into place, and
// its name carries everything the warehouse records about it (see
// internal/timelapsefiles), so the uploader's whole job is: find each settled
// capture file, send it once, and remember that it was acknowledged. The app
// stores the bytes and writes the row in the same request. The one exception
// to "exactly as written" is the guards. A moment whose tree holds a card
// number is sent redacted or withheld (redact.go). A moment whose tree shows a
// password, a token or a login code is withheld whole (internal/screenguard),
// and so is one whose pixels do: the app reads the text in every image before
// it stores it, and answers "withheld" for one that shows a secret.
package screentimelapse

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/screenguard"
	"github.com/zachlatta/personal-data-warehouse/app/internal/timelapsefiles"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// DefaultSettleAge is how long a file must sit unmodified before it is sent.
// The capture loops rename a finished image into place but gzip the Mac's
// tree in place, so a young file may still be growing.
const DefaultSettleAge = 2 * time.Minute

// DefaultLimit is the files sent per run. Newest go first, so a backlog (the
// first run on a Mac holds months of frames) drains behind the live minute
// over successive runs instead of holding the lock for hours in front of it.
const DefaultLimit = 300

// Source is one folder of capture files and the device whose screen they are.
// The device is configured, never the hostname: the Mac that images the phone
// uploads the phone's frames too.
type Source struct {
	Device string
	Dir    string
}

var devicePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// ParseSources reads "device=dir,device=dir".
func ParseSources(spec string) ([]Source, error) {
	var out []Source
	seen := map[string]bool{}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		device, dir, ok := strings.Cut(part, "=")
		device, dir = strings.TrimSpace(device), strings.TrimSpace(dir)
		if !ok || dir == "" || !devicePattern.MatchString(device) {
			return nil, fmt.Errorf("source %q must be device=folder with a lowercase device name", part)
		}
		if seen[device] {
			return nil, fmt.Errorf("device %q is configured twice", device)
		}
		seen[device] = true
		out = append(out, Source{Device: device, Dir: common.ExpandUser(dir)})
	}
	if len(out) == 0 {
		return nil, errors.New("no sources configured")
	}
	return out, nil
}

// State is the ledger of acknowledged files. A file is skipped only while its
// path, size and mtime all still match what the app acknowledged; the app
// dedups by sha too, so a lost ledger costs a resend, never a duplicate.
type State struct {
	db *common.StateDB
}

// DefaultStateFile is the ledger path.
func DefaultStateFile() string {
	return common.DefaultStateFile("screen-timelapse-upload-state.sqlite")
}

// OpenState opens the ledger.
func OpenState(path string) (*State, error) {
	db, err := common.OpenStateDB(path, []string{
		`CREATE TABLE IF NOT EXISTS acknowledged (
			path TEXT PRIMARY KEY,
			size_bytes INTEGER NOT NULL,
			mtime_ns INTEGER NOT NULL,
			content_sha256 TEXT NOT NULL DEFAULT '',
			acknowledged_at TEXT NOT NULL DEFAULT ''
		)`,
	}, map[string]string{"schema_version": "1"}, []string{"acknowledged"})
	if err != nil {
		return nil, err
	}
	return &State{db: db}, nil
}

// Close releases the database.
func (s *State) Close() error { return s.db.Close() }

// ackRecord is what the ledger holds for one path. contentSHA256 is the sha
// of the bytes the app acknowledged, or a withheld marker for a file that is
// deliberately not in the warehouse.
type ackRecord struct {
	size, mtimeNS int64
	contentSHA256 string
}

func (a ackRecord) matches(c candidate) bool {
	return a.size == c.size && a.mtimeNS == c.modified.UnixNano()
}

// A withheld marker stands in for the sha of a file a guard withheld, and says
// why: recorded at the file's size and mtime, so it is not considered again
// until it changes.
const withheldPrefix = "withheld: "

func (a ackRecord) withheld() bool { return strings.HasPrefix(a.contentSHA256, withheldPrefix) }

// withheldSecret is a file withheld for a secret on the screen, not for a card
// number: the moment's other files may show it too.
func (a ackRecord) withheldSecret() bool {
	return a.withheld() && a.contentSHA256 != withheldPrefix+cardReason
}

// withheldFile is a file that is not to reach the warehouse, and why.
type withheldFile struct {
	c      *candidate
	reason string
}

func (s *State) acknowledged() (map[string]ackRecord, error) {
	rows, err := common.Query(s.db.DB, "SELECT path, size_bytes, mtime_ns, content_sha256 FROM acknowledged")
	if err != nil {
		return nil, err
	}
	out := make(map[string]ackRecord, len(rows))
	for _, row := range rows {
		out[row.String("path")] = ackRecord{row.Int("size_bytes"), row.Int("mtime_ns"), row.String("content_sha256")}
	}
	return out, nil
}

func (s *State) acknowledge(c *candidate, sha string, now time.Time) error {
	_, err := s.db.DB.Exec(`INSERT INTO acknowledged (path, size_bytes, mtime_ns, content_sha256, acknowledged_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(path) DO UPDATE SET size_bytes = excluded.size_bytes, mtime_ns = excluded.mtime_ns,
			content_sha256 = excluded.content_sha256, acknowledged_at = excluded.acknowledged_at`,
		c.path, c.size, c.modified.UnixNano(), sha, common.ISOFormat(now))
	return err
}

func (s *State) forget(path string) error {
	_, err := s.db.DB.Exec(`DELETE FROM acknowledged WHERE path = ?`, path)
	return err
}

// Uploader is what the runner needs from the ingest client.
type Uploader interface {
	UploadScreenTimelapseFile(content []byte, f ingestclient.ScreenTimelapseFile) (ingestclient.ScreenTimelapseStored, error)
}

// Summary is one run's counts.
type Summary struct {
	Uploaded   int
	Skipped    int // the app already held the file
	Compressed int // PNG screenshots re-encoded in memory before upload
	Deleted    int // local files unlinked after the server acknowledged them
	Unsettled  int // recognised, but still too young to send
	Held       int // settled, waiting for its moment's tree to settle
	Redacted   int // sent with its card number replaced or boxed out
	Withheld   int // kept out of the warehouse by a guard, here or in the app
	Remaining  int // waiting for a later run (the limit)
	Deferred   bool
}

// DefaultNoTreeWait is how long past the settle age a moment's screenshots
// wait for a tree that has not appeared. The Mac gzips its tree in place after
// the image is renamed into place, so a screenshot can settle before its
// tree exists under the name the uploader reads.
const DefaultNoTreeWait = 10 * time.Minute

// Runner sends every unacknowledged settled capture file, newest first, one
// moment (a device's screenshots and tree of one instant) at a time.
type Runner struct {
	Sources           []Source
	Client            Uploader
	State             *State
	Logger            common.Logger
	Now               func() time.Time
	Location          *time.Location // the capture host's zone
	SettleAge         time.Duration
	NoTreeWait        time.Duration
	Limit             int
	Codec             ImageCodec // default SystemCodec
	CompressPNG       bool
	CompressQuality   int
	CompressMaxEdge   int
	Compressor        PNGCompressor
	DeleteAfterUpload bool
	BeforeUploadCheck func() string
}

type candidate struct {
	source     Source
	path       string
	file       timelapsefiles.File
	size       int64
	modified   time.Time
	capturedAt time.Time
	settled    bool
	// editedWithheld: a guard withheld this file, and it has changed since.
	// The edit (a manual redaction) is the human review, so it is sent as it
	// now is, without a scan here. The app still reads it.
	editedWithheld bool
}

// moment is every recognised file of one device's instant on disk: trees
// have DisplayIndex 0, screenshots 1..n.
type moment struct {
	tree        *candidate
	screenshots []*candidate
	pending     []*candidate // settled and not acknowledged as they are
}

func (m *moment) newest() time.Time {
	var newest time.Time
	for _, c := range m.pending {
		if c.modified.After(newest) {
			newest = c.modified
		}
	}
	return newest
}

// ready is whether the moment can be judged: all of its screenshots have
// settled, and its tree has settled (or it has none and its screenshots are
// past the wait for one).
func (m *moment) ready(now time.Time, settle, noTreeWait time.Duration) bool {
	for _, c := range m.screenshots {
		if !c.settled {
			return false
		}
	}
	if m.tree != nil {
		return m.tree.settled
	}
	for _, c := range m.screenshots {
		if now.Sub(c.modified) < settle+noTreeWait {
			return false
		}
	}
	return true
}

// previouslyWithheld is whether an earlier run withheld a file of this moment
// that has not changed since, and whether a secret was the reason.
func (m *moment) previouslyWithheld(acknowledged map[string]ackRecord) (withheld, secret bool) {
	files := m.screenshots
	if m.tree != nil {
		files = append(files[:len(files):len(files)], m.tree)
	}
	for _, c := range files {
		if indexOf(m.pending, c) >= 0 {
			continue
		}
		if ack, ok := acknowledged[c.path]; ok && ack.withheld() {
			withheld = true
			secret = secret || ack.withheldSecret()
		}
	}
	return withheld, secret
}

// outgoing is one file to send and the bytes to send for it.
type outgoing struct {
	c          *candidate
	content    []byte
	filename   string
	mimeType   string
	redacted   bool
	compressed bool
}

// Sync runs one pass. It stops at the first failed upload -- the app or its
// database being down fails every file alike -- and returns the error, so the
// run's heartbeat reads failing; that file is retried next run.
func (r *Runner) Sync() (Summary, error) {
	if r.Client == nil || r.State == nil {
		return Summary{}, errors.New("ingest client and state are required")
	}
	now := time.Now().UTC()
	if r.Now != nil {
		now = r.Now()
	}
	loc := r.Location
	if loc == nil {
		loc = time.Local
	}
	settle := r.SettleAge
	if settle <= 0 {
		settle = DefaultSettleAge
	}
	noTreeWait := r.NoTreeWait
	if noTreeWait <= 0 {
		noTreeWait = DefaultNoTreeWait
	}
	limit := r.Limit
	if limit <= 0 {
		limit = DefaultLimit
	}
	acknowledged, err := r.State.acknowledged()
	if err != nil {
		return Summary{}, err
	}
	var summary Summary
	moments := map[string]*moment{}
	for _, source := range r.Sources {
		entries, err := os.ReadDir(source.Dir)
		if err != nil {
			return summary, fmt.Errorf("read %s source %s: %w", source.Device, source.Dir, err)
		}
		for _, entry := range entries {
			file, ok := timelapsefiles.Parse(entry.Name())
			if !ok || !entry.Type().IsRegular() {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				continue // renamed away between the listing and the stat
			}
			c := &candidate{source: source, path: filepath.Join(source.Dir, entry.Name()), file: file, size: info.Size(), modified: info.ModTime()}
			c.capturedAt = file.CapturedAt(loc, c.modified)
			c.settled = now.Sub(c.modified) >= settle
			key := source.Device + "\x00" + c.capturedAt.Format(time.RFC3339Nano)
			m := moments[key]
			if m == nil {
				m = &moment{}
				moments[key] = m
			}
			if file.Kind == timelapsefiles.AccessibilityTree {
				m.tree = c
			} else {
				m.screenshots = append(m.screenshots, c)
			}
			if !c.settled {
				summary.Unsettled++
				continue
			}
			ack, ok := acknowledged[c.path]
			if ok && ack.matches(*c) {
				continue
			}
			c.editedWithheld = ok && ack.withheld()
			m.pending = append(m.pending, c)
		}
	}
	ready := []*moment{}
	for _, m := range moments {
		if len(m.pending) == 0 {
			continue
		}
		if !m.ready(now, settle, noTreeWait) {
			summary.Held += len(m.pending)
			continue
		}
		sortNewestFirst(m.pending)
		ready = append(ready, m)
	}
	sort.Slice(ready, func(i, j int) bool {
		a, b := ready[i].newest(), ready[j].newest()
		if !a.Equal(b) {
			return a.After(b)
		}
		return ready[i].pending[0].path > ready[j].pending[0].path
	})
	// The limit cuts between moments, never through one.
	taken, files := 0, 0
	for _, m := range ready {
		if taken > 0 && files+len(m.pending) > limit {
			break
		}
		files += len(m.pending)
		taken++
	}
	for _, m := range ready[taken:] {
		summary.Remaining += len(m.pending)
	}
	ready = ready[:taken]
	if len(ready) > 0 && r.BeforeUploadCheck != nil {
		if reason := r.BeforeUploadCheck(); reason != "" {
			r.Logger.Warningf("Skipping screen timelapse upload: %s", reason)
			summary.Deferred = true
			summary.Remaining += files
			return summary, nil
		}
	}
	left := files
	for _, m := range ready {
		previously, previousSecret := m.previouslyWithheld(acknowledged)
		sends, withheld, err := r.judgeMoment(m, previousSecret)
		if err != nil {
			summary.Remaining += left
			return summary, err
		}
		for _, w := range withheld {
			if err := r.State.acknowledge(w.c, withheldPrefix+w.reason, now); err != nil {
				return summary, err
			}
			summary.Withheld++
			left--
		}
		appWithheld := ""
		for _, out := range sends {
			if appWithheld != "" {
				// A file of this moment showed a secret; the rest may show it
				// too, in a form the app would not recognise.
				if err := r.State.acknowledge(out.c, withheldPrefix+appWithheld, now); err != nil {
					return summary, err
				}
				r.Logger.Warningf("Withholding %s: its moment shows %s", out.c.path, appWithheld)
				summary.Withheld++
				left--
				continue
			}
			stored, err := r.Client.UploadScreenTimelapseFile(out.content, ingestclient.ScreenTimelapseFile{
				Device:         out.c.source.Device,
				SourceFilename: out.filename,
				CapturedAt:     out.c.capturedAt.Format(time.RFC3339),
				ContentType:    out.mimeType,
			})
			if err != nil {
				summary.Remaining += left
				return summary, fmt.Errorf("upload %s: %w", out.c.path, err)
			}
			if len(stored.Withheld) > 0 {
				appWithheld = strings.Join(stored.Withheld, ", ")
				if err := r.State.acknowledge(out.c, withheldPrefix+appWithheld, now); err != nil {
					return summary, err
				}
				r.Logger.Warningf("Withheld by the app, nothing stored: %s shows %s", out.c.path, appWithheld)
				summary.Withheld++
				left--
				continue
			}
			if err := r.State.acknowledge(out.c, sha256Hex(out.content), now); err != nil {
				return summary, err
			}
			left--
			if out.redacted {
				summary.Redacted++
			}
			if out.compressed {
				summary.Compressed++
			}
			if stored.Skipped {
				summary.Skipped++
			} else {
				summary.Uploaded++
			}
		}
		// Only unlink a moment's files once every send in the moment has
		// succeeded and no file of it is withheld, unlinking screenshots
		// before the accessibility tree so a failed screenshot upload never
		// loses the tree needed to box out card numbers on retry.
		if r.DeleteAfterUpload && len(withheld) == 0 && appWithheld == "" && !previously {
			for _, c := range m.screenshots {
				if err := os.Remove(c.path); err != nil && !os.IsNotExist(err) {
					return summary, fmt.Errorf("remove %s after upload: %w", c.path, err)
				}
				if err := r.State.forget(c.path); err != nil {
					return summary, err
				}
				summary.Deleted++
			}
			if m.tree != nil {
				if err := os.Remove(m.tree.path); err != nil && !os.IsNotExist(err) {
					return summary, fmt.Errorf("remove %s after upload: %w", m.tree.path, err)
				}
				if err := r.State.forget(m.tree.path); err != nil {
					return summary, err
				}
				summary.Deleted++
			}
		}
	}
	return summary, nil
}

// judgeMoment scans the moment's tree before anything of it is sent, and
// returns the bytes to send for each pending file, screenshots before the tree
// (the app reads the pixels, and a tree must not go up beside a screenshot it
// refuses), and the files to withhold. secret is that an earlier run withheld
// part of the moment for a secret, so the rest stays here too. Any failure (a file unreadable, a codec error, a compressor error)
// fails the run before a byte of the moment leaves, so the whole moment is
// judged again.
func (r *Runner) judgeMoment(m *moment, secret bool) ([]outgoing, []withheldFile, error) {
	var sends []outgoing
	var judged []*candidate
	for _, c := range m.pending {
		if c.editedWithheld {
			content, err := os.ReadFile(c.path)
			if err != nil {
				return nil, nil, fmt.Errorf("read %s: %w", c.path, err)
			}
			r.Logger.Infof("Sending edited withheld file %s", c.path)
			sends = append(sends, outgoing{c: c, content: content})
			continue
		}
		judged = append(judged, c)
	}
	withholdJudged := func(reason, why string) ([]outgoing, []withheldFile, error) {
		var withheld []withheldFile
		for _, c := range judged {
			r.Logger.Warningf("Withholding %s: %s", c.path, why)
			withheld = append(withheld, withheldFile{c, reason})
		}
		finalized, err := r.finalizeOutgoing(sends)
		return finalized, withheld, err
	}
	if secret {
		return withholdJudged(momentReason, momentReason)
	}
	asWritten := func() ([]outgoing, []withheldFile, error) {
		for _, c := range judged {
			content, err := os.ReadFile(c.path)
			if err != nil {
				return nil, nil, fmt.Errorf("read %s: %w", c.path, err)
			}
			sends = append(sends, outgoing{c: c, content: content})
		}
		finalized, err := r.finalizeOutgoing(sends)
		if err != nil {
			return nil, nil, err
		}
		return finalized, nil, nil
	}
	if len(judged) == 0 || m.tree == nil {
		return asWritten()
	}
	treeContent, err := os.ReadFile(m.tree.path)
	if err != nil {
		return nil, nil, fmt.Errorf("read %s: %w", m.tree.path, err)
	}
	scan, err := scanTree(treeContent)
	if err != nil {
		return nil, nil, fmt.Errorf("redact %s: %w", m.tree.path, err)
	}
	if scan.unreadable {
		// A tree that cannot be read cannot be checked: nothing of the
		// moment goes up until the file is fixed.
		return withholdJudged(cardReason, "its accessibility tree "+filepath.Base(m.tree.path)+" is unreadable")
	}
	if kinds := screenguard.ScanTree(treeContent); len(kinds) > 0 {
		reason := joinKinds(kinds)
		return withholdJudged(reason, "its accessibility tree shows "+reason)
	}
	if scan.hits == 0 {
		return asWritten()
	}
	codec := r.Codec
	if codec == nil {
		codec = SystemCodec{}
	}
	images := make([]image.Image, len(m.screenshots))
	sizes := make([]image.Point, len(m.screenshots))
	for i, c := range m.screenshots {
		content, err := os.ReadFile(c.path)
		if err != nil {
			return nil, nil, fmt.Errorf("read %s: %w", c.path, err)
		}
		img, err := codec.Decode(content, c.file.MimeType)
		if err != nil {
			return nil, nil, fmt.Errorf("decode %s: %w", c.path, err)
		}
		images[i], sizes[i] = img, img.Bounds().Size()
	}
	boxes, placeErr := imageBoxes(scan, sizes)
	var withheld []withheldFile
	for _, c := range judged {
		if c == m.tree {
			r.Logger.Infof("Redacting %s: %s", c.path, cardReason)
			sends = append(sends, outgoing{c: c, content: scan.redacted, redacted: true})
			continue
		}
		index := indexOf(m.screenshots, c)
		switch {
		case placeErr != nil:
			r.Logger.Warningf("Withholding %s: %s (no sure box: %v)", c.path, cardReason, placeErr)
			withheld = append(withheld, withheldFile{c, cardReason})
		case index < 0 || index >= len(boxes) || len(boxes[index]) == 0:
			r.Logger.Warningf("Withholding %s: %s (the box does not reach this screen)", c.path, cardReason)
			withheld = append(withheld, withheldFile{c, cardReason})
		default:
			content, err := codec.Encode(fillBoxes(images[index], boxes[index]), c.file.MimeType)
			if err != nil {
				return nil, nil, fmt.Errorf("encode %s: %w", c.path, err)
			}
			r.Logger.Infof("Redacting %s: %s", c.path, cardReason)
			sends = append(sends, outgoing{c: c, content: content, redacted: true})
		}
	}
	finalized, err := r.finalizeOutgoing(sends)
	if err != nil {
		return nil, nil, err
	}
	return finalized, withheld, nil
}

// finalizeOutgoing populates filename and mimeType for each outgoing file, and
// when CompressPNG is enabled, re-encodes PNG screenshots (after any redaction
// boxes have been drawn) into WebP (or the fallback format).
func (r *Runner) finalizeOutgoing(sends []outgoing) ([]outgoing, error) {
	compressor := r.Compressor
	if compressor == nil && r.CompressPNG {
		compressor = &DefaultPNGCompressor{Quality: r.CompressQuality, MaxEdge: r.CompressMaxEdge}
	}
	sort.SliceStable(sends, func(i, j int) bool {
		return sends[i].c.file.Kind == timelapsefiles.Screenshot && sends[j].c.file.Kind != timelapsefiles.Screenshot
	})
	for i := range sends {
		sends[i].filename = filepath.Base(sends[i].c.path)
		sends[i].mimeType = sends[i].c.file.MimeType
		if compressor != nil && sends[i].c.file.Kind == timelapsefiles.Screenshot && sends[i].c.file.MimeType == "image/png" {
			compressed, err := compressor.CompressPNG(sends[i].content)
			if err != nil {
				return nil, fmt.Errorf("compress %s: %w", sends[i].c.path, err)
			}
			base := sends[i].filename
			sends[i].filename = strings.TrimSuffix(base, filepath.Ext(base)) + compressed.Extension
			sends[i].mimeType = compressed.MimeType
			sends[i].content = compressed.Content
			sends[i].compressed = true
		}
	}
	return sends, nil
}

// momentReason marks a file that was withheld for another file of its moment.
const momentReason = "another file of this moment shows a secret"

func joinKinds(kinds []screenguard.Kind) string {
	names := make([]string, len(kinds))
	for i, kind := range kinds {
		names[i] = string(kind)
	}
	return strings.Join(names, ", ")
}

func indexOf(list []*candidate, c *candidate) int {
	for i, item := range list {
		if item == c {
			return i
		}
	}
	return -1
}

func sortNewestFirst(list []*candidate) {
	sort.Slice(list, func(i, j int) bool {
		if !list[i].modified.Equal(list[j].modified) {
			return list[i].modified.After(list[j].modified)
		}
		return list[i].path > list[j].path
	})
}

func sha256Hex(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}
