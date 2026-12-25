// Package macscreenshots sends the screenshots a person takes on a Mac to the
// photo pipeline, as `pdw ingest mac-screenshots`. The periodic whole-screen
// captures are another source (package screentimelapse).
package macscreenshots

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	_ "image/gif"  // image sizes
	_ "image/jpeg" // image sizes
	_ "image/png"  // image sizes
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "golang.org/x/image/webp" // image sizes

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/photos"
)

// PhotoSource is the photo source slug every envelope carries; the warehouse
// routes it to base_mac_screenshots.files (PHOTO_SOURCE_RELATIONS).
const PhotoSource = "mac_screenshots"

// RecordKey names the source's raw record block in the envelope.
const RecordKey = "mac_record"

// DefaultSettleAge is how long a file must sit unchanged before it is sent: the
// markup window saves over the file it opened.
const DefaultSettleAge = 30 * time.Second

// DefaultLimit is the files asked about per run, newest first. The app reads
// the text of each, a few seconds' work, so a first run's backlog drains over
// several runs behind the newest screenshot.
const DefaultLimit = 40

// Uploader is what the runner needs from the ingest client.
type Uploader interface {
	UploadScreenshot(content []byte, capturedAt, extension, contentType string) (stored ingestclient.StoredObject, withheld []string, err error)
	UploadPhotoMetadata(payload map[string]any, capturedAt, fileContentSHA256, metadataDedupSHA256 string) (ingestclient.StoredObject, error)
}

// Summary is one run's counts.
type Summary struct {
	Seen      int
	Uploaded  int
	Withheld  int // the app refused it: it shows a secret, or could not be read
	Skipped   int // answered before, unchanged
	Unsettled int // changed in the last few seconds
	Unread    int // folders and files that could not be read; the run fails, the rest is sent
	Remaining int // waiting for a later run (the limit)
	Deferred  bool
}

// Runner sends every screenshot the ledger has no answer for.
type Runner struct {
	Home              string
	Folders           []string
	FoldersErr        error // why Folders may lack one; the run fails, the rest is sent
	Device            string
	Account           string
	Client            Uploader
	State             *State
	Logger            common.Logger
	Now               func() time.Time
	Zone              *time.Location
	SettleAge         time.Duration
	Limit             int
	BeforeUploadCheck func() string
	IsCapture         func(path string) (bool, error)
	// Observe posts this Mac's newest screenshot (contract C11); nil disables it.
	Observe ingestclient.ObservationPoster
}

type pending struct {
	Screenshot
	nativeID string
}

// Sync runs one pass, newest screenshot first. It stops at the first failed
// upload: the network or the app being down fails every file alike.
func (r *Runner) Sync() (Summary, error) {
	if r.Client == nil || r.State == nil {
		return Summary{}, errors.New("client and state are required")
	}
	if r.Account == "" || r.Device == "" {
		return Summary{}, errors.New("account and device are required")
	}
	if len(r.Folders) == 0 && r.FoldersErr == nil {
		return Summary{}, errors.New("no screenshot folder found")
	}
	if r.Now == nil {
		r.Now = func() time.Time { return time.Now().UTC() }
	}
	if r.Logger == nil {
		r.Logger = &common.RecordingLogger{}
	}
	if r.Zone == nil {
		r.Zone = time.Local
	}
	if r.SettleAge <= 0 {
		r.SettleAge = DefaultSettleAge
	}
	if r.Limit <= 0 {
		r.Limit = DefaultLimit
	}
	if r.IsCapture == nil {
		r.IsCapture = isScreenCapture
	}
	screenshots, unread := List(r.Home, r.Folders, r.IsCapture)
	if r.FoldersErr != nil {
		unread = append([]error{r.FoldersErr}, unread...)
	}
	summary := Summary{Seen: len(screenshots), Unread: len(unread)}
	// One refusal often refuses every file alike: the first stands for them.
	if len(unread) > 1 {
		unread = []error{fmt.Errorf("%w (and %d more)", unread[0], len(unread)-1)}
	}
	lookErr := errors.Join(unread...)
	var queue []pending
	var newest *pending // of those the app has not refused
	for _, shot := range screenshots {
		p := pending{Screenshot: shot, nativeID: r.Device + "/" + shot.Relative}
		known, ok, err := r.State.entry(p.nativeID)
		if err != nil {
			return summary, errors.Join(lookErr, err)
		}
		current := ok && known.SizeBytes == shot.SizeBytes && known.ModifiedNS == shot.ModTime.UnixNano()
		if newest == nil && (!current || known.Withheld == "") {
			newest = &p
		}
		switch {
		case current:
			summary.Skipped++
		case r.Now().Sub(shot.ModTime) < r.SettleAge:
			summary.Unsettled++
		default:
			queue = append(queue, p)
		}
	}
	// Before anything is sent, so a stuck upload is seen from the outside.
	r.observe(newest, len(screenshots), lookErr)
	if len(queue) > r.Limit {
		summary.Remaining = len(queue) - r.Limit
		queue = queue[:r.Limit]
	}
	if len(queue) > 0 && r.BeforeUploadCheck != nil {
		if reason := r.BeforeUploadCheck(); reason != "" {
			r.Logger.Warningf("Skipping Mac screenshot upload: %s", reason)
			summary.Deferred = true
			summary.Remaining += len(queue)
			return summary, lookErr
		}
	}
	for i, p := range queue {
		content, err := os.ReadFile(p.Path)
		if err != nil {
			// One file iCloud has not downloaded must not hold back the rest.
			summary.Unread++
			unread = append(unread, fmt.Errorf("%s: %w", p.Relative, err))
			continue
		}
		r.Logger.Infof("[%d/%d] %s (%s) -> app", i+1, len(queue), p.Relative, common.FormatBytes(int64(len(content))))
		if err := r.send(p, content, &summary); err != nil {
			return summary, errors.Join(append(unread, fmt.Errorf("%s: %w", p.Relative, err))...)
		}
	}
	return summary, errors.Join(unread...)
}

func (r *Runner) send(p pending, content []byte, summary *Summary) error {
	sum := sha256.Sum256(content)
	answer := answered{SizeBytes: p.SizeBytes, ModifiedNS: p.ModTime.UnixNano(), ContentSHA256: hex.EncodeToString(sum[:])}
	previous, known, err := r.State.entry(p.nativeID)
	if err != nil {
		return err
	}
	if known && previous.ContentSHA256 == answer.ContentSHA256 {
		// Touched but unchanged: the answer stands.
		answer.Withheld = previous.Withheld
		summary.Skipped++
		return r.State.record(p.nativeID, answer, r.Now())
	}
	extension := strings.ToLower(filepath.Ext(p.Path))
	capturedAt, offset := CaptureTime(p.Screenshot, r.Zone)
	_, withheld, err := r.Client.UploadScreenshot(content, capturedAt, extension, contentTypes[extension])
	if err != nil {
		return fmt.Errorf("upload file: %w", err)
	}
	if len(withheld) > 0 {
		// Its envelope is not sent either: it names a file PDW does not hold.
		answer.Withheld = strings.Join(withheld, ", ")
		r.Logger.Warningf("Withheld %s: %s", p.Relative, answer.Withheld)
		summary.Withheld++
		return r.State.record(p.nativeID, answer, r.Now())
	}
	envelope, err := r.envelope(p, content, answer.ContentSHA256, capturedAt, offset)
	if err != nil {
		return err
	}
	dedup := photos.ProvenanceDedupSHA256(PhotoSource, r.Account, p.nativeID, "original", answer.ContentSHA256)
	if _, err := r.Client.UploadPhotoMetadata(envelope, capturedAt, answer.ContentSHA256, dedup); err != nil {
		return fmt.Errorf("upload metadata: %w", err)
	}
	summary.Uploaded++
	return r.State.record(p.nativeID, answer, r.Now())
}

// envelope is the shared photo contract (photos.BuildPhotoMetadata). The native
// id starts with the device: two Macs name their screenshots alike.
func (r *Runner) envelope(p pending, content []byte, sha, capturedAt, offset string) (map[string]any, error) {
	var width, height int64
	if config, _, err := image.DecodeConfig(bytes.NewReader(content)); err == nil {
		width, height = int64(config.Width), int64(config.Height)
	}
	return photos.BuildPhotoMetadata(photos.Envelope{
		Source:          PhotoSource,
		Account:         r.Account,
		NativeID:        p.nativeID,
		Role:            "original",
		Filename:        p.Filename(),
		MimeType:        contentTypes[strings.ToLower(filepath.Ext(p.Path))],
		SizeBytes:       int64(len(content)),
		ContentSHA256:   sha,
		UploadedAt:      common.ISOFormat(r.Now()),
		Width:           width,
		Height:          height,
		CapturedAt:      capturedAt,
		CaptureTZOffset: offset,
		FileModifiedAt:  common.ISOFormat(p.ModTime.UTC()),
		RecordKey:       RecordKey,
		Record: map[string]any{
			"device":        r.Device,
			"relative_path": p.Relative,
			"media_type":    "image",
			"kind":          "screenshot",
			"created_at":    common.ISOFormat(p.Created.UTC()),
		},
	})
}

// observe posts this Mac's newest screenshot and its native id, so the detector
// asks whether that exact file landed. One the app refused never will, and is
// passed over. lookErr is what could not be looked at: the newest is then only
// that of the rest, and the source reads failing.
func (r *Runner) observe(newest *pending, count int, lookErr error) {
	var at time.Time
	var id string
	if newest != nil {
		at, id = newest.Created, newest.nativeID
	}
	var readError string
	if lookErr != nil {
		readError = lookErr.Error()
	}
	ingestclient.ObservePartial(r.Observe, r.Logger, PhotoSource, r.Account+"/"+r.Device, at, id,
		fmt.Sprintf("the newest of %d screenshots in this Mac's screenshot folders", count), readError, r.Now())
}
