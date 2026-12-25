package macscreenshots

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Screenshot is one screenshot file on this Mac.
type Screenshot struct {
	Path      string
	Relative  string // from the home folder, with forward slashes; the path itself elsewhere
	SizeBytes int64
	ModTime   time.Time
	Created   time.Time // when the file system says it was made; the mod time when it cannot say
}

// Filename is the file's own name.
func (s Screenshot) Filename() string { return filepath.Base(s.Path) }

// contentTypes are the image formats macOS saves a screenshot in that the
// app's guard can read. A screen recording is a video and is not sent.
var contentTypes = map[string]string{
	".png":  "image/png",
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".heic": "image/heic",
	".gif":  "image/gif",
	".webp": "image/webp",
}

// screenshotName is how macOS (now and before 2018) and the common screenshot
// tools name their files.
var screenshotName = regexp.MustCompile(`(?i)^(?:screen ?shot |cleanshot |scr-\d)`)

// DefaultFolders are where a Mac's screenshots are: the folder macOS is set to
// save them in, and the Desktop it uses otherwise, with the Desktop iCloud
// Drive keeps when the two are apart. Only one that does not exist is left out:
// one that cannot be looked at stays, for List to report.
func DefaultFolders(home, saveLocation string) []string {
	folders := []string{
		filepath.Join(home, "Desktop"),
		filepath.Join(home, "Library", "Mobile Documents", "com~apple~CloudDocs", "Desktop"),
	}
	if saveLocation = strings.TrimSpace(saveLocation); saveLocation != "" {
		folders = append([]string{common.ExpandUser(saveLocation)}, folders...)
	}
	var kept []string
	for _, folder := range folders {
		info, err := os.Stat(folder)
		if errors.Is(err, os.ErrNotExist) || (err == nil && !info.IsDir()) {
			continue
		}
		if !slices.ContainsFunc(kept, func(other string) bool { return sameFolder(folder, other) }) {
			kept = append(kept, folder)
		}
	}
	return kept
}

// parseSaveLocation reads the answer of `defaults read` for the folder macOS
// saves screenshots in: "" when none is set, which it says in words and with the
// same exit status as any other failure.
func parseSaveLocation(out []byte, err error) (string, error) {
	var exit *exec.ExitError
	if errors.As(err, &exit) && strings.Contains(string(exit.Stderr), "does not exist") {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read the folder macOS saves screenshots in: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func sameFolder(a, b string) bool {
	if filepath.Clean(a) == filepath.Clean(b) {
		return true // also when neither can be looked at
	}
	first, errA := os.Stat(a)
	second, errB := os.Stat(b)
	return errA == nil && errB == nil && os.SameFile(first, second)
}

// List finds the screenshots directly inside the folders, newest first. A
// folder below one of them (such as the periodic captures', which has its own
// uploader) is not entered. isCapture says whether macOS marked a file as a
// screen capture, whatever it is named now. unread is every folder and file that
// could not be looked at: the screenshots found are then not all there are.
func List(home string, folders []string, isCapture func(path string) (bool, error)) (found []Screenshot, unread []error) {
	for _, folder := range folders {
		entries, err := os.ReadDir(folder)
		if err != nil {
			unread = append(unread, lookError(folder, err))
			continue
		}
		for _, entry := range entries {
			name := entry.Name()
			if !entry.Type().IsRegular() || strings.HasPrefix(name, ".") || contentTypes[strings.ToLower(filepath.Ext(name))] == "" {
				continue
			}
			path := filepath.Join(folder, name)
			if !screenshotName.MatchString(name) {
				marked, err := isCapture(path)
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					unread = append(unread, lookError(path, err))
				}
				if err != nil || !marked {
					continue
				}
			}
			info, err := entry.Info()
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				unread = append(unread, lookError(path, err))
				continue
			}
			if info.Size() == 0 {
				continue
			}
			relative := path
			if below, err := filepath.Rel(home, path); err == nil && !strings.HasPrefix(below, "..") {
				relative = filepath.ToSlash(below)
			}
			created := birthTime(info)
			if created.IsZero() || created.Year() < 2000 || created.After(info.ModTime()) {
				created = info.ModTime()
			}
			found = append(found, Screenshot{Path: path, Relative: relative, SizeBytes: info.Size(), ModTime: info.ModTime(), Created: created})
		}
	}
	slices.SortStableFunc(found, func(a, b Screenshot) int { return b.Created.Compare(a.Created) })
	return found, unread
}

// lookError is a folder or file that is there and could not be looked at.
func lookError(path string, err error) error {
	if errors.Is(err, os.ErrPermission) {
		return &common.PermissionError{Path: path, Err: err}
	}
	return fmt.Errorf("could not look at %s: %w", path, err)
}

// "Screenshot 2026-05-20 at 2.41.43 PM.png"; macOS puts a narrow no-break
// space before AM and PM, and a 24-hour clock has neither.
var nameStamp = regexp.MustCompile(`(\d{4})-(\d{2})-(\d{2}) at (\d{1,2})[.:](\d{2})[.:](\d{2})(?:[\s\x{a0}\x{202f}]?([AP])M)?`)

const (
	// A screenshot is saved seconds after it is taken: the preview floats first.
	saveDelay = 2 * time.Minute
	quarter   = 15 * time.Minute
)

// CaptureTime is the envelope's captured_at and capture_tz_offset. The name
// holds the local wall clock and no zone; the file system holds the instant.
// Every zone is a whole number of quarter hours from UTC, so when the two are
// that far apart, give or take the moment it takes to save, the difference is
// the zone the Mac was in. Otherwise (a file copied or restored later) the
// name is read in this Mac's own zone. With no stamp in the name it is the
// file's own time, in UTC with no zone claimed.
func CaptureTime(s Screenshot, zone *time.Location) (capturedAt, offset string) {
	const layout = "2006-01-02T15:04:05"
	m := nameStamp.FindStringSubmatch(s.Filename())
	if m == nil {
		return s.Created.UTC().Format(layout), ""
	}
	var n [6]int
	for i := range n {
		n[i], _ = strconv.Atoi(m[i+1])
	}
	if m[7] != "" {
		n[3] %= 12
		if m[7] == "P" {
			n[3] += 12
		}
	}
	wall := time.Date(n[0], time.Month(n[1]), n[2], n[3], n[4], n[5], 0, time.UTC)
	ahead := wall.Sub(s.Created.UTC().Truncate(time.Second)) // the offset, less the save delay
	whole := (ahead + saveDelay).Truncate(quarter)
	if ahead+saveDelay < 0 && whole != ahead+saveDelay {
		whole -= quarter
	}
	if late := whole - ahead; late >= 0 && late <= saveDelay && whole >= -12*time.Hour && whole <= 14*time.Hour {
		return wall.Format(layout), wall.In(time.FixedZone("", int(whole.Seconds()))).Format("-07:00")
	}
	local := time.Date(n[0], time.Month(n[1]), n[2], n[3], n[4], n[5], 0, zone)
	return wall.Format(layout), local.Format("-07:00")
}
