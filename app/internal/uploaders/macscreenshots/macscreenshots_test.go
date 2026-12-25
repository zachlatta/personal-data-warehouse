package macscreenshots

import (
	"bytes"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

var testNow = time.Date(2026, 5, 21, 12, 0, 0, 0, time.UTC)

type sent struct {
	content                            []byte
	capturedAt, extension, contentType string
}

type fakeApp struct {
	files     []sent
	envelopes []map[string]any
	withhold  map[string]string // by content
	down      bool
}

func (f *fakeApp) UploadScreenshot(content []byte, capturedAt, extension, contentType string) (ingestclient.StoredObject, []string, error) {
	if f.down {
		return ingestclient.StoredObject{}, nil, errors.New("app unreachable")
	}
	f.files = append(f.files, sent{content, capturedAt, extension, contentType})
	if reason := f.withhold[string(content)]; reason != "" {
		return ingestclient.StoredObject{}, []string{reason}, nil
	}
	return ingestclient.StoredObject{}, nil, nil
}

func (f *fakeApp) UploadPhotoMetadata(payload map[string]any, _, _, _ string) (ingestclient.StoredObject, error) {
	f.envelopes = append(f.envelopes, payload)
	return ingestclient.StoredObject{}, nil
}

func (f *fakeApp) landed() []string {
	var ids []string
	for _, envelope := range f.envelopes {
		file, _ := envelope["file"].(map[string]any)
		id, _ := file["native_id"].(string)
		ids = append(ids, id)
	}
	return ids
}

func write(t *testing.T, path, content string, at time.Time) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
	return path
}

func newRunner(t *testing.T, app *fakeApp, home string, folders ...string) *Runner {
	t.Helper()
	state, err := OpenState(filepath.Join(t.TempDir(), "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { state.Close() })
	return &Runner{
		Home: home, Folders: folders, Device: "laptop", Account: "user@example.com", Client: app, State: state,
		Now: func() time.Time { return testNow }, Zone: time.UTC, IsCapture: func(string) (bool, error) { return false, nil },
	}
}

func TestSyncSendsEveryScreenshotAsItIsNewestFirst(t *testing.T) {
	home := t.TempDir()
	desktop := filepath.Join(home, "Desktop")
	var original bytes.Buffer
	if err := png.Encode(&original, image.NewGray(image.Rect(0, 0, 40, 30))); err != nil {
		t.Fatal(err)
	}
	taken := time.Date(2026, 5, 20, 18, 41, 45, 0, time.UTC)
	write(t, filepath.Join(desktop, "Screenshot 2026-05-20 at 2.41.43\u202fPM.png"), original.String(), taken)
	write(t, filepath.Join(desktop, "Screen Shot 2017-03-02 at 09.05.00.png"), "old", time.Date(2017, 3, 2, 14, 5, 1, 0, time.UTC))
	write(t, filepath.Join(desktop, "renamed diagram.png"), "marked", taken.Add(-time.Hour))
	write(t, filepath.Join(desktop, "holiday.png"), "not a screenshot", taken)
	write(t, filepath.Join(desktop, "Screenshot notes.txt"), "text", taken)
	write(t, filepath.Join(desktop, "Screen Recording 2026-05-20 at 2.41.43 PM.mov"), "video", taken)
	write(t, filepath.Join(desktop, "periodic", "Screenshot 2026-05-20 at 2.00.00 PM.png"), "another source's", taken)
	write(t, filepath.Join(desktop, "Screenshot 2026-05-21 at 8.00.00 AM.png"), "still open", testNow.Add(-time.Second))

	app := &fakeApp{}
	runner := newRunner(t, app, home, desktop)
	runner.IsCapture = func(path string) (bool, error) { return filepath.Base(path) == "renamed diagram.png", nil }
	var observed []ingestclient.SourceObservation
	runner.Observe = func(o ingestclient.SourceObservation) (map[string]any, error) {
		observed = append(observed, o)
		return nil, nil
	}
	summary, err := runner.Sync()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"laptop/Desktop/Screenshot 2026-05-20 at 2.41.43\u202fPM.png",
		"laptop/Desktop/renamed diagram.png",
		"laptop/Desktop/Screen Shot 2017-03-02 at 09.05.00.png",
	}
	if got := app.landed(); !slices.Equal(got, want) {
		t.Fatalf("landed = %q", got)
	}
	if summary.Uploaded != 3 || summary.Unsettled != 1 || summary.Seen != 4 {
		t.Fatalf("summary = %+v", summary)
	}
	first := app.files[0]
	if !bytes.Equal(first.content, original.Bytes()) || first.contentType != "image/png" || first.extension != ".png" {
		t.Fatal("the original bytes must be sent unchanged")
	}
	file, _ := app.envelopes[0]["file"].(map[string]any)
	record, _ := app.envelopes[0]["mac_record"].(map[string]any)
	if app.envelopes[0]["source"] != "mac_screenshots" || file["captured_at"] != "2026-05-20T14:41:43" || file["capture_tz_offset"] != "-04:00" ||
		file["width"] != int64(40) || file["height"] != int64(30) || record["device"] != "laptop" || record["kind"] != "screenshot" {
		t.Fatalf("envelope = %+v", app.envelopes[0])
	}
	// The newest file is observed though it is not sent yet: that is the
	// comparison a stuck uploader fails.
	if len(observed) != 1 || observed[0].Scope != "user@example.com/laptop" || observed[0].NewestID != "laptop/Desktop/Screenshot 2026-05-21 at 8.00.00 AM.png" {
		t.Fatalf("observed = %+v", observed)
	}
	if again, err := runner.Sync(); err != nil || again.Skipped != 3 || len(app.files) != 3 {
		t.Fatalf("second run = %+v, %v", again, err)
	}
}

func TestSyncKeepsAWithheldScreenshotOnTheMac(t *testing.T) {
	home := t.TempDir()
	path := write(t, filepath.Join(home, "Desktop", "Screenshot 2026-05-20 at 14.41.43.png"), "shows a secret", testNow.Add(-time.Hour))
	older := write(t, filepath.Join(home, "Desktop", "Screenshot 2026-05-19 at 14.41.43.png"), "plain", testNow.Add(-24*time.Hour))
	app := &fakeApp{withhold: map[string]string{"shows a secret": "password"}}
	runner := newRunner(t, app, home, filepath.Dir(path))
	var observed []string
	runner.Observe = func(o ingestclient.SourceObservation) (map[string]any, error) {
		observed = append(observed, o.NewestID)
		return nil, nil
	}
	logger := &common.RecordingLogger{}
	runner.Logger = logger
	summary, err := runner.Sync()
	if err != nil || summary.Withheld != 1 || summary.Uploaded != 1 || !slices.Equal(app.landed(), []string{"laptop/Desktop/" + filepath.Base(older)}) {
		t.Fatalf("summary = %+v, %v, landed = %v", summary, err, app.landed())
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	// Touched, it is not asked about again, and it is no longer what PDW lacks.
	touched := testNow.Add(-30 * time.Minute)
	if err := os.Chtimes(path, touched, touched); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := runner.Sync(); err != nil || len(app.files) != 2 {
			t.Fatalf("asked %d times, %v", len(app.files), err)
		}
	}
	if last := observed[len(observed)-1]; !strings.HasSuffix(last, filepath.Base(older)) {
		t.Fatalf("observed = %v", observed)
	}
	// Edited, it is.
	write(t, path, "blacked out", testNow.Add(-10*time.Minute))
	if again, err := runner.Sync(); err != nil || again.Uploaded != 1 {
		t.Fatalf("after the edit: %+v, %v", again, err)
	}
}

func TestSyncDrainsABacklogAndStopsWhenTheAppIsDown(t *testing.T) {
	home := t.TempDir()
	folder := filepath.Join(home, "Pictures", "Screenshots")
	for _, name := range []string{"Screenshot 1.png", "Screenshot 2.png", "Screenshot 3.png"} {
		write(t, filepath.Join(folder, name), name, testNow.Add(-time.Hour))
	}
	app := &fakeApp{}
	runner := newRunner(t, app, home, folder)
	runner.Limit = 2
	if summary, err := runner.Sync(); err != nil || summary.Uploaded != 2 || summary.Remaining != 1 {
		t.Fatalf("summary = %+v, %v", summary, err)
	}
	app.down = true
	if _, err := runner.Sync(); err == nil {
		t.Fatal("a failed upload must fail the run")
	}
	app.down = false
	if summary, err := runner.Sync(); err != nil || summary.Uploaded != 1 || summary.Remaining != 0 {
		t.Fatalf("summary = %+v, %v", summary, err)
	}
	runner.Folders = []string{filepath.Join(home, "missing")}
	if _, err := runner.Sync(); err == nil {
		t.Fatal("a missing folder must fail the run")
	}
}

// One file that cannot be read (iCloud has not downloaded it) fails the run and
// holds nothing else back.
func TestSyncSendsTheRestPastAnUnreadableFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads everything")
	}
	home := t.TempDir()
	locked := write(t, filepath.Join(home, "Desktop", "Screenshot 2.png"), "locked", testNow.Add(-time.Hour))
	write(t, filepath.Join(home, "Desktop", "Screenshot 1.png"), "plain", testNow.Add(-2*time.Hour))
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	app := &fakeApp{}
	summary, err := newRunner(t, app, home, filepath.Dir(locked)).Sync()
	if err == nil || summary.Unread != 1 || summary.Uploaded != 1 {
		t.Fatalf("summary = %+v, %v", summary, err)
	}
}

func TestCaptureTimeFindsTheZoneTheMacWasIn(t *testing.T) {
	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		file, created, want, offset string
	}{
		"at home":                      {"Screenshot 2026-05-20 at 2.41.43 PM.png", "2026-05-20T18:41:50Z", "2026-05-20T14:41:43", "-04:00"},
		"just after midnight":          {"Screenshot 2026-05-20 at 12.03.09\u202fAM.png", "2026-05-20T04:03:10Z", "2026-05-20T00:03:09", "-04:00"},
		"abroad, 24-hour clock":        {"Screenshot 2026-05-20 at 20.41.43.png", "2026-05-20T18:41:44Z", "2026-05-20T20:41:43", "+02:00"},
		"a half-hour zone":             {"Screenshot 2026-05-20 at 20.41.43.png", "2026-05-20T15:11:43Z", "2026-05-20T20:41:43", "+05:30"},
		"copied here a year later":     {"Screenshot 2026-05-20 at 2.41.43 PM.png", "2027-05-20T18:41:43Z", "2026-05-20T14:41:43", "-04:00"},
		"copied here, taken in winter": {"Screenshot 2026-01-20 at 2.41.43 PM.png", "2027-05-20T18:41:43Z", "2026-01-20T14:41:43", "-05:00"},
		"no time in the name":          {"CleanShot final.png", "2026-05-20T18:41:43Z", "2026-05-20T18:41:43", ""},
	} {
		created, err := time.Parse(time.RFC3339, tc.created)
		if err != nil {
			t.Fatal(err)
		}
		if at, offset := CaptureTime(Screenshot{Path: tc.file, Created: created}, newYork); at != tc.want || offset != tc.offset {
			t.Errorf("%s: %s %q, want %s %q", name, at, offset, tc.want, tc.offset)
		}
	}
}

func TestDefaultFoldersAreTheOnesThatExistOnce(t *testing.T) {
	home := t.TempDir()
	desktop := filepath.Join(home, "Desktop")
	shots := filepath.Join(home, "Pictures", "Screenshots")
	for _, folder := range []string{desktop, shots} {
		if err := os.MkdirAll(folder, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if got := DefaultFolders(home, shots+"/\n"); !slices.EqualFunc(got, []string{shots, desktop}, sameFolder) {
		t.Fatalf("folders = %v", got)
	}
	if got := DefaultFolders(home, desktop); !slices.Equal(got, []string{desktop}) {
		t.Fatalf("folders = %v", got)
	}
	if got := DefaultFolders(home, filepath.Join(home, "gone")); !slices.Equal(got, []string{desktop}) {
		t.Fatalf("folders = %v", got)
	}
}

// A folder macOS refuses is not a folder that is absent: the source must say it
// could not be read, not that the newest of the rest, or nothing, is all there is.
func TestSyncReportsWhatItCouldNotLookAt(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads everything")
	}
	const readable = "Desktop/Screenshot 1.png"
	cloud := filepath.Join("Library", "Mobile Documents", "com~apple~CloudDocs")
	notMarked := func(string) (bool, error) { return false, nil }
	for name, tc := range map[string]struct {
		files        []string // the first is the newest
		refuse       string   // made unreadable
		saveLocation string
		foldersErr   error
		isCapture    func(string) (bool, error)
		wantNewest   string // "" for none
		wantError    string // "" when everything was read
	}{
		"iCloud's Desktop refused, the Desktop readable": {
			files:  []string{filepath.Join(cloud, "Desktop", "Screenshot 2.png"), readable},
			refuse: cloud, wantNewest: readable, wantError: cloud,
		},
		"the save folder refused, the Desktop empty": {
			files:  []string{"Pictures/Shots/Screenshot 2.png"},
			refuse: "Pictures", saveLocation: "Pictures/Shots", wantError: "Pictures/Shots",
		},
		"the save folder can be seen and not listed": {
			files:  []string{"Shots/Screenshot 2.png", readable},
			refuse: "Shots", saveLocation: "Shots", wantNewest: readable, wantError: "Shots",
		},
		"the save folder setting cannot be read": {
			files: []string{readable}, foldersErr: errors.New("defaults: no answer"), wantNewest: readable, wantError: "defaults: no answer",
		},
		"the capture marks of renamed files are refused": {
			files: []string{"Desktop/diagram.png", "Desktop/drawing.png", readable},
			isCapture: func(path string) (bool, error) {
				return false, &os.PathError{Op: "getxattr", Path: path, Err: os.ErrPermission}
			},
			wantNewest: readable, wantError: "(and 1 more)",
		},
		"a file gone since it was listed": {
			files:      []string{"Desktop/diagram.png", readable},
			isCapture:  func(string) (bool, error) { return false, os.ErrNotExist },
			wantNewest: readable,
		},
		"a save folder that does not exist": {
			files: []string{readable}, saveLocation: "gone", wantNewest: readable,
		},
	} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			if err := os.MkdirAll(filepath.Join(home, "Desktop"), 0o755); err != nil {
				t.Fatal(err)
			}
			for i, file := range tc.files {
				write(t, filepath.Join(home, file), file, testNow.Add(-time.Duration(i+1)*time.Hour))
			}
			if tc.refuse != "" {
				refused := filepath.Join(home, tc.refuse)
				if err := os.Chmod(refused, 0); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(refused, 0o755) })
			}
			saveLocation := tc.saveLocation
			if saveLocation != "" {
				saveLocation = filepath.Join(home, saveLocation)
			}
			app := &fakeApp{}
			runner := newRunner(t, app, home, DefaultFolders(home, saveLocation)...)
			runner.FoldersErr = tc.foldersErr
			runner.IsCapture = notMarked
			if tc.isCapture != nil {
				runner.IsCapture = tc.isCapture
			}
			var observed []ingestclient.SourceObservation
			runner.Observe = func(o ingestclient.SourceObservation) (map[string]any, error) {
				observed = append(observed, o)
				return nil, nil
			}
			_, err := runner.Sync()
			if len(observed) != 1 {
				t.Fatalf("observed = %+v, %v", observed, err)
			}
			got := observed[0]
			var wantID string
			var wantLanded []string
			if tc.wantNewest != "" {
				wantID = "laptop/" + tc.wantNewest
				wantLanded = []string{wantID}
			}
			if got.NewestID != wantID || !slices.Equal(app.landed(), wantLanded) {
				t.Errorf("newest = %q, landed = %q, want %q", got.NewestID, app.landed(), wantID)
			}
			if tc.wantError == "" {
				if err != nil || got.ReadError != "" {
					t.Errorf("err = %v, read_error = %q, want none", err, got.ReadError)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantError) || !strings.Contains(got.ReadError, tc.wantError) {
				t.Errorf("err = %v, read_error = %q, want both to name %q", err, got.ReadError, tc.wantError)
			}
		})
	}
}

func TestSaveLocationIsUnsetOnlyWhenDefaultsSaysSo(t *testing.T) {
	unset := &exec.ExitError{Stderr: []byte("2026-05-21 12:00:00.000 defaults[1:2] \nThe domain/default pair of (com.apple.screencapture, location) does not exist\n")}
	if got, err := parseSaveLocation([]byte("~/Pictures/Shots\n"), nil); got != "~/Pictures/Shots" || err != nil {
		t.Errorf("set: %q, %v", got, err)
	}
	if got, err := parseSaveLocation(nil, unset); got != "" || err != nil {
		t.Errorf("not set: %q, %v", got, err)
	}
	for name, failure := range map[string]error{
		"another answer": &exec.ExitError{Stderr: []byte("Could not read the preferences")},
		"not started":    &os.PathError{Op: "fork/exec", Path: "/usr/bin/defaults", Err: os.ErrPermission},
		"missing":        &os.PathError{Op: "fork/exec", Path: "/usr/bin/defaults", Err: os.ErrNotExist},
	} {
		if got, err := parseSaveLocation(nil, failure); got != "" || !errors.Is(err, failure) {
			t.Errorf("%s: %q, %v, want the failure", name, got, err)
		}
	}
}

func TestRunNeedsAnAccountAndDryRunSendsNothing(t *testing.T) {
	home := t.TempDir()
	write(t, filepath.Join(home, "Screenshot 2026-05-20 at 2.41.43 PM.png"), "pixels", time.Now().Add(-time.Hour))
	env := func(name string) string {
		if name == "PDW_INGEST_PROJECT_DIR" {
			return home
		}
		return ""
	}
	state := filepath.Join(t.TempDir(), "state.sqlite")
	var out, errOut strings.Builder
	if code := Run([]string{"--state-file", state}, nil, &out, &errOut, env, ingestclient.Config{}); code == 0 || !strings.Contains(errOut.String(), "MAC_SCREENSHOTS_ACCOUNT") {
		t.Fatalf("code = %d, %s", code, errOut.String())
	}
	args := []string{"--dry-run", "--folders", home, "--device", "laptop", "--account", "user@example.com", "--state-file", state}
	if code := Run(args, nil, &out, &errOut, env, ingestclient.Config{}); code != 0 || !strings.Contains(out.String(), "would send laptop/") || !strings.Contains(out.String(), "dry_run=true") {
		t.Fatalf("code = %d, %s %s", code, out.String(), errOut.String())
	}
	if _, err := os.Stat(state); err == nil {
		t.Fatal("a dry run must leave no ledger")
	}
}

func TestSyncWithRealClientSendsWithheldSupportHeaderAndKeepsFile(t *testing.T) {
	home := t.TempDir()
	path := write(t, filepath.Join(home, "Desktop", "Screenshot 2026-05-20 at 14.41.43.png"), "shows a secret", testNow.Add(-time.Hour))

	screenshotReqs, metaReqs := 0, 0
	var gotHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ingest/photos/screenshot":
			screenshotReqs++
			gotHeader = r.Header.Get(ingestclient.WithheldSupportHeader)
			if gotHeader != ingestclient.WithheldSupportValue {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"error":"screen capture withheld; upgrade pdw client to handle withheld responses"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"withheld": true, "reasons": []string{"password"}})
		case "/ingest/photos/metadata":
			metaReqs++
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client, err := ingestclient.New(srv.URL, "test-secret", ingestclient.WithSleep(func(time.Duration) {}))
	if err != nil {
		t.Fatal(err)
	}
	state, err := OpenState(filepath.Join(t.TempDir(), "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	runner := &Runner{
		Home: home, Folders: []string{filepath.Dir(path)}, Device: "laptop", Account: "user@example.com",
		Client: client, State: state, Now: func() time.Time { return testNow }, Zone: time.UTC,
		IsCapture: func(string) (bool, error) { return false, nil },
	}
	summary, err := runner.Sync()
	if err != nil {
		t.Fatalf("sync failed: %v", err)
	}
	if screenshotReqs != 1 || metaReqs != 0 || gotHeader != ingestclient.WithheldSupportValue {
		t.Fatalf("screenshotReqs=%d metaReqs=%d header=%q", screenshotReqs, metaReqs, gotHeader)
	}
	if summary.Withheld != 1 || summary.Uploaded != 0 {
		t.Fatalf("summary = %+v", summary)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("withheld screenshot missing from disk: %v", err)
	}
	entry, ok, err := state.entry("laptop/Desktop/" + filepath.Base(path))
	if err != nil || !ok || entry.Withheld != "password" {
		t.Fatalf("state entry = %+v (ok=%v, err=%v)", entry, ok, err)
	}
	if again, err := runner.Sync(); err != nil || again.Skipped != 1 || screenshotReqs != 1 {
		t.Fatalf("second run = %+v, %v, reqs=%d", again, err, screenshotReqs)
	}
}
