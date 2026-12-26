package screentimelapse

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// refusingUploader is an app whose screen guard refuses the named files.
type refusingUploader struct {
	fakeUploader
	refuse map[string]string
	asked  []string
}

func (f *refusingUploader) UploadScreenTimelapseFile(content []byte, file ingestclient.ScreenTimelapseFile) (ingestclient.ScreenTimelapseStored, error) {
	f.asked = append(f.asked, file.SourceFilename)
	if reason := f.refuse[file.SourceFilename]; reason != "" {
		return ingestclient.ScreenTimelapseStored{Withheld: []string{reason}}, nil
	}
	return f.fakeUploader.UploadScreenTimelapseFile(content, file)
}

const (
	phoneShot = "phone-screenshot-2026-10-22_14-01-03-0400.png"
	phoneTree = "phone-ax-2026-10-22_14-01-03-0400.xml.gz"
	macMain   = "periodic-screenshot-2026-10-22_14-00-54-display-1.heic"
	macSide   = "periodic-screenshot-2026-10-22_14-00-54-display-2.heic"
	macAX     = "periodic-screenshot-2026-10-22_14-00-54.ax.json.gz"
)

func phoneTreeShowing(text string) string {
	return `<?xml version='1.0' encoding='UTF-8' standalone='yes' ?><hierarchy rotation="0">` +
		`<node text="" bounds="[0,0][1080,2410]"><node text="` + text + `" bounds="[60,800][900,850]"/></node></hierarchy>`
}

func TestSyncSendsNothingOfAMomentWhoseTreeShowsASecret(t *testing.T) {
	t.Parallel()
	phone, mac := t.TempDir(), t.TempDir()
	// Invented values.
	writeCapture(t, phone, phoneShot, "phone pixels", 20*time.Minute)
	writeCapture(t, phone, phoneTree, gzipped(t, phoneTreeShowing("Password: plum7!Orchard")), 20*time.Minute)
	writeCapture(t, mac, macMain, "main pixels", 20*time.Minute)
	writeCapture(t, mac, macSide, "side pixels", 20*time.Minute)
	writeCapture(t, mac, macAX, gzipped(t, `{"value":"Your verification code is 482915"}`), 20*time.Minute)
	client := &refusingUploader{}
	logs := &strings.Builder{}
	runner := newRunner(t, client, Source{Device: "phone", Dir: phone}, Source{Device: "laptop", Dir: mac})
	runner.Logger = common.NewWriterLogger(logs)
	runner.DeleteAfterUpload = true

	summary, err := runner.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if len(client.asked) != 0 || summary.Withheld != 5 || summary.Uploaded != 0 || summary.Deleted != 0 {
		t.Fatalf("asked = %v, summary = %+v", client.asked, summary)
	}
	// Every line names a path under t.TempDir(), whose random number can itself
	// contain the code. Only those folders' exact paths are taken out.
	said := strings.NewReplacer(phone, "", mac, "").Replace(logs.String())
	if strings.Contains(said, "plum7") || strings.Contains(said, "482915") {
		t.Fatalf("the log repeats what the screen showed: %s", logs)
	}
	// Remembered: the next run asks about none of them.
	if again, err := runner.Sync(); err != nil || again.Withheld != 0 || len(client.asked) != 0 {
		t.Fatalf("second run = %+v, %v, asked = %v", again, err, client.asked)
	}
}

// The tree is quiet and the pixels are not: only the app can know, so the
// screenshot is asked about before its tree is sent.
func TestSyncKeepsTheTreeWhenTheAppRefusesTheScreenshot(t *testing.T) {
	t.Parallel()
	phone := t.TempDir()
	shot := writeCapture(t, phone, phoneShot, "pixels", 20*time.Minute+time.Second)
	tree := writeCapture(t, phone, phoneTree, gzipped(t, phoneTreeShowing("Example Notes")), 20*time.Minute)
	client := &refusingUploader{refuse: map[string]string{phoneShot: "password"}}
	runner := newRunner(t, client, Source{Device: "phone", Dir: phone})
	runner.DeleteAfterUpload = true

	summary, err := runner.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if len(client.asked) != 1 || client.asked[0] != phoneShot || summary.Withheld != 2 || summary.Uploaded != 0 {
		t.Fatalf("asked = %v, summary = %+v", client.asked, summary)
	}
	for _, path := range []string{shot, tree} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("a withheld file must stay on the device: %v", err)
		}
	}
	if again, err := runner.Sync(); err != nil || len(client.asked) != 1 || again.Withheld != 0 {
		t.Fatalf("second run = %+v, %v, asked = %v", again, err, client.asked)
	}
	// Redacted by hand, it is asked about again.
	writeCapture(t, phone, phoneShot, "pixels, blacked out", 10*time.Minute)
	client.refuse = nil
	if _, err := runner.Sync(); err != nil || len(client.uploads) != 1 || client.uploads[0].file.SourceFilename != phoneShot {
		t.Fatalf("after the edit: %v, uploads = %v", err, client.names())
	}
}

func TestSyncStopsAMomentAtItsFirstRefusedScreen(t *testing.T) {
	t.Parallel()
	mac := t.TempDir()
	writeCapture(t, mac, macMain, "main pixels", 20*time.Minute)
	writeCapture(t, mac, macSide, "side pixels", 20*time.Minute+time.Second)
	client := &refusingUploader{refuse: map[string]string{macMain: "token"}}
	summary, err := newRunner(t, client, Source{Device: "laptop", Dir: mac}).Sync()
	if err != nil || summary.Withheld != 2 || len(client.uploads) != 0 {
		t.Fatalf("summary = %+v, %v, uploads = %v", summary, err, client.names())
	}
}

// A tree that lands after its screenshot was refused stays on the device too.
func TestSyncWithholdsALateTreeOfARefusedScreenshot(t *testing.T) {
	t.Parallel()
	mac := t.TempDir()
	writeCapture(t, mac, macMain, "main pixels", 20*time.Minute)
	client := &refusingUploader{refuse: map[string]string{macMain: "password"}}
	runner := newRunner(t, client, Source{Device: "laptop", Dir: mac})
	if _, err := runner.Sync(); err != nil {
		t.Fatal(err)
	}
	writeCapture(t, mac, macAX, gzipped(t, `{"value":"Example Notes"}`), 5*time.Minute)
	summary, err := runner.Sync()
	if err != nil || summary.Withheld != 1 || len(client.asked) != 1 {
		t.Fatalf("summary = %+v, %v, asked = %v", summary, err, client.asked)
	}
}

// End-to-end with the real ingestclient: the new client advertises
// X-PDW-Withheld-Support: 1, receives HTTP 200 withheld, keeps the files on
// disk even under --delete-after-upload, and records them as withheld rather
// than uploaded.
func TestSyncWithRealClientSendsWithheldSupportHeaderAndKeepsFile(t *testing.T) {
	t.Parallel()
	phone := t.TempDir()
	shot := writeCapture(t, phone, phoneShot, "pixels", 20*time.Minute+time.Second)
	tree := writeCapture(t, phone, phoneTree, gzipped(t, phoneTreeShowing("Example Notes")), 20*time.Minute)

	requests := 0
	var gotHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		gotHeader = r.Header.Get(ingestclient.WithheldSupportHeader)
		if gotHeader != ingestclient.WithheldSupportValue {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"error":"screen capture withheld; upgrade pdw client to handle withheld responses"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"withheld": true, "reasons": []string{"password"}})
	}))
	defer srv.Close()

	client, err := ingestclient.New(srv.URL, "test-secret", ingestclient.WithSleep(func(time.Duration) {}))
	if err != nil {
		t.Fatal(err)
	}
	runner := newRunner(t, client, Source{Device: "phone", Dir: phone})
	runner.DeleteAfterUpload = true

	summary, err := runner.Sync()
	if err != nil {
		t.Fatalf("sync failed: %v", err)
	}
	if requests != 1 || gotHeader != ingestclient.WithheldSupportValue {
		t.Fatalf("requests = %d, %s = %q", requests, ingestclient.WithheldSupportHeader, gotHeader)
	}
	if summary.Withheld != 2 || summary.Uploaded != 0 || summary.Deleted != 0 {
		t.Fatalf("summary = %+v", summary)
	}
	for _, path := range []string{shot, tree} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("withheld file was deleted: %v", err)
		}
	}
	acked, err := runner.State.acknowledged()
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{shot, tree} {
		rec, ok := acked[path]
		if !ok || !rec.withheld() {
			t.Fatalf("state for %s = %+v (ok=%v), want withheld marker", path, rec, ok)
		}
	}
	// Second run does not re-ask the server.
	if again, err := runner.Sync(); err != nil || again.Withheld != 0 || requests != 1 {
		t.Fatalf("second run = %+v, %v, requests = %d", again, err, requests)
	}
}
