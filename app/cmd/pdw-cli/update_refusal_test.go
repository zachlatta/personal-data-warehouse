package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/cliconfig"
)

// refusingDevice is one machine running v0.0.1-test beside a warehouse app
// that serves releases and takes heartbeats.
type refusingDevice struct {
	t         *testing.T
	target    string
	home      string
	now       time.Time
	downloads int
	heartbeat *heartbeatRecorder
	release   *httputil.ReverseProxy
	app       *httptest.Server
	env       map[string]string
}

func newRefusingDevice(t *testing.T) *refusingDevice {
	t.Helper()
	withAutoUpdateStubs(t, time.Time{})
	version = "v0.0.1-test"
	pinHeartbeatHostname(t, "phone.local", nil)
	d := &refusingDevice{
		t: t, target: writeOldBinary(t), home: t.TempDir(),
		now: time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC), heartbeat: &heartbeatRecorder{},
	}
	nowFunc = func() time.Time { return d.now }
	d.app = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/ingest/") {
			d.heartbeat.ServeHTTP(w, r)
			return
		}
		if strings.HasSuffix(r.URL.Path, ".tar.gz") {
			d.downloads++
		}
		d.release.ServeHTTP(w, r)
	}))
	t.Cleanup(d.app.Close)
	d.env = map[string]string{"HOME": d.home, "PDW_API_URL": d.app.URL, "PDW_SECRET_TOKEN": cliTestToken}
	return d
}

func (d *refusingDevice) publish(tag string, binary []byte, checksum string) {
	d.t.Helper()
	stub, err := url.Parse(newReleaseStub(d.t, tag, binary, checksum).URL)
	if err != nil {
		d.t.Fatal(err)
	}
	d.release = httputil.NewSingleHostReverseProxy(stub)
	// The stub names itself in the download URLs; send those through here too.
	d.release.ModifyResponse = func(r *http.Response) error {
		if !strings.HasSuffix(r.Request.URL.Path, "/latest") {
			return nil
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return err
		}
		body = bytes.ReplaceAll(body, []byte(stub.String()), []byte(d.app.URL))
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
		r.Header.Set("Content-Length", strconv.Itoa(len(body)))
		return nil
	}
}

// worker is one background update, as spawned by some command at d.now.
func (d *refusingDevice) worker() int {
	return run([]string{autoUpdateCommand, "--target", d.target}, strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{}, envMap(d.env))
}

func (d *refusingDevice) command(args ...string) (int, string) {
	var out bytes.Buffer
	code := run(append(args, "--target", d.target), strings.NewReader(""), &out, &out, envMap(d.env))
	return code, out.String()
}

func (d *refusingDevice) assertHeartbeats(exitCodes ...float64) {
	d.t.Helper()
	var got []float64
	for _, b := range d.heartbeat.bodies {
		code, _ := b["exit_code"].(float64)
		got = append(got, code)
		if b["pipeline"] != "pdw_update" || b["device"] != "phone:"+d.target {
			d.t.Fatalf("heartbeat = %v", b)
		}
	}
	if len(got) != len(exitCodes) {
		d.t.Fatalf("heartbeat exit codes = %v, want %v", got, exitCodes)
	}
	for i := range got {
		if got[i] != exitCodes[i] {
			d.t.Fatalf("heartbeat exit codes = %v, want %v", got, exitCodes)
		}
	}
}

func (d *refusingDevice) record() string {
	return filepath.Join(d.home, ".config", "pdw", updateRefusalFile)
}

// Before this, a broken release would have been downloaded again every five
// minutes by every device for as long as it was the latest.
func TestTheWorkerTriesARefusedReleaseFiveTimesThenWaitsForTheNext(t *testing.T) {
	d := newRefusingDevice(t)
	before, err := os.Stat(d.target)
	if err != nil {
		t.Fatal(err)
	}
	d.publish("v0.0.2-test", []byte("#!/bin/sh\necho broken >&2\nexit 7\n"), "")

	var triedAfter []time.Duration
	start := d.now
	for d.now.Sub(start) < 72*time.Hour {
		had := d.downloads
		d.worker()
		if d.downloads > had {
			triedAfter = append(triedAfter, d.now.Sub(start))
		}
		d.now = d.now.Add(15 * time.Minute)
	}
	want := []time.Duration{0, 1 * time.Hour, 3 * time.Hour, 7 * time.Hour, 15 * time.Hour}
	if len(triedAfter) != len(want) {
		t.Fatalf("downloaded after %v, want %v", triedAfter, want)
	}
	for i := range want {
		if triedAfter[i] != want[i] {
			t.Fatalf("downloaded after %v, want %v", triedAfter, want)
		}
	}
	assertUntouched(t, d.target, before)
	// One report per attempt, then one a day while it is still refused.
	d.assertHeartbeats(1, 1, 1, 1, 1, 1, 1)
	if text, _ := d.heartbeat.bodies[0]["error"].(string); !strings.Contains(text, "v0.0.2-test") || !strings.Contains(text, "exited with status 7: broken") {
		t.Fatalf("error = %q", text)
	}

	// A person sees it on the machine, and `pdw update` still tries.
	if code, out := d.command("update", "--check"); code != 0 || !strings.Contains(out, "refused") || !strings.Contains(out, "status 7: broken") || !strings.Contains(out, "another release") {
		t.Fatalf("--check exit %d: %s", code, out)
	}
	had := d.downloads
	if code, out := d.command("update"); code != 1 || !strings.Contains(out, "status 7: broken") || !strings.Contains(out, "is unchanged") || d.downloads != had+1 {
		t.Fatalf("update exit %d after %d downloads: %s", code, d.downloads-had, out)
	}

	// The next good release installs at the very next check and clears it.
	d.publish("v0.0.3-test", releaseScript("v0.0.3-test"), "")
	if code := d.worker(); code != 0 {
		t.Fatalf("worker exit = %d", code)
	}
	if got, _ := os.ReadFile(d.target); !bytes.Equal(got, releaseScript("v0.0.3-test")) {
		t.Fatalf("the good release was not installed: %q", got)
	}
	d.assertHeartbeats(1, 1, 1, 1, 1, 1, 1, 0)
	if _, err := os.Stat(d.record()); !os.IsNotExist(err) {
		t.Fatalf("the record must go once the device recovered: %v", err)
	}
}

func TestADamagedDownloadIsRefusedAndLimitedToo(t *testing.T) {
	d := newRefusingDevice(t)
	d.publish("v0.0.2-test", releaseScript("v0.0.2-test"), strings.Repeat("0", 64))
	for range 3 {
		d.worker()
		d.now = d.now.Add(5 * time.Minute)
	}
	if d.downloads != 1 {
		t.Fatalf("downloads = %d, want 1 in fifteen minutes", d.downloads)
	}
	d.assertHeartbeats(1)
}

// A network failure says nothing about the release: it must not use up tries.
func TestANetworkFailureIsNotARefusal(t *testing.T) {
	d := newRefusingDevice(t)
	d.publish("v0.0.2-test", releaseScript("v0.0.2-test"), "")
	good := d.release
	broken := *good
	broken.ModifyResponse = func(r *http.Response) error {
		if strings.HasSuffix(r.Request.URL.Path, ".tar.gz") {
			r.StatusCode = http.StatusBadGateway
			return nil
		}
		return good.ModifyResponse(r)
	}
	d.release = &broken
	if code := d.worker(); code != 1 {
		t.Fatalf("exit = %d", code)
	}
	if _, err := os.Stat(d.record()); !os.IsNotExist(err) {
		t.Fatalf("a network failure was recorded as a refusal: %v", err)
	}
	d.release = good
	if code := d.worker(); code != 0 {
		t.Fatalf("the next check must install: exit = %d", code)
	}
	d.assertHeartbeats()
}

// The report and the recovery both survive a warehouse that is unreachable.
func TestAReportThatDidNotArriveIsSentByTheNextWorker(t *testing.T) {
	d := newRefusingDevice(t)
	d.publish("v0.0.2-test", []byte("#!/bin/sh\nexit 1\n"), "")
	d.heartbeat.status = http.StatusForbidden
	d.worker()
	d.heartbeat.status = 0
	d.now = d.now.Add(5 * time.Minute)
	d.worker()
	d.now = d.now.Add(5 * time.Minute)
	d.worker()
	if d.downloads != 1 {
		t.Fatalf("downloads = %d, want 1", d.downloads)
	}
	d.assertHeartbeats(1, 1)

	d.publish("v0.0.3-test", releaseScript("v0.0.3-test"), "")
	d.heartbeat.status = http.StatusForbidden
	d.worker()
	d.heartbeat.status = 0
	version = "v0.0.3-test" // the new binary runs from here on
	d.worker()
	d.worker()
	d.assertHeartbeats(1, 1, 0, 0)
	if _, err := os.Stat(d.record()); !os.IsNotExist(err) {
		t.Fatalf("record still there: %v", err)
	}
}

// Some devices keep the URL and token only in the uploaders' .env. The report
// must find them there, as `pdw heartbeat` does.
func TestADeviceConfiguredOnlyByTheProjectEnvStillReports(t *testing.T) {
	d := newRefusingDevice(t)
	project := t.TempDir()
	dotenv := "PDW_API_URL=" + d.app.URL + "\nPDW_SECRET_TOKEN=" + cliTestToken + "\n"
	if err := os.WriteFile(filepath.Join(project, ".env"), []byte(dotenv), 0o600); err != nil {
		t.Fatal(err)
	}
	// The .env is also applied to the process, so put these back afterwards.
	t.Setenv("PDW_API_URL", "")
	t.Setenv("PDW_SECRET_TOKEN", "")
	d.env = map[string]string{"HOME": d.home, "PDW_INGEST_PROJECT_DIR": project}
	// --base-url would also configure the report, so the release URL is served
	// through the saved config, which holds no token.
	saved := filepath.Join(d.home, ".config", "pdw", "config.json")
	if err := cliconfig.Save(saved, cliconfig.Config{BaseURL: d.app.URL}); err != nil {
		t.Fatal(err)
	}

	d.publish("v0.0.2-test", []byte("#!/bin/sh\nexit 1\n"), "")
	d.worker()
	d.assertHeartbeats(1)
	d.publish("v0.0.3-test", releaseScript("v0.0.3-test"), "")
	d.worker()
	d.assertHeartbeats(1, 0)
	if _, err := os.Stat(d.record()); !os.IsNotExist(err) {
		t.Fatalf("record still there: %v", err)
	}
}

func TestARefusalDatedInTheFutureDoesNotBlockTheRetry(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	r := updateRefusal{Version: "v0.0.2-test", Attempts: 1, LastAttempt: now.Add(365 * 24 * time.Hour)}
	if !r.due(now) {
		t.Fatal("a clock that was a year ahead must not hold the update back for a year")
	}
}
