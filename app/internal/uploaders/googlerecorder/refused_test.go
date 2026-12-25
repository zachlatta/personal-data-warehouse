package googlerecorder

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/testfixtures"
)

// Audio the system refuses is not audio that is missing: the run fails until it
// can be read.
func TestRefusedAudioFailsTheRunUntilItCanBeRead(t *testing.T) {
	if !testfixtures.Unprivileged(t) {
		return
	}
	f := newFixture(t)
	f.add(recordingRow{uuid: "done", title: "Private title", created: f.now.Add(-time.Hour), durationMS: 1000, audio: "y"})
	f.add(recordingRow{uuid: "recording-now", title: "t", created: f.now, state: 1, audio: "partial"})
	client := &fakeUploader{}
	r := f.runner(client, f.state())
	audio := filepath.Join(f.dir, "files", "recordings")
	if err := os.Chmod(audio, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(audio, 0o755) })
	summary, err := r.Sync()
	if err == nil || !strings.Contains(err.Error(), "1 recording(s) could not be read: permission denied") {
		t.Fatalf("refused audio: %+v %v", summary, err)
	}
	if summary.Missing != 0 || strings.Contains(err.Error(), f.dir) || strings.Contains(err.Error(), "Private title") {
		t.Fatalf("refused audio: %+v %v", summary, err)
	}
	if err := os.Chmod(audio, 0o755); err != nil {
		t.Fatal(err)
	}
	if summary, err := r.Sync(); err != nil || len(client.metadata) != 1 {
		t.Fatalf("readable again: %+v %v", summary, err)
	}
}
