package androidvoicemails

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/testfixtures"
)

// Audio the system refuses is not audio that is missing: the run fails until it
// can be read.
func TestRefusedAudioFailsTheRunUntilItCanBeRead(t *testing.T) {
	t.Parallel()
	if !testfixtures.Unprivileged(t) {
		return
	}
	p := newProvider(t)
	p.voicemail(1, leftAtMS, "voicemail-private1", "#!AMR\none", nil)
	p.voicemail(2, leftAtMS+1, "voicemail-private2", "", map[string]any{"has_content": 0})
	client := &fakeUpload{}
	r := p.runner(client)
	audio := filepath.Join(p.dir, "app_voicemail-data")
	if err := os.Chmod(audio, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(audio, 0o700) })
	summary, err := r.Sync()
	if err == nil || !strings.Contains(err.Error(), "1 recording(s) could not be read: permission denied") {
		t.Fatalf("refused audio: %+v %v", summary, err)
	}
	if summary.Missing != 0 || strings.Contains(err.Error(), p.dir) {
		t.Fatalf("refused audio: %+v %v", summary, err)
	}
	assertPrivate(t, err.Error())
	if err := os.Chmod(audio, 0o700); err != nil {
		t.Fatal(err)
	}
	if summary, err := r.Sync(); err != nil || client.metadata != 1 {
		t.Fatalf("readable again: %+v %v", summary, err)
	}
}
