package androidcallrecordings

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/testfixtures"
)

// A folder that is not there holds no calls anyone can vouch for: the run
// fails. A folder that is there and empty, as the reaper leaves it, succeeds.
func TestAMissingFolderFailsTheRunAndAnEmptyOneSucceeds(t *testing.T) {
	dir := filepath.Join(t.TempDir(), privateStem)
	r := runner(t, dir, &fakeUpload{})
	_, err := r.Sync()
	if err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Fatalf("missing folder: err = %v", err)
	}
	assertPrivate(t, err.Error())
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if summary, err := r.Sync(); err != nil || summary.Seen != 0 || summary.NewestFinishedAt != "" {
		t.Fatalf("empty folder: %+v %v", summary, err)
	}
}

func TestARefusedFolderFailsTheRunUntilItCanBeRead(t *testing.T) {
	if !testfixtures.Unprivileged(t) {
		return
	}
	dir := filepath.Join(t.TempDir(), privateStem)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	pair(t, dir, "call", ".oga", bcrJSON, time.Now().Add(-time.Minute))
	client := &fakeUpload{}
	r := runner(t, dir, client)
	if err := os.Chmod(dir, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	_, err := r.Sync()
	if err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("refused folder: err = %v", err)
	}
	assertPrivate(t, err.Error())
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if summary, err := r.Sync(); err != nil || client.metadata != 1 || summary.NewestFinishedAt == "" {
		t.Fatalf("readable again: %+v %v", summary, err)
	}
}
