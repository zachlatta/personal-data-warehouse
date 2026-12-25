package voicememos

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/testfixtures"
)

// The run fails when the folder, or one memo in it, cannot be read, says so
// without the path (which names the Mac's user), and recovers.
func TestARefusedFolderOrMemoFailsTheRunUntilItCanBeRead(t *testing.T) {
	if !testfixtures.Unprivileged(t) {
		return
	}
	for _, mode := range []string{"incremental", "full"} {
		// A folder that can be listed and not entered refuses each memo.
		for name, tc := range map[string]struct {
			mode os.FileMode
			want string
		}{
			"folder": {0, "read the Voice Memos folder: permission denied"},
			"memo":   {0o400, "1 recording(s) could not be read: permission denied"},
		} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				root := filepath.Join(t.TempDir(), "Recordings")
				if err := os.Mkdir(root, 0o700); err != nil {
					t.Fatal(err)
				}
				writeRecordings(t, root, "20260520 101010.m4a", "notes.txt")
				client := &fakeUploader{}
				r := newRunner(root, client, nil)
				r.Mode = mode
				if err := os.Chmod(root, tc.mode); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(root, 0o700) })
				_, err := r.Sync()
				if err == nil || err.Error() != tc.want {
					t.Fatalf("err = %v, want %q", err, tc.want)
				}
				if err := os.Chmod(root, 0o700); err != nil {
					t.Fatal(err)
				}
				if _, err := r.Sync(); err != nil || len(client.metadata) != 1 {
					t.Fatalf("readable again: %d sent, %v", len(client.metadata), err)
				}
			})
		}
	}
}

func TestAMemoRefusedWhenItIsReadIsNamedWithoutItsFolder(t *testing.T) {
	if !testfixtures.Unprivileged(t) {
		return
	}
	root := t.TempDir()
	writeRecordings(t, root, "20260520 101010.m4a")
	if err := os.Chmod(filepath.Join(root, "20260520 101010.m4a"), 0); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"incremental", "full"} {
		r := newRunner(root, &fakeUploader{}, nil)
		r.Mode = mode
		_, err := r.Sync()
		if err == nil || !strings.Contains(err.Error(), "20260520 101010.m4a: permission denied") || strings.Contains(err.Error(), root) {
			t.Fatalf("%s: err = %v", mode, err)
		}
	}
}
