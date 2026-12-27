package agentsessions

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/testfixtures"
)

const (
	goodSession = "11111111-aaaa-4bbb-8ccc-dddddddddddd"
	badSession  = "22222222-aaaa-4bbb-8ccc-dddddddddddd"
	exportLine  = `{"n":"0","created_at":"2026-05-20T11:00:00Z"}` + "\n"
)

// observeExports is one uploader window over root: what it observed for Argon
// (nil for nothing) and the sessions it sent.
func observeExports(t *testing.T, root string) (*ingestclient.SourceObservation, []string) {
	t.Helper()
	uploads := &fakeUploads{}
	runner := exportRunner(root, uploads, nil)
	var observed []ingestclient.SourceObservation
	runner.Observe = func(o ingestclient.SourceObservation) (map[string]any, error) {
		observed = append(observed, o)
		return nil, nil
	}
	if _, err := runner.Sync(); err != nil {
		t.Fatal(err)
	}
	if len(observed) > 1 || (len(observed) == 1 && observed[0].Pipeline != ArgonTool) {
		t.Fatalf("observed = %+v", observed)
	}
	sent := shippedSteps(uploads, 0)
	if len(observed) == 0 {
		return nil, sent
	}
	return &observed[0], sent
}

type refusedExport struct {
	refuse   func(t *testing.T, root, bad string) string // returns the root to read, "" for the same
	repair   func(t *testing.T, root, bad string)
	want     string
	siblings bool // the good export can still be read
}

func checkRefusedExports(t *testing.T, cases map[string]refusedExport) {
	t.Helper()
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			root := exportRoot(t)
			good := runDir(testRunA, goodSession)
			writeExport(t, root, good, exportLine)
			bad := writeExport(t, root, runDir(testRunB, badSession), exportLine)
			readFrom := tc.refuse(t, root, bad)
			if readFrom == "" {
				readFrom = root
			}
			observed, sent := observeExports(t, readFrom)
			if observed == nil || !strings.Contains(observed.ReadError, tc.want) {
				t.Fatalf("observed = %+v, want a read error with %q", observed, tc.want)
			}
			for _, private := range []string{filepath.Dir(filepath.Dir(root)), "antigravity-sessions", ".intelligence", testRunA, testRunB, badSession, "intelligence-run"} {
				if strings.Contains(observed.ReadError, private) {
					t.Fatalf("read error %q names %q", observed.ReadError, private)
				}
			}
			wantSent := ""
			if tc.siblings {
				wantSent = good + "#0"
			}
			if got := strings.Join(sent, ","); got != wantSent {
				t.Fatalf("sent = %q, want %q", got, wantSent)
			}
			if tc.siblings && observed.NewestID != good {
				t.Fatalf("newest = %q, want the readable sibling", observed.NewestID)
			}
			tc.repair(t, root, bad)
			observed, sent = observeExports(t, root)
			if observed == nil || observed.ReadError != "" || len(sent) != 2 {
				t.Fatalf("after the repair: observed = %+v, sent = %v", observed, sent)
			}
		})
	}
}

func chmod(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// What the uploader itself refuses, for root as for anyone: no file mode has
// to stop it, so this half needs no particular user.
func TestAnArgonRunExportTheUploaderRefusesIsReported(t *testing.T) {
	aliased := func(root string) string { return filepath.Join(filepath.Dir(root), "alias") }
	nothing := func(*testing.T, string, string) {}
	checkRefusedExports(t, map[string]refusedExport{
		"a root others can enter": {
			refuse: func(t *testing.T, root, _ string) string { chmod(t, root, 0o755); return "" },
			repair: func(t *testing.T, root, _ string) { chmod(t, root, 0o700) },
			want:   "the Argon run export root: mode 755 is open to others",
		},
		// Linux says ENOTDIR here and macOS ELOOP: neither may pass for absent.
		"a root behind a symlink": {
			refuse: func(t *testing.T, root, _ string) string {
				if err := os.Symlink(root, aliased(root)); err != nil {
					t.Fatal(err)
				}
				return aliased(root)
			},
			repair: nothing, want: "the Argon run export root: a symlink",
		},
		"a relative root": {
			refuse: func(*testing.T, string, string) string { return "relative/root" },
			repair: nothing, want: "the Argon run export root: not an absolute path",
		},
		"a listing that fails": {
			refuse: func(t *testing.T, _, _ string) string {
				original := readDirNames
				t.Cleanup(func() { readDirNames = original })
				readDirNames = func(f *os.File, _ int) ([]string, error) {
					return []string{runDir(testRunA, goodSession)}, &os.PathError{Op: "readdirent", Path: f.Name(), Err: errors.New("input/output error")}
				}
				return ""
			},
			repair:   func(*testing.T, string, string) { readDirNames = (*os.File).Readdirnames },
			want:     "the list of Argon run exports: input/output error",
			siblings: true,
		},
		"a transcript with a second link": {
			refuse: func(t *testing.T, root, bad string) string {
				if err := os.Link(bad, filepath.Join(root, "alias")); err != nil {
					t.Fatal(err)
				}
				return ""
			},
			repair: func(t *testing.T, root, _ string) {
				if err := os.Remove(filepath.Join(root, "alias")); err != nil {
					t.Fatal(err)
				}
			},
			want: "1 Argon run export(s): not a regular file with one link", siblings: true,
		},
		"a transcript behind a symlink": {
			refuse: func(t *testing.T, _, bad string) string {
				if err := os.Rename(bad, bad+".moved"); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(bad+".moved", bad); err != nil {
					t.Fatal(err)
				}
				return ""
			},
			repair: func(t *testing.T, _, bad string) {
				if err := os.Rename(bad+".moved", bad); err != nil {
					t.Fatal(err)
				}
			},
			want: "1 Argon run export(s): a symlink", siblings: true,
		},
	})
}

// What the system refuses.
func TestAnArgonRunExportTheSystemRefusesIsReported(t *testing.T) {
	if !testfixtures.Unprivileged(t) {
		return
	}
	set := func(path func(root, bad string) string, refused, restored os.FileMode, want string, siblings bool) refusedExport {
		return refusedExport{
			refuse: func(t *testing.T, root, bad string) string {
				chmod(t, path(root, bad), refused)
				t.Cleanup(func() { _ = os.Chmod(path(root, bad), restored) })
				return ""
			},
			repair:   func(t *testing.T, root, bad string) { chmod(t, path(root, bad), restored) },
			want:     want,
			siblings: siblings,
		}
	}
	checkRefusedExports(t, map[string]refusedExport{
		"root":           set(func(root, _ string) string { return root }, 0, 0o700, "the Argon run export root: permission denied", false),
		"parent of root": set(func(root, _ string) string { return filepath.Dir(root) }, 0, 0o700, "the Argon run export root: permission denied", false),
		"session folder": set(func(root, _ string) string { return filepath.Join(root, runDir(testRunB, badSession)) }, 0, 0o700, "1 Argon run export(s): permission denied", true),
		"transcript":     set(func(_, bad string) string { return bad }, 0, 0o600, "1 Argon run export(s): permission denied", true),
	})
}

// An empty root is not a failed read, and says so, so that a refusal that ended
// with the exports gone does not stand for ever.
func TestAnEmptyArgonRunExportRootIsNotAFailedRead(t *testing.T) {
	root := exportRoot(t)
	for _, name := range []string{"empty", "a session with no transcript yet"} {
		t.Run(name, func(t *testing.T) {
			if name != "empty" {
				if err := os.MkdirAll(filepath.Join(root, runDir(testRunA, goodSession), ".system_generated", "logs"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			observed, sent := observeExports(t, root)
			if observed == nil || observed.ReadError != "" || observed.NewestAt != "" || len(sent) != 0 {
				t.Fatalf("observed = %+v, sent = %v", observed, sent)
			}
		})
	}
}

// Every host looks for the root and most have none: no warning, no failed read,
// and no claim that the host has an Argon to watch. That holds for a home behind
// a symlink too, which is refused only once there is a root in it.
func TestAMissingArgonRunExportRootIsSilent(t *testing.T) {
	root := exportRoot(t)
	home := filepath.Dir(filepath.Dir(root))
	linked := filepath.Join(t.TempDir(), "home")
	if err := os.Symlink(home, linked); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{
		"no root":                        filepath.Join(home, ".intelligence", "missing"),
		"no parent":                      filepath.Join(home, "missing", "antigravity-sessions"),
		"no root in a home behind links": filepath.Join(linked, "missing", "antigravity-sessions"),
		"Argon is off":                   "",
	} {
		t.Run(name, func(t *testing.T) {
			if observed, sent := observeExports(t, path); observed != nil || len(sent) != 0 {
				t.Fatalf("observed = %+v, sent = %v", observed, sent)
			}
			runner := exportRunner(path, &fakeUploads{}, nil)
			if _, err := runner.Sync(); err != nil {
				t.Fatal(err)
			}
			if w := runner.Logger.(*common.RecordingLogger).Warnings; len(w) != 0 {
				t.Fatalf("warnings = %v", w)
			}
		})
	}
	observed, _ := observeExports(t, filepath.Join(linked, ".intelligence", "antigravity-sessions"))
	if observed == nil || !strings.Contains(observed.ReadError, "the Argon run export root: a symlink") {
		t.Fatalf("a root that exists behind a symlink must still be refused: %+v", observed)
	}
}

// An export refused between discovery and the read says so without its path.
func TestAnArgonRunExportSwappedAfterDiscoveryIsReportedWithoutItsPath(t *testing.T) {
	root := exportRoot(t)
	path := writeExport(t, root, runDir(testRunA, goodSession), exportLine)
	files := Discover(Dirs{ArgonRunExports: root})
	chmod(t, path, 0o644)
	missed := unread{}
	newestDeviceEvents(files, missed)
	if err := missed[ArgonTool]; err == nil || err.Error() != "1 Argon run export(s): mode 644 is open to others" {
		t.Fatalf("missed = %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	missed = unread{}
	newestDeviceEvents(files, missed)
	if err := missed[ArgonTool]; err != nil {
		t.Fatalf("an export that is gone was missed: %v", err)
	}
}
