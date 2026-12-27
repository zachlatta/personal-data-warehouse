package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/selfupdate"
)

// releaseScript is a stand-in release binary: a script that answers `version`
// the way pdw does.
func releaseScript(version string) []byte {
	return []byte("#!/bin/sh\n[ \"$1\" = version ] && echo " + version + "\n")
}

// oldBinary is what the target holds before every update below.
var oldBinary = []byte("#!/bin/sh\necho v0.0.1-test\n")

func writeOldBinary(t *testing.T) string {
	t.Helper()
	target := filepath.Join(t.TempDir(), "pdw")
	if err := os.WriteFile(target, oldBinary, 0o755); err != nil {
		t.Fatal(err)
	}
	return target
}

// assertUntouched checks that a refusal left the old file, the same inode with
// the same bytes and mode, and nothing beside it.
func assertUntouched(t *testing.T, target string, before os.FileInfo) {
	t.Helper()
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, oldBinary) {
		t.Fatalf("the old binary changed: %q", got)
	}
	after, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || before.Mode() != after.Mode() || !before.ModTime().Equal(after.ModTime()) {
		t.Fatalf("the old file was replaced or altered: %v -> %v", before, after)
	}
	entries, err := os.ReadDir(filepath.Dir(target))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("leftover files: %v", entries)
	}
}

func shortTrial(t *testing.T, d time.Duration) {
	t.Helper()
	prev := selfupdate.TrialTimeout
	selfupdate.TrialTimeout = d
	t.Cleanup(func() { selfupdate.TrialTimeout = prev })
}

// A release that cannot start here must never replace the binary that can:
// on a phone every uploader is that one binary, and once it cannot start
// nothing is left to update it again.
func TestUpdateRefusesAReleaseThatDoesNotStart(t *testing.T) {
	// An ELF file for a machine that does not exist.
	wrongMachine := append([]byte("\x7fELF\x02\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00\xfe\xfe\x01\x00\x00\x00"), make([]byte, 4096)...)
	cases := []struct {
		name, want string
		binary     []byte
	}{
		{"exits non-zero", "exited with status 3: cannot find the thing", []byte("#!/bin/sh\necho v1.0.0-test\necho cannot find the thing >&2\nexit 3\n")},
		{"crashes at start", "killed by signal", []byte("#!/bin/sh\nkill -SEGV $$\n")},
		{"hangs", "did not finish within", []byte("#!/bin/sh\necho v1.0.0-test\nsleep 600\n")},
		{"hangs in a child that holds its output", "still running", []byte("#!/bin/sh\necho v1.0.0-test\nsleep 600 &\n")},
		{"prints another version", `reported version "v0.9.0-test", not "v1.0.0-test"`, releaseScript("v0.9.0-test")},
		{"prints nothing", `reported version "", not "v1.0.0-test"`, []byte("#!/bin/sh\n")},
		{"built for another machine", "could not be started", wrongMachine},
		{"not a program", "could not be started", []byte("<html>not found</html>")},
	}
	runCase := func(t *testing.T, want string, binary []byte) {
		t.Helper()
		target := writeOldBinary(t)
		before, err := os.Stat(target)
		if err != nil {
			t.Fatal(err)
		}
		api := newReleaseStub(t, "v1.0.0-test", binary, "")
		var stdout, stderr bytes.Buffer
		started := time.Now()
		code := run([]string{"--base-url", api.URL, "update", "--target", target},
			strings.NewReader(""), &stdout, &stderr, func(string) string { return "" })
		if code != 1 {
			t.Errorf("exit = %d, want 1; stdout=%s", code, stdout.String())
		}
		if took := time.Since(started); took > 60*time.Second {
			t.Errorf("the trial held the updater for %s", took)
		}
		if !strings.Contains(stderr.String(), want) || !strings.Contains(stderr.String(), "v1.0.0-test") {
			t.Errorf("stderr = %q, want it to say %q and name the release", stderr.String(), want)
		}
		assertUntouched(t, target, before)
	}
	t.Run("standard timeout", func(t *testing.T) {
		shortTrial(t, 10*time.Second)
		for _, tc := range cases {
			if tc.name == "hangs" {
				continue
			}
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				runCase(t, tc.want, tc.binary)
			})
		}
	})
	for _, tc := range cases {
		if tc.name != "hangs" {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			shortTrial(t, 250*time.Millisecond)
			runCase(t, tc.want, tc.binary)
		})
	}
}

// The trial sees none of the caller's settings, so even a release whose
// `version` misbehaves has no token, config folder or stamp to reach.
func TestUpdateTrialGetsNoConfigTokenOrAutoUpdate(t *testing.T) {
	for _, name := range []string{"HOME", "XDG_CONFIG_HOME", "PDW_API_URL", "PDW_SECRET_TOKEN"} {
		t.Setenv(name, "/must/not/leak")
	}
	seen := filepath.Join(t.TempDir(), "env")
	target := writeOldBinary(t)
	api := newReleaseStub(t, "v1.0.0-test", []byte("#!/bin/sh\necho \"$*\" > "+seen+"\nexport >> "+seen+"\npwd >> "+seen+"\necho v1.0.0-test\n"), "")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--base-url", api.URL, "update", "--target", target},
		strings.NewReader(""), &stdout, &stderr, func(string) string { return "" }); code != 0 {
		t.Fatalf("exit = %d, stderr=%s", code, stderr.String())
	}
	got, err := os.ReadFile(seen)
	if err != nil {
		t.Fatalf("the new binary was never tried: %v", err)
	}
	if !strings.HasPrefix(string(got), "version\n") || !strings.Contains(string(got), "PDW_NO_AUTO_UPDATE") {
		t.Fatalf("trial = %s", got)
	}
	if strings.Contains(string(got), "/must/not/leak") {
		t.Fatalf("the trial inherited the caller's settings: %s", got)
	}
}

// Every installed updater compares the first line `pdw version` prints with
// the release tag. A release that prints anything else there is refused by
// every device, so this output is a contract, and so is doing nothing else.
func TestVersionPrintsExactlyTheVersionAndTouchesNothing(t *testing.T) {
	calls := withAutoUpdateStubs(t, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	version = "v1.0.0-test"
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		t.Errorf("pdw version called %s", r.URL.Path)
	}))
	t.Cleanup(srv.Close)
	home := t.TempDir()
	env := envMap(map[string]string{"HOME": home, "PDW_API_URL": srv.URL, "PDW_SECRET_TOKEN": cliTestToken})
	var stdout bytes.Buffer
	if code := run([]string{"version"}, strings.NewReader(""), &stdout, io.Discard, env); code != 0 {
		t.Fatalf("exit = %d", code)
	}
	if stdout.String() != "v1.0.0-test\n" {
		t.Fatalf("stdout = %q", stdout.String())
	}
	if entries, err := os.ReadDir(home); err != nil || len(entries) != 0 || *calls != 0 {
		t.Fatalf("pdw version wrote %v (err %v) or spawned %d updaters", entries, err, *calls)
	}
}

// The scripts above stand in for pdw; this is the real one, built the way the
// release workflow stamps it, installing itself through the real updater.
func TestUpdateInstallsARealBuild(t *testing.T) {
	t.Parallel()
	built := filepath.Join(t.TempDir(), "pdw-cli")
	build := exec.Command("go", "build", "-buildvcs=false", "-ldflags", "-s -w -X main.version=v1.0.0-test", "-o", built, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	binary, err := os.ReadFile(built)
	if err != nil {
		t.Fatal(err)
	}
	target := writeOldBinary(t)
	api := newReleaseStub(t, "v1.0.0-test", binary, "")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--base-url", api.URL, "update", "--target", target},
		strings.NewReader(""), &stdout, &stderr, func(string) string { return "" }); code != 0 {
		t.Fatalf("exit = %d, stderr=%s", code, stderr.String())
	}
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	// Byte for byte: on macOS the signature that Full Disk Access is granted
	// to is part of the file.
	if !bytes.Equal(got, binary) {
		t.Fatalf("installed %d bytes, want the %d released", len(got), len(binary))
	}
}
