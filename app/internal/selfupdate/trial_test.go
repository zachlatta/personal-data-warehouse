package selfupdate

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const oldScript = "#!/bin/sh\necho v0.0.1-test\n"

func newScript(version string) []byte { return []byte("#!/bin/sh\necho " + version + "\n") }

func seedTarget(t *testing.T, contents string) (string, os.FileInfo) {
	t.Helper()
	target := filepath.Join(t.TempDir(), "pdw")
	if err := os.WriteFile(target, []byte(contents), 0o755); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	return target, info
}

// denyRunning plays a system that refuses to run files with these names.
func denyRunning(t *testing.T, denied func(name string) bool) {
	t.Helper()
	prev := startTrial
	startTrial = func(cmd *exec.Cmd) error {
		if denied(filepath.Base(cmd.Path)) {
			return &fs.PathError{Op: "fork/exec", Path: cmd.Path, Err: syscall.EACCES}
		}
		return prev(cmd)
	}
	t.Cleanup(func() { startTrial = prev })
}

func onlyFile(t *testing.T, target, want string) os.FileInfo {
	t.Helper()
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("installed file = %q, want %q", got, want)
	}
	entries, err := os.ReadDir(filepath.Dir(target))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("leftover files: %v", entries)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

func isTemp(name string) bool { return strings.HasPrefix(name, ".pdw-cli.update.") }

// A rule against running the temp file's name must not keep a device on its
// old version: the new binary is tried under the real name instead.
func TestAPlaceThatRunsOnlyTheRealNameStillUpdates(t *testing.T) {
	denyRunning(t, isTemp)
	target, _ := seedTarget(t, oldScript)
	warning, err := ApplyUpdate(target, newScript("v1.0.0-test"), "pdw-cli/v1.0.0-test")
	if err != nil || warning != "" {
		t.Fatalf("warning = %q, err = %v", warning, err)
	}
	onlyFile(t, target, string(newScript("v1.0.0-test")))
}

func TestABadReleaseTriedUnderTheRealNameIsTakenBackOut(t *testing.T) {
	denyRunning(t, isTemp)
	target, before := seedTarget(t, oldScript)
	_, err := ApplyUpdate(target, newScript("v0.9.0-test"), "pdw-cli/v1.0.0-test")
	var refused *RefusedError
	if !errors.As(err, &refused) || refused.Version != "v1.0.0-test" || !strings.Contains(refused.Reason, "v0.9.0-test") {
		t.Fatalf("err = %v", err)
	}
	if after := onlyFile(t, target, oldScript); !os.SameFile(before, after) {
		t.Fatal("the old file must come back itself, not a copy")
	}
}

// Some filesystems have no hard links. Refusing there would refuse every
// release to come as well, so the old binary is kept aside as a copy.
func TestWithoutHardLinksTheOldBinaryIsKeptAsideAsACopy(t *testing.T) {
	prev := linkFile
	linkFile = func(from, to string) error {
		return &os.LinkError{Op: "link", Old: from, New: to, Err: syscall.EPERM}
	}
	t.Cleanup(func() { linkFile = prev })
	denyRunning(t, isTemp)

	t.Run("a good release installs", func(t *testing.T) {
		target, _ := seedTarget(t, oldScript)
		warning, err := ApplyUpdate(target, newScript("v1.0.0-test"), "pdw-cli/v1.0.0-test")
		if err != nil || warning != "" {
			t.Fatalf("warning = %q, err = %v", warning, err)
		}
		onlyFile(t, target, string(newScript("v1.0.0-test")))
	})
	t.Run("a bad release is taken back out", func(t *testing.T) {
		target, _ := seedTarget(t, oldScript)
		if err := os.Chmod(target, 0o710); err != nil {
			t.Fatal(err)
		}
		_, err := ApplyUpdate(target, []byte("#!/bin/sh\nexit 9\n"), "pdw-cli/v1.0.0-test")
		var refused *RefusedError
		if !errors.As(err, &refused) || !strings.Contains(refused.Reason, "exited with status 9") {
			t.Fatalf("err = %v", err)
		}
		if after := onlyFile(t, target, oldScript); after.Mode() != 0o710 {
			t.Fatalf("mode = %v, want the old file's", after.Mode())
		}
	})
}

// On a noexec mount the installed binary does not run either, so there is
// nothing to protect and refusing would pin the file to its version forever.
func TestAPlaceThatRunsNothingInstallsAndSaysItWasNotTried(t *testing.T) {
	denyRunning(t, func(string) bool { return true })
	for _, name := range []string{"over an old binary", "with nothing there"} {
		t.Run(name, func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "pdw")
			if name == "over an old binary" {
				target, _ = seedTarget(t, oldScript)
			}
			warning, err := ApplyUpdate(target, newScript("v1.0.0-test"), "v1.0.0-test")
			if err != nil || !strings.Contains(warning, "without trying it") {
				t.Fatalf("warning = %q, err = %v", warning, err)
			}
			onlyFile(t, target, string(newScript("v1.0.0-test")))
		})
	}
}

// Killing only the new binary would leave what it started running for good.
func TestAHangingTrialIsKilledWithItsChildren(t *testing.T) {
	prev := TrialTimeout
	TrialTimeout = 250 * time.Millisecond
	t.Cleanup(func() { TrialTimeout = prev })
	pidFile := filepath.Join(t.TempDir(), "pid")
	// A busy machine can take longer than the trial to start the child, so the
	// kill waits until there is one to take along.
	start := startTrial
	startTrial = func(cmd *exec.Cmd) error {
		kill := cmd.Cancel
		cmd.Cancel = func() error {
			for limit := time.Now().Add(20 * time.Second); time.Now().Before(limit); time.Sleep(5 * time.Millisecond) {
				if pid, _ := os.ReadFile(pidFile); strings.HasSuffix(string(pid), "\n") {
					break
				}
			}
			return kill()
		}
		return start(cmd)
	}
	t.Cleanup(func() { startTrial = start })
	target, before := seedTarget(t, oldScript)
	script := "#!/bin/sh\nsleep 600 &\necho $! > " + pidFile + "\nwait\n"
	started := time.Now()
	_, err := ApplyUpdate(target, []byte(script), "v1.0.0-test")
	if err == nil || !strings.Contains(err.Error(), "did not finish within 250ms") {
		t.Fatalf("err = %v", err)
	}
	if took := time.Since(started); took > 30*time.Second {
		t.Fatalf("took %s", took)
	}
	if after := onlyFile(t, target, oldScript); !os.SameFile(before, after) {
		t.Fatal("the old file was replaced")
	}
	pid, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for exec.Command("sh", "-c", "kill -0 "+strings.TrimSpace(string(pid))+" 2>/dev/null").Run() == nil {
		if time.Now().After(deadline) {
			t.Fatalf("child %s outlived the trial", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestATrialThatPrintsWithoutEndIsBounded(t *testing.T) {
	prev := TrialTimeout
	TrialTimeout = 250 * time.Millisecond
	t.Cleanup(func() { TrialTimeout = prev })
	target, _ := seedTarget(t, oldScript)
	if _, err := ApplyUpdate(target, []byte("#!/bin/sh\nwhile :; do echo v1.0.0-test; done\n"), "v1.0.0-test"); err == nil {
		t.Fatal("a binary that never exits must be refused")
	}
	var h headBuffer
	for range 10 {
		if n, err := h.Write(make([]byte, 4096)); n != 4096 || err != nil {
			t.Fatalf("Write = %d, %v", n, err)
		}
	}
	if h.buf.Len() != headBufferBytes {
		t.Fatalf("kept %d bytes", h.buf.Len())
	}
}

func TestReportedOutputIsPrintableAndShort(t *testing.T) {
	t.Parallel()
	var h headBuffer
	_, _ = h.Write([]byte("\n\x1b[31mpanic:\x00 bad\xff thing " + strings.Repeat("é", 300) + "\nsecond line"))
	got := h.firstLine()
	if strings.ContainsAny(got, "\x00\x1b\n") || !strings.HasPrefix(got, "[31mpanic: bad thing é") || len([]rune(got)) != 200 {
		t.Fatalf("firstLine = %q", got)
	}
}
