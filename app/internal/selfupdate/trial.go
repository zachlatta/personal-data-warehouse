package selfupdate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
	"unicode"
)

// TrialTimeout bounds the one run a new binary gets before it is installed.
// `pdw version` answers in milliseconds; the margin is for a slow e-reader, a
// phone on a cold cache, or macOS scanning a program it has not seen. A
// variable so tests need not wait it out.
var TrialTimeout = 20 * time.Second

// trialWaitDelay is how long, after the trial exits or is killed, to wait for
// something it started to let go of its output.
const trialWaitDelay = 2 * time.Second

// startTrial is a variable so tests can play a place that refuses to run files.
var startTrial = (*exec.Cmd).Start

// RefusedError means the download arrived but must not be installed: it is
// damaged, or it does not work on this machine. Downloading the same release
// again will most likely end the same way, unlike a network failure.
type RefusedError struct {
	Version string
	Reason  string
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("refused release %s: %s", e.Version, e.Reason)
}

// tryBinary runs `path version` once and returns nil when it exits 0 and the
// first line it prints is version.
//
// The run cannot start an update, and has no settings to touch: `version` is
// answered before pdw reads its config, its stamp or the network, and the
// environment holds no home, URL or token, only the switch that turns the
// background update off. It gets its own process group, so that a run that
// hangs is killed with everything it started.
//
// An error matching fs.ErrPermission means the system refused to run the file
// at all, which may say more about the place than about the release.
func tryBinary(path, version string) error {
	var err error
	// Another process forked while the file was still open for writing can hold
	// it "text file busy" for a moment.
	for range 20 {
		if err = tryBinaryOnce(path, version); !errors.Is(err, syscall.ETXTBSY) {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
	return err
}

func tryBinaryOnce(path, version string) error {
	ctx, cancel := context.WithTimeout(context.Background(), TrialTimeout)
	defer cancel()
	var stdout, stderr headBuffer
	cmd := exec.CommandContext(ctx, path, "version")
	cmd.Env = []string{"PDW_NO_AUTO_UPDATE=1"}
	cmd.Dir = "/"
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return killGroup(cmd.Process) }
	cmd.WaitDelay = trialWaitDelay

	if err := startTrial(cmd); err != nil {
		// Without the path: it is a temp file's, gone by the time this is read.
		var pathErr *fs.PathError
		if errors.As(err, &pathErr) {
			err = pathErr.Err
		}
		return fmt.Errorf("the new binary could not be started: %w", err)
	}
	err := cmd.Wait()
	var exit *exec.ExitError
	switch {
	case err != nil && ctx.Err() != nil:
		return fmt.Errorf("the new binary did not finish within %s", TrialTimeout)
	case errors.Is(err, exec.ErrWaitDelay):
		_ = killGroup(cmd.Process)
		return errors.New("the new binary exited but left something it started still running")
	case errors.As(err, &exit):
		how := fmt.Sprintf("exited with status %d", exit.ExitCode())
		if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			how = "was killed by signal: " + status.Signal().String()
		}
		if line := stderr.firstLine(); line != "" {
			how += ": " + line
		}
		return errors.New("the new binary " + how)
	case err != nil:
		return fmt.Errorf("the new binary could not be tried: %w", err)
	}
	if got := stdout.firstLine(); got != version {
		return fmt.Errorf("the new binary reported version %q, not %q", got, version)
	}
	return nil
}

func killGroup(p *os.Process) error {
	if p == nil {
		return os.ErrProcessDone
	}
	if err := syscall.Kill(-p.Pid, syscall.SIGKILL); err != nil {
		return p.Kill()
	}
	return nil
}

// headBuffer keeps the start of what a trial prints and discards the rest, so
// a binary that prints without end cannot fill the updater's memory.
type headBuffer struct{ buf bytes.Buffer }

const headBufferBytes = 4096

func (h *headBuffer) Write(p []byte) (int, error) {
	if room := headBufferBytes - h.buf.Len(); room > 0 {
		h.buf.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

// firstLine is the first line, printable and short enough to report.
func (h *headBuffer) firstLine() string {
	line, _, _ := strings.Cut(strings.TrimSpace(h.buf.String()), "\n")
	line = strings.Map(func(r rune) rune {
		if r == unicode.ReplacementChar || !unicode.IsPrint(r) {
			return -1
		}
		return r
	}, line)
	if runes := []rune(line); len(runes) > 200 {
		line = string(runes[:200])
	}
	return strings.TrimSpace(line)
}
