package androidnotifications

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// fakeLogcat is logcat over a file: it prints the lines from the -T cursor on
// (the line at the cursor again, as the phone's does) and then waits for more,
// as logcat does, until it is killed. It ends in a line cut short.
const fakeLogcat = `#!/bin/sh
from=0
while [ $# -gt 0 ]; do
  [ "$1" = -T ] && from=$2
  shift
done
awk -v from="$from" '$1 >= from' "$FAKE_EVENTS_LOG"
printf '%s' '1795800099.000  1000  1408  1408 I notification_alert: [0|com.exam'
exec sleep 60
`

func TestTheTailExitsWhenItsBinaryIsReplacedAndTheNextOneMissesNothing(t *testing.T) {
	root := t.TempDir()
	logcat := filepath.Join(root, "logcat")
	log := filepath.Join(root, "events.log")
	binary := filepath.Join(root, "pdw")
	spool := filepath.Join(root, "spool")
	write := func(path, content string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
	}
	line := func(second, payload string) string {
		return "17958000" + second + "  1000  1408  1408 I " + payload
	}
	first := []string{
		line("01.000", "notification_alert: [0|com.example.chat|7|null|10123,1,0,0,0,0,1,201]"),
		line("02.000", "notification_visibility: [0|com.example.chat|7|null|10123,1,10,10,0,2]"),
		// Two lines in the cursor's own millisecond: both must survive.
		line("03.000", "screen_toggled: 1"),
		line("03.000", "notification_clicked: [0|com.example.chat|7|null|10123,5,4,3,1,4]"),
	}
	during := []string{
		line("03.000", "notification_panel_revealed: 3"),
		line("04.000", "notification_alert: [0|com.example.mail|8|null|10124,0,1,0,0,0,1,201]"),
	}
	write(logcat, fakeLogcat, 0o700)
	write(log, strings.Join(first, "\n")+"\n", 0o600)
	write(binary, "old", 0o700)
	t.Setenv("FAKE_EVENTS_LOG", log)

	previousFiles, previousInterval := executableFiles, binaryCheckInterval
	t.Cleanup(func() { executableFiles, binaryCheckInterval = previousFiles, previousInterval })
	binaryCheckInterval = 10 * time.Millisecond
	watchBinary := func() {
		running, err := os.Stat(binary)
		if err != nil {
			t.Fatal(err)
		}
		executableFiles = func() (os.FileInfo, string, error) { return running, binary, nil }
	}
	replaceBinary := func() {
		// As pdw's self-update does: a new file renamed over the old one.
		write(binary+".new", "new", 0o700)
		if err := os.Rename(binary+".new", binary); err != nil {
			t.Fatal(err)
		}
	}
	run := func(wantSpooled int) string {
		t.Helper()
		watchBinary()
		var stdout, stderr bytes.Buffer
		code := make(chan int, 1)
		go func() {
			code <- RunTail([]string{"--spool-dir", spool, "--logcat", logcat}, &stdout, &stderr)
		}()
		deadline := time.Now().Add(20 * time.Second)
		for {
			names, err := spoolFiles(spool)
			if err != nil {
				t.Fatal(err)
			}
			if len(names) >= wantSpooled {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("spooled %d, want %d", len(names), wantSpooled)
			}
			time.Sleep(5 * time.Millisecond)
		}
		select {
		case got := <-code:
			t.Fatalf("the tail ended (%d) while its binary was still in place: %s", got, stderr.String())
		case <-time.After(50 * time.Millisecond):
		}
		replaceBinary()
		select {
		case got := <-code:
			if got != 0 {
				t.Fatalf("exit = %d: %s", got, stderr.String())
			}
		case <-time.After(20 * time.Second):
			t.Fatal("the tail kept running after its binary was replaced")
		}
		return stdout.String()
	}

	if out := run(len(first)); !strings.Contains(out, "replaced") {
		t.Fatalf("the log does not say why it exited: %s", out)
	}
	// Lines logged while no tail runs stay in Android's buffer.
	write(log, strings.Join(append(append([]string{}, first...), during...), "\n")+"\n", 0o600)
	run(len(first) + len(during))

	want := append(append([]string{}, first...), during...)
	sort.Strings(want)
	if got := spooledLines(t, spool); !reflect.DeepEqual(got, want) {
		t.Fatalf("spooled once each:\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestABinaryThatIsMissingForAMomentIsNotReplaced(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pdw")
	if err := os.WriteFile(path, []byte("x"), 0o700); err != nil {
		t.Fatal(err)
	}
	running, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if binaryReplaced(running, path) {
		t.Fatal("the same file reads as replaced")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if binaryReplaced(running, path) {
		t.Fatal("a missing file reads as replaced: nothing could be started in its place")
	}
}
