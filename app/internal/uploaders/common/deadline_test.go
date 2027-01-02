package common

import (
	"bytes"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// 2026-10-14: one run hung at "Scanning" for 10.9 hours, and launchd never
// starts a job that is still running, so two memos waited ~13 hours. The
// deadline turns that into one missed cycle and a failed run.
func TestTheRunDeadlineExitsAHungRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out bytes.Buffer
		exited := make(chan int, 1)
		stop := startRunDeadline("pdw ingest example", 20*time.Millisecond, &out, func(code int) { exited <- code })
		defer stop()
		select {
		case code := <-exited:
			if code != ExitRunDeadline {
				t.Fatalf("exit code = %d", code)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the deadline never fired")
		}
		if !strings.HasPrefix(out.String(), "pdw ingest example: run exceeded its 20ms deadline") {
			t.Fatalf("message = %q", out.String())
		}
	})
}

func TestAStoppedRunDeadlineNeverFires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exited := make(chan int, 1)
		stop := startRunDeadline("pdw ingest example", 20*time.Millisecond, &bytes.Buffer{}, func(code int) { exited <- code })
		stop()
		select {
		case code := <-exited:
			t.Fatalf("a finished run was killed with %d", code)
		case <-time.After(100 * time.Millisecond):
		}
		if stop := startRunDeadline("pdw ingest example", 0, &bytes.Buffer{}, func(int) { t.Fatal("a zero deadline is off") }); stop == nil {
			t.Fatal("stop must be callable")
		}
	})
}
