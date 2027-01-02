package common

import (
	"fmt"
	"io"
	"os"
	"time"
)

// ExitRunDeadline is the exit status of a run killed by its deadline
// (timeout(1)'s convention), so the heartbeat reads it as a failed run.
const ExitRunDeadline = 124

// StartRunDeadline exits the process when a run outlives seconds. On
// 2026-10-14 a run hung at "Scanning" for 10.9 hours, and launchd never
// starts a job that is still running, so every memo waited behind it. A
// hung syscall cannot be cancelled from Go, so the deadline exits rather
// than cancels; the lock is an flock and dies with the process. Zero is
// off. The returned func disarms it.
func StartRunDeadline(command string, seconds int, stderr io.Writer) func() {
	return startRunDeadline(command, time.Duration(seconds)*time.Second, stderr, os.Exit)
}

func startRunDeadline(command string, limit time.Duration, stderr io.Writer, exit func(int)) func() {
	if limit <= 0 {
		return func() {}
	}
	timer := time.AfterFunc(limit, func() {
		fmt.Fprintf(stderr, "%s: run exceeded its %s deadline; exiting so the next run can start\n", command, limit)
		exit(ExitRunDeadline)
	})
	return func() { timer.Stop() }
}
