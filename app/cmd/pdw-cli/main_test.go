package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// realPS is the machine's own ps, for the one test that reads a real process.
var realPS string

// Every simulated command resolves its trace id by running ps once per
// ancestor of this process, and a real ps reads the whole process table: on a
// machine with thousands of processes that was most of this package's time.
// The tests get a ps that names an agent as the direct parent.
func TestMain(m *testing.M) { os.Exit(runWithFakePS(m)) }

func runWithFakePS(m *testing.M) int {
	realPS, _ = exec.LookPath("ps")
	dir, err := os.MkdirTemp("", "pdw-cli-ps")
	if err == nil {
		defer os.RemoveAll(dir)
		script := "#!/bin/sh\necho '1 Thu Jan 1 00:00:00 2026 test-agent'\n"
		err = os.WriteFile(filepath.Join(dir, "ps"), []byte(script), 0o755)
	}
	if err == nil {
		err = os.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "pdw-cli tests: no fake ps:", err)
		return 1
	}
	return m.Run()
}
