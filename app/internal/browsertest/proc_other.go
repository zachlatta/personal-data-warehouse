//go:build !linux

package browsertest

import "os/exec"

func setChildProcessAttrs(*exec.Cmd) {}
