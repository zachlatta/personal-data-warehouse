//go:build linux

package browsertest

import (
	"os/exec"
	"syscall"
)

func setChildProcessAttrs(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Pdeathsig: syscall.SIGTERM,
	}
}
