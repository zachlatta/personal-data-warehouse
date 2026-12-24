package macscreenshots

import (
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func birthTime(info os.FileInfo) time.Time {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return time.Time{}
	}
	return time.Unix(stat.Birthtimespec.Sec, stat.Birthtimespec.Nsec)
}

// isScreenCapture reports the mark macOS leaves on a screenshot, which survives
// a rename.
func isScreenCapture(path string) bool {
	size, err := unix.Getxattr(path, "com.apple.metadata:kMDItemIsScreenCapture", nil)
	return err == nil && size > 0
}

// saveLocation is the folder macOS is set to save screenshots in, "" when it
// uses the Desktop.
func saveLocation() string {
	out, err := exec.Command("/usr/bin/defaults", "read", "com.apple.screencapture", "location").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}
