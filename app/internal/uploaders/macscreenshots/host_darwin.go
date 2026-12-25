package macscreenshots

import (
	"errors"
	"os"
	"os/exec"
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
// a rename. Only a file without the mark is not one; a refusal is an error.
func isScreenCapture(path string) (bool, error) {
	size, err := unix.Getxattr(path, "com.apple.metadata:kMDItemIsScreenCapture", nil)
	if errors.Is(err, unix.ENOATTR) || errors.Is(err, unix.ENODATA) {
		return false, nil
	}
	return size > 0, err
}

// saveLocation is the folder macOS is set to save screenshots in, "" when it
// uses the Desktop.
func saveLocation() (string, error) {
	return parseSaveLocation(exec.Command("/usr/bin/defaults", "read", "com.apple.screencapture", "location").Output())
}
