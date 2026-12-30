package agentsessions

import (
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// burstDeviceFile is the per-box marker Intelligence writes in each relayed
// burst devbox's session directory (intelligence-run-<boxID> for Claude/Codex/Pi,
// intelligence-run-<boxID>-<sessionID> for Argon) holding the originating
// devbox hostname so PDW attributes burst spend to the devbox instead of the
// collector host.
const (
	burstDeviceFile    = ".intelligence-device"
	maxBurstDeviceSize = 128
)

var (
	burstBoxDirRe     = regexp.MustCompile(`^intelligence-run-` + lowerUUIDPattern + `$`)
	burstDeviceNameRe = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
)

// burstDeviceForPath reads the originating devbox hostname for a transcript
// placed under <root>/intelligence-run-<boxID>/..., or "" when the transcript
// is not in a burst devbox directory, has no valid marker, or is behind a
// symlink.
func burstDeviceForPath(root, filePath string) string {
	root = strings.TrimSpace(root)
	if root == "" {
		return ""
	}
	root = filepath.Clean(common.ExpandUser(root))
	rel, err := filepath.Rel(root, filepath.Clean(filePath))
	if err != nil {
		return ""
	}
	first, _, ok := strings.Cut(filepath.ToSlash(rel), "/")
	if !ok || !burstBoxDirRe.MatchString(first) {
		return ""
	}
	rootFD, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return ""
	}
	defer func() { _ = unix.Close(rootFD) }()
	return readBurstDeviceAt(rootFD, first, false)
}

// readArgonBurstDeviceAt reads burstDeviceFile inside Argon run export dir
// name under rootFD without following symlinks, enforcing the same private-file
// check as the Argon transcript itself.
func readArgonBurstDeviceAt(rootFD int, name string) string {
	return readBurstDeviceAt(rootFD, name, true)
}

func readBurstDeviceAt(rootFD int, dirName string, requirePriv bool) string {
	dirFD, err := openDirNoFollow(rootFD, dirName)
	if err != nil {
		return ""
	}
	defer func() { _ = unix.Close(dirFD) }()
	if requirePriv {
		if err := requirePrivate(dirFD, true); err != nil {
			return ""
		}
	}
	fd, err := openatNoFollow(dirFD, burstDeviceFile, unix.O_RDONLY|unix.O_NONBLOCK)
	if err != nil {
		return ""
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return ""
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG || st.Size <= 0 || st.Size > maxBurstDeviceSize {
		_ = unix.Close(fd)
		return ""
	}
	if requirePriv {
		if err := requirePrivate(fd, false); err != nil {
			_ = unix.Close(fd)
			return ""
		}
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		_ = unix.Close(fd)
		return ""
	}
	f := os.NewFile(uintptr(fd), burstDeviceFile)
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxBurstDeviceSize+1))
	if err != nil || len(raw) > maxBurstDeviceSize {
		return ""
	}
	name := strings.TrimSpace(string(raw))
	if !burstDeviceNameRe.MatchString(name) {
		return ""
	}
	return name
}
