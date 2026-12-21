//go:build linux

package androidmessages

import (
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// matchOwnership matches dstFile's UID and GID to srcDir so Google Messages'
// app UID can open staged files in its own cache directory. When running
// unprivileged (e.g., unit tests), EPERM is ignored.
func matchOwnership(srcDir, dstFile string) error {
	info, err := os.Stat(srcDir)
	if err != nil {
		return err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	if err := os.Chown(dstFile, int(st.Uid), int(st.Gid)); err != nil {
		if os.Geteuid() != 0 && errors.Is(err, syscall.EPERM) {
			return nil
		}
		return err
	}
	return nil
}

// copyFileSecurityContext copies the SELinux label (security.selinux) from
// srcDir onto dstFile so Messages' SELinux domain can read the file through
// MediaScratchFileProvider. Non-SELinux filesystems (ENODATA/ENOTSUP/ENOSYS)
// are a no-op.
func copyFileSecurityContext(srcDir, dstFile string) error {
	const attr = "security.selinux"
	size, err := unix.Lgetxattr(srcDir, attr, nil)
	if err != nil {
		if errors.Is(err, unix.ENODATA) || errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
			return nil
		}
		return err
	}
	if size <= 0 {
		return nil
	}
	buf := make([]byte, size)
	n, err := unix.Lgetxattr(srcDir, attr, buf)
	if err != nil {
		return err
	}
	if err := unix.Lsetxattr(dstFile, attr, buf[:n], 0); err != nil {
		if os.Geteuid() != 0 && errors.Is(err, unix.EPERM) {
			return nil
		}
		return err
	}
	return nil
}
