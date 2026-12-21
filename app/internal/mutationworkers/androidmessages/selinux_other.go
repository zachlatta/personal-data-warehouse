//go:build !linux

package androidmessages

func matchOwnership(_, _ string) error {
	return nil
}

func copyFileSecurityContext(_, _ string) error {
	return nil
}
