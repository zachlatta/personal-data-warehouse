//go:build !darwin

package macscreenshots

import (
	"os"
	"time"
)

func birthTime(os.FileInfo) time.Time { return time.Time{} }

func isScreenCapture(string) (bool, error) { return false, nil }

func saveLocation() (string, error) { return "", nil }
