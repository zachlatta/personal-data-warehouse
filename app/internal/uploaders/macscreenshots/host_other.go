//go:build !darwin

package macscreenshots

import (
	"os"
	"time"
)

func birthTime(os.FileInfo) time.Time { return time.Time{} }

func isScreenCapture(string) bool { return false }

func saveLocation() string { return "" }
