package pageheaders

import (
	"mime"
	"net/http"
	"strings"
)

// StoredFilePolicy is the CSP of every response that carries a stored file: a
// sandbox that allows nothing back, so no script and no origin. Images and
// Chrome's PDF viewer work inside it as they are; for audio and video see
// SetStoredFile.
const StoredFilePolicy = "sandbox"

// passiveTypes are the media types a browser shows without running anything in
// them. It is a closed list, not a pattern: image/svg+xml is a document with
// scripts, and a playlist loads other addresses. Every other type downloads.
var passiveTypes = map[string]bool{
	"image/avif":               true,
	"image/bmp":                true,
	"image/gif":                true,
	"image/heic":               true,
	"image/heif":               true,
	"image/jpeg":               true,
	"image/jpg":                true,
	"image/png":                true,
	"image/tiff":               true,
	"image/vnd.microsoft.icon": true,
	"image/webp":               true,
	"image/x-icon":             true,

	"audio/3gpp":      true,
	"audio/aac":       true,
	"audio/amr":       true,
	"audio/flac":      true,
	"audio/m4a":       true,
	"audio/mp3":       true,
	"audio/mp4":       true,
	"audio/mpeg":      true,
	"audio/ogg":       true,
	"audio/opus":      true,
	"audio/quicktime": true,
	"audio/wav":       true,
	"audio/webm":      true,
	"audio/x-aac":     true,
	"audio/x-aiff":    true,
	"audio/x-caf":     true,
	"audio/x-flac":    true,
	"audio/x-m4a":     true,
	"audio/x-wav":     true,

	"video/3gpp":       true,
	"video/3gpp2":      true,
	"video/mp4":        true,
	"video/mpeg":       true,
	"video/ogg":        true,
	"video/quicktime":  true,
	"video/webm":       true,
	"video/x-m4v":      true,
	"video/x-matroska": true,

	"application/pdf": true,
	"text/plain":      true,
}

// SetStoredFile writes the headers that make a browser treat a stored file, or
// one an agent gave, as a file and never as a page of the app: a passive type
// may be shown, anything else (an empty or malformed type included) downloads,
// and both are sandboxed. filename may be empty. Content-Type stays the
// caller's to set.
//
// Audio and video that may be shown also allow the origin "null". The player a
// browser opens them in fetches the file again from inside the sandbox, whose
// origin that is, and shows nothing without it. Cookies are not allowed along,
// so a page that lacks the signed link gains nothing by it.
//
// EnabledEnv does not turn any of this off: these are not pages.
func SetStoredFile(w http.ResponseWriter, contentType, filename string) {
	disposition := "attachment"
	if mediaType, _, err := mime.ParseMediaType(contentType); err == nil && passiveTypes[mediaType] {
		disposition = "inline"
		if strings.HasPrefix(mediaType, "audio/") || strings.HasPrefix(mediaType, "video/") {
			w.Header().Set("Access-Control-Allow-Origin", "null")
		}
	}
	if filename != "" {
		disposition = mime.FormatMediaType(disposition, map[string]string{"filename": filename})
	}
	h := w.Header()
	h.Set("Content-Disposition", disposition)
	h.Set("Content-Security-Policy", StoredFilePolicy)
	h.Set("X-Content-Type-Options", "nosniff")
}
