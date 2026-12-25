package pageheaders

import (
	"mime"
	"net/http/httptest"
	"testing"
)

func TestSetStoredFileShowsOnlyPassiveTypes(t *testing.T) {
	for contentType, want := range map[string]string{
		"image/png":                  "inline",
		"Image/PNG":                  "inline",
		" image/jpeg ":               "inline",
		"image/heic":                 "inline",
		"audio/mpeg":                 "inline",
		"audio/x-m4a":                "inline",
		"video/mp4; codecs=\"avc1\"": "inline",
		"video/quicktime":            "inline",
		"application/pdf":            "inline",
		"text/plain":                 "inline",
		"text/plain; charset=utf-8":  "inline",

		"text/html":                  "attachment",
		"TEXT/HTML; charset=utf-8":   "attachment",
		"image/svg+xml":              "attachment",
		"Image/SVG+XML":              "attachment",
		"image/unheard-of":           "attachment",
		"audio/unheard-of":           "attachment",
		"video/unheard-of":           "attachment",
		"application/xhtml+xml":      "attachment",
		"text/xml":                   "attachment",
		"application/xml":            "attachment",
		"application/atom+xml":       "attachment",
		"multipart/x-mixed-replace":  "attachment",
		"text/css":                   "attachment",
		"text/javascript":            "attachment",
		"application/json":           "attachment",
		"application/octet-stream":   "attachment",
		"":                           "attachment",
		"image":                      "attachment",
		"image/png, text/html":       "attachment",
		"image/png text/html":        "attachment",
		"text/plain; charset":        "attachment",
		"text/plain; a=b, text/html": "attachment",
		"not/a/valid;type===":        "attachment",
	} {
		for _, filename := range []string{"", "sample.bin"} {
			rec := httptest.NewRecorder()
			SetStoredFile(rec, contentType, filename)
			disposition, params, err := mime.ParseMediaType(rec.Header().Get("Content-Disposition"))
			if err != nil || disposition != want || params["filename"] != filename {
				t.Errorf("%q named %q: Content-Disposition %q (%v), want %s", contentType, filename, rec.Header().Get("Content-Disposition"), err, want)
			}
			if got := rec.Header().Get("Content-Security-Policy"); got != "sandbox" {
				t.Errorf("%q: Content-Security-Policy = %q", contentType, got)
			}
			if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Errorf("%q: X-Content-Type-Options = %q", contentType, got)
			}
		}
	}
}

func TestSetStoredFileKeepsAnyFilename(t *testing.T) {
	for _, filename := range []string{"plain.txt", `quoted "name".txt`, "naïve résumé.txt", "two\r\nlines.txt", "a;b=c.txt"} {
		rec := httptest.NewRecorder()
		SetStoredFile(rec, "text/plain", filename)
		_, params, err := mime.ParseMediaType(rec.Header().Get("Content-Disposition"))
		if err != nil || params["filename"] != filename {
			t.Errorf("%q became %q (%v)", filename, rec.Header().Get("Content-Disposition"), err)
		}
	}
}

// The page switch is for policies a page may trip over. Stored files are not pages.
func TestThePageSwitchLeavesStoredFileHeadersOn(t *testing.T) {
	t.Setenv(EnabledEnv, "0")
	rec := httptest.NewRecorder()
	SetStoredFile(rec, "text/html", "")
	if rec.Header().Get("Content-Security-Policy") != "sandbox" || rec.Header().Get("Content-Disposition") != "attachment" || rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("headers = %v", rec.Header())
	}
}

// Opened on its own, audio or video is fetched a second time by the browser's
// player, from the sandbox's origin, which is "null".
func TestSetStoredFileLetsTheBrowsersPlayerFetchItsMedia(t *testing.T) {
	for contentType, want := range map[string]string{
		"audio/wav":                "null",
		"Video/MP4; codecs=avc1":   "null",
		"audio/unheard-of":         "",
		"image/png":                "",
		"image/svg+xml":            "",
		"text/plain":               "",
		"text/html":                "",
		"application/pdf":          "",
		"application/octet-stream": "",
		"":                         "",
	} {
		rec := httptest.NewRecorder()
		SetStoredFile(rec, contentType, "sample.bin")
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != want {
			t.Errorf("%q: Access-Control-Allow-Origin = %q, want %q", contentType, got, want)
		}
		if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
			t.Errorf("%q: Access-Control-Allow-Credentials = %q", contentType, got)
		}
	}
}
