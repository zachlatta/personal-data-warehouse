package pageheaders

import (
	"net/http/httptest"
	"testing"
)

func TestSetRefusesFramingAndEverythingUnnamed(t *testing.T) {
	rec := httptest.NewRecorder()
	Set(rec, "style-src 'self'", "img-src data:")
	for name, want := range map[string]string{
		"Content-Security-Policy": "default-src 'none'; style-src 'self'; img-src data:; base-uri 'none'; frame-ancestors 'none'",
		"X-Frame-Options":         "DENY",
		"X-Content-Type-Options":  "nosniff",
		"Referrer-Policy":         "no-referrer",
	} {
		if got := rec.Header().Values(name); len(got) != 1 || got[0] != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

// A policy that breaks a page is reverted; no setting takes the headers off.
func TestNoSettingTurnsTheHeadersOff(t *testing.T) {
	for _, value := range []string{"", "0", "false", "off", "no"} {
		t.Setenv("PDW_PAGE_SECURITY_HEADERS", value)
		rec := httptest.NewRecorder()
		Set(rec)
		for _, name := range []string{"Content-Security-Policy", "X-Frame-Options", "X-Content-Type-Options", "Referrer-Policy"} {
			if rec.Header().Get(name) == "" {
				t.Errorf("%q took %s off", value, name)
			}
		}
	}
}

// The example from the CSP specification.
func TestScriptHash(t *testing.T) {
	if got := ScriptHash("alert('Hello, world.');"); got != "'sha256-qznLcsROx4GACP2dm0UCKCzCG+HiZ1guq6ZZDob/Tng='" {
		t.Fatal(got)
	}
}
