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

func TestTheSwitchTurnsEveryHeaderOff(t *testing.T) {
	for _, value := range []string{"0", "false", "off", "no", " OFF "} {
		t.Setenv(EnabledEnv, value)
		rec := httptest.NewRecorder()
		Set(rec, "style-src 'self'")
		if len(rec.Header()) != 0 {
			t.Errorf("%q left %v", value, rec.Header())
		}
	}
	for _, value := range []string{"", "1", "on", "offf"} {
		t.Setenv(EnabledEnv, value)
		rec := httptest.NewRecorder()
		Set(rec)
		if rec.Header().Get("Content-Security-Policy") == "" {
			t.Errorf("%q turned the headers off", value)
		}
	}
}

// The example from the CSP specification.
func TestScriptHash(t *testing.T) {
	if got := ScriptHash("alert('Hello, world.');"); got != "'sha256-qznLcsROx4GACP2dm0UCKCzCG+HiZ1guq6ZZDob/Tng='" {
		t.Fatal(got)
	}
}
