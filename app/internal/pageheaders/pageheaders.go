// Package pageheaders puts the browser security headers on PDW's own pages.
//
// A page opts in by calling Set with the sources it really loads. Nothing is
// applied from the outside, so a response that is not a page (API, MCP,
// downloads, redirects) is never touched, and neither are the two approval
// pages shown inside cards (mutations/review_inline.go and
// mutations/approval_token_inline.go). Those set their own policy and must be
// framable by whatever app shows the card: never call Set on them.
//
// A stored file is not a page either: SetStoredFile is what serves one.
package pageheaders

import (
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"os"
	"strings"
)

// EnabledEnv turns every header Set writes off when set to 0, false, off or
// no: the fast way back if a policy breaks a page. Anything else, including a
// typo, leaves the headers on.
const EnabledEnv = "PDW_PAGE_SECURITY_HEADERS"

// Enabled reads the switch.
func Enabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(EnabledEnv))) {
	case "0", "false", "off", "no":
		return false
	}
	return true
}

// Set writes the headers of a page nobody may frame. sources are the CSP
// directives naming what the page loads; everything they do not name is
// refused. X-Frame-Options repeats frame-ancestors for browsers that predate it.
func Set(w http.ResponseWriter, sources ...string) {
	if !Enabled() {
		return
	}
	policy := append([]string{"default-src 'none'"}, sources...)
	policy = append(policy, "base-uri 'none'", "frame-ancestors 'none'")
	h := w.Header()
	h.Set("Content-Security-Policy", strings.Join(policy, "; "))
	h.Set("X-Frame-Options", "DENY")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
}

// ScriptHash is the CSP source that allows exactly this inline script.
func ScriptHash(script string) string {
	sum := sha256.Sum256([]byte(script))
	return "'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'"
}
