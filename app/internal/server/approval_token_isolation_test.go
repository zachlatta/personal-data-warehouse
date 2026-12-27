package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// An approval token (pdwat_) authenticates only on /api/approval-token: on
// the real mux every static-bearer and MCP route refuses it with 401, so a
// token granted to decide mutations reaches no SQL, search, tool, review,
// token administration or feed (mutations/approval_tokens.go).
func TestAnApprovalTokenIsRefusedOnEveryOtherSurface(t *testing.T) {
	t.Parallel()
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	mutationSvc := mutations.NewService(nil, mutations.Config{})
	mux := NewMux(config.Config{SecretToken: muxAPITestSecret}, authSvc, &feedRunner{}, mutationSvc)
	raw := pdwauth.ApprovalTokenPrefix + "abcdefghijklmnop_" + strings.Repeat("a", 64)
	for _, route := range []struct{ method, path string }{
		{"POST", "/api/tools/sql"}, {"GET", "/api/tools"},
		{"GET", "/api/mutations/requests"}, {"POST", "/api/mutations/requests/r1/approve"},
		{"POST", "/api/mutations/requests/r1/mutations/m1/edit?expected_revision=1"},
		{"GET", "/api/mutations/approval-tokens"}, {"POST", "/api/mutations/approval-tokens/x/approve"},
		{"GET", "/api/auth/tokens"}, {"POST", "/api/auth/tokens"},
		{"GET", "/api/tokens/children"}, {"POST", "/api/tokens/children"},
		{"GET", "/api/external-feeds"},
		{"POST", "/api/approval-token-requests"},
		{"POST", "/mcp"},
	} {
		r := httptest.NewRequest(route.method, route.path, strings.NewReader(`{}`))
		r.Header.Set("Authorization", "Bearer agent:"+raw)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s: %d %s", route.method, route.path, w.Code, w.Body.String())
		}
	}
}
