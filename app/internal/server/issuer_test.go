package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
)

// The delegated issuer on the real mux: it mints a child, and reaches no
// warehouse data, no mutation review, no connection and no token
// administration (docs/agents/access-tokens.md, "Delegated issuer"). The
// mutation routes are not mounted without a database; the scope check that
// refuses them is the same one (auth.TestIssuerScopeReachesOnlyTheChildrenAPI).
func TestTheIssuerReachesOnlyItsChildrenOnTheRealMux(t *testing.T) {
	t.Parallel()
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	mux := NewMux(config.Config{SecretToken: muxAPITestSecret}, authSvc, &feedRunner{})
	call := func(method, path, key, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer test:"+key)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}
	created := call("POST", "/api/auth/tokens", muxAPITestSecret, `{"client_name":"intelligence-issuer","scope":"issuer","ttl":"30d","allowed_principals":["workflow:heating"]}`)
	if created.Code != http.StatusCreated {
		t.Fatalf("issue %d %s", created.Code, created.Body.String())
	}
	var issuer struct {
		Token string
		Info  struct{ ID string }
	}
	if err := json.Unmarshal(created.Body.Bytes(), &issuer); err != nil {
		t.Fatal(err)
	}
	for _, route := range []struct{ method, path string }{
		{"POST", "/api/tools/sql"}, {"GET", "/api/tools"}, {"POST", "/mcp"},
		{"GET", "/api/connections"}, {"POST", "/api/connections"},
		{"GET", "/api/auth/tokens"}, {"POST", "/api/auth/tokens"}, {"DELETE", "/api/auth/tokens/" + issuer.Info.ID},
		{"GET", "/api/external-feeds/voice-memos"},
	} {
		if w := call(route.method, route.path, issuer.Token, `{}`); w.Code != http.StatusForbidden && w.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s: %d %s", route.method, route.path, w.Code, w.Body.String())
		}
	}
	child := call("POST", pdwauth.IssuerChildrenPath, issuer.Token,
		`{"name":"intelligence-run-r1","ttl":"1h","idle_timeout":"30m","parent_principal":"workflow:heating","labels":{"run_id":"r1","workflow_id":"heating","host":"h"}}`)
	if child.Code != http.StatusCreated {
		t.Fatalf("child: %d %s", child.Code, child.Body.String())
	}
	var minted struct{ Token string }
	if err := json.Unmarshal(child.Body.Bytes(), &minted); err != nil {
		t.Fatal(err)
	}
	if w := call("GET", "/api/tools", minted.Token, ""); w.Code != http.StatusOK {
		t.Fatalf("the child cannot reach the tools API: %d %s", w.Code, w.Body.String())
	}
	if w := call("DELETE", "/api/auth/tokens/"+issuer.Info.ID, muxAPITestSecret, ""); w.Code != http.StatusOK {
		t.Fatalf("revoke issuer: %d", w.Code)
	}
	if w := call("GET", "/api/tools", minted.Token, ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("the child outlived its issuer: %d", w.Code)
	}
}
