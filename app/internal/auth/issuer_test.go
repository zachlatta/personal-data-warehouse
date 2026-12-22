package auth

import (
	"net/http"
	"strings"
	"testing"
)

// An issuer token (docs/agents/access-tokens.md, "Delegated issuer") reaches
// only the children API: no warehouse data, no mutation review, no
// connections, no token administration.
func TestIssuerScopeReachesOnlyTheChildrenAPI(t *testing.T) {
	svc := newStaticBearerService(testMaster)
	svc.SetTokenAuthenticator(&fakeTokens{principals: map[string]Principal{
		"pdw_iiii_issuer": {Scope: ScopeIssuer, TokenID: "iiii"},
	}})
	for _, path := range []string{IssuerChildrenPath, IssuerChildrenPath + "/abcdefghijklmnop"} {
		if rec, p, _ := serveStatic(t, svc, path, "Bearer rotom:pdw_iiii_issuer"); rec.Code != http.StatusOK || p.Scope != ScopeIssuer {
			t.Fatalf("%s: status = %d principal %+v", path, rec.Code, p)
		}
	}
	for _, path := range []string{
		"/api/tools", "/api/tools/sql", "/mcp", "/api/timeline",
		"/api/mutations/requests/abc/approve", "/api/mutation-requests/abc/approve",
		"/api/auth/tokens", "/api/auth/tokens/abc", "/api/connections", "/api/connections/x/authorize",
		"/api/external-feeds/voice-memos", "/api/tokens/childrenx", "/api/tokens", "/api/push/register",
	} {
		rec, _, ran := serveStatic(t, svc, path, "Bearer rotom:pdw_iiii_issuer")
		if ran || rec.Code != http.StatusForbidden {
			t.Fatalf("%s: status = %d ran = %v", path, rec.Code, ran)
		}
		if !strings.Contains(rec.Body.String(), IssuerChildrenPath) {
			t.Fatalf("%s: body should name the issuer's only surface: %q", path, rec.Body.String())
		}
	}
	if (Principal{Scope: ScopeIssuer}).CanReview() {
		t.Fatal("an issuer must never decide a mutation request")
	}
	if !ScopeIssuer.Issuable() {
		t.Fatal("the master secret must be able to issue an issuer token")
	}
}

// No other scope reaches the children API, the master secret included: it
// administers tokens through /api/auth/tokens.
func TestOnlyAnIssuerReachesTheChildrenAPI(t *testing.T) {
	for _, scope := range []Scope{ScopeAgent, Scope("feed:voice-memos"), ScopeOAuthQuery} {
		if (Principal{Scope: scope}).Allows(IssuerChildrenPath) {
			t.Fatalf("scope %q must not reach %s", scope, IssuerChildrenPath)
		}
	}
}

func TestWorkflowPrincipalsAreNarrowlySpelled(t *testing.T) {
	for _, good := range []string{"workflow:heating", "workflow:feed-picks", "workflow:a", "workflow:wf_1.2", "bot:alpha", "bot:bot-1", "bot:a", "bot:bot_1.2"} {
		if !ValidWorkflowPrincipal(good) {
			t.Fatalf("%q should be a valid principal", good)
		}
	}
	for _, bad := range []string{"", "workflow:", "bot:", "heating", "token:abc", "workflow:Heating", "bot:Alpha", "workflow:a b", "bot:a b", "workflow:*", "bot:*", "workflow:../x", "bot:../x", "workflow:" + strings.Repeat("a", 129), "bot:" + strings.Repeat("a", 129)} {
		if ValidWorkflowPrincipal(bad) {
			t.Fatalf("%q must not be a valid principal", bad)
		}
	}
}
