package accesstokens

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// The delegated issuer (docs/agents/access-tokens.md, "Delegated issuer"):
// one token Zach creates with the master secret, which can only mint, list
// and revoke short-lived agent children under limits PDW enforces.

const childBody = `{"name":"intelligence-run-r1-g1","scope":"agent","ttl":"8h","idle_timeout":"30m","labels":{"run_id":"r1","workflow_id":"heating","host":"devbox-1"}}`

func issueIssuer(t *testing.T, h http.Handler, extra string) (string, TokenView) {
	t.Helper()
	body := `{"client_name":"intelligence-issuer","scope":"issuer","ttl":"183d"` + extra + `}`
	rec := do(t, h, http.MethodPost, TokensPath, "zach:"+httpMaster, body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("issue issuer: %d %s", rec.Code, rec.Body.String())
	}
	var created struct {
		Token string    `json:"token"`
		Info  TokenView `json:"info"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	return created.Token, created.Info
}

type childCreated struct {
	Token string    `json:"token"`
	Info  TokenView `json:"info"`
}

func mintChild(t *testing.T, h http.Handler, issuer, body string) childCreated {
	t.Helper()
	rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer, body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("mint child: %d %s", rec.Code, rec.Body.String())
	}
	var created childCreated
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	return created
}

func childJSON(t *testing.T, edit func(map[string]any)) string {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal([]byte(childBody), &body); err != nil {
		t.Fatal(err)
	}
	edit(body)
	out, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func TestOnlyTheMasterSecretCreatesAnIssuer(t *testing.T) {
	svc, _, h := newHTTPFixture(t)
	issuer, info := issueIssuer(t, h, "")
	if info.Scope != "issuer" || info.ExpiresAt == nil || !strings.HasPrefix(issuer, "pdw_") {
		t.Fatalf("issuer = %+v", info)
	}
	for _, scope := range []pdwauth.Scope{pdwauth.ScopeFull, pdwauth.ScopeReviewer, pdwauth.ScopeAgent} {
		other := mustIssue(t, svc, IssueRequest{ClientName: "host", Scope: scope, TTL: time.Hour})
		rec := do(t, h, http.MethodPost, TokensPath, "host:"+other.Secret, `{"client_name":"x","scope":"issuer","ttl":"1d"}`)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("a %s token created an issuer: %d %s", scope, rec.Code, rec.Body.String())
		}
	}
	// An issuer cannot mint another issuer through the admin API either.
	if rec := do(t, h, http.MethodPost, TokensPath, "rotom:"+issuer, `{"client_name":"x","scope":"issuer","ttl":"1d"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("an issuer reached token administration: %d", rec.Code)
	}
}

func TestAnIssuerNeedsABoundedHardExpiry(t *testing.T) {
	svc, _ := newTestService(t)
	for _, req := range []IssueRequest{
		{ClientName: "intelligence-issuer", Scope: pdwauth.ScopeIssuer},
		{ClientName: "intelligence-issuer", Scope: pdwauth.ScopeIssuer, TTL: MaxWorkflowTokenLifetime + time.Hour},
	} {
		if _, err := svc.Issue(context.Background(), req); err == nil {
			t.Fatalf("issued an issuer without a bounded expiry: %+v", req)
		}
	}
	if _, err := svc.Issue(context.Background(), IssueRequest{ClientName: "x", Scope: pdwauth.ScopeFull, AllowedPrincipals: []string{"workflow:heating"}}); err == nil {
		t.Fatal("only an issuer may carry allowed principals")
	}
	if _, err := svc.Issue(context.Background(), IssueRequest{ClientName: "x", Scope: pdwauth.ScopeIssuer, TTL: time.Hour, AllowedPrincipals: []string{"workflow:*"}}); err == nil {
		t.Fatal("an invalid principal was accepted")
	}
}

func TestAnIssuerReachesNothingButItsChildren(t *testing.T) {
	_, _, h := newHTTPFixture(t)
	issuer, _ := issueIssuer(t, h, "")
	for _, path := range []string{TokensPath, "/api/tools", "/api/mutations/requests/x/approve", "/api/connections"} {
		if rec := do(t, h, http.MethodGet, path, "rotom:"+issuer, ""); rec.Code != http.StatusForbidden && rec.Code != http.StatusNotFound {
			t.Fatalf("%s: %d", path, rec.Code)
		}
	}
	// Methods other than list, mint and revoke are refused on its own path.
	if rec := do(t, h, http.MethodPut, pdwauth.IssuerChildrenPath, "rotom:"+issuer, childBody); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("PUT: %d", rec.Code)
	}
}

func TestOnlyAnIssuerUsesTheChildrenAPI(t *testing.T) {
	svc, _, h := newHTTPFixture(t)
	if rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "zach:"+httpMaster, childBody); rec.Code != http.StatusForbidden {
		t.Fatalf("the master secret minted a child: %d", rec.Code)
	}
	for _, scope := range []pdwauth.Scope{pdwauth.ScopeFull, pdwauth.ScopeReviewer, pdwauth.ScopeAgent} {
		other := mustIssue(t, svc, IssueRequest{ClientName: "host", Scope: scope, TTL: time.Hour})
		if rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "host:"+other.Secret, childBody); rec.Code != http.StatusForbidden {
			t.Fatalf("a %s token minted a child: %d %s", scope, rec.Code, rec.Body.String())
		}
	}
}

func TestAChildIsAnAgentTokenThatAuthenticates(t *testing.T) {
	svc, c, h := newHTTPFixture(t)
	issuer, issuerInfo := issueIssuer(t, h, "")
	child := mintChild(t, h, issuer, childBody)
	if child.Info.Scope != "agent" || child.Info.ClientName != "intelligence-run-r1-g1" || child.Info.ParentTokenID != issuerInfo.ID {
		t.Fatalf("child = %+v", child.Info)
	}
	if child.Info.Labels["run_id"] != "r1" || child.Info.Labels["workflow_id"] != "heating" || child.Info.Labels["host"] != "devbox-1" {
		t.Fatalf("labels = %+v", child.Info.Labels)
	}
	if child.Info.ExpiresAt == nil || !child.Info.ExpiresAt.Equal(c.Now().Add(8*time.Hour)) || child.Info.IdleTimeout != "30m0s" {
		t.Fatalf("lifetime = %+v", child.Info)
	}
	p, err := authenticate(svc, child.Token)
	if err != nil || p.Scope != pdwauth.ScopeAgent || p.ParentTokenID != issuerInfo.ID || p.ParentPrincipal != "" {
		t.Fatalf("child principal = %+v, %v", p, err)
	}
	// A child reaches the tools API and nothing else, children included.
	if rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "run:"+child.Token, childBody); rec.Code != http.StatusForbidden {
		t.Fatalf("a child minted a grandchild: %d", rec.Code)
	}
	if rec := do(t, h, http.MethodGet, TokensPath, "run:"+child.Token, ""); rec.Code != http.StatusForbidden {
		t.Fatalf("a child listed tokens: %d", rec.Code)
	}
}

func TestChildLimitsAreEnforcedByPDW(t *testing.T) {
	_, _, h := newHTTPFixture(t)
	issuer, _ := issueIssuer(t, h, "")
	cases := map[string]func(map[string]any){
		"full scope":            func(b map[string]any) { b["scope"] = "full" },
		"reviewer scope":        func(b map[string]any) { b["scope"] = "reviewer" },
		"issuer scope":          func(b map[string]any) { b["scope"] = "issuer" },
		"feed scope":            func(b map[string]any) { b["scope"] = "feed:voice-memos" },
		"ttl over 24h":          func(b map[string]any) { b["ttl"] = "24h1m" },
		"ttl of a week":         func(b map[string]any) { b["ttl"] = "7d" },
		"idle over 1h":          func(b map[string]any) { b["idle_timeout"] = "61m" },
		"idle too short":        func(b map[string]any) { b["idle_timeout"] = "1m" },
		"no prefix":             func(b map[string]any) { b["name"] = "run-r1" },
		"bare prefix":           func(b map[string]any) { b["name"] = "intelligence-run-" },
		"prefix not at start":   func(b map[string]any) { b["name"] = "x-intelligence-run-r1" },
		"missing run_id":        func(b map[string]any) { delete(b["labels"].(map[string]any), "run_id") },
		"missing workflow_id":   func(b map[string]any) { delete(b["labels"].(map[string]any), "workflow_id") },
		"missing host":          func(b map[string]any) { delete(b["labels"].(map[string]any), "host") },
		"empty host":            func(b map[string]any) { b["labels"].(map[string]any)["host"] = "" },
		"unknown label":         func(b map[string]any) { b["labels"].(map[string]any)["scope"] = "full" },
		"no labels":             func(b map[string]any) { delete(b, "labels") },
		"unknown field":         func(b map[string]any) { b["expires_at"] = "2030-01-01T00:00:00Z" },
		"oversized label":       func(b map[string]any) { b["labels"].(map[string]any)["host"] = strings.Repeat("h", 129) },
		"control char in label": func(b map[string]any) { b["labels"].(map[string]any)["host"] = "a\nb" },
	}
	for name, edit := range cases {
		rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer, childJSON(t, edit))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: %d %s", name, rec.Code, rec.Body.String())
		}
	}
	// The defaults are the caps, not something longer.
	child := mintChild(t, h, issuer, childJSON(t, func(b map[string]any) { delete(b, "ttl"); delete(b, "idle_timeout"); delete(b, "scope") }))
	if child.Info.Scope != "agent" || child.Info.IdleTimeout != "1h0m0s" || child.Info.ExpiresAt == nil || child.Info.ExpiresAt.Sub(child.Info.CreatedAt) != MaxChildTTL {
		t.Fatalf("defaults = %+v", child.Info)
	}
}

func TestAChildNeverOutlivesItsIssuer(t *testing.T) {
	svc, c, h := newHTTPFixture(t)
	issuer := mustIssue(t, svc, IssueRequest{ClientName: "intelligence-issuer", Scope: pdwauth.ScopeIssuer, TTL: 2 * time.Hour})
	rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer.Secret, childBody) // 8h > the issuer's 2h
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "issuer") {
		t.Fatalf("a child outliving its issuer: %d %s", rec.Code, rec.Body.String())
	}
	child := mintChild(t, h, issuer.Secret, childJSON(t, func(b map[string]any) { b["ttl"] = "2h" }))
	if child.Info.ExpiresAt == nil || child.Info.ExpiresAt.After(*issuerExpiry(t, svc, issuer.Token.ID)) {
		t.Fatalf("child expiry %v is past the issuer's", child.Info.ExpiresAt)
	}

	// An issuer that idles out takes its children with it, even one still in use.
	idler := mustIssue(t, svc, IssueRequest{ClientName: "intelligence-issuer", Scope: pdwauth.ScopeIssuer, TTL: 10 * time.Hour, IdleTimeout: time.Hour})
	busy := mintChild(t, h, idler.Secret, childJSON(t, func(b map[string]any) { b["idle_timeout"] = "1h" }))
	c.Advance(50 * time.Minute)
	if _, err := authenticate(svc, busy.Token); err != nil {
		t.Fatalf("busy child: %v", err)
	}
	c.Advance(50 * time.Minute)
	_, err := authenticate(svc, busy.Token)
	if err == nil || !strings.Contains(rejectedBecause(t, err), "issuer") {
		t.Fatalf("a child authenticated after its issuer idled out: %v", err)
	}
}

func issuerExpiry(t *testing.T, svc *Service, id string) *time.Time {
	t.Helper()
	got, _, err := svc.store.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return &got.ExpiresAt
}

func TestTheLiveChildCapIsEnforced(t *testing.T) {
	svc, c, h := newHTTPFixture(t)
	issuer, issuerInfo := issueIssuer(t, h, "")
	principal := pdwauth.Principal{Scope: pdwauth.ScopeIssuer, TokenID: issuerInfo.ID, ClientName: "rotom"}
	req := ChildRequest{Name: "intelligence-run-x", TTL: time.Hour, IdleTimeout: time.Hour, Labels: map[string]string{"run_id": "r", "workflow_id": "w", "host": "h"}}
	var first Issued
	for i := 0; i < MaxLiveChildren; i++ {
		issued, err := svc.IssueChild(context.Background(), principal, req)
		if err != nil {
			t.Fatalf("child %d: %v", i, err)
		}
		if i == 0 {
			first = issued
		}
	}
	rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer, childBody)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), fmt.Sprint(MaxLiveChildren)) {
		t.Fatalf("child %d: %d %s", MaxLiveChildren+1, rec.Code, rec.Body.String())
	}
	// A revoked child frees its slot; so does one that idled out.
	if rec := do(t, h, http.MethodDelete, pdwauth.IssuerChildrenPath+"/"+first.Token.ID, "rotom:"+issuer, ""); rec.Code != http.StatusOK {
		t.Fatalf("revoke: %d %s", rec.Code, rec.Body.String())
	}
	mintChild(t, h, issuer, childBody)
	if _, err := svc.IssueChild(context.Background(), principal, req); !errors.Is(err, ErrChildCap) {
		t.Fatalf("cap after refill: %v", err)
	}
	c.Advance(time.Hour) // every child but the 8h one is dead now
	mintChild(t, h, issuer, childBody)
}

func TestAnIssuerListsAndRevokesOnlyItsOwnChildren(t *testing.T) {
	svc, _, h := newHTTPFixture(t)
	mine, _ := issueIssuer(t, h, "")
	theirs, _ := issueIssuer(t, h, "")
	own := mintChild(t, h, mine, childBody)
	other := mintChild(t, h, theirs, childBody)
	plain := mustIssue(t, svc, IssueRequest{ClientName: "ios"})

	rec := do(t, h, http.MethodGet, pdwauth.IssuerChildrenPath, "rotom:"+mine, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("list: %d", rec.Code)
	}
	var listed struct {
		Children []TokenView `json:"children"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed.Children) != 1 || listed.Children[0].ID != own.Info.ID || strings.Contains(rec.Body.String(), own.Token) {
		t.Fatalf("listed = %s", rec.Body.String())
	}
	for _, id := range []string{other.Info.ID, plain.Token.ID, "nosuchtokenxxxxx"} {
		if rec := do(t, h, http.MethodDelete, pdwauth.IssuerChildrenPath+"/"+id, "rotom:"+mine, ""); rec.Code != http.StatusNotFound {
			t.Fatalf("revoked a token that is not its child (%s): %d", id, rec.Code)
		}
	}
	if _, err := authenticate(svc, other.Token); err != nil {
		t.Fatalf("another issuer's child was harmed: %v", err)
	}
	if _, err := authenticate(svc, plain.Secret); err != nil {
		t.Fatalf("a plain token was harmed: %v", err)
	}
	if rec := do(t, h, http.MethodDelete, pdwauth.IssuerChildrenPath+"/"+own.Info.ID, "rotom:"+mine, ""); rec.Code != http.StatusOK {
		t.Fatalf("revoke own: %d", rec.Code)
	}
	if _, err := authenticate(svc, own.Token); err == nil {
		t.Fatal("a revoked child still authenticates")
	}
}

func TestRevokingTheIssuerKillsEveryChild(t *testing.T) {
	svc, _, h := newHTTPFixture(t)
	issuer, info := issueIssuer(t, h, "")
	a := mintChild(t, h, issuer, childBody)
	b := mintChild(t, h, issuer, childBody)
	if rec := do(t, h, http.MethodDelete, TokensPath+"/"+info.ID, "zach:"+httpMaster, ""); rec.Code != http.StatusOK {
		t.Fatalf("revoke issuer: %d", rec.Code)
	}
	for _, child := range []childCreated{a, b} {
		if _, err := authenticate(svc, child.Token); err == nil {
			t.Fatalf("child %s outlived its revoked issuer", child.Info.ID)
		}
		got, _, err := svc.store.Get(context.Background(), child.Info.ID)
		if err != nil || got.RevokedAt.IsZero() {
			t.Fatalf("child %s is not marked revoked: %+v %v", child.Info.ID, got, err)
		}
	}
	if rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer, childBody); rec.Code != http.StatusUnauthorized {
		t.Fatalf("a revoked issuer minted: %d", rec.Code)
	}
}

func TestAChildCarriesOnlyAPrincipalItsIssuerMayAssert(t *testing.T) {
	svc, _, h := newHTTPFixture(t)
	issuer, info := issueIssuer(t, h, `,"allowed_principals":["workflow:heating","workflow:feed-picks"]`)
	if strings.Join(info.AllowedPrincipals, ",") != "workflow:heating,workflow:feed-picks" {
		t.Fatalf("allowed = %v", info.AllowedPrincipals)
	}
	child := mintChild(t, h, issuer, childJSON(t, func(b map[string]any) { b["parent_principal"] = "workflow:heating" }))
	if child.Info.Principal != "workflow:heating" {
		t.Fatalf("child = %+v", child.Info)
	}
	p, err := authenticate(svc, child.Token)
	if err != nil || p.ParentPrincipal != "workflow:heating" {
		t.Fatalf("principal = %+v %v", p, err)
	}
	for name, edit := range map[string]func(map[string]any){
		"not allowed":      func(b map[string]any) { b["parent_principal"] = "workflow:payroll" },
		"workflow differs": func(b map[string]any) { b["parent_principal"] = "workflow:feed-picks" }, // labels say heating
	} {
		rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer, childJSON(t, edit))
		if rec.Code != http.StatusForbidden && rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: %d %s", name, rec.Code, rec.Body.String())
		}
	}
	if rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer, childJSON(t, func(b map[string]any) {
		b["parent_principal"] = "workflow:payroll"
		b["labels"].(map[string]any)["workflow_id"] = "payroll"
	})); rec.Code != http.StatusForbidden {
		t.Fatalf("disallowed principal: %d", rec.Code)
	}
	if rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer, childJSON(t, func(b map[string]any) { b["parent_principal"] = "heating" })); rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed principal: %d", rec.Code)
	}

	// Zach narrows the issuer: the live child stops carrying the principal at
	// once, though it still authenticates as a plain agent token.
	rec := do(t, h, http.MethodPatch, TokensPath+"/"+info.ID, "zach:"+httpMaster, `{"allowed_principals":["workflow:feed-picks"]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("patch: %d %s", rec.Code, rec.Body.String())
	}
	p, err = authenticate(svc, child.Token)
	if err != nil || p.ParentPrincipal != "" {
		t.Fatalf("after narrowing = %+v %v", p, err)
	}
	// Only the master secret changes what an issuer may assert, and only on an issuer.
	if rec := do(t, h, http.MethodPatch, TokensPath+"/"+info.ID, "rotom:"+issuer, `{"allowed_principals":["workflow:payroll"]}`); rec.Code != http.StatusForbidden {
		t.Fatalf("issuer widened itself: %d", rec.Code)
	}
	plain := mustIssue(t, svc, IssueRequest{ClientName: "ios"})
	if rec := do(t, h, http.MethodPatch, TokensPath+"/"+plain.Token.ID, "zach:"+httpMaster, `{"allowed_principals":["workflow:payroll"]}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("patched a non-issuer: %d", rec.Code)
	}
}

func TestExistingTokensAreUnchangedByTheIssuer(t *testing.T) {
	svc, _, _ := newHTTPFixture(t)
	full := mustIssue(t, svc, IssueRequest{ClientName: "ios"})
	p, err := authenticate(svc, full.Secret)
	if err != nil || p.Scope != pdwauth.ScopeFull || p.ParentTokenID != "" || p.ParentPrincipal != "" {
		t.Fatalf("full = %+v %v", p, err)
	}
	if full.Token.ParentTokenID != "" || full.Token.Principal != "" || len(full.Token.Labels) != 0 {
		t.Fatalf("full token grew issuer fields: %+v", full.Token)
	}
}

func TestChildSecretsNeverReachTheLogs(t *testing.T) {
	var logs bytes.Buffer
	svc, c := newTestService(t)
	svc.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	authSvc := pdwauth.NewService([]byte(httpMaster), c.Now)
	authSvc.SetTokenAuthenticator(svc)
	mux := http.NewServeMux()
	Register(mux, svc, authSvc.RequireStaticBearer(), "https://pdw.example.test/")
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(pdwauth.WithClientNameHolder(r.Context())))
	})
	issuer, _ := issueIssuer(t, h, `,"allowed_principals":["workflow:heating"]`)
	child := mintChild(t, h, issuer, childJSON(t, func(b map[string]any) { b["parent_principal"] = "workflow:heating" }))
	_ = do(t, h, http.MethodGet, pdwauth.IssuerChildrenPath, "rotom:"+issuer, "")
	_ = do(t, h, http.MethodDelete, pdwauth.IssuerChildrenPath+"/"+child.Info.ID, "rotom:"+issuer, "")
	if !strings.Contains(logs.String(), child.Info.ID) {
		t.Fatalf("the child's issue was not logged by id: %s", logs.String())
	}
	for _, secret := range []string{issuer, child.Token, secretHalf(issuer), secretHalf(child.Token)} {
		if strings.Contains(logs.String(), secret) {
			t.Fatal("a token secret reached the logs")
		}
	}
}

func secretHalf(token string) string {
	_, secret, _ := parseCredential(token, accessPrefix)
	return secret
}

func TestAnIssuerCannotMintAFeedShelfChild(t *testing.T) {
	_, _, h := newHTTPFixture(t)
	issuer, _ := issueIssuer(t, h, "")
	rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer, childJSON(t, func(b map[string]any) { b["scope"] = "feed_shelf" }))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("feed_shelf child: %d %s", rec.Code, rec.Body.String())
	}
}

func TestIssuerMintsAndValidatesBotChildTokens(t *testing.T) {
	svc, _, h := newHTTPFixture(t)
	issuer, info := issueIssuer(t, h, `,"allowed_principals":["bot:alpha","workflow:heating"]`)
	if strings.Join(info.AllowedPrincipals, ",") != "bot:alpha,workflow:heating" {
		t.Fatalf("allowed = %v", info.AllowedPrincipals)
	}
	botBody := func(edit func(map[string]any)) string {
		b := map[string]any{
			"name":             "intelligence-bot-turn-1",
			"ttl":              "1h",
			"idle_timeout":     "30m",
			"parent_principal": "bot:alpha",
			"labels":           map[string]any{"bot_id": "alpha", "turn_id": "turn-1", "host": "host-a"},
		}
		if edit != nil {
			edit(b)
		}
		raw, err := json.Marshal(b)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	child := mintChild(t, h, issuer, botBody(nil))
	if child.Info.Principal != "bot:alpha" {
		t.Fatalf("child principal = %q", child.Info.Principal)
	}
	p, err := authenticate(svc, child.Token)
	if err != nil || p.ParentPrincipal != "bot:alpha" || p.Scope != pdwauth.ScopeAgent {
		t.Fatalf("auth = %+v %v", p, err)
	}
	// Plain bot child without parent_principal is also allowed.
	plain := mintChild(t, h, issuer, botBody(func(b map[string]any) { delete(b, "parent_principal") }))
	if plain.Info.Principal != "" {
		t.Fatalf("plain bot child principal = %q", plain.Info.Principal)
	}
	// Reject mismatches and forbidden principals.
	for name, tc := range map[string]struct {
		body string
		code int
	}{
		"not allowed":        {botBody(func(b map[string]any) { b["parent_principal"] = "bot:beta"; b["labels"].(map[string]any)["bot_id"] = "beta" }), http.StatusForbidden},
		"bot_id mismatch":    {botBody(func(b map[string]any) { b["labels"].(map[string]any)["bot_id"] = "beta" }), http.StatusBadRequest},
		"workflow on bot":    {botBody(func(b map[string]any) { b["parent_principal"] = "workflow:heating" }), http.StatusBadRequest},
		"run labels on bot":  {botBody(func(b map[string]any) { b["labels"] = map[string]any{"run_id": "r1", "workflow_id": "heating", "host": "h"} }), http.StatusBadRequest},
		"bot labels on run":  {childJSON(t, func(b map[string]any) { b["labels"] = map[string]any{"bot_id": "alpha", "turn_id": "t1", "host": "h"} }), http.StatusBadRequest},
		"bot principal on run": {childJSON(t, func(b map[string]any) { b["parent_principal"] = "bot:alpha" }), http.StatusBadRequest},
	} {
		rec := do(t, h, http.MethodPost, pdwauth.IssuerChildrenPath, "rotom:"+issuer, tc.body)
		if rec.Code != tc.code {
			t.Fatalf("%s: got %d want %d (%s)", name, rec.Code, tc.code, rec.Body.String())
		}
	}
	// Removing bot:alpha from allowed_principals strips it from the live child on next auth.
	rec := do(t, h, http.MethodPatch, TokensPath+"/"+info.ID, "zach:"+httpMaster, `{"allowed_principals":["workflow:heating"]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("patch = %d %s", rec.Code, rec.Body.String())
	}
	if p, err := authenticate(svc, child.Token); err != nil || p.ParentPrincipal != "" {
		t.Fatalf("after removing bot principal: %+v %v", p, err)
	}
}
