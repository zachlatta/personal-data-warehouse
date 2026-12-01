package mcpproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

const (
	testBrowser      = "browser-binding-value"
	testState        = "skills.state-secret-value"
	testVerifier     = "verifier-secret-value"
	testClientSecret = "client-secret-value"
)

// pendingCallback stores a connection whose web OAuth flow is awaiting its
// callback, with the token endpoint at tokenURL.
func pendingCallback(t *testing.T, store *memoryStore, tokenURL string) {
	t.Helper()
	err := store.Update(context.Background(), "skills", func(c *record) error {
		c.Name, c.URL, c.Enabled = "skills", "https://skills.example/mcp", true
		c.OAuth = oauth2.Config{ClientID: "pdw-client", ClientSecret: testClientSecret, RedirectURL: "https://pdw.example" + callbackPath, Endpoint: oauth2.Endpoint{TokenURL: tokenURL, AuthStyle: oauth2.AuthStyleInParams}}
		c.Pending = &pendingAuth{State: testState, Browser: testBrowser, Verifier: testVerifier, Expires: time.Now().Add(time.Minute)}
		c.Status = "awaiting_authorization"
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// serveCallback runs the OAuth callback with query and the browser's
// binding cookie, and returns the redirect and the log it wrote.
func serveCallback(t *testing.T, service *Service, query url.Values, browser string) (*httptest.ResponseRecorder, string) {
	t.Helper()
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(old)
	req := httptest.NewRequest("GET", callbackPath+"?"+query.Encode(), nil)
	if browser != "" {
		req.AddCookie(&http.Cookie{Name: "pdw_mcp_skills", Value: browser})
	}
	rr := httptest.NewRecorder()
	service.callback(rr, req)
	return rr, logs.String()
}

func storedSkills(t *testing.T, store *memoryStore) record {
	t.Helper()
	records, _ := store.List(context.Background())
	for _, c := range records {
		if c.Name == "skills" {
			return c
		}
	}
	t.Fatal("skills connection missing")
	return record{}
}

func assertNoSecrets(t *testing.T, where, text string, secrets ...string) {
	t.Helper()
	for _, secret := range secrets {
		if strings.Contains(text, secret) {
			t.Fatalf("%s leaked %q: %s", where, secret, text)
		}
	}
}

func TestOAuthCallbackWithoutCodeRecordsAndLogsTheProvidersError(t *testing.T) {
	store := newMemoryStore()
	service := New(store, "https://pdw.example", nil)
	pendingCallback(t, store, "https://unused.example/token")
	query := url.Values{"state": {testState}, "error": {"access_denied"}, "error_description": {"The resource owner denied the request"}}
	rr, logs := serveCallback(t, service, query, testBrowser)

	if rr.Code != http.StatusSeeOther || rr.Header().Get("Location") != "/connections?auth=failed&connection=skills" {
		t.Fatalf("callback: %d %s", rr.Code, rr.Header().Get("Location"))
	}
	c := storedSkills(t, store)
	if c.Status != "authorization_denied" || c.Pending != nil {
		t.Fatalf("status %q pending %v", c.Status, c.Pending)
	}
	if !strings.Contains(c.LastError, "access_denied: The resource owner denied the request") {
		t.Fatalf("last_error %q", c.LastError)
	}
	for _, want := range []string{"MCP OAuth callback failed", "connection=skills", "upstream_error=access_denied", `upstream_error_description="The resource owner denied the request"`} {
		if !strings.Contains(logs, want) {
			t.Fatalf("log lacks %q: %s", want, logs)
		}
	}
	assertNoSecrets(t, "log", logs, testState, testBrowser, testVerifier)
	assertNoSecrets(t, "last_error", c.LastError, testState, testBrowser, testVerifier)
}

func TestOAuthCallbackWithoutCodeOrErrorSaysTheProviderSentNoCode(t *testing.T) {
	store := newMemoryStore()
	service := New(store, "https://pdw.example", nil)
	pendingCallback(t, store, "https://unused.example/token")
	serveCallback(t, service, url.Values{"state": {testState}}, testBrowser)
	if c := storedSkills(t, store); c.LastError != "upstream authorization was denied (the provider returned no code)" {
		t.Fatalf("last_error %q", c.LastError)
	}
}

func TestOAuthCallbackExchangeFailureRecordsTheTokenEndpointsRefusalWithoutSecrets(t *testing.T) {
	remote := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		// A provider that echoes what it was sent must not get it stored.
		json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant", "error_description": "code " + r.Form.Get("code") + " for " + r.Form.Get("client_secret") + " / " + r.Form.Get("code_verifier") + " expired"})
	}))
	defer remote.Close()
	store := newMemoryStore()
	service := New(store, "https://pdw.example", remote.Client())
	pendingCallback(t, store, remote.URL+"/token")
	const code = "authorization-code-value"
	rr, logs := serveCallback(t, service, url.Values{"state": {testState}, "code": {code}}, testBrowser)

	if rr.Header().Get("Location") != "/connections?auth=failed&connection=skills" {
		t.Fatalf("callback: %s", rr.Header().Get("Location"))
	}
	c := storedSkills(t, store)
	if c.Status != statusAuthorizationFailed || c.Token.AccessToken != "" {
		t.Fatalf("status %q", c.Status)
	}
	if !strings.Contains(c.LastError, "upstream token exchange failed (token endpoint answered 400 invalid_grant") || !strings.Contains(c.LastError, "[REDACTED]") {
		t.Fatalf("last_error %q", c.LastError)
	}
	if !strings.Contains(logs, "invalid_grant") {
		t.Fatalf("log lacks the cause: %s", logs)
	}
	assertNoSecrets(t, "log", logs, code, testState, testBrowser, testVerifier, testClientSecret)
	assertNoSecrets(t, "last_error", c.LastError, code, testState, testBrowser, testVerifier, testClientSecret)
}

func TestOAuthCallbackSanitizesTheProvidersErrorText(t *testing.T) {
	store := newMemoryStore()
	service := New(store, "https://pdw.example", nil)
	pendingCallback(t, store, "https://unused.example/token")
	token := strings.Repeat("abcdefghij", 5)
	description := "see https://idp.example/help?session=" + token + "#frag\r\nforged-log-line Bearer " + token + " " + strings.Repeat("x ", 300)
	_, logs := serveCallback(t, service, url.Values{"state": {testState}, "error": {"server_error\n"}, "error_description": {description}}, testBrowser)

	c := storedSkills(t, store)
	if !strings.Contains(c.LastError, "server_error: see https://idp.example/help forged-log-line [REDACTED]") {
		t.Fatalf("last_error %q", c.LastError)
	}
	if len(c.LastError) > oauthFailureLimit+len("…") {
		t.Fatalf("last_error not capped: %d bytes", len(c.LastError))
	}
	for where, text := range map[string]string{"log": logs, "last_error": c.LastError} {
		assertNoSecrets(t, where, text, token, "session=", "#frag", "\r", "\nforged")
	}
}

func TestOAuthCallbackForAnotherBrowserLogsButStoresNothing(t *testing.T) {
	store := newMemoryStore()
	service := New(store, "https://pdw.example", nil)
	pendingCallback(t, store, "https://unused.example/token")
	rr, logs := serveCallback(t, service, url.Values{"state": {testState}, "error": {"access_denied"}, "error_description": {"forged"}}, "other-browser")

	if rr.Header().Get("Location") != "/connections?auth=failed" {
		t.Fatalf("callback: %s", rr.Header().Get("Location"))
	}
	c := storedSkills(t, store)
	if c.LastError != "" || c.Pending == nil || c.Status != "awaiting_authorization" {
		t.Fatalf("a foreign callback changed the connection: %q %q %v", c.Status, c.LastError, c.Pending)
	}
	if !strings.Contains(logs, "MCP OAuth callback failed") || !strings.Contains(logs, "upstream_error=access_denied") {
		t.Fatalf("log: %s", logs)
	}
	assertNoSecrets(t, "log", logs, testState)
}

func TestConnectionsAPIReportsTheStoredOAuthFailure(t *testing.T) {
	store := newMemoryStore()
	service := New(store, "https://pdw.example", nil)
	pendingCallback(t, store, "https://unused.example/token")
	serveCallback(t, service, url.Values{"state": {testState}, "error": {"access_denied"}}, testBrowser)
	mux := http.NewServeMux()
	service.Register(mux, func(next http.Handler) http.Handler { return next })
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest("GET", "/api/connections", nil))
	var body struct {
		Connections []summary `json:"connections"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil || len(body.Connections) != 1 {
		t.Fatalf("list: %s", rr.Body.String())
	}
	if got := body.Connections[0].LastError; got != "upstream authorization was denied (access_denied)" {
		t.Fatalf("last_error %q", got)
	}
}

func TestSuccessfulOAuthClearsAnEarlierFailure(t *testing.T) {
	remote := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"access_token": "access-token", "token_type": "Bearer", "expires_in": 3600})
	}))
	defer remote.Close()
	store := newMemoryStore()
	service := New(store, "https://pdw.example", remote.Client())
	pendingCallback(t, store, remote.URL+"/token")
	store.Update(context.Background(), "skills", func(c *record) error { c.LastError = "upstream authorization was denied (access_denied)"; return nil })
	if _, err := service.CompleteOAuth(context.Background(), testState, "code", testBrowser, ""); err != nil {
		t.Fatal(err)
	}
	if c := storedSkills(t, store); c.LastError != "" || c.Status != "authorized" {
		t.Fatalf("status %q last_error %q", c.Status, c.LastError)
	}
}
