package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsersessions/chromium"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsersessions/chromium/chromiumtest"
)

func TestExtractClaudeSession(t *testing.T) {
	asked := ""
	claudeKeychainPassword = func(service, account string) (string, error) {
		asked = service + "/" + account
		return "test-password", nil
	}
	t.Cleanup(func() { claudeKeychainPassword = chromium.SecurityFindGenericPassword })
	session := chromiumtest.Row{HostKey: ".claude.ai", Name: "sessionKey", Value: "sk-ant-sid02-secret"}
	org := chromiumtest.Row{HostKey: ".claude.ai", Name: "lastActiveOrg", Value: "org-1234"}
	for _, tc := range []struct {
		name, override, wantOrg, wantErr string
		rows                             []chromiumtest.Row
	}{
		{"both cookies", "", "org-1234", "", []chromiumtest.Row{session, org}},
		{"the override wins", "org-override", "org-override", "", []chromiumtest.Row{session, org}},
		{"no org", "", "", "CLAUDE_DESKTOP_ORG_ID", []chromiumtest.Row{session}},
		{"no session", "", "", "sessionKey cookie is missing", []chromiumtest.Row{org}},
		{"another site's session", "", "", "no claude.ai cookies", []chromiumtest.Row{{HostKey: "example.com", Name: "sessionKey", Value: "x"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "Cookies")
			chromiumtest.WriteCookieDB(t, path, chromium.DeriveKey("test-password"), tc.rows)
			key, orgID, err := extractClaudeSession(path, "Claude Safe Storage", "Claude Key", tc.override)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || key != "sk-ant-sid02-secret" || orgID != tc.wantOrg || asked != "Claude Safe Storage/Claude Key" {
				t.Fatalf("got %q, %q, %v (asked for %q)", key, orgID, err, asked)
			}
		})
	}
	if _, _, err := extractClaudeSession(filepath.Join(t.TempDir(), "missing"), "s", "a", ""); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("a missing cookie store: %v", err)
	}
}

func TestResolveClaudeDesktopAccount(t *testing.T) {
	t.Parallel()
	cases := []struct {
		env  map[string]string
		want string
	}{
		{map[string]string{"CLAUDE_DESKTOP_ACCOUNT": "a@x.com"}, "a@x.com"},
		{map[string]string{"AGENT_SESSIONS_ACCOUNT": "b@x.com"}, "b@x.com"},
		{map[string]string{"GMAIL_ACCOUNTS": "first@x.com, second@x.com"}, "first@x.com"},
		{map[string]string{"CLAUDE_DESKTOP_ACCOUNT": "win@x.com", "GMAIL_ACCOUNTS": "lose@x.com"}, "win@x.com"},
		{map[string]string{}, ""},
	}
	for _, tc := range cases {
		getenv := func(k string) string { return tc.env[k] }
		if got := resolveClaudeDesktopAccount(getenv); got != tc.want {
			t.Errorf("env=%v: got %q want %q", tc.env, got, tc.want)
		}
	}
}

func TestPushClaudeCredentialSignsAndPosts(t *testing.T) {
	t.Parallel()
	const token = "shared-secret-token"
	verifier := pdwauth.NewService([]byte(token), time.Now)

	var received claudeCredential
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != claudeDesktopCredentialEndpoint {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		q := r.URL.Query()
		body, _ := io.ReadAll(r.Body)
		// Re-verify the signature exactly as the real app does.
		if err := verifier.VerifyObjectUpload(r.URL.Path, q.Get("content_sha256"), q.Get("exp"), q.Get("sig")); err != nil {
			t.Errorf("signature verify failed: %v", err)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if err := json.Unmarshal(body, &received); err != nil {
			t.Errorf("bad json: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer srv.Close()

	cred := claudeCredential{
		Account:    "account@example.com",
		SessionKey: "sk-ant-sid02-secret",
		OrgID:      "org-1",
		CapturedAt: time.Now().UTC().Format(time.RFC3339),
	}
	if err := pushClaudeCredential(srv.URL, token, cred); err != nil {
		t.Fatalf("push: %v", err)
	}
	if received.Account != cred.Account || received.SessionKey != cred.SessionKey || received.OrgID != cred.OrgID {
		t.Fatalf("server received %+v", received)
	}
}

func TestPushClaudeCredentialRejectsBadStatus(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "invalid or expired upload link")
	}))
	defer srv.Close()
	err := pushClaudeCredential(srv.URL, "tok", claudeCredential{Account: "a", SessionKey: "s", OrgID: "o"})
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 error, got %v", err)
	}
}
