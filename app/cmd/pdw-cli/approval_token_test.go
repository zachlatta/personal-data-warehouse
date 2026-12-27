package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// The fake below answers the three approval-token surfaces with the routes,
// statuses and JSON shapes of app/internal/mutations/approval_token_api.go;
// the real handlers need the Postgres store, which
// approval_token_integration_test.go exercises.

const (
	atClient    = "agent-a"
	atID        = "abcdefgh2345mnop"
	atOtherID   = "abcdzzzz2345mnop"
	atClaim     = "pdwac_" + atID + "_" + "1111111111111111111111111111111111111111111111111111111111111111"
	atToken     = "pdwat_" + atID + "_" + "2222222222222222222222222222222222222222222222222222222222222222"
	atOtherTok  = "pdwat_" + atOtherID + "_" + "3333333333333333333333333333333333333333333333333333333333333333"
	atRequestID = "req-0001"
)

type atCall struct {
	method, path, query, auth string
	body                      map[string]any
}

type approvalFake struct {
	t        *testing.T
	srv      *httptest.Server
	mu       sync.Mutex
	calls    []atCall
	pending  int    // claims answered 202 before the 200
	claimErr int    // when set, every claim answers this status
	claimMsg string // and this error
}

func atTokenJSON(id string) map[string]any {
	return map[string]any{
		"id": id, "status": "active", "effective_status": "active", "active": true, "exhausted": false,
		"requested_by_client": atClient, "reason": "triage the inbox",
		"requested": map[string]any{
			"spec":    map[string]any{"scope": "operations", "operations": []string{"gmail.archive", "gmail.send_email"}, "max_approvals": 3, "max_mutations": 0, "max_mutations_per_request": 0},
			"actions": []string{"approve", "reject"}, "ttl_seconds": 3600, "high_risk": []string{"gmail.send_email"},
		},
		"request_expires_at": "2026-12-21T10:00:00Z",
		"granted": map[string]any{
			"spec":    map[string]any{"scope": "operations", "operations": []string{"gmail.archive"}, "accounts": []string{"alice@example.com"}, "max_approvals": 3, "max_mutations": 40, "max_mutations_per_request": 10},
			"actions": []string{"approve", "reject"}, "ttl_seconds": 3600, "confirmed_high_risk": false, "high_risk": []string{},
		},
		"decided_at": "2026-12-20T10:05:00Z", "decided_by": "reviewer:phone",
		"expires_at": "2026-12-20T11:05:00Z", "token_prefix": "pdwat_" + id,
		"approvals_used": 1, "mutations_used": 4,
	}
}

func atRequestJSON(status string, eligible bool) map[string]any {
	reasons := []string{}
	if !eligible {
		reasons = []string{"operation gmail.send_email is not in this grant"}
	}
	return map[string]any{
		"id": atRequestID, "status": status, "title": "Archive 4 newsletters", "reason": "inbox zero",
		"revision": 4, "requested_by": "agent-b", "mutation_count": 4, "pending_mutation_count": 4,
		"review_url": "https://pdw.example.com/mutations/" + atRequestID, "eligible": eligible, "ineligible_reasons": reasons,
	}
}

func newApprovalFake(t *testing.T) *approvalFake {
	t.Helper()
	f := &approvalFake{t: t}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *approvalFake) record(r *http.Request) atCall {
	call := atCall{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery, auth: r.Header.Get("Authorization")}
	if raw, _ := io.ReadAll(r.Body); len(raw) > 0 {
		if err := json.Unmarshal(raw, &call.body); err != nil {
			f.t.Errorf("%s %s: body is not JSON: %v", r.Method, r.URL.Path, err)
		}
	}
	f.mu.Lock()
	f.calls = append(f.calls, call)
	f.mu.Unlock()
	return call
}

func (f *approvalFake) last() atCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		f.t.Fatal("no call reached the server")
	}
	return f.calls[len(f.calls)-1]
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (f *approvalFake) serve(w http.ResponseWriter, r *http.Request) {
	call := f.record(r)
	static := "Bearer " + atClient + ":" + cliTestToken
	path := r.URL.Path
	switch {
	case strings.HasPrefix(path, "/api/approval-token-requests"), strings.HasPrefix(path, "/api/mutations/approval-tokens"):
		if call.auth != static {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "static bearer required"})
			return
		}
	case strings.HasPrefix(path, "/api/approval-token"):
		if call.auth != "Bearer "+atClient+":"+atToken && call.auth != "Bearer "+atClient+":"+atOtherTok {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "invalid approval token"})
			return
		}
	}
	tokenID := atID
	if strings.HasSuffix(call.auth, atOtherTok) {
		tokenID = atOtherID
	}
	switch {
	case r.Method == http.MethodPost && path == "/api/approval-token-requests":
		token := atTokenJSON(atID)
		token["status"], token["effective_status"] = "pending", "pending"
		// The ask's actions and escalated payloads come back as asked.
		requested := token["requested"].(map[string]any)
		if actions, ok := call.body["actions"].([]any); ok {
			requested["actions"] = actions
			for _, a := range actions {
				if a == "auto_approve" {
					requested["auto_approve"] = true
				}
			}
		}
		if _, limited := call.body["constraints"]; limited {
			requested["target_lines"] = []any{map[string]any{"kind": "only", "text": "Send email, only to user@example.com"}}
		} else {
			requested["target_lines"] = []any{map[string]any{"kind": "any", "text": "Send email to ANY recipient"}}
		}
		if high, ok := call.body["high_risk_operations"].([]any); ok {
			spec := requested["spec"].(map[string]any)
			spec["high_risk_operations"] = high
			requested["high_risk"] = append([]any{"gmail.send_email"}, high...)
		}
		resp := map[string]any{
			"id": atID, "status": "pending", "claim_secret": atClaim,
			"review_url": "https://pdw.example.com/approval-tokens/" + atID, "request_expires_at": "2026-12-21T10:00:00Z", "token": token,
		}
		if replaces, ok := call.body["replaces_token_id"].(string); ok && replaces != "" {
			token["replaces_token_id"] = replaces
			resp["replaced_token_id"] = replaces
			resp["replaced_token_status"] = "withdrawn"
		}
		writeJSON(w, http.StatusCreated, resp)
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/api/approval-token-requests/") && strings.HasSuffix(path, "/withdraw"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/api/approval-token-requests/"), "/withdraw")
		token := atTokenJSON(id)
		token["status"], token["effective_status"] = "withdrawn", "withdrawn"
		token["withdraw_reason"] = call.body["reason"]
		if by, ok := call.body["replaced_by_token_id"].(string); ok && by != "" {
			token["superseded_by_token_id"] = by
		}
		writeJSON(w, http.StatusOK, map[string]any{"approval_token": token})
	case r.Method == http.MethodPost && path == "/api/approval-token-requests/"+atID+"/claim":
		if call.body["claim_secret"] != atClaim {
			writeJSON(w, http.StatusForbidden, map[string]any{"error": "wrong claim secret"})
			return
		}
		f.mu.Lock()
		pending, claimErr := f.pending, f.claimErr
		if pending > 0 {
			f.pending--
		}
		f.mu.Unlock()
		switch {
		case claimErr != 0:
			writeJSON(w, claimErr, map[string]any{"error": f.claimMsg})
		case pending > 0:
			writeJSON(w, http.StatusAccepted, map[string]any{"id": atID, "status": "pending", "request_expires_at": "2026-12-21T10:00:00Z", "review_url": "https://pdw.example.com/approval-tokens/" + atID})
		default:
			writeJSON(w, http.StatusOK, map[string]any{"token": atToken, "token_prefix": "pdwat_" + atID, "id": atID, "status": "active", "expires_at": "2026-12-20T11:05:00Z", "grant": atTokenJSON(atID)})
		}
	case r.Method == http.MethodGet && path == "/api/approval-token":
		writeJSON(w, http.StatusOK, map[string]any{"approval_token": atTokenJSON(tokenID)})
	case r.Method == http.MethodPost && path == "/api/approval-token/revoke":
		token := atTokenJSON(tokenID)
		token["status"], token["effective_status"] = "revoked", "revoked"
		writeJSON(w, http.StatusOK, map[string]any{"approval_token": token})
	case r.Method == http.MethodGet && path == "/api/approval-token/requests":
		writeJSON(w, http.StatusOK, map[string]any{"requests": []any{atRequestJSON("pending_review", false)}, "approval_token": atTokenJSON(tokenID)})
	case r.Method == http.MethodGet && path == "/api/approval-token/requests/"+atRequestID:
		item := atRequestJSON("pending_review", true)
		item["mutations"] = []any{map[string]any{"id": "mut-1", "status": "pending_review", "operation": "gmail.archive", "account": "alice@example.com", "title": "Archive a newsletter"}}
		item["mutations_page"] = map[string]any{"offset": 0, "limit": 1, "total": 4, "next_offset": 1}
		writeJSON(w, http.StatusOK, map[string]any{"request": item, "approval_token": atTokenJSON(tokenID)})
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/api/approval-token/requests/"+atRequestID+"/mutations/"):
		writeJSON(w, http.StatusOK, map[string]any{"mutation": map[string]any{"id": "mut-1", "status": "removed", "revision": 5}, "approval_token": atTokenJSON(tokenID)})
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/api/approval-token/requests/"+atRequestID+"/"):
		action := strings.TrimPrefix(path, "/api/approval-token/requests/"+atRequestID+"/")
		if call.body["expected_revision"] != nil && call.body["expected_revision"] != float64(4) {
			writeJSON(w, http.StatusConflict, map[string]any{"error": "request revision moved", "reasons": []string{"request revision moved"}})
			return
		}
		status := map[string]string{"approve": "approved", "reject": "rejected", "cancel": "cancelled", "supersede": "superseded"}[action]
		writeJSON(w, http.StatusOK, map[string]any{"request": atRequestJSON(status, true), "approval_token": atTokenJSON(tokenID)})
	case r.Method == http.MethodGet && path == "/api/mutations/approval-tokens":
		writeJSON(w, http.StatusOK, map[string]any{"approval_tokens": []any{atTokenJSON(atID)}})
	case r.Method == http.MethodPost && path == "/api/mutations/approval-tokens/"+atID+"/revoke":
		token := atTokenJSON(atID)
		token["effective_status"] = "revoked"
		writeJSON(w, http.StatusOK, map[string]any{"approval_token": token})
	default:
		http.NotFound(w, r)
	}
}

// approvalEnv is a logged-in agent with its own config home.
func approvalEnv(t *testing.T, baseURL string) map[string]string {
	t.Helper()
	return map[string]string{
		"PDW_API_URL":      baseURL,
		"PDW_SECRET_TOKEN": cliTestToken,
		"PDW_CLIENT_NAME":  atClient,
		"XDG_CONFIG_HOME":  t.TempDir(),
	}
}

func runApproval(t *testing.T, env map[string]string, stdin string, args ...string) (string, string, int) {
	t.Helper()
	var out, errOut strings.Builder
	code := run(append([]string{"approval-token"}, args...), strings.NewReader(stdin), &out, &errOut, func(k string) string { return env[k] })
	for _, secret := range []string{atClaim, atToken, atOtherTok, "2222222222222222", "1111111111111111"} {
		if strings.Contains(out.String(), secret) || strings.Contains(errOut.String(), secret) {
			t.Fatalf("pdw approval-token %v printed a secret:\nstdout=%s\nstderr=%s", args, out.String(), errOut.String())
		}
	}
	return out.String(), errOut.String(), code
}

func atDir(env map[string]string) string {
	return filepath.Join(env["XDG_CONFIG_HOME"], "pdw", "approval-tokens")
}

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Fatalf("%s mode = %o, want %o", path, got, want)
	}
}

func fastClaimPolls(t *testing.T) {
	t.Helper()
	initial, maxDelay := approvalClaimPollInitial, approvalClaimPollMax
	approvalClaimPollInitial, approvalClaimPollMax = time.Millisecond, 2*time.Millisecond
	t.Cleanup(func() { approvalClaimPollInitial, approvalClaimPollMax = initial, maxDelay })
}

func saveFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestApprovalTokenRequestSavesTheClaimSecretPrivatelyAndNeverPrintsIt(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	reasonFile := filepath.Join(t.TempDir(), "reason.txt")
	if err := os.WriteFile(reasonFile, []byte("triage the inbox\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, errOut, code := runApproval(t, env, "", "request",
		"--operation", "gmail.archive,gmail.send_email", "--account", "alice@example.com",
		"--proposer-principal", "workflow:inbox", "--exclude-self",
		"--actions", "approve", "--actions", "reject", "--max-approvals", "3", "--reason", "@"+reasonFile)
	if code != 0 {
		t.Fatalf("request: code=%d stderr=%s", code, errOut)
	}
	call := fake.last()
	if call.method != http.MethodPost || call.path != "/api/approval-token-requests" || call.auth != "Bearer "+atClient+":"+cliTestToken {
		t.Fatalf("request call = %+v", call)
	}
	want := map[string]any{
		"scope": "operations", "operations": []any{"gmail.archive", "gmail.send_email"}, "accounts": []any{"alice@example.com"},
		"proposer_principals": []any{"workflow:inbox"}, "exclude_self": true, "actions": []any{"approve", "reject"},
		"ttl": "1h", "reason": "triage the inbox", "max_approvals": float64(3),
	}
	gotBody, _ := json.Marshal(call.body)
	wantBody, _ := json.Marshal(want)
	if string(gotBody) != string(wantBody) {
		t.Fatalf("request body = %s, want %s", gotBody, wantBody)
	}
	claimPath := filepath.Join(atDir(env), atID+".claim")
	raw, err := os.ReadFile(claimPath)
	if err != nil || strings.TrimSpace(string(raw)) != atClaim {
		t.Fatalf("claim file = %q, %v", raw, err)
	}
	assertMode(t, claimPath, 0o600)
	assertMode(t, atDir(env), 0o700)
	for _, wantOut := range []string{atID, "https://pdw.example.com/approval-tokens/" + atID, "pdw approval-token claim " + atID} {
		if !strings.Contains(out, wantOut) {
			t.Fatalf("stdout missing %q:\n%s", wantOut, out)
		}
	}
	if !strings.Contains(errOut, "gmail.send_email is explicit opt-in") {
		t.Fatalf("stderr does not warn about the explicit opt-in operation: %q", errOut)
	}

	out, _, code = runApproval(t, env, "", "request", "--request", "req-9", "--actions", "approve", "--reason", "one request", "--ttl", "30m", "--output", "json")
	if code != 0 {
		t.Fatalf("request --output json: code=%d", code)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(out), &decoded); err != nil {
		t.Fatalf("json output: %v\n%s", err, out)
	}
	if _, ok := decoded["claim_secret"]; ok || decoded["claim_file"] != claimPath || decoded["id"] != atID {
		t.Fatalf("json output = %v", decoded)
	}
	if body := fake.last().body; body["scope"] != "request" || body["request_id"] != "req-9" || body["ttl"] != "30m" {
		t.Fatalf("inferred request scope body = %v", body)
	}
}

func TestApprovalTokenRequestRefusesMissingInputsBeforeTheServer(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	for name, args := range map[string][]string{
		"no actions": {"request", "--operation", "gmail.archive", "--reason", "x"},
		"no reason":  {"request", "--operation", "gmail.archive", "--actions", "approve"},
		"no scope":   {"request", "--actions", "approve", "--reason", "x"},
		"bad wait":   {"request", "--operation", "gmail.archive", "--actions", "approve", "--reason", "x", "--wait", "soon"},
		"bad flag":   {"request", "--operations", "gmail.archive"},
	} {
		if _, errOut, code := runApproval(t, env, "", args...); code != 2 || errOut == "" {
			t.Fatalf("%s: code=%d stderr=%q, want a usage error", name, code, errOut)
		}
	}
	if len(fake.calls) != 0 {
		t.Fatalf("a refused request reached the server: %+v", fake.calls)
	}
}

func TestApprovalTokenRequestWaitClaimsOnceZachApproves(t *testing.T) {
	fastClaimPolls(t)
	fake := newApprovalFake(t)
	fake.pending = 1
	env := approvalEnv(t, fake.srv.URL)
	out, errOut, code := runApproval(t, env, "", "request", "--provider", "gmail", "--actions", "approve", "--reason", "label the inbox", "--wait", "1m")
	if code != 0 {
		t.Fatalf("request --wait: code=%d stderr=%s", code, errOut)
	}
	if body := fake.calls[0].body; body["scope"] != "providers" || len(fake.calls) != 3 {
		t.Fatalf("body = %v, calls = %d (request, 202, 200)", body, len(fake.calls))
	}
	if !strings.Contains(out, "Claimed approval token "+atID) {
		t.Fatalf("stdout = %s", out)
	}
	if _, err := os.Stat(filepath.Join(atDir(env), atID+".token")); err != nil {
		t.Fatalf("token not saved: %v", err)
	}
}

func TestApprovalTokenRequestReadsTheReasonFromStdin(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	if _, errOut, code := runApproval(t, env, "triage from stdin\n", "request", "--scope", "all_standard", "--actions", "trim", "--reason", "-"); code != 0 {
		t.Fatalf("code=%d stderr=%s", code, errOut)
	}
	if body := fake.last().body; body["reason"] != "triage from stdin" || body["scope"] != "all_standard" {
		t.Fatalf("body = %v", body)
	}
}

func TestApprovalTokenClaimWaitPollsThenSavesTheTokenPrivately(t *testing.T) {
	fastClaimPolls(t)
	fake := newApprovalFake(t)
	fake.pending = 2
	env := approvalEnv(t, fake.srv.URL)
	claimPath := saveFile(t, atDir(env), atID+".claim", atClaim)
	out, errOut, code := runApproval(t, env, "", "claim", "abcd", "--wait", "1m")
	if code != 0 {
		t.Fatalf("claim: code=%d stderr=%s", code, errOut)
	}
	claims := 0
	for _, call := range fake.calls {
		if call.path == "/api/approval-token-requests/"+atID+"/claim" {
			claims++
			if call.auth != "Bearer "+atClient+":"+cliTestToken || call.body["claim_secret"] != atClaim {
				t.Fatalf("claim call = %+v", call)
			}
		}
	}
	if claims != 3 {
		t.Fatalf("claim calls = %d, want 202, 202, 200", claims)
	}
	tokenPath := filepath.Join(atDir(env), atID+".token")
	raw, err := os.ReadFile(tokenPath)
	if err != nil || strings.TrimSpace(string(raw)) != atToken {
		t.Fatalf("token file = %v", err)
	}
	assertMode(t, tokenPath, 0o600)
	if _, err := os.Stat(claimPath); !os.IsNotExist(err) {
		t.Fatalf("claim file still exists: %v", err)
	}
	for _, want := range []string{"Claimed approval token " + atID, "pdwat_" + atID + ")", "operations gmail.archive", "approvals    1/3", "mutations    4/40", "at most 10 mutations", "alice@example.com", "2026-12-20T11:05:00Z"} {
		if !strings.Contains(out, want) {
			t.Fatalf("claim summary missing %q:\n%s", want, out)
		}
	}
}

func TestApprovalTokenClaimJSONOmitsTheToken(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	saveFile(t, atDir(env), atID+".claim", atClaim)
	out, _, code := runApproval(t, env, "", "claim", atID, "--output", "json")
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(out), &decoded); err != nil {
		t.Fatal(err)
	}
	if _, ok := decoded["token"]; ok || decoded["token_file"] != filepath.Join(atDir(env), atID+".token") {
		t.Fatalf("json = %v", decoded)
	}
}

func TestApprovalTokenClaimWhilePendingExitsThreeAndKeepsTheSecret(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	fake.pending = 5
	env := approvalEnv(t, fake.srv.URL)
	claimPath := saveFile(t, atDir(env), atID+".claim", atClaim)
	out, _, code := runApproval(t, env, "", "claim", atID)
	if code != approvalExitPending || !strings.Contains(out, "still waiting for Zach") {
		t.Fatalf("code=%d out=%s", code, out)
	}
	if _, err := os.Stat(claimPath); err != nil {
		t.Fatalf("claim file removed while pending: %v", err)
	}
}

func TestApprovalTokenClaimDropsTheSecretOnATerminalRefusal(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		status   int
		message  string
		keepFile bool
	}{
		"denied":       {http.StatusForbidden, "Zach denied this approval token request", false},
		"expired":      {http.StatusConflict, "approval token request " + atID + " expired before Zach decided it", false},
		"wrong caller": {http.StatusForbidden, "only the token that asked for this approval token can claim it", true},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newApprovalFake(t)
			fake.claimErr, fake.claimMsg = tc.status, tc.message
			env := approvalEnv(t, fake.srv.URL)
			claimPath := saveFile(t, atDir(env), atID+".claim", atClaim)
			_, errOut, code := runApproval(t, env, "", "claim", atID, "--wait", "1m")
			if code != 1 || !strings.Contains(errOut, tc.message) {
				t.Fatalf("code=%d stderr=%s", code, errOut)
			}
			_, err := os.Stat(claimPath)
			if kept := err == nil; kept != tc.keepFile {
				t.Fatalf("claim file kept=%v, want %v", kept, tc.keepFile)
			}
		})
	}
}

func TestApprovalTokenClaimNamesTheSavedClaims(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	saveFile(t, atDir(env), atID+".claim", atClaim)
	saveFile(t, atDir(env), atOtherID+".claim", atClaim)
	if _, errOut, code := runApproval(t, env, "", "claim", "abcd"); code != 2 || !strings.Contains(errOut, atID) || !strings.Contains(errOut, atOtherID) {
		t.Fatalf("ambiguous prefix: code=%d stderr=%s", code, errOut)
	}
	if _, errOut, code := runApproval(t, env, "", "claim", "zzzz"); code != 2 || !strings.Contains(errOut, "saved: "+atID) {
		t.Fatalf("no match: code=%d stderr=%s", code, errOut)
	}
}

func TestApprovalTokenResolution(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	tokenAuth := "Bearer " + atClient + ":" + atToken
	otherAuth := "Bearer " + atClient + ":" + atOtherTok

	t.Run("the only saved token", func(t *testing.T) {
		env := approvalEnv(t, fake.srv.URL)
		saveFile(t, atDir(env), atID+".token", atToken)
		if _, errOut, code := runApproval(t, env, "", "status"); code != 0 || fake.last().auth != tokenAuth {
			t.Fatalf("code=%d auth=%q stderr=%s", code, fake.last().auth, errOut)
		}
	})
	t.Run("several saved tokens need --token", func(t *testing.T) {
		env := approvalEnv(t, fake.srv.URL)
		saveFile(t, atDir(env), atID+".token", atToken)
		saveFile(t, atDir(env), atOtherID+".token", atOtherTok)
		before := len(fake.calls)
		_, errOut, code := runApproval(t, env, "", "status")
		if code != 2 || !strings.Contains(errOut, atID) || !strings.Contains(errOut, atOtherID) || !strings.Contains(errOut, "--token") {
			t.Fatalf("ambiguous: code=%d stderr=%s", code, errOut)
		}
		if len(fake.calls) != before {
			t.Fatal("an ambiguous token reached the server")
		}
		if _, _, code := runApproval(t, env, "", "status", "--token", "abcdz"); code != 0 || fake.last().auth != otherAuth {
			t.Fatalf("--token prefix: code=%d auth=%q", code, fake.last().auth)
		}
		if _, _, code := runApproval(t, env, "", "status", "--token", atID); code != 0 || fake.last().auth != tokenAuth {
			t.Fatalf("--token id: code=%d auth=%q", code, fake.last().auth)
		}
		if _, errOut, code := runApproval(t, env, "", "status", "--token", "abcd"); code != 2 || !strings.Contains(errOut, "more than one") {
			t.Fatalf("--token ambiguous prefix: code=%d stderr=%s", code, errOut)
		}
	})
	t.Run("--token-file", func(t *testing.T) {
		env := approvalEnv(t, fake.srv.URL)
		saveFile(t, atDir(env), atID+".token", atToken)
		path := saveFile(t, t.TempDir(), "elsewhere", atOtherTok)
		if _, _, code := runApproval(t, env, "", "status", "--token-file", path); code != 0 || fake.last().auth != otherAuth {
			t.Fatalf("code=%d auth=%q", code, fake.last().auth)
		}
	})
	t.Run("PDW_APPROVAL_TOKEN wins", func(t *testing.T) {
		env := approvalEnv(t, fake.srv.URL)
		saveFile(t, atDir(env), atID+".token", atToken)
		env["PDW_APPROVAL_TOKEN"] = atOtherTok
		// No master secret is needed on the token surface.
		delete(env, "PDW_SECRET_TOKEN")
		if _, _, code := runApproval(t, env, "", "status", "--token", atID); code != 0 || fake.last().auth != otherAuth {
			t.Fatalf("code=%d auth=%q", code, fake.last().auth)
		}
	})
	t.Run("none saved", func(t *testing.T) {
		env := approvalEnv(t, fake.srv.URL)
		_, errOut, code := runApproval(t, env, "", "list")
		if code != 2 || !strings.Contains(errOut, "PDW_APPROVAL_TOKEN") {
			t.Fatalf("code=%d stderr=%s", code, errOut)
		}
	})
	t.Run("not an approval token", func(t *testing.T) {
		env := approvalEnv(t, fake.srv.URL)
		env["PDW_APPROVAL_TOKEN"] = cliTestToken
		_, errOut, code := runApproval(t, env, "", "status")
		if code != 2 || strings.Contains(errOut, cliTestToken) {
			t.Fatalf("code=%d stderr=%s", code, errOut)
		}
	})
}

func TestApprovalTokenSurfaceCommands(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	tokenPath := saveFile(t, atDir(env), atID+".token", atToken)
	tokenAuth := "Bearer " + atClient + ":" + atToken

	expect := func(t *testing.T, method, path, query string, body map[string]any) {
		t.Helper()
		call := fake.last()
		if call.method != method || call.path != path || call.query != query || call.auth != tokenAuth {
			t.Fatalf("call = %+v, want %s %s?%s", call, method, path, query)
		}
		got, _ := json.Marshal(call.body)
		want, _ := json.Marshal(body)
		if body == nil {
			want = []byte("null")
		}
		if string(got) != string(want) {
			t.Fatalf("%s body = %s, want %s", path, got, want)
		}
	}

	out, _, code := runApproval(t, env, "", "status")
	if code != 0 || !strings.Contains(out, "Approval token "+atID+" (pdwat_"+atID+"): active") || !strings.Contains(out, "approvals    1/3") {
		t.Fatalf("status: code=%d\n%s", code, out)
	}
	expect(t, http.MethodGet, "/api/approval-token", "", nil)

	out, _, code = runApproval(t, env, "", "list", "--eligible", "--status", "pending_review,approved", "--limit", "5")
	if code != 0 || !strings.Contains(out, atRequestID) || !strings.Contains(out, "ineligible: operation gmail.send_email is not in this grant") {
		t.Fatalf("list: code=%d\n%s", code, out)
	}
	expect(t, http.MethodGet, "/api/approval-token/requests", "eligible=true&limit=5&status=pending_review%2Capproved", nil)

	out, _, code = runApproval(t, env, "", "show", atRequestID, "--limit", "1")
	if code != 0 || !strings.Contains(out, "revision 4") || !strings.Contains(out, "mut-1 pending_review gmail.archive [alice@example.com]") || !strings.Contains(out, "--offset 1") {
		t.Fatalf("show: code=%d\n%s", code, out)
	}
	expect(t, http.MethodGet, "/api/approval-token/requests/"+atRequestID, "limit=1", nil)

	out, _, code = runApproval(t, env, "", "approve", atRequestID, "--expected-revision", "4")
	if code != 0 || !strings.Contains(out, "Approved request "+atRequestID+": now approved") || !strings.Contains(out, "approvals 1/3") {
		t.Fatalf("approve: code=%d\n%s", code, out)
	}
	expect(t, http.MethodPost, "/api/approval-token/requests/"+atRequestID+"/approve", "", map[string]any{"expected_revision": 4})

	_, errOut, code := runApproval(t, env, "", "approve", atRequestID, "--expected-revision", "3")
	if code != 1 || !strings.Contains(errOut, "http 409: request revision moved") {
		t.Fatalf("stale approve: code=%d stderr=%s", code, errOut)
	}

	if _, errOut, code := runApproval(t, env, "", "reject", atRequestID); code != 2 || !strings.Contains(errOut, "--reason") {
		t.Fatalf("reject without reason: code=%d stderr=%s", code, errOut)
	}
	out, _, code = runApproval(t, env, "not what Zach wants\n", "reject", atRequestID, "--reason", "-")
	if code != 0 || !strings.Contains(out, "Rejected request") {
		t.Fatalf("reject: code=%d\n%s", code, out)
	}
	expect(t, http.MethodPost, "/api/approval-token/requests/"+atRequestID+"/reject", "", map[string]any{"reason": "not what Zach wants"})

	if _, _, code = runApproval(t, env, "", "remove", atRequestID, "mut-1", "--expected-revision", "4"); code != 0 {
		t.Fatalf("remove: code=%d", code)
	}
	expect(t, http.MethodPost, "/api/approval-token/requests/"+atRequestID+"/mutations/mut-1/remove", "", map[string]any{"expected_revision": 4})
	if out, _, code = runApproval(t, env, "", "restore", atRequestID, "mut-1"); code != 0 || !strings.Contains(out, "Restored mutation mut-1") {
		t.Fatalf("restore: code=%d\n%s", code, out)
	}
	expect(t, http.MethodPost, "/api/approval-token/requests/"+atRequestID+"/mutations/mut-1/restore", "", map[string]any{})

	if out, _, code = runApproval(t, env, "", "cancel", atRequestID, "--reason", "superfluous"); code != 0 || !strings.Contains(out, "Cancelled request") {
		t.Fatalf("cancel: code=%d\n%s", code, out)
	}
	expect(t, http.MethodPost, "/api/approval-token/requests/"+atRequestID+"/cancel", "", map[string]any{"reason": "superfluous"})

	if _, errOut, code = runApproval(t, env, "", "supersede", atRequestID); code != 2 || !strings.Contains(errOut, "--by") {
		t.Fatalf("supersede without --by: code=%d stderr=%s", code, errOut)
	}
	if _, _, code = runApproval(t, env, "", "supersede", atRequestID, "--by", "req-0002", "--expected-revision", "4"); code != 0 {
		t.Fatalf("supersede: code=%d", code)
	}
	expect(t, http.MethodPost, "/api/approval-token/requests/"+atRequestID+"/supersede", "", map[string]any{"expected_revision": 4, "superseded_by": "req-0002"})

	out, _, code = runApproval(t, env, "", "status", "--output", "json")
	var decoded map[string]any
	if code != 0 || json.Unmarshal([]byte(out), &decoded) != nil || decoded["approval_token"] == nil {
		t.Fatalf("status json: code=%d\n%s", code, out)
	}

	out, _, code = runApproval(t, env, "", "revoke")
	if code != 0 || !strings.Contains(out, "Revoked approval token "+atID) || !strings.Contains(out, tokenPath) {
		t.Fatalf("revoke: code=%d\n%s", code, out)
	}
	expect(t, http.MethodPost, "/api/approval-token/revoke", "", nil)
	if _, err := os.Stat(tokenPath); !os.IsNotExist(err) {
		t.Fatalf("revoke left the token file: %v", err)
	}
}

func TestApprovalTokenRefusedTokenSaysSo(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	env["PDW_APPROVAL_TOKEN"] = "pdwat_" + atID + "_" + strings.Repeat("9", 64)
	_, errOut, code := runApproval(t, env, "", "status")
	if code != 1 || !strings.Contains(errOut, "http 401: invalid approval token") || !strings.Contains(errOut, "pdw approval-token request") {
		t.Fatalf("code=%d stderr=%s", code, errOut)
	}
	if strings.Contains(errOut, strings.Repeat("9", 64)) {
		t.Fatal("the refused token was printed")
	}
}

func TestApprovalTokenAdminUsesTheLogin(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	static := "Bearer " + atClient + ":" + cliTestToken
	out, errOut, code := runApproval(t, env, "", "admin", "list", "--status", "pending,active", "--limit", "10")
	if code != 0 || !strings.Contains(out, atID) || !strings.Contains(out, "operations gmail.archive") || !strings.Contains(out, "1/3") {
		t.Fatalf("admin list: code=%d stderr=%s\n%s", code, errOut, out)
	}
	if call := fake.last(); call.path != "/api/mutations/approval-tokens" || call.query != "limit=10&status=pending%2Cactive" || call.auth != static {
		t.Fatalf("admin list call = %+v", call)
	}
	out, _, code = runApproval(t, env, "", "admin", "revoke", atID, "--reason", "done")
	if code != 0 || !strings.Contains(out, "Revoked approval token "+atID) {
		t.Fatalf("admin revoke: code=%d\n%s", code, out)
	}
	if call := fake.last(); call.method != http.MethodPost || call.path != "/api/mutations/approval-tokens/"+atID+"/revoke" || call.auth != static || call.body["reason"] != "done" {
		t.Fatalf("admin revoke call = %+v", call)
	}
	delete(env, "PDW_SECRET_TOKEN")
	if _, errOut, code := runApproval(t, env, "", "admin", "list"); code != 2 || !strings.Contains(errOut, "bearer token") {
		t.Fatalf("admin without a login: code=%d stderr=%s", code, errOut)
	}
}

func TestApprovalTokenUsage(t *testing.T) {
	t.Parallel()
	out, _, code := runApproval(t, map[string]string{}, "", "--help")
	if code != 0 || !strings.HasPrefix(out, "usage: pdw approval-token") {
		t.Fatalf("--help: code=%d out=%.80q", code, out)
	}
	if _, errOut, code := runApproval(t, map[string]string{}, ""); code != 2 || !strings.Contains(errOut, "usage: pdw approval-token") {
		t.Fatalf("bare: code=%d", code)
	}
	if _, errOut, code := runApproval(t, map[string]string{"HOME": t.TempDir()}, "", "frobnicate"); code != 2 || !strings.Contains(errOut, "unknown subcommand") {
		t.Fatalf("unknown: code=%d stderr=%s", code, errOut)
	}
}

func TestEnsurePrivateDirRefusesSymlinks(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	real := filepath.Join(base, "elsewhere")
	if err := os.Mkdir(real, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "approval-tokens")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	if err := ensurePrivateDir(link); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("symlinked dir: %v", err)
	}
	if _, err := writeSecretFile(link, "x.json", "secret"); err == nil {
		t.Fatal("wrote a secret through a symlink")
	}
	if entries, _ := os.ReadDir(real); len(entries) != 0 {
		t.Fatalf("secret landed behind the link: %v", entries)
	}
	fresh := filepath.Join(base, "fresh")
	if err := ensurePrivateDir(fresh); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Lstat(fresh); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("fresh dir %v %v", info, err)
	}
}

func TestReasonFileMustBeSmallText(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	if got, err := readReasonArg("@"+write("ok.txt", []byte("tidy the inbox\n")), nil); err != nil || got != "tidy the inbox" {
		t.Fatalf("ok file: %q %v", got, err)
	}
	if _, err := readReasonArg("@"+write("big.txt", []byte(strings.Repeat("a", 4097))), nil); err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Fatalf("oversized file: %v", err)
	}
	if _, err := readReasonArg("@"+write("exact.txt", []byte(strings.Repeat("a", 4096))), nil); err != nil {
		t.Fatalf("4 KiB file: %v", err)
	}
	if _, err := readReasonArg("@"+write("bin.dat", []byte("reason\x00more")), nil); err == nil || !strings.Contains(err.Error(), "NUL") {
		t.Fatalf("binary file: %v", err)
	}
}

func TestApprovalTokenRequestAsksForAutoApproveAndEscalatedPayloads(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	out, errOut, code := runApproval(t, env, "", "request",
		"--operation", "contacts.batch_mutation,apple_notes.create_note", "--allow-high-risk-payload", "contacts.batch_mutation",
		"--actions", "auto_approve", "--ttl", "1h", "--reason", "update 15 contacts")
	if code != 0 {
		t.Fatalf("request: code=%d stderr=%s", code, errOut)
	}
	body := fake.last().body
	if body["scope"] != "operations" || strings.Join(stringsOf(body["actions"]), ",") != "auto_approve" ||
		strings.Join(stringsOf(body["high_risk_operations"]), ",") != "contacts.batch_mutation" {
		t.Fatalf("request body = %v", body)
	}
	for _, want := range []string{"auto_approve: once Zach approves and you claim it, each propose_mutation", "approval-token:" + atID, "escalated payloads of contacts.batch_mutation"} {
		if !strings.Contains(errOut, want) {
			t.Fatalf("stderr missing %q:\n%s", want, errOut)
		}
	}
	if !strings.Contains(out, "pdw approval-token claim "+atID) {
		t.Fatalf("stdout = %s", out)
	}

	// A plain review ask says nothing about either.
	_, errOut, code = runApproval(t, env, "", "request", "--operation", "gmail.archive", "--actions", "approve", "--reason", "triage")
	if code != 0 || strings.Contains(errOut, "auto_approve") || strings.Contains(errOut, "escalated payloads") {
		t.Fatalf("review ask: code=%d stderr=%s", code, errOut)
	}
}

func TestApprovalTokenStatusShowsAutoApproveAndEscalatedPayloads(t *testing.T) {
	t.Parallel()
	var w strings.Builder
	token := approvalTokenView{ID: atID, EffectiveStatus: "active", DecidedAt: new(string), Granted: approvalGrantView{
		Spec:        approvalSpecView{Scope: "operations", Operations: []string{"calendar.create_event"}, HighRiskOperations: []string{"calendar.create_event"}},
		Actions:     []string{"auto_approve"},
		HighRisk:    []string{"calendar.create_event"},
		AutoApprove: true,
	}}
	printApprovalToken(&w, token)
	for _, want := range []string{"actions      auto_approve", "auto approve your own proposals inside this grant land approved", "payloads     escalated payloads of calendar.create_event"} {
		if !strings.Contains(w.String(), want) {
			t.Fatalf("status missing %q:\n%s", want, w.String())
		}
	}
}

func TestApprovalTokenRequestLimitsTargets(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	ask := []string{"request", "--operation", "gmail.send_email", "--actions", "auto_approve", "--reason", "one person"}
	_, errOut, code := runApproval(t, env, "", append(ask,
		"--allow", "gmail.send_email:recipient=user@example.com", "--allow", "gmail.send_email:recipient=Last, First <a=b@example.com>",
		"--allow", "slack.send_message:conversation=C0123456789")...)
	if code != 0 {
		t.Fatalf("request: code=%d stderr=%s", code, errOut)
	}
	got, _ := json.Marshal(fake.last().body["constraints"])
	want, _ := json.Marshal(map[string]any{
		"gmail.send_email":   map[string]any{"recipient": []string{"user@example.com", "Last, First <a=b@example.com>"}},
		"slack.send_message": map[string]any{"conversation": []string{"C0123456789"}},
	})
	if string(got) != string(want) {
		t.Fatalf("constraints = %s, want %s", got, want)
	}
	if strings.Contains(errOut, "ANY recipient") {
		t.Fatalf("a limited ask was warned about: %s", errOut)
	}

	_, errOut, code = runApproval(t, env, "", ask...)
	if _, sent := fake.last().body["constraints"]; code != 0 || sent || !strings.Contains(errOut, "Send email to ANY recipient") || !strings.Contains(errOut, "--allow") {
		t.Fatalf("an unlimited ask: code=%d sent=%v stderr=%s", code, sent, errOut)
	}

	calls := len(fake.calls)
	for _, bad := range []string{"gmail.send_email", "gmail.send_email=user@example.com", "gmail.send_email:recipient", "gmail.send_email:recipient=", ":recipient=x", "gmail.send_email:=x"} {
		if _, errOut, code := runApproval(t, env, "", append(ask, "--allow", bad)...); code != 2 || !strings.Contains(errOut, "OPERATION:DIMENSION=VALUE") {
			t.Fatalf("--allow %q: code=%d stderr=%q", bad, code, errOut)
		}
	}
	if len(fake.calls) != calls {
		t.Fatal("a malformed --allow reached the server")
	}
}

func TestApprovalTokenStatusShowsItsTargets(t *testing.T) {
	t.Parallel()
	var w strings.Builder
	printApprovalToken(&w, approvalTokenView{ID: atID, EffectiveStatus: "active", DecidedAt: new(string), Granted: approvalGrantView{
		Spec:        approvalSpecView{Scope: "operations", Operations: []string{"android_messages.send_message"}},
		TargetLines: []approvalTargetLine{{Kind: "only", Text: "Send texts, only to +1 555 555 0123"}},
	}})
	if !strings.Contains(w.String(), "targets      Send texts, only to +1 555 555 0123\n") {
		t.Fatalf("status:\n%s", w.String())
	}
}

func stringsOf(v any) []string {
	var out []string
	items, _ := v.([]any)
	for _, item := range items {
		out = append(out, item.(string))
	}
	return out
}

func TestApprovalTokenWithdrawRemovesClaimAndValidatesReason(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	dir := filepath.Join(env["XDG_CONFIG_HOME"], "pdw", "approval-tokens")
	claimPath, err := writeSecretFile(dir, atID+approvalClaimFileExt, atClaim)
	if err != nil {
		t.Fatal(err)
	}

	// Missing --reason fails locally before calling the server.
	_, errOut, code := runApproval(t, env, "", "withdraw", atID)
	if code != 2 || !strings.Contains(errOut, "--reason is required") {
		t.Fatalf("missing reason: code=%d stderr=%s", code, errOut)
	}

	// Withdraw by unique prefix with --replaced-by deletes local .claim file.
	out, errOut, code := runApproval(t, env, "", "withdraw", atID[:8], "--reason", "replaced by longer TTL", "--replaced-by", atOtherID)
	if code != 0 {
		t.Fatalf("withdraw: code=%d stderr=%s", code, errOut)
	}
	call := fake.last()
	if call.path != "/api/approval-token-requests/"+atID+"/withdraw" || call.body["reason"] != "replaced by longer TTL" || call.body["replaced_by_token_id"] != atOtherID {
		t.Fatalf("withdraw call = %+v", call)
	}
	if _, err := os.Stat(claimPath); !os.IsNotExist(err) {
		t.Fatalf("expected %s removed, stat err = %v", claimPath, err)
	}
	if !strings.Contains(out, "Withdrew approval token request "+atID) {
		t.Fatalf("stdout = %s", out)
	}
}

func TestApprovalTokenRequestReplacesSendsFieldsAndCleansOldClaim(t *testing.T) {
	t.Parallel()
	fake := newApprovalFake(t)
	env := approvalEnv(t, fake.srv.URL)
	dir := filepath.Join(env["XDG_CONFIG_HOME"], "pdw", "approval-tokens")
	oldClaimPath, err := writeSecretFile(dir, atOtherID+approvalClaimFileExt, "pdwac_"+atOtherID+"_0000")
	if err != nil {
		t.Fatal(err)
	}

	// --replaces without --replaces-reason is refused locally.
	_, errOut, code := runApproval(t, env, "", "request", "--operation", "gmail.archive", "--actions", "auto_approve", "--ttl", "30d", "--reason", "longer TTL", "--replaces", atOtherID)
	if code != 2 || !strings.Contains(errOut, "--replaces-reason is required") {
		t.Fatalf("missing replaces-reason: code=%d stderr=%s", code, errOut)
	}

	out, errOut, code := runApproval(t, env, "", "request",
		"--operation", "gmail.archive", "--actions", "auto_approve", "--ttl", "30d", "--reason", "longer TTL",
		"--replaces", atOtherID, "--replaces-reason", "superseding 14d ask with 30d")
	if code != 0 {
		t.Fatalf("request --replaces: code=%d stderr=%s", code, errOut)
	}
	body := fake.last().body
	if body["replaces_token_id"] != atOtherID || body["replaces_reason"] != "superseding 14d ask with 30d" {
		t.Fatalf("request body = %v", body)
	}
	if _, err := os.Stat(oldClaimPath); !os.IsNotExist(err) {
		t.Fatalf("expected old claim %s removed, stat err = %v", oldClaimPath, err)
	}
	if !strings.Contains(out, "Replaced approval token request "+atOtherID+" (now withdrawn).") {
		t.Fatalf("stdout = %s", out)
	}
}
