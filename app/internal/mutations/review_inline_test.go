package mutations

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps/mcpappstest"
)

// fakeCredentials stands in for auth.Service.AuthenticateCredential.
func fakeCredentials(_ *http.Request, credential string) (auth.Principal, error) {
	_, token, _ := strings.Cut(credential, ":")
	switch token {
	case "reviewer-token":
		return auth.Principal{Scope: auth.ScopeReviewer, TokenID: "rev", ClientName: "inline-review"}, nil
	case "master-secret":
		return auth.Principal{Scope: auth.ScopeRoot, ClientName: "web"}, nil
	case "agent-token":
		return auth.Principal{Scope: auth.ScopeAgent, TokenID: "agt", ClientName: "agent"}, nil
	case "full-token":
		return auth.Principal{Scope: auth.ScopeFull, TokenID: "full", ClientName: "host-cli"}, nil
	}
	return auth.Principal{}, auth.ErrUnknownToken
}

func newInlineServer(t *testing.T, requests ...Request) (*httptest.Server, *apiFakeStore) {
	t.Helper()
	store := newAPIFakeStore(requests...)
	service := NewService(store, Config{BaseURL: "https://pdw.example.test"})
	mux := http.NewServeMux()
	service.RegisterInlineReview(mux, fakeCredentials)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, store
}

type inlineCall struct {
	method, path, origin, cookie, bearer string
	form                                 url.Values
}

func (c inlineCall) do(t *testing.T, srv *httptest.Server) (*http.Response, string) {
	t.Helper()
	var body *strings.Reader
	if c.form != nil {
		body = strings.NewReader(c.form.Encode())
	} else {
		body = strings.NewReader("")
	}
	req, _ := http.NewRequest(c.method, srv.URL+c.path, body)
	if c.form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if c.origin != "" {
		req.Header.Set("Origin", c.origin)
	}
	if c.cookie != "" {
		req.AddCookie(&http.Cookie{Name: InlineReviewCookie, Value: c.cookie})
	}
	if c.bearer != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearer)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw := new(strings.Builder)
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		raw.Write(buf[:n])
		if err != nil {
			break
		}
	}
	return resp, raw.String()
}

func cookieFor(credential string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(credential))
}

var csrfPattern = regexp.MustCompile(`csrf: "([^"]*)"`)

func pageCSRF(t *testing.T, html string) string {
	t.Helper()
	match := csrfPattern.FindStringSubmatch(html)
	if match == nil {
		t.Fatalf("no csrf field in page:\n%s", html)
	}
	return match[1]
}

func TestInlineSignInTakesOnlyAReviewerCredential(t *testing.T) {
	srv, _ := newInlineServer(t)
	path := InlineReviewPath + "/session"
	for _, c := range []struct {
		token  string
		status int
	}{
		{"agent-token", http.StatusForbidden},
		{"x:agent-token", http.StatusForbidden},
		{"full-token", http.StatusForbidden},
		{"nope", http.StatusUnauthorized},
		{"", http.StatusBadRequest},
	} {
		resp, body := inlineCall{method: http.MethodPost, path: path, origin: "null", form: url.Values{"token": {c.token}}}.do(t, srv)
		if resp.StatusCode != c.status || len(resp.Cookies()) != 0 {
			t.Fatalf("%q: %d %s cookies=%v", c.token, resp.StatusCode, body, resp.Cookies())
		}
	}
	resp, body := inlineCall{method: http.MethodPost, path: path, origin: "null", form: url.Values{"token": {"reviewer-token"}}}.do(t, srv)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("reviewer sign-in: %d %s", resp.StatusCode, body)
	}
	set := resp.Header.Get("Set-Cookie")
	for _, attr := range []string{InlineReviewCookie + "=" + cookieFor("inline-review:reviewer-token"), "Path=/mutation-review/inline/", "HttpOnly", "Secure", "SameSite=None", "Partitioned"} {
		if !strings.Contains(set, attr) {
			t.Fatalf("cookie lacks %s: %s", attr, set)
		}
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "null" || resp.Header.Get("Access-Control-Allow-Credentials") != "true" {
		t.Fatalf("a sandboxed frame cannot read the answer: %v", resp.Header)
	}
	// From any other site, refused before the credential is looked at.
	for _, origin := range []string{"", "https://evil.example"} {
		resp, _ := inlineCall{method: http.MethodPost, path: path, origin: origin, form: url.Values{"token": {"reviewer-token"}}}.do(t, srv)
		if resp.StatusCode != http.StatusForbidden || len(resp.Cookies()) != 0 {
			t.Fatalf("origin %q signed in: %d", origin, resp.StatusCode)
		}
	}
}

func TestInlinePageCarriesCSRFOnlyForASignedInReviewer(t *testing.T) {
	srv, _ := newInlineServer(t, reviewAppRequest())
	path := InlineReviewPath + "/requests/req-1"

	resp, html := inlineCall{method: http.MethodGet, path: path}.do(t, srv)
	if resp.StatusCode != http.StatusOK || !strings.Contains(html, `state: "signed_out"`) || pageCSRF(t, html) != "" || strings.Contains(html, "Reply to the venue") {
		t.Fatalf("signed out page: %d\n%s", resp.StatusCode, html)
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("the page must never be CORS-readable")
	}
	csp := resp.Header.Get("Content-Security-Policy")
	if !strings.Contains(csp, "connect-src https://pdw.example.test;") || !strings.Contains(csp, "default-src 'none'") || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("headers: %v", resp.Header)
	}
	if _, html := (inlineCall{method: http.MethodGet, path: path + "?after_sign_in=1"}).do(t, srv); !strings.Contains(html, `state: "blocked"`) {
		t.Fatalf("a sign-in the browser did not keep reads as blocked:\n%s", html)
	}
	// An agent's credential, in the cookie or the header, is signed out.
	for _, c := range []inlineCall{{cookie: cookieFor("x:agent-token")}, {bearer: "x:master-secret"}, {cookie: "not base64!"}} {
		c.method, c.path = http.MethodGet, path
		if _, html := c.do(t, srv); !strings.Contains(html, `state: "signed_out"`) {
			t.Fatalf("%+v is not signed out", c)
		}
	}

	resp, html = inlineCall{method: http.MethodGet, path: path, cookie: cookieFor("inline-review:reviewer-token")}.do(t, srv)
	if resp.StatusCode != http.StatusOK || !strings.Contains(html, `state: "ready"`) || !regexp.MustCompile(`pending:\s*true`).MatchString(html) || !strings.Contains(html, "Reply to the venue") {
		t.Fatalf("ready page:\n%s", html)
	}
	if got, want := pageCSRF(t, html), inlineCSRF(cookieFor("inline-review:reviewer-token"), "req-1"); got != want || got == "" {
		t.Fatalf("csrf %q want %q", got, want)
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("the signed-in page must never be CORS-readable")
	}
}

func TestInlineApproveAndRejectNeedTheReviewerCookieAndCSRF(t *testing.T) {
	other := reviewAppRequest()
	other.ID = "req-2"
	srv, store := newInlineServer(t, reviewAppRequest(), other)
	reviewer := cookieFor("inline-review:reviewer-token")
	csrf := inlineCSRF(reviewer, "req-1")
	approve := InlineReviewPath + "/requests/req-1/approve"

	for name, c := range map[string]struct {
		call   inlineCall
		status int
	}{
		"no auth":                 {inlineCall{origin: "null", form: url.Values{"csrf": {csrf}}}, http.StatusUnauthorized},
		"agent bearer, no cookie": {inlineCall{origin: "null", bearer: "x:agent-token", form: url.Values{"csrf": {csrf}}}, http.StatusUnauthorized},
		"reviewer bearer header":  {inlineCall{origin: "null", bearer: "x:reviewer-token", form: url.Values{"csrf": {csrf}}}, http.StatusUnauthorized},
		"agent token in cookie":   {inlineCall{origin: "null", cookie: cookieFor("x:agent-token"), form: url.Values{"csrf": {inlineCSRF(cookieFor("x:agent-token"), "req-1")}}}, http.StatusForbidden},
		"full token in cookie":    {inlineCall{origin: "null", cookie: cookieFor("x:full-token"), form: url.Values{"csrf": {inlineCSRF(cookieFor("x:full-token"), "req-1")}}}, http.StatusForbidden},
		"no csrf":                 {inlineCall{origin: "null", cookie: reviewer, form: url.Values{}}, http.StatusForbidden},
		"another request's csrf":  {inlineCall{origin: "null", cookie: reviewer, form: url.Values{"csrf": {inlineCSRF(reviewer, "req-2")}}}, http.StatusForbidden},
		"foreign origin":          {inlineCall{origin: "https://evil.example", cookie: reviewer, form: url.Values{"csrf": {csrf}}}, http.StatusForbidden},
		"no origin":               {inlineCall{cookie: reviewer, form: url.Values{"csrf": {csrf}}}, http.StatusForbidden},
	} {
		c.call.method, c.call.path = http.MethodPost, approve
		resp, body := c.call.do(t, srv)
		if resp.StatusCode != c.status {
			t.Errorf("%s: %d %s", name, resp.StatusCode, body)
		}
	}
	if len(store.approved) != 0 {
		t.Fatalf("approved without a reviewer: %v", store.approved)
	}

	resp, body := inlineCall{method: http.MethodPost, path: approve, origin: "null", cookie: reviewer, form: url.Values{"csrf": {csrf}}}.do(t, srv)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, `"status":"approved"`) || resp.Header.Get("Access-Control-Allow-Origin") != "null" {
		t.Fatalf("approve: %d %s %v", resp.StatusCode, body, resp.Header)
	}
	if len(store.approved) != 1 || store.approved[0] != "req-1" || store.actors[0] != "app:inline" {
		t.Fatalf("approved %v by %v", store.approved, store.actors)
	}
	// A second approve is a state conflict, not a repeat.
	if resp, _ := (inlineCall{method: http.MethodPost, path: approve, origin: "null", cookie: reviewer, form: url.Values{"csrf": {csrf}}}).do(t, srv); resp.StatusCode != http.StatusConflict {
		t.Fatalf("second approve: %d", resp.StatusCode)
	}

	// Reject, from PDW's own origin (a host that frames without a sandbox),
	// by the master secret, with the reviewer's reason.
	master := cookieFor("web:master-secret")
	resp, body = inlineCall{method: http.MethodPost, path: InlineReviewPath + "/requests/req-2/reject", origin: "https://pdw.example.test", cookie: master, form: url.Values{"csrf": {inlineCSRF(master, "req-2")}, "reason": {"wrong recipient"}}}.do(t, srv)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, `"status":"rejected"`) || store.rejected["req-2"] != "wrong recipient" || resp.Header.Get("Access-Control-Allow-Origin") != "https://pdw.example.test" {
		t.Fatalf("reject: %d %s %v", resp.StatusCode, body, store.rejected)
	}

	// Signing out clears the cookie.
	resp, _ = inlineCall{method: http.MethodPost, path: InlineReviewPath + "/session/sign-out", origin: "null", cookie: reviewer}.do(t, srv)
	if resp.StatusCode != http.StatusOK || !strings.Contains(resp.Header.Get("Set-Cookie"), "Max-Age=0") {
		t.Fatalf("sign-out: %d %v", resp.StatusCode, resp.Header)
	}
}

// The frame's own script in a mock host: a signed-in reviewer approves in
// two steps (approve, then confirm), the POST carries the page's CSRF token
// and nothing else that authorizes it, and the parent view hears "decided".
func TestInlineFrameApprovesInTwoStepsAndTellsTheView(t *testing.T) {
	srv, _ := newInlineServer(t, reviewAppRequest())
	_, html := inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-1", cookie: cookieFor("inline-review:reviewer-token")}.do(t, srv)
	data, _ := json.Marshal(map[string]any{"csrf": pageCSRF(t, html)})
	mcpappstest.Run(t, html, data, `
const posts = [];
const f = mount(html, { globals: {
  location: { pathname: "/mutation-review/inline/requests/req-1", replace() {} },
  URLSearchParams,
  fetch: async (path, init) => { posts.push({ path, init, body: String(init.body) }); return { ok: true, status: 200, json: async () => ({ status: "approved" }) }; },
} });
const box = f.document.getElementById("box");
const find = (label) => { const walk = (n) => n.textContent === label && n.tagName === "BUTTON" ? n : n.children.map(walk).find(Boolean); return walk(box); };
const ready = await f.next((m) => m.source === "pdw-inline-review" && m.state === "ready", "ready");
if (ready.requestId !== "req-1") fail("ready " + JSON.stringify(ready));
find("Approve").click();
if (posts.length) fail("approved on the first click");
const confirm = find("Confirm approve: it runs");
if (!confirm) fail("no confirmation step");
confirm.click();
if (!confirm.disabled) fail("the confirm button stayed enabled while submitting");
const decided = await f.next((m) => m.state === "decided", "decided");
if (decided.status !== "approved") fail("decided " + JSON.stringify(decided));
if (posts.length !== 1 || posts[0].path !== "/mutation-review/inline/requests/req-1/approve" || posts[0].init.credentials !== "include") fail("posts " + JSON.stringify(posts));
const sent = new URLSearchParams(posts[0].body);
if (sent.get("csrf") !== data.csrf || [...sent.keys()].length !== 1) fail("body " + posts[0].body);
if (posts[0].init.headers) fail("the frame sent headers of its own");
`)
}
