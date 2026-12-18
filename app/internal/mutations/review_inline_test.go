package mutations

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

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

func samplePrintRequest(id, status string) (Request, []byte) {
	pdf := []byte("%PDF-1.4\n1 0 obj\n<<>>\nendobj\ntrailer\n<<>>\n%%EOF\n")
	sum := sha256.Sum256(pdf)
	encoded := base64.StdEncoding.EncodeToString(pdf)
	return Request{
		ID:            id,
		Status:        status,
		Title:         "Print reading packet",
		MutationCount: 1,
		Mutations: []Mutation{{
			ID:        "mut-print-1",
			RequestID: id,
			Provider:  PrinterProvider,
			Operation: PrinterPrintDocumentOperation,
			Account:   PrinterAccount,
			Status:    status,
			Payload: map[string]any{
				"filename":     "reading.pdf",
				"content_type": "application/pdf",
				"data_base64":  encoded,
				"size_bytes":   len(pdf),
				"sha256":       hex.EncodeToString(sum[:]),
				"page_count":   6,
				"copies":       1,
				"sides":        PrintLongEdge,
			},
			Preview: map[string]any{
				"print_document": map[string]any{
					"filename":   "reading.pdf",
					"page_count": 6,
					"copies":     1,
					"sides":      PrintLongEdge,
				},
			},
		}},
	}, pdf
}

func newInlineServerWithSigner(t *testing.T, now func() time.Time, requests ...Request) (*httptest.Server, *apiFakeStore, *auth.Service) {
	t.Helper()
	store := newAPIFakeStore(requests...)
	signer := auth.NewService([]byte("test-inline-pdf-secret"), now)
	service := NewService(store, Config{BaseURL: "https://pdw.example.test", Now: now})
	service.SetPrintDocumentSigner(signer)
	mux := http.NewServeMux()
	service.RegisterInlineReview(mux, fakeCredentials)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, store, signer
}

func TestInlinePageIncludesPrintDocumentLinkOnlyWhenSignedIn(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	req, _ := samplePrintRequest("req-print", StatusPendingReview)
	srv, _, _ := newInlineServerWithSigner(t, func() time.Time { return now }, req)
	path := InlineReviewPath + "/requests/req-print"

	// Signed out: never leaks the filename or signed URL.
	_, signedOutHTML := inlineCall{method: http.MethodGet, path: path}.do(t, srv)
	if strings.Contains(signedOutHTML, "reading.pdf") || strings.Contains(signedOutHTML, "/pdf") {
		t.Fatalf("signed-out page leaked print document:\n%s", signedOutHTML)
	}

	// Signed in: includes a signed inline PDF link.
	_, readyHTML := inlineCall{method: http.MethodGet, path: path, cookie: cookieFor("inline-review:reviewer-token")}.do(t, srv)
	if !strings.Contains(readyHTML, "reading.pdf") {
		t.Fatalf("signed-in page missing print document filename:\n%s", readyHTML)
	}
	if !strings.Contains(readyHTML, InlineReviewPath+"/requests/req-print/mutations/mut-print-1/pdf?exp=") || !strings.Contains(readyHTML, `\u0026sig=`) {
		t.Fatalf("signed-in page missing signed PDF URL:\n%s", readyHTML)
	}
}

func TestInlinePrintDocumentEndpointSecurityAndHeaders(t *testing.T) {
	currentTime := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	now := func() time.Time { return currentTime }
	pendingReq, pdfBytes := samplePrintRequest("req-print", StatusPendingReview)
	approvedReq, _ := samplePrintRequest("req-approved", "approved")
	emailReq := reviewAppRequest()
	emailReq.Mutations[0].ID = "mut-email-1"

	srv, _, signer := newInlineServerWithSigner(t, now, pendingReq, approvedReq, emailReq)
	pdfPath := InlineReviewPath + "/requests/req-print/mutations/mut-print-1/pdf"
	reviewer := cookieFor("inline-review:reviewer-token")

	// Signed URL works without any cookie (external browser from T3).
	exp := currentTime.Add(time.Hour)
	sig := signer.SignObjectDownload(printDocumentSignPrefix+"req-print", "mut-print-1", exp)
	signedPath := pdfPath + "?exp=" + url.QueryEscape(strconv.FormatInt(exp.Unix(), 10)) + "&sig=" + url.QueryEscape(sig)

	resp, body := inlineCall{method: http.MethodGet, path: signedPath}.do(t, srv)
	if resp.StatusCode != http.StatusOK || body != string(pdfBytes) {
		t.Fatalf("signed GET: status=%d len=%d want=%d body=%q", resp.StatusCode, len(body), len(pdfBytes), body)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/pdf" {
		t.Fatalf("Content-Type = %q, want application/pdf", got)
	}
	if got := resp.Header.Get("Content-Disposition"); !strings.HasPrefix(got, "inline;") || !strings.Contains(got, "reading.pdf") {
		t.Fatalf("Content-Disposition = %q, want inline with reading.pdf", got)
	}
	if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q", got)
	}
	if got := resp.Header.Get("Cache-Control"); got != "private, no-store" {
		t.Fatalf("Cache-Control = %q", got)
	}
	if got := resp.Header.Get("Referrer-Policy"); got != "no-referrer" {
		t.Fatalf("Referrer-Policy = %q", got)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("PDF must not be CORS-readable: %q", got)
	}

	// HEAD works with signed URL and returns empty body.
	resp, body = inlineCall{method: http.MethodHead, path: signedPath}.do(t, srv)
	if resp.StatusCode != http.StatusOK || body != "" || resp.Header.Get("Content-Type") != "application/pdf" {
		t.Fatalf("signed HEAD: status=%d body=%q ct=%q", resp.StatusCode, body, resp.Header.Get("Content-Type"))
	}

	// Reviewer cookie also works without query signature.
	resp, body = inlineCall{method: http.MethodGet, path: pdfPath, cookie: reviewer}.do(t, srv)
	if resp.StatusCode != http.StatusOK || body != string(pdfBytes) {
		t.Fatalf("cookie GET: status=%d len=%d", resp.StatusCode, len(body))
	}

	// Already-approved print request is still viewable.
	resp, body = inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-approved/mutations/mut-print-1/pdf", cookie: reviewer}.do(t, srv)
	if resp.StatusCode != http.StatusOK || body != string(pdfBytes) {
		t.Fatalf("approved GET: status=%d", resp.StatusCode)
	}

	// Security failures: auth, non-reviewer, tampered/replayed/expired sig, non-print mutation, missing, bad method.
	for name, tc := range map[string]struct {
		call   inlineCall
		status int
	}{
		"no auth":               {inlineCall{method: http.MethodGet, path: pdfPath}, http.StatusUnauthorized},
		"bearer header ignored": {inlineCall{method: http.MethodGet, path: pdfPath, bearer: "x:master-secret"}, http.StatusUnauthorized},
		"agent cookie":          {inlineCall{method: http.MethodGet, path: pdfPath, cookie: cookieFor("x:agent-token")}, http.StatusForbidden},
		"full cookie":           {inlineCall{method: http.MethodGet, path: pdfPath, cookie: cookieFor("x:full-token")}, http.StatusForbidden},
		"tampered sig":          {inlineCall{method: http.MethodGet, path: signedPath + "x"}, http.StatusForbidden},
		"replayed on other req": {inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-approved/mutations/mut-print-1/pdf?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + url.QueryEscape(sig)}, http.StatusForbidden},
		"non-print mutation":    {inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-1/mutations/mut-email-1/pdf", cookie: reviewer}, http.StatusNotFound},
		"missing request":       {inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/nope/mutations/mut-print-1/pdf", cookie: reviewer}, http.StatusNotFound},
		"missing mutation":      {inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-print/mutations/nope/pdf", cookie: reviewer}, http.StatusNotFound},
		"POST refused":          {inlineCall{method: http.MethodPost, path: signedPath, origin: "null"}, http.StatusMethodNotAllowed},
	} {
		resp, body := tc.call.do(t, srv)
		if resp.StatusCode != tc.status {
			t.Errorf("%s: got %d (%s), want %d", name, resp.StatusCode, body, tc.status)
		}
	}

	// Expired signature is refused.
	currentTime = currentTime.Add(2 * time.Hour)
	resp, _ = inlineCall{method: http.MethodGet, path: signedPath}.do(t, srv)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expired sig: got %d, want 403", resp.StatusCode)
	}
}

func TestInlineFrameRendersOpenPDFLinkNextToApproveAndReject(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	req, _ := samplePrintRequest("req-print", StatusPendingReview)
	srv, _, _ := newInlineServerWithSigner(t, func() time.Time { return now }, req)
	_, html := inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-print", cookie: cookieFor("inline-review:reviewer-token")}.do(t, srv)
	mcpappstest.Run(t, html, []byte("{}"), `
const f = mount(html, { globals: {
  location: { pathname: "/mutation-review/inline/requests/req-print", replace() {} },
  URLSearchParams,
  fetch: async () => ({ ok: true, status: 200, json: async () => ({}) }),
} });
await f.next((m) => m.source === "pdw-inline-review" && m.state === "ready", "ready");
const box = f.document.getElementById("box");
const walk = (n, fn) => { if (fn(n)) return n; for (const c of n.children || []) { const r = walk(c, fn); if (r) return r; } return null; };
const approve = walk(box, (n) => n.tagName === "BUTTON" && n.textContent === "Approve");
if (!approve) fail("missing Approve button");
const actionsRow = approve.parentNode;
const link = walk(actionsRow, (n) => n.tagName === "A");
if (!link) fail("no Open PDF link next to Approve and Reject");
if (!/Open PDF/.test(link.textContent)) fail("unexpected link text: " + link.textContent);
if (link.getAttribute("target") !== "_blank") fail("target=" + link.getAttribute("target"));
if (!/noopener/.test(link.getAttribute("rel") || "") || !/noreferrer/.test(link.getAttribute("rel") || "")) fail("rel=" + link.getAttribute("rel"));
const href = link.getAttribute("href") || "";
if (!/\/mutation-review\/inline\/requests\/req-print\/mutations\/mut-print-1\/pdf\?exp=\d+&sig=/.test(href)) fail("href=" + href);

// Clicking when embedded prevents default and asks the parent to open the link.
let prevented = false;
const clickHandler = (link.listeners && link.listeners.click && link.listeners.click[0]) || null;
if (!clickHandler) fail("missing click handler on embedded Open PDF link");
clickHandler({ type: "click", button: 0, preventDefault() { prevented = true; } });
if (!prevented) fail("click did not call preventDefault()");
const openMsg = await f.next((m) => m.source === "pdw-inline-review" && m.state === "open_link", "open_link");
if (openMsg.requestId !== "req-print" || openMsg.url !== href) fail("open_link=" + JSON.stringify(openMsg));

// Modified / middle-click falls through to default browser behavior.
let modPrevented = false;
clickHandler({ type: "click", button: 0, metaKey: true, preventDefault() { modPrevented = true; } });
clickHandler({ type: "click", button: 1, preventDefault() { modPrevented = true; } });
if (modPrevented) fail("modified/middle click should not call preventDefault()");
`)
}

func TestInlineFrameRendersPrintLinksForDecidedAndMultiDocRequests(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	approvedReq, _ := samplePrintRequest("req-approved", "approved")
	multiReq, _ := samplePrintRequest("req-multi", StatusPendingReview)
	second := multiReq.Mutations[0]
	second.ID = "mut-print-2"
	second.Payload = cloneMap(second.Payload)
	second.Payload["filename"] = "appendix.pdf"
	multiReq.Mutations = append(multiReq.Mutations, second)
	multiReq.MutationCount = 2

	corruptReq, _ := samplePrintRequest("req-corrupt", StatusPendingReview)
	corruptReq.Mutations[0].Payload["sha256"] = "0000000000000000000000000000000000000000000000000000000000000000"
	missingBytesReq, _ := samplePrintRequest("req-missing", StatusPendingReview)
	delete(missingBytesReq.Mutations[0].Payload, "data_base64")

	srv, _, _ := newInlineServerWithSigner(t, func() time.Time { return now }, approvedReq, multiReq, corruptReq, missingBytesReq)
	reviewer := cookieFor("inline-review:reviewer-token")

	// Decided print request still renders an Open PDF link.
	_, approvedHTML := inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-approved", cookie: reviewer}.do(t, srv)
	mcpappstest.Run(t, approvedHTML, []byte("{}"), `
const f = mount(html, { globals: {
  location: { pathname: "/mutation-review/inline/requests/req-approved", replace() {} },
  URLSearchParams,
  fetch: async () => ({ ok: true, status: 200, json: async () => ({}) }),
} });
await f.next((m) => m.source === "pdw-inline-review" && m.state === "decided", "decided");
const box = f.document.getElementById("box");
const walk = (n, fn) => { if (fn(n)) return n; for (const c of n.children || []) { const r = walk(c, fn); if (r) return r; } return null; };
const link = walk(box, (n) => n.tagName === "A");
if (!link || !/Open PDF/.test(link.textContent)) fail("decided print request missing Open PDF link");
`)

	// Multi-document print request labels each link with its filename.
	_, multiHTML := inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-multi", cookie: reviewer}.do(t, srv)
	mcpappstest.Run(t, multiHTML, []byte("{}"), `
const f = mount(html, { globals: {
  location: { pathname: "/mutation-review/inline/requests/req-multi", replace() {} },
  URLSearchParams,
  fetch: async () => ({ ok: true, status: 200, json: async () => ({}) }),
} });
await f.next((m) => m.source === "pdw-inline-review" && m.state === "ready", "ready");
const box = f.document.getElementById("box");
const links = [];
const walk = (n) => { if (n.tagName === "A") links.push(n.textContent); for (const c of n.children || []) walk(c); };
walk(box);
if (links.length !== 2 || !/reading\.pdf/.test(links[0]) || !/appendix\.pdf/.test(links[1])) fail("links=" + JSON.stringify(links));
`)

	// Corrupt hash -> 500; missing bytes -> 404.
	if resp, _ := (inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-corrupt/mutations/mut-print-1/pdf", cookie: reviewer}).do(t, srv); resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("corrupt pdf status = %d, want 500", resp.StatusCode)
	}
	if resp, _ := (inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-missing/mutations/mut-print-1/pdf", cookie: reviewer}).do(t, srv); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing pdf status = %d, want 404", resp.StatusCode)
	}
}
