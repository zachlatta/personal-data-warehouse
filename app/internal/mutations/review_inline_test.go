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

func newInlineServer(t *testing.T, now func() time.Time, requests ...Request) (*httptest.Server, *apiFakeStore, *auth.Service) {
	t.Helper()
	store := newAPIFakeStore(requests...)
	signer := auth.NewService([]byte("test-inline-review-secret"), now)
	service := NewService(store, Config{BaseURL: "https://pdw.example.test", Now: now})
	service.SetPrintDocumentSigner(signer)
	service.SetInlineReviewSigner(signer)
	mux := http.NewServeMux()
	service.RegisterInlineReview(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, store, signer
}

type inlineCall struct {
	method, path, origin, bearer string
	form                         url.Values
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

func signedInlineQuery(signer *auth.Service, requestID string, exp time.Time) (expRaw, sig, query string) {
	expRaw = strconv.FormatInt(exp.Unix(), 10)
	sig = signer.SignInlineReview(requestID, exp)
	query = "?exp=" + url.QueryEscape(expRaw) + "&sig=" + url.QueryEscape(sig)
	return expRaw, sig, query
}

var (
	inlineExpPattern = regexp.MustCompile(`exp: "([^"]*)"`)
	inlineSigPattern = regexp.MustCompile(`sig: "([^"]*)"`)
)

func pageExpSig(t *testing.T, html string) (string, string) {
	t.Helper()
	expMatch := inlineExpPattern.FindStringSubmatch(html)
	sigMatch := inlineSigPattern.FindStringSubmatch(html)
	if expMatch == nil || sigMatch == nil {
		t.Fatalf("missing exp/sig fields in page:\n%s", html)
	}
	return expMatch[1], sigMatch[1]
}

func TestInlineLegacySessionRoutesAreRemoved(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC) }
	srv, _, _ := newInlineServer(t, now)
	for _, path := range []string{InlineReviewPath + "/session", InlineReviewPath + "/session/sign-out"} {
		resp, _ := inlineCall{method: http.MethodPost, path: path, origin: "null", form: url.Values{"token": {"anything"}}}.do(t, srv)
		if resp.StatusCode != http.StatusNotFound || len(resp.Cookies()) != 0 {
			t.Fatalf("%s: got %d cookies=%v, want 404 with no cookies", path, resp.StatusCode, resp.Cookies())
		}
	}
}

func TestInlinePageRequiresValidPresignedSignature(t *testing.T) {
	currentTime := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	now := func() time.Time { return currentTime }
	srv, _, signer := newInlineServer(t, now, reviewAppRequest())
	basePath := InlineReviewPath + "/requests/req-1"
	exp := currentTime.Add(time.Hour)
	expRaw, sig, query := signedInlineQuery(signer, "req-1", exp)
	otherSig := signer.SignInlineReview("req-2", exp)
	objSig := signer.SignObjectDownload("req-1", "", exp)

	// Missing, tampered, wrong-request, cross-purpose, or bearer-only GETs
	// are refused with 403 and never leak request details or signatures.
	for name, c := range map[string]inlineCall{
		"no signature":       {method: http.MethodGet, path: basePath},
		"bearer ignored":     {method: http.MethodGet, path: basePath, bearer: "x:master-secret"},
		"tampered sig":       {method: http.MethodGet, path: basePath + query + "x"},
		"wrong request sig":  {method: http.MethodGet, path: basePath + "?exp=" + expRaw + "&sig=" + url.QueryEscape(otherSig)},
		"object sig refused": {method: http.MethodGet, path: basePath + "?exp=" + expRaw + "&sig=" + url.QueryEscape(objSig)},
		"bad exp":            {method: http.MethodGet, path: basePath + "?exp=nope&sig=" + url.QueryEscape(sig)},
	} {
		resp, html := c.do(t, srv)
		gotExp, gotSig := pageExpSig(t, html)
		if resp.StatusCode != http.StatusForbidden || !strings.Contains(html, `state: "expired"`) || gotExp != "" || gotSig != "" || strings.Contains(html, "Reply to the venue") {
			t.Fatalf("%s: status=%d exp=%q sig=%q\n%s", name, resp.StatusCode, gotExp, gotSig, html)
		}
		if resp.Header.Get("Access-Control-Allow-Origin") != "" {
			t.Fatalf("%s: page must never be CORS-readable", name)
		}
	}

	// Valid signature renders ready state with exp/sig embedded and strict headers.
	resp, html := inlineCall{method: http.MethodGet, path: basePath + query}.do(t, srv)
	if resp.StatusCode != http.StatusOK || !strings.Contains(html, `state: "ready"`) || !regexp.MustCompile(`pending:\s*true`).MatchString(html) || !strings.Contains(html, "Reply to the venue") {
		t.Fatalf("ready page: status=%d\n%s", resp.StatusCode, html)
	}
	gotExp, gotSig := pageExpSig(t, html)
	if gotExp != expRaw || gotSig != sig {
		t.Fatalf("page exp/sig = (%q, %q), want (%q, %q)", gotExp, gotSig, expRaw, sig)
	}
	csp := resp.Header.Get("Content-Security-Policy")
	if !strings.Contains(csp, "connect-src https://pdw.example.test;") || !strings.Contains(csp, "default-src 'none'") || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("headers: %v", resp.Header)
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("the signed page must never be CORS-readable")
	}
	if len(resp.Cookies()) != 0 {
		t.Fatalf("inline page must not set cookies: %v", resp.Cookies())
	}

	// Expired signature is refused.
	currentTime = exp.Add(time.Second)
	resp, html = inlineCall{method: http.MethodGet, path: basePath + query}.do(t, srv)
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(html, `state: "expired"`) || strings.Contains(html, "Reply to the venue") {
		t.Fatalf("expired page: status=%d\n%s", resp.StatusCode, html)
	}
}

func TestInlineApproveAndRejectNeedValidPresignedSignature(t *testing.T) {
	currentTime := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	now := func() time.Time { return currentTime }
	other := reviewAppRequest()
	other.ID = "req-2"
	srv, store, signer := newInlineServer(t, now, reviewAppRequest(), other)
	exp := currentTime.Add(time.Hour)
	exp1, sig1, _ := signedInlineQuery(signer, "req-1", exp)
	exp2, sig2, _ := signedInlineQuery(signer, "req-2", exp)
	objSig := signer.SignObjectDownload("req-1", "", exp)
	approve := InlineReviewPath + "/requests/req-1/approve"

	for name, c := range map[string]struct {
		call   inlineCall
		status int
	}{
		"no signature":       {inlineCall{origin: "null", form: url.Values{}}, http.StatusForbidden},
		"bearer ignored":     {inlineCall{origin: "null", bearer: "x:master-secret", form: url.Values{}}, http.StatusForbidden},
		"tampered sig":       {inlineCall{origin: "null", form: url.Values{"exp": {exp1}, "sig": {sig1 + "x"}}}, http.StatusForbidden},
		"another request":    {inlineCall{origin: "null", form: url.Values{"exp": {exp2}, "sig": {sig2}}}, http.StatusForbidden},
		"object sig refused": {inlineCall{origin: "null", form: url.Values{"exp": {exp1}, "sig": {objSig}}}, http.StatusForbidden},
		"foreign origin":     {inlineCall{origin: "https://evil.example", form: url.Values{"exp": {exp1}, "sig": {sig1}}}, http.StatusForbidden},
		"no origin":          {inlineCall{form: url.Values{"exp": {exp1}, "sig": {sig1}}}, http.StatusForbidden},
	} {
		c.call.method, c.call.path = http.MethodPost, approve
		resp, body := c.call.do(t, srv)
		if resp.StatusCode != c.status {
			t.Errorf("%s: %d %s", name, resp.StatusCode, body)
		}
	}
	if len(store.approved) != 0 {
		t.Fatalf("approved without valid signature: %v", store.approved)
	}

	resp, body := inlineCall{method: http.MethodPost, path: approve, origin: "null", form: url.Values{"exp": {exp1}, "sig": {sig1}}}.do(t, srv)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, `"status":"approved"`) || resp.Header.Get("Access-Control-Allow-Origin") != "null" {
		t.Fatalf("approve: %d %s %v", resp.StatusCode, body, resp.Header)
	}
	if len(store.approved) != 1 || store.approved[0] != "req-1" || store.actors[0] != "app:inline" {
		t.Fatalf("approved %v by %v", store.approved, store.actors)
	}
	// A second approve is a state conflict, not a repeat.
	if resp, _ := (inlineCall{method: http.MethodPost, path: approve, origin: "null", form: url.Values{"exp": {exp1}, "sig": {sig1}}}).do(t, srv); resp.StatusCode != http.StatusConflict {
		t.Fatalf("second approve: %d", resp.StatusCode)
	}

	// Reject from PDW's own origin with a reason.
	resp, body = inlineCall{method: http.MethodPost, path: InlineReviewPath + "/requests/req-2/reject", origin: "https://pdw.example.test", form: url.Values{"exp": {exp2}, "sig": {sig2}, "reason": {"wrong recipient"}}}.do(t, srv)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, `"status":"rejected"`) || store.rejected["req-2"] != "wrong recipient" || resp.Header.Get("Access-Control-Allow-Origin") != "https://pdw.example.test" {
		t.Fatalf("reject: %d %s %v", resp.StatusCode, body, store.rejected)
	}

	// Expired signature on POST is refused.
	currentTime = exp.Add(time.Second)
	resp, _ = inlineCall{method: http.MethodPost, path: approve, origin: "null", form: url.Values{"exp": {exp1}, "sig": {sig1}}}.do(t, srv)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expired POST: got %d, want 403", resp.StatusCode)
	}
}

// The frame's own script in a mock host: approves in two steps (approve, then
// confirm), POSTs {exp, sig} without cookies or Authorization headers, and
// tells the parent view "decided".
func TestInlineFrameApprovesInTwoStepsAndTellsTheView(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	srv, _, signer := newInlineServer(t, func() time.Time { return now }, reviewAppRequest())
	expRaw, sig, query := signedInlineQuery(signer, "req-1", now.Add(time.Hour))
	_, html := inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-1" + query}.do(t, srv)
	data, _ := json.Marshal(map[string]any{"exp": expRaw, "sig": sig})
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
if (posts.length !== 1 || posts[0].path !== "/mutation-review/inline/requests/req-1/approve" || posts[0].init.credentials) fail("posts " + JSON.stringify(posts));
const sent = new URLSearchParams(posts[0].body);
if (sent.get("exp") !== data.exp || sent.get("sig") !== data.sig || [...sent.keys()].length !== 2) fail("body " + posts[0].body);
if (posts[0].init.headers) fail("the frame sent headers of its own");

// A 403 on POST (expired signature) tells the parent view "expired" so it can
// auto-refresh the presigned URL.
const expiredFrame = mount(html, { globals: {
  location: { pathname: "/mutation-review/inline/requests/req-1", replace() {} },
  URLSearchParams,
  fetch: async () => ({ ok: false, status: 403, json: async () => ({ error: "link expired" }) }),
} });
const ebox = expiredFrame.document.getElementById("box");
const findIn = (root, label) => { const walk = (n) => n.textContent === label && n.tagName === "BUTTON" ? n : n.children.map(walk).find(Boolean); return walk(root); };
await expiredFrame.next((m) => m.source === "pdw-inline-review" && m.state === "ready", "ready");
findIn(ebox, "Approve").click();
findIn(ebox, "Confirm approve: it runs").click();
const expiredMsg = await expiredFrame.next((m) => m.source === "pdw-inline-review" && m.state === "expired", "expired after 403");
if (expiredMsg.requestId !== "req-1") fail("expired msg " + JSON.stringify(expiredMsg));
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

func TestInlinePageIncludesPrintDocumentLinkOnlyWhenSigned(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	req, _ := samplePrintRequest("req-print", StatusPendingReview)
	srv, _, signer := newInlineServer(t, func() time.Time { return now }, req)
	path := InlineReviewPath + "/requests/req-print"

	// Unsigned: never leaks the filename or signed URL.
	resp, unsignedHTML := inlineCall{method: http.MethodGet, path: path}.do(t, srv)
	if resp.StatusCode != http.StatusForbidden || strings.Contains(unsignedHTML, "reading.pdf") || strings.Contains(unsignedHTML, "/pdf") {
		t.Fatalf("unsigned page leaked print document: status=%d\n%s", resp.StatusCode, unsignedHTML)
	}

	// Signed: includes a signed inline PDF link.
	_, _, query := signedInlineQuery(signer, "req-print", now.Add(time.Hour))
	_, readyHTML := inlineCall{method: http.MethodGet, path: path + query}.do(t, srv)
	if !strings.Contains(readyHTML, "reading.pdf") {
		t.Fatalf("signed page missing print document filename:\n%s", readyHTML)
	}
	if !strings.Contains(readyHTML, InlineReviewPath+"/requests/req-print/mutations/mut-print-1/pdf?exp=") || !strings.Contains(readyHTML, `\u0026sig=`) {
		t.Fatalf("signed page missing signed PDF URL:\n%s", readyHTML)
	}
}

func TestInlinePrintDocumentEndpointSecurityAndHeaders(t *testing.T) {
	currentTime := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	now := func() time.Time { return currentTime }
	pendingReq, pdfBytes := samplePrintRequest("req-print", StatusPendingReview)
	approvedReq, _ := samplePrintRequest("req-approved", "approved")
	emailReq := reviewAppRequest()
	emailReq.Mutations[0].ID = "mut-email-1"

	srv, _, signer := newInlineServer(t, now, pendingReq, approvedReq, emailReq)
	pdfPath := InlineReviewPath + "/requests/req-print/mutations/mut-print-1/pdf"

	// Signed URL works without any cookie (external browser from T3).
	exp := currentTime.Add(time.Hour)
	signPDF := func(reqID, mutID string) string {
		sig := signer.SignObjectDownload(printDocumentSignPrefix+reqID, mutID, exp)
		return InlineReviewPath + "/requests/" + reqID + "/mutations/" + mutID + "/pdf?exp=" + url.QueryEscape(strconv.FormatInt(exp.Unix(), 10)) + "&sig=" + url.QueryEscape(sig)
	}
	signedPath := signPDF("req-print", "mut-print-1")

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

	// Already-approved print request is still viewable with a valid signature.
	resp, body = inlineCall{method: http.MethodGet, path: signPDF("req-approved", "mut-print-1")}.do(t, srv)
	if resp.StatusCode != http.StatusOK || body != string(pdfBytes) {
		t.Fatalf("approved GET: status=%d", resp.StatusCode)
	}

	// Security failures: unsigned, bearer ignored, tampered/replayed/cross-purpose/expired sig, non-print mutation, missing, bad method.
	inlineSig := signer.SignInlineReview("req-print", exp)
	sig := signer.SignObjectDownload(printDocumentSignPrefix+"req-print", "mut-print-1", exp)
	for name, tc := range map[string]struct {
		call   inlineCall
		status int
	}{
		"no signature":          {inlineCall{method: http.MethodGet, path: pdfPath}, http.StatusForbidden},
		"bearer header ignored": {inlineCall{method: http.MethodGet, path: pdfPath, bearer: "x:master-secret"}, http.StatusForbidden},
		"inline sig refused":    {inlineCall{method: http.MethodGet, path: pdfPath + "?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + url.QueryEscape(inlineSig)}, http.StatusForbidden},
		"tampered sig":          {inlineCall{method: http.MethodGet, path: signedPath + "x"}, http.StatusForbidden},
		"replayed on other req": {inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-approved/mutations/mut-print-1/pdf?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + url.QueryEscape(sig)}, http.StatusForbidden},
		"non-print mutation":    {inlineCall{method: http.MethodGet, path: signPDF("req-1", "mut-email-1")}, http.StatusNotFound},
		"missing request":       {inlineCall{method: http.MethodGet, path: signPDF("nope", "mut-print-1")}, http.StatusNotFound},
		"missing mutation":      {inlineCall{method: http.MethodGet, path: signPDF("req-print", "nope")}, http.StatusNotFound},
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
	srv, _, signer := newInlineServer(t, func() time.Time { return now }, req)
	_, _, query := signedInlineQuery(signer, "req-print", now.Add(time.Hour))
	_, html := inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-print" + query}.do(t, srv)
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

	srv, _, signer := newInlineServer(t, func() time.Time { return now }, approvedReq, multiReq, corruptReq, missingBytesReq)
	exp := now.Add(time.Hour)
	signPDF := func(reqID, mutID string) string {
		sig := signer.SignObjectDownload(printDocumentSignPrefix+reqID, mutID, exp)
		return InlineReviewPath + "/requests/" + reqID + "/mutations/" + mutID + "/pdf?exp=" + url.QueryEscape(strconv.FormatInt(exp.Unix(), 10)) + "&sig=" + url.QueryEscape(sig)
	}

	// Decided print request still renders an Open PDF link.
	_, _, approvedQuery := signedInlineQuery(signer, "req-approved", exp)
	_, approvedHTML := inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-approved" + approvedQuery}.do(t, srv)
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
	_, _, multiQuery := signedInlineQuery(signer, "req-multi", exp)
	_, multiHTML := inlineCall{method: http.MethodGet, path: InlineReviewPath + "/requests/req-multi" + multiQuery}.do(t, srv)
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
	if resp, _ := (inlineCall{method: http.MethodGet, path: signPDF("req-corrupt", "mut-print-1")}).do(t, srv); resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("corrupt pdf status = %d, want 500", resp.StatusCode)
	}
	if resp, _ := (inlineCall{method: http.MethodGet, path: signPDF("req-missing", "mut-print-1")}).do(t, srv); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing pdf status = %d, want 404", resp.StatusCode)
	}
}
