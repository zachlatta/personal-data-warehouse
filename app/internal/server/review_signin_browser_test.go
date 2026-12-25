package server

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// reviewPageHTML is a page on another origin that signs in to PDW, talks to
// /mcp itself, and shows PDW's app in a sandboxed frame with no origin.
const reviewPageHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Example reviews</title></head>
<body style="margin:8px"><script>
const PDW = "__PDW__", CLIENT = "__CLIENT__", BACK = "__BACK__";
const b64 = (bytes) => btoa(String.fromCharCode(...new Uint8Array(bytes))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
async function signIn() {
  const verifier = b64(crypto.getRandomValues(new Uint8Array(32))), state = b64(crypto.getRandomValues(new Uint8Array(16)));
  sessionStorage.setItem("signing-in", JSON.stringify({ verifier, state, id: new URLSearchParams(location.search).get("id") }));
  const challenge = b64(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(verifier)));
  location.href = PDW + "/oauth/authorize?" + new URLSearchParams({ client_id: CLIENT, redirect_uri: BACK, response_type: "code", scope: "review", state, code_challenge: challenge, code_challenge_method: "S256" });
}
let access = "";
async function rpc(method, params) {
  const answer = await fetch(PDW + "/mcp", { method: "POST", credentials: "omit", body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    headers: { "Content-Type": "application/json", Accept: "application/json, text/event-stream", Authorization: "Bearer " + access, "MCP-Protocol-Version": "2025-06-18" } });
  if (!answer.ok) throw Object.assign(new Error("status " + answer.status), { status: answer.status });
  const body = await answer.json();
  if (body.error) throw new Error(body.error.message);
  return body.result;
}
const refusal = () => rpc("tools/list", {}).then(() => 0, (e) => e.status);
async function comeBack() {
  const got = new URLSearchParams(location.search), kept = JSON.parse(sessionStorage.getItem("signing-in"));
  history.replaceState(null, "", "/");
  if (got.get("state") !== kept.state) throw new Error("state");
  window.withoutToken = await refusal();
  const answer = await fetch(PDW + "/oauth/token", { method: "POST", credentials: "omit", body: new URLSearchParams({ grant_type: "authorization_code", client_id: CLIENT, redirect_uri: BACK, code: got.get("code"), code_verifier: kept.verifier }) });
  access = (await answer.json()).access_token;
  const view = (await rpc("resources/read", { uri: "ui://pdw/mutation-review" })).contents[0];
  const frame = document.createElement("iframe");
  frame.setAttribute("sandbox", "allow-scripts allow-forms");
  frame.style = "width:100%;height:320px;border:0";
  frame.title = "review";
  const post = (m) => frame.contentWindow.postMessage(m, "*");
  addEventListener("message", async (event) => {
    if (event.source !== frame.contentWindow || !event.data) return;
    const { id, method, params } = event.data;
    if (method === "ui/initialize") post({ jsonrpc: "2.0", id, result: { protocolVersion: "2026-01-26", hostContext: { theme: "light" } } });
    else if (method === "ui/notifications/initialized") post({ jsonrpc: "2.0", method: "ui/notifications/tool-result", params: { structuredContent: { request_id: kept.id, status: "pending_review" }, content: [] } });
    else if (method === "ui/notifications/size-changed") frame.style.height = Math.min(Math.max(params.height, 40), 1400) + "px";
    else if (method === "tools/call") rpc("tools/call", params).then((result) => post({ jsonrpc: "2.0", id, result }), (e) => post({ jsonrpc: "2.0", id, error: { code: -32000, message: e.message } }));
    else if (id !== undefined) post({ jsonrpc: "2.0", id, error: { code: -32601, message: "refused" } });
  });
  frame.srcdoc = view.text;
  document.body.append(frame);
}
if (location.pathname === "/oauth/callback") comeBack().catch((e) => { document.body.append("failed: " + e.message); });
</script></body></html>`

// The whole path in a real browser: the sign-in on PDW, the return to another
// origin, /mcp read across origins with its preflight, PDW's app in a sandboxed
// frame without allow-same-origin, PDW's own frame inside that, and an approval.
func TestAReviewPageOnAnotherOriginSignsInAndApprovesInABrowser(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, messageRequest("req-1", "slack"), messageRequest("req-2", "slack"))
	var mu sync.Mutex
	asked := []string{}
	reviews := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; connect-src "+cardPDWOrigin+"; frame-src "+cardPDWOrigin+"; frame-ancestors 'none'")
		w.Header().Set("Referrer-Policy", "no-referrer")
		_, _ = io.WriteString(w, strings.NewReplacer("__PDW__", cardPDWOrigin, "__CLIENT__", pdwauth.ReviewClientID, "__BACK__", reviewRedirect).Replace(reviewPageHTML))
	})
	page := browsertest.Open(t, map[string]http.Handler{
		"reviews.example.com": reviews,
		"pdw.example.com": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			asked = append(asked, r.Method+" "+r.URL.Path+" from "+r.Header.Get("Origin"))
			mu.Unlock()
			pdw.ServeHTTP(w, r)
		}),
	})
	for i, size := range [][2]int{{1280, 900}, {390, 844}} {
		id := "req-" + strconv.Itoa(i+1)
		page.Resize(size[0], size[1])
		page.Goto(reviewOrigin + "/?id=" + id)
		page.Eval("void signIn()")
		page.WaitFor("PDW's sign-in", "location.origin === '"+cardPDWOrigin+"' && location.pathname === '/oauth/authorize' && !!document.getElementById('secret_token')")
		if text := fmt.Sprint(page.Eval("document.body.innerText")); !strings.Contains(text, "approve, edit and reject") || !strings.Contains(text, reviewRedirect) {
			t.Fatalf("the sign-in page says %q", text)
		}
		if wide := page.Eval("document.documentElement.scrollWidth > innerWidth"); wide != false {
			t.Errorf("the sign-in page is wider than a %d px screen", size[0])
		}
		// A mistyped secret asks again, on the same address.
		page.Eval("document.getElementById('secret_token').value = 'wrong'; document.querySelector('form').requestSubmit()")
		page.WaitFor("the page to ask again", "location.pathname === '/oauth/authorize' && document.body.innerText.includes('not right')")
		page.Eval("document.getElementById('secret_token').value = " + strconv.Quote(muxAPITestSecret) + "; document.querySelector('form').requestSubmit()")
		page.WaitFor("the return", "location.origin === '"+reviewOrigin+"' && !!document.querySelector('iframe')")
		if got := page.Eval("window.withoutToken"); got != float64(http.StatusUnauthorized) {
			t.Errorf("the page reads %v without a token, want 401", got)
		}
		page.WaitForFrame("PDW's app without an origin", "!!document.getElementById('inline-frame') && self.origin === 'null'")
		framed := func(what, expression string) {
			t.Helper()
			page.WaitForFrame(what, "(() => { if (!location.pathname.startsWith("+strconv.Quote(mutations.InlineReviewPath)+")) return false; "+frameHelpers+" return "+expression+"; })()")
		}
		framed("PDW's own frame without an origin", "self.origin === 'null' && press('Approve')")
		framed("the confirmation", "press('Confirm approve: it runs')")
		framed("the approval", "says('Approved. It runs shortly.')")
		page.WaitForFrame("the app saying approved", "!!document.getElementById('inline-frame') && document.getElementById('status').textContent === 'approved'")
		page.NoProblems("approving " + id)
	}
	decided := pdw.store.decided()
	if len(decided) != 2 || !strings.HasPrefix(decided[0], "approve req-1 by app:inline:grant:") || !strings.HasPrefix(decided[1], "approve req-2 by app:inline:grant:") {
		t.Errorf("decided %v", decided)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, want := range []string{"POST /mcp from " + reviewOrigin, "POST /oauth/token from " + reviewOrigin} {
		if !slices.Contains(asked, want) {
			t.Errorf("the browser never sent %s: %v", want, asked)
		}
	}
	t.Logf("preflights the test's PDW answered: %v", slices.Contains(asked, "OPTIONS /mcp from "+reviewOrigin))
}
