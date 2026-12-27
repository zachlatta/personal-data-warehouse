package mutations

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps/mcpappstest"
)

const inlineTestSecret = "inline-test-master-secret-0123456789"

// inlineApprovalEnv is the approval token frame over the real store, with
// the real static bearer (master secret only) on the review API.
type inlineApprovalEnv struct {
	t     *testing.T
	store *PostgresStore
	svc   *Service
	auth  *auth.Service
	srv   *httptest.Server
	agent string
}

func newInlineApprovalEnv(t *testing.T) *inlineApprovalEnv {
	t.Helper()
	store := testStore(t)
	svc := NewService(store, Config{BaseURL: "https://pdw.example.test"})
	authSvc := auth.NewService([]byte(inlineTestSecret), time.Now)
	svc.SetInlineReviewSigner(authSvc)
	svc.SetApprovalTokenInlineSigner(authSvc)
	mux := http.NewServeMux()
	svc.RegisterAPI(mux, authSvc.RequireStaticBearer())
	svc.RegisterApprovalTokenInline(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	// Wrong secrets count toward a global hourly lockout across every frame;
	// clear this test's so the next test starts unlocked.
	t.Cleanup(func() { clearInlineSecretFailures(t, store) })
	return &inlineApprovalEnv{t: t, store: store, svc: svc, auth: authSvc, srv: srv, agent: "agent_" + randomSuffix(t)}
}

// request stores a pending token request from e.agent.
func (e *inlineApprovalEnv) request(spec ApprovalTokenSpec) string {
	e.t.Helper()
	spec, err := validateApprovalSpec(spec)
	if err != nil {
		e.t.Fatal(err)
	}
	token, _, err := e.store.CreateApprovalTokenRequest(context.Background(), newApprovalTokenRow{
		Client: "test-client", TokenID: e.agent, Reason: "tidy the inbox for alice@example.com",
		Spec: spec, Actions: []string{ApprovalActionApprove, ApprovalActionReject}, TTL: time.Hour,
	}, time.Now().UTC())
	if err != nil {
		e.t.Fatal(err)
	}
	return token.ID
}

func clearInlineSecretFailures(t *testing.T, store *PostgresStore) {
	t.Helper()
	if _, err := execContext(context.Background(), store.db, `DELETE FROM @mutation_approval_token_inline_attempts WHERE outcome IN ($1, 'locked')`, approvalTokenInlineSecretRefused); err != nil {
		t.Fatal(err)
	}
}

func (e *inlineApprovalEnv) agentCtx() context.Context {
	return auth.WithPrincipal(context.Background(), auth.Principal{Scope: auth.ScopeAgent, TokenID: e.agent, ClientName: "test-client"})
}

func (e *inlineApprovalEnv) token(id string) ApprovalToken {
	e.t.Helper()
	token, err := e.store.GetApprovalToken(context.Background(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return token
}

// signed returns exp and sig for a token's frame.
func (e *inlineApprovalEnv) signed(id string) (string, string) {
	exp := time.Now().Add(10 * time.Minute)
	return strconv.FormatInt(exp.Unix(), 10), e.auth.SignInlineApprovalToken(id, exp)
}

func (e *inlineApprovalEnv) post(path, origin string, form url.Values) (int, map[string]any) {
	e.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, e.srv.URL+path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (e *inlineApprovalEnv) get(path string) (int, string) {
	e.t.Helper()
	resp, err := http.Get(e.srv.URL + path)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw)
}

func inlineForm(exp, sig, secret string, payload any) url.Values {
	form := url.Values{"exp": {exp}, "sig": {sig}}
	if secret != "" {
		form.Set("secret", secret)
	}
	if payload != nil {
		raw, _ := json.Marshal(payload)
		form.Set("payload", string(raw))
	}
	return form
}

var archiveAndSend = ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation, GmailSendEmailOperation}}

func TestShowApprovalTokenEmbedsOnlyWhilePending(t *testing.T) {
	t.Parallel()
	e := newInlineApprovalEnv(t)
	id := e.request(archiveAndSend)
	view, err := e.svc.ShowApprovalToken(e.agentCtx(), ShowApprovalTokenInput{ID: id[:6]})
	if err != nil {
		t.Fatal(err)
	}
	if view.ID != id || view.Status != ApprovalTokenPending || !view.NeedsDecision || view.Terminal ||
		view.ReviewURL != "https://pdw.example.test/approval-tokens/"+id ||
		!strings.HasPrefix(view.EmbedURL, "https://pdw.example.test/inline-review/approval-tokens/"+id+"?exp=") ||
		len(view.HighRisk) != 1 || view.HighRisk[0] != GmailSendEmailOperation {
		t.Fatalf("pending view %+v", view)
	}
	embed, _ := url.Parse(view.EmbedURL)
	if err := e.auth.VerifyInlineApprovalToken(id, embed.Query().Get("exp"), embed.Query().Get("sig")); err != nil {
		t.Fatalf("embed_url does not verify: %v", err)
	}
	if err := e.auth.VerifyInlineReview(id, embed.Query().Get("exp"), embed.Query().Get("sig")); err == nil {
		t.Fatal("the embed signature verifies as a mutation inline review signature")
	}

	// Only the requester reads it.
	other := auth.WithPrincipal(context.Background(), auth.Principal{Scope: auth.ScopeAgent, TokenID: "someone-else", ClientName: "test-client"})
	if _, err := e.svc.ShowApprovalToken(other, ShowApprovalTokenInput{ID: id}); err == nil || !strings.Contains(err.Error(), "no approval token request") {
		t.Fatalf("another agent read the request: %v", err)
	}
	for _, bad := range []string{"", "ab", "NOT-AN-ID%", "zzzzzzzzzzzzzzzz"} {
		if _, err := e.svc.ShowApprovalToken(e.agentCtx(), ShowApprovalTokenInput{ID: bad}); err == nil {
			t.Fatalf("id %q resolved", bad)
		}
	}

	// Decided: no embed, no decision needed.
	if _, err := e.store.DenyApprovalToken(context.Background(), id, "app:web", "web", "", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	view, err = e.svc.ShowApprovalToken(e.agentCtx(), ShowApprovalTokenInput{ID: id})
	if err != nil || view.NeedsDecision || view.EmbedURL != "" || view.Status != ApprovalTokenDenied || !view.Terminal {
		t.Fatalf("denied view %+v %v", view, err)
	}

	approved := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	if _, err := e.store.ApproveApprovalToken(context.Background(), approved, ApprovalTokenDecisionInput{}, "app:web", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	view, _ = e.svc.ShowApprovalToken(e.agentCtx(), ShowApprovalTokenInput{ID: approved})
	if view.NeedsDecision || view.EmbedURL != "" || view.Status != ApprovalTokenApproved || view.Terminal {
		t.Fatalf("approved view %+v", view)
	}
	if _, err := e.store.RevokeApprovalToken(context.Background(), approved, "app:web", "", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	view, _ = e.svc.ShowApprovalToken(e.agentCtx(), ShowApprovalTokenInput{ID: approved})
	if view.NeedsDecision || view.EmbedURL != "" || view.Status != ApprovalTokenRevoked || !view.Terminal {
		t.Fatalf("revoked view %+v", view)
	}

	// An expired request needs nothing either.
	expired := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	if _, err := execContext(context.Background(), e.store.db, `UPDATE @mutation_approval_tokens SET request_expires_at = now() - interval '1 minute' WHERE id = $1`, expired); err != nil {
		t.Fatal(err)
	}
	view, _ = e.svc.ShowApprovalToken(e.agentCtx(), ShowApprovalTokenInput{ID: expired})
	if view.NeedsDecision || view.EmbedURL != "" || view.Status != ApprovalTokenRequestExpired {
		t.Fatalf("expired view %+v", view)
	}
}

func TestApprovalTokenInlineLinkAloneCannotDecide(t *testing.T) {
	t.Parallel()
	e := newInlineApprovalEnv(t)
	id := e.request(archiveAndSend)
	exp, sig := e.signed(id)
	path := ApprovalTokenInlinePath + id

	status, page := e.get(path + "?exp=" + exp + "&sig=" + url.QueryEscape(sig))
	if status != http.StatusOK || !strings.Contains(page, `state: "ready"`) || !strings.Contains(page, GmailSendEmailOperation) || !strings.Contains(page, "tidy the inbox") {
		t.Fatalf("frame: %d", status)
	}
	// A mutation inline review signature for the same id is refused.
	reviewSig := e.auth.SignInlineReview(id, time.Now().Add(10*time.Minute))
	if status, page := e.get(path + "?exp=" + exp + "&sig=" + url.QueryEscape(reviewSig)); status != http.StatusForbidden || !strings.Contains(page, `state: "expired"`) || strings.Contains(page, "tidy the inbox") {
		t.Fatalf("frame with a mutation inline signature: %d", status)
	}

	approve := map[string]any{"operations": []string{GmailArchiveOperation}}
	// Each case gets its own request, so wrong secrets never add up to the
	// lockout and every refusal is the one the case names.
	for name, c := range map[string]struct {
		origin string
		form   func(id, exp, sig string) url.Values
	}{
		"the presigned link alone": {"null", func(_, exp, sig string) url.Values { return inlineForm(exp, sig, "", approve) }},
		"a cross-origin post":      {"https://evil.example", func(_, exp, sig string) url.Values { return inlineForm(exp, sig, inlineTestSecret, approve) }},
		"no origin":                {"", func(_, exp, sig string) url.Values { return inlineForm(exp, sig, inlineTestSecret, approve) }},
		"a mutation inline signature": {"null", func(id, exp, _ string) url.Values {
			return inlineForm(exp, e.auth.SignInlineReview(id, time.Now().Add(10*time.Minute)), inlineTestSecret, approve)
		}},
		"another token's signature": {"null", func(_, exp, _ string) url.Values {
			return inlineForm(exp, e.auth.SignInlineApprovalToken("otherid", time.Now().Add(time.Minute)), inlineTestSecret, approve)
		}},
		"an approval token as the secret": {"null", func(id, exp, sig string) url.Values {
			return inlineForm(exp, sig, "pdwat_"+id+"_"+strings.Repeat("0", 64), approve)
		}},
		"the secret with a trailing byte": {"null", func(_, exp, sig string) url.Values { return inlineForm(exp, sig, inlineTestSecret+" ", approve) }},
	} {
		// A fresh requester per case: one agent may hold only five pending asks.
		e.agent = "agent_" + randomSuffix(t)
		caseID := e.request(archiveAndSend)
		cexp, csig := e.signed(caseID)
		for _, action := range []string{"approve", "deny"} {
			if got, body := e.post(ApprovalTokenInlinePath+caseID+"/"+action, c.origin, c.form(caseID, cexp, csig)); got != http.StatusForbidden {
				t.Fatalf("%s %s: %d %v", name, action, got, body)
			}
		}
		if token := e.token(caseID); token.Status != ApprovalTokenPending {
			t.Fatalf("%s decided without Zach's credential: %s", name, token.Status)
		}
	}
	if got, _ := e.post(path+"/approve?secret="+url.QueryEscape(inlineTestSecret), "null", inlineForm(exp, sig, inlineTestSecret, approve)); got != http.StatusBadRequest {
		t.Fatalf("secret in the URL: %d", got)
	}
	if token := e.token(id); token.Status != ApprovalTokenPending {
		t.Fatalf("decided without Zach's credential: %s", token.Status)
	}

	// A high-risk operation is not granted without confirmed_high_risk.
	if got, body := e.post(path+"/approve", "null", inlineForm(exp, sig, inlineTestSecret, map[string]any{"operations": []string{GmailArchiveOperation, GmailSendEmailOperation}})); got != http.StatusBadRequest || !strings.Contains(body["error"].(string), "confirmed_high_risk") {
		t.Fatalf("high risk without confirmation: %d %v", got, body)
	}
	// With the master secret it decides, as inline.
	got, body := e.post(path+"/approve", "null", inlineForm(exp, sig, inlineTestSecret, approve))
	if got != http.StatusOK {
		t.Fatalf("approve with the secret: %d %v", got, body)
	}
	token := e.token(id)
	if token.Status != ApprovalTokenApproved || token.DecidedVia != "inline" || token.DecidedBy != "app:inline" ||
		len(token.GrantedSpec.Operations) != 1 || token.GrantedSpec.Operations[0] != GmailArchiveOperation || token.ConfirmedHighRisk {
		t.Fatalf("granted %+v", token)
	}
}

func TestApprovalTokenInlineSecretLocksAfterFiveWrongAttempts(t *testing.T) {
	t.Parallel()
	e := newInlineApprovalEnv(t)
	id := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	exp, sig := e.signed(id)
	path := ApprovalTokenInlinePath + id
	for i := 1; i <= approvalTokenInlineSecretMaxFailures; i++ {
		got, body := e.post(path+"/deny", "null", inlineForm(exp, sig, "wrong-"+strconv.Itoa(i), nil))
		if got != http.StatusForbidden || body["attempts_left"] != float64(approvalTokenInlineSecretMaxFailures-i) {
			t.Fatalf("wrong secret %d: %d %v", i, got, body)
		}
		if n, err := e.store.CountInlineSecretFailures(context.Background(), id); err != nil || n != i {
			t.Fatalf("failures after %d: %d %v", i, n, err)
		}
	}
	var detail string
	if err := queryRowContext(context.Background(), e.store.db, `SELECT detail FROM @mutation_approval_token_inline_attempts WHERE token_id = $1 AND outcome = $2 LIMIT 1`, id, approvalTokenInlineSecretRefused).Scan(&detail); err != nil || strings.Contains(detail, "wrong-") {
		t.Fatalf("attempt detail %q (%v) must not hold the typed secret", detail, err)
	}
	// Locked: even the right secret is refused, and the frame says so.
	if got, body := e.post(path+"/approve", "null", inlineForm(exp, sig, inlineTestSecret, map[string]any{})); got != http.StatusTooManyRequests || body["locked"] != true {
		t.Fatalf("after lockout: %d %v", got, body)
	}
	if _, page := e.get(path + "?exp=" + exp + "&sig=" + url.QueryEscape(sig)); !strings.Contains(page, "locked: true") {
		t.Fatal("the frame does not show the lockout")
	}
	if e.token(id).Status != ApprovalTokenPending {
		t.Fatal("a locked frame decided")
	}
	// Another request's frame is not locked by this one.
	other := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	oexp, osig := e.signed(other)
	if got, body := e.post(ApprovalTokenInlinePath+other+"/deny", "null", inlineForm(oexp, osig, inlineTestSecret, map[string]any{"note": "not now"})); got != http.StatusOK {
		t.Fatalf("other request: %d %v", got, body)
	}
	if token := e.token(other); token.Status != ApprovalTokenDenied || token.DecisionNote != "not now" || token.DecidedVia != "inline" {
		t.Fatalf("denied %+v", token)
	}
}

// The web-inline bearer: the stored SPA token authenticates on the review
// API through the ordinary static bearer, and nothing else does.
func TestWebInlineBearerDecidesThroughTheReviewAPI(t *testing.T) {
	t.Parallel()
	e := newInlineApprovalEnv(t)
	id := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	call := func(bearer string, body string, origin ...string) int {
		req, _ := http.NewRequest(http.MethodPost, e.srv.URL+ApprovalTokensAdminPath+"/"+id+"/approve", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+bearer)
		req.Header.Set("X-PDW-Client", "web-inline")
		req.Header.Set("Origin", "https://pdw.example.test")
		if len(origin) > 0 {
			if origin[0] == "" {
				req.Header.Del("Origin")
			} else {
				req.Header.Set("Origin", origin[0])
			}
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if got := call("web-inline:not-the-secret", `{"decided_via":"inline"}`); got != http.StatusUnauthorized {
		t.Fatalf("wrong bearer: %d", got)
	}
	// The right bearer from anywhere but PDW's own origin is refused: a
	// sandboxed ("null"), foreign or missing Origin.
	for _, origin := range []string{"null", "https://evil.example", ""} {
		if got := call("web-inline:"+inlineTestSecret, `{"decided_via":"inline"}`, origin); got != http.StatusForbidden {
			t.Fatalf("web-inline from origin %q: %d", origin, got)
		}
	}
	if token := e.token(id); token.Status != ApprovalTokenPending {
		t.Fatalf("decided from a foreign origin: %s", token.Status)
	}
	if got := call("web-inline:"+inlineTestSecret, `{"decided_via":"inline"}`); got != http.StatusOK {
		t.Fatalf("stored bearer: %d", got)
	}
	if token := e.token(id); token.DecidedVia != "inline" || token.DecidedBy != "app:web-inline" {
		t.Fatalf("decided %+v", token)
	}
}

// The frame's own script, in a mock host: requested operations (including
// high-risk) start pre-checked with the narrowing drawer collapsed; an
// unlocked browser approves standard grants in one click, keeps an inline
// confirmation step for high-risk grants, and without a stored bearer offers
// PDW first and the secret fallback second.
func TestApprovalTokenInlineFrameDefaultsAndDecisionPaths(t *testing.T) {
	t.Parallel()
	e := newInlineApprovalEnv(t)
	id := e.request(archiveAndSend)
	exp, sig := e.signed(id)
	_, page := e.get(ApprovalTokenInlinePath + id + "?exp=" + exp + "&sig=" + url.QueryEscape(sig))
	data, _ := json.Marshal(map[string]any{"id": id})
	mcpappstest.Run(t, page, data, `
const walk = (n, pred, out = []) => { if (pred(n)) out.push(n); for (const c of n.children || []) walk(c, pred, out); return out; };
const byText = (root, tag, label) => walk(root, (n) => n.tagName === tag && n.textContent === label)[0];
function frame(stored, posts) {
  return mount(html, { globals: {
    URLSearchParams,
    localStorage: { getItem: (k) => (k === "pdw_timeline_token" ? stored : null) },
    fetch: async (path, init) => { posts.push({ path, init }); return { ok: true, status: 200, json: async () => ({ approval_token: { effective_status: "approved" } }) }; },
  } });
}

// 1. Unlocked browser with high-risk op checked: drawer starts collapsed,
// Risk Banner is visible, Approve opens inline confirmation, Confirm posts
// confirmed_high_risk: true.
const posts = [];
const f = frame("zach-root-secret", posts);
const box = f.document.getElementById("box");
await f.next((m) => m.source === "pdw-inline-approval-token" && m.state === "ready", "ready");
const drawer = walk(box, (n) => n.tagName === "DETAILS" && (n.className || "").includes("atf-narrow"))[0];
if (!drawer) fail("no narrowing drawer");
if (drawer.open) fail("narrowing drawer starts open");
const ops = Object.fromEntries(walk(box, (n) => n.tagName === "INPUT" && n.getAttribute("data-op")).map((n) => [n.getAttribute("data-op"), n]));
if (!ops["gmail.send_email"].checked) fail("requested high-risk op should start pre-checked");
if (ops["gmail.send_email"].getAttribute("data-high-risk") !== "true") fail("the high-risk operation is not marked");
if (!ops["gmail.archive_threads"].checked) fail("the standard operation starts unchecked");
const banner = walk(box, (n) => (n.className || "").includes("atf-risk-banner"))[0];
if (!banner || banner.hidden) fail("risk banner should be visible while high-risk op is checked");
if (!box.textContent.includes("High-risk permissions included")) fail("no risk banner heading");
if (box.textContent.includes("Or approve here with PDW secret")) fail("asked for the secret while unlocked");
byText(box, "BUTTON", "Approve").click();
await f.next((m) => m.state === "confirm", "confirm");
if (posts.length) fail("one click approved high-risk without confirmation");
if (!box.textContent.includes("Confirm high-risk approval") || !box.textContent.includes("gmail.send_email")) fail("no confirmation summary: " + box.textContent);
byText(box, "BUTTON", "Confirm approval").click();
const decided = await f.next((m) => m.state === "decided", "decided");
if (decided.status !== "approved") fail("decided " + JSON.stringify(decided));
if (posts.length !== 1 || posts[0].path !== "/api/mutations/approval-tokens/" + data.id + "/approve") fail("posts " + JSON.stringify(posts));
if (posts[0].init.headers.Authorization !== "Bearer web-inline:zach-root-secret") fail("auth " + posts[0].init.headers.Authorization);
const body = JSON.parse(posts[0].init.body);
if (body.decided_via !== "inline" || JSON.stringify(body.operations) !== '["gmail.archive_threads","gmail.send_email"]' || body.confirmed_high_risk !== true) fail("body " + posts[0].init.body);

// 2. Unlocked browser after unchecking high-risk op (standard grant): Risk
// Banner hides and Approve submits directly in ONE click (no double-confirm).
const stdPosts = [];
const s = frame("zach-root-secret", stdPosts);
const sbox = s.document.getElementById("box");
await s.next((m) => m.state === "ready", "std ready");
const sops = Object.fromEntries(walk(sbox, (n) => n.tagName === "INPUT" && n.getAttribute("data-op")).map((n) => [n.getAttribute("data-op"), n]));
sops["gmail.send_email"].checked = false;
for (const fn of sops["gmail.send_email"].listeners.change || []) fn({ type: "change", target: sops["gmail.send_email"] });
const sbanner = walk(sbox, (n) => (n.className || "").includes("atf-risk-banner"))[0];
if (!sbanner || !sbanner.hidden) fail("risk banner should hide when high-risk op is unchecked");
byText(sbox, "BUTTON", "Approve").click();
const sdecided = await s.next((m) => m.state === "decided", "std decided");
if (sdecided.status !== "approved") fail("std decided " + JSON.stringify(sdecided));
if (stdPosts.length !== 1) fail("standard grant did not submit in one click: " + JSON.stringify(stdPosts));
const sbody = JSON.parse(stdPosts[0].init.body);
if (sbody.decided_via !== "inline" || JSON.stringify(sbody.operations) !== '["gmail.archive_threads"]' || sbody.confirmed_high_risk) fail("std body " + stdPosts[0].init.body);

// 3. No stored session: PDW link first, secret form second, posting form fields.
const sposts = [];
const g = frame("", sposts);
const gbox = g.document.getElementById("box");
await g.next((m) => m.state === "ready", "ready");
const open = byText(gbox, "A", "Open in PDW to approve");
if (!open || open.getAttribute("href") !== "https://pdw.example.test/approval-tokens/" + data.id) fail("no open link");
if (!gbox.textContent.includes("Or approve here with PDW secret")) fail("no secret option");
byText(gbox, "BUTTON", "Approve").click();
await g.settle();
if (sposts.length) fail("posted without a secret");
const secret = walk(gbox, (n) => n.tagName === "INPUT" && n.type === "password")[0];
secret.value = "typed-secret";
byText(gbox, "BUTTON", "Deny").click();
await g.next((m) => m.state === "decided", "decided");
if (sposts.length !== 1 || sposts[0].path !== "/inline-review/approval-tokens/" + data.id + "/deny" || sposts[0].init.headers) fail("secret posts " + JSON.stringify(sposts));
const form = sposts[0].init.body;
if (form.get("secret") !== "typed-secret" || !form.get("sig") || !form.get("exp") || JSON.parse(form.get("payload")).decided_via !== "inline") fail("form " + form.toString());
`)
}

// The frame names who a high-risk operation reaches, and an allowlist typed
// there is what the confirmation says and what the approval sends.
func TestApprovalTokenInlineFrameLimitsTargets(t *testing.T) {
	t.Parallel()
	e := newInlineApprovalEnv(t)
	id := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{AndroidMessagesSendMessageOperation}})
	exp, sig := e.signed(id)
	_, page := e.get(ApprovalTokenInlinePath + id + "?exp=" + exp + "&sig=" + url.QueryEscape(sig))
	data, _ := json.Marshal(map[string]any{"id": id})
	mcpappstest.Run(t, page, data, `
const walk = (n, pred, out = []) => { if (pred(n)) out.push(n); for (const c of n.children || []) walk(c, pred, out); return out; };
const byText = (root, tag, label) => walk(root, (n) => n.tagName === tag && n.textContent === label)[0];
const posts = [];
const f = mount(html, { globals: {
  URLSearchParams,
  localStorage: { getItem: () => "zach-root-secret" },
  fetch: async (path, init) => { posts.push(init); return { ok: true, status: 200, json: async () => ({ approval_token: { effective_status: "approved" } }) }; },
} });
const box = f.document.getElementById("box");
await f.next((m) => m.state === "ready", "ready");
const any = walk(box, (n) => n.className === "atf-any")[0];
if (!any || any.textContent !== "Send texts to ANY recipient") fail("no ANY wording: " + box.textContent);
const input = walk(box, (n) => n.tagName === "INPUT" && n.getAttribute("data-limit") === "android_messages.send_message:recipient")[0];
if (!input) fail("no allowlist field");
input.value = "+15555550123";
for (const fn of input.listeners.input || []) fn({ type: "input", target: input });
if (box.textContent.includes("ANY recipient")) fail("still ANY after a limit");
byText(box, "BUTTON", "Approve").click();
await f.next((m) => m.state === "confirm", "confirm");
const panel = walk(box, (n) => n.className === "at-confirm")[0];
if (!panel.textContent.includes("Send texts, only to +1 555 555 0123")) fail("confirmation: " + panel.textContent);
byText(box, "BUTTON", "Confirm approval").click();
await f.next((m) => m.state === "decided", "decided");
const body = JSON.parse(posts[0].body);
if (JSON.stringify(body.constraints) !== '{"android_messages.send_message":{"recipient":["+15555550123"]}}' || body.confirmed_high_risk !== true) fail("body " + posts[0].body);
`)
}

func TestApprovalTokenDetailCountsThisTokensUnclaimedApprovals(t *testing.T) {
	t.Parallel()
	e := newApprovalEnv(t)
	tokenID, raw := e.grant(baseRequest(nil), map[string]any{})
	other := e.seed("someone", "", archive)
	if status, body := e.approveWith(raw, other, nil); status != http.StatusOK {
		t.Fatalf("token approve: %d %v", status, body)
	}
	status, body := e.call(http.MethodGet, ApprovalTokensAdminPath+"/"+tokenID, reviewer, nil)
	if status != http.StatusOK || body["unclaimed_approved_requests_count"] != float64(1) {
		t.Fatalf("detail: %d %v", status, body["unclaimed_approved_requests_count"])
	}
	// Only the per-token count: the global count of unclaimed tokens said
	// nothing about this one and was dropped.
	if _, ok := body["unclaimed_approved_count"]; ok {
		t.Fatal("the global unclaimed_approved_count is back")
	}
	// A request claimed by a worker no longer counts.
	if _, err := execContext(context.Background(), e.store.db, `UPDATE @upstream_mutation_requests SET status = 'executing' WHERE id = $1`, other); err != nil {
		t.Fatal(err)
	}
	if _, body := e.call(http.MethodGet, ApprovalTokensAdminPath+"/"+tokenID, reviewer, nil); body["unclaimed_approved_requests_count"] != float64(0) {
		t.Fatalf("after claim: %v", body["unclaimed_approved_requests_count"])
	}
	// Another token's detail never counts this token's approvals.
	otherID, _ := e.grant(baseRequest(nil), map[string]any{})
	if _, body := e.call(http.MethodGet, ApprovalTokensAdminPath+"/"+otherID, reviewer, nil); body["unclaimed_approved_requests_count"] != float64(0) {
		t.Fatalf("other token: %v", body["unclaimed_approved_requests_count"])
	}
}

// The approval token card opens in a chat app, on a desktop and on a phone,
// inside a sandboxed frame with no origin of its own. Nothing is decided.
func TestTheApprovalTokenCardOpensInAChatAppInABrowser(t *testing.T) {
	t.Parallel()
	e := newInlineApprovalEnv(t)
	id := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	const origin = "https://pdw.example.test"
	exp, sig := e.signed(id)
	status, _ := json.Marshal(map[string]any{
		"id": id, "status": ApprovalTokenPending, "needs_decision": true, "requested_by_client": "test-client", "scope": ApprovalScopeOperations,
		"embed_url": origin + ApprovalTokenInlinePath + id + "?exp=" + exp + "&sig=" + url.QueryEscape(sig),
	})
	page := browsertest.Open(t, map[string]http.Handler{
		"pdw.example.test": e.srv.Config.Handler,
		"chat.example.com": browsertest.CardHost(ApprovalTokenAppHTML(origin), origin, string(status), string(status)),
	})
	for _, screen := range [][2]int{{1280, 900}, {390, 844}} {
		page.Resize(screen[0], screen[1])
		page.Goto("https://chat.example.com/")
		page.WaitForFrame("the request in PDW's own frame", `location.pathname.startsWith("`+ApprovalTokenInlinePath+`") && self.origin === "null" && document.body.innerText.includes("tidy the inbox") && [...document.querySelectorAll("a, button")].some((b) => /approve/i.test(b.textContent) && b.offsetWidth > 0 && b.getBoundingClientRect().right <= innerWidth)`)
		page.WaitForFrame("the card hearing from the frame", `!!document.getElementById("inline-frame")?.querySelector("iframe")?.style.height`)
		page.NoProblems("the card at " + strconv.Itoa(screen[0]) + " pixels")
	}
	if status := e.token(id).Status; status != ApprovalTokenPending {
		t.Fatalf("opening the card decided: %s", status)
	}
}
