package mutations

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps/mcpappstest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

func reviewAppRequest() Request {
	return Request{
		ID:                 "req-1",
		Status:             StatusPendingReview,
		Title:              "Reply to the venue",
		Reason:             "Confirm the booking",
		RequestedBy:        "agent-a",
		RequestedByTokenID: "tok-a",
		Revision:           3,
		MutationCount:      1,
		CreatedAt:          time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC),
		Mutations: []Mutation{{
			ID: "mut-1", Provider: "gmail", Operation: GmailSendEmailOperation, Account: "zach@example.test", Status: StatusPendingReview,
			Payload: map[string]any{
				"to":          []any{"venue@example.test"},
				"subject":     "Booking",
				"body_text":   strings.Repeat("x", 900),
				"attachments": []any{map[string]any{"filename": "a.pdf", "data_base64": "QUJD"}},
			},
		}},
	}
}

func agentContext(tokenID, client string) context.Context {
	return auth.WithPrincipal(context.Background(), auth.Principal{TokenID: tokenID, ClientName: client, Scope: auth.ScopeAgent})
}

func TestReviewStatusIsReadOnlyAndOnlyForTheProposer(t *testing.T) {
	t.Parallel()
	store := newAPIFakeStore(reviewAppRequest())
	service := NewService(store, Config{BaseURL: "https://pdw.example.test"})

	status, err := service.ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "req-1"})
	if err != nil {
		t.Fatal(err)
	}
	if status.Status != StatusPendingReview || status.Terminal || status.ReviewURL != "https://pdw.example.test/mutation-review/requests/req-1" || status.Revision != 3 {
		t.Fatalf("status = %+v", status)
	}
	if len(store.pages) != 1 || store.pages[0].Limit != reviewStatusMutationLimit {
		t.Fatalf("a status read must page its mutations: %+v", store.pages)
	}
	m := status.Mutations[0]
	if m.Service != "gmail" || m.Type != GmailSendEmailOperation || m.Account != "zach@example.test" {
		t.Fatalf("mutation = %+v", m)
	}
	if body := m.Payload["body_text"].(string); len([]rune(body)) != 501 || !strings.HasSuffix(body, "…") {
		t.Fatalf("long fields are clipped: %d", len(body))
	}
	raw, _ := json.Marshal(m.Payload)
	if strings.Contains(string(raw), "QUJD") || !strings.Contains(string(raw), "bytes omitted") {
		t.Fatalf("bytes must not reach the view: %s", raw)
	}

	// Another agent's token cannot read it, and the answer does not reveal
	// that it exists.
	for _, ctx := range []context.Context{agentContext("tok-b", "agent-a"), context.Background()} {
		_, err := service.ReviewStatus(ctx, ReviewStatusInput{RequestID: "req-1"})
		if err == nil || !strings.Contains(err.Error(), "no mutation request req-1") {
			t.Fatalf("another caller read it: %v", err)
		}
	}
	if _, err := service.ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "nope"}); err == nil || !strings.Contains(err.Error(), "no mutation request nope") {
		t.Fatalf("missing request: %v", err)
	}
	if len(store.approved) != 0 || len(store.rejected) != 0 || len(store.removed) != 0 {
		t.Fatal("a status read changed the request")
	}

	// A request without a token id binds to the client name.
	legacy := reviewAppRequest()
	legacy.ID, legacy.RequestedByTokenID = "req-2", ""
	store.requests["req-2"] = legacy
	if _, err := service.ReviewStatus(auth.WithPrincipal(context.Background(), auth.Principal{ClientName: "agent-a"}), ReviewStatusInput{RequestID: "req-2"}); err != nil {
		t.Fatalf("the proposing client name reads it: %v", err)
	}
	if _, err := service.ReviewStatus(auth.WithPrincipal(context.Background(), auth.Principal{ClientName: "agent-b"}), ReviewStatusInput{RequestID: "req-2"}); err == nil {
		t.Fatal("another client name read it")
	}
}

func TestReviewStatusMarksTerminalStatuses(t *testing.T) {
	t.Parallel()
	for status, terminal := range map[string]bool{
		StatusPendingReview: false, "approved": false, "executing": false, "failed_retryable": false,
		"succeeded": true, "observed": true, "rejected": true, StatusWithdrawn: true, StatusCancelled: true, "failed_terminal": true,
	} {
		request := reviewAppRequest()
		request.Status = status
		got := NewService(newAPIFakeStore(request), Config{}).reviewStatusFor(request)
		if got.Terminal != terminal {
			t.Errorf("%s terminal = %v", status, got.Terminal)
		}
	}
}

func TestMutationToolsNameTheReviewViewAndExposeNoDecision(t *testing.T) {
	t.Parallel()
	tools := Tools(NewService(newAPIFakeStore(), Config{}))
	server := mcp.NewServer(&mcp.Implementation{Name: "t", Version: "0"}, nil)
	for _, tl := range tools {
		tl.RegisterMCP(server, tool.Hooks{})
	}
	session := connectInMemory(t, server)
	listed, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*mcp.Tool{}
	for _, tl := range listed.Tools {
		byName[tl.Name] = tl
		lower := strings.ToLower(tl.Name)
		for _, verb := range []string{"approve", "reject", "deny", "execute", "edit", "decide"} {
			if strings.Contains(lower, verb) {
				t.Fatalf("an agent-callable tool decides on mutations: %s", tl.Name)
			}
		}
	}
	ui, ok := mcpapps.ToolUIFromMeta(byName["propose_mutation"].Meta)
	if !ok || ui.ResourceURI != ReviewAppURI || !ui.ModelVisible() {
		t.Fatalf("propose_mutation meta = %#v", byName["propose_mutation"].Meta)
	}
	status := byName[ReviewStatusToolName]
	if status == nil {
		t.Fatal("the view's status tool is not listed")
	}
	if ui, ok := mcpapps.ToolUIFromMeta(status.Meta); !ok || ui.ModelVisible() || !ui.AppVisible() {
		t.Fatalf("the status tool must be app-only: %#v", status.Meta)
	}
	for _, tl := range tools {
		if tl.Name() == ReviewStatusToolName && tl.Surfaces().ShowsOnCLI() {
			t.Fatal("the status tool is for MCP App views, not the CLI")
		}
	}
}

func connectInMemory(t *testing.T, server *mcp.Server) *mcp.ClientSession {
	t.Helper()
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = server.Run(ctx, serverTransport) }()
	session, err := mcp.NewClient(&mcp.Implementation{Name: "host", Version: "0"}, nil).Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func TestReviewAppResourceIsAnInertMCPAppDocument(t *testing.T) {
	t.Parallel()
	resource := NewService(newAPIFakeStore(), Config{BaseURL: "https://pdw.example.test/"}).ReviewAppResource()
	if resource.Resource.URI != ReviewAppURI || resource.Resource.MIMEType != mcpapps.MIMEType {
		t.Fatalf("resource = %+v", resource.Resource)
	}
	result, err := resource.Read(context.Background(), &mcp.ReadResourceRequest{Params: &mcp.ReadResourceParams{URI: ReviewAppURI}})
	if err != nil {
		t.Fatal(err)
	}
	content := result.Contents[0]
	if content.URI != ReviewAppURI || content.MIMEType != mcpapps.MIMEType || len(content.Text) > mcpapps.MaxResourceBytes {
		t.Fatalf("content = %s %s %d", content.URI, content.MIMEType, len(content.Text))
	}
	// The view fetches nothing; the one origin it may frame is PDW's own.
	csp, _ := json.Marshal(content.Meta)
	if string(csp) != `{"ui":{"csp":{"baseUriDomains":[],"connectDomains":[],"frameDomains":["https://pdw.example.test"],"resourceDomains":[]},"prefersBorder":true}}` {
		t.Fatalf("csp = %s", csp)
	}
	if listed, _ := json.Marshal(resource.Resource.Meta); string(listed) != string(csp) {
		t.Fatalf("listed meta %s differs from read meta %s", listed, csp)
	}
	if !strings.Contains(content.Text, `var PDW_ORIGIN = "https://pdw.example.test";`) {
		t.Fatal("the view does not know PDW's origin")
	}
	html := content.Text
	for _, want := range []string{"ui/initialize", "ui/notifications/size-changed", "ui/open-link", "ui/message", "tools/call", `"` + ReviewStatusToolName + `"`, "2026-01-26", "--background", "--radius"} {
		if !strings.Contains(html, want) {
			t.Errorf("the view does not speak %s", want)
		}
	}
	// Self-contained: no external script, stylesheet, image or fetch, and no
	// inaccurate security claim about what the agent can do.
	for _, banned := range []string{"<script src", "<link", "<img", "fetch(", "XMLHttpRequest", "innerHTML", "eval(", "The agent cannot approve through this view"} {
		if strings.Contains(html, banned) {
			t.Errorf("the view uses %s", banned)
		}
	}
	if _, err := resource.Read(context.Background(), &mcp.ReadResourceRequest{Params: &mcp.ReadResourceParams{URI: "ui://pdw/other"}}); err == nil {
		t.Fatal("read another URI")
	}

	// Without a public base URL (or with one that is not http(s)) the view
	// may frame nothing and falls back to the review link.
	for _, base := range []string{"", "ftp://pdw.example.test", "not a url"} {
		bare := NewService(newAPIFakeStore(), Config{BaseURL: base}).ReviewAppResource()
		read, err := bare.Read(context.Background(), &mcp.ReadResourceRequest{Params: &mcp.ReadResourceParams{URI: ReviewAppURI}})
		if err != nil {
			t.Fatal(err)
		}
		csp, _ := json.Marshal(read.Contents[0].Meta)
		if !strings.Contains(string(csp), `"frameDomains":[]`) || !strings.Contains(read.Contents[0].Text, `var PDW_ORIGIN = "";`) {
			t.Fatalf("base %q: csp %s", base, csp)
		}
	}
	if strings.Contains(ReviewAppHTML(`x"</script><script>alert(1)//`), "</script><script>alert") {
		t.Fatal("the origin can close the view's script")
	}
}

// The view in a mock MCP Apps host: initialize with a dark theme, the
// proposal's input and result, live status through the app-only tool, the
// review link, and feedback sent back to the agent. Every tool call it makes
// is the read-only status tool.
func TestReviewAppDrivesTheBridgeInAMockHost(t *testing.T) {
	t.Parallel()
	service := NewService(newAPIFakeStore(reviewAppRequest()), Config{BaseURL: "https://pdw.example.test"})
	status, err := service.ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "req-1"})
	if err != nil {
		t.Fatal(err)
	}
	approved := status
	approved.Status, approved.Terminal = "succeeded", true
	data, _ := json.Marshal(map[string]any{"pending": status, "done": approved})
	mcpappstest.Run(t, ReviewAppHTML("https://pdw.example.test"), data, `
const init = await view.next((m) => m.method === "ui/initialize", "ui/initialize");
if (init.params.protocolVersion !== "2026-01-26" || !init.params.appInfo) fail("bad initialize " + JSON.stringify(init));
view.respond(init.id, { protocolVersion: "2026-01-26", hostInfo: { name: "mock", version: "1" }, hostCapabilities: {},
  hostContext: { theme: "dark", styles: { variables: { "--background": "#000", "--primary": "#f0f", "bad name": "x" } } } });
await view.next((m) => m.method === "ui/notifications/initialized", "initialized");
const root = view.document.documentElement;
if (root.getAttribute("data-theme") !== "dark") fail("theme not applied");
if (root.style.vars["--background"] !== "#000" || root.style.vars["--primary"] !== "#f0f" || "bad name" in root.style.vars) fail("variables: " + JSON.stringify(root.style.vars));

view.notify("ui/notifications/tool-input", { arguments: { title: "Reply to the venue", reason: "Confirm", mutations: [{ type: "gmail.send_email", account: "zach@example.test", to: ["venue@example.test"], subject: "Booking" }] } });
await view.settle();
const text = () => view.document.getElementById("app").textContent;
if (!text().includes("gmail.send_email") || !text().includes("venue@example.test")) fail("input not rendered: " + text());

view.notify("ui/notifications/tool-result", { content: [{ type: "text", text: JSON.stringify({ request_id: "req-1", approval_url: "https://pdw.example.test/mutation-review/requests/req-1", status: "pending_review" }) }] });
const poll = await view.next((m) => m.method === "tools/call", "status tools/call");
if (poll.params.name !== "mutation_review_status" || poll.params.arguments.request_id !== "req-1") fail("polled " + JSON.stringify(poll));
view.respond(poll.id, { content: [{ type: "text", text: JSON.stringify(data.pending) }] });
await view.settle();
if (view.document.getElementById("status").textContent !== "pending review") fail("status badge: " + view.document.getElementById("status").textContent);
if (!text().includes("zach@example.test") || !text().includes("gmail")) fail("service/account not rendered: " + text());
if (view.document.getElementById("open").disabled) fail("review link disabled");
const size = view.sent.filter((m) => m.method === "ui/notifications/size-changed");
if (!size.length || !(size[size.length - 1].params.height > 0)) fail("no size-changed");

view.document.getElementById("open").click();
const link = await view.next((m) => m.method === "ui/open-link", "ui/open-link");
if (link.params.url !== "https://pdw.example.test/mutation-review/requests/req-1") fail("link " + JSON.stringify(link));
view.respond(link.id, {});

view.document.getElementById("feedback").value = "Use the other address";
view.document.getElementById("send").click();
const message = await view.next((m) => m.method === "ui/message", "ui/message");
if (message.params.role !== "user" || !message.params.content[0].text.includes("Use the other address") || !message.params.content[0].text.includes("replaces_request_id req-1")) fail("message " + JSON.stringify(message));
view.respond(message.id, {});

// Live refresh to a terminal status stops polling.
const again = await view.next((m) => m.method === "tools/call", "second poll");
view.respond(again.id, { content: [{ type: "text", text: JSON.stringify(data.done) }] });
await view.settle();
if (view.document.getElementById("status").textContent !== "succeeded") fail("terminal status not shown");
await new Promise((r) => setTimeout(r, 50));
const calls = view.sent.filter((m) => m.method === "tools/call");
for (const call of calls) if (call.params.name !== "mutation_review_status") fail("the view called " + call.params.name);
const unanswered = calls.filter((c) => !c._seen);
if (unanswered.length) fail("polled after a terminal status");

// A javascript: review URL is never opened.
const evil = mount(html);
const evilInit = await evil.next((m) => m.method === "ui/initialize", "init");
evil.respond(evilInit.id, {});
evil.notify("ui/notifications/tool-result", { content: [{ type: "text", text: JSON.stringify({ request_id: "req-9", approval_url: "javascript:alert(1)", status: "pending_review" }) }] });
await evil.settle();
if (!evil.document.getElementById("open").disabled) fail("a javascript: link was enabled");
`)
}

// A mutation's error is on the view's own list, once, and the frame that also
// draws the mutation is not there. What the request already says is not repeated.
func TestReviewAppTellsAFailureOnce(t *testing.T) {
	t.Parallel()
	long := "Long reason" + strings.Repeat(" example", 200)
	for _, status := range []string{"failed_terminal", "rejected", StatusWithdrawn} {
		for _, tc := range []struct {
			name, request string
			mutations     []string
			told          []string
		}{
			{"only the mutation's", "", []string{"Own reason"}, []string{"Own reason"}},
			{"the request's again", "Same reason", []string{"Same reason\n", "Same reason"}, []string{"Same reason"}},
			{"a long one of the request's again", long, []string{long}, []string{"Long reason"}},
			{"one of each", "Request reason", []string{"Own reason", "Request reason"}, []string{"Own reason", "Request reason"}},
		} {
			t.Run(status+" "+tc.name, func(t *testing.T) {
				t.Parallel()
				request := reviewAppRequest()
				request.Status, request.Error = status, tc.request
				first := request.Mutations[0]
				request.Mutations, request.MutationCount = nil, len(tc.mutations)
				for i, reason := range tc.mutations {
					m := first
					m.ID, m.Status, m.Error = "mut-"+strconv.Itoa(i+1), status, reason
					request.Mutations = append(request.Mutations, m)
				}
				got, err := NewService(newAPIFakeStore(request), Config{BaseURL: "https://pdw.example.test"}).ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "req-1"})
				if err != nil {
					t.Fatal(err)
				}
				data, _ := json.Marshal(map[string]any{"status": got, "told": tc.told})
				mcpappstest.Run(t, ReviewAppHTML("https://pdw.example.test"), data, reviewAppScenarioPrelude+`
const poll = await v.next((m) => m.method === "tools/call", "poll");
v.respond(poll.id, { content: [{ type: "text", text: JSON.stringify(data.status) }] });
await v.settle();
const badge = v.document.getElementById("status").textContent;
if (badge !== data.status.status.replace(/_/g, " ")) fail("the status is not shown: " + badge);
for (const reason of data.told) {
  const told = v.document.getElementById("app").textContent.split(reason).length - 1;
  if (told !== 1) fail(JSON.stringify(reason) + " is told " + told + " times");
}
if (frame()) fail("a decided request is framed too");
`)
			})
		}
	}
}

// reviewAppScenarioPrelude mounts the view fast-forwarded, answers
// initialize, and delivers a pending proposal; it leaves `v` and `frame()`.
const reviewAppScenarioPrelude = `
const v = mount(html, { timeScale: 0.01 });
` + reviewAppScenarioStart

// reviewAppClockPrelude is the same start on a clock only the scenario moves:
// clock.advance(ms) runs the view's timers that fall due, in order.
const reviewAppClockPrelude = `
const clock = {
  now: 0, nextId: 1, timers: new Map(),
  setTimeout: (fn, ms) => { clock.timers.set(clock.nextId, { fn, at: clock.now + (ms || 0) }); return clock.nextId++; },
  clearTimeout: (id) => { clock.timers.delete(id); },
  async advance(ms) {
    const end = clock.now + ms;
    for (;;) {
      const [due] = [...clock.timers].filter(([, timer]) => timer.at <= end).sort((a, b) => a[1].at - b[1].at || a[0] - b[0]);
      if (!due) break;
      clock.timers.delete(due[0]);
      clock.now = due[1].at;
      due[1].fn();
      await v.settle();
    }
    clock.now = end;
  },
};
const v = mount(html, { globals: { setTimeout: clock.setTimeout, clearTimeout: clock.clearTimeout } });
` + reviewAppScenarioStart

const reviewAppScenarioStart = `
const init = await v.next((m) => m.method === "ui/initialize", "ui/initialize");
v.respond(init.id, { protocolVersion: "2026-01-26", hostContext: { theme: "light" } });
v.notify("ui/notifications/tool-result", { content: [{ type: "text", text: JSON.stringify({ request_id: "req-1", approval_url: "https://pdw.example.test/mutation-review/requests/req-1", status: "pending_review" }) }] });
const frame = () => v.document.getElementById("inline-frame").children[0];
const note = () => v.document.getElementById("inline-note");
`

// Inline approve: the view frames PDW's presigned URL for this request only,
// sizes the frame from its messages, refreshes once on an expired link, and on
// the frame's "decided" polls the status at once and removes the frame once the
// request has run.
func TestReviewAppFramesPDWForInlineApproval(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	signer := auth.NewService([]byte("test-app-secret"), func() time.Time { return now })
	service := NewService(newAPIFakeStore(reviewAppRequest()), Config{BaseURL: "https://pdw.example.test", Now: func() time.Time { return now }})
	service.SetInlineReviewSigner(signer)
	status, _ := service.ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "req-1"})
	if !strings.HasPrefix(status.InlineURL, "https://pdw.example.test/mutation-review/inline/requests/req-1?exp=") || !strings.Contains(status.InlineURL, "&sig=") {
		t.Fatalf("inline_url = %q", status.InlineURL)
	}
	parsedInline, err := url.Parse(status.InlineURL)
	if err != nil {
		t.Fatalf("parse inline_url: %v", err)
	}
	if gotExp, wantExp := parsedInline.Query().Get("exp"), strconv.FormatInt(now.Add(10*time.Minute).Unix(), 10); gotExp != wantExp {
		t.Fatalf("inline_url exp = %q, want %q (10m TTL)", gotExp, wantExp)
	}
	refreshed := status
	refreshed.InlineURL = "https://pdw.example.test/mutation-review/inline/requests/req-1?exp=9999999999&sig=kid.fresh"
	done := status
	done.Status, done.Terminal, done.InlineURL = "succeeded", true, ""
	data, _ := json.Marshal(map[string]any{"pending": status, "refreshed": refreshed, "done": done})
	mcpappstest.Run(t, ReviewAppHTML("https://pdw.example.test"), data, reviewAppScenarioPrelude+`
const first = await v.next((m) => m.method === "tools/call", "first poll");
v.respond(first.id, { content: [{ type: "text", text: JSON.stringify(data.pending) }] });
await v.settle();
const f = frame();
if (!f || f.tagName !== "IFRAME") fail("no frame");
if (f.getAttribute("src") !== data.pending.inline_url) fail("frame src " + f.getAttribute("src"));
if (v.document.getElementById("inline").hidden) fail("inline section hidden");
f.contentWindow = { name: "pdw-frame" };
// A message from some other window claiming to be PDW is ignored.
v.deliverFrom({ name: "impostor" }, { source: "pdw-inline-review", requestId: "req-1", state: "decided", height: 999 });
v.deliverFrom(f.contentWindow, { source: "pdw-inline-review", requestId: "other", state: "decided", height: 999 });
v.deliverFrom(f.contentWindow, { source: "pdw-inline-review", requestId: "req-1", state: "ready", height: 150 });
if (f.style.height !== "150px") fail("frame height " + f.style.height);
// An expired link refreshes status once and mounts the fresh presigned URL.
v.deliverFrom(f.contentWindow, { source: "pdw-inline-review", requestId: "req-1", state: "expired", height: 60 });
const refreshPoll = await v.next((m) => m.method === "tools/call", "refresh after expired");
v.respond(refreshPoll.id, { content: [{ type: "text", text: JSON.stringify(data.refreshed) }] });
await v.settle();
const f2 = frame();
if (!f2 || f2.getAttribute("src") !== data.refreshed.inline_url) fail("did not remount with fresh url: " + (f2 && f2.getAttribute("src")));
f2.contentWindow = { name: "pdw-frame-2", postMessage() {} };
v.deliverFrom(f2.contentWindow, { source: "pdw-inline-review", requestId: "req-1", state: "decided", height: 90 });
const after = await v.next((m) => m.method === "tools/call", "poll after the decision");
v.respond(after.id, { content: [{ type: "text", text: JSON.stringify(data.done) }] });
await v.settle();
if (frame()) fail("the frame stayed after the request ran");
if (v.document.getElementById("status").textContent !== "succeeded") fail("status not refreshed");
`)
}

// Fallbacks: no public base URL or no valid presigned inline_url frames
// nothing; a frame the host never loads times out to the review link -- and
// polling still shows the decision made there.
func TestReviewAppFallsBackToTheReviewLink(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	signer := auth.NewService([]byte("test-app-secret"), func() time.Time { return now })
	service := NewService(newAPIFakeStore(reviewAppRequest()), Config{})
	status, _ := service.ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "req-1"})
	if status.InlineURL != "" {
		t.Fatalf("inline_url without base url = %q", status.InlineURL)
	}
	data, _ := json.Marshal(map[string]any{"pending": status})
	mcpappstest.Run(t, ReviewAppHTML(""), data, reviewAppScenarioPrelude+`
const poll = await v.next((m) => m.method === "tools/call", "poll");
v.respond(poll.id, { content: [{ type: "text", text: JSON.stringify(data.pending) }] });
await v.settle();
if (frame()) fail("framed without an origin");
if (!/public URL/.test(note().textContent) || note().hidden) fail("no-origin note: " + note().textContent);
v.document.getElementById("open").click();
const link = await v.next((m) => m.method === "ui/open-link", "open-link");
if (link.params.url !== "https://pdw.example.test/mutation-review/requests/req-1") fail("link " + link.params.url);
`)

	// Unsafe or missing inline_url is never framed.
	badStatus := status
	badStatus.InlineURL = "https://evil.example/mutation-review/inline/requests/req-1?exp=1&sig=s"
	badData, _ := json.Marshal(map[string]any{"pending": badStatus})
	mcpappstest.Run(t, ReviewAppHTML("https://pdw.example.test"), badData, reviewAppScenarioPrelude+`
const poll = await v.next((m) => m.method === "tools/call", "poll");
v.respond(poll.id, { content: [{ type: "text", text: JSON.stringify(data.pending) }] });
await v.settle();
if (frame()) fail("framed an untrusted inline_url");
if (!/unavailable/.test(note().textContent)) fail("unavailable note: " + note().textContent);
`)

	// A frame that never answers (the host refused it) times out to the link.
	signedSvc := NewService(newAPIFakeStore(reviewAppRequest()), Config{BaseURL: "https://pdw.example.test", Now: func() time.Time { return now }})
	signedSvc.SetInlineReviewSigner(signer)
	signedStatus, _ := signedSvc.ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "req-1"})
	signedData, _ := json.Marshal(map[string]any{"pending": signedStatus})
	mcpappstest.Run(t, ReviewAppHTML("https://pdw.example.test"), signedData, reviewAppClockPrelude+`
const poll = await v.next((m) => m.method === "tools/call", "poll");
v.respond(poll.id, { content: [{ type: "text", text: JSON.stringify(data.pending) }] });
await v.settle();
await clock.advance(7999);
if (!frame()) fail("the frame was dropped before its 8 s were up");
await clock.advance(1);
if (frame()) fail("a silent frame was kept");
if (!/could not load/.test(note().textContent)) fail("timeout note: " + note().textContent);
`)
}

// A request the status tool does not know (or will not show this agent)
// stops the poll instead of asking every 5 s for half an hour.
func TestReviewAppStopsPollingANotFoundRequest(t *testing.T) {
	t.Parallel()
	mcpappstest.Run(t, ReviewAppHTML("https://pdw.example.test"), nil, reviewAppScenarioPrelude+`
const poll = await v.next((m) => m.method === "tools/call", "poll");
v.respond(poll.id, { isError: true, content: [{ type: "text", text: JSON.stringify({ error: "no mutation request req-1" }) }] });
await new Promise((r) => setTimeout(r, 300)); // six 5 s intervals at this scale
const more = v.sent.filter((m) => m.method === "tools/call" && !m._seen);
if (more.length) fail("kept polling a missing request: " + more.length);
`)
}

// The inline review frame runs inside the host's popup-blocking sandbox, so it
// asks review_app.html to open print PDFs via ui/open-link. review_app.html
// only forwards URLs on PDW's own origin whose path is a single mutation's
// /pdf endpoint for the active request.
func TestReviewAppOpensValidatedInlinePDFLink(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	signer := auth.NewService([]byte("test-app-secret"), func() time.Time { return now })
	service := NewService(newAPIFakeStore(reviewAppRequest()), Config{BaseURL: "https://pdw.example.test", Now: func() time.Time { return now }})
	service.SetInlineReviewSigner(signer)
	status, _ := service.ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "req-1"})
	data, _ := json.Marshal(map[string]any{"pending": status})
	mcpappstest.Run(t, ReviewAppHTML("https://pdw.example.test"), data, reviewAppScenarioPrelude+`
const first = await v.next((m) => m.method === "tools/call", "first poll");
v.respond(first.id, { content: [{ type: "text", text: JSON.stringify(data.pending) }] });
await v.settle();
const f = frame();
f.contentWindow = { name: "pdw-frame" };

const validURL = "https://pdw.example.test/mutation-review/inline/requests/req-1/mutations/mut-print-1/pdf?exp=1797598800&sig=kid.abc";
const badURLs = [
  "https://evil.example/mutation-review/inline/requests/req-1/mutations/mut-print-1/pdf?exp=1&sig=s",
  "javascript:alert(1)",
  "https://pdw.example.test/mutation-review/inline/requests/req-2/mutations/mut-print-1/pdf?exp=1&sig=s",
  "https://pdw.example.test/mutation-review/inline/requests/req-1/mutations/mut-print-1/approve",
  "https://pdw.example.test/mutation-review/inline/requests/req-1/mutations/../../other/pdf?exp=1&sig=s",
  "https://pdw.example.test/mutation-review/inline/requests/req-1/mutations/%2e%2e/pdf?exp=1&sig=s",
  "https://pdw.example.test/mutation-review/inline/requests/req-1/mutations/a/b/pdf?exp=1&sig=s",
  "https://pdw.example.test/mutation-review/inline/requests/req-1/mutations//pdf?exp=1&sig=s",
];
// Impostor window and every invalid URL must be ignored.
v.deliverFrom({ name: "impostor" }, { source: "pdw-inline-review", requestId: "req-1", state: "open_link", url: validURL });
for (const url of badURLs) {
  v.deliverFrom(f.contentWindow, { source: "pdw-inline-review", requestId: "req-1", state: "open_link", url });
}
await v.settle();
if (v.sent.some((m) => m.method === "ui/open-link")) fail("forwarded invalid open_link: " + JSON.stringify(v.sent));

// Valid signed PDF URL for this request is forwarded to ui/open-link.
v.deliverFrom(f.contentWindow, { source: "pdw-inline-review", requestId: "req-1", state: "open_link", url: validURL });
const opened = await v.next((m) => m.method === "ui/open-link", "ui/open-link");
if (opened.params.url !== validURL) fail("opened url=" + opened.params.url);
`)
}

// While the view stays open and polling, it hands PDW's page a new link before
// the 10-minute signature ends. It never touches the frame itself, which would
// reload it under whoever is typing there, and never removes it while the page
// says it holds text, whatever happened to the request.
func TestReviewAppProactivelyRefreshesInlineFrameBeforeExpiry(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	service := NewService(newAPIFakeStore(reviewAppRequest()), Config{BaseURL: "https://pdw.example.test", Now: func() time.Time { return now }})
	baseStatus, _ := service.ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "req-1"})
	link := func(left time.Duration, sig string) ReviewStatus {
		status := baseStatus
		status.InlineURL = "https://pdw.example.test/mutation-review/inline/requests/req-1?exp=" + strconv.FormatInt(now.Add(left).Unix(), 10) + "&sig=" + sig
		return status
	}
	ended := baseStatus
	ended.Status, ended.Terminal = "rejected", true

	data, _ := json.Marshal(map[string]any{"near": link(time.Minute, "kid.near"), "fresh": link(10*time.Minute, "kid.fresh"), "later": link(11*time.Minute, "kid.later"), "ended": ended})
	mcpappstest.Run(t, ReviewAppHTML("https://pdw.example.test"), data, reviewAppScenarioPrelude+`
const answer = async (status, label) => {
  const poll = await v.next((m) => m.method === "tools/call", label);
  v.respond(poll.id, { content: [{ type: "text", text: JSON.stringify(status) }] });
  await v.settle();
};
await answer(data.near, "first poll");
const f = frame();
if (!f || f.getAttribute("src") !== data.near.inline_url) fail("initial src " + (f && f.getAttribute("src")));
const got = [];
f.contentWindow = { name: "pdw-frame", postMessage: (m) => got.push(JSON.parse(JSON.stringify(m))) };
const say = (state, busy) => v.deliverFrom(f.contentWindow, { source: "pdw-inline-review", requestId: "req-1", state, busy, height: 120 });
const untouched = (when) => { if (frame() !== f || f.getAttribute("src") !== data.near.inline_url) fail("the frame was touched " + when); };
say("ready", false);

await answer(data.fresh, "poll near the end");
const sig = (status) => new URL(status.inline_url).searchParams.get("sig");
if (got.length !== 1 || got[0].source !== "pdw-mutation-review" || got[0].requestId !== "req-1" || got[0].sig !== sig(data.fresh) || got[0].status !== "pending_review") fail("handed over " + JSON.stringify(got));
untouched("by the renewal");
say("renewed", true);

// The new link has long to go, so a newer one is not needed ...
await answer(data.later, "poll with time left");
if (got.length !== 1) fail("renewed too early: " + JSON.stringify(got[1]));
// ... until the page, holding text, says its link was refused.
say("expired", true);
await answer(data.later, "poll for the refused link");
if (got.length !== 2 || got[1].sig !== sig(data.later)) fail("no link after a refusal: " + JSON.stringify(got));
untouched("after a refusal");

// Decided elsewhere: the page hears it and stays while it holds text.
say("renewed", true);
await answer(data.ended, "poll after the decision");
if (got.length !== 3 || got[2].status !== "rejected" || got[2].sig) fail("the decision was not passed on: " + JSON.stringify(got));
untouched("while it held text");
say("decided", false);
if (frame()) fail("the frame stayed with nothing left in it");
`)
}
