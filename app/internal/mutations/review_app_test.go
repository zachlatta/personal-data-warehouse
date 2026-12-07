package mutations

import (
	"context"
	"encoding/json"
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
	resource := ReviewAppResource()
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
	csp, _ := json.Marshal(content.Meta)
	if !strings.Contains(string(csp), `"connectDomains":[]`) {
		t.Fatalf("the view reaches nothing on its own: %s", csp)
	}
	html := content.Text
	for _, want := range []string{"ui/initialize", "ui/notifications/size-changed", "ui/open-link", "ui/message", "tools/call", `"` + ReviewStatusToolName + `"`, "2026-01-26", "--background", "--radius"} {
		if !strings.Contains(html, want) {
			t.Errorf("the view does not speak %s", want)
		}
	}
	// Self-contained: no external script, stylesheet, image or fetch.
	for _, banned := range []string{"<script src", "<link", "<img", "fetch(", "XMLHttpRequest", "innerHTML", "eval("} {
		if strings.Contains(html, banned) {
			t.Errorf("the view uses %s", banned)
		}
	}
	if _, err := resource.Read(context.Background(), &mcp.ReadResourceRequest{Params: &mcp.ReadResourceParams{URI: "ui://pdw/other"}}); err == nil {
		t.Fatal("read another URI")
	}
}

// The view in a mock MCP Apps host: initialize with a dark theme, the
// proposal's input and result, live status through the app-only tool, the
// review link, and feedback sent back to the agent. Every tool call it makes
// is the read-only status tool.
func TestReviewAppDrivesTheBridgeInAMockHost(t *testing.T) {
	service := NewService(newAPIFakeStore(reviewAppRequest()), Config{BaseURL: "https://pdw.example.test"})
	status, err := service.ReviewStatus(agentContext("tok-a", "agent-a"), ReviewStatusInput{RequestID: "req-1"})
	if err != nil {
		t.Fatal(err)
	}
	approved := status
	approved.Status, approved.Terminal = "succeeded", true
	data, _ := json.Marshal(map[string]any{"pending": status, "done": approved})
	mcpappstest.Run(t, ReviewAppHTML(), data, `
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
