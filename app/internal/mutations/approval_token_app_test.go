package mutations

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps/mcpappstest"
)

func TestApprovalTokenAppResourceFramesOnlyPDW(t *testing.T) {
	t.Parallel()
	svc := NewService(nil, Config{BaseURL: "https://pdw.example.test/"})
	res := svc.ApprovalTokenAppResource()
	if res.Resource.URI != ApprovalTokenAppURI {
		t.Fatalf("uri %s", res.Resource.URI)
	}
	read, err := res.Read(context.Background(), &mcp.ReadResourceRequest{Params: &mcp.ReadResourceParams{URI: ApprovalTokenAppURI}})
	if err != nil {
		t.Fatal(err)
	}
	html := read.Contents[0].Text
	if !strings.Contains(html, `var PDW_ORIGIN = "https://pdw.example.test";`) || strings.Contains(html, "__PDW_ORIGIN__") {
		t.Fatal("origin not filled in")
	}
	csp := read.Contents[0].Meta["ui"].(map[string]any)["csp"].(map[string]any)
	if frames := csp["frameDomains"].([]any); len(frames) != 1 || frames[0] != "https://pdw.example.test" {
		t.Fatalf("frame domains %v", frames)
	}
	if len(csp["connectDomains"].([]any)) != 0 {
		t.Fatal("the view must fetch nothing itself")
	}
}

// The view in a mock host: it frames the embed URL while the request is
// pending, polls the app-only status tool, and drops the frame once decided.
func TestApprovalTokenAppViewFramesWhilePendingAndStopsWhenDecided(t *testing.T) {
	t.Parallel()
	html := ApprovalTokenAppHTML("https://pdw.example.test")
	pending, _ := json.Marshal(ApprovalTokenView{
		ID: "abcdefgh23456712", Status: ApprovalTokenPending, NeedsDecision: true, ReviewURL: "https://pdw.example.test/approval-tokens/abcdefgh23456712",
		EmbedURL:          "https://pdw.example.test/inline-review/approval-tokens/abcdefgh23456712?exp=4102444800&sig=kid.mac",
		RequestedByClient: "codex", Reason: "tidy the inbox", Scope: "operations", Actions: []string{"approve"}, HighRisk: []string{GmailSendEmailOperation},
		Targets: []string{"Send email to ANY recipient", "Send texts, only to +1 555 555 0123"}, UnlimitedTargets: []string{"Send email to ANY recipient"},
	})
	decided, _ := json.Marshal(ApprovalTokenView{ID: "abcdefgh23456712", Status: ApprovalTokenApproved, ReviewURL: "https://pdw.example.test/approval-tokens/abcdefgh23456712", Actions: []string{}, HighRisk: []string{}})
	data, _ := json.Marshal(map[string]string{"pending": string(pending), "decided": string(decided)})
	mcpappstest.Run(t, html, data, `
const init = await view.next((m) => m.method === "ui/initialize", "ui/initialize");
view.respond(init.id, { protocolVersion: "2026-01-26" });
view.notify("ui/notifications/tool-result", { content: [{ type: "text", text: data.pending }] });
const poll = await view.next((m) => m.method === "tools/call", "status poll");
if (poll.params.name !== "approval_token_review_status" || poll.params.arguments.id !== "abcdefgh23456712") fail("poll " + JSON.stringify(poll.params));
const frameBox = view.document.getElementById("inline-frame");
if (frameBox.children.length !== 1 || !frameBox.children[0].getAttribute("src").startsWith("https://pdw.example.test/inline-review/approval-tokens/abcdefgh23456712?")) fail("no frame");
const text = view.document.getElementById("app").textContent;
for (const want of ["codex asks for an approval token", "tidy the inbox", "gmail.send_email. Send email to ANY recipient", "Send texts, only to +1 555 555 0123", "pending"]) if (!text.includes(want)) fail("missing " + want);
view.respond(poll.id, { content: [{ type: "text", text: data.decided }] });
await view.settle();
if (frameBox.children.length !== 0) fail("the frame stayed after the decision");
if (view.document.getElementById("status").textContent !== "approved") fail("status " + view.document.getElementById("status").textContent);
view.document.getElementById("open").click();
const link = await view.next((m) => m.method === "ui/open-link", "open-link");
if (link.params.url !== "https://pdw.example.test/approval-tokens/abcdefgh23456712") fail("link " + link.params.url);
`)
}

// An embed URL for another path or origin is never framed.
func TestApprovalTokenAppViewRefusesAForeignEmbed(t *testing.T) {
	t.Parallel()
	html := ApprovalTokenAppHTML("https://pdw.example.test")
	for _, embed := range []string{
		"https://evil.example/inline-review/approval-tokens/abcdefgh23456712?exp=4102444800&sig=k.m",
		"https://pdw.example.test/mutation-review/inline/requests/abcdefgh23456712?exp=4102444800&sig=k.m",
	} {
		pending, _ := json.Marshal(ApprovalTokenView{ID: "abcdefgh23456712", Status: ApprovalTokenPending, NeedsDecision: true, EmbedURL: embed, ReviewURL: "https://pdw.example.test/approval-tokens/abcdefgh23456712"})
		data, _ := json.Marshal(map[string]string{"pending": string(pending)})
		mcpappstest.Run(t, html, data, `
const init = await view.next((m) => m.method === "ui/initialize", "ui/initialize");
view.respond(init.id, {});
view.notify("ui/notifications/tool-result", { content: [{ type: "text", text: data.pending }] });
await view.settle();
if (view.document.getElementById("inline-frame").children.length) fail("framed a foreign embed");
`)
	}
}
