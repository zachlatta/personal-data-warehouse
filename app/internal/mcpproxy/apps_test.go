package mcpproxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps/mcpappstest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// boardView is an upstream MCP App written for its own server: it calls the
// app-only tool by its upstream name and, like the MCP Apps SDK, ignores any
// message whose source is not the window it posts to.
const boardView = `<!doctype html><html><head><meta charset="utf-8"><script>
var host = window.parent;
window.addEventListener("message", function (e) {
  if (e.source !== host || !e.data || e.data.id !== 1) return;
  host.postMessage({ jsonrpc: "2.0", method: "ui/notifications/initialized", params: { refreshed: e.data.result.structuredContent.refreshed } }, "*");
});
host.postMessage({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "refresh_board", arguments: { board: "b1" } } }, "*");
</script></head><body>board</body></html>`

var boardCSP = map[string]any{"ui": map[string]any{
	"csp":           map[string]any{"connectDomains": []any{"https://api.board.example"}, "resourceDomains": []any{"https://cdn.board.example"}},
	"permissions":   map[string]any{"clipboardWrite": map[string]any{}},
	"prefersBorder": false,
}}

type boardUpstream struct {
	mu       sync.Mutex
	reads    []string
	calls    []string
	oversize bool
}

func (u *boardUpstream) server() *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: "board", Version: "1"}, nil)
	object := json.RawMessage(`{"type":"object"}`)
	record := func(name string) {
		u.mu.Lock()
		u.calls = append(u.calls, name)
		u.mu.Unlock()
	}
	server.AddTool(&mcp.Tool{Name: "show_board", Description: "Show a board.", InputSchema: object,
		Meta: mcp.Meta{"ui": map[string]any{"resourceUri": "ui://board/view", "visibility": []any{"model", "app"}}, "vendor": "kept"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			record("show_board")
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "shown"}}}, nil
		})
	server.AddTool(&mcp.Tool{Name: "refresh_board", Description: "Refresh (view only).", InputSchema: object,
		Meta: mcp.Meta{"ui": map[string]any{"resourceUri": "ui://board/view", "visibility": []any{"app"}}}},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			record("refresh_board " + string(req.Params.Arguments))
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}, StructuredContent: map[string]any{"refreshed": true}}, nil
		})
	server.AddTool(&mcp.Tool{Name: "plain", Description: "No view.", InputSchema: object},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "plain"}}}, nil
		})
	read := func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		u.mu.Lock()
		u.reads = append(u.reads, req.Params.URI)
		oversize := u.oversize
		u.mu.Unlock()
		text := boardView
		if oversize {
			text = strings.Repeat("x", mcpapps.MaxResourceBytes+1)
		}
		return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: req.Params.URI, MIMEType: mcpapps.MIMEType, Text: text, Meta: boardCSP}}}, nil
	}
	server.AddResource(&mcp.Resource{URI: "ui://board/view", Name: "board-view", Description: "The board.", MIMEType: mcpapps.MIMEType, Meta: boardCSP}, read)
	server.AddResource(&mcp.Resource{URI: "ui://board/listed-only", Name: "listed", MIMEType: mcpapps.MIMEType}, read)
	server.AddResource(&mcp.Resource{URI: "file:///etc/secret", Name: "secret", MIMEType: "text/plain"}, func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "file:///etc/secret", Text: "secret"}}}, nil
	})
	return server
}

// newBoardConnection connects an upstream with views as connection "air",
// shared with clients (all clients when none are named).
func newBoardConnection(t *testing.T, clients ...string) (*Service, *boardUpstream) {
	t.Helper()
	upstream := &boardUpstream{}
	server := upstream.server()
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	remote := httptest.NewTLSServer(handler)
	t.Cleanup(remote.Close)
	store := newMemoryStore()
	service := New(store, "https://pdw.example", remote.Client())
	ctx := context.Background()
	if err := store.Update(ctx, "air", func(c *record) error {
		c.Name, c.URL, c.Enabled = "air", remote.URL, true
		c.AllClients = len(clients) == 0
		c.Clients = clients
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Refresh(ctx, "air"); err != nil {
		t.Fatal(err)
	}
	return service, upstream
}

func clientContext(name string) context.Context {
	ctx := pdwauth.WithClientNameHolder(context.Background())
	pdwauth.SetClientName(ctx, name)
	return ctx
}

func TestNamespacedUIURIRoundTrips(t *testing.T) {
	uri := NamespacedUIURI("air", "ui://board/view?x=1")
	if uri != "ui://connections/air/board/view?x=1" {
		t.Fatal(uri)
	}
	connection, upstream, ok := ParseNamespacedUIURI(uri)
	if !ok || connection != "air" || upstream != "ui://board/view?x=1" {
		t.Fatalf("parsed %q %q %v", connection, upstream, ok)
	}
	for _, bad := range []string{"ui://pdw/mutation-review", "ui://connections/air", "ui://connections/air/", "ui://connections/AIR/x", "ui://connections//x", "https://connections/air/x"} {
		if _, _, ok := ParseNamespacedUIURI(bad); ok {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestDiscoveryKeepsToolMetaAndNamespacesViews(t *testing.T) {
	service, _ := newBoardConnection(t)
	tools, err := service.Tools(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*proxyTool{}
	for _, tl := range tools {
		byName[tl.Name()] = tl.(*proxyTool)
	}
	show, refresh, plain := byName["air__show_board"], byName["air__refresh_board"], byName["air__plain"]
	if show == nil || refresh == nil || plain == nil {
		t.Fatalf("tools = %v", byName)
	}
	ui, ok := show.AppUI()
	if !ok || ui.ResourceURI != "ui://connections/air/board/view" || !ui.ModelVisible() || !ui.AppVisible() {
		t.Fatalf("show_board ui = %+v %v", ui, ok)
	}
	ui, ok = refresh.AppUI()
	if !ok || ui.ModelVisible() || !ui.AppVisible() {
		t.Fatalf("refresh_board must stay app-only: %+v", ui)
	}
	if _, ok := plain.AppUI(); ok {
		t.Fatal("a tool without a view declared one")
	}
	meta, _ := json.Marshal(show.mcpMeta())
	if string(meta) != `{"ui":{"resourceUri":"ui://connections/air/board/view","visibility":["model","app"]},"vendor":"kept"}` {
		t.Fatalf("meta = %s", meta)
	}
	if show.definition.Meta["ui"].(map[string]any)["resourceUri"] != "ui://board/view" {
		t.Fatal("the stored upstream definition was rewritten")
	}

	views, err := uiViews(service, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var uris []string
	for _, v := range views {
		uris = append(uris, v.Resource.URI)
		if strings.Contains(v.Resource.URI, "secret") {
			t.Fatal("a non-ui:// resource was listed")
		}
	}
	if strings.Join(uris, ",") != "ui://connections/air/board/listed-only,ui://connections/air/board/view" {
		t.Fatalf("views = %v", uris)
	}
}

func TestReadUIResourceProxiesTheViewAndKeepsItsMeta(t *testing.T) {
	service, upstream := newBoardConnection(t)
	result, err := service.ReadUIResource(context.Background(), "ui://connections/air/board/view")
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Contents) != 1 {
		t.Fatalf("contents = %d", len(result.Contents))
	}
	content := result.Contents[0]
	if content.URI != "ui://connections/air/board/view" || content.MIMEType != mcpapps.MIMEType {
		t.Fatalf("uri/mime = %s %s", content.URI, content.MIMEType)
	}
	meta, _ := json.Marshal(content.Meta)
	want, _ := json.Marshal(boardCSP)
	if string(meta) != string(want) {
		t.Fatalf("_meta.ui changed: %s", meta)
	}
	if !strings.Contains(content.Text, `"air__"`) || !strings.Contains(content.Text, "<body>board</body>") || strings.Index(content.Text, "data-pdw-mcp-app-shim") > strings.Index(content.Text, "var host") {
		t.Fatalf("view = %s", content.Text)
	}
	if len(upstream.reads) != 1 || upstream.reads[0] != "ui://board/view" {
		t.Fatalf("upstream read %v", upstream.reads)
	}

	// Only declared ui:// views are read; PDW is not a general resource proxy.
	for _, uri := range []string{"ui://connections/air/board/undeclared", "ui://connections/air/etc/secret", "ui://connections/nope/board/view", "file:///etc/secret"} {
		if _, err := service.ReadUIResource(context.Background(), uri); err == nil || !strings.Contains(err.Error(), "not found") {
			t.Errorf("%s: %v", uri, err)
		}
	}
	if len(upstream.reads) != 1 {
		t.Fatalf("an undeclared URI reached the upstream: %v", upstream.reads)
	}

	upstream.oversize = true
	if _, err := service.ReadUIResource(context.Background(), "ui://connections/air/board/view"); err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Fatalf("oversize view: %v", err)
	}
}

func TestViewsFollowTheConnectionsClientAllowlist(t *testing.T) {
	service, upstream := newBoardConnection(t, "t3code")
	allowed, other := clientContext("t3code"), clientContext("someone-else")
	if views, _ := uiViews(service, allowed); len(views) != 2 {
		t.Fatalf("allowed client sees %d views", len(views))
	}
	if views, _ := uiViews(service, other); len(views) != 0 {
		t.Fatalf("another client sees %d views", len(views))
	}
	if views, _ := uiViews(service, context.Background()); len(views) != 0 {
		t.Fatalf("an unnamed caller sees %d views", len(views))
	}
	if _, err := service.ReadUIResource(other, "ui://connections/air/board/view"); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("another client read the view: %v", err)
	}
	if len(upstream.reads) != 0 {
		t.Fatal("a refused read reached the upstream")
	}
	if _, err := service.ReadUIResource(allowed, "ui://connections/air/board/view"); err != nil {
		t.Fatal(err)
	}

	// Disabling the connection hides its views from everyone.
	_ = service.store.Update(context.Background(), "air", func(c *record) error { c.Enabled = false; return nil })
	if views, _ := uiViews(service, allowed); len(views) != 0 {
		t.Fatal("a disabled connection's views are listed")
	}
	if _, err := service.ReadUIResource(allowed, "ui://connections/air/board/view"); err == nil {
		t.Fatal("a disabled connection's view was read")
	}
}

// End to end through a host: the proxied tools and views registered on an MCP
// server the way PDW's server registers them, a host client that lists the
// tool, reads its view, mounts it, and forwards the view's own (upstream-named)
// call to the app-only tool.
func TestMockHostRendersAProxiedViewAndItsAppOnlyCallReachesTheUpstream(t *testing.T) {
	service, upstream := newBoardConnection(t)
	tools, _ := service.Tools(context.Background())
	views, _ := uiViews(service, context.Background())
	server := mcp.NewServer(&mcp.Implementation{Name: "pdw", Version: "0"}, &mcp.ServerOptions{Capabilities: mcpapps.ServerCapabilities()})
	for _, tl := range tools {
		tl.RegisterMCP(server, tool.Hooks{})
	}
	mcpapps.Register(server, views)
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = server.Run(ctx, serverTransport) }()
	host, err := mcp.NewClient(&mcp.Implementation{Name: "mock-host", Version: "0"}, nil).Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Close() })
	if caps := host.InitializeResult().Capabilities; caps.Resources == nil || caps.Extensions[mcpapps.ExtensionID] == nil {
		t.Fatalf("capabilities = %+v", caps)
	}

	listed, err := host.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var shown *mcp.Tool
	for _, tl := range listed.Tools {
		if tl.Name == "air__show_board" {
			shown = tl
		}
	}
	ui, ok := mcpapps.ToolUIFromMeta(shown.Meta)
	if shown == nil || !ok {
		t.Fatal("the host cannot find the view")
	}
	read, err := host.ReadResource(ctx, &mcp.ReadResourceParams{URI: ui.ResourceURI})
	if err != nil {
		t.Fatal(err)
	}
	html := read.Contents[0].Text

	// Mount the view and forward the tools/call it sends, as the host would.
	out := mcpappstest.Run(t, html, nil, `
const call = await view.next((m) => m.method === "tools/call", "tools/call");
if (call.params.name !== "air__refresh_board") fail("the view's call was not namespaced: " + call.params.name);
console.log("CALL " + JSON.stringify(call.params));
view.respond(call.id, { content: [{ type: "text", text: "ok" }], structuredContent: { refreshed: true } });
const done = await view.next((m) => m.method === "ui/notifications/initialized", "initialized");
if (done.params.refreshed !== true) fail("the view did not receive the host's answer: " + JSON.stringify(done));
`)
	var forwarded mcp.CallToolParams
	_, line, found := strings.Cut(out, "CALL ")
	if !found {
		t.Fatalf("no call: %s", out)
	}
	line, _, _ = strings.Cut(line, "\n")
	if err := json.Unmarshal([]byte(line), &forwarded); err != nil {
		t.Fatal(err)
	}
	result, err := host.CallTool(ctx, &mcp.CallToolParams{Name: forwarded.Name, Arguments: forwarded.Arguments})
	if err != nil || result.IsError {
		t.Fatalf("app-only call: %v %+v", err, result)
	}
	upstream.mu.Lock()
	defer upstream.mu.Unlock()
	if len(upstream.calls) != 1 || upstream.calls[0] != `refresh_board {"board":"b1"}` {
		t.Fatalf("upstream calls = %v", upstream.calls)
	}
}

// A view whose mimeType is spelled with whitespace or another case is still a
// view: its tool calls are prefixed, and its mimeType passes through as sent.
func TestRewriteUIContentsHandlesMIMETypeSpellings(t *testing.T) {
	for _, mimeType := range []string{"text/html; profile=mcp-app", "Text/HTML;Profile=MCP-App"} {
		out, err := rewriteUIContents("air", "ui://board/view", "ui://connections/air/board/view", &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "ui://board/view", MIMEType: mimeType, Text: "<html><head></head></html>"}}})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.Contents[0].Text, `"air__"`) || out.Contents[0].MIMEType != mimeType {
			t.Fatalf("%q: %+v", mimeType, out.Contents[0])
		}
	}
	out, err := rewriteUIContents("air", "ui://board/view", "ui://connections/air/board/view", &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "ui://board/view", MIMEType: "text/plain", Text: "<head>"}}})
	if err != nil || strings.Contains(out.Contents[0].Text, "air__") {
		t.Fatalf("a non-view was rewritten: %+v %v", out, err)
	}
}

// uiViews is the views half of Snapshot: the upstream views the caller in
// ctx may read.
func uiViews(s *Service, ctx context.Context) ([]mcpapps.Resource, error) {
	_, views, _, err := s.Snapshot(ctx)
	return views, err
}
