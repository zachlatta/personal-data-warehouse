package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpproxy"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// reminderSession is PDW's MCP server with one invented upstream connected
// twice: as the browser, and as a connection PDW says nothing about.
func reminderSession(t *testing.T) *mcp.ClientSession {
	t.Helper()
	upstream := mcp.NewServer(&mcp.Implementation{Name: "example", Version: "1"}, nil)
	for name, result := range map[string]*mcp.CallToolResult{
		"js": {
			Meta:              privateMeta(),
			Content:           []mcp.Content{&mcp.TextContent{Text: `{"rows":[1,2]}`}, &mcp.ImageContent{MIMEType: "image/png", Data: []byte("\x89PNG\x00\xff not a real one")}},
			StructuredContent: map[string]any{"rows": []any{1.0, 2.0}},
		},
		"plain":     {Content: []mcp.Content{&mcp.TextContent{Text: "done"}}},
		"click":     {Content: []mcp.Content{&mcp.TextContent{Text: "stale index"}}, IsError: true},
		"list_apps": {Meta: privateMeta(), Content: []mcp.Content{&mcp.TextContent{Text: "Example"}}},
	} {
		upstream.AddTool(&mcp.Tool{Name: name, Description: "Example " + name + ".", InputSchema: json.RawMessage(`{"type":"object"}`)},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) { return result, nil })
	}
	remote := httptest.NewTLSServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true, DisableLocalhostProtection: true}))
	t.Cleanup(remote.Close)
	// connectUpstream takes only a public name, which is dialled here.
	remote.Client().Transport.(*http.Transport).DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, remote.Listener.Addr().String())
	}
	service := mcpproxy.New(mcpproxy.NewMemoryStore(), "https://pdw.example.com", remote.Client())
	admin := http.NewServeMux()
	service.Register(admin, func(h http.Handler) http.Handler { return h })
	connectUpstream(t, admin, "porygon_cua", "https://example.com/mcp")
	connectUpstream(t, admin, "example_conn", "https://example.com/mcp")
	proxied, _, _, err := service.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	registry, _ := buildRegistry(fakeRunner{results: map[string]query.RawResult{}}, query.Options{MaxRows: 5, MaxFieldChars: 100}, nil, slog.Default(), proxied...)
	return connectMCP(t, registry)
}

func callObject(t *testing.T, session *mcp.ClientSession, name string, args map[string]any) map[string]json.RawMessage {
	t.Helper()
	result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	return object
}

func TestConnectionCallAddsOnlyTheReminderToABrowserResult(t *testing.T) {
	t.Parallel()
	session := reminderSession(t)
	for name, reminded := range map[string]bool{"js": true, "plain": true, "click": true, "list_apps": false} {
		got := callObject(t, session, "connection_call", map[string]any{"tool": "porygon_cua__" + name})
		plain := callObject(t, session, "connection_call", map[string]any{"tool": "example_conn__" + name})
		var meta, plainMeta map[string]json.RawMessage
		_ = json.Unmarshal(got["_meta"], &meta)
		_ = json.Unmarshal(plain["_meta"], &plainMeta)
		if _, ok := plainMeta[tool.ReminderMetaKey]; ok {
			t.Errorf("%s: another connection's result is reminded: %s", name, plain["_meta"])
		}
		if text := string(meta[tool.ReminderMetaKey]); strings.Contains(text, "record_browser_change") != reminded {
			t.Errorf("%s: reminder %q, want one: %v", name, text, reminded)
		}
		// Beside it, _meta is what any connection's is (ui, and nothing for the card).
		delete(meta, tool.ReminderMetaKey)
		if len(meta) != len(plainMeta) || string(meta["ui"]) != string(plainMeta["ui"]) {
			t.Errorf("%s: _meta %s, want %s and the reminder", name, got["_meta"], plain["_meta"])
		}
		if name == "js" && len(meta["ui"]) == 0 {
			t.Error("js: ui is gone")
		}
		delete(got, "_meta")
		delete(plain, "_meta")
		if len(got) != len(plain) {
			t.Errorf("%s: fields %v, want %v", name, got, plain)
		}
		for field, want := range plain {
			if string(got[field]) != string(want) {
				t.Errorf("%s: %s = %s, want %s", name, field, got[field], want)
			}
		}
	}
}

// The model reads what connection_call returns from its description, and the
// reminder itself from the tool's own; a listing's one-line summaries stay short.
func TestConnectionToolsDescribeTheReminder(t *testing.T) {
	t.Parallel()
	session := reminderSession(t)
	if got := toolNames(t, session)["connection_call"].Description; !strings.Contains(got, tool.ReminderMetaKey) {
		t.Errorf("connection_call does not say its _meta can hold %s: %s", tool.ReminderMetaKey, got)
	}
	doc := string(callObject(t, session, "connections", map[string]any{"tool": "porygon_cua__js"})["content"])
	if !strings.Contains(doc, "record_browser_change") {
		t.Errorf("the tool's description has no reminder: %s", doc)
	}
	listed := string(callObject(t, session, "connections", map[string]any{"connection": "porygon_cua"})["content"])
	if strings.Contains(listed, "PDW:") || !strings.Contains(listed, "Example js.") {
		t.Errorf("summaries = %s", listed)
	}
}
