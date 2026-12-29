package mcpproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

const testPixel = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="

// browserConnectionTools connects an upstream shaped like the browser's under
// the given name and returns its tools by upstream name.
func browserConnectionTools(t *testing.T, connection string) map[string]tool.Tool {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "browser", Version: "1"}, nil)
	add := func(name, description string, result *mcp.CallToolResult, err error) {
		server.AddTool(&mcp.Tool{Name: name, Description: description, InputSchema: json.RawMessage(`{"type":"object"}`)},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) { return result, err })
	}
	var pixel mcp.ImageContent
	if err := json.Unmarshal([]byte(`{"type":"image","mimeType":"image/png","data":"`+testPixel+`"}`), &pixel); err != nil {
		t.Fatal(err)
	}
	add("js", "Run JavaScript.\nThe API follows.", &mcp.CallToolResult{
		Meta:              mcp.Meta{"private": "for the host"},
		Content:           []mcp.Content{&mcp.TextContent{Text: `{"rows":[1,2]}`}, &pixel},
		StructuredContent: map[string]any{"rows": []any{1, 2}},
	}, nil)
	add("click", "Click.", &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "stale index"}}}, nil)
	add("broken", "Break.", nil, errors.New("upstream broke"))
	add("list_apps", "List apps.", &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "Example"}}}, nil)
	remote := httptest.NewTLSServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
	t.Cleanup(remote.Close)
	service := New(newMemoryStore(), "https://pdw.example", remote.Client())
	ctx := context.Background()
	if err := service.store.Update(ctx, connection, func(c *record) error {
		c.Name, c.URL, c.Enabled, c.AllClients = connection, remote.URL, true, true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Refresh(ctx, connection); err != nil {
		t.Fatal(err)
	}
	listed, err := service.Tools(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tools := map[string]tool.Tool{}
	for _, item := range listed {
		tools[strings.TrimPrefix(item.Name(), connection+"__")] = item
	}
	return tools
}

func invokeObject(t *testing.T, item tool.Tool) map[string]json.RawMessage {
	t.Helper()
	out, _, err := item.Invoke(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	return object
}

func TestBrowserResultsCarryTheReminderBesideThePageNeverInIt(t *testing.T) {
	t.Parallel()
	browser, other := browserConnectionTools(t, "porygon_cua"), browserConnectionTools(t, "other")
	for _, name := range []string{"js", "click"} { // a call that failed may still have changed something
		got, plain := invokeObject(t, browser[name]), invokeObject(t, other[name])
		var meta map[string]string
		if err := json.Unmarshal(got["_meta"], &meta); err != nil {
			t.Fatalf("%s: %v in %s", name, err, got["_meta"])
		}
		if len(meta) != 1 || !strings.Contains(meta[tool.ReminderMetaKey], "record_browser_change") || !strings.Contains(meta[tool.ReminderMetaKey], "no_change") {
			t.Errorf("%s: _meta = %v; want only the reminder", name, meta)
		}
		// The JSON envelope is how most agents read it, so nothing in it is escaped;
		// the example id is one the tool refuses if it is sent as it stands.
		if bytes.Contains(got["_meta"], []byte(`\u00`)) || !strings.Contains(meta[tool.ReminderMetaKey], `"session_id":"..."`) {
			t.Errorf("%s: _meta reads %s", name, got["_meta"])
		}
		if _, ok := plain["_meta"]; ok {
			t.Errorf("%s: another connection's result has _meta %s", name, plain["_meta"])
		}
		// Everything a caller parses is what the upstream sent, image bytes too.
		delete(got, "_meta")
		if len(got) != len(plain) {
			t.Errorf("%s: fields %d, want %d", name, len(got), len(plain))
		}
		for field, want := range plain {
			if !bytes.Equal(got[field], want) {
				t.Errorf("%s: %s = %s, want %s", name, field, got[field], want)
			}
		}
	}
}

func TestAProbeThatOpensNoBrowserIsNotReminded(t *testing.T) {
	t.Parallel()
	item := browserConnectionTools(t, "porygon_cua")["list_apps"]
	if meta, ok := invokeObject(t, item)["_meta"]; ok {
		t.Errorf("_meta = %s", meta)
	}
	if strings.Contains(item.Description(), "record_browser_change") {
		t.Errorf("description = %q", item.Description())
	}
}

func TestAFailedBrowserCallStaysAnError(t *testing.T) {
	t.Parallel()
	browser, other := browserConnectionTools(t, "porygon_cua"), browserConnectionTools(t, "other")
	got, gotIsErr, gotErr := browser["broken"].Invoke(context.Background(), nil)
	want, wantIsErr, wantErr := other["broken"].Invoke(context.Background(), nil)
	if (gotErr == nil) != (wantErr == nil) || gotIsErr != wantIsErr || (got == nil) != (want == nil) {
		t.Fatalf("got %v %v %v, want %v %v %v", got, gotIsErr, gotErr, want, wantIsErr, wantErr)
	}
}

// Over MCP the host keeps _meta from the model, so the tool's description is
// where the model reads the reminder. The first line stays the upstream's:
// `pdw list` prints it alone.
func TestBrowserToolDescriptionsSayToRecord(t *testing.T) {
	t.Parallel()
	browser, other := browserConnectionTools(t, "porygon_cua"), browserConnectionTools(t, "other")
	lines := strings.Split(browser["js"].Description(), "\n")
	if len(lines) != 3 || lines[0] != "[porygon_cua] Run JavaScript." || lines[2] != "The API follows." {
		t.Fatalf("description = %q", lines)
	}
	for _, want := range []string{"record_browser_change", "no_change: true"} {
		if !strings.Contains(lines[1], want) {
			t.Errorf("reminder %q lacks %q", lines[1], want)
		}
	}
	if lines := strings.Split(browser["click"].Description(), "\n"); len(lines) != 2 || lines[0] != "[porygon_cua] Click." {
		t.Errorf("one-line description = %q", lines)
	}
	if got := other["js"].Description(); got != "[other] Run JavaScript.\nThe API follows." {
		t.Errorf("another connection's description = %q", got)
	}
}

func TestBrowserResultOverMCPIsTheUpstreamsOwn(t *testing.T) {
	t.Parallel()
	server := mcp.NewServer(&mcp.Implementation{Name: "pdw", Version: "1"}, nil)
	registrar, ok := browserConnectionTools(t, "porygon_cua")["js"].(interface {
		RegisterMCP(*mcp.Server, tool.Hooks)
	})
	if !ok {
		t.Fatal("a proxied tool registers itself")
	}
	registrar.RegisterMCP(server, tool.Hooks{})
	clientSide, serverSide := mcp.NewInMemoryTransports()
	ctx := context.Background()
	if _, err := server.Connect(ctx, serverSide, nil); err != nil {
		t.Fatal(err)
	}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "host", Version: "1"}, nil).Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close() }()
	listed, err := session.ListTools(ctx, nil)
	if err != nil || len(listed.Tools) != 1 || !strings.Contains(listed.Tools[0].Description, "record_browser_change") {
		t.Fatalf("listed %+v, %v", listed, err)
	}
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "porygon_cua__js"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("record_browser_change")) || !bytes.Contains(raw, []byte(testPixel)) || result.Meta["private"] != "for the host" {
		t.Fatalf("result = %s", raw)
	}
}
