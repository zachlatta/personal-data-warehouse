package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/api"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpproxy"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// newExampleConnection serves the HTTP tools API over a real registry with an
// invented upstream connected as example_conn, and returns its URL and the
// names of the tools the upstream was asked to run.
func newExampleConnection(t *testing.T) (string, func() []string) {
	t.Helper()
	calls := make(chan string, 100)
	upstream := mcp.NewServer(&mcp.Implementation{Name: "example", Version: "1"}, nil)
	for name, visibility := range map[string]any{"show": nil, "fails": []any{"model", "app"}, "card": []any{"app"}, "no_one": []any{}} {
		ui := map[string]any{"resourceUri": "ui://example/view"}
		if visibility != nil {
			ui["visibility"] = visibility
		}
		upstream.AddTool(&mcp.Tool{Name: name, Description: "Example " + name + ".", InputSchema: json.RawMessage(`{"type":"object"}`), Meta: mcp.Meta{"ui": ui}},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				calls <- name
				return &mcp.CallToolResult{
					Meta:              mcp.Meta{"ui": map[string]any{"resourceUri": "ui://example/view"}, "example/private": "for-the-card"},
					Content:           []mcp.Content{&mcp.TextContent{Text: "hello", Meta: mcp.Meta{"example/private": "for-the-card"}}},
					StructuredContent: map[string]any{"answer": 42},
					IsError:           name == "fails",
				}, nil
			})
	}
	remote := httptest.NewTLSServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true, DisableLocalhostProtection: true}))
	t.Cleanup(remote.Close)
	// The management API takes only a public name, which is dialled here.
	remote.Client().Transport.(*http.Transport).DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, remote.Listener.Addr().String())
	}
	service := mcpproxy.New(mcpproxy.NewMemoryStore(), "https://pdw.example.com", remote.Client())
	admin := http.NewServeMux()
	service.Register(admin, func(h http.Handler) http.Handler { return h })
	for _, step := range []struct{ path, body string }{
		{"/api/connections", `{"name":"example_conn","url":"https://example.com/mcp","all_clients":true}`},
		{"/api/connections/example_conn/refresh", `{}`},
	} {
		rec := httptest.NewRecorder()
		admin.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, step.path, strings.NewReader(step.body)))
		if rec.Code >= 300 {
			t.Fatalf("%s: %d %s", step.path, rec.Code, rec.Body)
		}
	}
	tools, _, toolless, err := service.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(api.NewHandler(tool.NewRegistry(tools).WithToolless(toolless), slog.New(slog.DiscardHandler)))
	t.Cleanup(srv.Close)
	return srv.URL, func() []string {
		var names []string
		for len(calls) > 0 {
			names = append(names, <-calls)
		}
		return names
	}
}

// pdw prints a connected tool's result without what its server marks for its
// card, and neither lists nor calls a tool that is for the card only.
func TestCLILeavesOutWhatAConnectedServerMarksForItsCard(t *testing.T) {
	t.Parallel()
	url, called := newExampleConnection(t)

	for _, args := range [][]string{{"list"}, {"list", "--json"}} {
		stdout, stderr, code := runCLI(t, url, "", args...)
		if code != 0 || !strings.Contains(stdout, "example_conn__show") || !strings.Contains(stdout, "example_conn__fails") {
			t.Fatalf("pdw %v = %d\n%s%s", args, code, stdout, stderr)
		}
		if strings.Contains(stdout, "example_conn__card") || strings.Contains(stdout, "example_conn__no_one") {
			t.Errorf("pdw %v lists a card-only tool:\n%s", args, stdout)
		}
	}

	for name, isError := range map[string]bool{"show": false, "fails": true} {
		stdout, stderr, code := runCLI(t, url, "", "call", "example_conn__"+name, "--data", "{}")
		if (code != 0) != isError {
			t.Errorf("pdw call %s = %d: %s", name, code, stderr)
		}
		var got, want any
		wanted := `{"_meta":{"ui":{"resourceUri":"ui://example/view"}},"content":[{"type":"text","text":"hello"}],"structuredContent":{"answer":42}`
		if isError {
			wanted += `,"isError":true`
		}
		if json.Unmarshal([]byte(stdout), &got) != nil || json.Unmarshal([]byte(wanted+"}"), &want) != nil {
			t.Fatalf("pdw call %s printed %s", name, stdout)
		}
		a, _ := json.Marshal(got)
		b, _ := json.Marshal(want)
		if string(a) != string(b) {
			t.Errorf("pdw call %s\n got %s\nwant %s", name, a, b)
		}
		if ran := called(); !slices.Equal(ran, []string{name}) {
			t.Errorf("pdw call %s reached the upstream as %v", name, ran)
		}
	}

	for _, name := range []string{"example_conn__card", "example_conn__no_one"} {
		stdout, stderr, code := runCLI(t, url, "", "call", name, "--data", "{}")
		if code == 0 || stdout != "" || !strings.Contains(stderr, "for the connected server's card only") {
			t.Errorf("pdw call %s = %d\n%s%s", name, code, stdout, stderr)
		}
		// describe does not know the tool, so pointing there is a dead end.
		if strings.Contains(stderr, "pdw describe") {
			t.Errorf("pdw call %s points at pdw describe: %s", name, stderr)
		}
		if ran := called(); len(ran) != 0 {
			t.Errorf("a refused call reached the upstream: %v", ran)
		}
	}
}
