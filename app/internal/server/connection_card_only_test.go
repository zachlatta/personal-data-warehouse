package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/api"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpproxy"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
)

// cardSecret is what the invented upstream marks for its card only, at every
// level of a result that can carry _meta.
const cardSecret = "for-the-card-only"

// exampleUpstream is an invented MCP server with one tool per visibility.
type exampleUpstream struct {
	mu    sync.Mutex
	calls []string
}

func (u *exampleUpstream) called() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return slices.Clone(u.calls)
}

func privateMeta() mcp.Meta {
	return mcp.Meta{"ui": map[string]any{"resourceUri": "ui://example/view"}, "example/private": cardSecret}
}

func exampleResult(isError bool) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		Meta: privateMeta(),
		Content: []mcp.Content{
			&mcp.TextContent{Text: "hello", Meta: mcp.Meta{"example/private": cardSecret}},
			&mcp.EmbeddedResource{
				Meta:     mcp.Meta{"example/private": cardSecret},
				Resource: &mcp.ResourceContents{URI: "https://example.com/note", MIMEType: "text/plain", Text: "note", Meta: privateMeta()},
			},
		},
		StructuredContent: map[string]any{"answer": 42.0, "_meta": "the tool's own field"},
		IsError:           isError,
	}
}

func (u *exampleUpstream) server() *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: "example", Version: "1"}, nil)
	add := func(name string, meta mcp.Meta, result func() *mcp.CallToolResult) {
		server.AddTool(&mcp.Tool{Name: name, Description: "Example " + name + ".", InputSchema: json.RawMessage(`{"type":"object"}`), Meta: meta},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				u.mu.Lock()
				u.calls = append(u.calls, name)
				u.mu.Unlock()
				return result(), nil
			})
	}
	visible := func(to ...any) mcp.Meta {
		return mcp.Meta{"ui": map[string]any{"resourceUri": "ui://example/view", "visibility": to}}
	}
	ok := func() *mcp.CallToolResult { return exampleResult(false) }
	add("unsaid", mcp.Meta{"ui": map[string]any{"resourceUri": "ui://example/view"}}, ok)
	add("no_meta", nil, ok)
	add("for_model", visible("model"), ok)
	add("for_both", visible("model", "app"), ok)
	add("fails", visible("model", "app"), func() *mcp.CallToolResult { return exampleResult(true) })
	add("only_private", visible("model", "app"), func() *mcp.CallToolResult {
		return &mcp.CallToolResult{Meta: mcp.Meta{"example/private": cardSecret}, Content: []mcp.Content{&mcp.TextContent{Text: "hello"}}}
	})
	add("for_card", visible("app"), ok)
	add("for_other", mcp.Meta{"ui": map[string]any{"visibility": []any{"other"}}}, ok)
	add("for_no_one", mcp.Meta{"ui": map[string]any{"visibility": []any{}}}, ok)
	return server
}

// connectUpstream adds server to service as connection name, the way an
// administrator does.
func connectUpstream(t *testing.T, admin http.Handler, name, url string) {
	t.Helper()
	for _, step := range []struct{ path, body string }{
		{"/api/connections", `{"name":"` + name + `","url":"` + url + `","all_clients":true}`},
		{"/api/connections/" + name + "/refresh", `{}`},
	} {
		rec := httptest.NewRecorder()
		admin.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, step.path, strings.NewReader(step.body)))
		if rec.Code >= 300 {
			t.Fatalf("%s: %d %s", step.path, rec.Code, rec.Body)
		}
	}
}

// exampleSurfaces is PDW's MCP server and its HTTP tools API over one real
// registry, with the invented upstream connected as example_conn.
func exampleSurfaces(t *testing.T) (*exampleUpstream, *mcp.ClientSession, *httptest.Server) {
	t.Helper()
	upstream := &exampleUpstream{}
	server := upstream.server()
	cardsOnly := mcp.NewServer(&mcp.Implementation{Name: "cards", Version: "1"}, nil)
	cardsOnly.AddTool(&mcp.Tool{Name: "refresh", InputSchema: json.RawMessage(`{"type":"object"}`), Meta: mcp.Meta{"ui": map[string]any{"visibility": []any{"app"}}}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return exampleResult(false), nil
		})
	remote := httptest.NewTLSServer(mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		if r.URL.Path == "/cards" {
			return cardsOnly
		}
		return server
	}, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true, DisableLocalhostProtection: true}))
	t.Cleanup(remote.Close)

	service := mcpproxy.New(mcpproxy.NewMemoryStore(), "https://pdw.example.com", remote.Client())
	admin := http.NewServeMux()
	service.Register(admin, func(h http.Handler) http.Handler { return h })
	// The management API takes only a public name, which is dialled here. The
	// test server's certificate is valid for example.com.
	remote.Client().Transport.(*http.Transport).DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, remote.Listener.Addr().String())
	}
	connectUpstream(t, admin, "example_conn", "https://example.com/mcp")
	connectUpstream(t, admin, "cards_conn", "https://example.com/cards")

	proxied, _, toolless, err := service.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	registry, _ := buildRegistry(fakeRunner{results: map[string]query.RawResult{}}, query.Options{MaxRows: 5, MaxFieldChars: 100}, nil, slog.Default(), proxied...)
	registry.WithToolless(toolless)
	apiServer := httptest.NewServer(api.NewHandler(registry.Filter(toolShowsOnCLI), slog.New(slog.DiscardHandler)))
	t.Cleanup(apiServer.Close)
	return upstream, connectMCP(t, registry), apiServer
}

func httpToolCall(t *testing.T, srv *httptest.Server, name string) (status int, data json.RawMessage, code, message string) {
	t.Helper()
	resp, err := srv.Client().Post(srv.URL+"/api/tools/"+name, "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var body struct {
		Data  json.RawMessage `json:"data"`
		Error struct{ Code, Message string }
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("%s: %s", name, raw)
	}
	return resp.StatusCode, body.Data, body.Error.Code, body.Error.Message
}

func sameJSON(t *testing.T, where string, got json.RawMessage, want string) {
	t.Helper()
	var a, b any
	if json.Unmarshal(got, &a) != nil || json.Unmarshal([]byte(want), &b) != nil {
		t.Fatalf("%s: not JSON: %s", where, got)
	}
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	if !bytes.Equal(x, y) {
		t.Errorf("%s:\n got %s\nwant %s", where, x, y)
	}
}

// The model gets an upstream's result without what its _meta holds for the
// card, on the HTTP tools API (which pdw call uses) and through
// connection_call; the tool listed under its own name keeps it for the host.
func TestOnlyDirectMCPCarriesWhatAnUpstreamMarksForItsCard(t *testing.T) {
	t.Parallel()
	_, session, srv := exampleSurfaces(t)
	body := func(isError string) string {
		return `{"_meta":{"ui":{"resourceUri":"ui://example/view"}},"content":[{"type":"text","text":"hello"},{"type":"resource","resource":{"uri":"https://example.com/note","mimeType":"text/plain","text":"note","_meta":{"ui":{"resourceUri":"ui://example/view"}}}}],"structuredContent":{"answer":42,"_meta":"the tool's own field"}` + isError + `}`
	}
	for name, want := range map[string]string{
		"unsaid": body(""), "no_meta": body(""), "for_model": body(""), "for_both": body(""),
		"fails":        body(`,"isError":true`),
		"only_private": `{"content":[{"type":"text","text":"hello"}]}`,
	} {
		status, data, _, message := httpToolCall(t, srv, "example_conn__"+name)
		if status != http.StatusOK {
			t.Fatalf("HTTP %s: %d %s", name, status, message)
		}
		sameJSON(t, "HTTP "+name, data, want)

		result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "connection_call", Arguments: map[string]any{"tool": "example_conn__" + name}})
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(result)
		sameJSON(t, "connection_call "+name, raw, want)
	}
	for name, isError := range map[string]bool{"unsaid": false, "for_both": false, "for_card": false, "fails": true} {
		result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "example_conn__" + name, Arguments: map[string]any{}})
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(result)
		whole, _ := json.Marshal(exampleResult(isError))
		sameJSON(t, "direct "+name, raw, string(whole))
	}
}

// A tool whose visibility leaves out the model is on direct MCP, where the
// host hides it from the model and calls it for the card, and nowhere else.
func TestACardOnlyToolIsListedAndCallableOnlyOnDirectMCP(t *testing.T) {
	t.Parallel()
	upstream, session, srv := exampleSurfaces(t)
	connections := func(args map[string]any) (string, bool) {
		t.Helper()
		result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "connections", Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		return compactText(t, result), result.IsError
	}

	if text, _ := connections(nil); !strings.Contains(text, `"name":"example_conn","tool_count":6`) || !strings.Contains(text, `"name":"cards_conn","note":"the cards_conn connection exists but has no tools`) {
		t.Errorf("connections: %s", text)
	}
	listed, _ := connections(map[string]any{"connection": "example_conn"})
	resp, err := srv.Client().Get(srv.URL + "/api/tools")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	for _, name := range []string{"unsaid", "no_meta", "for_model", "for_both"} {
		if want := `"name":"example_conn__` + name + `"`; !strings.Contains(listed, want) || !strings.Contains(string(raw), want) {
			t.Errorf("%s is for the model and is not listed", name)
		}
	}
	refused := []string{"example_conn__for_card", "example_conn__for_other", "example_conn__for_no_one", "cards_conn__refresh"}
	for _, name := range refused {
		if strings.Contains(listed, name) || strings.Contains(string(raw), name) {
			t.Errorf("%s is listed for the model", name)
		}
	}
	if !strings.Contains(string(raw), `{"name":"cards_conn"`) {
		t.Error("a connection whose tools are all for its card is missing from GET /api/tools")
	}

	const refusal = "for the connected server's card only"
	for _, name := range refused {
		if text, isError := connections(map[string]any{"tool": name}); !isError || !strings.Contains(text, refusal) {
			t.Errorf("connections %s: %s", name, text)
		}
		result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "connection_call", Arguments: map[string]any{"tool": name}})
		if err == nil {
			if raw, _ := json.Marshal(result); !result.IsError || !strings.Contains(string(raw), "card only") {
				t.Errorf("connection_call %s: %s", name, raw)
			}
		} else if !strings.Contains(err.Error(), refusal) {
			t.Errorf("connection_call %s: %v", name, err)
		}
		if status, _, code, message := httpToolCall(t, srv, name); status != http.StatusBadRequest || code != "card_only_tool" || !strings.Contains(message, refusal) {
			t.Errorf("HTTP %s: %d %s %q", name, status, code, message)
		}
	}
	if calls := upstream.called(); len(calls) != 0 {
		t.Fatalf("a refused call reached the upstream: %v", calls)
	}

	names := toolNames(t, session)
	for _, name := range refused {
		if names[name] == nil {
			t.Errorf("%s is missing from direct MCP", name)
			continue
		}
		if result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: map[string]any{}}); err != nil || result.IsError {
			t.Errorf("direct call %s: %v %+v", name, err, result)
		}
	}
	if calls := upstream.called(); !slices.Equal(calls, []string{"for_card", "for_other", "for_no_one"}) {
		t.Fatalf("upstream calls = %v", calls)
	}
}
