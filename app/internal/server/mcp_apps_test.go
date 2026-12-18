package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps/mcpappstest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// fakeAppTool is a proxied tool that declares an MCP Apps view, the way
// mcpproxy's tools do (AppUI with the namespaced URI).
type fakeAppTool struct {
	fakeProxiedTool
	ui mcpapps.ToolUI
}

func (t *fakeAppTool) AppUI() (mcpapps.ToolUI, bool) { return t.ui, true }
func (t *fakeAppTool) RegisterMCP(server *mcp.Server, hooks tool.Hooks) {
	visibility := t.ui.Visibility
	server.AddTool(&mcp.Tool{Name: t.name, Description: t.description, InputSchema: t.schema, Meta: mcpapps.ToolMeta(t.ui.ResourceURI, visibility...)}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		out, _, err := t.Invoke(ctx, req.Params.Arguments)
		if err != nil {
			return nil, err
		}
		return out.(*mcp.CallToolResult), nil
	})
}

// A connected tool with a view is listed under its own name (a host renders a
// view only for a tool in tools/list, and forwards a view's calls by name);
// everything else stays behind connections/connection_call.
func TestMCPListsConnectedToolsWithAViewUnderTheirOwnName(t *testing.T) {
	object := map[string]any{"type": "object"}
	view := "ui://connections/air/board/view"
	shown := &fakeAppTool{fakeProxiedTool{name: "air__show_board", description: "[air] Show.", schema: object}, mcpapps.ToolUI{ResourceURI: view}}
	appOnly := &fakeAppTool{fakeProxiedTool{name: "air__refresh_board", description: "[air] Refresh.", schema: object}, mcpapps.ToolUI{ResourceURI: view, Visibility: []string{"app"}}}
	modelOnly := &fakeAppTool{fakeProxiedTool{name: "air__model_only", description: "[air] Model.", schema: object}, mcpapps.ToolUI{Visibility: []string{"model"}}}
	plain := &fakeProxiedTool{name: "air__plain", description: "[air] Plain.", schema: object}
	registry, _ := buildRegistry(fakeRunner{results: map[string]query.RawResult{}}, query.Options{MaxRows: 5, MaxFieldChars: 100}, nil, slog.Default(), shown, appOnly, modelOnly, plain)
	read := func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: req.Params.URI, MIMEType: mcpapps.MIMEType, Text: "<html></html>"}}}, nil
	}
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	srv := newMCPServerFromRegistry(registry, slog.Default(), mcpapps.Resource{Resource: &mcp.Resource{URI: view, Name: "board", MIMEType: mcpapps.MIMEType}, Read: read})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = srv.Run(ctx, serverTransport) }()
	session, err := mcp.NewClient(&mcp.Implementation{Name: "host", Version: "0"}, nil).Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })

	names := toolNames(t, session)
	for _, want := range []string{"air__show_board", "air__refresh_board", "connections", "connection_call"} {
		if names[want] == nil {
			t.Fatalf("%s not listed: %v", want, names)
		}
	}
	for _, hidden := range []string{"air__plain", "air__model_only"} {
		if names[hidden] != nil {
			t.Fatalf("%s has no view and must stay behind connection_call", hidden)
		}
	}
	if ui, ok := mcpapps.ToolUIFromMeta(names["air__refresh_board"].Meta); !ok || ui.ModelVisible() || ui.ResourceURI != view {
		t.Fatalf("app-only visibility lost: %#v", names["air__refresh_board"].Meta)
	}
	resources, err := session.ListResources(ctx, nil)
	if err != nil || len(resources.Resources) != 1 || resources.Resources[0].URI != view {
		t.Fatalf("resources = %+v %v", resources, err)
	}
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "air__refresh_board", Arguments: map[string]any{}})
	if err != nil || result.IsError || len(appOnly.calls) != 1 {
		t.Fatalf("app-only call: %v %+v", err, result)
	}
	// connection_call still reaches every connected tool.
	if _, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "connection_call", Arguments: map[string]any{"tool": "air__plain"}}); err != nil || len(plain.calls) != 1 {
		t.Fatalf("connection_call: %v", err)
	}
}

// appsMutationStore is a review queue that records who proposed and every
// decision anyone tries to make.
type appsMutationStore struct {
	fakeMutationStore
	mu        sync.Mutex
	requests  map[string]mutations.Request
	decisions []string
}

func (s *appsMutationStore) CreateRequest(_ context.Context, input mutations.CreateRequestInput) (mutations.Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	request := mutations.Request{
		ID: "req-apps", Status: mutations.StatusPendingReview, Title: input.Title, Reason: input.Reason,
		RequestedBy: input.RequestedBy, RequestedByTokenID: input.RequestedByTokenID, Revision: 1,
		MutationCount: len(input.Mutations), CreatedAt: time.Now(),
	}
	for i, m := range input.Mutations {
		request.Mutations = append(request.Mutations, mutations.Mutation{ID: "mut-" + string(rune('a'+i)), Provider: strings.SplitN(m.Type, ".", 2)[0], Operation: m.Type, Account: m.Account, Status: mutations.StatusPendingReview, Payload: map[string]any{"thread_ids": m.ThreadIDs}})
	}
	s.requests[request.ID] = request
	return request, nil
}

func (s *appsMutationStore) GetRequest(_ context.Context, id string, _ mutations.MutationPage) (mutations.Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	request, ok := s.requests[id]
	if !ok {
		return mutations.Request{}, mutations.ErrNotFound
	}
	return request, nil
}

func (s *appsMutationStore) GetPrintDocument(_ context.Context, requestID, mutationID string) (mutations.PrintDocumentFile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.requests[requestID].Mutations {
		if m.ID != mutationID || m.Operation != mutations.PrinterPrintDocumentOperation {
			continue
		}
		encoded, _ := m.Payload["data_base64"].(string)
		data, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return mutations.PrintDocumentFile{}, mutations.ErrPrintDocumentCorrupt
		}
		filename, _ := m.Payload["filename"].(string)
		return mutations.PrintDocumentFile{MutationID: m.ID, Filename: filename, ContentType: "application/pdf", Data: data}, nil
	}
	return mutations.PrintDocumentFile{}, mutations.ErrNotFound
}

func (s *appsMutationStore) ListPrintDocumentRefs(_ context.Context, requestID string) ([]mutations.PrintDocumentRef, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	refs := []mutations.PrintDocumentRef{}
	for _, m := range s.requests[requestID].Mutations {
		if m.Operation == mutations.PrinterPrintDocumentOperation {
			filename, _ := m.Payload["filename"].(string)
			refs = append(refs, mutations.PrintDocumentRef{MutationID: m.ID, Filename: filename})
		}
	}
	return refs, nil
}

func (s *appsMutationStore) ApproveRequest(_ context.Context, id string, actor string) (mutations.Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.decisions = append(s.decisions, "approve "+id+" by "+actor)
	request := s.requests[id]
	request.Status = "approved"
	s.requests[id] = request
	return request, nil
}

func (s *appsMutationStore) RejectRequest(_ context.Context, id string, actor string, _ string) (mutations.Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.decisions = append(s.decisions, "reject "+id+" by "+actor)
	return s.requests[id], nil
}

func newMCPAppsTestServer(t *testing.T, store mutations.Store) *httptest.Server {
	t.Helper()
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	cfg := config.Config{Addr: ":0", BaseURL: "http://example.test", SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000}
	mutationSvc := mutations.NewService(store, mutations.Config{BaseURL: "https://pdw.example.test", GmailAccounts: []string{"zach@example.test"}})
	srv := httptest.NewServer(NewMux(cfg, authSvc, fakeRunner{results: map[string]query.RawResult{}}, mutationSvc))
	t.Cleanup(srv.Close)
	return srv
}

// mcpRPC posts one JSON-RPC request to /mcp and returns its result.
func mcpRPC(t *testing.T, srv *httptest.Server, bearer, method string, params any) json.RawMessage {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/mcp", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", "2025-06-18")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var envelope struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &envelope) != nil || envelope.Error != nil {
		t.Fatalf("%s: %d %s", method, resp.StatusCode, raw)
	}
	return envelope.Result
}

func toolResultText(t *testing.T, raw json.RawMessage) (string, bool) {
	t.Helper()
	var result struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(raw, &result); err != nil || len(result.Content) == 0 {
		t.Fatalf("tool result: %s", raw)
	}
	return result.Content[0].Text, result.IsError
}

// The native mutation review view end to end over PDW's real /mcp, with the
// OAuth tokens a connector (T3 Code, claude.ai) holds: the host finds the
// view on propose_mutation, reads it, mounts it, and the view polls status.
// Nothing an agent's token reaches over MCP or the review API decides on a
// request.
func TestMutationReviewAppEndToEndKeepsDecisionsWithTheReviewer(t *testing.T) {
	store := &appsMutationStore{requests: map[string]mutations.Request{}}
	srv := newMCPAppsTestServer(t, store)
	agent := oauthAccessToken(t, srv)

	init := mcpRPC(t, srv, agent, "initialize", map[string]any{
		"protocolVersion": "2025-06-18", "clientInfo": map[string]any{"name": "t3code", "version": "1"},
		"capabilities": map[string]any{"extensions": map[string]any{mcpapps.ExtensionID: map[string]any{"mimeTypes": []any{mcpapps.MIMEType}}}},
	})
	if !strings.Contains(string(init), `"resources":{`) || !strings.Contains(string(init), `"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}`) {
		t.Fatalf("initialize does not advertise resources and MCP Apps: %s", init)
	}

	var listed struct{ Tools []*mcp.Tool }
	if err := json.Unmarshal(mcpRPC(t, srv, agent, "tools/list", map[string]any{}), &listed); err != nil {
		t.Fatal(err)
	}
	byName := map[string]*mcp.Tool{}
	for _, tl := range listed.Tools {
		byName[tl.Name] = tl
		for _, verb := range []string{"approve", "reject", "deny", "execute", "decide"} {
			if strings.Contains(strings.ToLower(tl.Name), verb) {
				t.Fatalf("an agent-callable tool decides on mutations: %s", tl.Name)
			}
		}
	}
	ui, ok := mcpapps.ToolUIFromMeta(byName["propose_mutation"].Meta)
	if !ok || ui.ResourceURI != mutations.ReviewAppURI {
		t.Fatalf("propose_mutation names no view: %#v", byName["propose_mutation"].Meta)
	}
	if ui, ok := mcpapps.ToolUIFromMeta(byName[mutations.ReviewStatusToolName].Meta); !ok || ui.ModelVisible() {
		t.Fatalf("status tool must be app-only: %#v", byName[mutations.ReviewStatusToolName])
	}

	if list := mcpRPC(t, srv, agent, "resources/list", map[string]any{}); !strings.Contains(string(list), `"uri":"ui://pdw/mutation-review"`) {
		t.Fatalf("resources/list: %s", list)
	}
	var read mcp.ReadResourceResult
	if err := json.Unmarshal(mcpRPC(t, srv, agent, "resources/read", map[string]any{"uri": ui.ResourceURI}), &read); err != nil {
		t.Fatal(err)
	}
	if len(read.Contents) != 1 || read.Contents[0].URI != mutations.ReviewAppURI || read.Contents[0].MIMEType != mcpapps.MIMEType || !strings.Contains(read.Contents[0].Text, "ui/initialize") {
		t.Fatalf("resources/read: %+v", read.Contents)
	}

	proposed, isError := toolResultText(t, mcpRPC(t, srv, agent, "tools/call", map[string]any{"name": "propose_mutation", "arguments": map[string]any{
		"title": "Archive old mail", "reason": "inbox zero",
		"mutations": []any{map[string]any{"type": "gmail.archive_threads", "account": "zach@example.test", "thread_ids": []any{"t1"}}},
	}}))
	if isError || !strings.Contains(proposed, `"request_id": "req-apps"`) {
		t.Fatalf("propose: %s", proposed)
	}
	statusText, isError := toolResultText(t, mcpRPC(t, srv, agent, "tools/call", map[string]any{"name": mutations.ReviewStatusToolName, "arguments": map[string]any{"request_id": "req-apps"}}))
	if isError || !strings.Contains(statusText, `"status": "pending_review"`) || !strings.Contains(statusText, `"review_url": "https://pdw.example.test/mutation-review/requests/req-apps"`) {
		t.Fatalf("status: %s", statusText)
	}

	// Another connector's token cannot read this agent's proposal.
	other := oauthAccessToken(t, srv)
	if text, isError := toolResultText(t, mcpRPC(t, srv, other, "tools/call", map[string]any{"name": mutations.ReviewStatusToolName, "arguments": map[string]any{"request_id": "req-apps"}})); !isError || !strings.Contains(text, "no mutation request req-apps") {
		t.Fatalf("another token read the request: %s", text)
	}

	// The token the view runs under cannot approve or deny on the review API.
	for _, action := range []string{"approve", "reject"} {
		status, body := apiRequest(t, srv, http.MethodPost, mutations.APIPath+"/requests/req-apps/"+action, agent, `{"reason":"x"}`)
		if status != http.StatusUnauthorized && status != http.StatusForbidden {
			t.Fatalf("%s with the agent's token: %d %s", action, status, body)
		}
	}
	if len(store.decisions) != 0 {
		t.Fatalf("an agent token made a decision: %v", store.decisions)
	}

	// The view in a mock host, fed the real proposal and status results.
	data, _ := json.Marshal(map[string]any{"proposed": proposed, "status": statusText})
	mcpappstest.Run(t, read.Contents[0].Text, data, `
const init = await view.next((m) => m.method === "ui/initialize", "ui/initialize");
view.respond(init.id, { protocolVersion: "2026-01-26", hostContext: { theme: "light", styles: { variables: { "--foreground": "#111" } } } });
view.notify("ui/notifications/tool-result", { content: [{ type: "text", text: data.proposed }] });
const poll = await view.next((m) => m.method === "tools/call", "status poll");
if (poll.params.name !== "mutation_review_status") fail("called " + poll.params.name);
view.respond(poll.id, { content: [{ type: "text", text: data.status }] });
await view.settle();
const text = view.document.getElementById("app").textContent;
for (const want of ["Archive old mail", "gmail.archive_threads", "zach@example.test", "pending review"]) if (!text.includes(want)) fail("missing " + want + ": " + text);
view.document.getElementById("open").click();
const link = await view.next((m) => m.method === "ui/open-link", "open-link");
if (link.params.url !== "https://pdw.example.test/mutation-review/requests/req-apps") fail("link " + link.params.url);
`)
}

func mintToken(t *testing.T, srv *httptest.Server, scope string) (secret, id string) {
	t.Helper()
	status, body := apiRequest(t, srv, http.MethodPost, "/api/auth/tokens", "admin:"+muxAPITestSecret, `{"client_name":"`+scope+`-client","scope":"`+scope+`","ttl":"2h"}`)
	if status != http.StatusCreated {
		t.Fatalf("mint %s: %d %s", scope, status, body)
	}
	var minted struct {
		Token string `json:"token"`
		Info  struct {
			ID string `json:"id"`
		} `json:"info"`
	}
	if err := json.Unmarshal([]byte(body), &minted); err != nil {
		t.Fatal(err)
	}
	return minted.Token, minted.Info.ID
}

// inlinePost posts a form to the inline review surface the way PDW's frame
// does from a sandboxed iframe: Origin null, the cookie, no Authorization
// unless a test adds one.
func inlinePost(t *testing.T, srv *httptest.Server, path, cookie, bearer string, form url.Values) (int, string, *http.Response) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "null")
	if cookie != "" {
		req.AddCookie(&http.Cookie{Name: mutations.InlineReviewCookie, Value: cookie})
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw), resp
}

func inlinePage(t *testing.T, srv *httptest.Server, requestID, cookie string) string {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, srv.URL+mutations.InlineReviewPath+"/requests/"+requestID, nil)
	if cookie != "" {
		req.AddCookie(&http.Cookie{Name: mutations.InlineReviewCookie, Value: cookie})
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return string(raw)
}

var inlineCSRFPattern = regexp.MustCompile(`csrf: "([^"]*)"`)

// Inline approve end to end on PDW's real auth: only a reviewer credential
// signs in (agent, full and MCP OAuth tokens are refused), the decision needs
// that cookie plus the page's CSRF token, an Authorization header counts for
// nothing, and revoking the reviewer token ends the inline session.
func TestInlineApprovalUsesOnlyTheReviewersOwnCredential(t *testing.T) {
	store := &appsMutationStore{requests: map[string]mutations.Request{}}
	srv := newMCPAppsTestServer(t, store)
	agentOAuth := oauthAccessToken(t, srv)

	// The view may frame PDW's configured origin and nothing else.
	var read mcp.ReadResourceResult
	if err := json.Unmarshal(mcpRPC(t, srv, agentOAuth, "resources/read", map[string]any{"uri": mutations.ReviewAppURI}), &read); err != nil {
		t.Fatal(err)
	}
	if csp, _ := json.Marshal(read.Contents[0].Meta); !strings.Contains(string(csp), `"frameDomains":["https://pdw.example.test"]`) || !strings.Contains(string(csp), `"connectDomains":[]`) {
		t.Fatalf("csp = %s", csp)
	}

	proposed, _ := toolResultText(t, mcpRPC(t, srv, agentOAuth, "tools/call", map[string]any{"name": "propose_mutation", "arguments": map[string]any{
		"title": "Archive old mail", "reason": "inbox zero",
		"mutations": []any{map[string]any{"type": "gmail.archive_threads", "account": "zach@example.test", "thread_ids": []any{"t1"}}},
	}}))
	if !strings.Contains(proposed, "req-apps") {
		t.Fatalf("propose: %s", proposed)
	}

	agent, _ := mintToken(t, srv, "agent")
	full, _ := mintToken(t, srv, "full")
	reviewer, reviewerID := mintToken(t, srv, "reviewer")
	signIn := mutations.InlineReviewPath + "/session"
	for name, token := range map[string]string{"agent": agent, "full": full, "mcp oauth": agentOAuth, "garbage": "nope"} {
		status, body, resp := inlinePost(t, srv, signIn, "", "", url.Values{"token": {token}})
		if (status != http.StatusUnauthorized && status != http.StatusForbidden) || len(resp.Cookies()) != 0 {
			t.Fatalf("%s token signed in: %d %s", name, status, body)
		}
	}
	status, body, resp := inlinePost(t, srv, signIn, "", "", url.Values{"token": {reviewer}})
	if status != http.StatusOK || len(resp.Cookies()) != 1 {
		t.Fatalf("reviewer sign-in: %d %s", status, body)
	}
	cookie := resp.Cookies()[0].Value

	page := inlinePage(t, srv, "req-apps", cookie)
	match := inlineCSRFPattern.FindStringSubmatch(page)
	if match == nil || match[1] == "" {
		t.Fatalf("no csrf for the signed-in reviewer:\n%s", page)
	}
	csrf := match[1]
	approve := mutations.InlineReviewPath + "/requests/req-apps/approve"
	for name, c := range map[string]struct{ cookie, bearer string }{
		"agent bearer":   {"", "agent-client:" + agent},
		"master bearer":  {"", "admin:" + muxAPITestSecret},
		"oauth bearer":   {"", agentOAuth},
		"nothing at all": {"", ""},
	} {
		if status, body, _ := inlinePost(t, srv, approve, c.cookie, c.bearer, url.Values{"csrf": {csrf}}); status != http.StatusUnauthorized {
			t.Fatalf("%s approved: %d %s", name, status, body)
		}
	}
	if status, _, _ := inlinePost(t, srv, approve, cookie, "", url.Values{}); status != http.StatusForbidden {
		t.Fatalf("approve without csrf: %d", status)
	}
	if len(store.decisions) != 0 {
		t.Fatalf("decided without the reviewer: %v", store.decisions)
	}
	status, body, _ = inlinePost(t, srv, approve, cookie, "", url.Values{"csrf": {csrf}})
	if status != http.StatusOK || !strings.Contains(body, `"status":"approved"`) || len(store.decisions) != 1 || store.decisions[0] != "approve req-apps by app:inline" {
		t.Fatalf("approve: %d %s %v", status, body, store.decisions)
	}
	// The view's status poll sees it.
	if text, _ := toolResultText(t, mcpRPC(t, srv, agentOAuth, "tools/call", map[string]any{"name": mutations.ReviewStatusToolName, "arguments": map[string]any{"request_id": "req-apps"}})); !strings.Contains(text, `"status": "approved"`) {
		t.Fatalf("status after approve: %s", text)
	}

	// Revoking the reviewer token ends the inline session at once.
	if status, body := apiRequest(t, srv, http.MethodDelete, "/api/auth/tokens/"+reviewerID, "admin:"+muxAPITestSecret, ""); status >= 300 {
		t.Fatalf("revoke: %d %s", status, body)
	}
	if page := inlinePage(t, srv, "req-apps", cookie); !strings.Contains(page, `state: "signed_out"`) {
		t.Fatal("a revoked reviewer token still signs the frame in")
	}
	if status, _, _ := inlinePost(t, srv, mutations.InlineReviewPath+"/requests/req-apps/reject", cookie, "", url.Values{"csrf": {csrf}}); status != http.StatusForbidden {
		t.Fatalf("revoked cookie rejected: %d", status)
	}
}

func TestInlineReviewPrintDocumentSignedURLEndToEnd(t *testing.T) {
	pdfBytes := []byte("%PDF-1.4\n1 0 obj\n<<>>\nendobj\ntrailer\n<<>>\n%%EOF\n")
	encoded := base64.StdEncoding.EncodeToString(pdfBytes)
	sum := sha256.Sum256(pdfBytes)
	store := &appsMutationStore{
		requests: map[string]mutations.Request{
			"req-print-e2e": {
				ID:            "req-print-e2e",
				Status:        mutations.StatusPendingReview,
				Title:         "Print test packet",
				MutationCount: 1,
				Mutations: []mutations.Mutation{{
					ID:        "mut-print-e2e",
					RequestID: "req-print-e2e",
					Provider:  mutations.PrinterProvider,
					Operation: mutations.PrinterPrintDocumentOperation,
					Account:   mutations.PrinterAccount,
					Status:    mutations.StatusPendingReview,
					Payload: map[string]any{
						"filename":     "packet.pdf",
						"content_type": "application/pdf",
						"data_base64":  encoded,
						"size_bytes":   len(pdfBytes),
						"sha256":       hex.EncodeToString(sum[:]),
						"page_count":   1,
						"copies":       1,
						"sides":        mutations.PrintOneSided,
					},
				}},
			},
		},
	}
	srv := newMCPAppsTestServer(t, store)

	reviewer, _ := mintToken(t, srv, "reviewer")
	status, body, resp := inlinePost(t, srv, mutations.InlineReviewPath+"/session", "", "", url.Values{"token": {reviewer}})
	if status != http.StatusOK || len(resp.Cookies()) != 1 {
		t.Fatalf("reviewer sign-in: %d %s", status, body)
	}
	cookie := resp.Cookies()[0].Value
	page := inlinePage(t, srv, "req-print-e2e", cookie)
	urlMatch := regexp.MustCompile(`"url":"([^"]+)"`).FindStringSubmatch(page)
	if urlMatch == nil {
		t.Fatalf("no signed PDF url in inline page:\n%s", page)
	}
	signedURL := strings.ReplaceAll(urlMatch[1], `\u0026`, "&")
	parsed, err := url.Parse(signedURL)
	if err != nil {
		t.Fatalf("parse signed url %q: %v", signedURL, err)
	}

	// Opening the signed link from an external browser (no cookie, no bearer)
	// serves the exact PDF inline.
	pdfResp, err := srv.Client().Get(srv.URL + parsed.RequestURI())
	if err != nil {
		t.Fatal(err)
	}
	defer pdfResp.Body.Close()
	gotBody, err := io.ReadAll(pdfResp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if pdfResp.StatusCode != http.StatusOK || string(gotBody) != string(pdfBytes) {
		t.Fatalf("signed pdf fetch: status=%d body=%q", pdfResp.StatusCode, string(gotBody))
	}
	if ct := pdfResp.Header.Get("Content-Type"); ct != "application/pdf" {
		t.Fatalf("Content-Type = %q", ct)
	}
	if cd := pdfResp.Header.Get("Content-Disposition"); !strings.HasPrefix(cd, "inline;") || !strings.Contains(cd, "packet.pdf") {
		t.Fatalf("Content-Disposition = %q", cd)
	}
}
