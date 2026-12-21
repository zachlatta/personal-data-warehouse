package mutations

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/api"
	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// listed reads the token surface's request list and returns the ids, with
// each row's eligibility.
func (e *approvalEnv) listed(raw, query string) map[string]bool {
	e.t.Helper()
	status, body := e.call(http.MethodGet, ApprovalTokenPath+"/requests?limit=500"+query, caller{raw: raw}, nil)
	if status != http.StatusOK {
		e.t.Fatalf("list: %d %v", status, body)
	}
	out := map[string]bool{}
	for _, item := range body["requests"].([]any) {
		row := item.(map[string]any)
		out[row["id"].(string)] = row["eligible"] == true
	}
	return out
}

// A token reads only the requests inside its grant: one scoped to a request
// or to a provider never lists, and is refused (403, saying why) reading,
// a credential request, a message to send, or a request on another account.
func TestApprovalTokenReadsOnlyRequestsInsideItsScope(t *testing.T) {
	e := newApprovalEnv(t)
	proposer := "proposer_" + randomSuffix(t)
	mine := e.seed(proposer, "", archive)
	sibling := e.seed(proposer, "", archive)
	credential := e.seed(proposer, "", seedMutation{op: OnePasswordGetCredentialOperation, provider: OnePasswordProvider, payload: map[string]any{"item": "bank"}})
	message := e.seed(proposer, "", seedMutation{op: SlackSendMessageOperation, provider: SlackProvider, payload: map[string]any{"text": "hello"}})
	elsewhere := e.seed(proposer, "", seedMutation{op: GmailArchiveOperation, provider: "gmail", account: "bob@example.com"})
	outside := []string{credential, message, elsewhere}

	_, oneRequest := e.grant(map[string]any{"scope": "request", "request_id": mine, "actions": []string{"approve"}, "ttl": "1h", "reason": "approve one"}, nil)
	_, gmailOnly := e.grant(map[string]any{"scope": "providers", "providers": []string{"gmail"}, "accounts": []string{"zach@example.test"}, "actions": []string{"approve"}, "max_approvals": 1, "ttl": "1h", "reason": "triage"}, nil)

	if listed := e.listed(oneRequest, ""); !listed[mine] || len(listed) != 1 {
		t.Fatalf("a request-scoped token listed %v", listed)
	}
	listed := e.listed(gmailOnly, "")
	if !listed[mine] || !listed[sibling] {
		t.Fatalf("the gmail token did not list its own requests: %v", listed)
	}
	for _, id := range outside {
		if _, ok := listed[id]; ok {
			t.Fatalf("the gmail token listed out-of-scope request %s", id)
		}
	}
	for _, c := range []struct {
		raw string
		ids []string
	}{{oneRequest, append([]string{sibling}, outside...)}, {gmailOnly, outside}} {
		for _, id := range c.ids {
			status, body := e.call(http.MethodGet, ApprovalTokenPath+"/requests/"+id, caller{raw: c.raw}, nil)
			if status != http.StatusForbidden || !strings.Contains(body["error"].(string), "outside this approval token's scope") || body["request"] != nil {
				t.Fatalf("reading %s: %d %v", id, status, body)
			}
		}
	}
	if status, _ := e.call(http.MethodGet, ApprovalTokenPath+"/requests/req_missing_"+randomSuffix(t), caller{raw: gmailOnly}, nil); status != http.StatusNotFound {
		t.Fatalf("a missing request: %d", status)
	}

	// Within scope, a request stays readable once decided or over budget:
	// eligible says whether the token can act.
	if status, body := e.approveWith(gmailOnly, mine, nil); status != http.StatusOK {
		t.Fatalf("approve: %d %v", status, body)
	}
	for _, id := range []string{mine, sibling} {
		status, body := e.call(http.MethodGet, ApprovalTokenPath+"/requests/"+id, caller{raw: gmailOnly}, nil)
		if status != http.StatusOK || body["request"].(map[string]any)["eligible"] != false {
			t.Fatalf("reading in-scope %s after the budget is spent: %d %v", id, status, body)
		}
	}
	if eligible := e.listed(gmailOnly, "&eligible=true"); len(eligible) != 0 {
		t.Fatalf("eligible with the budget spent: %v", eligible)
	}
	if ineligible := e.listed(gmailOnly, "&eligible=false"); !hasKey(ineligible, sibling) || hasKey(ineligible, mine) {
		t.Fatalf("ineligible pending in-scope requests: %v", ineligible)
	}
	if approved := e.listed(gmailOnly, "&status=approved"); !hasKey(approved, mine) || approved[mine] {
		t.Fatalf("approved in-scope request: %v", approved)
	}
	if approved := e.listed(oneRequest, "&status=approved"); !hasKey(approved, mine) || len(approved) != 1 {
		t.Fatalf("the request token's approved list: %v", approved)
	}
}

func hasKey(m map[string]bool, k string) bool {
	_, ok := m[k]
	return ok
}

// The eligible filter splits the in-scope set: actionable pending requests
// within budget, and in-scope requests the token cannot act on.
func TestApprovalTokenEligibleFilterSplitsTheInScopeSet(t *testing.T) {
	e := newApprovalEnv(t)
	_, raw := e.grant(baseRequest(map[string]any{"max_mutations_per_request": 1}), nil)
	one := e.seed("p_"+randomSuffix(t), "", archive)
	two := e.seed("p_"+randomSuffix(t), "", archive, archive)
	unrelated := e.seed("p_"+randomSuffix(t), "", seedMutation{op: SlackSendMessageOperation, provider: SlackProvider})
	eligible, ineligible := e.listed(raw, "&eligible=true"), e.listed(raw, "&eligible=false")
	if !hasKey(eligible, one) || hasKey(eligible, two) || !hasKey(ineligible, two) || hasKey(ineligible, one) {
		t.Fatalf("eligible %v ineligible %v", eligible, ineligible)
	}
	if hasKey(eligible, unrelated) || hasKey(ineligible, unrelated) {
		t.Fatal("an out-of-scope request was listed")
	}
}

// apiToolsServer serves /api/tools over the mutation tools the way the
// real mux does (the registry filtered to the CLI surface), behind the
// test static bearer.
func apiToolsServer(t *testing.T, svc *Service) *httptest.Server {
	t.Helper()
	registry := tool.NewRegistry(Tools(svc)).Filter(func(t tool.Tool) bool { return t.Surfaces().ShowsOnCLI() })
	handler := fakeStatic(api.NewHandler(registry, slog.New(slog.NewTextHandler(io.Discard, nil))))
	mux := http.NewServeMux()
	mux.Handle("/api/tools", handler)
	mux.Handle("/api/tools/", handler)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func callAPITool(t *testing.T, srv *httptest.Server, name string, who caller, args map[string]any) (int, map[string]any) {
	t.Helper()
	data, _ := json.Marshal(args)
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/api/tools/"+name, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Test-Scope", string(who.scope))
	req.Header.Set("X-Test-Token", who.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// show_approval_token is on /api/tools (pdw call show_approval_token) as
// well as /mcp, and on both it reads only the caller's own requests: an
// issued token's, an OAuth grant's, or (for a request the master secret
// made) the master secret's. approval_token_review_status, the view's own
// refresh, stays MCP-only.
func TestShowApprovalTokenOnBothSurfacesReadsOnlyTheCallersOwnRequests(t *testing.T) {
	e := newApprovalEnv(t)
	srv := apiToolsServer(t, e.svc)
	ctx := context.Background()
	ask := func(tokenID string) string {
		token, _, err := e.store.CreateApprovalTokenRequest(ctx, newApprovalTokenRow{
			// A unique client: master-secret asks count against their client name.
			Client: "codex-" + randomSuffix(t), TokenID: tokenID, Reason: "archive the inbox",
			Spec: ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}}, Actions: []string{ApprovalActionApprove}, TTL: time.Hour,
		}, time.Now().UTC())
		if err != nil {
			t.Fatal(err)
		}
		return token.ID
	}
	agentA, agentB, full, reviewerToken, grant := "agent_"+randomSuffix(t), "agent_"+randomSuffix(t), "full_"+randomSuffix(t), "reviewer_"+randomSuffix(t), "grant_"+randomSuffix(t)
	requests := map[string]string{agentA: ask(agentA), agentB: ask(agentB), full: ask(full), reviewerToken: ask(reviewerToken), "": ask("")}
	callers := map[string]caller{
		agentA:        {scope: auth.ScopeAgent, token: agentA},
		agentB:        {scope: auth.ScopeAgent, token: agentB},
		full:          {scope: auth.ScopeFull, token: full},
		reviewerToken: {scope: auth.ScopeReviewer, token: reviewerToken},
		"":            {scope: auth.ScopeRoot},
	}
	for owner, who := range callers {
		for asker, id := range requests {
			status, body := callAPITool(t, srv, ShowApprovalTokenToolName, who, map[string]any{"id": id})
			if asker == owner {
				data, _ := body["data"].(map[string]any)
				if status != http.StatusOK || data["id"] != id || data["needs_decision"] != true {
					t.Fatalf("%s reading its own request over /api/tools: %d %v", who.scope, status, body)
				}
				continue
			}
			if status != http.StatusBadRequest || !strings.Contains(body["error"].(map[string]any)["message"].(string), "no approval token request") {
				t.Fatalf("%s %q read %q's request over /api/tools: %d %v", who.scope, owner, asker, status, body)
			}
		}
	}
	if status, _ := callAPITool(t, srv, ApprovalTokenReviewStatusToolName, callers[agentA], map[string]any{"id": requests[agentA]}); status != http.StatusNotFound {
		t.Fatalf("approval_token_review_status on /api/tools: %d", status)
	}

	// Over MCP, an OAuth connector grant reads its own and nothing else.
	grantRequest := ask(grant)
	show := tool.NewRegistry(Tools(e.svc)).ByName(ShowApprovalTokenToolName)
	mcpAs := func(tokenID string) context.Context {
		return tool.WithMCPContext(auth.WithPrincipal(ctx, auth.Principal{Scope: auth.ScopeOAuthQuery, TokenID: tokenID, ClientName: "claude"}))
	}
	if !show.Surfaces().ShowsOnMCP() || !show.Surfaces().ShowsOnCLI() {
		t.Fatalf("show_approval_token surfaces %v", show.Surfaces())
	}
	out, _, err := show.Invoke(mcpAs(grant), json.RawMessage(`{"id":"`+grantRequest+`"}`))
	if err != nil || out.(ApprovalTokenView).ID != grantRequest {
		t.Fatalf("OAuth grant reading its own request: %v %v", out, err)
	}
	for _, id := range []string{requests[agentA], requests[""], grantRequest[:6]} {
		if _, _, err := show.Invoke(mcpAs("grant_"+randomSuffix(t)), json.RawMessage(`{"id":"`+id+`"}`)); err == nil {
			t.Fatalf("another OAuth grant read %s", id)
		}
	}
}
