package mutations

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// approvalEnv is one Service over the real store, with a stand-in static
// bearer that takes the principal from test headers.
type approvalEnv struct {
	t     *testing.T
	store *PostgresStore
	svc   *Service
	srv   *httptest.Server
	agent string // the requesting agent token id
}

func fakeStatic(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scope := auth.Scope(r.Header.Get("X-Test-Scope"))
		if scope == "" {
			http.Error(w, "missing bearer token", http.StatusUnauthorized)
			return
		}
		client := r.Header.Get("X-Test-Client")
		if client == "" {
			client = "test-client"
		}
		p := auth.Principal{Scope: scope, TokenID: r.Header.Get("X-Test-Token"), ClientName: client, ParentPrincipal: r.Header.Get("X-Test-Principal")}
		if !p.Allows(r.URL.Path) {
			http.Error(w, "scope denied", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r.WithContext(auth.WithPrincipal(r.Context(), p)))
	})
}

func newApprovalEnv(t *testing.T) *approvalEnv {
	t.Helper()
	store := testStore(t)
	seedAndroidHeartbeat(t, store, time.Now().UTC(), true)
	svc := NewService(store, Config{BaseURL: "https://pdw.example.test"})
	mux := http.NewServeMux()
	svc.RegisterAPI(mux, fakeStatic)
	svc.RegisterApprovalTokenRoutes(mux, fakeStatic)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &approvalEnv{t: t, store: store, svc: svc, srv: srv, agent: "agent_" + randomSuffix(t)}
}

type caller struct {
	scope     auth.Scope
	token     string
	raw       string // an approval token: sent as the bearer instead
	principal string // the workflow principal the token carries
}

func (e *approvalEnv) call(method, path string, who caller, body any) (int, map[string]any) {
	e.t.Helper()
	var reader *bytes.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			e.t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	} else {
		reader = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, e.srv.URL+path, reader)
	if err != nil {
		e.t.Fatal(err)
	}
	if who.raw != "" {
		req.Header.Set("Authorization", "Bearer agent-x:"+who.raw)
	} else if who.scope != "" {
		req.Header.Set("X-Test-Scope", string(who.scope))
		req.Header.Set("X-Test-Token", who.token)
		if who.principal != "" {
			req.Header.Set("X-Test-Principal", who.principal)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (e *approvalEnv) agentCaller() caller { return caller{scope: auth.ScopeAgent, token: e.agent} }

var reviewer = caller{scope: auth.ScopeReviewer, token: "reviewer-phone"}

type seedMutation struct {
	op, provider, account string
	notBefore             time.Time
	payload               map[string]any
}

// seed inserts a pending request proposed by proposer (a token id) directly.
func (e *approvalEnv) seed(proposer, principal string, mutations ...seedMutation) string {
	e.t.Helper()
	ctx := context.Background()
	id := "req_" + randomSuffix(e.t)
	if _, err := execContext(ctx, e.store.db, `
		INSERT INTO @upstream_mutation_requests (id, status, title, reason, requested_by, requested_by_token_id, requested_by_principal, idempotency_key)
		VALUES ($1, 'pending_review', $2, 'test', 'test', $3, $4, $1)`, id, "approval token test "+id, proposer, principal); err != nil {
		e.t.Fatal(err)
	}
	for i, m := range mutations {
		account := m.account
		if account == "" {
			account = "zach@example.test"
		}
		if m.payload == nil {
			m.payload = map[string]any{}
		}
		notBefore := m.notBefore
		if notBefore.IsZero() {
			notBefore = time.Unix(0, 0)
		}
		if _, err := execContext(ctx, e.store.db, `
			INSERT INTO @upstream_mutations (id, request_id, request_index, provider, operation, account, status, title, idempotency_key, not_before, payload_json)
			VALUES ($1, $2, $3, $4, $5, $6, 'pending_review', 'm', $1, $7, $8::jsonb)`,
			id+"_m"+string(rune('a'+i)), id, i, m.provider, m.op, account, notBefore, mustJSON(m.payload)); err != nil {
			e.t.Fatal(err)
		}
	}
	return id
}

var archive = seedMutation{op: GmailArchiveOperation, provider: "gmail"}

// ask requests a pending approval token and returns its id and claim secret.
func (e *approvalEnv) ask(request map[string]any) (string, string) {
	e.t.Helper()
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), request)
	if status != http.StatusCreated {
		e.t.Fatalf("request token: %d %v", status, body)
	}
	return body["id"].(string), body["claim_secret"].(string)
}

// grant asks for a token, has the reviewer approve it with approval, and
// claims it; it returns the token id and the raw token.
func (e *approvalEnv) grant(request, approval map[string]any) (string, string) {
	e.t.Helper()
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), request)
	if status != http.StatusCreated {
		e.t.Fatalf("request token: %d %v", status, body)
	}
	id := body["id"].(string)
	claim := body["claim_secret"].(string)
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, approval); status != http.StatusOK {
		e.t.Fatalf("approve token: %d %v", status, body)
	}
	status, body = e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim})
	if status != http.StatusOK {
		e.t.Fatalf("claim token: %d %v", status, body)
	}
	return id, body["token"].(string)
}

func baseRequest(extra map[string]any) map[string]any {
	out := map[string]any{"scope": "operations", "operations": []string{GmailArchiveOperation}, "actions": []string{"approve", "reject", "trim", "cancel", "supersede"}, "ttl": "1h", "reason": "triage the inbox"}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func (e *approvalEnv) approveWith(raw, requestID string, body any) (int, map[string]any) {
	return e.call(http.MethodPost, ApprovalTokenPath+"/requests/"+requestID+"/approve", caller{raw: raw}, body)
}

func (e *approvalEnv) uses(tokenID string) []ApprovalTokenUse {
	e.t.Helper()
	uses, err := e.store.ApprovalTokenUses(context.Background(), tokenID, 100)
	if err != nil {
		e.t.Fatal(err)
	}
	return uses
}

func TestApprovalTokenLifecycle(t *testing.T) {
	e := newApprovalEnv(t)
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil))
	if status != http.StatusCreated || body["status"] != "pending" || !strings.HasPrefix(body["claim_secret"].(string), "pdwac_") {
		t.Fatalf("request: %d %v", status, body)
	}
	id := body["id"].(string)
	claim := body["claim_secret"].(string)
	if body["review_url"] != "https://pdw.example.test/approval-tokens/"+id {
		t.Fatalf("review_url %v", body["review_url"])
	}
	// The secrets are hashes in private, never in ops.
	var claimHash string
	if err := queryRowContext(context.Background(), e.store.db, `SELECT claim_secret_sha256 FROM @mutation_approval_token_secrets WHERE token_id = $1`, id).Scan(&claimHash); err != nil {
		t.Fatal(err)
	}
	if claimHash == "" || strings.Contains(claim, claimHash) {
		t.Fatalf("claim secret not stored as a hash")
	}
	// Pending: 202. Another token: 403. A wrong secret: 403.
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim}); status != http.StatusAccepted {
		t.Fatalf("pending claim: %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", caller{scope: auth.ScopeAgent, token: "someone-else"}, map[string]any{"claim_secret": claim}); status != http.StatusForbidden {
		t.Fatalf("other requester claim: %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": "pdwac_" + id + "_" + strings.Repeat("0", 64)}); status != http.StatusForbidden {
		t.Fatalf("wrong secret claim: %d", status)
	}
	// Only a reviewer may review.
	for _, who := range []caller{{scope: auth.ScopeFull, token: "full"}, e.agentCaller()} {
		if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", who, nil); status != http.StatusForbidden {
			t.Fatalf("%s approving a token: %d", who.scope, status)
		}
		if status, _ := e.call(http.MethodGet, ApprovalTokensAdminPath, who, nil); status != http.StatusForbidden {
			t.Fatalf("%s listing tokens: %d", who.scope, status)
		}
	}
	status, body = e.call(http.MethodGet, ApprovalTokensAdminPath+"/"+id, reviewer, nil)
	if status != http.StatusOK || body["approval_token"].(map[string]any)["effective_status"] != "pending" || body["delegation_tiers"] == nil {
		t.Fatalf("detail: %d %v", status, body)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"max_approvals": 5, "note": "fine"}); status != http.StatusOK {
		t.Fatalf("approve: %d %v", status, body)
	}
	status, body = e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim})
	if status != http.StatusOK || body["status"] != "active" {
		t.Fatalf("claim: %d %v", status, body)
	}
	raw := body["token"].(string)
	if !strings.HasPrefix(raw, "pdwat_"+id+"_") || body["token_prefix"] != "pdwat_"+id {
		t.Fatalf("token %q prefix %v", raw, body["token_prefix"])
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim}); status != http.StatusConflict {
		t.Fatalf("second claim: %d", status)
	}

	status, body = e.call(http.MethodGet, ApprovalTokenPath, caller{raw: raw}, nil)
	if status != http.StatusOK || body["approval_token"].(map[string]any)["effective_status"] != "active" {
		t.Fatalf("status: %d %v", status, body)
	}
	other := "proposer_" + randomSuffix(t)
	requestID := e.seed(other, "", archive, archive)
	status, body = e.call(http.MethodGet, ApprovalTokenPath+"/requests?limit=500", caller{raw: raw}, nil)
	if status != http.StatusOK {
		t.Fatalf("list: %d %v", status, body)
	}
	found := false
	for _, item := range body["requests"].([]any) {
		row := item.(map[string]any)
		if row["id"] == requestID {
			found = true
			if row["eligible"] != true {
				t.Fatalf("seeded request not eligible: %v", row["ineligible_reasons"])
			}
		}
	}
	if !found {
		t.Fatalf("seeded request %s not listed", requestID)
	}
	status, body = e.approveWith(raw, requestID, nil)
	if status != http.StatusOK {
		t.Fatalf("approve request: %d %v", status, body)
	}
	request, err := e.store.GetRequest(context.Background(), requestID, AllMutations)
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != "approved" || request.ApprovedBy != "approval-token:"+id {
		t.Fatalf("request %s approved_by %s", request.Status, request.ApprovedBy)
	}
	var actorType, eventJSON string
	if err := queryRowContext(context.Background(), e.store.db, `
		SELECT actor_type, event_json::text FROM @upstream_mutation_request_events WHERE request_id = $1 AND event_type = 'approved'`, requestID).Scan(&actorType, &eventJSON); err != nil {
		t.Fatal(err)
	}
	if actorType != "approval_token" || !strings.Contains(eventJSON, `"token_prefix": "pdwat_`+id+`"`) {
		t.Fatalf("approved event %s %s", actorType, eventJSON)
	}
	var mutationActor string
	if err := queryRowContext(context.Background(), e.store.db, `
		SELECT DISTINCT actor_type FROM @upstream_mutation_events WHERE mutation_id LIKE $1 AND event_type = 'approved'`, requestID+"%").Scan(&mutationActor); err != nil {
		t.Fatal(err)
	}
	if mutationActor != "approval_token" {
		t.Fatalf("mutation event actor %s", mutationActor)
	}
	token, err := e.store.GetApprovalToken(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if token.UseCount != 1 || token.ApprovalsUsed != 1 || token.MutationsUsed != 2 || !isSet(token.LastUsedAt) {
		t.Fatalf("counters %+v", token)
	}
	if uses := e.uses(id); len(uses) != 1 || !uses[0].Allowed || uses[0].MutationCount != 2 {
		t.Fatalf("uses %+v", uses)
	}

	// Revoked: the token no longer authenticates, and the attempt is kept.
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/revoke", reviewer, map[string]any{"reason": "done"}); status != http.StatusOK {
		t.Fatalf("revoke: %d %v", status, body)
	}
	if status, _ := e.call(http.MethodGet, ApprovalTokenPath, caller{raw: raw}, nil); status != http.StatusUnauthorized {
		t.Fatalf("revoked token: %d", status)
	}
	var attempts int
	if err := queryRowContext(context.Background(), e.store.db, `SELECT count(*) FROM @mutation_approval_token_inline_attempts WHERE token_id = $1 AND outcome = 'revoked'`, id).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("revoked attempts %d", attempts)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim}); status != http.StatusConflict {
		t.Fatalf("claim after revoke: %d", status)
	}
}

func TestApprovalTokenDenyAndExpiry(t *testing.T) {
	e := newApprovalEnv(t)
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil))
	if status != http.StatusCreated {
		t.Fatal(status, body)
	}
	id, claim := body["id"].(string), body["claim_secret"].(string)
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/deny", reviewer, map[string]any{"note": "no"}); status != http.StatusOK {
		t.Fatalf("deny: %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim}); status != http.StatusForbidden {
		t.Fatalf("claim denied: %d", status)
	}
	// A request nobody decided lapses after 24 hours: 409.
	status, body = e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil))
	if status != http.StatusCreated {
		t.Fatal(status, body)
	}
	id, claim = body["id"].(string), body["claim_secret"].(string)
	if _, err := execContext(context.Background(), e.store.db, `UPDATE @mutation_approval_tokens SET request_expires_at = now() - interval '1 minute' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim}); status != http.StatusConflict {
		t.Fatalf("claim lapsed request: %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, nil); status != http.StatusConflict {
		t.Fatalf("approve lapsed request: %d", status)
	}
	// An active token past its TTL stops authenticating.
	tokenID, raw := e.grant(baseRequest(nil), nil)
	if _, err := execContext(context.Background(), e.store.db, `UPDATE @mutation_approval_tokens SET expires_at = now() - interval '1 second' WHERE id = $1`, tokenID); err != nil {
		t.Fatal(err)
	}
	if status, _ := e.call(http.MethodGet, ApprovalTokenPath, caller{raw: raw}, nil); status != http.StatusUnauthorized {
		t.Fatalf("expired token: %d", status)
	}
}

func TestApprovalTokenRequestValidation(t *testing.T) {
	e := newApprovalEnv(t)
	cases := []map[string]any{
		baseRequest(map[string]any{"operations": []string{PolicyChangeOperation}}),
		baseRequest(map[string]any{"operations": []string{OnePasswordGetCredentialOperation}}),
		baseRequest(map[string]any{"operations": []string{"garage.open_door"}}),
		baseRequest(map[string]any{"scope": "providers", "operations": nil, "providers": []string{"not-a-provider"}}),
		baseRequest(map[string]any{"actions": []string{"approve", "execute"}}),
		baseRequest(map[string]any{"actions": []string{}}),
		baseRequest(map[string]any{"ttl": "31d"}),
		baseRequest(map[string]any{"ttl": "30s"}),
		baseRequest(map[string]any{"reason": ""}),
		baseRequest(map[string]any{"proposer_principals": []string{"Workflow:Nope"}}),
		baseRequest(map[string]any{"surprise": true}),
		baseRequest(map[string]any{"scope": "all_standard", "operations": []string{GmailSendEmailOperation}}),
	}
	for i, body := range cases {
		if status, out := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), body); status != http.StatusBadRequest {
			t.Errorf("case %d: %d %v", i, status, out)
		}
	}
	// A request target holding a forbidden operation.
	forbidden := e.seed("p", "", seedMutation{op: OnePasswordGetCredentialOperation, provider: OnePasswordProvider})
	if status, out := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(map[string]any{"scope": "request", "operations": nil, "request_id": forbidden})); status != http.StatusBadRequest {
		t.Fatalf("forbidden target: %d %v", status, out)
	}
	// Scopes the issuer or feed token cannot reach.
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath, caller{scope: auth.ScopeIssuer, token: "i"}, baseRequest(nil)); status != http.StatusForbidden {
		t.Fatalf("issuer: %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath, caller{scope: auth.ScopeFeedShelf, token: "k"}, baseRequest(nil)); status != http.StatusForbidden {
		t.Fatalf("feed shelf: %d", status)
	}
}

func TestApprovalTokenExplicitOptInNeedsNamingAndConfirmation(t *testing.T) {
	e := newApprovalEnv(t)
	ask := baseRequest(map[string]any{"operations": []string{GmailArchiveOperation, GmailSendEmailOperation}})
	// Each ask comes from a fresh agent: refused approvals leave requests
	// pending, and one agent may hold only five.
	request := func() string {
		e.agent = "agent_" + randomSuffix(t)
		status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), ask)
		if status != http.StatusCreated {
			t.Fatal(status, body)
		}
		return body["id"].(string)
	}
	// As asked, unconfirmed: the opt-in operation is dropped.
	id := request()
	status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, nil)
	if status != http.StatusOK {
		t.Fatal(status, body)
	}
	granted := body["approval_token"].(map[string]any)["granted"].(map[string]any)
	ops := granted["spec"].(map[string]any)["operations"].([]any)
	if len(ops) != 1 || ops[0] != GmailArchiveOperation || granted["confirmed_high_risk"] != false {
		t.Fatalf("as-asked grant %v", granted)
	}
	// As asked with confirmed_high_risk but without naming it: still dropped.
	id = request()
	status, body = e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"confirmed_high_risk": true})
	if status != http.StatusOK || len(body["approval_token"].(map[string]any)["granted"].(map[string]any)["spec"].(map[string]any)["operations"].([]any)) != 1 {
		t.Fatalf("confirmed but unnamed: %d %v", status, body)
	}
	// Named without confirmation: refused.
	id = request()
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"operations": []string{GmailSendEmailOperation}}); status != http.StatusBadRequest {
		t.Fatalf("named unconfirmed: %d", status)
	}
	// Named and confirmed: granted.
	status, body = e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"operations": []string{GmailSendEmailOperation}, "confirmed_high_risk": true})
	if status != http.StatusOK {
		t.Fatal(status, body)
	}
	granted = body["approval_token"].(map[string]any)["granted"].(map[string]any)
	if granted["confirmed_high_risk"] != true || granted["spec"].(map[string]any)["operations"].([]any)[0] != GmailSendEmailOperation {
		t.Fatalf("confirmed grant %v", granted)
	}
	// Only opt-in operations asked, approved as asked: nothing grantable.
	ask = baseRequest(map[string]any{"operations": []string{SlackSendMessageOperation}})
	id = request()
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, nil); status != http.StatusBadRequest {
		t.Fatalf("nothing grantable: %d", status)
	}
	// A request-scoped token over a request holding an opt-in operation.
	target := e.seed("p", "", archive, seedMutation{op: SlackSendMessageOperation, provider: SlackProvider})
	ask = baseRequest(map[string]any{"scope": "request", "operations": nil, "request_id": target})
	id = request()
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, nil); status != http.StatusBadRequest {
		t.Fatalf("request scope with opt-in, unconfirmed: %d", status)
	}
	status, body = e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"operations": []string{SlackSendMessageOperation}, "confirmed_high_risk": true})
	if status != http.StatusOK {
		t.Fatal(status, body)
	}
	// Narrowing a broader request to operations never adds an opt-in or
	// unclassified operation, confirmed or not.
	for _, wide := range []map[string]any{
		baseRequest(map[string]any{"scope": "all_standard", "operations": nil}),
		baseRequest(map[string]any{"scope": "providers", "operations": nil, "providers": []string{"gmail"}}),
	} {
		ask = wide
		for _, named := range [][]string{{GmailSendEmailOperation}, {"unknown.thing"}, {GmailArchiveOperation, GmailSendEmailOperation}} {
			id = request()
			status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"scope": "operations", "operations": named, "confirmed_high_risk": true})
			if status != http.StatusBadRequest {
				t.Fatalf("%s narrowed to operations %v: %d %v", wide["scope"], named, status, body)
			}
		}
	}
	// A standard operation is still a valid narrowing of all_standard.
	ask = baseRequest(map[string]any{"scope": "all_standard", "operations": nil})
	id = request()
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"scope": "operations", "operations": []string{GmailArchiveOperation}}); status != http.StatusOK {
		t.Fatalf("all_standard narrowed to a standard operation: %d %v", status, body)
	}
	// Providers and all_standard never cover an opt-in operation.
	_, raw := e.grant(baseRequest(map[string]any{"scope": "all_standard", "operations": nil}), nil)
	optIn := e.seed("p", "", seedMutation{op: GmailSendEmailOperation, provider: "gmail"})
	if status, _ := e.approveWith(raw, optIn, nil); status != http.StatusForbidden {
		t.Fatalf("all_standard approving send_email: %d", status)
	}
}

func TestApprovalTokenRefusesMixedBatchesAndRecordsTheRefusal(t *testing.T) {
	e := newApprovalEnv(t)
	id, raw := e.grant(baseRequest(nil), nil)
	mixed := e.seed("p", "", archive, seedMutation{op: SlackSendMessageOperation, provider: SlackProvider})
	status, body := e.approveWith(raw, mixed, nil)
	if status != http.StatusForbidden || body["error"] != approvalTokenOutOfScopeMessage || body["reasons"] != nil {
		t.Fatalf("mixed batch: %d %v", status, body)
	}
	request, err := e.store.GetRequest(context.Background(), mixed, AllMutations)
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != "pending_review" {
		t.Fatalf("mixed batch moved to %s", request.Status)
	}
	uses := e.uses(id)
	if len(uses) != 1 || uses[0].Allowed || uses[0].RequestID != mixed || !strings.Contains(uses[0].RefusalReason, "slack.send_message") {
		t.Fatalf("refused use not recorded with detailed reason: %+v", uses)
	}
	// An account filter, and a forbidden operation smuggled in.
	_, raw = e.grant(baseRequest(map[string]any{"accounts": []string{"zach@example.test"}}), nil)
	elsewhere := e.seed("p", "", seedMutation{op: GmailArchiveOperation, provider: "gmail", account: "other@example.test"})
	if status, _ := e.approveWith(raw, elsewhere, nil); status != http.StatusForbidden {
		t.Fatalf("other account: %d", status)
	}
	smuggled := e.seed("p", "", archive, seedMutation{op: PolicyChangeOperation, provider: PolicyChangeProvider})
	if status, _ := e.approveWith(raw, smuggled, nil); status != http.StatusForbidden {
		t.Fatalf("forbidden op smuggled: %d", status)
	}
}

func TestApprovalTokenProposerFilters(t *testing.T) {
	e := newApprovalEnv(t)
	_, raw := e.grant(baseRequest(map[string]any{"exclude_self": true}), nil)
	if status, _ := e.approveWith(raw, e.seed(e.agent, "", archive), nil); status != http.StatusForbidden {
		t.Fatalf("exclude_self own proposal: %d", status)
	}
	if status, _ := e.approveWith(raw, e.seed("", "", archive), nil); status != http.StatusForbidden {
		t.Fatalf("exclude_self with no proposing token must fail closed: %d", status)
	}
	if status, body := e.approveWith(raw, e.seed("someone_"+randomSuffix(t), "", archive), nil); status != http.StatusOK {
		t.Fatalf("exclude_self other proposer: %d %v", status, body)
	}
	allowed := "allowed_" + randomSuffix(t)
	_, raw = e.grant(baseRequest(map[string]any{"proposer_token_ids": []string{allowed}}), nil)
	if status, _ := e.approveWith(raw, e.seed("stranger", "", archive), nil); status != http.StatusForbidden {
		t.Fatalf("proposer filter stranger: %d", status)
	}
	if status, _ := e.approveWith(raw, e.seed(allowed, "", archive), nil); status != http.StatusOK {
		t.Fatalf("proposer filter allowed: %d", status)
	}
	_, raw = e.grant(baseRequest(map[string]any{"proposer_principals": []string{"workflow:inbox-triage"}}), nil)
	if status, _ := e.approveWith(raw, e.seed("x", "workflow:other", archive), nil); status != http.StatusForbidden {
		t.Fatalf("principal filter other: %d", status)
	}
	if status, _ := e.approveWith(raw, e.seed("x", "workflow:inbox-triage", archive), nil); status != http.StatusOK {
		t.Fatalf("principal filter allowed: %d", status)
	}
}

func TestApprovalTokenCapsTimeBombsAndRevisions(t *testing.T) {
	e := newApprovalEnv(t)
	_, raw := e.grant(baseRequest(map[string]any{"max_mutations_per_request": 1}), nil)
	if status, _ := e.approveWith(raw, e.seed("p", "", archive, archive), nil); status != http.StatusForbidden {
		t.Fatalf("per-request cap: %d", status)
	}
	_, raw = e.grant(baseRequest(map[string]any{"max_approvals": 1}), nil)
	if status, _ := e.approveWith(raw, e.seed("p", "", archive), nil); status != http.StatusOK {
		t.Fatalf("first approval: %d", status)
	}
	if status, _ := e.approveWith(raw, e.seed("p", "", archive), nil); status != http.StatusForbidden {
		t.Fatalf("second approval past max_approvals: %d", status)
	}
	_, raw = e.grant(baseRequest(map[string]any{"max_mutations": 2}), nil)
	if status, _ := e.approveWith(raw, e.seed("p", "", archive, archive), nil); status != http.StatusOK {
		t.Fatalf("two mutations: %d", status)
	}
	if status, _ := e.approveWith(raw, e.seed("p", "", archive), nil); status != http.StatusForbidden {
		t.Fatalf("past max_mutations: %d", status)
	}
	// A step scheduled after the token expires is never approved by it.
	_, raw = e.grant(baseRequest(nil), nil)
	later := e.seed("p", "", seedMutation{op: GmailArchiveOperation, provider: "gmail", notBefore: time.Now().Add(3 * time.Hour)})
	if status, body := e.approveWith(raw, later, nil); status != http.StatusForbidden || !strings.Contains(body["error"].(string), "after this token expires") {
		t.Fatalf("time bomb: %d %v", status, body)
	}
	// expected_revision.
	stale := e.seed("p", "", archive)
	if status, _ := e.approveWith(raw, stale, map[string]any{"expected_revision": 7}); status != http.StatusConflict {
		t.Fatalf("revision mismatch: %d", status)
	}
	if status, _ := e.approveWith(raw, stale, map[string]any{"expected_revision": 1}); status != http.StatusOK {
		t.Fatalf("revision match: %d", status)
	}
	// An action not granted.
	_, raw = e.grant(baseRequest(map[string]any{"actions": []string{"reject"}}), nil)
	if status, _ := e.approveWith(raw, e.seed("p", "", archive), nil); status != http.StatusForbidden {
		t.Fatalf("approve without the action: %d", status)
	}
}

func TestApprovalTokenRejectTrimCancelSupersede(t *testing.T) {
	e := newApprovalEnv(t)
	_, raw := e.grant(baseRequest(nil), nil)
	tok := caller{raw: raw}
	rejected := e.seed("p", "", archive)
	if status, _ := e.call(http.MethodPost, ApprovalTokenPath+"/requests/"+rejected+"/reject", tok, nil); status != http.StatusBadRequest {
		t.Fatalf("reject without reason: %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenPath+"/requests/"+rejected+"/reject", tok, map[string]any{"reason": "not needed"}); status != http.StatusOK {
		t.Fatalf("reject: %d", status)
	}
	trimmed := e.seed("p", "", archive, archive)
	path := ApprovalTokenPath + "/requests/" + trimmed + "/mutations/" + trimmed + "_mb/"
	if status, body := e.call(http.MethodPost, path+"remove", tok, nil); status != http.StatusOK {
		t.Fatalf("remove: %d %v", status, body)
	}
	if status, body := e.call(http.MethodPost, path+"restore", tok, nil); status != http.StatusOK {
		t.Fatalf("restore: %d %v", status, body)
	}
	if status, _ := e.approveWith(raw, trimmed, nil); status != http.StatusOK {
		t.Fatalf("approve trimmed: %d", status)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokenPath+"/requests/"+trimmed+"/cancel", tok, map[string]any{"reason": "plan changed"}); status != http.StatusOK {
		t.Fatalf("cancel: %d %v", status, body)
	}
	dead := e.seed("p", "", archive)
	replacement := e.seed("p", "", archive)
	if _, err := execContext(context.Background(), e.store.db, `UPDATE @upstream_mutation_requests SET status = 'failed_terminal' WHERE id = $1`, dead); err != nil {
		t.Fatal(err)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokenPath+"/requests/"+dead+"/supersede", tok, map[string]any{"superseded_by": replacement}); status != http.StatusOK {
		t.Fatalf("supersede: %d %v", status, body)
	}
	var actorType string
	if err := queryRowContext(context.Background(), e.store.db, `SELECT actor_type FROM @upstream_mutation_request_events WHERE request_id = $1 AND event_type = 'superseded'`, dead).Scan(&actorType); err != nil || actorType != ApprovalTokenActorType {
		t.Fatalf("supersede actor %q %v", actorType, err)
	}
	// A state conflict is a refused use, recorded.
	if status, _ := e.approveWith(raw, rejected, nil); status != http.StatusConflict {
		t.Fatalf("approve a rejected request: %d", status)
	}
	// Self-revoke.
	status, body := e.call(http.MethodPost, ApprovalTokenPath+"/revoke", tok, nil)
	if status != http.StatusOK || !strings.HasPrefix(body["approval_token"].(map[string]any)["revoked_by"].(string), "self:") {
		t.Fatalf("self revoke: %d %v", status, body)
	}
	if status, _ := e.call(http.MethodGet, ApprovalTokenPath, tok, nil); status != http.StatusUnauthorized {
		t.Fatalf("after self revoke: %d", status)
	}
}

func TestApprovalTokenKillSwitchAndForeignCredentials(t *testing.T) {
	e := newApprovalEnv(t)
	_, raw := e.grant(baseRequest(nil), nil)
	t.Setenv(ApprovalTokensEnabledEnv, "0")
	if status, _ := e.call(http.MethodGet, ApprovalTokenPath, caller{raw: raw}, nil); status != http.StatusForbidden {
		t.Fatalf("kill switch: %d", status)
	}
	// Review is unaffected by the switch.
	if status, _ := e.call(http.MethodGet, ApprovalTokensAdminPath, reviewer, nil); status != http.StatusOK {
		t.Fatalf("review under kill switch: %d", status)
	}
	t.Setenv(ApprovalTokensEnabledEnv, "1")
	// The token surface accepts nothing but an approval token.
	if status, _ := e.call(http.MethodGet, ApprovalTokenPath, reviewer, nil); status != http.StatusUnauthorized {
		t.Fatalf("static principal on the token surface: %d", status)
	}
	if status, _ := e.call(http.MethodGet, ApprovalTokenPath, caller{raw: "pdw_abcdefghijklmnop_secret"}, nil); status != http.StatusUnauthorized {
		t.Fatalf("issued token on the token surface: %d", status)
	}
	wrong := raw[:len(raw)-4] + "0000"
	if wrong == raw {
		wrong = raw[:len(raw)-4] + "1111"
	}
	if status, _ := e.call(http.MethodGet, ApprovalTokenPath, caller{raw: wrong}, nil); status != http.StatusUnauthorized {
		t.Fatalf("wrong secret: %d", status)
	}
}

func TestApprovalTokenConcurrentClaimMintsOnce(t *testing.T) {
	e := newApprovalEnv(t)
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil))
	if status != http.StatusCreated {
		t.Fatal(status, body)
	}
	id, claim := body["id"].(string), body["claim_secret"].(string)
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, nil); status != http.StatusOK {
		t.Fatal(status)
	}
	const n = 8
	statuses := make(chan int, n)
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim})
			statuses <- status
		}()
	}
	wg.Wait()
	close(statuses)
	counts := map[int]int{}
	for s := range statuses {
		counts[s]++
	}
	if counts[http.StatusOK] != 1 || counts[http.StatusConflict] != n-1 {
		t.Fatalf("claim race: %v", counts)
	}
}

func TestApprovalTokenConcurrentApprovalsRespectMaxApprovals(t *testing.T) {
	e := newApprovalEnv(t)
	id, raw := e.grant(baseRequest(map[string]any{"max_approvals": 1}), nil)
	const n = 6
	requests := make([]string, n)
	for i := range requests {
		requests[i] = e.seed("p", "", archive)
	}
	statuses := make(chan int, n)
	var wg sync.WaitGroup
	for _, requestID := range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, _ := e.approveWith(raw, requestID, nil)
			statuses <- status
		}()
	}
	wg.Wait()
	close(statuses)
	counts := map[int]int{}
	for s := range statuses {
		counts[s]++
	}
	if counts[http.StatusOK] != 1 || counts[http.StatusForbidden] != n-1 {
		t.Fatalf("approval race: %v", counts)
	}
	token, err := e.store.GetApprovalToken(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if token.ApprovalsUsed != 1 || len(e.uses(id)) != n {
		t.Fatalf("approvals_used %d uses %d", token.ApprovalsUsed, len(e.uses(id)))
	}
}

func TestApprovalTokenWithdrawLifecycleAndAuth(t *testing.T) {
	e := newApprovalEnv(t)
	id, claim := e.ask(baseRequest(nil))

	// Reason is required.
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/withdraw", e.agentCaller(), map[string]any{"reason": "   "}); status != http.StatusBadRequest {
		t.Fatalf("empty reason withdraw = %d, want 400", status)
	}
	// Self-replacement is refused.
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/withdraw", e.agentCaller(), map[string]any{"reason": "dup", "replaced_by_token_id": id}); status != http.StatusBadRequest {
		t.Fatalf("self-replace withdraw = %d, want 400", status)
	}
	// Another agent token cannot withdraw it.
	other := caller{scope: auth.ScopeAgent, token: "other_" + randomSuffix(t)}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/withdraw", other, map[string]any{"reason": "not mine"}); status != http.StatusForbidden {
		t.Fatalf("other agent withdraw = %d, want 403", status)
	}
	// Master secret cannot withdraw an agent token's ask.
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/withdraw", caller{scope: auth.ScopeRoot}, map[string]any{"reason": "root"}); status != http.StatusForbidden {
		t.Fatalf("root withdraw of agent ask = %d, want 403", status)
	}

	// Withdrawing succeeds even when the kill switch is off.
	t.Setenv(ApprovalTokensEnabledEnv, "0")
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/withdraw", e.agentCaller(), map[string]any{"reason": "no longer needed"})
	if status != http.StatusOK {
		t.Fatalf("withdraw with kill switch off = %d: %v", status, body)
	}
	t.Setenv(ApprovalTokensEnabledEnv, "1")
	tokJSON := body["approval_token"].(map[string]any)
	if tokJSON["status"] != ApprovalTokenWithdrawn || tokJSON["effective_status"] != ApprovalTokenWithdrawn || tokJSON["withdraw_reason"] != "no longer needed" || tokJSON["withdrawn_by"] != "test-client" {
		t.Fatalf("withdrawn token json = %v", tokJSON)
	}

	// Audit trail recorded in inline_attempts and claim secret cleared.
	var attempts int
	if err := queryRowContext(context.Background(), e.store.db, `SELECT count(*) FROM @mutation_approval_token_inline_attempts WHERE token_id = $1 AND outcome = 'withdrawn' AND detail LIKE '%no longer needed%'`, id).Scan(&attempts); err != nil || attempts != 1 {
		t.Fatalf("withdraw audit rows = %d err=%v", attempts, err)
	}
	var secretHash string
	if err := queryRowContext(context.Background(), e.store.db, `SELECT claim_secret_sha256 FROM @mutation_approval_token_secrets WHERE token_id = $1`, id).Scan(&secretHash); err != nil || secretHash != "" {
		t.Fatalf("claim_secret_sha256 = %q err=%v", secretHash, err)
	}

	// Withdrawn is terminal: re-withdraw, claim, approve, deny, and revoke are all 409.
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/withdraw", e.agentCaller(), map[string]any{"reason": "again"}); status != http.StatusConflict {
		t.Fatalf("second withdraw = %d, want 409", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim}); status != http.StatusConflict {
		t.Fatalf("claim withdrawn = %d, want 409", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", caller{scope: auth.ScopeReviewer}, nil); status != http.StatusConflict {
		t.Fatalf("approve withdrawn = %d, want 409", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/deny", caller{scope: auth.ScopeReviewer}, nil); status != http.StatusConflict {
		t.Fatalf("deny withdrawn = %d, want 409", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/revoke", caller{scope: auth.ScopeReviewer}, nil); status != http.StatusConflict {
		t.Fatalf("revoke withdrawn = %d, want 409", status)
	}

	// show_approval_token reports withdrawn as terminal with no embed_url.
	agentCtx := auth.WithPrincipal(context.Background(), auth.Principal{Scope: auth.ScopeAgent, TokenID: e.agent, ClientName: "test-client"})
	view, err := e.svc.ShowApprovalToken(agentCtx, ShowApprovalTokenInput{ID: id})
	if err != nil {
		t.Fatalf("ShowApprovalToken: %v", err)
	}
	if view.Status != ApprovalTokenWithdrawn || view.NeedsDecision || !view.Terminal || view.EmbedURL != "" || view.WithdrawReason != "no longer needed" {
		t.Fatalf("ShowApprovalToken withdrawn view = %+v", view)
	}
}

func TestApprovalTokenWithdrawRefusesNonPendingStatuses(t *testing.T) {
	e := newApprovalEnv(t)

	// Approved (unclaimed) cannot be withdrawn.
	approvedID, _ := e.ask(baseRequest(nil))
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+approvedID+"/approve", caller{scope: auth.ScopeReviewer}, nil); status != http.StatusOK {
		t.Fatalf("approve = %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+approvedID+"/withdraw", e.agentCaller(), map[string]any{"reason": "too late"}); status != http.StatusConflict {
		t.Fatalf("withdraw approved = %d, want 409", status)
	}

	// Denied cannot be withdrawn.
	deniedID, _ := e.ask(baseRequest(nil))
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+deniedID+"/deny", caller{scope: auth.ScopeReviewer}, map[string]any{"note": "nope"}); status != http.StatusOK {
		t.Fatalf("deny = %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+deniedID+"/withdraw", e.agentCaller(), map[string]any{"reason": "too late"}); status != http.StatusConflict {
		t.Fatalf("withdraw denied = %d, want 409", status)
	}
}

func TestApprovalTokenRequestReplacesPendingAndFreesPendingCap(t *testing.T) {
	e := newApprovalEnv(t)

	// Fill all 5 pending slots.
	ids := make([]string, approvalTokenMaxPendingAsks)
	for i := range ids {
		ids[i], _ = e.ask(baseRequest(map[string]any{"ttl": "14d", "reason": "initial ask"}))
	}
	// A 6th plain ask hits 429.
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil)); status != http.StatusTooManyRequests {
		t.Fatalf("6th pending ask = %d, want 429", status)
	}

	// Replacing one of the 5 pending asks withdraws it atomically and succeeds!
	req := baseRequest(map[string]any{
		"ttl":               "30d",
		"reason":            "longer TTL requested",
		"replaces_token_id": ids[0],
		"replaces_reason":   "need 30d TTL instead of 14d",
	})
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), req)
	if status != http.StatusCreated {
		t.Fatalf("replace ask = %d: %v", status, body)
	}
	newID := body["id"].(string)
	if body["replaced_token_id"] != ids[0] || body["replaced_token_status"] != ApprovalTokenWithdrawn {
		t.Fatalf("replace response = %v", body)
	}
	oldTok, err := e.store.GetApprovalToken(context.Background(), ids[0])
	if err != nil {
		t.Fatal(err)
	}
	if oldTok.Status != ApprovalTokenWithdrawn || oldTok.SupersededByTokenID != newID || oldTok.WithdrawReason != "need 30d TTL instead of 14d" {
		t.Fatalf("old token = %+v", oldTok)
	}
	newTok, err := e.store.GetApprovalToken(context.Background(), newID)
	if err != nil {
		t.Fatal(err)
	}
	if newTok.ReplacesTokenID != ids[0] {
		t.Fatalf("new token replaces_token_id = %q, want %q", newTok.ReplacesTokenID, ids[0])
	}

	// Replacing an already-superseded token is 409.
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(map[string]any{
		"replaces_token_id": ids[0],
		"replaces_reason":   "again",
	})); status != http.StatusConflict {
		t.Fatalf("replace already superseded = %d, want 409", status)
	}

	// Replacing an approved token is refused with 409 and creates nothing.
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+ids[1]+"/approve", caller{scope: auth.ScopeReviewer}, nil); status != http.StatusOK {
		t.Fatalf("approve = %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(map[string]any{
		"replaces_token_id": ids[1],
		"replaces_reason":   "want different scope",
	})); status != http.StatusConflict {
		t.Fatalf("replace approved = %d, want 409", status)
	}

	// Replacing a denied token links it as superseded without changing its denied status.
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+ids[2]+"/deny", caller{scope: auth.ScopeReviewer}, nil); status != http.StatusOK {
		t.Fatalf("deny = %d", status)
	}
	status, body = e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(map[string]any{
		"replaces_token_id": ids[2],
		"replaces_reason":   "narrowed scope after denial",
	}))
	if status != http.StatusCreated || body["replaced_token_status"] != ApprovalTokenDenied {
		t.Fatalf("replace denied = %d: %v", status, body)
	}
}

func TestApprovalTokenConcurrentApproveAndWithdrawRace(t *testing.T) {
	e := newApprovalEnv(t)
	id, _ := e.ask(baseRequest(nil))
	results := make(chan int, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", caller{scope: auth.ScopeReviewer}, nil)
		results <- s
	}()
	go func() {
		defer wg.Done()
		s, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/withdraw", e.agentCaller(), map[string]any{"reason": "race"})
		results <- s
	}()
	wg.Wait()
	close(results)
	counts := map[int]int{}
	for s := range results {
		counts[s]++
	}
	if counts[http.StatusOK] != 1 || counts[http.StatusConflict] != 1 {
		t.Fatalf("approve vs withdraw race: %v (want one 200 and one 409)", counts)
	}
}

func TestApprovalTokenWithdrawnHookFiresOnWithdrawAndPendingReplace(t *testing.T) {
	e := newApprovalEnv(t)
	var withdrawn []ApprovalToken
	e.svc.SetApprovalTokenHooks(ApprovalTokenHooks{
		Withdrawn: func(_ context.Context, tok ApprovalToken) {
			withdrawn = append(withdrawn, tok)
		},
	})

	// Direct withdraw fires the hook.
	id1, _ := e.ask(baseRequest(nil))
	if status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id1+"/withdraw", e.agentCaller(), map[string]any{"reason": "no longer needed"}); status != http.StatusOK {
		t.Fatalf("withdraw = %d: %v", status, body)
	}
	if len(withdrawn) != 1 || withdrawn[0].ID != id1 || withdrawn[0].WithdrawReason != "no longer needed" {
		t.Fatalf("withdrawn after direct withdraw = %+v", withdrawn)
	}

	// Replacing a pending ask fires the hook for the replaced token.
	id2, _ := e.ask(baseRequest(nil))
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(map[string]any{
		"replaces_token_id": id2,
		"replaces_reason":   "need different scope",
	}))
	if status != http.StatusCreated {
		t.Fatalf("replace pending = %d: %v", status, body)
	}
	newID := body["id"].(string)
	if len(withdrawn) != 2 || withdrawn[1].ID != id2 || withdrawn[1].SupersededByTokenID != newID {
		t.Fatalf("withdrawn after replace pending = %+v", withdrawn)
	}

	// Replacing an already-denied ask does not fire Withdrawn.
	id3, _ := e.ask(baseRequest(nil))
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id3+"/deny", caller{scope: auth.ScopeReviewer}, nil); status != http.StatusOK {
		t.Fatalf("deny = %d", status)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(map[string]any{
		"replaces_token_id": id3,
		"replaces_reason":   "retry after denial",
	})); status != http.StatusCreated {
		t.Fatalf("replace denied = %d: %v", status, body)
	}
	if len(withdrawn) != 2 {
		t.Fatalf("withdrawn fired unexpectedly for denied replacement: %+v", withdrawn)
	}
}

func TestApprovalTokenReplaceOfAMasterSecretAskNeedsTheMasterSecret(t *testing.T) {
	e := newApprovalEnv(t)
	root := caller{scope: auth.ScopeRoot}
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, root, baseRequest(nil))
	if status != http.StatusCreated {
		t.Fatalf("root ask = %d: %v", status, body)
	}
	id := body["id"].(string)
	replace := baseRequest(map[string]any{"replaces_token_id": id, "replaces_reason": "narrower scope"})

	// A caller with no token id that is not the master secret owns nothing.
	if status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, caller{scope: auth.ScopeFull}, replace); status != http.StatusForbidden {
		t.Fatalf("full-scope replace of a master-secret ask = %d: %v, want 403", status, body)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, root, replace); status != http.StatusCreated || body["replaced_token_status"] != ApprovalTokenWithdrawn {
		t.Fatalf("root replace of its own ask = %d: %v", status, body)
	}
}
