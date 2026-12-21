package mutations

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/accesstokens"
	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

var (
	sharedFolder = seedMutation{op: GoogleDriveCreateFolderOperation, provider: GoogleDriveProvider, payload: map[string]any{
		"name": "Plans", "parent_id": "root",
		"initial_permissions": []any{map[string]any{"permission_type": "user", "email_address": "bob@example.com", "role": "reader", "send_notification_email": false}},
	}}
	privateFolder = seedMutation{op: GoogleDriveCreateFolderOperation, provider: GoogleDriveProvider, payload: map[string]any{"name": "Plans", "parent_id": "root"}}
	inviteEvent   = seedMutation{op: CalendarCreateEventOperation, provider: CalendarProvider, payload: map[string]any{
		"calendar_id": "primary", "send_updates": "all",
		"event": map[string]any{"summary": "Sync", "attendees": []any{map[string]any{"email": "alice@example.com"}}},
	}}
	quietEvent = seedMutation{op: CalendarCreateEventOperation, provider: CalendarProvider, payload: map[string]any{
		"calendar_id": "primary", "send_updates": "none",
		"event": map[string]any{"summary": "Sync", "attendees": []any{map[string]any{"email": "alice@example.com"}}},
	}}
)

// F1/F6: a standard operation whose payload mails, shares or deletes is
// explicit opt-in wherever a real mutation is judged.
func TestApprovalTokenJudgesStandardOperationsByPayload(t *testing.T) {
	e := newApprovalEnv(t)

	// A broad grant never approves an escalated payload.
	allStdID, raw := e.grant(baseRequest(map[string]any{"scope": "all_standard", "operations": nil}), nil)
	for name, m := range map[string]seedMutation{
		"invite with default send_updates": {op: CalendarCreateEventOperation, provider: CalendarProvider, payload: map[string]any{"event": map[string]any{"attendees": []any{map[string]any{"email": "alice@example.com"}}}}},
		"invite with send_updates all":     inviteEvent,
		"update inviting":                  {op: CalendarUpdateEventOperation, provider: CalendarProvider, payload: map[string]any{"send_updates": "all", "patch": map[string]any{"attendees": []any{map[string]any{"email": "alice@example.com"}}}}},
		"folder shared at creation":        sharedFolder,
		"filter that trashes":              {op: GmailCreateFilterOperation, provider: "gmail", payload: map[string]any{"criteria": map[string]any{"from": "bob@example.com"}, "action": map[string]any{"trash": true}}},
		"labels adding SPAM":               {op: GmailModifyThreadLabelsOperation, provider: "gmail", payload: map[string]any{"thread_ids": []any{"t1"}, "add_labels": []any{"spam"}}},
		"labels adding TRASH":              {op: GmailModifyThreadLabelsOperation, provider: "gmail", payload: map[string]any{"thread_ids": []any{"t1"}, "create_and_add_labels": []any{"Trash"}}},
		"contact delete":                   {op: ContactsBatchMutationOperation, provider: "google_people", payload: map[string]any{"operations": []any{map[string]any{"op": "delete"}}}},
	} {
		status, body := e.approveWith(raw, e.seed("p", "", m), nil)
		if status != http.StatusForbidden || body["error"] != approvalTokenOutOfScopeMessage || body["reasons"] != nil {
			t.Fatalf("%s through all_standard: %d %v", name, status, body)
		}
		uses := e.uses(allStdID)
		if len(uses) == 0 || !strings.Contains(uses[0].RefusalReason, "explicit opt-in") {
			t.Fatalf("%s audit refusal = %+v, want explicit opt-in reason", name, uses)
		}
	}
	for name, m := range map[string]seedMutation{"quiet invite": quietEvent, "private folder": privateFolder} {
		if status, body := e.approveWith(raw, e.seed("p", "", m), nil); status != http.StatusOK {
			t.Fatalf("%s through all_standard: %d %v", name, status, body)
		}
	}

	// An operations grant naming the operation, unconfirmed: standard
	// payloads only.
	_, raw = e.grant(baseRequest(map[string]any{"operations": []string{CalendarCreateEventOperation}}), nil)
	if status, _ := e.approveWith(raw, e.seed("p", "", inviteEvent), nil); status != http.StatusForbidden {
		t.Fatalf("unconfirmed calendar grant approved an invite: %d", status)
	}
	if status, _ := e.approveWith(raw, e.seed("p", "", quietEvent), nil); status != http.StatusOK {
		t.Fatalf("unconfirmed calendar grant, quiet event: %d", status)
	}
	// Named and confirmed: the invite too.
	_, raw = e.grant(baseRequest(map[string]any{"operations": []string{CalendarCreateEventOperation}}),
		map[string]any{"operations": []string{CalendarCreateEventOperation}, "confirmed_high_risk": true})
	if status, body := e.approveWith(raw, e.seed("p", "", inviteEvent), nil); status != http.StatusOK {
		t.Fatalf("confirmed calendar grant, invite: %d %v", status, body)
	}

	// A request-scoped ask over a shared folder: approving needs the
	// operation named and confirmed, and the review explains why.
	target := e.seed("p", "", sharedFolder)
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(map[string]any{"scope": "request", "operations": nil, "request_id": target}))
	if status != http.StatusCreated {
		t.Fatal(status, body)
	}
	id, claim := body["id"].(string), body["claim_secret"].(string)
	// Its push alert is high risk and attributed, though the ask named no
	// operation.
	asked, err := e.store.GetApprovalToken(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if alert := approvalTokenAskOf(context.Background(), e.store, asked); len(alert.HighRisk) != 1 || alert.HighRisk[0] != GoogleDriveCreateFolderOperation || alert.Requester != "[agent token "+e.agent[:12]+"]" {
		t.Fatalf("alert %+v", alert)
	}
	if alert := approvalTokenAskOf(context.Background(), e.store, ApprovalToken{RequestedSpec: ApprovalTokenSpec{Scope: ApprovalScopeRequest, RequestID: e.seed("p", "", archive)}}); len(alert.HighRisk) != 0 || alert.Requester != "[root]" {
		t.Fatalf("standard alert %+v", alert)
	}
	_, detail := e.call(http.MethodGet, ApprovalTokensAdminPath+"/"+id, reviewer, nil)
	ops := detail["target_request"].(map[string]any)["operations"].([]any)
	op := ops[0].(map[string]any)
	if op["tier"] != string(DelegationExplicitOptIn) || !strings.Contains(fmt.Sprint(op["reason"]), "initial_permissions shares the folder") {
		t.Fatalf("target operation %v", op)
	}
	status, body = e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, nil)
	if status != http.StatusBadRequest || !strings.Contains(fmt.Sprint(body["error"]), "initial_permissions") {
		t.Fatalf("unconfirmed shared folder: %d %v", status, body)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"operations": []string{GoogleDriveCreateFolderOperation}, "confirmed_high_risk": true}); status != http.StatusOK {
		t.Fatalf("confirmed shared folder: %d %v", status, body)
	}
	_, body = e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim})
	if status, body := e.approveWith(body["token"].(string), target, nil); status != http.StatusOK {
		t.Fatalf("request token approving its shared folder: %d %v", status, body)
	}
}

// providers -> operations narrowing.
func TestApprovalTokenProvidersAskNarrowsToOperations(t *testing.T) {
	e := newApprovalEnv(t)
	ask := baseRequest(map[string]any{"scope": "providers", "operations": nil, "providers": []string{"gmail"}})
	for _, ops := range [][]string{{GmailSendEmailOperation}, {CalendarCreateEventOperation}, {GmailArchiveOperation, SlackMarkConversationReadOperation}} {
		e.agent = "agent_" + randomSuffix(t)
		status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), ask)
		if status != http.StatusCreated {
			t.Fatal(status, body)
		}
		if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+body["id"].(string)+"/approve", reviewer, map[string]any{"scope": "operations", "operations": ops, "confirmed_high_risk": true}); status != http.StatusBadRequest {
			t.Fatalf("providers narrowed to %v: %d %v", ops, status, body)
		}
	}
	_, raw := e.grant(ask, map[string]any{"scope": "operations", "operations": []string{GmailArchiveOperation}})
	if status, _ := e.approveWith(raw, e.seed("p", "", archive), nil); status != http.StatusOK {
		t.Fatalf("narrowed grant approving archive: %d", status)
	}
	if status, _ := e.approveWith(raw, e.seed("p", "", seedMutation{op: GmailModifyThreadLabelsOperation, provider: "gmail"}), nil); status != http.StatusForbidden {
		t.Fatalf("narrowed grant approving another gmail operation: %d", status)
	}
}

// F3: exclude_self reaches the same workflow and the same issuer, and is
// refused for a master-secret ask.
func TestApprovalTokenExcludeSelfCoversWorkflowAndIssuer(t *testing.T) {
	e := newApprovalEnv(t)
	tokens, err := accesstokens.NewPostgresStore(os.Getenv("PDW_TEST_POSTGRES_URL"), 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tokens.Close() })
	if err := tokens.EnsureTables(context.Background()); err != nil {
		t.Fatal(err)
	}
	issuer, sibling, child := "issuer_"+randomSuffix(t), "sibling_"+randomSuffix(t), "child_"+randomSuffix(t)
	e.agent = "agent_" + randomSuffix(t)
	for id, parent := range map[string]string{issuer: "", e.agent: issuer, sibling: issuer, child: e.agent} {
		if _, err := execContext(context.Background(), e.store.db, `
			INSERT INTO @app_access_tokens (id, kind, scope, secret_sha256, parent_token_id) VALUES ($1, 'token', 'agent', $1, $2)`, id, parent); err != nil {
			t.Fatal(err)
		}
	}
	workflow := "workflow:triage-" + strings.ToLower(randomSuffix(t)[2:8])
	asker := caller{scope: auth.ScopeAgent, token: e.agent, principal: workflow}
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, asker, baseRequest(map[string]any{"exclude_self": true}))
	if status != http.StatusCreated {
		t.Fatal(status, body)
	}
	id, claim := body["id"].(string), body["claim_secret"].(string)
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, nil); status != http.StatusOK {
		t.Fatal(status, body)
	}
	_, body = e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", asker, map[string]any{"claim_secret": claim})
	raw := body["token"].(string)
	for name, proposer := range map[string][2]string{
		"same workflow principal": {"other_" + randomSuffix(t), workflow},
		"sibling from the issuer": {sibling, ""},
		"the issuer itself":       {issuer, ""},
		"a child of the asker":    {child, ""},
	} {
		if status, body := e.approveWith(raw, e.seed(proposer[0], proposer[1], archive), nil); status != http.StatusForbidden || body["error"] != approvalTokenOutOfScopeMessage || body["reasons"] != nil {
			t.Fatalf("%s: %d %v", name, status, body)
		}
		uses := e.uses(id)
		if len(uses) == 0 || !strings.Contains(uses[0].RefusalReason, "exclude_self") {
			t.Fatalf("%s audit refusal = %+v, want exclude_self reason", name, uses)
		}
	}
	if status, body := e.approveWith(raw, e.seed("stranger_"+randomSuffix(t), "workflow:other", archive), nil); status != http.StatusOK {
		t.Fatalf("unrelated proposer: %d %v", status, body)
	}

	// The master secret has no requester to exclude.
	root := caller{scope: auth.ScopeRoot}
	status, body = e.call(http.MethodPost, ApprovalTokenRequestsPath, root, baseRequest(map[string]any{"exclude_self": true}))
	if status != http.StatusBadRequest || !strings.Contains(fmt.Sprint(body["error"]), "issued agent token") {
		t.Fatalf("root ask with exclude_self: %d %v", status, body)
	}
	status, body = e.call(http.MethodPost, ApprovalTokenRequestsPath, root, baseRequest(nil))
	if status != http.StatusCreated {
		t.Fatal(status, body)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+body["id"].(string)+"/approve", reviewer, map[string]any{"exclude_self": true}); status != http.StatusBadRequest {
		t.Fatalf("exclude_self added to a root ask: %d %v", status, body)
	}
}

// F4: the ask rate limits.
func TestApprovalTokenAskRateLimits(t *testing.T) {
	e := newApprovalEnv(t)
	var ids []string
	for i := range approvalTokenMaxPendingAsks {
		status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil))
		if status != http.StatusCreated {
			t.Fatalf("ask %d: %d %v", i, status, body)
		}
		ids = append(ids, body["id"].(string))
	}
	if status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil)); status != http.StatusTooManyRequests {
		t.Fatalf("sixth pending ask: %d %v", status, body)
	}
	// Another requester is not limited by this one.
	if status, _ := e.call(http.MethodPost, ApprovalTokenRequestsPath, caller{scope: auth.ScopeAgent, token: "other_" + randomSuffix(t)}, baseRequest(nil)); status != http.StatusCreated {
		t.Fatalf("other requester: %d", status)
	}
	// Decided requests free the pending slots, up to 20 asks an hour.
	asked := len(ids)
	for asked < approvalTokenMaxHourlyAsks {
		for _, id := range ids {
			if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/deny", reviewer, nil); status != http.StatusOK {
				t.Fatalf("deny: %d", status)
			}
		}
		ids = nil
		for range min(approvalTokenMaxPendingAsks, approvalTokenMaxHourlyAsks-asked) {
			status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil))
			if status != http.StatusCreated {
				t.Fatalf("ask %d: %d %v", asked, status, body)
			}
			ids = append(ids, body["id"].(string))
			asked++
		}
	}
	for _, id := range ids {
		e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/deny", reviewer, nil)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil)); status != http.StatusTooManyRequests || !strings.Contains(fmt.Sprint(body["error"]), "an hour") {
		t.Fatalf("21st ask in an hour: %d %v", status, body)
	}
}

// countingSigner counts how often the master secret is compared.
type countingSigner struct {
	*auth.Service
	compares atomic.Int64
}

func (c *countingSigner) MatchesMasterSecret(secret string) bool {
	c.compares.Add(1)
	return c.Service.MatchesMasterSecret(secret)
}

// F4: concurrent wrong secrets compare at most five times for one request,
// and fifteen wrong secrets in an hour lock every frame.
func TestApprovalTokenInlineSecretLockoutIsAtomicAndGlobal(t *testing.T) {
	e := newInlineApprovalEnv(t)
	signer := &countingSigner{Service: e.auth}
	e.svc.SetApprovalTokenInlineSigner(signer)
	id := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	exp, sig := e.signed(id)
	const n = 50
	statuses := make(chan int, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, _ := e.post(ApprovalTokenInlinePath+id+"/deny", "null", inlineForm(exp, sig, fmt.Sprintf("wrong-%d", i), nil))
			statuses <- got
		}()
	}
	wg.Wait()
	close(statuses)
	counts := map[int]int{}
	for s := range statuses {
		counts[s]++
	}
	if got := signer.compares.Load(); got > approvalTokenInlineSecretMaxFailures {
		t.Fatalf("%d concurrent wrong secrets ran %d comparisons", n, got)
	}
	if counts[http.StatusForbidden] != approvalTokenInlineSecretMaxFailures || counts[http.StatusTooManyRequests] != n-approvalTokenInlineSecretMaxFailures {
		t.Fatalf("statuses %v", counts)
	}
	if failures, _ := e.store.CountInlineSecretFailures(context.Background(), id); failures != approvalTokenInlineSecretMaxFailures {
		t.Fatalf("recorded failures %d", failures)
	}
	var locked int
	if err := queryRowContext(context.Background(), e.store.db, `SELECT count(*) FROM @mutation_approval_token_inline_attempts WHERE token_id = $1 AND outcome = 'locked' AND detail LIKE '%agent token%'`, id).Scan(&locked); err != nil || locked != n-approvalTokenInlineSecretMaxFailures {
		t.Fatalf("locked rows %d (%v)", locked, err)
	}

	// The global cap: 15 wrong secrets across requests lock a request that
	// has had none.
	for got := approvalTokenInlineSecretMaxFailures; got < approvalTokenInlineGlobalMaxFailures; {
		e.agent = "agent_" + randomSuffix(t)
		other := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
		oexp, osig := e.signed(other)
		for range min(4, approvalTokenInlineGlobalMaxFailures-got) {
			if status, body := e.post(ApprovalTokenInlinePath+other+"/deny", "null", inlineForm(oexp, osig, "wrong", nil)); status != http.StatusForbidden {
				t.Fatalf("wrong secret %d: %d %v", got, status, body)
			}
			got++
		}
	}
	fresh := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	fexp, fsig := e.signed(fresh)
	before := signer.compares.Load()
	status, body := e.post(ApprovalTokenInlinePath+fresh+"/deny", "null", inlineForm(fexp, fsig, inlineTestSecret, nil))
	if status != http.StatusTooManyRequests || !strings.Contains(fmt.Sprint(body["error"]), "last hour") || signer.compares.Load() != before {
		t.Fatalf("global lockout: %d %v", status, body)
	}
	if _, page := e.get(ApprovalTokenInlinePath + fresh + "?exp=" + fexp + "&sig=" + url.QueryEscape(fsig)); !strings.Contains(page, "locked: true") {
		t.Fatal("the frame does not show the global lockout")
	}
	if e.token(fresh).Status != ApprovalTokenPending {
		t.Fatal("decided under the global lockout")
	}
}

// F5: the kill switch refuses asking, claiming and approving on every HTTP
// surface, and leaves list, read, deny and revoke working.
func TestApprovalTokenKillSwitchCoversEveryGrantingSurface(t *testing.T) {
	e := newApprovalEnv(t)
	active, _ := e.grant(baseRequest(nil), nil)
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil))
	if status != http.StatusCreated {
		t.Fatal(status, body)
	}
	pending, claim := body["id"].(string), body["claim_secret"].(string)
	status, body = e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil))
	if status != http.StatusCreated {
		t.Fatal(status, body)
	}
	toDeny := body["id"].(string)

	t.Setenv(ApprovalTokensEnabledEnv, "0")
	for name, c := range map[string]struct {
		method, path string
		who          caller
		body         any
	}{
		"ask":     {http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), baseRequest(nil)},
		"claim":   {http.MethodPost, ApprovalTokenRequestsPath + "/" + pending + "/claim", e.agentCaller(), map[string]any{"claim_secret": claim}},
		"approve": {http.MethodPost, ApprovalTokensAdminPath + "/" + pending + "/approve", reviewer, nil},
	} {
		if status, body := e.call(c.method, c.path, c.who, c.body); status != http.StatusForbidden {
			t.Fatalf("%s with the switch off: %d %v", name, status, body)
		}
	}
	if status, _ := e.call(http.MethodGet, ApprovalTokensAdminPath, reviewer, nil); status != http.StatusOK {
		t.Fatalf("list: %d", status)
	}
	if status, _ := e.call(http.MethodGet, ApprovalTokensAdminPath+"/"+pending, reviewer, nil); status != http.StatusOK {
		t.Fatalf("get: %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+toDeny+"/deny", reviewer, nil); status != http.StatusOK {
		t.Fatalf("deny: %d", status)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+active+"/revoke", reviewer, map[string]any{"reason": "incident"}); status != http.StatusOK {
		t.Fatalf("revoke: %d", status)
	}
	if token, _ := e.store.GetApprovalToken(context.Background(), pending); token.Status != ApprovalTokenPending {
		t.Fatalf("pending request moved to %s", token.Status)
	}

	// F9: made-up token ids write no attempt rows, switch off or on.
	var before int
	if err := queryRowContext(context.Background(), e.store.db, `SELECT count(*) FROM @mutation_approval_token_inline_attempts`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	for i := range 25 {
		bogus := "pdwat_" + strings.Repeat("q", 12) + fmt.Sprintf("%04d", i)[:4] + "_" + strings.Repeat("0", 64)
		if status, _ := e.call(http.MethodGet, ApprovalTokenPath, caller{raw: bogus}, nil); status != http.StatusForbidden {
			t.Fatalf("bogus id with the switch off: %d", status)
		}
	}
	var after int
	if err := queryRowContext(context.Background(), e.store.db, `SELECT count(*) FROM @mutation_approval_token_inline_attempts`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after != before {
		t.Fatalf("25 bogus ids wrote %d attempt rows", after-before)
	}
}

// F5 on the inline frame: with the switch off the secret form cannot
// approve, and can still deny.
func TestApprovalTokenInlineFrameHonorsTheKillSwitch(t *testing.T) {
	e := newInlineApprovalEnv(t)
	id := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	exp, sig := e.signed(id)
	t.Setenv(ApprovalTokensEnabledEnv, "off")
	if status, body := e.post(ApprovalTokenInlinePath+id+"/approve", "null", inlineForm(exp, sig, inlineTestSecret, map[string]any{})); status != http.StatusForbidden {
		t.Fatalf("inline approve with the switch off: %d %v", status, body)
	}
	if status, body := e.post(ApprovalTokenInlinePath+id+"/deny", "null", inlineForm(exp, sig, inlineTestSecret, map[string]any{"note": "incident"})); status != http.StatusOK {
		t.Fatalf("inline deny with the switch off: %d %v", status, body)
	}
	var outcome string
	if err := queryRowContext(context.Background(), e.store.db, `SELECT outcome FROM @mutation_approval_token_inline_attempts WHERE token_id = $1 ORDER BY created_at DESC LIMIT 1`, id).Scan(&outcome); err != nil || outcome != "denied" {
		t.Fatalf("accepted decision recorded as %q (%v)", outcome, err)
	}
}

// F7: PDW_INLINE_FRAME_ANCESTORS pins who may frame the token frame.
func TestApprovalTokenInlineFrameAncestors(t *testing.T) {
	e := newInlineApprovalEnv(t)
	id := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	exp, sig := e.signed(id)
	csp := func() string {
		resp, err := http.Get(e.srv.URL + ApprovalTokenInlinePath + id + "?exp=" + exp + "&sig=" + url.QueryEscape(sig))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.Header.Get("Content-Security-Policy")
	}
	if got := csp(); strings.Contains(got, "frame-ancestors") {
		t.Fatalf("frame-ancestors without the env: %s", got)
	}
	t.Setenv(InlineFrameAncestorsEnv, "'self' https://host.example.com")
	if got := csp(); !strings.HasSuffix(got, "; frame-ancestors 'self' https://host.example.com") {
		t.Fatalf("csp %s", got)
	}
	t.Setenv(InlineFrameAncestorsEnv, "* ; script-src *")
	if got := csp(); strings.Contains(got, "frame-ancestors") || strings.Count(got, "script-src") != 1 {
		t.Fatalf("an injected directive reached the csp: %s", got)
	}
}

// F8: show_approval_token binds a root-asked request to the master secret,
// never a client name, and matches prefixes only among the caller's own.
func TestShowApprovalTokenOwnershipAndPrefixes(t *testing.T) {
	e := newInlineApprovalEnv(t)
	ctx := context.Background()
	rootAsked, _, err := e.store.CreateApprovalTokenRequest(ctx, newApprovalTokenRow{
		Client: "codex", Reason: "root ask", Spec: ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}},
		Actions: []string{ApprovalActionApprove}, TTL: time.Hour,
	}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	connector := auth.WithPrincipal(ctx, auth.Principal{Scope: auth.ScopeFull, TokenID: "grant_" + randomSuffix(t), ClientName: "codex"})
	if _, err := e.svc.ShowApprovalToken(connector, ShowApprovalTokenInput{ID: rootAsked.ID}); err == nil {
		t.Fatal("an OAuth connector claiming the client name read a root-asked request")
	}
	issued := auth.WithPrincipal(ctx, auth.Principal{Scope: auth.ScopeAgent, TokenID: "agent_" + randomSuffix(t), ClientName: "codex"})
	if _, err := e.svc.ShowApprovalToken(issued, ShowApprovalTokenInput{ID: rootAsked.ID}); err == nil {
		t.Fatal("an issued token read a root-asked request")
	}
	root := auth.WithPrincipal(ctx, auth.Principal{Scope: auth.ScopeRoot, ClientName: "anything"})
	if view, err := e.svc.ShowApprovalToken(root, ShowApprovalTokenInput{ID: rootAsked.ID}); err != nil || view.ID != rootAsked.ID {
		t.Fatalf("root read: %+v %v", view, err)
	}

	// Two requests from different agents sharing a prefix: each agent's
	// prefix finds its own; a stranger learns nothing.
	prefix := "zz" + strings.ToLower(randomSuffix(t)[2:4])
	prefix = strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '2' && r <= '7') {
			return r
		}
		return 'q'
	}, prefix)
	mine, theirs := e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}}), ""
	agentA := e.agent
	e.agent = "agent_" + randomSuffix(t)
	theirs = e.request(ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}})
	agentB := e.agent
	for i, id := range []string{mine, theirs} {
		renamed := prefix + fmt.Sprintf("%c", 'a'+i) + id[len(prefix)+1:]
		if _, err := execContext(ctx, e.store.db, `UPDATE @mutation_approval_tokens SET id = $2 WHERE id = $1`, id, renamed); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			mine = renamed
		} else {
			theirs = renamed
		}
	}
	as := func(agent string) context.Context {
		return auth.WithPrincipal(ctx, auth.Principal{Scope: auth.ScopeAgent, TokenID: agent, ClientName: "codex"})
	}
	if view, err := e.svc.ShowApprovalToken(as(agentA), ShowApprovalTokenInput{ID: prefix}); err != nil || view.ID != mine {
		t.Fatalf("agent A by shared prefix: %+v %v", view, err)
	}
	if view, err := e.svc.ShowApprovalToken(as(agentB), ShowApprovalTokenInput{ID: prefix}); err != nil || view.ID != theirs {
		t.Fatalf("agent B by shared prefix: %+v %v", view, err)
	}
	_, strangerErr := e.svc.ShowApprovalToken(as("stranger_"+randomSuffix(t)), ShowApprovalTokenInput{ID: prefix})
	_, missingErr := e.svc.ShowApprovalToken(as("stranger_"+randomSuffix(t)), ShowApprovalTokenInput{ID: "zz7777"})
	if strangerErr == nil || strings.Contains(strangerErr.Error(), "more than one") ||
		strings.Replace(strangerErr.Error(), prefix, "X", 1) != strings.Replace(missingErr.Error(), "zz7777", "X", 1) {
		t.Fatalf("stranger by prefix: %v (missing: %v)", strangerErr, missingErr)
	}
}

// F12: supersedes naming the same pair in opposite directions, by Zach and
// by a token at once, never deadlock.
func TestSupersedeLocksBothRequestsInIDOrder(t *testing.T) {
	e := newApprovalEnv(t)
	_, raw := e.grant(baseRequest(nil), nil)
	for round := range 8 {
		a, b := e.seed("p", "", archive), e.seed("p", "", archive)
		if _, err := execContext(context.Background(), e.store.db, `UPDATE @upstream_mutation_requests SET status = 'failed_terminal' WHERE id = ANY($1)`, []string{a, b}); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var humanErr error
		var tokenStatus int
		var tokenBody map[string]any
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, humanErr = e.store.SupersedeRequest(context.Background(), a, b, "app:web")
		}()
		go func() {
			defer wg.Done()
			tokenStatus, tokenBody = e.call(http.MethodPost, ApprovalTokenPath+"/requests/"+b+"/supersede", caller{raw: raw}, map[string]any{"superseded_by": a})
		}()
		wg.Wait()
		if humanErr != nil && strings.Contains(humanErr.Error(), "deadlock") || strings.Contains(fmt.Sprint(tokenBody), "deadlock") {
			t.Fatalf("round %d deadlocked: %v / %d %v", round, humanErr, tokenStatus, tokenBody)
		}
		if errors.Is(humanErr, context.DeadlineExceeded) {
			t.Fatalf("round %d timed out", round)
		}
	}
}
