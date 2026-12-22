package mutations

import (
	"context"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// autoApproveRequest is an agent's ask for an auto_approve token over Apple
// Notes and Google contacts (whose delete payloads escalate).
func autoApproveRequest(extra map[string]any) map[string]any {
	out := map[string]any{
		"scope": "operations", "operations": []string{AppleNotesCreateNoteOperation, ContactsBatchMutationOperation},
		"actions": []string{ApprovalActionAutoApprove}, "ttl": "1h", "reason": "update 15 contacts and note what changed",
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

// propose sends propose_mutation as the agent token agent.
func (e *approvalEnv) propose(agent string, mutations ...map[string]any) ProposalResponse {
	e.t.Helper()
	ctx := auth.WithPrincipal(context.Background(), auth.Principal{Scope: auth.ScopeAgent, TokenID: agent, ClientName: "codex"})
	response, err := e.svc.ProposeMutation(ctx, ProposeMutationInput{Title: "auto approve " + randomSuffix(e.t), Reason: "test", Mutations: mutations})
	if err != nil {
		e.t.Fatalf("propose: %v", err)
	}
	return response
}

func newNote(t *testing.T) map[string]any {
	return map[string]any{"type": AppleNotesCreateNoteOperation, "account": "zach@example.test", "folder": "PDW Agent", "name": "Note " + randomSuffix(t), "body": "what changed"}
}

func contactOp(t *testing.T, op map[string]any) map[string]any {
	op["resource_name"] = "people/c" + randomSuffix(t)
	op["etag"] = "etag-" + randomSuffix(t)
	// Stored as contacts.batch_mutation, the operation a grant names.
	return map[string]any{"type": GooglePeopleContactsOperation, "account": "zach@example.test", "operations": []any{op}}
}

func updateContact(t *testing.T) map[string]any {
	return contactOp(t, map[string]any{"op": "update_contact", "person": map[string]any{"names": []any{map[string]any{"givenName": "Alice", "familyName": "Example"}}}})
}

func deleteContact(t *testing.T) map[string]any {
	return contactOp(t, map[string]any{"op": "delete_contact"})
}

func (e *approvalEnv) token(id string) ApprovalToken {
	e.t.Helper()
	token, err := e.store.GetApprovalToken(context.Background(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return token
}

func (e *approvalEnv) requestStatus(id string) (string, string) {
	e.t.Helper()
	request, err := e.store.GetRequest(context.Background(), id, AllMutations)
	if err != nil {
		e.t.Fatal(err)
	}
	return request.Status, request.ApprovedBy
}

func TestAutoApproveApprovesTheRequestersOwnProposalAtomically(t *testing.T) {
	e := newApprovalEnv(t)
	var mu sync.Mutex
	var alerted []string
	var created []string
	e.svc.SetApprovalTokenHooks(ApprovalTokenHooks{Approved: func(_ context.Context, token ApprovalToken, request Request) {
		mu.Lock()
		defer mu.Unlock()
		alerted = append(alerted, token.ID+" "+request.ID+" "+request.Status)
	}})
	e.svc.SetRequestCreated(func(_ context.Context, request Request) {
		mu.Lock()
		defer mu.Unlock()
		created = append(created, request.Status)
	})
	id, _ := e.grant(autoApproveRequest(map[string]any{"max_approvals": 2}), nil)

	listener, err := pgx.Connect(context.Background(), strings.TrimSpace(os.Getenv("PDW_TEST_POSTGRES_URL")))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close(context.Background())
	if _, err := listener.Exec(context.Background(), "LISTEN "+UpstreamMutationNotificationChannel); err != nil {
		t.Fatal(err)
	}

	proposal := e.propose(e.agent, newNote(t), newNote(t))
	if proposal.Status != statusApprovedForTest {
		t.Fatalf("own proposal under an auto_approve token: %+v", proposal)
	}
	if status, approvedBy := e.requestStatus(proposal.RequestID); status != statusApprovedForTest || approvedBy != ApprovalTokenActorPrefix+id {
		t.Fatalf("request %s approved_by %s", status, approvedBy)
	}
	var actorType, eventJSON string
	if err := queryRowContext(context.Background(), e.store.db, `
		SELECT actor_type, event_json::text FROM @upstream_mutation_request_events WHERE request_id = $1 AND event_type = 'approved'`, proposal.RequestID).Scan(&actorType, &eventJSON); err != nil {
		t.Fatal(err)
	}
	if actorType != ApprovalTokenActorType || !strings.Contains(eventJSON, `"auto_approved": true`) || !strings.Contains(eventJSON, `"token_id": "`+id+`"`) ||
		!strings.Contains(eventJSON, `"client_name": "codex"`) {
		t.Fatalf("approved event %s %s", actorType, eventJSON)
	}
	var mutationActors int
	if err := queryRowContext(context.Background(), e.store.db, `
		SELECT count(*) FROM @upstream_mutation_events AS event JOIN @upstream_mutations AS mutation ON mutation.id = event.mutation_id
		WHERE mutation.request_id = $1 AND event.event_type = 'approved' AND event.actor_type = $2 AND mutation.approved_by = $3 AND mutation.status = 'approved'`,
		proposal.RequestID, ApprovalTokenActorType, ApprovalTokenActorPrefix+id).Scan(&mutationActors); err != nil {
		t.Fatal(err)
	}
	if mutationActors != 2 {
		t.Fatalf("%d mutations approved by the token", mutationActors)
	}
	token := e.token(id)
	if token.UseCount != 1 || token.ApprovalsUsed != 1 || token.MutationsUsed != 2 || !isSet(token.LastUsedAt) {
		t.Fatalf("counters %+v", token)
	}
	uses := e.uses(id)
	if len(uses) != 1 || uses[0].Action != ApprovalActionAutoApprove || !uses[0].Allowed || uses[0].RequestID != proposal.RequestID || uses[0].MutationCount != 2 {
		t.Fatalf("uses %+v", uses)
	}
	notifyCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		notification, err := listener.WaitForNotification(notifyCtx)
		if err != nil {
			t.Fatalf("no NOTIFY for the auto-approved request: %v", err)
		}
		if notification.Payload == proposal.RequestID {
			break
		}
	}
	mu.Lock()
	if len(alerted) != 1 || alerted[0] != id+" "+proposal.RequestID+" approved" || len(created) != 1 || created[0] != statusApprovedForTest {
		t.Fatalf("alerts %v, created hook saw %v (the pending-review alert must see it approved and stay quiet)", alerted, created)
	}
	mu.Unlock()

	// Another agent's proposal is never the token's to approve.
	if other := e.propose("agent_"+randomSuffix(t), newNote(t)); other.Status != StatusPendingReview {
		t.Fatalf("another agent's proposal: %s", other.Status)
	}
	// An escalated payload the grant did not confirm waits for Zach; the
	// same operation's standard payload does not.
	if deleted := e.propose(e.agent, deleteContact(t)); deleted.Status != StatusPendingReview {
		t.Fatalf("a contact delete without confirmation: %s", deleted.Status)
	}
	if updated := e.propose(e.agent, updateContact(t)); updated.Status != statusApprovedForTest {
		t.Fatalf("a contact update: %s", updated.Status)
	}
	// So does a batch carrying a mutation on an account the grant does not name.
	e.grantAccountsOnly(t)
	// That update spent the cap of two; the next proposal waits for Zach.
	if third := e.propose(e.agent, newNote(t)); third.Status != StatusPendingReview {
		t.Fatalf("over max_approvals: %s", third.Status)
	}
	// Two approvals, and the refusals of the delete and of the proposal over
	// the cap, which spent nothing.
	if token := e.token(id); token.UseCount != 2 || token.ApprovalsUsed != 2 || token.MutationsUsed != 3 || len(e.uses(id)) != 4 {
		t.Fatalf("after the cap: approvals %d uses %d", token.ApprovalsUsed, len(e.uses(id)))
	}
	mu.Lock()
	defer mu.Unlock()
	mine := 0
	for _, alert := range alerted {
		if strings.HasPrefix(alert, id+" ") {
			mine++
		}
	}
	if mine != 2 {
		t.Fatalf("alerts %v", alerted)
	}
}

// grantAccountsOnly is a second agent, whose auto_approve token names one
// account: a batch with a mutation on any other account waits for Zach.
func (e *approvalEnv) grantAccountsOnly(t *testing.T) {
	t.Helper()
	saved := e.agent
	defer func() { e.agent = saved }()
	e.agent = "agent_" + randomSuffix(t)
	e.grant(autoApproveRequest(map[string]any{"accounts": []string{"zach@example.test"}}), nil)
	mixed := newNote(t)
	mixed["account"] = "bob@example.com"
	if p := e.propose(e.agent, newNote(t), mixed); p.Status != StatusPendingReview {
		t.Fatalf("a batch with an unnamed account: %s", p.Status)
	}
	if p := e.propose(e.agent, newNote(t)); p.Status != statusApprovedForTest {
		t.Fatalf("the named account: %s", p.Status)
	}
}

func TestAutoApproveLeavesTheProposalInReviewWhenNoTokenMatches(t *testing.T) {
	e := newApprovalEnv(t)
	// Approved but unclaimed: never.
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), autoApproveRequest(nil))
	if status != http.StatusCreated {
		t.Fatalf("ask: %d %v", status, body)
	}
	unclaimed := body["id"].(string)
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+unclaimed+"/approve", reviewer, nil); status != http.StatusOK {
		t.Fatalf("approve: %d %v", status, body)
	}
	if p := e.propose(e.agent, newNote(t)); p.Status != StatusPendingReview {
		t.Fatalf("an unclaimed token approved: %s", p.Status)
	}
	if len(e.uses(unclaimed)) != 0 {
		t.Fatal("an unclaimed token recorded a use")
	}

	// A claimed token with approve but not auto_approve: never.
	e.agent = "agent_" + randomSuffix(t)
	e.grant(baseRequest(nil), nil)
	if p := e.propose(e.agent, newNote(t)); p.Status != StatusPendingReview {
		t.Fatalf("a token without auto_approve approved: %s", p.Status)
	}

	// Claimed, then the kill switch, a revoke, or the clock.
	e.agent = "agent_" + randomSuffix(t)
	id, _ := e.grant(autoApproveRequest(nil), nil)
	t.Setenv(ApprovalTokensEnabledEnv, "0")
	if p := e.propose(e.agent, newNote(t)); p.Status != StatusPendingReview {
		t.Fatalf("approved with the kill switch off: %s", p.Status)
	}
	t.Setenv(ApprovalTokensEnabledEnv, "1")
	if p := e.propose(e.agent, newNote(t)); p.Status != statusApprovedForTest {
		t.Fatalf("switched back on: %s", p.Status)
	}
	if _, err := execContext(context.Background(), e.store.db, `UPDATE @mutation_approval_tokens SET expires_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if p := e.propose(e.agent, newNote(t)); p.Status != StatusPendingReview {
		t.Fatalf("an expired token approved: %s", p.Status)
	}
	if _, err := execContext(context.Background(), e.store.db, `UPDATE @mutation_approval_tokens SET expires_at = now() + interval '1 hour' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/revoke", reviewer, map[string]any{"reason": "done"}); status != http.StatusOK {
		t.Fatalf("revoke: %d %v", status, body)
	}
	if p := e.propose(e.agent, newNote(t)); p.Status != StatusPendingReview {
		t.Fatalf("a revoked token approved: %s", p.Status)
	}
	if uses := e.uses(id); len(uses) != 1 {
		t.Fatalf("uses %+v", uses)
	}
}

func TestAutoApproveCoversAnEscalatedPayloadOnlyWhenZachConfirmsIt(t *testing.T) {
	e := newApprovalEnv(t)
	ask := autoApproveRequest(map[string]any{"high_risk_operations": []string{ContactsBatchMutationOperation}})
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), ask)
	if status != http.StatusCreated {
		t.Fatalf("ask: %d %v", status, body)
	}
	requested := body["token"].(map[string]any)["requested"].(map[string]any)
	if strings.Join(toStrings(requested["high_risk_operations"]), ",") != ContactsBatchMutationOperation ||
		strings.Join(toStrings(requested["escalatable_high_risk"]), ",") != ContactsBatchMutationOperation ||
		strings.Join(toStrings(requested["high_risk"]), ",") != ContactsBatchMutationOperation || requested["auto_approve"] != true {
		t.Fatalf("requested %v", requested)
	}
	id, secret := body["id"].(string), body["claim_secret"].(string)
	// Without the confirmation the escalation is not granted.
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"high_risk_operations": []string{ContactsBatchMutationOperation}}); status != http.StatusBadRequest {
		t.Fatalf("unconfirmed high_risk_operations: %d %v", status, body)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"high_risk_operations": []string{AppleNotesCreateNoteOperation}, "confirmed_high_risk": true}); status != http.StatusBadRequest {
		t.Fatalf("a non-escalatable high_risk_operations: %d %v", status, body)
	}
	status, body = e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"high_risk_operations": []string{ContactsBatchMutationOperation}, "confirmed_high_risk": true})
	if status != http.StatusOK {
		t.Fatalf("approve: %d %v", status, body)
	}
	granted := body["approval_token"].(map[string]any)["granted"].(map[string]any)
	if strings.Join(toStrings(granted["high_risk"]), ",") != ContactsBatchMutationOperation || granted["auto_approve"] != true {
		t.Fatalf("granted %v", granted)
	}
	if status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": secret}); status != http.StatusOK {
		t.Fatalf("claim: %d %v", status, body)
	}
	if p := e.propose(e.agent, deleteContact(t)); p.Status != statusApprovedForTest {
		t.Fatalf("a confirmed escalation: %s", p.Status)
	}

	// The same ask approved without confirming: the escalated payload waits.
	e.agent = "agent_" + randomSuffix(t)
	e.grant(ask, nil)
	if p := e.propose(e.agent, deleteContact(t)); p.Status != StatusPendingReview {
		t.Fatalf("an unconfirmed escalation: %s", p.Status)
	}
	if p := e.propose(e.agent, newNote(t)); p.Status != statusApprovedForTest {
		t.Fatalf("a note: %s", p.Status)
	}
}

func toStrings(v any) []string {
	var out []string
	for _, item := range v.([]any) {
		out = append(out, item.(string))
	}
	return out
}

func TestAutoApproveIsRefusedWhereItCannotBeSafe(t *testing.T) {
	e := newApprovalEnv(t)
	requestID := e.seed("p", "", archive)
	for name, c := range map[string]struct {
		who  caller
		body map[string]any
	}{
		"with exclude_self":   {e.agentCaller(), autoApproveRequest(map[string]any{"exclude_self": true})},
		"on scope request":    {e.agentCaller(), autoApproveRequest(map[string]any{"scope": "request", "request_id": requestID, "operations": nil})},
		"asked by the master": {caller{scope: auth.ScopeRoot}, autoApproveRequest(nil)},
		"high risk not asked": {e.agentCaller(), autoApproveRequest(map[string]any{"high_risk_operations": []string{GmailSendEmailOperation}})},
		"high risk standard":  {e.agentCaller(), autoApproveRequest(map[string]any{"high_risk_operations": []string{AppleNotesCreateNoteOperation}})},
		"high risk providers": {e.agentCaller(), autoApproveRequest(map[string]any{"scope": "providers", "providers": []string{"google_people"}, "operations": nil, "high_risk_operations": []string{ContactsBatchMutationOperation}})},
	} {
		if status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, c.who, c.body); status != http.StatusBadRequest {
			t.Errorf("%s: %d %v", name, status, body)
		}
	}
	// Zach cannot narrow an auto_approve ask into either.
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), autoApproveRequest(map[string]any{"actions": []string{ApprovalActionAutoApprove, ApprovalActionApprove}}))
	if status != http.StatusCreated {
		t.Fatalf("ask: %d %v", status, body)
	}
	id := body["id"].(string)
	for name, narrowing := range map[string]map[string]any{
		"adding exclude_self":    {"exclude_self": true},
		"narrowing to a request": {"scope": "request", "request_id": requestID},
	} {
		if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, narrowing); status != http.StatusBadRequest {
			t.Errorf("%s: %d %v", name, status, body)
		}
	}
	// Dropping auto_approve makes either fine.
	if status, body := e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{"exclude_self": true, "actions": []string{ApprovalActionApprove}}); status != http.StatusOK {
		t.Fatalf("approve without auto_approve: %d %v", status, body)
	}
	// The token surface has no auto_approve action of its own.
	_, raw := e.grant(autoApproveRequest(map[string]any{"actions": []string{ApprovalActionAutoApprove, ApprovalActionApprove}}), nil)
	if status, _ := e.call(http.MethodPost, ApprovalTokenPath+"/requests/"+requestID+"/auto_approve", caller{raw: raw}, nil); status != http.StatusBadRequest {
		t.Fatalf("auto_approve on the token surface: %d", status)
	}
}

func TestAutoApproveConcurrentProposalsRespectMaxApprovals(t *testing.T) {
	e := newApprovalEnv(t)
	id, _ := e.grant(autoApproveRequest(map[string]any{"max_approvals": 1}), nil)
	const n = 6
	statuses := make(chan string, n)
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			statuses <- e.propose(e.agent, newNote(t)).Status
		}()
	}
	wg.Wait()
	close(statuses)
	counts := map[string]int{}
	for s := range statuses {
		counts[s]++
	}
	if counts[statusApprovedForTest] != 1 || counts[StatusPendingReview] != n-1 {
		t.Fatalf("auto-approve race: %v", counts)
	}
	// One approval; every other proposal is on the record as refused.
	if token := e.token(id); token.ApprovalsUsed != 1 || token.MutationsUsed != 1 || len(e.uses(id)) != n {
		t.Fatalf("approvals %d mutations %d uses %d", token.ApprovalsUsed, token.MutationsUsed, len(e.uses(id)))
	}
}

const statusApprovedForTest = "approved"
