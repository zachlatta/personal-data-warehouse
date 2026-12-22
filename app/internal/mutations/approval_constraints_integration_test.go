package mutations

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

const (
	allowedPhone = "+15555550123"
	otherPhone   = "+15555550199"
)

func text(to string) map[string]any {
	return map[string]any{"type": AndroidMessagesSendMessageOperation, "account": "zach@example.test", "recipient": to, "text": "See you at noon"}
}

func groupText(to ...any) map[string]any {
	return map[string]any{"type": AndroidMessagesSendMessageOperation, "account": "zach@example.test", "recipients": to, "text": "See you at noon"}
}

// textRequest is an ask to send texts to one number.
func textRequest(action string, extra map[string]any) map[string]any {
	out := map[string]any{
		"scope": "operations", "operations": []string{AndroidMessagesSendMessageOperation}, "actions": []string{action}, "ttl": "1h", "reason": "text one person",
		"constraints": map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{"(555) 555-0123"}}},
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

var confirmTexts = map[string]any{"operations": []string{AndroidMessagesSendMessageOperation}, "confirmed_high_risk": true}

func TestAutoApproveObeysTargetConstraints(t *testing.T) {
	e := newApprovalEnv(t)
	id, _ := e.grant(textRequest(ApprovalActionAutoApprove, map[string]any{"max_approvals": 5}), confirmTexts)

	in := e.propose(e.agent, text("555-555-0123"))
	if in.Status != statusApprovedForTest || in.AutoApproveRefusals != nil {
		t.Fatalf("the allowed recipient: %+v", in)
	}
	before := e.token(id)
	for name, c := range map[string]struct {
		mutations []map[string]any
		target    string
	}{
		"another recipient":             {[]map[string]any{text(otherPhone)}, otherPhone},
		"a group with an outsider":      {[]map[string]any{groupText(allowedPhone, otherPhone)}, otherPhone},
		"a batch with one out-of-scope": {[]map[string]any{text(allowedPhone), text(otherPhone)}, otherPhone},
	} {
		out := e.propose(e.agent, c.mutations...)
		if out.Status != StatusPendingReview {
			t.Fatalf("%s: %s", name, out.Status)
		}
		if status, approvedBy := e.requestStatus(out.RequestID); status != StatusPendingReview || approvedBy != "" {
			t.Fatalf("%s: request %s approved by %q", name, status, approvedBy)
		}
		if len(out.AutoApproveRefusals) != 1 || out.AutoApproveRefusals[0].ApprovalTokenID != id {
			t.Fatalf("%s: the proposer was not told why: %+v", name, out.AutoApproveRefusals)
		}
		reason := strings.Join(out.AutoApproveRefusals[0].Reasons, "; ")
		if !strings.Contains(reason, AndroidMessagesSendMessageOperation+" recipient "+c.target+" is not one this grant allows") {
			t.Fatalf("%s: reason %q", name, reason)
		}
		recorded := false
		for _, use := range e.uses(id) {
			if use.RequestID == out.RequestID {
				recorded = true
				if use.Allowed || use.Action != ApprovalActionAutoApprove || use.RefusalReason != reason || use.MutationCount != 0 {
					t.Fatalf("%s: use %+v", name, use)
				}
			}
		}
		if !recorded {
			t.Fatalf("%s: no refused use recorded", name)
		}
	}
	if after := e.token(id); after.ApprovalsUsed != before.ApprovalsUsed || after.MutationsUsed != before.MutationsUsed || after.UseCount != before.UseCount {
		t.Fatalf("refusals spent budget: %+v", after)
	}

	// With a second token that does reach it, the miss of the first is not a
	// refusal of anything.
	second, _ := e.grant(textRequest(ApprovalActionAutoApprove, map[string]any{"constraints": nil}), confirmTexts)
	uses := len(e.uses(id))
	if p := e.propose(e.agent, text(otherPhone)); p.Status != statusApprovedForTest || p.AutoApproveRefusals != nil || len(e.uses(id)) != uses || len(e.uses(second)) != 1 {
		t.Fatalf("an unconstrained second token: %+v", p)
	}
}

func TestApproveObeysTargetConstraints(t *testing.T) {
	e := newApprovalEnv(t)
	id, raw := e.grant(textRequest(ApprovalActionApprove, map[string]any{"actions": []string{ApprovalActionApprove, ApprovalActionTrim}, "max_mutations": 5}), confirmTexts)
	to := func(payload map[string]any) seedMutation {
		return seedMutation{op: AndroidMessagesSendMessageOperation, provider: AndroidMessagesProvider, payload: payload}
	}
	one := func(phone string) seedMutation { return to(map[string]any{"recipient": phone, "text": "hi"}) }

	in := e.seed("someone", "", one(allowedPhone))
	mixed := e.seed("someone", "", one(allowedPhone), one(otherPhone))
	group := e.seed("someone", "", to(map[string]any{"recipients": []any{allowedPhone, otherPhone}, "text": "hi"}))
	missing := e.seed("someone", "", to(map[string]any{"text": "hi"}))

	for _, requestID := range []string{mixed, group, missing} {
		// The caller learns only that it is out of scope; the audit log why.
		status, body := e.approveWith(raw, requestID, nil)
		if status != http.StatusForbidden || body["error"] != approvalTokenOutOfScopeMessage || strings.Contains(fmt.Sprint(body), otherPhone) {
			t.Fatalf("%s: %d %v", requestID, status, body)
		}
		if got, _ := e.requestStatus(requestID); got != StatusPendingReview {
			t.Fatalf("%s: %s", requestID, got)
		}
		if use := e.uses(id)[0]; use.Allowed || use.RequestID != requestID || !strings.Contains(use.RefusalReason, "recipient") {
			t.Fatalf("%s: use %+v", requestID, use)
		}
		if status, _ := e.call(http.MethodGet, ApprovalTokenPath+"/requests/"+requestID, caller{raw: raw}, nil); status != http.StatusForbidden {
			t.Fatalf("reading %s: %d", requestID, status)
		}
	}
	if token := e.token(id); token.UseCount != 0 || token.MutationsUsed != 0 {
		t.Fatalf("refusals spent budget: %+v", token)
	}
	if status, body := e.approveWith(raw, in, nil); status != http.StatusOK {
		t.Fatalf("in scope: %d %v", status, body)
	}
	if status, approvedBy := e.requestStatus(in); status != statusApprovedForTest || approvedBy != ApprovalTokenActorPrefix+id {
		t.Fatalf("in scope: %s by %s", status, approvedBy)
	}

	// Trimmed by a reviewer the batch comes into scope, and the token cannot
	// put the outsider back.
	outsider := mixed + "_mb"
	if _, err := e.store.RemoveMutation(context.Background(), mixed, outsider, "reviewer"); err != nil {
		t.Fatal(err)
	}
	if status, _ := e.call(http.MethodPost, ApprovalTokenPath+"/requests/"+mixed+"/mutations/"+outsider+"/restore", caller{raw: raw}, nil); status != http.StatusForbidden {
		t.Fatalf("restoring the outsider: %d", status)
	}
	if status, body := e.approveWith(raw, mixed, nil); status != http.StatusOK {
		t.Fatalf("after the trim: %d %v", status, body)
	}
}

func TestConstraintsOverTheAPI(t *testing.T) {
	e := newApprovalEnv(t)
	bad := func(constraints any) {
		t.Helper()
		status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath, e.agentCaller(), textRequest(ApprovalActionApprove, map[string]any{"constraints": constraints}))
		if status != http.StatusBadRequest {
			t.Fatalf("ask with constraints %v: %d %v", constraints, status, body)
		}
	}
	bad(map[string]any{})
	bad(map[string]any{"unknown.op": map[string]any{"recipient": []string{allowedPhone}}})
	bad(map[string]any{GmailSendEmailOperation: map[string]any{"recipient": []string{"user@example.com"}}})
	bad(map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{}}})
	bad(map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": allowedPhone}})
	bad(map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"chat": []string{"x"}}})

	id, claim := e.ask(textRequest(ApprovalActionApprove, nil))
	approve := func(constraints map[string]any) (int, map[string]any) {
		body := map[string]any{"constraints": constraints}
		for k, v := range confirmTexts {
			body[k] = v
		}
		return e.call(http.MethodPost, ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, body)
	}
	wider := map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{allowedPhone, otherPhone}}}
	for _, constraints := range []map[string]any{{}, wider, {"unknown.op": map[string]any{"recipient": []string{"x"}}}} {
		if status, body := approve(constraints); status != http.StatusBadRequest {
			t.Fatalf("approving with %v: %d %v", constraints, status, body)
		}
	}

	seedCleanContactPointsFixture(t, e.store, time.Now().UnixNano())
	status, detail := e.call(http.MethodGet, ApprovalTokensAdminPath+"/"+id, reviewer, nil)
	requested := detail["approval_token"].(map[string]any)["requested"].(map[string]any)
	line := requested["target_lines"].([]any)[0].(map[string]any)
	if status != http.StatusOK || line["text"] != "Send texts, only to +1 555 555 0123" || line["kind"] != "only" {
		t.Fatalf("detail: %d %v", status, requested)
	}
	if spec := requested["spec"].(map[string]any); spec["scope"] != "operations" {
		t.Fatalf("the storage mark reached the API: %v", spec)
	}
	if names := detail["target_names"].(map[string]any); len(names) != 0 {
		t.Fatalf("names without a contact card: %v", names)
	}

	// The stored specs carry the mark; the scope columns stay plain.
	if status, body := approve(nil); status != http.StatusOK {
		t.Fatalf("approve as asked: %d %v", status, body)
	}
	var askedScope, grantedScope, askedStored, grantedStored string
	if err := queryRowContext(context.Background(), e.store.db, `
		SELECT requested_scope, granted_scope, requested_spec_json->>'scope', granted_spec_json->>'scope'
		FROM @mutation_approval_tokens WHERE id = $1`, id).Scan(&askedScope, &grantedScope, &askedStored, &grantedStored); err != nil {
		t.Fatal(err)
	}
	if askedScope != "operations" || grantedScope != "operations" || askedStored != "constrained:operations" || grantedStored != "constrained:operations" {
		t.Fatalf("stored scopes %q %q %q %q", askedScope, grantedScope, askedStored, grantedStored)
	}
	if got := e.token(id).GrantedSpec.Constraints[AndroidMessagesSendMessageOperation]["recipient"]; len(got) != 1 || got[0] != allowedPhone {
		t.Fatalf("granted constraints %v", got)
	}

	// A stored constraint this build does not know voids the active token.
	status, body := e.call(http.MethodPost, ApprovalTokenRequestsPath+"/"+id+"/claim", e.agentCaller(), map[string]any{"claim_secret": claim})
	if status != http.StatusOK {
		t.Fatalf("claim: %d %v", status, body)
	}
	raw := body["token"].(string)
	if _, err := execContext(context.Background(), e.store.db, `
		UPDATE @mutation_approval_tokens SET granted_spec_json = jsonb_set(granted_spec_json, '{constraints}', '{"android_messages.send_message":{"later":["x"]}}') WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	requestID := e.seed("someone", "", seedMutation{op: AndroidMessagesSendMessageOperation, provider: AndroidMessagesProvider, payload: map[string]any{"recipient": allowedPhone}})
	if status, _ := e.approveWith(raw, requestID, nil); status != http.StatusForbidden {
		t.Fatalf("a stored constraint this build does not know: %d", status)
	}
}

func TestTargetNamesComeFromContactCards(t *testing.T) {
	e := newApprovalEnv(t)
	points := seedCleanContactPointsFixture(t, e.store, time.Now().UnixNano())
	if _, err := e.store.db.ExecContext(context.Background(), fmt.Sprintf(`
		INSERT INTO %s (point_type, normalized_value, display_name) VALUES
			('phone', $1, 'Ada Example'), ('phone', $1, 'Ada Example'), ('email', 'user@example.com', 'User Example')`, points), warehouse.ContactPhoneKey(allowedPhone)); err != nil {
		t.Fatal(err)
	}
	names := e.store.ApprovalTargetNames(context.Background(), ApprovalTokenSpec{Constraints: ApprovalConstraints{
		AndroidMessagesSendMessageOperation: {"recipient": {allowedPhone, otherPhone}},
		GmailSendEmailOperation:             {"recipient": {"user@example.com"}},
		SlackSendMessageOperation:           {"user": {"U0123456789"}},
	}})
	if len(names) != 2 || len(names[allowedPhone]) != 1 || names[allowedPhone][0] != "Ada Example" || names["user@example.com"][0] != "User Example" {
		t.Fatalf("names %v", names)
	}
}

// What a token approved is what runs: while a request waits, an edit (another
// variant, a bcc) is judged when the token decides, and once approved nothing
// can change the payload.
func TestAnEditedPayloadIsNeverRunOnATokensApproval(t *testing.T) {
	e := newApprovalEnv(t)
	ctx := context.Background()
	user, outsider := "user@example.com", "out@example.com"
	_, raw := e.grant(baseRequest(map[string]any{
		"operations":  []string{GmailSendEmailOperation},
		"constraints": map[string]any{GmailSendEmailOperation: map[string]any{"recipient": []string{user}}},
	}), map[string]any{"operations": []string{GmailSendEmailOperation}, "confirmed_high_risk": true})
	message := func(bcc ...any) map[string]any {
		return map[string]any{"from": "zach@example.test", "to": []any{user}, "cc": []any{}, "bcc": bcc, "subject": "Hi", "body_text": "Hello"}
	}
	seed := func() string {
		return e.seed("someone", "", seedMutation{op: GmailSendEmailOperation, provider: "gmail", payload: map[string]any{"delivery_mode": "send", "message": message()}})
	}
	edit := func(requestID string, bcc ...any) error {
		_, err := e.store.UpdateGmailEmailMutation(ctx, requestID, requestID+"_ma", UpdateGmailEmailMutationInput{DeliveryMode: "send", Message: message(bcc...)}, "reviewer")
		return err
	}

	edited := seed()
	if err := edit(edited, outsider); err != nil {
		t.Fatalf("editing a pending request: %v", err)
	}
	if status, _ := e.approveWith(raw, edited, nil); status != http.StatusForbidden {
		t.Fatalf("a bcc added in review was approved: %d", status)
	}

	approved := seed()
	if status, body := e.approveWith(raw, approved, nil); status != http.StatusOK {
		t.Fatalf("approve: %d %v", status, body)
	}
	if err := edit(approved, outsider); err == nil {
		t.Fatal("an approved email was edited")
	}
	var payload string
	if err := queryRowContext(ctx, e.store.db, `SELECT payload_json::text FROM @upstream_mutations WHERE request_id = $1`, approved).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(payload, outsider) {
		t.Fatalf("the approved payload changed: %s", payload)
	}

	textID := e.seed("someone", "", seedMutation{op: AndroidMessagesSendMessageOperation, provider: AndroidMessagesProvider, payload: map[string]any{"recipient": allowedPhone, "text": "hi"}})
	_, raw = e.grant(textRequest(ApprovalActionApprove, nil), confirmTexts)
	if status, body := e.approveWith(raw, textID, nil); status != http.StatusOK {
		t.Fatalf("approve a text: %d %v", status, body)
	}
	if _, err := e.store.UpdateTextMessageMutation(ctx, textID, textID+"_ma", UpdateTextMessageMutationInput{Text: "changed"}, "reviewer"); err == nil {
		t.Fatal("an approved text was edited")
	}
}
