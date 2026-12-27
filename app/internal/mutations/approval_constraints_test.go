package mutations

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// limit is the constraint of one operation's one dimension.
func limit(op, dimension string, values ...string) ApprovalConstraints {
	return ApprovalConstraints{op: {dimension: values}}
}

func email(to, cc, bcc []any, variants ...map[string]any) map[string]any {
	out := map[string]any{"delivery_mode": "send", "message": map[string]any{"to": to, "cc": cc, "bcc": bcc, "subject": "Hi"}}
	if len(variants) > 0 {
		items := []any{}
		for _, message := range variants {
			items = append(items, map[string]any{"id": "v", "title": "V", "message": message})
		}
		out["variants"] = items
		out["selected_variant_id"] = "v"
	}
	return out
}

func TestConstraintsAllowOnlyListedTargets(t *testing.T) {
	t.Parallel()
	const phone, other = "+15555550123", "+15555550199"
	texts := AndroidMessagesSendMessageOperation
	mail := GmailSendEmailOperation
	slack := SlackSendMessageOperation
	share := GoogleDriveAddPermissionOperation
	guests := func(emails ...any) []any {
		out := []any{}
		for _, e := range emails {
			out = append(out, map[string]any{"email": e, "responseStatus": "needsAction"})
		}
		return out
	}
	grantee := func(kind, address, domain any) map[string]any {
		return map[string]any{"file_id": "file-1", "permission_type": kind, "email_address": address, "domain": domain, "role": "reader"}
	}
	list := func(values ...any) []any { return values }
	user := "user@example.com"
	for _, c := range []struct {
		name    string
		limits  ApprovalConstraints
		op      string
		payload map[string]any
		refusal string // "" is allowed
	}{
		// Texts.
		{"text to the number", limit(texts, "recipient", phone), texts, map[string]any{"recipient": phone, "text": "hi"}, ""},
		{"text, formatted number", limit(texts, "recipient", "(555) 555-0123"), texts, map[string]any{"recipient": "555.555.0123"}, ""},
		{"text to another number", limit(texts, "recipient", phone), texts, map[string]any{"recipient": other}, "recipient " + other + " is not one"},
		{"group of listed numbers", limit(texts, "recipient", phone, other), texts, map[string]any{"recipients": list(phone, other)}, ""},
		{"group with an outsider", limit(texts, "recipient", phone), texts, map[string]any{"recipients": list(phone, other)}, "recipient " + other + " is not one"},
		{"both recipient and recipients", limit(texts, "recipient", phone), texts, map[string]any{"recipient": phone, "recipients": list(phone)}, "both recipient and recipients"},
		{"no recipient", limit(texts, "recipient", phone), texts, map[string]any{"text": "hi"}, "no recipient"},
		{"an existing chat, not a person", limit(texts, "recipient", phone), texts, map[string]any{"chat_id": "chat1"}, "no recipient"},
		{"empty group", limit(texts, "recipient", phone), texts, map[string]any{"recipients": list()}, "names none"},
		{"group that is not a list", limit(texts, "recipient", phone), texts, map[string]any{"recipients": phone}, "not a list"},
		{"group with a number", limit(texts, "recipient", phone), texts, map[string]any{"recipients": list(phone, 5)}, "not text"},
		{"malformed number", limit(texts, "recipient", phone), texts, map[string]any{"recipient": "5550123"}, "malformed"},
		{"recipient that is not text", limit(texts, "recipient", phone), texts, map[string]any{"recipient": list(phone)}, "no recipient"},
		{"iMessage handle, any case", limit(AppleMessagesSendMessageOperation, "recipient", user), AppleMessagesSendMessageOperation, map[string]any{"recipient": "User@Example.com"}, ""},
		{"iMessage to another", limit(AppleMessagesSendMessageOperation, "recipient", user), AppleMessagesSendMessageOperation, map[string]any{"recipient": phone}, phone},
		{"iMessage chat", limit(AppleMessagesSendMessageOperation, "recipient", user), AppleMessagesSendMessageOperation, map[string]any{"chat_guid": "iMessage;+;chat1"}, "no recipient"},

		// Email.
		{"email", limit(mail, "recipient", user), mail, email(list(user), nil, nil), ""},
		{"email case and display name", limit(mail, "recipient", "Someone <USER@example.com>"), mail, email(list("Some One <User@Example.com>"), nil, nil), ""},
		{"display name is not the address", limit(mail, "recipient", user), mail, email(list("user@example.com <out@example.com>"), nil, nil), "malformed"},
		{"name of an allowed person on another address", limit(mail, "recipient", user), mail, email(list("User <out@example.com>"), nil, nil), "out@example.com is not one"},
		{"cc outsider", limit(mail, "recipient", user), mail, email(list(user), list("out@example.com"), nil), "out@example.com is not one"},
		{"bcc-only outsider", limit(mail, "recipient", user), mail, email(list(user), nil, list("out@example.com")), "out@example.com is not one"},
		{"variant-only outsider", limit(mail, "recipient", user), mail, email(list(user), nil, nil, map[string]any{"to": list(user)}, map[string]any{"to": list(user), "bcc": list("out@example.com")}), "out@example.com is not one"},
		{"every variant listed", limit(mail, "recipient", user), mail, email(list(user), nil, nil, map[string]any{"to": list(user)}), ""},
		{"two addresses in one entry", limit(mail, "recipient", user), mail, email(list("out@example.com, User <user@example.com>"), nil, nil), "malformed"},
		{"recipients as one string", limit(mail, "recipient", user), mail, map[string]any{"message": map[string]any{"to": user}}, "not a list"},
		{"no recipients", limit(mail, "recipient", user), mail, email(nil, nil, nil), "no recipient"},
		{"no message", limit(mail, "recipient", user), mail, map[string]any{}, "cannot be read"},
		{"variant without a message", limit(mail, "recipient", user), mail, map[string]any{"message": map[string]any{"to": list(user)}, "variants": list(map[string]any{"id": "v"})}, "variant 1 cannot be read"},
		{"unreadable variants", limit(mail, "recipient", user), mail, map[string]any{"message": map[string]any{"to": list(user)}, "variants": list("v")}, "not an object"},

		// Slack.
		{"slack channel", limit(slack, "conversation", "C0123456789"), slack, map[string]any{"conversation_id": "C0123456789", "user_id": ""}, ""},
		{"another slack channel", limit(slack, "conversation", "C0123456789"), slack, map[string]any{"conversation_id": "C0000000000", "user_id": ""}, "C0000000000 is not one"},
		{"slack user under a conversation limit", limit(slack, "conversation", "C0123456789"), slack, map[string]any{"conversation_id": "", "user_id": "U0123456789"}, "names user_id U0123456789"},
		{"slack user", limit(slack, "user", "U0123456789"), slack, map[string]any{"conversation_id": "", "user_id": "U0123456789"}, ""},
		{"slack DM channel under a user limit", limit(slack, "user", "U0123456789"), slack, map[string]any{"conversation_id": "D0123456789", "user_id": ""}, "names conversation_id D0123456789"},
		{"slack both", limit(slack, "user", "U0123456789"), slack, map[string]any{"conversation_id": "C0123456789", "user_id": "U0123456789"}, "names conversation_id"},
		{"slack neither", limit(slack, "user", "U0123456789"), slack, map[string]any{"conversation_id": "", "user_id": ""}, "no user_id"},
		{"slack malformed", limit(slack, "conversation", "C0123456789"), slack, map[string]any{"conversation_id": "#general"}, "malformed"},

		// Drive.
		{"share the file", limit(share, "file", "file-1"), share, grantee("anyone", nil, nil), ""},
		{"share another file", limit(share, "file", "file-2"), share, grantee("user", user, nil), "file file-1 is not one"},
		{"share without a file", limit(share, "file", "file-1"), share, map[string]any{"permission_type": "user", "email_address": user}, "no file_id"},
		{"share with the person", limit(share, "grantee", user), share, grantee("user", "USER@example.com", nil), ""},
		{"share with the group", limit(share, "grantee", user), share, grantee("group", user, ""), ""},
		{"share with another", limit(share, "grantee", user), share, grantee("user", "out@example.com", nil), "out@example.com is not one"},
		{"share with a domain", limit(share, "grantee", user), share, grantee("domain", user, "example.com"), `permission_type "domain"`},
		{"share with anyone", limit(share, "grantee", user), share, grantee("anyone", user, nil), `permission_type "anyone"`},
		{"share with a person and a domain", limit(share, "grantee", user), share, grantee("user", user, "example.com"), "also names domain"},
		{"share with nobody named", limit(share, "grantee", user), share, grantee("user", nil, nil), "no email_address"},
		{"both dimensions hold", ApprovalConstraints{share: {"file": {"file-1"}, "grantee": {user}}}, share, grantee("user", user, nil), ""},
		{"dimensions are ANDed", ApprovalConstraints{share: {"file": {"file-2"}, "grantee": {user}}}, share, grantee("user", user, nil), "file file-1 is not one"},

		// Calendar.
		{"invite the attendee", limit(CalendarCreateEventOperation, "attendee", user), CalendarCreateEventOperation, map[string]any{"send_updates": "all", "event": map[string]any{"attendees": guests("User@Example.com")}}, ""},
		{"invite an outsider too", limit(CalendarCreateEventOperation, "attendee", user), CalendarCreateEventOperation, map[string]any{"send_updates": "externalOnly", "event": map[string]any{"attendees": guests(user, "out@example.com")}}, "out@example.com is not one"},
		{"default send_updates emails", limit(CalendarCreateEventOperation, "attendee", user), CalendarCreateEventOperation, map[string]any{"event": map[string]any{"attendees": guests("out@example.com")}}, "out@example.com is not one"},
		{"nobody emailed", limit(CalendarCreateEventOperation, "attendee", user), CalendarCreateEventOperation, map[string]any{"send_updates": "none", "event": map[string]any{"attendees": guests("out@example.com")}}, ""},
		{"new event for himself", limit(CalendarCreateEventOperation, "attendee", user), CalendarCreateEventOperation, map[string]any{"send_updates": "all", "event": map[string]any{"summary": "Focus"}}, ""},
		{"attendee without an email", limit(CalendarCreateEventOperation, "attendee", user), CalendarCreateEventOperation, map[string]any{"event": map[string]any{"attendees": list(map[string]any{"displayName": "Someone"})}}, "no email"},
		{"attendees not a list", limit(CalendarCreateEventOperation, "attendee", user), CalendarCreateEventOperation, map[string]any{"event": map[string]any{"attendees": user}}, "not a list"},
		{"unknown send_updates", limit(CalendarCreateEventOperation, "attendee", user), CalendarCreateEventOperation, map[string]any{"send_updates": "some", "event": map[string]any{}}, "send_updates"},
		// The event may hold guests this list drops, and Google emails them.
		{"update dropping unseen guests", limit(CalendarUpdateEventOperation, "attendee", user), CalendarUpdateEventOperation, map[string]any{"send_updates": "all", "patch": map[string]any{"attendees": guests(user)}}, "already on the event"},
		{"update dropping unseen outside guests", limit(CalendarUpdateEventOperation, "attendee", user), CalendarUpdateEventOperation, map[string]any{"send_updates": "externalOnly", "expected_etag": "e", "patch": map[string]any{"attendees": guests(user)}}, "already on the event"},
		{"update with the default send_updates", limit(CalendarUpdateEventOperation, "attendee", user), CalendarUpdateEventOperation, map[string]any{"patch": map[string]any{"attendees": guests(user)}}, "already on the event"},
		{"update with an unreadable send_updates", limit(CalendarUpdateEventOperation, "attendee", user), CalendarUpdateEventOperation, map[string]any{"send_updates": 1.0, "patch": map[string]any{}}, "send_updates"},
		{"update emailing whoever is on it", limit(CalendarUpdateEventOperation, "attendee", user), CalendarUpdateEventOperation, map[string]any{"send_updates": "all", "patch": map[string]any{"summary": "Moved"}}, "already on the event"},
		{"quiet update", limit(CalendarUpdateEventOperation, "attendee", user), CalendarUpdateEventOperation, map[string]any{"send_updates": "none", "patch": map[string]any{"summary": "Moved"}}, ""},

		// Everything else.
		{"another operation is not limited", limit(texts, "recipient", phone), mail, email(list(user), nil, nil), ""},
		{"no constraints", nil, texts, map[string]any{}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			limits, err := normalizeApprovalConstraints(c.limits)
			if err != nil {
				t.Fatal(err)
			}
			for _, payload := range []map[string]any{c.payload, decoded(t, c.payload)} {
				got := constraintRefusal(limits, c.op, payload)
				if (c.refusal == "") != (got == "") || !strings.Contains(got, c.refusal) {
					t.Fatalf("refusal %q, want one with %q", got, c.refusal)
				}
				if got != "" && !strings.Contains(got, c.op) {
					t.Fatalf("refusal %q does not name the operation", got)
				}
			}
		})
	}
}

func TestConstraintsAreValidatedAgainstTheRegistry(t *testing.T) {
	t.Parallel()
	texts := AndroidMessagesSendMessageOperation
	many := make([]string, maxApprovalConstraintValues+1)
	for i := range many {
		many[i] = "+15555550123"
	}
	for name, c := range map[string]ApprovalConstraints{
		"empty object":           {},
		"unknown operation":      limit("carrier_pigeon.send", "recipient", "x"),
		"unconstrainable":        limit(GmailArchiveOperation, "recipient", "user@example.com"),
		"no dimension":           {texts: {}},
		"unknown dimension":      limit(texts, "chat", "x"),
		"empty list":             limit(texts, "recipient"),
		"invalid number":         limit(texts, "recipient", "someone"),
		"email for a text":       limit(texts, "recipient", "user@example.com"),
		"wildcard":               limit(GmailSendEmailOperation, "recipient", "*@example.com, user@example.com"),
		"bare domain":            limit(GmailSendEmailOperation, "recipient", "@example.com"),
		"blank value":            limit(texts, "recipient", "+15555550123", " "),
		"slack channel name":     limit(SlackSendMessageOperation, "conversation", "#general"),
		"slack alternatives":     {SlackSendMessageOperation: {"conversation": {"C0123456789"}, "user": {"U0123456789"}}},
		"more values than fit":   limit(texts, "recipient", many...),
		"one good and one wrong": {texts: {"recipient": {"+15555550123"}}, "unknown.op": {"recipient": {"x"}}},
	} {
		_, err := normalizeApprovalConstraints(c)
		var input *ApprovalTokenInputError
		if !errors.As(err, &input) || input.Status != http.StatusBadRequest {
			t.Errorf("%s: %v", name, err)
		}
		// Stored anyway (by a later or a broken build), it allows nothing,
		// not even an operation it does not mention.
		if constraintRefusal(c, GmailArchiveOperation, map[string]any{}) == "" {
			t.Errorf("%s: a constraint this code does not understand was ignored", name)
		}
	}
	got, err := normalizeApprovalConstraints(limit(texts, "recipient", "(555) 555-0199", "+1 555 555 0123", "5555550123"))
	if err != nil || !reflect.DeepEqual(got, limit(texts, "recipient", "+15555550123", "+15555550199")) {
		t.Fatalf("normalized %v %v", got, err)
	}
	spec := ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{GmailArchiveOperation}, Constraints: got}
	if _, err := validateApprovalSpec(spec); err == nil || !strings.Contains(err.Error(), "only name operations") {
		t.Fatalf("a constraint on an operation the spec does not name: %v", err)
	}
	if _, err := validateApprovalSpec(ApprovalTokenSpec{Scope: ApprovalScopeAllStandard, Constraints: got}); err == nil {
		t.Fatal("constraints on all_standard accepted")
	}
}

// The parity test: an explicit opt-in operation either declares its targets
// or is listed as deliberately having none, and a new one cannot skip both.
func TestEveryExplicitOptInOperationDeclaresItsTargetsOrWhyNot(t *testing.T) {
	t.Parallel()
	for op, tier := range delegationTiers {
		_, declared := constrainedOperations[op]
		why, waived := unconstrainedOptIn[op]
		if tier == DelegationExplicitOptIn && declared == waived {
			t.Errorf("%s: declared targets %v, listed as having none %v; want exactly one", op, declared, waived)
		}
		if tier != DelegationExplicitOptIn && waived {
			t.Errorf("%s is %s and needs no entry in unconstrainedOptIn", op, tier)
		}
		if waived && why == "" {
			t.Errorf("%s: say why it has no target", op)
		}
	}
	for op, declared := range constrainedOperations {
		if _, ok := delegationTiers[op]; !ok {
			t.Errorf("%s is not a classified operation", op)
		}
		if declared.Action == "" || !strings.Contains(declared.Any, "ANY") || len(declared.Dimensions) == 0 {
			t.Errorf("%s: incomplete entry %+v", op, declared)
		}
		if delegationEscalates(op) != (declared.None != "") {
			t.Errorf("%s: None belongs to an escalatable operation, and every one", op)
		}
		for _, d := range declared.Dimensions {
			if d.Name == "" || d.Label == "" || d.Only == "" || d.Format == "" || d.normalize == nil || d.targets == nil {
				t.Errorf("%s %s: incomplete dimension", op, d.Name)
				continue
			}
			value, err := d.normalize(d.Example)
			if err != nil {
				t.Errorf("%s %s: its own example is invalid: %v", op, d.Name, err)
			}
			if again, err := d.normalize(value); err != nil || again != value {
				t.Errorf("%s %s: normalizing twice gives %q, %v", op, d.Name, again, err)
			}
			if _, applies, err := d.targets(map[string]any{}); applies && err == nil {
				t.Errorf("%s %s: an empty payload is not refused", op, d.Name)
			}
		}
	}
}

func TestNarrowApprovalGrantKeepsEveryAskedConstraint(t *testing.T) {
	t.Parallel()
	const a, b, c = "+15555550123", "+15555550199", "+15555550177"
	texts, mail := AndroidMessagesSendMessageOperation, GmailSendEmailOperation
	mailLimit := map[string][]string{"recipient": {"user@example.com"}}
	ask := ApprovalTokenSpec{
		Scope: ApprovalScopeOperations, Operations: []string{texts, mail},
		Constraints: ApprovalConstraints{texts: {"recipient": {a, b}}, mail: mailLimit},
	}
	unlimited := ask
	unlimited.Constraints = nil
	narrow := func(spec ApprovalTokenSpec, in ApprovalTokenDecisionInput) (ApprovalConstraints, error) {
		in.ConfirmedHighRisk = true
		token := ApprovalToken{RequestedSpec: spec, RequestedActions: []string{ApprovalActionApprove}, RequestedTTL: time.Hour}
		g, _, _, _, err := narrowApprovalGrant(token, in, func(string) (requestTarget, error) {
			return requestTarget{Exists: true, Mutations: []targetMutation{{Operation: texts, Provider: AndroidMessagesProvider, Payload: map[string]any{"recipient": a}}}}, nil
		})
		return g.Constraints, err
	}
	in := func(c ApprovalConstraints, ops ...string) ApprovalTokenDecisionInput {
		return ApprovalTokenDecisionInput{ApprovalTokenSpecInput: ApprovalTokenSpecInput{Operations: ops, Constraints: c}}
	}
	request, requestID := ApprovalScopeRequest, "req_1"
	toRequest := in(nil, texts)
	toRequest.Scope, toRequest.RequestID = &request, &requestID
	both := in(ApprovalConstraints{texts: {"recipient": {a}}, mail: mailLimit}, texts, mail)
	for _, tc := range []struct {
		name string
		spec ApprovalTokenSpec
		in   ApprovalTokenDecisionInput
		want ApprovalConstraints
		err  string
	}{
		{"kept as asked", ask, in(nil, texts, mail), ask.Constraints, ""},
		{"a shorter list", ask, both, ApprovalConstraints{texts: {"recipient": {a}}, mail: mailLimit}, ""},
		{"another format of the same number", ask, in(ApprovalConstraints{texts: {"recipient": {"(555) 555-0123"}}}, texts), limit(texts, "recipient", a), ""},
		{"a wider list", ask, in(ApprovalConstraints{texts: {"recipient": {a, c}}, mail: mailLimit}, texts, mail), nil, "not widen"},
		{"a dropped operation limit", ask, in(limit(texts, "recipient", a), texts, mail), nil, "cannot drop"},
		{"all limits dropped", ask, in(ApprovalConstraints{}, texts, mail), nil, "names no operation"},
		{"an emptied list", ask, in(limit(texts, "recipient"), texts), nil, "no allowed value"},
		{"a dropped operation takes its limit along", ask, in(nil, texts), limit(texts, "recipient", a, b), ""},
		{"a limit on an operation left out", ask, in(ask.Constraints, texts), nil, "only name operations"},
		{"added to an unlimited ask", unlimited, in(limit(texts, "recipient", a), texts, mail), limit(texts, "recipient", a), ""},
		{"narrowed to one request keeps the limits", ask, toRequest, ask.Constraints, ""},
		{"an unlimited ask stays unlimited", unlimited, in(nil, texts, mail), nil, ""},
	} {
		got, err := narrow(tc.spec, tc.in)
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%s: error %v, want %q", tc.name, err, tc.err)
			}
			continue
		}
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: %v %v, want %v", tc.name, got, err, tc.want)
		}
	}
	// A limit added to one of two dimensions keeps the other's.
	share := GoogleDriveAddPermissionOperation
	drive := ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{share}, Constraints: limit(share, "file", "file-1")}
	if _, err := narrow(drive, in(limit(share, "grantee", "user@example.com"), share)); err == nil || !strings.Contains(err.Error(), "cannot drop") {
		t.Fatalf("swapping one dimension for another: %v", err)
	}
	if got, err := narrow(drive, in(ApprovalConstraints{share: {"file": {"file-1"}, "grantee": {"user@example.com"}}}, share)); err != nil || len(got[share]) != 2 {
		t.Fatalf("adding a dimension: %v %v", got, err)
	}
}

// Constraints only restrict: a matching target never stands in for the tier
// rules, the confirmation or the accounts.
func TestConstraintsNeverReplaceTheOtherRules(t *testing.T) {
	t.Parallel()
	texts := AndroidMessagesSendMessageOperation
	fact := mutationFact{ID: "m", Provider: AndroidMessagesProvider, Operation: texts, Account: "zach@example.test", Payload: map[string]any{"recipient": "+15555550123"}}
	token := ApprovalToken{ConfirmedHighRisk: true, GrantedSpec: ApprovalTokenSpec{
		Scope: ApprovalScopeOperations, Operations: []string{texts}, Accounts: []string{"zach@example.test"}, Constraints: limit(texts, "recipient", "+15555550123"),
	}}
	if why := grantMutationRefusal(token, fact); why != "" {
		t.Fatalf("in scope: %s", why)
	}
	unconfirmed := token
	unconfirmed.ConfirmedHighRisk = false
	otherAccount := token
	otherAccount.GrantedSpec.Accounts = []string{"other@example.test"}
	unnamed := token
	unnamed.GrantedSpec.Operations = []string{GmailArchiveOperation}
	unnamed.GrantedSpec.Constraints = nil
	for name, token := range map[string]ApprovalToken{"unconfirmed": unconfirmed, "another account": otherAccount, "operation not named": unnamed} {
		if grantMutationRefusal(token, fact) == "" {
			t.Errorf("%s: allowed", name)
		}
	}
}

func TestStoredSpecsRoundTripAndFailClosed(t *testing.T) {
	t.Parallel()
	texts := AndroidMessagesSendMessageOperation
	plain := ApprovalTokenSpec{Scope: ApprovalScopeOperations, Operations: []string{texts}, MaxMutations: 200}
	// Exactly the bytes stored before constraints existed.
	if raw := encodeApprovalSpec(plain); raw != `{"scope":"operations","operations":["`+texts+`"],"max_approvals":0,"max_mutations":200,"max_mutations_per_request":0}` {
		t.Fatalf("an unconstrained spec is stored differently: %s", raw)
	}
	if got := decodeApprovalSpec([]byte(encodeApprovalSpec(plain))); !reflect.DeepEqual(got, plain) {
		t.Fatalf("plain round trip %+v", got)
	}
	limited := plain
	limited.Constraints = limit(texts, "recipient", "+15555550123")
	raw := encodeApprovalSpec(limited)
	if got := decodeApprovalSpec([]byte(raw)); !reflect.DeepEqual(got, limited) {
		t.Fatalf("limited round trip %+v", got)
	}

	// What a build without constraints makes of the row: every scope check it
	// has compares the scope it does not know, so the grant reaches nothing
	// and the ask cannot be approved.
	var old ApprovalTokenSpec
	if err := json.Unmarshal([]byte(raw), &old); err != nil {
		t.Fatal(err)
	}
	old.Constraints = nil
	token := ApprovalToken{ID: "t", Status: ApprovalTokenActive, ExpiresAt: time.Now().Add(time.Hour), ConfirmedHighRisk: true, GrantedActions: []string{ApprovalActionApprove}, GrantedSpec: old}
	facts := requestFacts{ID: "r", Mutations: []mutationFact{{ID: "m", Provider: AndroidMessagesProvider, Operation: texts, Status: "pending_review", Payload: map[string]any{"recipient": "+15555550123"}}}}
	if len(approvalTokenRefusals(token, facts, ApprovalActionApprove, "", time.Now())) == 0 {
		t.Fatal("a build without constraints would treat the grant as unlimited")
	}
	if specReaches(old, GmailArchiveOperation, "gmail") {
		t.Fatal("a build without constraints reaches a standard operation")
	}
	if _, err := validateApprovalSpec(old); err == nil {
		t.Fatal("a build without constraints could approve the ask as unlimited")
	}

	for name, stored := range map[string]string{
		"marked without constraints":   `{"scope":"constrained:operations","operations":["` + texts + `"]}`,
		"constraints without the mark": strings.Replace(raw, constrainedScopePrefix, "", 1),
		"constraints of another type":  `{"scope":"operations","operations":["` + texts + `"],"constraints":"all"}`,
		"a limit from a later build":   strings.Replace(raw, `"constraints"`, `"later_limit":{"x":1},"constraints"`, 1),
		"not JSON":                     `{`,
	} {
		if got := decodeApprovalSpec([]byte(stored)); got.Scope != "" || got.Operations != nil {
			t.Errorf("%s: decoded to %+v, want the zero spec", name, got)
		}
	}
	unknown := strings.Replace(raw, `"recipient"`, `"later_dimension"`, 1)
	token.GrantedSpec = decodeApprovalSpec([]byte(unknown))
	if reasons := approvalTokenRefusals(token, facts, ApprovalActionApprove, "", time.Now()); len(reasons) == 0 || !strings.Contains(reasons[0], "does not understand") {
		t.Fatalf("an unknown stored dimension: %v", reasons)
	}
}

// targetLinesFixture is shared with the web and phone form tests, which
// compose the same lines while Zach edits.
type targetLinesFixture struct {
	DelegationTiers []DelegationCatalogEntry `json:"delegation_tiers"`
	Cases           []struct {
		Name  string               `json:"name"`
		Spec  ApprovalTokenSpec    `json:"spec"`
		Lines []ApprovalTargetLine `json:"lines"`
	} `json:"cases"`
}

func TestTargetLinesMatchTheSharedFixture(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("testdata/target_lines.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture targetLinesFixture
	if err := decodeStrictBytes(string(data), &fixture); err != nil {
		t.Fatal(err)
	}
	var want []DelegationCatalogEntry
	for _, entry := range DelegationCatalog() {
		if entry.Targets != nil || entry.Operation == GmailArchiveOperation || entry.Operation == GmailDeleteLabelOperation {
			want = append(want, entry)
		}
	}
	if !reflect.DeepEqual(fixture.DelegationTiers, want) {
		encoded, _ := json.MarshalIndent(want, "  ", "  ")
		t.Fatalf("delegation_tiers in testdata/target_lines.json is stale; it should be:\n%s", encoded)
	}
	for _, c := range fixture.Cases {
		if got := ApprovalTargetLines(c.Spec); !slices.Equal(got, c.Lines) {
			encoded, _ := json.Marshal(got)
			t.Errorf("%s: lines %s", c.Name, encoded)
		}
	}
}

func TestThermostatTemperatureRangeConstraints(t *testing.T) {
	t.Parallel()
	op := ResideoSetThermostatOperation
	for _, c := range []struct {
		name    string
		limits  ApprovalConstraints
		payload map[string]any
		refusal string
	}{
		{"heat inside range", limit(op, "temperature", "55-72"), map[string]any{"device_id": "DEV1", "heat_setpoint": 68.0, "hold": "permanent"}, ""},
		{"heat at lower bound", limit(op, "temperature", "55-72"), map[string]any{"device_id": "DEV1", "heat_setpoint": 55.0, "hold": "permanent"}, ""},
		{"heat at upper bound", limit(op, "temperature", "55-72"), map[string]any{"device_id": "DEV1", "heat_setpoint": 72.0, "hold": "permanent"}, ""},
		{"heat below range", limit(op, "temperature", "55-72"), map[string]any{"device_id": "DEV1", "heat_setpoint": 54.5, "hold": "permanent"}, "heat_setpoint 54.5°F is outside 55-72°F"},
		{"heat above range", limit(op, "temperature", "55-72"), map[string]any{"device_id": "DEV1", "heat_setpoint": 73.0, "hold": "permanent"}, "heat_setpoint 73°F is outside 55-72°F"},
		{"cool outside range", limit(op, "temperature", "55-72"), map[string]any{"device_id": "DEV1", "cool_setpoint": 78.0, "hold": "permanent"}, "cool_setpoint 78°F is outside 55-72°F"},
		{"both heat and cool inside", limit(op, "temperature", "55-75"), map[string]any{"device_id": "DEV1", "heat_setpoint": 60.0, "cool_setpoint": 72.0, "hold": "permanent"}, ""},
		{"heat ok cool above", limit(op, "temperature", "55-72"), map[string]any{"device_id": "DEV1", "heat_setpoint": 60.0, "cool_setpoint": 75.0, "hold": "permanent"}, "cool_setpoint 75°F is outside 55-72°F"},
		{"missing setpoints", limit(op, "temperature", "55-72"), map[string]any{"device_id": "DEV1", "hold": "permanent"}, "no readable temperature setpoint"},
		{"device matches", limit(op, "device", "DEV1"), map[string]any{"device_id": "DEV1", "heat_setpoint": 65.0, "hold": "permanent"}, ""},
		{"device mismatch", limit(op, "device", "DEV1"), map[string]any{"device_id": "DEV2", "heat_setpoint": 65.0, "hold": "permanent"}, "DEV2 is not one"},
		{"degree suffix normalized", limit(op, "temperature", "55..72°F"), map[string]any{"device_id": "DEV1", "heat_setpoint": 65.0, "hold": "permanent"}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := constraintRefusal(c.limits, op, c.payload)
			if c.refusal == "" && got != "" {
				t.Fatalf("unexpected refusal: %s", got)
			}
			if c.refusal != "" && !strings.Contains(got, c.refusal) {
				t.Fatalf("refusal = %q, want %q", got, c.refusal)
			}
		})
	}
	// Narrowing a temperature range: tighter succeeds, wider or dropped fails.
	asked, err := normalizeApprovalConstraints(limit(op, "temperature", "55-75"))
	if err != nil {
		t.Fatalf("normalize asked: %v", err)
	}
	keepAll := func(string) bool { return true }
	if narrowed, err := narrowConstraints(asked, limit(op, "temperature", "60-72"), keepAll); err != nil || narrowed[op]["temperature"][0] != "60-72" {
		t.Fatalf("narrowed = %v err = %v", narrowed, err)
	}
	for name, wider := range map[string]ApprovalConstraints{
		"lower min":  limit(op, "temperature", "50-75"),
		"higher max": limit(op, "temperature", "55-80"),
		"dropped":    limit(op, "device", "DEV1"),
	} {
		if _, err := narrowConstraints(asked, wider, keepAll); err == nil {
			t.Errorf("%s: widening or dropping a temperature range should fail", name)
		}
	}
	// Multiple ranges or inverted range rejected.
	for _, bad := range []ApprovalConstraints{
		limit(op, "temperature", "55-72", "60-70"),
		limit(op, "temperature", "72-55"),
		limit(op, "temperature", "30-72"),
		limit(op, "temperature", "55-100"),
		limit(op, "temperature", "warm"),
	} {
		if _, err := normalizeApprovalConstraints(bad); err == nil {
			t.Errorf("bad range %v should fail", bad)
		}
	}
}
