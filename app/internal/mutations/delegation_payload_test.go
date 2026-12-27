package mutations

import (
	"encoding/json"
	"strings"
	"testing"
)

// decoded round-trips a payload through JSON, the shape a stored payload
// has when a token judges it.
func decoded(t *testing.T, payload map[string]any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return decodeJSONMap(raw)
}

func TestDelegationTierForMutationEscalatesExternalAndDestructivePayloads(t *testing.T) {
	t.Parallel()
	attendees := []any{map[string]any{"email": "alice@example.com"}}
	for _, c := range []struct {
		name    string
		op      string
		payload map[string]any
		want    DelegationTier
		reason  string
	}{
		{"folder alone", GoogleDriveCreateFolderOperation, map[string]any{"name": "Plans"}, DelegationStandard, ""},
		{"folder with empty permissions", GoogleDriveCreateFolderOperation, map[string]any{"name": "Plans", "initial_permissions": []any{}}, DelegationStandard, ""},
		{"folder shared at creation", GoogleDriveCreateFolderOperation, map[string]any{"name": "Plans", "initial_permissions": []any{map[string]any{"permission_type": "user", "email_address": "bob@example.com", "role": "reader"}}}, DelegationExplicitOptIn, "initial_permissions shares the folder"},
		{"event without attendees", CalendarCreateEventOperation, map[string]any{"send_updates": "all", "event": map[string]any{"summary": "Focus"}}, DelegationStandard, ""},
		{"event with attendees, default send_updates", CalendarCreateEventOperation, map[string]any{"event": map[string]any{"attendees": attendees}}, DelegationExplicitOptIn, "emails the attendees"},
		{"event with attendees, send_updates all", CalendarCreateEventOperation, map[string]any{"send_updates": "all", "event": map[string]any{"attendees": attendees}}, DelegationExplicitOptIn, "emails the attendees"},
		{"event with attendees, externalOnly", CalendarCreateEventOperation, map[string]any{"send_updates": "externalOnly", "event": map[string]any{"attendees": attendees}}, DelegationExplicitOptIn, "emails the attendees"},
		{"event with attendees, send_updates none", CalendarCreateEventOperation, map[string]any{"send_updates": "none", "event": map[string]any{"attendees": attendees}}, DelegationStandard, ""},
		{"update adding attendees", CalendarUpdateEventOperation, map[string]any{"send_updates": "all", "patch": map[string]any{"attendees": attendees}}, DelegationExplicitOptIn, "emails the attendees"},
		{"update adding attendees quietly", CalendarUpdateEventOperation, map[string]any{"send_updates": "none", "patch": map[string]any{"attendees": attendees}}, DelegationStandard, ""},
		{"filter that stars", GmailCreateFilterOperation, map[string]any{"action": map[string]any{"star": true}}, DelegationStandard, ""},
		{"filter that trashes", GmailCreateFilterOperation, map[string]any{"action": map[string]any{"trash": true}}, DelegationExplicitOptIn, "action.trash"},
		{"replaced filter that trashes", GmailReplaceFilterOperation, map[string]any{"filter_id": "f1", "action": map[string]any{"trash": true}}, DelegationExplicitOptIn, "action.trash"},
		{"filter labelling spam", GmailCreateFilterOperation, map[string]any{"action": map[string]any{"add_labels": []any{"spam"}}}, DelegationExplicitOptIn, "SPAM"},
		{"labels with TRASH", GmailModifyThreadLabelsOperation, map[string]any{"add_labels": []any{"Receipts", "TRASH"}}, DelegationExplicitOptIn, "TRASH"},
		{"labels with Spam created", GmailModifyThreadLabelsOperation, map[string]any{"create_and_add_labels": []any{"Spam"}}, DelegationExplicitOptIn, "SPAM"},
		{"labels removing TRASH", GmailModifyThreadLabelsOperation, map[string]any{"remove_labels": []any{"TRASH"}}, DelegationStandard, ""},
		{"contact update", ContactsBatchMutationOperation, map[string]any{"operations": []any{map[string]any{"op": "update_contact"}}}, DelegationStandard, ""},
		{"contact delete", ContactsBatchMutationOperation, map[string]any{"operations": []any{map[string]any{"op": "create_contact"}, map[string]any{"op": "DELETE"}}}, DelegationExplicitOptIn, "delete operation"},
		{"people delete_contact", GooglePeopleContactsOperation, map[string]any{"operations": []any{map[string]any{"op": "delete_contact"}}}, DelegationExplicitOptIn, "delete operation"},
		{"archive stays standard", GmailArchiveOperation, map[string]any{"add_labels": []any{"TRASH"}}, DelegationStandard, ""},
		{"send stays opt-in", GmailSendEmailOperation, map[string]any{}, DelegationExplicitOptIn, ""},
		{"forbidden stays forbidden", PolicyChangeOperation, map[string]any{}, DelegationForbidden, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			// Both the in-memory and the stored (decoded) shapes.
			for _, payload := range []map[string]any{c.payload, decoded(t, c.payload)} {
				if got := DelegationTierForMutation(c.op, payload); got != c.want {
					t.Fatalf("tier %s, want %s", got, c.want)
				}
				reason := DelegationReasonForMutation(c.op, payload)
				if c.reason == "" && reason != "" || !strings.Contains(reason, c.reason) {
					t.Fatalf("reason %q, want one naming %q", reason, c.reason)
				}
				if c.reason != "" && !strings.HasPrefix(reason, c.op+" ") {
					t.Fatalf("reason %q does not name the operation", reason)
				}
			}
		})
	}
}

func TestEveryEscalatableOperationIsStandardAndHasAProvider(t *testing.T) {
	t.Parallel()
	for op := range delegationTiers {
		if delegationEscalates(op) && DelegationTierFor(op) != DelegationStandard {
			t.Errorf("%s escalates but is not standard", op)
		}
		if DelegationTierFor(op) == DelegationStandard && DelegationProviderOf(op) == "" {
			t.Errorf("standard operation %s has no provider a providers grant could name", op)
		}
	}
}

func TestProvidersAskNarrowsToItsOwnStandardOperationsOnly(t *testing.T) {
	t.Parallel()
	token := ApprovalToken{
		RequestedByTokenID: "agent_a",
		RequestedSpec:      ApprovalTokenSpec{Scope: ApprovalScopeProviders, Providers: []string{"gmail"}},
		RequestedActions:   []string{ApprovalActionApprove},
		RequestedTTL:       approvalTokenDefaultTTL,
	}
	scope := ApprovalScopeOperations
	noTarget := func(string) (requestTarget, error) { return requestTarget{}, nil }
	grant, _, _, _, err := narrowApprovalGrant(token, ApprovalTokenDecisionInput{ApprovalTokenSpecInput: ApprovalTokenSpecInput{Scope: &scope, Operations: []string{GmailArchiveOperation, GmailModifyThreadLabelsOperation}}}, noTarget)
	if err != nil || grant.Scope != ApprovalScopeOperations || len(grant.Operations) != 2 {
		t.Fatalf("narrowed to gmail standard operations: %+v %v", grant, err)
	}
	for _, ops := range [][]string{{GmailSendEmailOperation}, {CalendarCreateEventOperation}, {GmailArchiveOperation, "unknown.thing"}} {
		if _, _, _, _, err := narrowApprovalGrant(token, ApprovalTokenDecisionInput{ApprovalTokenSpecInput: ApprovalTokenSpecInput{Scope: &scope, Operations: ops}, ConfirmedHighRisk: true}, noTarget); err == nil {
			t.Fatalf("providers ask narrowed to %v", ops)
		}
	}
}

func TestExcludeSelfMatchesTheRequesterItsWorkflowAndItsIssuerChain(t *testing.T) {
	t.Parallel()
	token := ApprovalToken{RequestedByTokenID: "agent_a", RequestedByPrincipal: "workflow:triage", RequesterParentTokenID: "issuer_1"}
	for name, c := range map[string]struct {
		facts requestFacts
		self  bool
	}{
		"no proposing token":           {requestFacts{}, true},
		"the requester":                {requestFacts{RequestedByTokenID: "agent_a"}, true},
		"same workflow":                {requestFacts{RequestedByTokenID: "agent_b", RequestedByPrincipal: "workflow:triage"}, true},
		"sibling from the same issuer": {requestFacts{RequestedByTokenID: "agent_b", ProposerParentTokenID: "issuer_1"}, true},
		"the requester's issuer":       {requestFacts{RequestedByTokenID: "issuer_1"}, true},
		"a child of the requester":     {requestFacts{RequestedByTokenID: "agent_c", ProposerParentTokenID: "agent_a"}, true},
		"an unrelated token":           {requestFacts{RequestedByTokenID: "agent_z", ProposerParentTokenID: "issuer_9", RequestedByPrincipal: "workflow:other"}, false},
	} {
		if got := proposedBySelf(token, c.facts); got != c.self {
			t.Errorf("%s: self %v, want %v", name, got, c.self)
		}
	}
	// A token with no recorded requester (the master secret asked) fails closed.
	if !proposedBySelf(ApprovalToken{}, requestFacts{RequestedByTokenID: "agent_z"}) {
		t.Error("a root-asked token treated a proposal as someone else's")
	}
}

func TestApprovalTokenRequesterLabelIsTheAuthenticatedIdentity(t *testing.T) {
	t.Parallel()
	for want, token := range map[string]ApprovalToken{
		"[workflow:triage]":          {RequestedByTokenID: "agent_abcdefghijklmnop", RequestedByPrincipal: "workflow:triage", RequestedByClient: "spoofed"},
		"[agent token agent_abcdef]": {RequestedByTokenID: "agent_abcdefghijklmnop", RequestedByClient: "root"},
		"[root]":                     {RequestedByClient: "codex"},
	} {
		if got := approvalTokenRequesterLabel(token); got != want {
			t.Errorf("label %q, want %q", got, want)
		}
	}
}
