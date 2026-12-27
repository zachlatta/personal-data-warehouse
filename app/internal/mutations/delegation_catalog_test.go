package mutations

import (
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"testing"
)

// The operations DelegationReasonForMutation switches on and the keys of
// delegationEscalations, read from delegation.go itself, so a new escalation
// cannot ship without the catalog saying it is escalatable and why.
func TestEveryEscalationDelegationReasonForMutationHandlesIsInTheCatalog(t *testing.T) {
	t.Parallel()
	file, err := parser.ParseFile(token.NewFileSet(), "delegation.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var handled, described []string
	ast.Inspect(file, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncDecl:
			if n.Name.Name != "DelegationReasonForMutation" {
				return false
			}
			ast.Inspect(n.Body, func(n ast.Node) bool {
				if clause, ok := n.(*ast.CaseClause); ok {
					for _, expr := range clause.List {
						if ident, ok := expr.(*ast.Ident); ok {
							handled = append(handled, ident.Name)
						}
					}
				}
				return true
			})
			return false
		case *ast.ValueSpec:
			if len(n.Names) == 1 && n.Names[0].Name == "delegationEscalations" {
				for _, elt := range n.Values[0].(*ast.CompositeLit).Elts {
					described = append(described, elt.(*ast.KeyValueExpr).Key.(*ast.Ident).Name)
				}
			}
		}
		return true
	})
	slices.Sort(handled)
	slices.Sort(described)
	if len(handled) == 0 || !slices.Equal(handled, described) {
		t.Fatalf("DelegationReasonForMutation handles %v, delegationEscalations describes %v", handled, described)
	}
}

func TestDelegationCatalogCarriesProvidersAndEscalations(t *testing.T) {
	t.Parallel()
	attendees := []any{map[string]any{"email": "alice@example.com"}}
	deletes := map[string]any{"operations": []any{map[string]any{"op": "delete_contact"}}}
	escalating := map[string]map[string]any{
		GoogleDriveCreateFolderOperation: {"initial_permissions": []any{map[string]any{"email_address": "bob@example.com"}}},
		CalendarCreateEventOperation:     {"event": map[string]any{"attendees": attendees}},
		CalendarUpdateEventOperation:     {"patch": map[string]any{"attendees": attendees}},
		GmailCreateFilterOperation:       {"action": map[string]any{"trash": true}},
		GmailReplaceFilterOperation:      {"action": map[string]any{"add_labels": []any{"SPAM"}}},
		GmailModifyThreadLabelsOperation: {"add_labels": []any{"TRASH"}},
		GooglePeopleContactsOperation:    deletes,
		ContactsBatchMutationOperation:   deletes,
	}
	catalog := DelegationCatalog()
	if len(catalog) != len(delegationTiers) {
		t.Fatalf("catalog has %d entries, %d classified", len(catalog), len(delegationTiers))
	}
	for _, entry := range catalog {
		op := entry.Operation
		if entry.Tier != DelegationTierFor(op) || entry.Provider == "" {
			t.Errorf("%s: tier %s provider %q", op, entry.Tier, entry.Provider)
		}
		if entry.Tier == DelegationStandard && entry.Provider != DelegationProviderOf(op) {
			t.Errorf("%s: catalog provider %s, providers grant %s", op, entry.Provider, DelegationProviderOf(op))
		}
		payload, escalates := escalating[op]
		if entry.Escalatable != escalates || (escalates && entry.EscalationDescription == "") || (!escalates && entry.EscalationDescription != "") {
			t.Errorf("%s: escalatable %v %q", op, entry.Escalatable, entry.EscalationDescription)
		}
		if escalates && (DelegationTierForMutation(op, payload) != DelegationExplicitOptIn || entry.Tier != DelegationStandard) {
			t.Errorf("%s: the sample payload did not escalate a standard operation", op)
		}
	}
	for _, want := range []struct{ op, provider string }{
		{OnePasswordGetCredentialOperation, OnePasswordProvider},
		{SlackSendMessageOperation, SlackProvider},
		{CalendarDeleteEventOperation, CalendarProvider},
		{ContactsBatchMutationOperation, "google_people"},
	} {
		if i := slices.IndexFunc(catalog, func(e DelegationCatalogEntry) bool { return e.Operation == want.op }); i < 0 || catalog[i].Provider != want.provider {
			t.Errorf("%s provider: want %s", want.op, want.provider)
		}
	}
}

// high_risk_operations: an agent asks for escalated payloads of standard
// operations it names; Zach grants them only by name, with
// confirmed_high_risk, and never beyond what was asked.
func TestHighRiskOperationsAreAskedByNameAndGrantedOnlyWhenConfirmed(t *testing.T) {
	t.Parallel()
	str := func(s string) *string { return &s }
	ask := ApprovalTokenRequestInput{Reason: "plan the offsite", ApprovalTokenSpecInput: ApprovalTokenSpecInput{
		Scope: str(ApprovalScopeOperations), Operations: []string{CalendarCreateEventOperation, AppleNotesCreateNoteOperation},
		HighRiskOperations: []string{CalendarCreateEventOperation}, Actions: []string{ApprovalActionAutoApprove},
	}}
	spec, actions, ttl, _, err := parseApprovalTokenRequest(ask)
	if err != nil || !slices.Equal(spec.HighRiskOperations, []string{CalendarCreateEventOperation}) {
		t.Fatalf("ask: %+v %v", spec, err)
	}
	for name, bad := range map[string]ApprovalTokenSpecInput{
		"not in operations": {Scope: str(ApprovalScopeOperations), Operations: []string{AppleNotesCreateNoteOperation}, HighRiskOperations: []string{CalendarCreateEventOperation}, Actions: []string{"approve"}},
		"not escalatable":   {Scope: str(ApprovalScopeOperations), Operations: []string{AppleNotesCreateNoteOperation}, HighRiskOperations: []string{AppleNotesCreateNoteOperation}, Actions: []string{"approve"}},
		"explicit opt-in":   {Scope: str(ApprovalScopeOperations), Operations: []string{GmailSendEmailOperation}, HighRiskOperations: []string{GmailSendEmailOperation}, Actions: []string{"approve"}},
		"providers scope":   {Scope: str(ApprovalScopeProviders), Providers: []string{"gmail"}, HighRiskOperations: []string{GmailModifyThreadLabelsOperation}, Actions: []string{"approve"}},
		"auto with exclude": {Scope: str(ApprovalScopeOperations), Operations: []string{AppleNotesCreateNoteOperation}, ExcludeSelf: new(bool), Actions: []string{ApprovalActionAutoApprove}},
		"auto on a request": {Scope: str(ApprovalScopeRequest), RequestID: str("req_1"), Actions: []string{ApprovalActionAutoApprove}},
		"an unknown action": {Scope: str(ApprovalScopeOperations), Operations: []string{AppleNotesCreateNoteOperation}, Actions: []string{"auto_reject"}},
	} {
		if name == "auto with exclude" {
			*bad.ExcludeSelf = true
		}
		if _, _, _, _, err := parseApprovalTokenRequest(ApprovalTokenRequestInput{Reason: "x", ApprovalTokenSpecInput: bad}); err == nil {
			t.Errorf("%s: asked", name)
		}
	}

	token := ApprovalToken{RequestedByTokenID: "agent_a", RequestedSpec: spec, RequestedActions: actions, RequestedTTL: ttl}
	noTarget := func(string) (requestTarget, error) { return requestTarget{}, nil }
	grant := func(in ApprovalTokenDecisionInput) (ApprovalTokenSpec, bool, error) {
		g, _, _, confirmed, err := narrowApprovalGrant(token, in, noTarget)
		return g, confirmed, err
	}
	// Approved as asked, unconfirmed: the escalation is not granted.
	if g, confirmed, err := grant(ApprovalTokenDecisionInput{}); err != nil || len(g.HighRiskOperations) != 0 || confirmed {
		t.Fatalf("unconfirmed: %+v %v %v", g, confirmed, err)
	}
	// A form that sends an empty list names nothing, so it needs no confirmation.
	if g, confirmed, err := grant(ApprovalTokenDecisionInput{ApprovalTokenSpecInput: ApprovalTokenSpecInput{HighRiskOperations: []string{}}}); err != nil || len(g.HighRiskOperations) != 0 || confirmed {
		t.Fatalf("empty list: %+v %v %v", g, confirmed, err)
	}
	// Named in high_risk_operations and confirmed: granted.
	if g, confirmed, err := grant(ApprovalTokenDecisionInput{ApprovalTokenSpecInput: ApprovalTokenSpecInput{HighRiskOperations: []string{CalendarCreateEventOperation}}, ConfirmedHighRisk: true}); err != nil ||
		!slices.Equal(g.HighRiskOperations, []string{CalendarCreateEventOperation}) || !confirmed {
		t.Fatalf("confirmed by name: %+v %v %v", g, confirmed, err)
	}
	// Named in operations and confirmed (the earlier form): granted too.
	if g, _, err := grant(ApprovalTokenDecisionInput{ApprovalTokenSpecInput: ApprovalTokenSpecInput{Operations: []string{CalendarCreateEventOperation}}, ConfirmedHighRisk: true}); err != nil ||
		!slices.Equal(g.HighRiskOperations, []string{CalendarCreateEventOperation}) {
		t.Fatalf("confirmed through operations: %+v %v", g, err)
	}
	for name, in := range map[string]ApprovalTokenDecisionInput{
		"unconfirmed":            {ApprovalTokenSpecInput: ApprovalTokenSpecInput{HighRiskOperations: []string{CalendarCreateEventOperation}}},
		"not escalatable":        {ApprovalTokenSpecInput: ApprovalTokenSpecInput{HighRiskOperations: []string{AppleNotesCreateNoteOperation}}, ConfirmedHighRisk: true},
		"never asked":            {ApprovalTokenSpecInput: ApprovalTokenSpecInput{HighRiskOperations: []string{GmailModifyThreadLabelsOperation}}, ConfirmedHighRisk: true},
		"narrowed out":           {ApprovalTokenSpecInput: ApprovalTokenSpecInput{Operations: []string{AppleNotesCreateNoteOperation}, HighRiskOperations: []string{CalendarCreateEventOperation}}, ConfirmedHighRisk: true},
		"auto with exclude_self": {ApprovalTokenSpecInput: ApprovalTokenSpecInput{ExcludeSelf: func() *bool { b := true; return &b }()}},
	} {
		if g, _, err := grant(in); err == nil {
			t.Errorf("%s: granted %+v", name, g)
		}
	}
	// A master-secret ask can never carry auto_approve into a grant.
	root := token
	root.RequestedByTokenID = ""
	if _, _, _, _, err := narrowApprovalGrant(root, ApprovalTokenDecisionInput{}, noTarget); err == nil {
		t.Error("granted auto_approve to a master-secret ask")
	}

	// Mixed opt-in + escalatable standard op: when high_risk_operations is
	// explicitly [] alongside confirmed_high_risk: true (e.g. approving
	// gmail.send_email while leaving calendar.create_event's payload toggle
	// unchecked), only the explicit opt-in op is confirmed and
	// calendar.create_event stays standard-only.
	mixedSpec, mixedActions, mixedTTL, _, err := parseApprovalTokenRequest(ApprovalTokenRequestInput{
		Reason: "send invite and create private hold",
		ApprovalTokenSpecInput: ApprovalTokenSpecInput{
			Scope:      str(ApprovalScopeOperations),
			Operations: []string{GmailSendEmailOperation, CalendarCreateEventOperation},
			Actions:    []string{ApprovalActionApprove},
		},
	})
	if err != nil {
		t.Fatalf("mixed ask: %v", err)
	}
	mixedToken := ApprovalToken{RequestedByTokenID: "agent_a", RequestedSpec: mixedSpec, RequestedActions: mixedActions, RequestedTTL: mixedTTL}
	g, _, _, confirmed, err := narrowApprovalGrant(mixedToken, ApprovalTokenDecisionInput{
		ApprovalTokenSpecInput: ApprovalTokenSpecInput{
			Operations:         []string{CalendarCreateEventOperation, GmailSendEmailOperation},
			HighRiskOperations: []string{},
		},
		ConfirmedHighRisk: true,
	}, noTarget)
	if err != nil || !confirmed || len(g.HighRiskOperations) != 0 ||
		!slices.Equal(g.Operations, []string{CalendarCreateEventOperation, GmailSendEmailOperation}) {
		t.Fatalf("mixed with empty high_risk_operations: %+v confirmed=%v err=%v", g, confirmed, err)
	}

	// Unchecking a requested payload toggle while keeping an explicit opt-in
	// op checked also drops the escalation cleanly.
	mixedAskedSpec, _, _, _, err := parseApprovalTokenRequest(ApprovalTokenRequestInput{
		Reason: "send email and optionally email attendees",
		ApprovalTokenSpecInput: ApprovalTokenSpecInput{
			Scope:              str(ApprovalScopeOperations),
			Operations:         []string{GmailSendEmailOperation, CalendarCreateEventOperation, GoogleDriveCreateFolderOperation},
			HighRiskOperations: []string{CalendarCreateEventOperation, GoogleDriveCreateFolderOperation},
			Actions:            []string{ApprovalActionApprove},
		},
	})
	if err != nil {
		t.Fatalf("mixed asked: %v", err)
	}
	mixedAskedToken := ApprovalToken{RequestedByTokenID: "agent_a", RequestedSpec: mixedAskedSpec, RequestedActions: mixedActions, RequestedTTL: mixedTTL}
	g, _, _, confirmed, err = narrowApprovalGrant(mixedAskedToken, ApprovalTokenDecisionInput{
		ApprovalTokenSpecInput: ApprovalTokenSpecInput{
			Operations:         []string{CalendarCreateEventOperation, GmailSendEmailOperation, GoogleDriveCreateFolderOperation},
			HighRiskOperations: []string{CalendarCreateEventOperation},
		},
		ConfirmedHighRisk: true,
	}, noTarget)
	if err != nil || !confirmed || !slices.Equal(g.HighRiskOperations, []string{CalendarCreateEventOperation}) {
		t.Fatalf("mixed with narrowed high_risk_operations: %+v confirmed=%v err=%v", g, confirmed, err)
	}
	g, _, _, confirmed, err = narrowApprovalGrant(mixedAskedToken, ApprovalTokenDecisionInput{
		ApprovalTokenSpecInput: ApprovalTokenSpecInput{
			Operations:         []string{CalendarCreateEventOperation, GmailSendEmailOperation, GoogleDriveCreateFolderOperation},
			HighRiskOperations: []string{},
		},
		ConfirmedHighRisk: true,
	}, noTarget)
	if err != nil || !confirmed || len(g.HighRiskOperations) != 0 {
		t.Fatalf("mixed with all payload toggles unchecked: %+v confirmed=%v err=%v", g, confirmed, err)
	}
}
