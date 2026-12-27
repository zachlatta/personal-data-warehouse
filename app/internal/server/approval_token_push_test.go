package server

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
)

func TestApprovalTokenRequestedNotificationIsAttributedHighRiskAwareAndValidUTF8(t *testing.T) {
	t.Parallel()
	token := mutations.ApprovalToken{
		ID:            "abcdefgh23456712",
		Reason:        strings.Repeat("é", 400) + " please trust me",
		RequestedSpec: mutations.ApprovalTokenSpec{Scope: mutations.ApprovalScopeRequest, RequestID: "req_1"},
	}
	// A request-scoped ask is high risk when its target is, by payload.
	ask := mutations.ApprovalTokenAsk{Token: token, Requester: "[agent token agent_abcdef]", HighRisk: []string{mutations.GoogleDriveCreateFolderOperation}}
	n := approvalTokenRequestedNotification(ask)
	if !strings.HasPrefix(n.Title, "High-risk approval token requested (request)") {
		t.Fatalf("title %q", n.Title)
	}
	if !utf8.ValidString(n.Body) || utf8.RuneCountInString(n.Body) > 180 || !strings.HasSuffix(n.Body, "…") {
		t.Fatalf("body is not a valid rune-cut: %q", n.Body)
	}
	if !strings.HasPrefix(n.Body, "[agent token agent_abcdef] ") {
		t.Fatalf("body is not attributed: %q", n.Body)
	}
	if n.CollapseID != push.ApprovalTokenCollapseID(token.ID) {
		t.Fatalf("collapse_id = %q, want %q", n.CollapseID, push.ApprovalTokenCollapseID(token.ID))
	}
	if err := n.Validate(); err != nil {
		t.Fatalf("requested notification invalid: %v", err)
	}
	ask.HighRisk = nil
	if n := approvalTokenRequestedNotification(ask); strings.HasPrefix(n.Title, "High-risk") {
		t.Fatalf("standard ask titled %q", n.Title)
	}
}

func TestApprovalTokenRequestedNotificationStatesTheExactScope(t *testing.T) {
	t.Parallel()
	const texts, mail = mutations.AndroidMessagesSendMessageOperation, mutations.GmailSendEmailOperation
	ask := mutations.ApprovalTokenAsk{Requester: "[agent token tok_1]", HighRisk: []string{texts}, Token: mutations.ApprovalToken{
		ID: "abcdefgh23456712", Reason: strings.Repeat("because ", 60),
		RequestedSpec: mutations.ApprovalTokenSpec{
			Scope: mutations.ApprovalScopeOperations, Operations: []string{texts},
			Constraints: mutations.ApprovalConstraints{texts: {"recipient": {"+15555550123"}}},
		},
	}}
	if n := approvalTokenRequestedNotification(ask); !strings.HasPrefix(n.Body, "[agent token tok_1] Send texts, only to +1 555 555 0123. because") || utf8.RuneCountInString(n.Body) > 180 {
		t.Fatalf("limited: %q", n.Body)
	}
	// An unlimited operation leads, however long the allowlist beside it.
	var many []string
	for i := range 40 {
		many = append(many, fmt.Sprintf("+155555501%02d", i))
	}
	ask.Token.RequestedSpec.Operations = []string{texts, mail}
	ask.Token.RequestedSpec.Constraints[texts]["recipient"] = many
	if n := approvalTokenRequestedNotification(ask); !strings.HasPrefix(n.Body, "[agent token tok_1] Send email to ANY recipient. Send texts, only to +1 555") || !strings.HasSuffix(n.Body, "…") {
		t.Fatalf("unlimited beside limited: %q", n.Body)
	}
}

func TestApprovalTokenWithdrawnNotificationReplacesPendingAlertQuietly(t *testing.T) {
	t.Parallel()
	token := mutations.ApprovalToken{
		ID:                  "abcdefgh23456712",
		RequestedSpec:       mutations.ApprovalTokenSpec{Scope: mutations.ApprovalScopeOperations},
		WithdrawReason:      "replaced with longer TTL",
		SupersededByTokenID: "zzzzzzzz23456712",
	}
	reqNotif := approvalTokenRequestedNotification(mutations.ApprovalTokenAsk{Token: token, Requester: "[agent token tok_1]"})
	wdNotif := approvalTokenWithdrawnNotification(token)
	if wdNotif.CollapseID == "" || wdNotif.CollapseID != reqNotif.CollapseID {
		t.Fatalf("collapse_id mismatch: withdrawn=%q requested=%q", wdNotif.CollapseID, reqNotif.CollapseID)
	}
	if wdNotif.InterruptionLevel != push.InterruptionPassive {
		t.Fatalf("interruption_level = %q, want passive", wdNotif.InterruptionLevel)
	}
	if wdNotif.Category != "" {
		t.Fatalf("withdrawn alert must carry no action category, got %q", wdNotif.Category)
	}
	if !strings.Contains(wdNotif.Body, "replaced with longer TTL") || !strings.Contains(wdNotif.Body, "Replaced by zzzzzzzz23456712.") {
		t.Fatalf("body = %q", wdNotif.Body)
	}
	if err := wdNotif.Validate(); err != nil {
		t.Fatalf("withdrawn notification invalid: %v", err)
	}

	// Long non-ASCII reason is cut on a rune boundary.
	token.WithdrawReason = strings.Repeat("é", 400)
	token.SupersededByTokenID = ""
	cut := approvalTokenWithdrawnNotification(token)
	if !utf8.ValidString(cut.Body) || utf8.RuneCountInString(cut.Body) > 180 || !strings.HasSuffix(cut.Body, "…") {
		t.Fatalf("long body is not a valid rune-cut: %q", cut.Body)
	}
}
