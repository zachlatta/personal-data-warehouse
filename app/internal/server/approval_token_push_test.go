package server

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

func TestApprovalTokenRequestedNotificationIsAttributedHighRiskAwareAndValidUTF8(t *testing.T) {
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
	ask.HighRisk = nil
	if n := approvalTokenRequestedNotification(ask); strings.HasPrefix(n.Title, "High-risk") {
		t.Fatalf("standard ask titled %q", n.Title)
	}
}
