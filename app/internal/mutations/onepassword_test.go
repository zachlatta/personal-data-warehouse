package mutations

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

func TestOnePasswordCredentialIsNeverAutoApprovableOrRawProposable(t *testing.T) {
	t.Parallel()
	rule := TypeRuleFor(OnePasswordGetCredentialOperation)
	if rule.AgentProposable {
		t.Fatal("onepassword.get_credential must not be directly proposable via propose_mutation")
	}
	if rule.AutoApprovable {
		t.Fatal("onepassword.get_credential must never be auto-approvable by any policy")
	}

	svc := NewService(&recordingStore{request: Request{ID: "req-1", Status: "pending_review"}}, Config{BaseURL: "https://pdw.example.test"})
	_, err := svc.ProposeMutation(context.Background(), ProposeMutationInput{
		Title:  "Sneaky password grab",
		Reason: "Trying to bypass live metadata verification",
		Mutations: []map[string]any{{
			"type":       OnePasswordGetCredentialOperation,
			"account":    "personal",
			"connection": "personal",
			"vault_id":   "v1",
			"item_id":    "i1",
		}},
	})
	if err == nil || !strings.Contains(err.Error(), "onepassword_request_credential") {
		t.Fatalf("expected raw propose_mutation to direct caller to onepassword_request_credential, got: %v", err)
	}
}

func TestOnePasswordPayloadAndPreviewContainMetadataOnly(t *testing.T) {
	t.Parallel()
	payload, preview, err := onePasswordPayloadAndPreview(MutationInput{
		Raw: map[string]any{
			"connection":  "personal",
			"vault_id":    "v1",
			"vault_title": "Personal",
			"item_id":     "i1",
			"item_title":  "Example Portal",
			"category":    "Login",
			"websites":    []string{"https://portal.example.com"},
			"target_url":  "https://portal.example.com/login",
			"reason":      "Check account status",
		},
	})
	if err != nil {
		t.Fatalf("onePasswordPayloadAndPreview: %v", err)
	}
	if payload["item_title"] != "Example Portal" || payload["vault_id"] != "v1" {
		t.Fatalf("unexpected payload: %+v", payload)
	}
	card, ok := preview["onepassword_credential"].(map[string]any)
	if !ok || card["item_title"] != "Example Portal" || card["vault_title"] != "Personal" {
		t.Fatalf("unexpected preview: %+v", preview)
	}
}

func TestOnePasswordApprovalLifecycleIntegration(t *testing.T) {
	t.Parallel()
	store := testStore(t)
	now := time.Now().UTC().Truncate(time.Second)
	svc := NewService(store, Config{
		BaseURL: "https://pdw.example.test",
		Now:     func() time.Time { return now },
	})

	requesterCtx := auth.WithPrincipal(context.Background(), auth.Principal{
		Scope:      auth.ScopeAgent,
		TokenID:    "tok-op-1",
		ClientName: "codex",
	})
	otherCtx := auth.WithPrincipal(context.Background(), auth.Principal{
		Scope:      auth.ScopeAgent,
		TokenID:    "tok-op-2",
		ClientName: "codex",
	})

	prop, err := svc.ProposeOnePasswordCredential(requesterCtx, OnePasswordCredentialProposal{
		Connection: "personal",
		VaultID:    "v1",
		VaultTitle: "Personal",
		ItemID:     fmt.Sprintf("item-%d", time.Now().UnixNano()),
		ItemTitle:  "Example Portal",
		Category:   "Login",
		Websites:   []string{"https://portal.example.com"},
		TargetURL:  "https://portal.example.com/login",
		Reason:     "Log into the example portal",
	})
	if err != nil {
		t.Fatalf("ProposeOnePasswordCredential: %v", err)
	}
	if prop.Status != "pending_review" {
		t.Fatalf("expected pending_review, got %s", prop.Status)
	}

	// Still pending -> ErrOnePasswordStillPending.
	if _, err := svc.ClaimOnePasswordCredential(requesterCtx, prop.RequestID, 10*time.Minute); !errors.Is(err, ErrOnePasswordStillPending) {
		t.Fatalf("expected ErrOnePasswordStillPending, got %v", err)
	}

	// Human approves.
	if _, err := store.ApproveRequest(context.Background(), prop.RequestID, "app:ios"); err != nil {
		t.Fatalf("ApproveRequest: %v", err)
	}

	// Wrong token cannot claim.
	if _, err := svc.ClaimOnePasswordCredential(otherCtx, prop.RequestID, 10*time.Minute); !errors.Is(err, ErrOnePasswordCallerMismatch) {
		t.Fatalf("expected ErrOnePasswordCallerMismatch, got %v", err)
	}

	// Original requester claims -> executing, then releases on transient failure -> back to approved.
	claimed, err := svc.ClaimOnePasswordCredential(requesterCtx, prop.RequestID, 10*time.Minute)
	if err != nil {
		t.Fatalf("ClaimOnePasswordCredential: %v", err)
	}
	if _, err := svc.ClaimOnePasswordCredential(requesterCtx, prop.RequestID, 10*time.Minute); !errors.Is(err, ErrOnePasswordInFlight) {
		t.Fatalf("expected ErrOnePasswordInFlight while executing, got %v", err)
	}
	if err := svc.ReleaseOnePasswordCredential(requesterCtx, claimed, "transient network blip"); err != nil {
		t.Fatalf("ReleaseOnePasswordCredential: %v", err)
	}

	// Re-claim and complete.
	claimed, err = svc.ClaimOnePasswordCredential(requesterCtx, prop.RequestID, 10*time.Minute)
	if err != nil {
		t.Fatalf("re-claim after release: %v", err)
	}
	if err := svc.CompleteOnePasswordCredential(requesterCtx, claimed); err != nil {
		t.Fatalf("CompleteOnePasswordCredential: %v", err)
	}

	// Replay is refused.
	if _, err := svc.ClaimOnePasswordCredential(requesterCtx, prop.RequestID, 10*time.Minute); !errors.Is(err, ErrOnePasswordAlreadyConsumed) {
		t.Fatalf("expected ErrOnePasswordAlreadyConsumed, got %v", err)
	}

	// Verify stored request carries only non-secret receipt.
	got, err := store.GetRequest(context.Background(), prop.RequestID, AllMutations)
	if err != nil {
		t.Fatalf("GetRequest: %v", err)
	}
	if got.Status != "succeeded" {
		t.Fatalf("expected succeeded, got %s", got.Status)
	}
	raw, _ := json.Marshal(got.Result)
	if !strings.Contains(string(raw), `"retrieved_by":"codex"`) {
		t.Fatalf("expected non-secret receipt, got %s", raw)
	}

	// Expired approval is marked failed_terminal and refused.
	prop2, err := svc.ProposeOnePasswordCredential(requesterCtx, OnePasswordCredentialProposal{
		Connection: "personal",
		VaultID:    "v1",
		VaultTitle: "Personal",
		ItemID:     fmt.Sprintf("item-exp-%d", time.Now().UnixNano()),
		ItemTitle:  "Expired Portal",
		Reason:     "Check expiry",
	})
	if err != nil {
		t.Fatalf("second proposal: %v", err)
	}
	if _, err := store.ApproveRequest(context.Background(), prop2.RequestID, "app:web"); err != nil {
		t.Fatalf("ApproveRequest 2: %v", err)
	}
	now = now.Add(15 * time.Minute)
	if _, err := svc.ClaimOnePasswordCredential(requesterCtx, prop2.RequestID, 10*time.Minute); !errors.Is(err, ErrOnePasswordApprovalExpired) {
		t.Fatalf("expected ErrOnePasswordApprovalExpired, got %v", err)
	}

	// Reset clock to current wall time for the master-secret case so
	// store.ApproveRequest's Postgres now() is within the 10-minute TTL.
	now = time.Now().UTC().Truncate(time.Second)

	// Master-secret request (requested_by_token_id == "") must reject an issued
	// token that sends the same caller-chosen client name.
	masterCtx := auth.WithPrincipal(context.Background(), auth.Principal{
		Scope:      auth.ScopeRoot,
		TokenID:    "",
		ClientName: "codex",
	})
	issuedSameClientCtx := auth.WithPrincipal(context.Background(), auth.Principal{
		Scope:      auth.ScopeAgent,
		TokenID:    "tok-impostor",
		ClientName: "codex",
	})
	propMaster, err := svc.ProposeOnePasswordCredential(masterCtx, OnePasswordCredentialProposal{
		Connection: "personal",
		VaultID:    "v1",
		VaultTitle: "Personal",
		ItemID:     fmt.Sprintf("item-master-%d", time.Now().UnixNano()),
		ItemTitle:  "Master Portal",
		Reason:     "Master-secret login",
	})
	if err != nil {
		t.Fatalf("master proposal: %v", err)
	}
	if _, err := store.ApproveRequest(context.Background(), propMaster.RequestID, "app:ios"); err != nil {
		t.Fatalf("ApproveRequest master: %v", err)
	}
	if _, err := svc.ClaimOnePasswordCredential(issuedSameClientCtx, propMaster.RequestID, 10*time.Minute); !errors.Is(err, ErrOnePasswordCallerMismatch) {
		t.Fatalf("issued token with same client name must not claim master-secret request, got %v", err)
	}
	// Master-secret caller with different client name is also rejected.
	masterOtherClientCtx := auth.WithPrincipal(context.Background(), auth.Principal{
		Scope:      auth.ScopeRoot,
		TokenID:    "",
		ClientName: "other-client",
	})
	if _, err := svc.ClaimOnePasswordCredential(masterOtherClientCtx, propMaster.RequestID, 10*time.Minute); !errors.Is(err, ErrOnePasswordCallerMismatch) {
		t.Fatalf("master caller with different client name must not claim, got %v", err)
	}
	// Original master-secret caller with matching client name succeeds.
	if _, err := svc.ClaimOnePasswordCredential(masterCtx, propMaster.RequestID, 10*time.Minute); err != nil {
		t.Fatalf("original master caller claim failed: %v", err)
	}
}
