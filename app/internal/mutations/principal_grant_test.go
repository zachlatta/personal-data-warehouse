package mutations

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// A grant may name a workflow principal instead of a token id, so per-run
// tokens minted by the delegated issuer reach a policy that outlives them
// (docs/agents/access-tokens.md, "Delegated issuer").

func principalGrant() PolicyGrant {
	return PolicyGrant{ID: "grant-wf", PolicyID: "heating-winter", Principal: "workflow:heating", ExpiresAt: time.Date(2027, 4, 15, 0, 0, 0, 0, time.UTC)}
}

func TestAPrincipalGrantApprovesAnyTokenCarryingThatPrincipal(t *testing.T) {
	t.Parallel()
	in := heatingInput(PolicyModeEnforce, thermostatMutation(68, "permanent"))
	in.Grants = []PolicyGrant{principalGrant()}
	in.TokenID, in.Principal = "tok_run_1", "workflow:heating"
	if eval := evaluate(t, in); eval.Decision != PolicyDecisionApproved || eval.Inputs["principal"] != "workflow:heating" {
		t.Fatalf("run 1: %+v", eval)
	}
	in.TokenID = "tok_run_2"
	if eval := evaluate(t, in); eval.Decision != PolicyDecisionApproved {
		t.Fatalf("run 2: %+v", eval)
	}
}

func TestAPrincipalGrantIgnoresEveryoneElse(t *testing.T) {
	t.Parallel()
	for name, edit := range map[string]func(*PolicyInput){
		"no principal":         func(in *PolicyInput) { in.Principal = "" },
		"another workflow":     func(in *PolicyInput) { in.Principal = "workflow:payroll" },
		"principal as a token": func(in *PolicyInput) { in.TokenID, in.Principal = "workflow:heating", "" },
		"master secret":        func(in *PolicyInput) { in.TokenID, in.Principal = "", "workflow:heating" },
		"expired grant": func(in *PolicyInput) {
			in.Grants[0].ExpiresAt = policyNow.Add(-time.Minute)
		},
		"revoked grant": func(in *PolicyInput) {
			in.Grants[0].RevokedAt = policyNow.Add(-time.Minute)
		},
	} {
		in := heatingInput(PolicyModeEnforce, thermostatMutation(68, "permanent"))
		in.Grants = []PolicyGrant{principalGrant()}
		in.TokenID, in.Principal = "tok_run_1", "workflow:heating"
		edit(&in)
		if eval := evaluate(t, in); eval.Decision != PolicyDecisionReview {
			t.Fatalf("%s: %+v", name, eval)
		}
	}
	// A token grant is unchanged by a principal riding along.
	in := heatingInput(PolicyModeEnforce, thermostatMutation(68, "permanent"))
	in.Principal = "workflow:payroll"
	if eval := evaluate(t, in); eval.Decision != PolicyDecisionApproved {
		t.Fatalf("token grant: %+v", eval)
	}
}

func TestAGrantNamesATokenOrAPrincipalNeverBoth(t *testing.T) {
	t.Parallel()
	expires := policyNow.Add(24 * time.Hour).Format(time.RFC3339)
	good, err := grantFromSpec(map[string]any{"id": "grant-wf", "policy_id": "heating-winter", "principal": "workflow:heating", "label": "wf", "expires_at": expires})
	if err != nil || good.Principal != "workflow:heating" || good.TokenID != "" {
		t.Fatalf("principal grant = %+v %v", good, err)
	}
	if spec := grantSpec(good); spec["principal"] != "workflow:heating" {
		t.Fatalf("spec = %+v", spec)
	}
	if spec := grantSpec(PolicyGrant{ID: "g", PolicyID: "p", TokenID: "tok", ExpiresAt: policyNow}); spec["principal"] != nil {
		t.Fatalf("a token grant's spec grew a principal: %+v", spec)
	}
	for name, spec := range map[string]map[string]any{
		"both":         {"id": "grant-wf", "policy_id": "heating-winter", "token_id": "tok", "principal": "workflow:heating", "expires_at": expires},
		"neither":      {"id": "grant-wf", "policy_id": "heating-winter", "expires_at": expires},
		"bad spelling": {"id": "grant-wf", "policy_id": "heating-winter", "principal": "heating", "expires_at": expires},
		"wildcard":     {"id": "grant-wf", "policy_id": "heating-winter", "principal": "workflow:*", "expires_at": expires},
	} {
		if _, err := grantFromSpec(spec); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
}

func TestAProposalRecordsTheAssertedPrincipal(t *testing.T) {
	t.Parallel()
	store := &recordingStore{request: Request{ID: "req-1", Status: StatusPendingReview}}
	service := NewService(store, Config{BaseURL: "https://pdw.example"})
	ctx := auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: "tok_run", ClientName: "intelligence-run-1", ParentTokenID: "tok_issuer", ParentPrincipal: "workflow:heating",
	})
	if _, err := service.ProposeMutation(ctx, ProposeMutationInput{
		Title: "Archive", Reason: "test",
		Mutations: []map[string]any{{"type": GmailArchiveOperation, "account": "zach@example.test", "thread_ids": []any{"t1"}}},
	}); err != nil {
		t.Fatal(err)
	}
	if call := store.createCalls[0]; call.RequestedByPrincipal != "workflow:heating" || call.RequestedByTokenID != "tok_run" {
		t.Fatalf("principal = %q, token = %q", call.RequestedByPrincipal, call.RequestedByTokenID)
	}
}

// End to end in Postgres: a grant naming the workflow approves a run token
// carrying it, and the request row keeps the principal.
func TestAPrincipalGrantApprovesInTheProposalTransaction(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(t, PolicyModeEnforce)
	ctx := context.Background()
	principal := "workflow:" + strings.ToLower(strings.ReplaceAll(randomSuffix(t), "_", "-"))
	if _, err := execContext(ctx, f.store.db, `
		INSERT INTO @mutation_policy_grants (id, policy_id, token_id, principal, label, expires_at, created_by)
		VALUES ($1, $2, '', $3, 'workflow grant', now() + interval '30 days', 'test')`, "grant-wf-"+randomSuffix(t), f.policyID, principal); err != nil {
		t.Fatal(err)
	}
	// A run token without the principal (its issuer may not assert it) waits
	// for Zach. It goes first, so no rate limit explains the wait.
	bare := auth.WithPrincipal(ctx, auth.Principal{Scope: auth.ScopeAgent, TokenID: "tok_run_" + randomSuffix(t), ClientName: "intelligence-run-x"})
	other, err := f.service.ProposeMutation(bare, ProposeMutationInput{
		Title: "Heat " + randomSuffix(t), Reason: "isolated test",
		Mutations: []map[string]any{{"type": ResideoSetThermostatOperation, "device_id": f.device, "heat_setpoint": 56.0, "hold": "permanent", "reason": "away"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := f.store.GetRequest(ctx, other.RequestID, AllMutations); again.Status != StatusPendingReview {
		t.Fatalf("a token without the principal was approved: %s", again.Status)
	}
	runCtx := auth.WithPrincipal(ctx, auth.Principal{Scope: auth.ScopeAgent, TokenID: "tok_run_" + randomSuffix(t), ClientName: "intelligence-run-x", ParentPrincipal: principal})
	proposal, err := f.service.ProposeMutation(runCtx, ProposeMutationInput{
		Title: "Heat " + randomSuffix(t), Reason: "isolated test",
		Mutations: []map[string]any{{"type": ResideoSetThermostatOperation, "device_id": f.device, "heat_setpoint": 55.0, "hold": "permanent", "reason": "away"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	request, err := f.store.GetRequest(ctx, proposal.RequestID, AllMutations)
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != "approved" || request.RequestedByPrincipal != principal {
		t.Fatalf("request %s principal %q policy %#v", request.Status, request.RequestedByPrincipal, request.Policy)
	}
}
