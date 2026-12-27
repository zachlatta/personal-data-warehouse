package server

import (
	"context"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// policyAdminMutationStore is a mutation store that also claims policy
// outcomes, so building a mux over it reaches the policy outcome loop.
type policyAdminMutationStore struct {
	fakeMutationStore
	claims chan struct{}
}

func (s policyAdminMutationStore) ListPolicies(context.Context) (mutations.PolicyOverview, error) {
	return mutations.PolicyOverview{}, nil
}

func (s policyAdminMutationStore) SetPolicyMode(context.Context, string, string, string) (bool, error) {
	return false, nil
}

func (s policyAdminMutationStore) SetAutoApprove(context.Context, bool, string) error { return nil }

func (s policyAdminMutationStore) ClaimPolicyOutcomes(context.Context, int) ([]mutations.PolicyOutcome, error) {
	select {
	case s.claims <- struct{}{}:
	default:
	}
	return nil, nil
}

func newPolicyLoopAuth() *pdwauth.Service {
	return pdwauth.NewService([]byte(muxAPITestSecret), func() time.Time { return time.Unix(0, 0) })
}

func newPolicyAdminMutationService() (*mutations.Service, chan struct{}) {
	claims := make(chan struct{}, 1)
	store := policyAdminMutationStore{fakeMutationStore: fakeMutationStore{request: mutations.Request{ID: "policy-loop"}}, claims: claims}
	return mutations.NewService(store, mutations.Config{BaseURL: "http://example.test"}), claims
}

// NewMux and NewMuxWithNotifications return no cleanup function, so they must
// not start a loop that nothing could stop: they build a request-only mux.
func TestRequestOnlyMuxStartsNoPolicyOutcomeLoop(t *testing.T) {
	t.Parallel()
	mutationSvc, claims := newPolicyAdminMutationService()
	if NewMuxWithNotifications(config.Config{SecretToken: muxAPITestSecret}, newPolicyLoopAuth(), fakeRunner{}, nil, mutationSvc) == nil {
		t.Fatal("no handler")
	}
	select {
	case <-claims:
		t.Fatal("a request-only mux started the policy outcome loop")
	case <-time.After(200 * time.Millisecond):
	}
}

// With an app lifecycle context the loop runs, and cancelling it stops it.
func TestBackgroundMuxRunsThePolicyOutcomeLoopUntilCancelled(t *testing.T) {
	t.Parallel()
	mutationSvc, claims := newPolicyAdminMutationService()
	ctx, cancel := context.WithCancel(context.Background())
	_, cleanup := NewMuxWithBackground(ctx, config.Config{SecretToken: muxAPITestSecret}, newPolicyLoopAuth(), fakeRunner{}, nil, mutationSvc)
	select {
	case <-claims:
	case <-time.After(5 * time.Second):
		t.Fatal("the policy outcome loop never claimed")
	}
	cancel()
	cleanup()
}
