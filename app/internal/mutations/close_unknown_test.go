package mutations

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

func TestAClaimOlderThanFifteenMinutesReadsAsUnknown(t *testing.T) {
	t.Parallel()
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	for name, c := range map[string]struct {
		mutation Mutation
		want     string
	}{
		"just claimed":     {Mutation{Status: "executing", ClaimedAt: now.Add(-14 * time.Minute)}, "executing"},
		"stale":            {Mutation{Status: "executing", ClaimedAt: now.Add(-16 * time.Minute)}, StatusOutcomeUnknown},
		"no claim time":    {Mutation{Status: "executing", ClaimedAt: time.Unix(0, 0)}, "executing"},
		"done long ago":    {Mutation{Status: "succeeded", ClaimedAt: now.Add(-time.Hour)}, "succeeded"},
		"ended unknown":    {Mutation{Status: "failed_terminal", Result: map[string]any{"outcome": "unknown"}}, StatusOutcomeUnknown},
		"retried unknown":  {Mutation{Status: "failed_retryable", Result: map[string]any{"outcome": "unknown"}}, StatusOutcomeUnknown},
		"blocked unknown":  {Mutation{Status: "blocked_missing_credentials", Result: map[string]any{"outcome": "unknown"}}, StatusOutcomeUnknown},
		"then succeeded":   {Mutation{Status: "succeeded", Result: map[string]any{"outcome": "unknown"}}, "succeeded"},
		"certainly failed": {Mutation{Status: "failed_terminal"}, "failed_terminal"},
	} {
		if got := c.mutation.shownStatus(now); got != c.want {
			t.Errorf("%s reads %s, want %s", name, got, c.want)
		}
	}
}

// closeOver posts close-unknown to the review API as principal and returns
// the status code and the request it answered with.
func closeOver(t *testing.T, service *Service, id string, principal *auth.Principal) (int, map[string]any) {
	t.Helper()
	handler := service.APIHandler(func(next http.Handler) http.Handler { return next })
	r := httptest.NewRequest(http.MethodPost, APIPath+"/requests/"+id+"/close-unknown", nil)
	if principal != nil {
		r = r.WithContext(auth.WithPrincipal(r.Context(), *principal))
	}
	r.Header.Set("X-PDW-Client", "web")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	var body struct{ Request map[string]any }
	_ = json.Unmarshal(w.Body.Bytes(), &body)
	return w.Code, body.Request
}

func claimAgo(t *testing.T, f policyFixture, requestID string, age time.Duration) {
	t.Helper()
	for _, statement := range []string{
		`UPDATE @upstream_mutations SET status = 'executing', claimed_by = 'worker-1', attempt_count = 1, claimed_at = $2, result_json = '{"progress": 1}' WHERE request_id = $1`,
		`UPDATE @upstream_mutation_requests SET status = 'executing', updated_at = $2 WHERE id = $1`,
	} {
		if _, err := execContext(context.Background(), f.store.db, statement, requestID, time.Now().Add(-age)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOnlyAReviewerClosesAnUnknownOutcomeAndClosingRunsNothing(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(t, PolicyModeDryRun)
	ctx := context.Background()
	proposal, err := f.propose(t, f.tokenID, 60)
	if err != nil {
		t.Fatal(err)
	}
	id := proposal.RequestID
	if _, err := f.store.ApproveRequest(ctx, id, "app:test"); err != nil {
		t.Fatal(err)
	}
	reviewer := auth.Principal{Scope: auth.ScopeReviewer, TokenID: "tok_phone"}

	claimAgo(t, f, id, 5*time.Minute)
	if code, _ := closeOver(t, f.service, id, &reviewer); code != http.StatusConflict {
		t.Fatalf("closing a claim that may still be running: %d", code)
	}

	claimAgo(t, f, id, 20*time.Minute)
	stale, err := f.store.GetRequest(ctx, id, AllMutations)
	if err != nil {
		t.Fatal(err)
	}
	shown := f.service.RequestJSON(stale, true)
	if shown["status"] != StatusOutcomeUnknown || shown["stale_claim_count"] != 1 || shown["mutations"].([]map[string]any)[0]["status"] != StatusOutcomeUnknown {
		t.Fatalf("a stale claim is shown as %v, %v", shown["status"], shown["stale_claim_count"])
	}
	listed, err := f.store.ListRequests(ctx, RequestFilter{Statuses: []string{"executing"}, Limit: 500})
	if err != nil {
		t.Fatal(err)
	}
	inList := false
	for _, request := range listed {
		inList = inList || (request.ID == id && f.service.RequestJSON(request, false)["status"] == StatusOutcomeUnknown)
	}
	if !inList {
		t.Fatal("the list does not say the outcome is unknown")
	}

	refused := map[string]*auth.Principal{"no principal": nil}
	for _, scope := range []auth.Scope{auth.ScopeFull, auth.ScopeAgent, auth.ScopeIssuer, auth.ScopeFeedShelf, auth.ScopeOAuthQuery, auth.ScopeOAuthReview} {
		refused[string(scope)] = &auth.Principal{Scope: scope, TokenID: f.tokenID}
	}
	for name, principal := range refused {
		if code, _ := closeOver(t, f.service, id, principal); code != http.StatusForbidden {
			t.Errorf("%s: %d, want 403", name, code)
		}
	}
	if got, _ := f.store.GetRequest(ctx, id, AllMutations); got.Mutations[0].Status != "executing" {
		t.Fatalf("a refused close changed the row to %s", got.Mutations[0].Status)
	}

	code, closed := closeOver(t, f.service, id, &reviewer)
	if code != http.StatusOK || closed["status"] != StatusOutcomeUnknown || closed["stale_claim_count"] != 0.0 {
		t.Fatalf("close: %d %v %v", code, closed["status"], closed["stale_claim_count"])
	}
	after, _ := f.store.GetRequest(ctx, id, AllMutations)
	mutation := after.Mutations[0]
	if mutation.Status != "failed_terminal" || after.Status != "failed_terminal" || mutation.Result["outcome"] != "unknown" || mutation.Result["progress"] != 1.0 {
		t.Fatalf("closed as %s / %s with %v", after.Status, mutation.Status, mutation.Result)
	}
	if !strings.Contains(mutation.Error, "may have been sent") || !strings.Contains(mutation.Error, "Closed by app:web") {
		t.Fatalf("error %q", mutation.Error)
	}
	if mutation.AttemptCount != 1 || mutation.ApprovedBy != "app:test" {
		t.Fatalf("closing touched the claim or the approval: %+v", mutation)
	}
	var events string
	if err := queryRowContext(ctx, f.store.db, `SELECT string_agg(event_type || ':' || actor_type, ',' ORDER BY event_index) FROM @upstream_mutation_events WHERE mutation_id = $1`, mutation.ID).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(events, "stale_claim_closed:human") {
		t.Fatalf("events %s", events)
	}
	if code, _ := closeOver(t, f.service, id, &reviewer); code != http.StatusConflict {
		t.Fatalf("closing twice: %d", code)
	}
}

// tests/test_lost_answers.py runs every Google and Slack executor against a
// service whose answer is lost, then this reads what the review shows for each.
func TestLostAnswersReadAsUnknown(t *testing.T) {
	t.Parallel()
	url := os.Getenv("PDW_LOST_ANSWERS_TEST_URL")
	if url == "" {
		t.Skip("PDW_LOST_ANSWERS_TEST_URL is not set; tests/test_lost_answers.py runs this")
	}
	store, err := NewPostgresStore(url, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	service := NewService(store, Config{})
	requests, err := store.ListRequests(context.Background(), RequestFilter{})
	if err != nil || len(requests) == 0 {
		t.Fatalf("%d requests, %v", len(requests), err)
	}
	for _, listed := range requests {
		request, err := store.GetRequest(context.Background(), listed.ID, AllMutations)
		if err != nil {
			t.Fatal(err)
		}
		shown := service.RequestJSON(request, true)
		mutation := shown["mutations"].([]map[string]any)[0]
		if inList := service.RequestJSON(listed, false)["status"]; inList != StatusOutcomeUnknown || shown["status"] != StatusOutcomeUnknown || mutation["status"] != StatusOutcomeUnknown {
			t.Errorf("%s reads %v in the list, %v on its page and %v on its card", request.Title, inList, shown["status"], mutation["status"])
		}
		if text := mutation["error"].(string); !strings.Contains(text, "may have") {
			t.Errorf("%s says %q", request.Title, text)
		}
	}
}
