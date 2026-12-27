package server

import (
	"context"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
)

// queueCard is the review page of requests in the real queue, in a real browser.
// tests/test_review_card_e2e.py provides the database.
type queueCard struct {
	t       *testing.T
	store   *mutations.PostgresStore
	service *mutations.Service
	auth    *pdwauth.Service
	page    *browsertest.Page
}

func openQueueCard(t *testing.T) *queueCard {
	t.Helper()
	url := os.Getenv("PDW_REVIEW_CARD_TEST_URL")
	if url == "" {
		t.Skip("run through tests/test_review_card_e2e.py")
	}
	store, err := mutations.NewPostgresStore(url, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	c := &queueCard{t: t, store: store, auth: pdwauth.NewService([]byte(muxAPITestSecret), time.Now),
		service: mutations.NewService(store, mutations.Config{BaseURL: cardPDWOrigin, GmailAccounts: []string{"user@example.com"}})}
	pdw := NewMux(config.Config{Addr: ":0", BaseURL: cardPDWOrigin, SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000}, c.auth, fakeRunner{results: map[string]query.RawResult{}}, c.service)
	c.page = browsertest.Open(t, map[string]http.Handler{"pdw.example.com": pdw})
	c.page.Resize(screens["phone"][0], screens["phone"][1])
	return c
}

// propose files a request of one entry and returns its id.
func (c *queueCard) propose(title string, entry map[string]any) string {
	c.t.Helper()
	entry["reason"] = "an example"
	proposal, err := c.service.ProposeMutation(context.Background(), mutations.ProposeMutationInput{Title: title, Reason: "an example", Mutations: []map[string]any{entry}})
	if err != nil {
		c.t.Fatal(err)
	}
	return proposal.RequestID
}

func (c *queueCard) show(id string) {
	c.t.Helper()
	exp := time.Now().Add(time.Minute)
	c.page.Goto(cardPDWOrigin + mutations.InlineReviewPath + "/requests/" + id + "?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + c.auth.SignInlineReview(id, exp))
}

func (c *queueCard) do(what, expression string) {
	c.t.Helper()
	c.page.WaitFor(what, "(() => { "+frameHelpers+formHelpers+"return "+expression+"; })()")
}

// One conversation is left out of each of two requests. The Python half then
// runs the worker on what this leaves in the queue.
func TestConversationsLeftOutOnTheCardAreNotQueued(t *testing.T) {
	c := openQueueCard(t)
	for title, entry := range map[string]map[string]any{
		"Archive three": {"type": mutations.GmailArchiveOperation, "account": "user@example.com", "thread_ids": []any{"archive-1", "archive-2", "archive-3"}},
		"Read three":    {"type": mutations.GmailModifyThreadLabelsOperation, "account": "user@example.com", "thread_ids": []any{"read-1", "read-2", "read-3"}, "remove_labels": []any{"UNREAD"}},
	} {
		c.show(c.propose(title, entry))
		kind := strings.ToLower(strings.Fields(title)[0])
		c.do("all three to run", "says('Approving runs all 3 changes.') && fits()")
		c.do("the second out", leave("Subject "+kind+"-2"))
		c.do("the third out", leave("Subject "+kind+"-3"))
		c.do("the third back", putBack("Subject "+kind+"-3"))
		c.do("two to run", "!!button('Approve 2') && says('Approving runs 2 of 3 changes. 1 is left out and does not run.')")
		c.page.NoProblems(title)
		c.do("the approval", settled+"press('Approve 2')")
		c.do("the confirmation", "press('Confirm approve 2 of 3: they run')")
		c.do("the end", "says('Approved. It runs shortly.')")
	}
}

// Each save of a policy change is judged from the start, and the card shows the
// new verdict before the change can be approved.
func TestAnEditedPolicyShowsItsNewVerdictOnTheCard(t *testing.T) {
	c := openQueueCard(t)
	policy := func(perDay int) map[string]any {
		return map[string]any{"type": mutations.PolicyChangeOperation, "action": "put_policy", "policy": map[string]any{
			"id": "example-heating", "operation": mutations.ResideoSetThermostatOperation, "account": "home",
			"match":  map[string]any{"heat_setpoint": map[string]any{"min": 55, "max": 72}},
			"limits": map[string]any{"max_per_day": perDay, "max_per_hour": 1},
			"mode":   "dry_run", "valid_from": "2027-01-05T05:00:00Z", "valid_until": "2027-04-05T04:00:00Z",
		}}
	}
	if _, err := c.store.ApproveRequest(context.Background(), c.propose("A new policy", policy(8)), "app:web"); err != nil {
		t.Fatal(err)
	}
	const narrows, widens = "PDW checked this only narrows what may run without you.", "Widens what may run without you: "
	id := c.propose("More changes a day", policy(12))
	c.show(id)
	c.do("the verdict on the proposal", "says('"+widens+"limits.max_per_day') && says('12') && fits()")
	c.do("the form", "press('Edit this change')")
	c.do("fewer a day", set("Changes a day", "6"))
	c.do("a form that fits", "fits()")
	c.page.NoProblems("the form")
	c.do("the save", "press('Save changes')")
	c.do("the new verdict", "says('Saved changes.') && says('"+narrows+"') && !says('Widens') && !!button('Approve')")
	c.page.NoProblems("only narrows")
	c.do("the form", settled+"press('Edit this change')")
	c.do("what was saved", "field('Changes a day').value === '6' && fits()")
	c.do("a lower least", set("Applies when 1 At least", "50"))
	c.do("what Approve does now", "(button('Save & judge again').scrollIntoView({ block: 'end' }), fits())")
	c.page.NoProblems("not saved")
	c.do("the save, which does not approve", "!button('Save & Approve') && press('Save & judge again')")
	c.do("the verdict on that", "says('"+widens+"match.heat_setpoint') && !says('"+narrows+"') && !!button('Approve')")
	c.page.NoProblems("widens")
	if got, err := c.store.GetRequest(context.Background(), id, mutations.AllMutations); err != nil || got.Status != mutations.StatusPendingReview {
		t.Fatalf("before the approval the request is %s: %v", got.Status, err)
	}
	c.do("the approval", settled+"press('Approve')")
	c.do("the confirmation", "press('Confirm approve: it runs')")
	c.do("the end", "says('Approved. It runs shortly.')")
}
