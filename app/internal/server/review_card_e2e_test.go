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

// Two requests over the real queue, decided on the card in a real browser: one
// conversation is left out of each. tests/test_review_card_e2e.py seeds the
// database and then runs the worker on what this leaves in it.
func TestConversationsLeftOutOnTheCardAreNotQueued(t *testing.T) {
	url := os.Getenv("PDW_REVIEW_CARD_TEST_URL")
	if url == "" {
		t.Skip("run through tests/test_review_card_e2e.py")
	}
	store, err := mutations.NewPostgresStore(url, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ctx := context.Background()
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	service := mutations.NewService(store, mutations.Config{BaseURL: cardPDWOrigin, GmailAccounts: []string{"user@example.com"}})
	pdw := NewMux(config.Config{Addr: ":0", BaseURL: cardPDWOrigin, SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000}, authSvc, fakeRunner{results: map[string]query.RawResult{}}, service)
	page := browsertest.Open(t, map[string]http.Handler{"pdw.example.com": pdw})
	page.Resize(screens["phone"][0], screens["phone"][1])

	for title, entry := range map[string]map[string]any{
		"Archive three": {"type": mutations.GmailArchiveOperation, "thread_ids": []any{"archive-1", "archive-2", "archive-3"}},
		"Read three":    {"type": mutations.GmailModifyThreadLabelsOperation, "thread_ids": []any{"read-1", "read-2", "read-3"}, "remove_labels": []any{"UNREAD"}},
	} {
		entry["account"], entry["reason"] = "user@example.com", "an example"
		proposal, err := service.ProposeMutation(ctx, mutations.ProposeMutationInput{Title: title, Reason: "an example", Mutations: []map[string]any{entry}})
		if err != nil {
			t.Fatal(err)
		}
		exp := time.Now().Add(time.Minute)
		page.Goto(cardPDWOrigin + mutations.InlineReviewPath + "/requests/" + proposal.RequestID + "?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + authSvc.SignInlineReview(proposal.RequestID, exp))
		do := func(what, expression string) {
			t.Helper()
			page.WaitFor(what, "(() => { "+frameHelpers+formHelpers+"return "+expression+"; })()")
		}
		kind := strings.ToLower(strings.Fields(title)[0])
		do("all three to run", "says('Approving runs all 3 changes.') && fits()")
		do("the second out", leave("Subject "+kind+"-2"))
		do("the third out", leave("Subject "+kind+"-3"))
		do("the third back", putBack("Subject "+kind+"-3"))
		do("two to run", "!!button('Approve 2') && says('Approving runs 2 of 3 changes. 1 is left out and does not run.')")
		page.NoProblems(title)
		do("the approval", settled+"press('Approve 2')")
		do("the confirmation", "press('Confirm approve 2 of 3: they run')")
		do("the end", "says('Approved. It runs shortly.')")
	}
}
