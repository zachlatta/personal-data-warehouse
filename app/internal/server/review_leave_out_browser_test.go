package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// Leaving single changes out of a request on the review card, and putting them
// back, in a real browser.

// mixedRequest is two conversations to archive, two to mark as read, one
// message and one contact.
func mixedRequest() mutations.Request {
	r := messageRequest("mixed", "slack")
	r.Title = "Example cleanup"
	for n := 2; n <= 5; n++ {
		m := conversationChange("mixed", mutations.GmailArchiveOperation, n)
		if n > 3 {
			m = conversationChange("mixed", mutations.GmailModifyThreadLabelsOperation, n)
			m.Payload["remove_labels"] = []any{"UNREAD"}
		}
		r.Mutations = append(r.Mutations, m)
	}
	contact := formKindNamed("contact").request("mixed").Mutations[0]
	contact.ID, contact.RequestIndex = "mut-6", 5
	r.Mutations = append(r.Mutations, contact)
	r.MutationCount, r.PendingMutationCount = len(r.Mutations), len(r.Mutations)
	return r
}

// leftOut is the changes of a request that would not run, by id.
func leftOut(r mutations.Request) []string {
	out := []string{}
	for _, m := range r.Mutations {
		if m.Status != mutations.StatusPendingReview {
			out = append(out, m.ID)
		}
	}
	return out
}

// The card takes no press while it sends the last one: a script's would be lost.
const settled = "!document.querySelector('.box').inert && "

func leave(change string) string   { return settled + tick("Leave out "+change) }
func putBack(change string) string { return settled + tick("Put back "+change) }

func TestChangesAreLeftOutAndPutBackOnTheCardInABrowser(t *testing.T) {
	t.Parallel()
	onEachCard(t, mixedRequest, func(t *testing.T, s reviewSurface) {
		holds := func(want ...string) {
			t.Helper()
			s.page.Until(fmt.Sprintf("%v left out", want), func() bool { return slices.Equal(leftOut(s.store.get("mixed")), want) })
		}
		s.see("everything to run", "says('Approving runs all 6 changes.') && !!button('Approve 6') && fits()")
		// Every kind can be left out, one conversation of several too.
		s.act("a conversation to archive", leave("Example thread 2."))
		holds("mut-2")
		s.see("it to be left out", "says('Approving runs 5 of 6 changes. 1 is left out and does not run.') && !!button('Approve 5') && says('Archive 1 Gmail thread') && !!field('Put back Example thread 2.') && !!field('Leave out Example thread 3.')")
		s.act("a conversation to mark as read", leave("Example thread 5."))
		holds("mut-2", "mut-5")
		s.act("the message", leave("slack.send_message"))
		holds("mut-1", "mut-2", "mut-5")
		s.see("the message to be out of reach", "!editor() && says('Approving runs 3 of 6 changes. 3 are left out and do not run.') && !!button('Approve 3') && fits()")
		s.page.NoProblems("three left out")
		s.act("the contact", leave("Example contact"))
		holds("mut-1", "mut-2", "mut-5", "mut-6")

		// One has to be left: which is said, and there is no button for it.
		s.act("one more", leave("Example thread 3."))
		holds("mut-1", "mut-2", "mut-3", "mut-5", "mut-6")
		s.see("the last to stay", "says('Approving runs 1 of 6 changes.') && says('The last change cannot be left out. To run none of them, press Reject.') && field('Leave out Example thread 4.').disabled")
		s.page.NoProblems("one left")

		// Back in, a change is as it was, with its editor.
		s.act("the message back", putBack("slack.send_message"))
		holds("mut-2", "mut-3", "mut-5", "mut-6")
		s.see("its text", "typed() === 'First draft' && !!button('Approve 2') && !says('The last change')")
		s.act("a thread back", putBack("Example thread 3."))
		holds("mut-2", "mut-5", "mut-6")

		// Text that is not saved is never dropped by leaving its change out.
		s.act("an edit", "write('Second draft')")
		s.act("the message out", leave("slack.send_message"))
		s.see("why not", "says('Save or revert what you typed in this change before you leave it out.') && typed() === 'Second draft' && !!document.querySelector('.mut [role=status] .error')")
		s.act("another out", leave("Example thread 3."))
		holds("mut-2", "mut-3", "mut-5", "mut-6")
		s.see("the text still there", "typed() === 'Second draft' && !!button('Save & Approve 2')")

		s.act("the approval", "press('Save & Approve 2')")
		s.act("the confirmation", "press('Confirm save & approve 2 of 6: they run')")
		s.see("the approval, and what was left out", "says('Approved. It runs shortly.') && says('removed during review') && !field('Put back Example thread 2.')")
		if got := s.store.get("mixed"); got.Status != "approved" || savedText(got) != "Second draft" {
			t.Errorf("%s with %q", got.Status, savedText(got))
		}
	})
}

// A card that is behind changes nothing: it says so, and shows the request as
// it is now before anything can be left out, put back or approved.
func TestACardThatIsBehindLeavesNothingOutInABrowser(t *testing.T) {
	t.Parallel()
	c := openChat(t, mixedRequest())
	act := func(what, expression string) {
		t.Helper()
		c.page.ActInFrame(what, "(() => { if (!location.pathname.startsWith("+strconv.Quote(mutations.InlineReviewPath)+")) return false; "+frameHelpers+formHelpers+"return "+expression+"; })()")
	}
	elsewhere := func() {
		c.store.set("mixed", func(r *mutations.Request) {
			r.Mutations = slices.Clone(r.Mutations)
			r.Mutations[4].Status, r.Mutations[4].Error = "rejected", "removed during review"
			r.PendingMutationCount = 5
			r.Revision++
		})
	}
	c.show("mixed")
	elsewhere()
	act("one to leave out", leave("Example thread 2."))
	c.inFrame("the news, beside what was pressed", "says('This request was changed elsewhere, so nothing was sent.') && [...document.querySelectorAll('.leave-row [role=status] button')].some((b) => b.textContent === 'Reload latest' && shown(b))")
	c.inFrame("it in view", "(document.querySelector('.leave-row [role=status]').scrollIntoView({ block: 'center' }), true)")
	c.page.NoProblems("a stale card")
	if got := leftOut(c.store.get("mixed")); !slices.Equal(got, []string{"mut-5"}) {
		t.Fatalf("a card that was behind left out %v", got)
	}
	c.press("Reload latest")
	c.inFrame("the request as it is", "!!button('Approve 5')")

	elsewhere()
	c.press("Approve 5")
	c.press("Confirm approve 5 of 6: they run")
	c.inFrame("the news", "says('This request was changed elsewhere, so nothing was sent.')")
	if len(c.store.decided()) != 0 {
		t.Fatalf("approved a version that was not on show: %v", c.store.decided())
	}
}

// On the link's own route, leaving out, putting back and approving each take the
// request's own live link, a frame's or PDW's origin and the revision on show.
func TestLeavingOutNeedsTheLinkTheOriginAndTheRevision(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, mixedRequest(), messageRequest("req-1", "slack"))
	tokens := reviewSignIn(t, pdw)
	status, _ := reviewStatus(t, pdw, tokens.Access, "mixed")
	path, signed := signedLink(t, status.InlineURL)
	other, _ := reviewStatus(t, pdw, tokens.Access, "req-1")
	_, otherLink := signedLink(t, other.InlineURL)
	remove, restore := path+"/mutations/mut-2/remove", path+"/mutations/mut-2/restore"
	first := with(signed, "expected_revision", "1")
	for _, route := range []string{remove, restore, path + "/approve"} {
		for name, got := range map[string][2]int{
			"no link":        {postForm(pdw, route, "null", with(first, "sig", "")).Code, http.StatusForbidden},
			"another's link": {postForm(pdw, route, "null", with(otherLink, "expected_revision", "1")).Code, http.StatusForbidden},
			"another site":   {postForm(pdw, route, "https://other.example.com", first).Code, http.StatusForbidden},
			"no revision":    {postForm(pdw, route, "null", signed).Code, http.StatusBadRequest},
			"an odd one":     {postForm(pdw, route, "null", with(signed, "expected_revision", "x")).Code, http.StatusBadRequest},
			"an older one":   {postForm(pdw, route, "null", with(signed, "expected_revision", "7")).Code, http.StatusConflict},
		} {
			if got[0] != got[1] {
				t.Errorf("%s, %s: %d, want %d", route, name, got[0], got[1])
			}
		}
	}
	if got := pdw.store.get("mixed"); got.Revision != 1 || len(leftOut(got)) != 0 || len(pdw.store.decided()) != 0 {
		t.Fatalf("a refused call changed the request: revision %d, %v, %v", got.Revision, leftOut(got), pdw.store.decided())
	}

	var answer struct {
		Mutation struct{ ID, Status string }
		Revision int64
		Status   string
		Pending  int `json:"pending_mutation_count"`
	}
	read := func(route, revision string) {
		t.Helper()
		rec := postForm(pdw, route, "null", with(signed, "expected_revision", revision))
		if err := json.Unmarshal(rec.Body.Bytes(), &answer); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", route, rec.Code, rec.Body)
		}
	}
	read(remove, "1")
	if answer.Mutation.ID != "mut-2" || answer.Mutation.Status != "rejected" || answer.Revision != 2 || answer.Pending != 5 {
		t.Errorf("left out: %+v", answer)
	}
	read(restore, "2")
	if answer.Mutation.Status != "pending_review" || answer.Revision != 3 || answer.Pending != 6 || answer.Status != "pending_review" {
		t.Errorf("put back: %+v", answer)
	}
	grant := pdw.onlyGrant().ID
	if want := []string{"remove mut-2 by app:inline:grant:" + grant, "restore mut-2 by app:inline:grant:" + grant}; !slices.Equal(*pdw.store.edits, want) {
		t.Errorf("recorded %v, want %v", *pdw.store.edits, want)
	}
}

// No agent leaves a change out: there is no tool for it, and what an agent's
// token gets on the routes is a refusal (TestOnlyAReviewSessionEditsARequest).
func TestNoToolLeavesAChangeOut(t *testing.T) {
	t.Parallel()
	store := newCardStore(mixedRequest())
	srv := newMCPAppsTestServer(t, store)
	agent := oauthAccessToken(t, srv)
	var listed struct{ Tools []struct{ Name string } }
	if err := json.Unmarshal(mcpRPC(t, srv, agent, "tools/list", map[string]any{}), &listed); err != nil {
		t.Fatal(err)
	}
	about := []string{}
	for _, tool := range listed.Tools {
		if strings.Contains(tool.Name, "mutation") {
			about = append(about, tool.Name)
		}
	}
	slices.Sort(about)
	if want := []string{"cancel_mutation", "mutation_review_status", "propose_mutation", "propose_mutation_help", "withdraw_mutation"}; !slices.Equal(about, want) {
		t.Errorf("the tools about mutations are %v, want %v: none may leave a change out or put one back", about, want)
	}
	for _, action := range []string{"remove", "restore"} {
		rec := serve(srv.Config.Handler, http.MethodPost, mutations.APIPath+"/requests/mixed/mutations/mut-2/"+action, map[string]string{"Authorization": "Bearer " + agent}, "{}")
		if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusForbidden {
			t.Errorf("%s with an agent's token: %d", action, rec.Code)
		}
	}
	if got := leftOut(store.get("mixed")); len(got) != 0 {
		t.Errorf("an agent left out %v", got)
	}
}
