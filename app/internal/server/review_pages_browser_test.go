package server

import (
	"fmt"
	"net/http"
	"strconv"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// A request of many changes on the review card, in a real browser: every change
// can be reached, and what is typed on one page outlives the others.

// longRequest is count changes: conversations to archive, but for the first
// change and the thirtieth, which are messages and can be typed in.
func longRequest(id string, count int) mutations.Request {
	r := messageRequest(id, "slack")
	r.Title = "Example cleanup"
	for n := 2; n <= count; n++ {
		m := conversationChange(id, mutations.GmailArchiveOperation, n)
		if n == 30 {
			m = messageRequest(id, "slack").Mutations[0]
			m.ID, m.RequestIndex = "mut-30", 29
		}
		r.Mutations = append(r.Mutations, m)
	}
	r.MutationCount, r.PendingMutationCount = count, count
	return r
}

// conversationChange is change n of a request: the conversation "Example thread
// n." is what it is about.
func conversationChange(requestID, operation string, n int) mutations.Mutation {
	thread := fmt.Sprintf("thread-%d", n)
	return mutations.Mutation{
		ID: fmt.Sprintf("mut-%d", n), RequestID: requestID, RequestIndex: int64(n - 1), Status: mutations.StatusPendingReview, Revision: 1,
		Provider: "gmail", Operation: operation, Account: "user@example.com",
		Payload: map[string]any{"thread_ids": []any{thread}},
		Preview: map[string]any{"threads": []any{map[string]any{"thread_id": thread, "subject": fmt.Sprintf("Example thread %d.", n), "from_address": "sender@example.com", "message_count": 1}}},
	}
}

// reviewSurface is a request on one of the two pages that show it as a card.
type reviewSurface struct {
	store cardStore
	page  *browsertest.Page
	reviewScreen
}

// onEachCard runs a test on the review inside an MCP App and on the framed
// card, on a laptop and a phone.
func onEachCard(t *testing.T, request func() mutations.Request, test func(t *testing.T, s reviewSurface)) {
	for screen, size := range screens {
		for _, where := range []string{"chat", "card"} {
			t.Run(screen+" "+where, func(t *testing.T) {
				t.Parallel()
				r := request()
				var s reviewSurface
				var show func()
				here := "location.pathname.startsWith(" + strconv.Quote(mutations.InlineReviewPath) + ")"
				if where == "chat" {
					c := openChat(t, r)
					s.store, s.page, show = c.store, c.page, func() { c.show(r.ID) }
				} else {
					c := openFramedCard(t, browsertest.Open, r)
					s.store, s.page, show = c.store, c.page, func() { c.show(r.ID); c.signIn(muxAPITestSecret) }
					here = "location.pathname.endsWith('/card')"
				}
				in := func(expression string) string {
					return "(() => { if (!" + here + ") return false; " + frameHelpers + formHelpers + "return " + expression + "; })()"
				}
				s.act = func(what, expression string) { t.Helper(); s.page.ActInFrame(what, in(expression)) }
				s.see = func(what, expression string) { t.Helper(); s.page.WaitForFrame(what, in(expression)) }
				s.page.Resize(size[0], size[1])
				show()
				test(t, s)
				s.page.NoProblems(screen + " " + where)
			})
		}
	}
}

func TestEveryChangeOfALongRequestIsReachedOnTheCardInABrowser(t *testing.T) {
	t.Parallel()
	const count = 112
	onEachCard(t, func() mutations.Request { return longRequest("long", count) }, func(t *testing.T, s reviewSurface) {
		s.see("how many Approve runs", "says('Approving runs all 112 changes.') && !!button('Approve 112') && !button('← Previous') && !!button('Next →')")
		// Each surface has a page size of its own.
		where, _ := s.page.FrameValue("the first page", "document.querySelector('.inline-pager .pager-where')?.textContent ?? null").(string)
		size := map[string]int{"1 to 25 of 112": 25, "1 to 50 of 112": 50}[where]
		if size == 0 {
			t.Fatalf("the first page is %q", where)
		}
		s.act("an edit", "write('Typed on the first page')")
		s.act("a mark", "(self.sameDocument = true)")
		from := size + 1
		for ; from <= count; from += size {
			to := min(from+size-1, count)
			s.act("the next page", "press('Next →')")
			s.see(fmt.Sprintf("changes %d to %d", from, to), fmt.Sprintf(
				"says('%d to %d of %d') && says('Example thread %d.') && !says('Example thread 2.') && !!button('Save & Approve %d') && says('Approving runs all %d changes.') && fits()", from, to, count, to, count, count))
			s.see("where the unsaved text is", fmt.Sprintf("says('Not saved yet: what you typed on 1 to %d.')", size))
			s.page.NoProblems(fmt.Sprintf("changes from %d", from))
		}
		s.see("no page after the last", "!button('Next →') && !!button('← Previous')")
		for from -= 2 * size; from > 0; from -= size {
			s.act("the page before", "press('← Previous')")
			s.see(fmt.Sprintf("changes from %d", from), fmt.Sprintf("says('%d to %d of ')", from, from+size-1))
		}
		s.see("the text as it was typed", "self.sameDocument === true && typed() === 'Typed on the first page' && !says('Not saved yet')")
		if got := s.store.get("long").Revision; got != 1 {
			t.Fatalf("paging changed the request: revision %d", got)
		}

		// Approving saves what is typed on a page that is not on show.
		s.act("the next page", "press('Next →')")
		s.see("it", fmt.Sprintf("says('Example thread %d.')", size+1))
		s.act("the approval", "press('Save & Approve 112')")
		s.act("the confirmation", "press('Confirm save & approve all 112: they run')")
		s.see("the approval", "says('Approved. It runs shortly.')")
		if got := s.store.get("long"); savedText(got) != "Typed on the first page" || len(s.store.decided()) != 1 {
			t.Errorf("approved %q, %v", savedText(got), s.store.decided())
		}
	})
}

// A page is read at the revision on show. When the request has moved on, its
// pages are never mixed: typed text stays, to copy, and the card reloads.
func TestAPageOfAChangedRequestIsNotMixedInABrowser(t *testing.T) {
	t.Parallel()
	onEachCard(t, func() mutations.Request { return longRequest("long", 60) }, func(t *testing.T, s reviewSurface) {
		s.act("an edit", "write('Mine')")
		s.store.set("long", func(r *mutations.Request) { r.Revision++ })
		s.act("the next page", "press('Next →')")
		s.see("the news", "says('changed elsewhere') && typed() === 'Mine' && !!button('Drop my text and reload')")
		s.act("the reload", "press('Drop my text and reload')")
		s.see("the latest", "typed() === 'First draft' && !says('changed elsewhere')")
		s.act("the next page", "press('Next →')")
		s.see("it", "says(' of 60') && !button('Next →') || says('26 to 50 of 60')")
	})
}

// The page the reviewer is on is the one a renewed link brings back.
func TestARenewedLinkKeepsThePageInABrowser(t *testing.T) {
	t.Parallel()
	c := openChat(t, longRequest("long", 60))
	c.showOneMinuteLink("long")
	c.press("Next →")
	c.inFrame("the second page", "says('26 to 50 of 60')")
	c.inFrame("a mark", "(self.sameDocument = true)")
	c.renew()
	c.inFrame("the second page of a new document", "self.sameDocument !== true && says('26 to 50 of 60') && linkEnds() > Date.now() / 1000 + 300")
}

// Reading a page takes the request's own live link, and PDW's origin or a
// frame's, like every other call the card makes.
func TestAPageOfChangesNeedsTheReviewLink(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, longRequest("long", 60), messageRequest("req-1", "slack"))
	tokens := reviewSignIn(t, pdw)
	status, _ := reviewStatus(t, pdw, tokens.Access, "long")
	path, signed := signedLink(t, status.InlineURL)
	other, _ := reviewStatus(t, pdw, tokens.Access, "req-1")
	_, otherLink := signedLink(t, other.InlineURL)
	for name, got := range map[string]int{
		"no link":           postForm(pdw, path+"/page", "null", with(signed, "sig", "")).Code,
		"another's link":    postForm(pdw, path+"/page", "null", otherLink).Code,
		"another site":      postForm(pdw, path+"/page", "https://other.example.com", signed).Code,
		"no origin":         postForm(pdw, path+"/page", "", signed).Code,
		"a connector token": serve(pdw, http.MethodPost, path+"/page", map[string]string{"Authorization": "Bearer " + tokens.Access, "Origin": "null"}, "").Code,
	} {
		if got != http.StatusForbidden {
			t.Errorf("%s: %d", name, got)
		}
	}
	for _, offset := range []string{"-1", "x"} {
		if got := postForm(pdw, path+"/page", "null", with(signed, "offset", offset)); got.Code != http.StatusBadRequest {
			t.Errorf("offset %s: %d", offset, got.Code)
		}
	}
	if got := postForm(pdw, path+"/page", "null", with(signed, "offset", "50")); got.Code != http.StatusOK || got.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("the last page: %d %v", got.Code, got.Header())
	}
}
