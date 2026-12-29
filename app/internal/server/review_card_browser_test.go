package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// The card page (webapp/card.go) as a chat on another site shows it, in a real
// browser: framed without the right to open windows, told what the chat's page
// is told and nothing more. PDW is the real mux; only the queue is a fake.

// framingHTML is the chat's page. It keeps every message the frame sends.
const framingHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Example Chat</title></head>
<body style="margin:8px">
<iframe title="card" sandbox="allow-scripts allow-forms allow-same-origin" src="__CARD__" style="width:100%;height:40px;border:0"></iframe>
<script>
const frame = document.querySelector("iframe");
const got = [];
addEventListener("message", (event) => {
  got.push({ origin: event.origin, ours: event.source === frame.contentWindow, data: event.data });
  if (event.data?.method === "ui/notifications/size-changed") frame.style.height = event.data.params.height + "px";
});
const sent = (method) => got.filter((m) => m.data?.method === method).map((m) => m.data.params);
</script></body></html>`

type framedCard struct {
	t     *testing.T
	store cardStore
	pdw   http.Handler
	page  *browsertest.Page
	// parents, when set, replaces the origins the card page is told to talk to.
	parents atomic.Pointer[string]
	// form, when set, answers for the edit form's code in PDW's place.
	form atomic.Pointer[http.HandlerFunc]
	// reads counts PDW's answers about a request.
	reads atomic.Int64
}

func openFramedCard(t *testing.T, open func(*testing.T, map[string]http.Handler) *browsertest.Page, requests ...mutations.Request) *framedCard {
	t.Helper()
	c := &framedCard{t: t, store: newCardStore(requests...)}
	c.pdw, _ = reviewCardMux(c.store)
	framing := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		switch r.URL.Path {
		case "/opaque": // a page with no origin of its own
			w.Header().Set("Content-Security-Policy", "sandbox allow-scripts")
		case "/nested": // the right page, with a frame that has none in between
			_, _ = io.WriteString(w, `<iframe sandbox="allow-scripts" src="/?id=`+r.URL.Query().Get("id")+`" style="width:100%;height:600px"></iframe>`)
			return
		case "/silent": // a page that does not say where it is
			w.Header().Set("Referrer-Policy", "no-referrer")
		}
		_, _ = io.WriteString(w, strings.Replace(framingHTML, "__CARD__", cardPDWOrigin+cardPath(r.URL.Query().Get("id")), 1))
	}
	c.page = open(t, map[string]http.Handler{
		"chat.example.org":  http.HandlerFunc(framing),
		"other.example.net": http.HandlerFunc(framing),
		"pdw.example.com": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if form := c.form.Load(); form != nil && strings.HasPrefix(r.URL.Path, "/app/mutation_editor-") {
				(*form)(w, r)
				return
			}
			parents := c.parents.Load()
			if parents == nil || !strings.HasSuffix(r.URL.Path, "/card") {
				c.pdw.ServeHTTP(w, r)
				if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, mutations.APIPath+"/requests/") {
					c.reads.Add(1)
				}
				return
			}
			rec := httptest.NewRecorder()
			c.pdw.ServeHTTP(rec, r)
			for name, values := range rec.Header() {
				w.Header()[name] = values
			}
			_, _ = io.WriteString(w, strings.Replace(rec.Body.String(), "[&#34;"+framingOrigin+"&#34;]", *parents, 1))
		}),
	})
	return c
}

func (c *framedCard) show(id string) {
	c.t.Helper()
	c.page.Goto(framingOrigin + "/?id=" + id)
}

const inCard = "(() => { if (!location.pathname.endsWith('/card')) return false; " + frameHelpers + `
const signIn = () => document.querySelector(".card-signin");
return `

func (c *framedCard) inFrame(what, expression string) {
	c.t.Helper()
	c.page.WaitForFrame(what, inCard+expression+"; })()")
}

func (c *framedCard) press(label string) {
	c.t.Helper()
	c.page.ActInFrame("a "+label+" button", inCard+"press("+strconv.Quote(label)+"); })()")
}

// click presses a button with the mouse until done holds in the card.
func (c *framedCard) click(label, done string) {
	c.t.Helper()
	c.clickOn(label, "button("+strconv.Quote(label)+")", done)
}

// clickOn brings an element of the card into the chat's window, scrolling the
// chat and never the card, and presses it with the mouse until done holds in the
// card: a browser ignores a press on another site's frame that has only just
// moved, and what was measured before a move is no longer where the element is.
func (c *framedCard) clickOn(what, element, done string) {
	c.t.Helper()
	pressed := time.Time{}
	c.page.Until(what+" to do its work", func() bool {
		at, waiting := c.page.FrameValue(what+" or what it does", inCard+`(() => {
			if (`+done+`) return "done";
			const el = `+element+`; if (!shown(el)) return null;
			const at = el.getBoundingClientRect();
			return at.top >= 0 && at.bottom <= innerHeight ? [at.left + at.width / 2, at.top + at.height / 2, el.contains(document.elementFromPoint(at.left + at.width / 2, at.top + at.height / 2))] : null;
		})(); })()`).([]any)
		if !waiting {
			return true
		}
		point, _ := c.page.Eval(fmt.Sprintf(`(() => {
			const y = () => frame.getBoundingClientRect().top + %[2]v;
			if (y() < 40 || y() > innerHeight - 40) scrollBy(0, y() - innerHeight / 2);
			return [frame.getBoundingClientRect().left + %[1]v, y()];
		})()`, at[0], at[1])).([]any)
		// The browser presses only what it has drawn, and it draws what is in view.
		if at[2] == true && time.Since(pressed) > 600*time.Millisecond {
			c.page.Click(point[0].(float64), point[1].(float64))
			pressed = time.Now()
		}
		return false
	})
}

func (c *framedCard) write(text string) {
	c.t.Helper()
	c.inFrame("the editor to take "+text, "write("+strconv.Quote(text)+")")
}

func (c *framedCard) signIn(token string) {
	c.t.Helper()
	c.inFrame("the sign-in", `(() => { const form = signIn(); if (!shown(form)) return false; form.querySelector("input").value = `+strconv.Quote(token)+`; return press("Sign in"); })()`)
}

// signedOut waits for the sign-in and fails if anything of the request shows.
func (c *framedCard) signedOut(message string) {
	c.t.Helper()
	c.inFrame("the sign-in alone", `shown(signIn()) && document.getElementById("card").children.length === 1 && says(`+strconv.Quote(message)+`) &&
		!says("draft") && !says("Friend") && !says("another-agent") && !editor() && !button("Approve") && !button("Reject") && !button("Edit")`)
}

// cardMessage is one message the chat's page has had.
type cardMessage struct {
	Origin string
	// Ours is whether the browser named the card's frame as the sender.
	Ours bool
	Data struct {
		JSONRPC string `json:"jsonrpc"`
		Method  string
		Params  map[string]any
		ID      any
	}
}

const sizeChanged = "ui/notifications/size-changed"

// problem says what is wrong with a message, "" when a card may send it. The
// card tells its height whenever that changes, so such a notice can come at any
// moment, even when the browser no longer ties it to the frame it came from.
// It still has to come from PDW, exact in shape and in bounds.
func (m cardMessage) problem() string {
	keys := []string{}
	for key := range m.Data.Params {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	want := map[string][]string{sizeChanged: {"height"}, "ui/open-link": {"url"}, "pdw/request-changed": {"id", "status"}}[m.Data.Method]
	if m.Origin != cardPDWOrigin || (!m.Ours && m.Data.Method != sizeChanged) || m.Data.JSONRPC != "2.0" || m.Data.ID != nil || want == nil || !slices.Equal(keys, want) {
		return fmt.Sprintf("unexpected message %+v", m)
	}
	if m.Data.Method == sizeChanged {
		if height, ok := m.Data.Params["height"].(float64); !ok || height < 40 || height > 1400 {
			return fmt.Sprintf("height %v", m.Data.Params["height"])
		}
	}
	return ""
}

// told returns the params of each message of one kind the chat has had, after
// checking everything it has had: from the card, exact in shape, in bounds.
func (c *framedCard) told(method string) []map[string]any {
	c.t.Helper()
	raw, _ := json.Marshal(c.page.Eval("got"))
	var messages []cardMessage
	if err := json.Unmarshal(raw, &messages); err != nil {
		c.t.Fatal(err)
	}
	var found []map[string]any
	for _, m := range messages {
		if problem := m.problem(); problem != "" {
			c.t.Error(problem)
		}
		if m.Data.Method == method {
			found = append(found, m.Data.Params)
		}
	}
	return found
}

func (c *framedCard) hears(id, status string) {
	c.t.Helper()
	c.page.WaitFor(id+" is "+status, "sent('pdw/request-changed').some((p) => p.id === "+strconv.Quote(id)+" && p.status === "+strconv.Quote(status)+")")
}

// look has the card ask PDW at once, as it does when its tab comes back into
// view, so a test need not sit through the card's own wait.
func (c *framedCard) look() {
	c.t.Helper()
	before := c.reads.Load()
	c.inFrame("the card to look", "(document.dispatchEvent(new Event('visibilitychange')), true)")
	c.page.Until("PDW's answer", func() bool { return c.reads.Load() > before })
}

// hearsNothing fails if the chat is told of a change, through the card's next
// look at PDW.
func (c *framedCard) hearsNothing() {
	c.t.Helper()
	c.look()
	c.page.Eval("new Promise((done) => setTimeout(done, 300))")
	if got := c.told("pdw/request-changed"); len(got) != 0 {
		c.t.Errorf("told of a change: %v", got)
	}
}

func (c *framedCard) hasHeight() {
	c.t.Helper()
	c.page.WaitFor("a height", "sent('ui/notifications/size-changed').length > 0")
	c.told("")
}

var screens = map[string][2]int{"laptop": {1280, 900}, "phone": {390, 844}}

// Signed out, the card is a sign-in and nothing else, the same for a request
// that exists and one that does not, and it does not take the keyboard. Then
// editing, approving and rejecting requests another caller filed all work, the
// chat hears of each, and the sign-in is still there after a reload.
func TestTheFramedCardDecidesInABrowser(t *testing.T) {
	t.Parallel()
	for screen, size := range screens {
		t.Run(screen, func(t *testing.T) {
			t.Parallel()
			requests := []mutations.Request{messageRequest("reject", "slack")}
			for _, kind := range cardKinds {
				requests = append(requests, messageRequest(kind, kind))
			}
			c := openFramedCard(t, browsertest.Open, requests...)
			c.page.Resize(size[0], size[1])
			for _, id := range []string{"unknown", "slack"} {
				c.show(id)
				c.signedOut("Sign in to PDW")
				c.hasHeight()
				c.inFrame("no focus", "document.activeElement === document.body && !document.querySelector('[autofocus]')")
				if c.page.Eval("document.activeElement === document.body") != true {
					t.Error("the card took the focus")
				}
			}
			before := len(c.told("ui/notifications/size-changed"))
			c.signIn(muxAPITestSecret)
			c.inFrame("the request", "typed() === 'First draft' && says('another-agent')")
			if after := c.told("ui/notifications/size-changed"); len(after) <= before {
				t.Error("no new height after the sign-in")
			}
			if changed := c.told("pdw/request-changed"); len(changed) != 0 {
				t.Errorf("said to have changed: %v", changed)
			}

			for _, kind := range cardKinds {
				c.show(kind) // a reload: no sign-in is asked for again
				c.inFrame(kind, "typed() === 'First draft'")
				c.press("Edit")
				c.inFrame("the editor to have the focus", "document.activeElement === editor()")
				c.write("Second draft")
				c.press(saveLabel(kind))
				c.inFrame("the save", "says('Saved changes.') && typed() === 'Second draft'")
				c.hears(kind, "pending_review")
				if got := savedText(c.store.get(kind)); got != "Second draft" || len(c.store.decided()) != 0 {
					t.Fatalf("saved %q, decided %v", got, c.store.decided())
				}
				c.write("Third draft")
				c.press("Save & Approve")
				c.press("Confirm save & approve: it runs")
				c.inFrame("the approval", "says('Approved. It runs shortly.')")
				c.hears(kind, "approved")
				if got := c.store.decided(); savedText(c.store.get(kind)) != "Third draft" || len(got) != 1 || got[0] != "approve "+kind+" by app:web-inline" {
					t.Fatalf("decisions = %v", got)
				}
				c.store.mu.Lock()
				c.store.decisions = nil
				c.store.mu.Unlock()
				c.told("")
			}

			c.show("reject")
			c.press("Reject")
			c.inFrame("the reason", "(() => { const r = document.querySelector('.inline-reject-reason'); if (!shown(r)) return false; r.value = 'not now'; return true; })()")
			c.press("Confirm reject")
			c.hears("reject", "rejected")
			if got := c.store.decided(); len(got) != 1 || got[0] != "reject reject by app:web-inline" {
				t.Fatalf("decisions = %v", got)
			}
			c.told("")

			c.show("unknown")
			c.inFrame("no such request", "says('PDW has no such request.')")
			c.page.NoProblems(screen)
		})
	}
}

// A height notice the browser does not tie to the card's frame is no surprise.
// Here it comes from a second card beside the first.
func TestAHeightNoticeIsExpectedAtAnyMomentInABrowser(t *testing.T) {
	t.Parallel()
	c := openFramedCard(t, browsertest.Open, messageRequest("req-1", "slack"))
	c.show("req-1")
	c.hasHeight()
	c.page.Eval("(() => { frame.after(frame.cloneNode()); })()")
	c.page.WaitFor("a height from elsewhere", "got.some((m) => !m.ours && m.data?.method === '"+sizeChanged+"')")
	c.told("")
}

// Only that notice is let through, and only when it is what a card sends.
func TestAnyOtherUnexpectedMessageIsAProblem(t *testing.T) {
	t.Parallel()
	const height, changed = `{"jsonrpc":"2.0","method":"ui/notifications/size-changed","params":{"height":683}}`, `{"jsonrpc":"2.0","method":"pdw/request-changed","params":{"id":"a","status":"approved"}}`
	const link = `{"jsonrpc":"2.0","method":"ui/open-link","params":{"url":"https://site.example.net/"}}`
	for _, tc := range []struct {
		name, origin string
		ours         bool
		data         string
		fine         bool
	}{
		{"a height", cardPDWOrigin, true, height, true},
		{"a height with no known frame", cardPDWOrigin, false, height, true},
		{"a change", cardPDWOrigin, true, changed, true},
		{"a link", cardPDWOrigin, true, link, true},
		{"a change with no known frame", cardPDWOrigin, false, changed, false},
		{"a link with no known frame", cardPDWOrigin, false, link, false},
		{"a height from another site", "https://other.example.net", false, height, false},
		{"a height from no site", "null", false, height, false},
		{"a height with an id", cardPDWOrigin, false, strings.Replace(height, `"method"`, `"id":1,"method"`, 1), false},
		{"a height and more", cardPDWOrigin, false, strings.Replace(height, `683`, `683,"width":1`, 1), false},
		{"a height out of bounds", cardPDWOrigin, false, strings.Replace(height, "683", "1401", 1), false},
		{"a height that is no number", cardPDWOrigin, true, strings.Replace(height, "683", `"683"`, 1), false},
		{"another protocol", cardPDWOrigin, true, strings.Replace(height, "2.0", "1.0", 1), false},
		{"another method", cardPDWOrigin, true, strings.Replace(height, "size-changed", "initialized", 1), false},
	} {
		m := cardMessage{Origin: tc.origin, Ours: tc.ours}
		if err := json.Unmarshal([]byte(tc.data), &m.Data); err != nil {
			t.Fatal(err)
		}
		if got := m.problem(); (got == "") != tc.fine {
			t.Errorf("%s: problem %q", tc.name, got)
		}
	}
}

// issue mints a token of scope, and returns it with a way to revoke it.
func (c *framedCard) issue(scope string) (token string, revoke func()) {
	c.t.Helper()
	admin := map[string]string{"Authorization": "Bearer admin:" + muxAPITestSecret, "Content-Type": "application/json"}
	rec := serve(c.pdw, http.MethodPost, "/api/auth/tokens", admin, `{"client_name":"card-test","scope":"`+scope+`","ttl":"30d"}`)
	var issued struct {
		Token string
		Info  struct{ ID string }
	}
	if json.Unmarshal(rec.Body.Bytes(), &issued) != nil || issued.Token == "" {
		c.t.Fatalf("issue: %d %s", rec.Code, rec.Body)
	}
	return issued.Token, func() {
		if got := serve(c.pdw, http.MethodDelete, "/api/auth/tokens/"+issued.Info.ID, admin, ""); got.Code != http.StatusOK {
			c.t.Fatalf("revoke: %d %s", got.Code, got.Body)
		}
	}
}

// A token PDW does not take decides nothing and shows nothing. One it stops
// taking brings the sign-in back, and what was typed is there after it.
func TestTheFramedCardKeepsTypedTextWhenItsSignInEndsInABrowser(t *testing.T) {
	t.Parallel()
	c := openFramedCard(t, browsertest.Open, messageRequest("wrong", "slack"), messageRequest("save", "email"), messageRequest("idle", "slack"), messageRequest("reader", "slack"))
	c.show("wrong")
	c.signIn("not-the-secret")
	c.signedOut("PDW refused this sign-in")

	// Refused while saving.
	token, revoke := c.issue("reviewer")
	c.show("save")
	c.signIn(token)
	c.write("Typed before the end")
	revoke()
	c.press("Save changes")
	c.signedOut("What you typed is kept.")
	c.signIn("still-wrong")
	c.signedOut("What you typed is kept.")
	c.signIn(muxAPITestSecret)
	c.inFrame("the typed text", "typed() === 'Typed before the end'")
	if got := savedText(c.store.get("save")); got != "First draft" {
		t.Fatalf("a refused token saved %q", got)
	}
	c.press("Save changes")
	c.page.Until("the save", func() bool { return savedText(c.store.get("save")) == "Typed before the end" })

	// Refused while nobody does anything; the request changes meanwhile.
	token, revoke = c.issue("reviewer")
	c.inFrame("no sign-in kept", "(localStorage.clear(), true)")
	c.show("idle")
	c.signIn(token)
	c.write("Mine")
	revoke()
	c.signedOut("What you typed is kept.")
	if _, err := c.store.edit("idle", "mut-1", func(p map[string]any) { p["text"] = "Theirs" }); err != nil {
		t.Fatal(err)
	}
	c.signIn(muxAPITestSecret)
	c.inFrame("the typed text and the news", "typed() === 'Mine' && says('changed elsewhere') && !!button('Drop my text and reload')")
	c.press("Save message changes")
	c.inFrame("the refusal", "typed() === 'Mine' && says('changed elsewhere')")
	if got := savedText(c.store.get("idle")); got != "Theirs" {
		t.Fatalf("the edit overwrote a newer one: %q", got)
	}
	c.press("Drop my text and reload")
	c.inFrame("the latest text", "typed() === 'Theirs'")

	// A token that may read but not review.
	token, _ = c.issue("full")
	c.inFrame("no sign-in kept", "(localStorage.clear(), true)")
	c.show("reader")
	c.signIn(token)
	c.press("Approve")
	c.press("Confirm approve: it runs")
	c.signedOut("PDW refused this sign-in")
	if got := c.store.decided(); len(got) != 0 {
		t.Fatalf("decisions = %v", got)
	}
	c.page.NoProblems("sign-in")
}

// A request changed or decided elsewhere leaves typed text where it is, and the
// chat is told of the decision. With nothing typed, the card follows.
func TestTheFramedCardFollowsWhatHappensElsewhereInABrowser(t *testing.T) {
	t.Parallel()
	c := openFramedCard(t, browsertest.Open, messageRequest("typed", "slack"), messageRequest("idle", "slack"))
	c.show("typed")
	c.signIn(muxAPITestSecret)
	c.write("Mine")
	c.store.set("typed", func(r *mutations.Request) { r.Status = "rejected" })
	// Nothing prompts this one: the card finds out by its own poll.
	c.inFrame("the news", "says('is now rejected') && says('not saved') && typed() === 'Mine'")
	c.inFrame("nothing left to press", "!button('Approve') && !button('Save & Approve') && !button('Save message changes')")
	c.hears("typed", "rejected")

	c.show("idle")
	c.inFrame("the request", "typed() === 'First draft'")
	c.hearsNothing()
	if _, err := c.store.edit("idle", "mut-1", func(p map[string]any) { p["text"] = "Theirs" }); err != nil {
		t.Fatal(err)
	}
	c.look()
	c.inFrame("the latest text", "typed() === 'Theirs'")
	c.hears("idle", "pending_review")
	c.store.set("idle", func(r *mutations.Request) { r.Status = "succeeded" })
	c.look()
	c.inFrame("the outcome", "says('is now succeeded') && !button('Approve')")
	c.hears("idle", "succeeded")
	if got := c.told("pdw/request-changed"); len(got) != 2 {
		t.Errorf("told of an edit and an outcome as %v", got)
	}

	// Already finished when the card opens: nothing has changed.
	c.show("idle")
	c.inFrame("the outcome", "says('is succeeded')")
	c.hearsNothing()
	c.page.NoProblems("elsewhere")
}

// A frame the setting does not name stays empty, and so does one with a page
// that has no origin anywhere around it. The card talks to the origin it was
// told to and to no other, and does not listen.
func TestOnlyTheConfiguredPageFramesTheCardInABrowser(t *testing.T) {
	t.Parallel()
	c := openFramedCard(t, browsertest.Open, messageRequest("req-1", "slack"))
	for _, address := range []string{"https://other.example.net/", framingOrigin + "/opaque", framingOrigin + "/nested"} {
		c.page.Goto(address + "?id=req-1")
		var refused []string
		c.page.Until("the refusal of "+address, func() bool {
			refused = append(refused, c.page.Problems()...)
			return strings.Contains(strings.Join(refused, "\n"), "frame-ancestors")
		})
		if strings.HasSuffix(address, "/nested") {
			continue
		}
		if got := c.page.Eval("got.length"); got != 0.0 {
			t.Errorf("%s heard %v messages", address, got)
		}
	}

	// A parent that hides its address is still the one trusted origin.
	c.page.Goto(framingOrigin + "/silent?id=req-1")
	c.hasHeight()

	// Told of another origin, the card shows but the page around it hears nothing.
	for _, parents := range []string{`[&#34;https://other.example.net&#34;]`, `[&#34;https://other.example.net&#34;,&#34;https://b.example.net&#34;]`, `[]`} {
		c.parents.Store(&parents)
		c.show("req-1")
		c.signedOut("Sign in to PDW")
		if got := c.page.Eval("new Promise((done) => setTimeout(() => done(got.length), 150))"); got != 0.0 {
			t.Errorf("a page that is not in %s heard %v messages", parents, got)
		}
	}
	two := `[&#34;https://other.example.net&#34;,&#34;` + framingOrigin + `&#34;]`
	c.parents.Store(&two)
	c.show("req-1")
	c.hasHeight()
	c.parents.Store(nil)

	c.show("req-1")
	c.signIn(muxAPITestSecret)
	c.inFrame("the request", "!!button('Approve')")
	c.page.Eval(`(() => { for (const data of [
		{ jsonrpc: "2.0", id: 1, method: "approve" }, { jsonrpc: "2.0", method: "pdw/approve", params: { id: "req-1" } },
		{ source: "pdw-mutation-review", requestId: "req-1", status: "approved", exp: "9999999999", sig: "x" },
	]) frame.contentWindow.postMessage(data, "*"); })()`)
	c.inFrame("the card unmoved", "!!button('Approve') && says('pending review')")
	if got := c.store.decided(); len(got) != 0 {
		t.Fatalf("decisions = %v", got)
	}
}

// The frame may open no window and save no file, so the chat is asked to open
// what is clicked, and only when it is a web address. A link in text being
// edited is text: a click places the cursor.
func TestLinksAndFilesInTheFramedCardInABrowser(t *testing.T) {
	t.Parallel()
	withLink := func(id, url string) mutations.Request {
		r := messageRequest(id, "slack")
		message := r.Mutations[0].Preview["slack_message"].(map[string]any)
		message["open"] = map[string]any{"url": url, "label": "Slack"}
		return r
	}
	email := func(id, status string) mutations.Request {
		r := messageRequest(id, "email")
		r.Status, r.Mutations[0].Status = status, status
		message := r.Mutations[0].Payload["message"].(map[string]any)
		message["body_html"] = `<div>First <a href="https://site.example.net/page">draft</a></div>`
		message["attachments"] = []any{map[string]any{"filename": "notes.pdf", "content_type": "application/pdf", "size_bytes": 3, "data_base64": "YWJj"}}
		return r
	}
	const permalink = "https://example.slack.com/archives/D1/p1700000000000100"
	c := openFramedCard(t, browsertest.Open, withLink("web", permalink), withLink("script", "javascript:alert(document.domain)"), email("open", "pending_review"), email("sent", "succeeded"))
	opened := func(want ...string) {
		t.Helper()
		// Long enough for a message already on its way.
		c.page.Eval("new Promise((done) => setTimeout(done, 200))")
		var got []string
		for _, params := range c.told("ui/open-link") {
			got = append(got, params["url"].(string))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("asked to open %q, want %q", got, want)
		}
	}
	const arrow = "(() => { const a = document.querySelector('a.slack-open'); if (!shown(a)) return false; "
	for screen, size := range screens {
		c.page.Resize(size[0], size[1])
		c.show("web")
		if c.page.FrameValue("the sign-in or the request", inCard+"shown(signIn()) ? 'sign-in' : editor() ? 'request' : null; })()") == "sign-in" {
			c.signIn(muxAPITestSecret)
		}
		c.page.ActInFrame("Slack's link", inCard+arrow+"a.click(); return true; })(); })()")
		c.page.WaitFor("the link", "sent('ui/open-link').length > 0")
		opened(permalink)
		// A click with a key held asks for a window too.
		c.page.ActInFrame("Slack's link", inCard+arrow+"a.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, ctrlKey: true })); return true; })(); })()")
		c.page.WaitFor("the link again", "sent('ui/open-link').length > 1")
		opened(permalink, permalink)

		c.show("script")
		c.page.ActInFrame("Slack's link", inCard+arrow+"if (a.protocol !== 'javascript:') return false; const click = new MouseEvent('click', { bubbles: true, cancelable: true }); a.dispatchEvent(click); return click.defaultPrevented; })(); })()")
		opened()

		for _, id := range []string{"open", "sent"} {
			c.show(id)
			c.page.ActInFrame("the file", inCard+"(() => { const b = [...document.querySelectorAll('.attachments button, .attachment-row button')].find((b) => b.textContent.startsWith('notes.pdf')); if (!shown(b)) return false; b.click(); return true; })(); })()")
			c.page.WaitFor("the request to be opened", "sent('ui/open-link').length > 0")
			opened(cardPDWOrigin + "/mutation-review/requests/" + id)
		}

		c.show("open")
		c.inFrame("the link to be followed by nothing", "(() => { const a = editor()?.querySelector('a[href]'); if (!shown(a)) return false; a.addEventListener('click', () => { self.clicked = true; }); return true; })()")
		c.clickOn("the link in the editor on a "+screen, "editor()?.querySelector('a[href]')",
			"self.clicked === true && document.activeElement === editor() && editor().querySelector('a').contains(getSelection().anchorNode)")
		opened()
	}
	c.page.NoProblems("links")
}

// With third-party cookies blocked, Chromium refuses the framed page its
// storage. The card still shows, says how high it is, takes a sign-in for as
// long as it is open, and offers PDW itself.
func TestTheFramedCardWorksWithoutStorageInABrowser(t *testing.T) {
	t.Parallel()
	c := openFramedCard(t, browsertest.OpenBlockingThirdPartyCookies, messageRequest("req-1", "slack"), messageRequest("req-2", "slack"))
	c.show("req-1")
	c.inFrame("storage to be refused by the browser itself", "(() => { try { window.localStorage; return false; } catch (err) { return err.name === 'SecurityError'; } })()")
	c.signedOut("this sign-in ends when the card reloads")
	c.hasHeight()
	openInPDW := func(id string) {
		t.Helper()
		c.inFrame("a way to PDW", "(() => { const a = [...document.querySelectorAll('a')].find((a) => a.textContent === 'Open in PDW'); if (!shown(a)) return false; a.click(); return true; })()")
		want := cardPDWOrigin + "/mutation-review/requests/" + id
		c.page.WaitFor("the link", "sent('ui/open-link').some((p) => p.url === "+strconv.Quote(want)+")")
	}
	openInPDW("req-1")
	c.signIn(muxAPITestSecret)
	c.write("Second draft")
	c.press("Save message changes")
	c.inFrame("the save", "says('Saved changes.')")
	c.press("Approve")
	c.press("Confirm approve: it runs")
	c.hears("req-1", "approved")
	if got := c.store.decided(); savedText(c.store.get("req-1")) != "Second draft" || len(got) != 1 || got[0] != "approve req-1 by app:web-inline" {
		t.Fatalf("decisions = %v", got)
	}
	c.told("")
	c.show("req-2")
	c.signedOut("Sign in to PDW")
	c.signIn(muxAPITestSecret)
	c.inFrame("the request", "!!button('Approve')")
	openInPDW("req-2")
	c.page.NoProblems("no storage")
}

// A request longer than a chat allows scrolls inside the card, and Approve,
// Edit and Reject can be pressed wherever it is scrolled to.
func TestALongRequestScrollsInsideTheFramedCardInABrowser(t *testing.T) {
	t.Parallel()
	long := messageRequest("long", "slack")
	long.Mutations = nil
	for i := range 40 {
		m := messageRequest("long", cardKinds[i%len(cardKinds)]).Mutations[0]
		m.ID = fmt.Sprintf("mut-%d", i+1)
		long.Mutations = append(long.Mutations, m)
	}
	long.MutationCount, long.PendingMutationCount = 40, 40
	for _, screen := range []string{"laptop", "phone"} {
		t.Run(screen, func(t *testing.T) {
			t.Parallel()
			c := openFramedCard(t, browsertest.Open, long)
			c.page.Resize(screens[screen][0], screens[screen][1])
			c.store.set("long", func(r *mutations.Request) { r.Status = mutations.StatusPendingReview })
			c.show("long")
			c.signIn(muxAPITestSecret)
			c.page.WaitFor("the greatest height", "frame.style.height === '1400px'")
			c.inFrame("a request that scrolls down, not sideways", `(() => {
				const page = document.documentElement;
				return innerHeight === 1400 && page.scrollHeight > 2 * innerHeight && page.scrollWidth <= innerWidth && !!button("Approve 40");
			})()`)
			for _, part := range []string{"0", "0.5", "1"} {
				scrolled := func() {
					c.inFrame("the card to scroll", "(() => { const end = document.documentElement.scrollHeight - innerHeight; scrollTo(0, "+part+" * end); return Math.abs(scrollY - "+part+" * end) < 2; })()")
				}
				scrolled()
				c.click("Approve 40", "!!button('Confirm approve all 40: they run')")
				c.click("Cancel", "!!button('Approve 40')")
				c.click("Reject", "!!button('Confirm reject')")
				c.click("Cancel", "!!button('Approve 40')")
				scrolled()
				c.click("Edit", "document.activeElement === editor()")
				c.inFrame("the first message in view", "editor().getBoundingClientRect().top >= 0 && editor().getBoundingClientRect().top < innerHeight")
				c.inFrame("nothing focused", "(document.activeElement.blur(), true)")
			}
			c.click("Approve 40", "!!button('Confirm approve all 40: they run')")
			c.click("Confirm approve all 40: they run", "says('Approved. It runs shortly.')")
			c.hears("long", "approved")
			c.told("")
			c.page.NoProblems("long")
		})
	}
}
