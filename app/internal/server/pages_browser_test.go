package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// A one-pixel PNG.
const pixelPNG = "\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\rIDATx\x9cc\xf8\xff\xff?\x00\x05\xfe\x02\xfe\xa7\x9a\xa0\xa0\x00\x00\x00\x00IEND\xaeB`\x82"

// otherSites stands in for every site PDW's pages load something from, and
// remembers what was asked for and with which Referer.
type otherSites struct {
	mu   sync.Mutex
	seen map[string]string
}

func (o *otherSites) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	o.seen[r.Host+r.URL.Path] = r.Referer()
	o.mu.Unlock()
	if strings.HasSuffix(r.URL.Path, ".mp4") {
		w.Header().Set("Content-Type", "video/mp4")
		return
	}
	if r.Host == "www.youtube.com" || r.Host == "player.vimeo.com" {
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, "<!doctype html><p id=player>player</p>")
		return
	}
	w.Header().Set("Content-Type", "image/png")
	_, _ = io.WriteString(w, pixelPNG)
}

func (o *otherSites) asked(address string) (referer string, ok bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	referer, ok = o.seen[address]
	return referer, ok
}

// browserStore is a review queue with an email still to decide, which carries
// what real mail does: its own styles, remote pictures and a file.
type browserStore struct{ *appsMutationStore }

func (s browserStore) ListRequests(context.Context, mutations.RequestFilter) ([]mutations.Request, error) {
	return []mutations.Request{s.requests["req-1"]}, nil
}

func newBrowserStore() browserStore {
	mail := func(name string) string {
		return `<style>p { color: green }</style><p style="font-weight:bold">` + name + `</p>` +
			`<img src="https://mail.example.com/` + name + `.png"><img src="http://plain.example.com/` + name + `.png"><img src="data:image/gif;base64,R0lGODlhAQABAAAAACw=">`
	}
	email := func(id, status string) mutations.Request {
		return mutations.Request{
			ID: id, Status: status, Title: "Example email", RequestedBy: "example-agent", RequestedByTokenID: "tok-1", Revision: 1, MutationCount: 1,
			Mutations: []mutations.Mutation{{
				ID: "mut-1", Provider: "gmail", Operation: mutations.GmailSendEmailOperation, Account: "user@example.com", Status: status,
				Payload: map[string]any{"delivery_mode": "send", "message": map[string]any{
					"to": []any{"friend@example.com"}, "subject": "Example subject", "body_text": "Hello", "body_html": mail(id + "-body"), "reply_to_thread_id": "thread-1",
					"attachments": []any{map[string]any{"filename": "example.txt", "content_type": "text/plain", "data_base64": base64.StdEncoding.EncodeToString([]byte(id + " file"))}},
				}},
				Preview: map[string]any{"reply_threads": []any{map[string]any{"thread_id": "thread-1", "subject": "Example subject", "message_count": 2, "messages": []any{
					map[string]any{"message_id": "m0", "from_name": "Friend", "from_address": "friend@example.com", "body_html": mail(id + "-older"), "preview_text": "hello", "internal_date": "2026-01-01T10:00:00Z"},
					map[string]any{"message_id": "m1", "from_name": "Friend", "from_address": "friend@example.com", "body_html": mail(id+"-thread") + `<div class="gmail_quote">` + mail(id+"-quote") + `</div>`, "preview_text": "hi", "internal_date": "2026-01-02T10:00:00Z"},
				}}}},
			}},
		}
	}
	return browserStore{&appsMutationStore{requests: map[string]mutations.Request{
		"req-1": email("req-1", mutations.StatusPendingReview),
		"req-2": email("req-2", "rejected"),
	}}}
}

// browserAPI answers the reads that need a database with fixtures; every page,
// asset and header, and the rest of the API, is the real app's.
func browserAPI(app http.Handler) http.Handler {
	event := map[string]any{
		"adapter": "example", "event_id": "e1", "source": "gmail", "kind": "email", "priority": "direct", "title": "Example event",
		"occurred_at": "2026-01-02T10:00:00Z", "actor": "Friend", "snippet": "hello", "metadata": map[string]any{},
	}
	card := func(id, title string, more map[string]any) map[string]any {
		item := map[string]any{"item_id": id, "source": "example", "key": id, "title": title, "links": []any{}, "media": []any{}, "tags": []any{}, "engagement": map[string]any{}, "created_at": "2026-01-02T10:00:00Z"}
		for name, value := range more {
			item[name] = value
		}
		return item
	}
	answers := map[string]any{
		"/api/timeline":         map[string]any{"items": []any{event}, "total": 1},
		"/api/timeline/sources": map[string]any{"sources": []any{}, "adapters": []any{}},
		"/api/timeline/item": map[string]any{"item": event, "source_row": map[string]any{"id": 1},
			"item_media": map[string]any{"media_kind": "image", "media_url": "https://media.example.com/timeline.png", "filename": "example.png"},
			"children": map[string]any{
				"attachments": []any{
					map[string]any{"media_kind": "audio", "media_url": "https://media.example.com/sound.mp4", "filename": "sound"},
					map[string]any{"media_kind": "video", "media_url": "https://media.example.com/film.mp4", "filename": "film"},
				},
			}},
		"/api/tools/search": map[string]any{"data": map[string]any{"rows": []any{map[string]any{"ref": "example:e1", "source": "gmail", "priority": "direct", "title": "Example hit", "text": "hello", "occurred_at": "2026-01-02T10:00:00Z", "score": 0.5}}}},
		"/api/feed": map[string]any{"items": []any{
			card("article", "Example article", map[string]any{"url": "https://news.example.com/story", "image_url": "http://plain.example.com/card.png"}),
			card("youtube", "Example player", map[string]any{"url": "https://www.youtube.com/watch?v=abcdefghijk"}),
			card("vimeo", "Example film", map[string]any{"url": "https://vimeo.com/12345678", "image_url": "https://media.example.com/film.png"}),
			card("file", "Example clip", map[string]any{"media": []any{map[string]any{"type": "video", "url": "https://media.example.com/clip.mp4", "thumbnail_url": "https://media.example.com/clip.png"}}}),
		}, "saved": []any{}},
		"/api/feed/events":  map[string]any{},
		"/api/feed/article": map[string]any{"url": "https://news.example.com/story", "title": "Example article", "words": 3, "image_url": "https://media.example.com/lead.png", "html": `<p style="color:green">Example words</p><img src="http://plain.example.com/article.png"><p><a href="https://news.example.com/next">Next</a></p>`},
		"/api/notifications": map[string]any{"enabled": true, "status": "ok", "web_public_key": "", "events": []any{map[string]any{
			"source": "gmail", "priority": "direct", "created_at": "2026-01-02T10:00:00Z", "preview": map[string]any{"title": "Example alert", "body": "hello", "icon": "/app/notification-icons/gmail.png"},
		}}},
		"/api/notifications/devices": map[string]any{"devices": []any{}},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer, ok := answers[r.URL.Path]
		if !ok || r.Header.Get("Authorization") != "Bearer "+clientOf(r)+":"+muxAPITestSecret {
			app.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(answer)
	})
}

func clientOf(r *http.Request) string { return r.Header.Get("X-PDW-Client") }

func js(value string) string { return strconv.Quote(value) }

func hasText(text string) string { return "document.body.innerText.includes(" + js(text) + ")" }

// play presses the play button of a feed card and waits for its player to ask for
// address. It brings the card into view first, as a person must: the feed stops a
// player that is off screen on the next frame, which can come before the request.
func play(page *browsertest.Page, sites *otherSites, id, address string) {
	card := "document.querySelector('[data-id=" + id + "]')"
	button := card + ".querySelector('.fposter')"
	page.WaitFor("the play button of "+id, "!!"+card+" && !!"+button)
	page.Eval(button + ".scrollIntoView({ block: 'center' }); " + button + ".click()")
	page.Until("the player of "+id, func() bool { _, ok := sites.asked(address); return ok })
	page.WaitFor("the player of "+id+" in its card", "!!"+card+".querySelector('iframe')")
}

var bundledScript = regexp.MustCompile(`^/app/[a-z_]+-[A-Z0-9]{8}\.js$`)

// runsTheBundle fails the test unless the page's scripts, view included, are the
// minified bundles a browser gets in production, preloaded by the shell.
func runsTheBundle(t *testing.T, page *browsertest.Page, view string) {
	t.Helper()
	list := func(expression string) []string {
		joined, _ := page.Eval("[" + expression + "].join(' ')").(string)
		return strings.Fields(joined)
	}
	scripts := list("...new Set(performance.getEntriesByType('resource').map((r) => new URL(r.name)).filter((u) => u.pathname.endsWith('.js')).map((u) => u.pathname))")
	for _, script := range scripts {
		if !bundledScript.MatchString(script) {
			t.Errorf("%s ran %s, which is not a bundle", view, script)
		}
	}
	if !slices.ContainsFunc(scripts, func(s string) bool { return strings.HasPrefix(s, "/app/"+view+"-") }) {
		t.Errorf("the bundle of %s is not among the scripts %q", view, scripts)
	}
	preloaded := list("...[...document.querySelectorAll('link[rel=modulepreload]')].map((l) => l.getAttribute('href'))")
	for _, script := range scripts {
		if !slices.Contains(preloaded, script) {
			t.Errorf("%s ran %s without preloading it; it preloads %q", view, script, preloaded)
		}
	}
}

// Every page works under its policy on every host, with nothing refused: sign
// in, each tab, the pictures, frames and players inside them, and consent
// through to the connector's own site.
func TestPagesWorkUnderTheirPolicyInABrowser(t *testing.T) {
	t.Parallel()
	store := newBrowserStore()
	mux, _, _ := newPageTestMux(store)
	app := browserAPI(mux)
	sites := &otherSites{seen: map[string]string{}}
	loaded := func(address string) func() bool {
		return func() bool { _, ok := sites.asked(address); return ok }
	}
	// The connector's callback sends the browser on, as real ones do.
	connector := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/callback" {
			http.Redirect(w, r, "https://app.connector.example.com/done?"+r.URL.RawQuery, http.StatusFound)
			return
		}
		_, _ = io.WriteString(w, "connected")
	})
	page := browsertest.Open(t, map[string]http.Handler{
		pageTestHosts[0]: app, pageTestHosts[1]: app,
		"connector.example.com": connector, "app.connector.example.com": connector,
		"mail.example.com": sites, "plain.example.com": sites, "media.example.com": sites,
		"www.youtube.com": sites, "i.ytimg.com": sites, "player.vimeo.com": sites,
	})

	for _, host := range pageTestHosts {
		origin := "https://" + host
		sites.mu.Lock()
		clear(sites.seen)
		sites.mu.Unlock()

		page.Goto(origin + "/")
		page.WaitFor("the front page", hasText("Personal Data Warehouse app"))
		page.NoProblems(host + " /")

		// Sign in: a wrong secret is refused in place, the right one opens the app.
		page.Goto(origin + "/timeline")
		signIn := func(secret string) {
			page.Eval("document.getElementById('gatetoken').value = " + js(secret) + "; document.querySelector('#gateform button').click()")
		}
		page.WaitFor("the sign-in form", "document.getElementById('gate').classList.contains('open')")
		signIn("wrong")
		page.WaitFor("the refusal", "getComputedStyle(document.getElementById('gatebad')).display === 'block'")
		signIn(muxAPITestSecret)
		page.WaitFor("the timeline", hasText("Example event")+" && !document.getElementById('gate').classList.contains('open')")
		page.NoProblems(host + " sign-in")

		page.Goto(origin + "/timeline/example/e1")
		page.WaitFor("the event's picture", "[...document.querySelectorAll('#dbody img')].some((i) => i.naturalWidth > 0) && !!document.querySelector('#dbody audio') && !!document.querySelector('#dbody video')")
		page.Eval("document.querySelectorAll('#dbody audio, #dbody video').forEach((m) => m.load())")
		page.NoProblems(host + " timeline item")

		page.Goto(origin + "/search")
		page.WaitFor("the search box", "!!document.getElementById('sq')")
		page.Eval("document.getElementById('sq').value = 'example'; document.getElementById('sform').requestSubmit()")
		page.WaitFor("a hit", hasText("Example hit"))
		page.NoProblems(host + " search")

		page.Goto(origin + "/mutation-review")
		page.WaitFor("the queue", hasText("Example email"))
		for _, id := range []string{"req-1", "req-2"} {
			page.Goto(origin + "/mutation-review/requests/" + id)
			page.WaitFor("the email's thread", "!!document.querySelector('.gmsg')")
			if id == "req-1" {
				// Whatever is decided on is there when Approve is.
				page.WaitFor("Approve", "[...document.querySelectorAll('.decision-dock button')].some((b) => b.textContent.startsWith('Approve'))")
				if whole := page.Eval("document.querySelector('.editor').innerText.includes('req-1-body') && [...document.querySelectorAll('input')].some((i) => i.value === 'friend@example.com') && " + hasText("example.txt") + " && document.querySelectorAll('.gmsg').length === 2"); whole != true {
					t.Errorf("%s: Approve is offered without the whole email", host)
				}
			}
			for _, part := range []string{"-older", "-quote"} {
				if _, early := sites.asked("mail.example.com/" + id + part + ".png"); early {
					t.Errorf("%s: %s loaded %s, which nobody opened", host, id, part)
				}
			}
			// Opening a message draws it, and the quote inside it to open in turn.
			page.WaitFor("every part of the thread", "document.querySelectorAll('details:not([open])').forEach((d) => { d.open = true; }), document.querySelectorAll('.gmsg iframe').length === 3")
			page.Until("the pictures in the email thread", loaded("mail.example.com/"+id+"-thread.png"))
			page.Until("the pictures in the older message", loaded("mail.example.com/"+id+"-older.png"))
			page.Until("the pictures in what the thread quotes", loaded("mail.example.com/"+id+"-quote.png"))
			if got := page.Eval("performance.getEntriesByType('resource').filter((r) => r.name.includes('/mutations/mut-1/thread-message?')).length"); got != 2.0 {
				t.Errorf("%s: the thread of %s took %v reads to open, want one for the older message and one for the quote", host, id, got)
			}
			page.Until("the http: pictures in the email thread", loaded("plain.example.com/"+id+"-thread.png"))
			// A file's bytes are read when it is opened, then saved from a blob: address.
			const openFile = "[...document.querySelectorAll('.attachment-row button')].find((b) => b.textContent.startsWith('example.txt'))"
			page.WaitFor("the email's file", "!!"+openFile)
			page.Eval(openFile + ".click()")
			if got := page.Downloaded("example.txt"); got != id+" file" {
				t.Errorf("%s: the file of %s was saved as %q", host, id, got)
			}
		}
		page.Until("the pictures in the email", loaded("mail.example.com/req-2-body.png"))
		runsTheBundle(t, page, "mutations")
		page.NoProblems(host + " review")

		page.Goto(origin + "/feed")
		page.WaitFor("the feed", hasText("Example article"))
		page.WaitFor("a card's picture", "[...document.querySelectorAll('.fpic img')].some((i) => i.naturalWidth > 0)")
		play(page, sites, "youtube", "www.youtube.com/embed/abcdefghijk")
		// YouTube refuses to play for a page that sends no referrer.
		if referer, _ := sites.asked("www.youtube.com/embed/abcdefghijk"); referer != origin+"/" {
			t.Errorf("%s: YouTube got the referrer %q", host, referer)
		}
		play(page, sites, "vimeo", "player.vimeo.com/video/12345678")
		play(page, sites, "file", "media.example.com/clip.mp4")
		page.NoProblems(host + " feed players")

		// The reader's frame reports its height by script, or stays unsized.
		page.Eval("document.getElementById('fv').scrollTop = 0")
		page.WaitFor("the article's card", "document.querySelector('.fcur')?.dataset.id === 'article'")
		page.Eval("document.body.dispatchEvent(new KeyboardEvent('keydown', { key: 'o', bubbles: true }))")
		page.WaitFor("the reader's height", "!!document.querySelector('iframe.frframe')?.style.height")
		page.WaitForFrame("the article's pictures", "document.querySelectorAll('#root img').length === 2 && [...document.querySelectorAll('#root img')].every((i) => i.naturalWidth > 0)")
		// The policy names that script by a hash of its source; this is the bundle's copy.
		runsTheBundle(t, page, "feed")
		page.NoProblems(host + " feed reader")

		page.Goto(origin + "/notifications")
		page.WaitFor("an alert's icon", hasText("Example alert")+" && document.querySelector('.notification-card img')?.naturalWidth > 0")
		if got := page.Eval("navigator.serviceWorker.register('/app/notification-sw.js').then(() => 'registered')"); got != "registered" {
			t.Errorf("%s: service worker: %v", host, got)
		}
		page.NoProblems(host + " notifications")

		for path, text := range map[string]string{
			"/connections":     "Add an MCP server",
			"/external-feeds":  "Issue a key",
			"/approval-tokens": "Approval tokens",
			"/pipelines":       "Gmail",
		} {
			page.Goto(origin + path)
			page.WaitFor(path, "document.body.innerText.toLowerCase().includes("+js(strings.ToLower(text))+")")
			page.NoProblems(host + " " + path)
		}

		// Consent: a wrong secret is refused, the right one ends at the connector.
		authorize := origin + "/oauth/authorize?" + url.Values{
			"client_id": {registerConnector(t, mux, host)}, "redirect_uri": {"https://connector.example.com/callback"}, "response_type": {"code"},
			"code_challenge": {"E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"}, "code_challenge_method": {"S256"}, "state": {"example-state"},
		}.Encode()
		consent := func(secret string) {
			page.Goto(authorize)
			page.WaitFor("the consent page's styles", "document.styleSheets.length === 1 && document.styleSheets[0].cssRules.length > 0")
			page.Eval("document.getElementById('client_name').value = 'example'; document.getElementById('secret_token').value = " + js(secret) + "; document.querySelector('button').click()")
		}
		consent("wrong")
		page.WaitFor("the refusal", hasText("invalid secret token"))
		page.NoProblems(host + " consent refused")
		consent(muxAPITestSecret)
		page.WaitFor("the connector", "location.host === 'app.connector.example.com' && new URLSearchParams(location.search).has('code') && new URLSearchParams(location.search).get('state') === 'example-state'")
		page.NoProblems(host + " consent")
	}
}

func registerConnector(t *testing.T, mux http.Handler, host string) string {
	t.Helper()
	resp := pageRequest(mux, http.MethodPost, host, "/oauth/register", `{"redirect_uris":["https://connector.example.com/callback"]}`, "Content-Type", "application/json")
	var client struct {
		ID string `json:"client_id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&client); err != nil || client.ID == "" {
		t.Fatalf("register: %d %v", resp.StatusCode, err)
	}
	return client.ID
}

// A mutation request's card opens in a chat app, on a desktop and on a phone,
// inside a sandboxed frame with no origin; and every other page refuses to be
// framed there at all. Nothing is decided.
func TestTheReviewCardOpensInAChatAppInABrowser(t *testing.T) {
	t.Parallel()
	store := newBrowserStore()
	mux, mutationSvc, _ := newPageTestMux(store)
	status, err := mutationSvc.ReviewStatus(pdwauth.WithPrincipal(context.Background(), pdwauth.Principal{TokenID: "tok-1", ClientName: "example-agent", Scope: pdwauth.ScopeAgent}), mutations.ReviewStatusInput{RequestID: "req-1"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(status)
	sites := &otherSites{seen: map[string]string{}}
	page := browsertest.Open(t, map[string]http.Handler{
		pageTestHosts[0]:   mux,
		"chat.example.com": browsertest.CardHost(mutations.ReviewAppHTML(pageTestOrigin), pageTestOrigin, `{"request_id":"req-1","status":"pending_review"}`, string(raw)),
		"mail.example.com": sites, "plain.example.com": sites,
	})
	for _, screen := range [][2]int{{1280, 900}, {390, 844}} {
		page.Resize(screen[0], screen[1])
		page.Goto("https://chat.example.com/")
		page.WaitForFrame("the card's own approve button", "location.pathname.startsWith("+js(mutations.InlineReviewPath)+") && self.origin === 'null' && [...document.querySelectorAll('button')].some((b) => /^Approve/.test(b.textContent) && b.offsetWidth > 0 && b.getBoundingClientRect().right <= innerWidth)")
		page.WaitForFrame("the card hearing from the frame", "!!document.getElementById('inline-frame')?.querySelector('iframe')?.style.height")
		page.NoProblems("the card at " + strconv.Itoa(screen[0]) + " pixels")
	}
	if len(store.decisions) != 0 {
		t.Fatalf("opening the card decided: %v", store.decisions)
	}

	for _, path := range []string{"/", "/timeline", "/mutation-review/requests/req-1", "/approval-tokens/x", "/pipelines", "/oauth/authorize"} {
		page.Goto("https://chat.example.com/")
		page.Problems()
		page.Eval("document.body.append(Object.assign(document.createElement('iframe'), { src: " + js(pageTestOrigin+path) + " }))")
		page.Until("a refusal to frame "+path, func() bool {
			return slices.ContainsFunc(page.Problems(), func(p string) bool { return strings.Contains(p, "frame-ancestors") })
		})
	}
}
