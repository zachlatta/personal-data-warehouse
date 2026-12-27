package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
)

// The review card as an MCP Apps chat shows it, in a real browser: PDW's view in
// a sandboxed frame with no origin of its own, under the chat's policy, reading
// PDW through /mcp as the connector that proposed the requests; and PDW's
// approval page framed inside the view. PDW is the real mux; only the queue's
// storage is a fake.

const (
	cardPDWOrigin  = "https://pdw.example.com"
	cardChatOrigin = "https://chat.example.com"
)

// cardStore is a review queue whose messages can be edited, with the rules the
// real one has: only while waiting, and every edit is a new revision.
type cardStore struct{ *appsMutationStore }

func (s cardStore) edit(id, mutationID string, change func(payload map[string]any)) (mutations.Mutation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	request, ok := s.requests[id]
	if !ok {
		return mutations.Mutation{}, mutations.ErrNotFound
	}
	if request.Status != mutations.StatusPendingReview {
		return mutations.Mutation{}, errors.New("cannot edit mutation for request with status " + request.Status)
	}
	request.Mutations = append([]mutations.Mutation{}, request.Mutations...)
	for i, m := range request.Mutations {
		if m.ID == mutationID {
			payload := map[string]any{}
			for k, v := range m.Payload {
				payload[k] = v
			}
			change(payload)
			m.Payload = payload
			m.Revision++
			request.Revision++
			request.Mutations[i] = m
			s.requests[id] = request
			return m, nil
		}
	}
	return mutations.Mutation{}, mutations.ErrNotFound
}

// warehouseSays finishes an edit as the real queue's lookup would: a purge
// counts what is left of it to delete, and a policy change is judged again.
func warehouseSays(_ context.Context, m mutations.Mutation) (mutations.Mutation, error) {
	if m.Operation == mutations.PolicyChangeOperation {
		m.Preview = map[string]any{"policy_change": map[string]any{"narrowing": false, "summary": "judged again as edited", "widens": []any{"mode"}, "diff": []any{}}}
	}
	if only, _ := m.Payload["display_index"].(int); m.Operation == mutations.ScreenTimelapsePurgeMomentOperation && only > 0 {
		section := m.Preview["screen_timelapse_purge"].(map[string]any)
		shots := []any{}
		for _, shot := range section["screenshots"].([]any) {
			if shot.(map[string]any)["display_index"] == float64(only) {
				shots = append(shots, shot)
			}
		}
		section["screenshots"], section["removes_timeline"] = shots, only == 1
	}
	return m, nil
}

// EditMutation applies the reviewer's edit by the rules the real queue uses,
// with a warehouse that has whatever a check needs.
func (s cardStore) EditMutation(ctx context.Context, id, mutationID string, input mutations.EditMutationInput, _ string) (mutations.Mutation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	request, ok := s.requests[id]
	if !ok {
		return mutations.Mutation{}, mutations.ErrNotFound
	}
	if request.Status != mutations.StatusPendingReview || request.Revision != input.ExpectedRevision {
		return mutations.Mutation{}, &mutations.RequestStateError{RequestID: id, Status: request.Status, Revision: request.Revision, Message: "this request was updated elsewhere"}
	}
	request.Mutations = append([]mutations.Mutation{}, request.Mutations...)
	for i, m := range request.Mutations {
		if m.ID != mutationID {
			continue
		}
		edited, changes, err := mutations.ApplyEdit(ctx, m, input, warehouseSays)
		if err != nil || len(changes) == 0 {
			return edited, err
		}
		edited.Revision++
		request.Revision++
		request.Mutations[i] = edited
		s.requests[id] = request
		return edited, nil
	}
	return mutations.Mutation{}, mutations.ErrNotFound
}

// setLeftOut leaves a change out or puts it back by the real queue's rules.
func (s cardStore) setLeftOut(id, mutationID string, revision int64, out bool) (mutations.Mutation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	request, ok := s.requests[id]
	if !ok {
		return mutations.Mutation{}, mutations.ErrNotFound
	}
	if request.Status != mutations.StatusPendingReview || (revision > 0 && request.Revision != revision) {
		return mutations.Mutation{}, &mutations.RequestStateError{RequestID: id, Status: request.Status, Revision: request.Revision, Message: "this request was updated elsewhere"}
	}
	request.Mutations = append([]mutations.Mutation{}, request.Mutations...)
	for i, m := range request.Mutations {
		if m.ID != mutationID || (m.Status == mutations.StatusPendingReview) != out {
			continue
		}
		if out && request.PendingMutationCount == 1 {
			return mutations.Mutation{}, errors.New("cannot remove every pending mutation from a request; deny the request instead")
		}
		m.Status, m.Error = mutations.StatusPendingReview, ""
		request.PendingMutationCount++
		if out {
			m.Status, m.Error = "rejected", "removed during review"
			request.PendingMutationCount -= 2
		}
		request.Revision++
		request.Mutations[i] = m
		s.requests[id] = request
		return m, nil
	}
	return mutations.Mutation{}, mutations.ErrNotFound
}

func (s cardStore) RemoveMutation(_ context.Context, id, mutationID string, revision int64, _ string) (mutations.Mutation, error) {
	return s.setLeftOut(id, mutationID, revision, true)
}

func (s cardStore) RestoreMutation(_ context.Context, id, mutationID string, revision int64, _ string) (mutations.Mutation, error) {
	return s.setLeftOut(id, mutationID, revision, false)
}

func (s cardStore) RejectRequest(ctx context.Context, id, actor, reason string) (mutations.Request, error) {
	if _, err := s.appsMutationStore.RejectRequest(ctx, id, actor, reason); err != nil {
		return mutations.Request{}, err
	}
	return s.set(id, func(r *mutations.Request) { r.Status = "rejected" }), nil
}

func (s cardStore) set(id string, change func(*mutations.Request)) mutations.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	request := s.requests[id]
	change(&request)
	s.requests[id] = request
	return request
}

func (s cardStore) get(id string) mutations.Request { return s.set(id, func(*mutations.Request) {}) }

func (s cardStore) decided() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string{}, s.decisions...)
}

// Each kind of message a reviewer can edit on a card.
var cardKinds = []string{"slack", "text", "email"}

// messageRequest is a waiting request of another caller; openChat hands it to
// the chat's own connector.
func messageRequest(id, kind string) mutations.Request {
	m := mutations.Mutation{ID: "mut-1", RequestID: id, Status: mutations.StatusPendingReview, Revision: 1, Account: "example"}
	switch kind {
	case "slack":
		m.Provider, m.Operation = "slack", mutations.SlackSendMessageOperation
		m.Payload = map[string]any{"conversation_id": "D1", "text": "First draft"}
		m.Preview = map[string]any{"slack_message": map[string]any{"conversation_id": "D1", "conversation_type": "im", "conversation_found": true, "recipient_label": "Friend", "delivery": "dm", "text": "First draft"}}
	case "text":
		m.Provider, m.Operation = mutations.AndroidMessagesProvider, mutations.AndroidMessagesSendMessageOperation
		m.Payload = map[string]any{"recipient": "+15555550101", "text": "First draft"}
		m.Preview = map[string]any{"text_message": map[string]any{"recipient": "+15555550101", "recipient_name": "Friend", "recipient_names": []any{"Friend"}, "text": "First draft", "warnings": []any{}}}
	case "email":
		m.Provider, m.Operation, m.Account = "gmail", mutations.GmailSendEmailOperation, "user@example.com"
		m.Payload = map[string]any{"delivery_mode": "send", "message": map[string]any{"to": []any{"friend@example.com"}, "subject": "Example", "body_text": "First draft", "body_html": "<div>First draft</div>"}}
	}
	return mutations.Request{
		ID: id, Status: mutations.StatusPendingReview, Title: "Example " + kind, Reason: "an example", RequestedBy: "another-agent", RequestedByTokenID: "another-token",
		Revision: 1, MutationCount: 1, PendingMutationCount: 1, Mutations: []mutations.Mutation{m},
	}
}

// savedText is the message as the queue has it.
func savedText(r mutations.Request) string {
	payload := r.Mutations[0].Payload
	if message, ok := payload["message"].(map[string]any); ok {
		payload = map[string]any{"text": message["body_text"]}
	}
	text, _ := payload["text"].(string)
	return strings.TrimSpace(text)
}

// cardChat is a chat app with PDW behind it.
type cardChat struct {
	t     *testing.T
	store cardStore
	page  *browsertest.Page
	// ahead is how far PDW's clock is from the browser's; the links PDW signs
	// last 10 minutes on PDW's clock.
	ahead atomic.Int64
	// offline holds back every answer to the card's status calls, and
	// firstOnly every one after the first, so a test chooses when a renewed
	// link comes.
	offline, firstOnly atomic.Bool
	// shortLinkWait loads PDW's page with a short wait for a renewed link, for
	// a test in which none comes. Any other needs the real wait on a busy host.
	shortLinkWait atomic.Bool
	// slow, when set, is told when a load of PDW's page starts, which then
	// hangs, and again when the browser calls that load off.
	slow atomic.Pointer[chan string]

	mu       sync.Mutex
	card     string // the request the chat shows
	opened   int    // how often the chat was opened
	answered int    // which of those had an answer
}

func (c *cardChat) now() time.Time { return time.Now().Add(time.Duration(c.ahead.Load())) }

// chatPolicy is the policy the chat serves PDW's view with.
func chatPolicy(frameDomains []string) string {
	return "sandbox allow-scripts allow-forms; default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; " +
		"img-src data:; connect-src 'none'; base-uri 'none'; form-action 'none'; " +
		"frame-src " + strings.Join(frameDomains, " ") + "; frame-ancestors 'self'"
}

const chatHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Example Chat</title></head>
<body style="margin:8px">
<iframe title="card" sandbox="allow-scripts allow-forms" src="/resource" style="width:100%;height:320px;border:0"></iframe>
<script>
const frame = document.querySelector("iframe");
const post = (m) => frame.contentWindow.postMessage(m, "*");
addEventListener("message", async (event) => {
  if (event.source !== frame.contentWindow || !event.data) return;
  const { id, method, params } = event.data;
  if (method === "ui/initialize") post({ jsonrpc: "2.0", id, result: { protocolVersion: "2026-01-26", hostContext: {} } });
  else if (method === "ui/notifications/initialized") {
    const card = { request_id: __REQUEST__, status: "pending_review" };
    post({ jsonrpc: "2.0", method: "ui/notifications/tool-result", params: { isError: false, structuredContent: card, content: [{ type: "text", text: JSON.stringify(card) }] } });
  } else if (method === "ui/notifications/size-changed") frame.style.height = Math.min(Math.max(params.height, 40), 1400) + "px";
  else if (method === "tools/call") {
    const answer = await fetch("/tools/call?opened=__OPENED__", { method: "POST", body: JSON.stringify(params) });
    if (answer.ok) post({ jsonrpc: "2.0", id, result: await answer.json() });
    else post({ jsonrpc: "2.0", id, error: { code: -32000, message: "status " + answer.status } });
  } else if (id !== undefined) post({ jsonrpc: "2.0", id, error: { code: -32601, message: "refused" } });
});
</script></body></html>`

// withWait changes a wait the page has: shorter, so a test need not sit through
// it, or longer, so a busy host does not run it out.
func withWait(t *testing.T, page, name, from, to string) string {
	t.Helper()
	if !strings.Contains(page, name+" = "+from+";") {
		t.Errorf("the page has no %s of %s", name, from)
	}
	return strings.Replace(page, name+" = "+from+";", name+" = "+to+";", 1)
}

func openChat(t *testing.T, requests ...mutations.Request) *cardChat {
	t.Helper()
	c := &cardChat{t: t, store: cardStore{&appsMutationStore{requests: map[string]mutations.Request{}}}}
	for _, r := range requests {
		c.store.requests[r.ID] = r
	}
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), c.now)
	mutationSvc := mutations.NewService(c.store, mutations.Config{BaseURL: cardPDWOrigin, Now: c.now, GmailAccounts: []string{"user@example.com"}})
	pdw := NewMux(config.Config{Addr: ":0", BaseURL: cardPDWOrigin, SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000}, authSvc, fakeRunner{results: map[string]query.RawResult{}}, mutationSvc)

	srv := httptest.NewServer(pdw)
	t.Cleanup(srv.Close)
	connector := oauthAccessToken(t, srv)
	rpc := func(method string, params any) (json.RawMessage, error) {
		body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(string(body)))
		req.Header.Set("Authorization", "Bearer "+connector)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		rec := httptest.NewRecorder()
		pdw.ServeHTTP(rec, req)
		var answer struct{ Result, Error json.RawMessage }
		if err := json.Unmarshal(rec.Body.Bytes(), &answer); err != nil || answer.Error != nil {
			return nil, fmt.Errorf("%s: %d %s", method, rec.Code, rec.Body)
		}
		return answer.Result, nil
	}
	// Every request on show is one this connector proposed: the status tool
	// answers nobody else.
	if _, err := rpc("tools/call", map[string]any{"name": "propose_mutation", "arguments": map[string]any{
		"title": "Example", "reason": "an example",
		"mutations": []any{map[string]any{"type": "gmail.archive_threads", "account": "user@example.com", "thread_ids": []any{"t1"}}},
	}}); err != nil {
		t.Fatal(err)
	}
	proposed := c.store.get("req-apps")
	if proposed.RequestedBy == "" {
		t.Fatal("the connector proposed nothing")
	}
	for _, r := range requests {
		c.store.set(r.ID, func(r *mutations.Request) {
			r.RequestedBy, r.RequestedByTokenID = proposed.RequestedBy, proposed.RequestedByTokenID
		})
	}

	raw, err := rpc("resources/read", map[string]any{"uri": mutations.ReviewAppURI})
	if err != nil {
		t.Fatal(err)
	}
	var view struct {
		Contents []struct {
			Text string
			Meta struct {
				UI struct {
					CSP struct{ FrameDomains []string }
				}
			} `json:"_meta"`
		}
	}
	if err := json.Unmarshal(raw, &view); err != nil || len(view.Contents) != 1 || len(view.Contents[0].Meta.UI.CSP.FrameDomains) != 1 {
		t.Fatalf("resources/read: %v %s", err, raw)
	}
	viewHTML := withWait(t, view.Contents[0].Text, "POLL_MS", "5000", "150")
	viewHTML = withWait(t, viewHTML, "INLINE_TIMEOUT_MS", "8000", "60000")

	chat := http.NewServeMux()
	chat.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		c.opened++
		_, _ = io.WriteString(w, strings.NewReplacer("__REQUEST__", strconv.Quote(c.card), "__OPENED__", strconv.Itoa(c.opened)).Replace(chatHTML))
	})
	chat.HandleFunc("GET /resource", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", chatPolicy(view.Contents[0].Meta.UI.CSP.FrameDomains))
		_, _ = io.WriteString(w, viewHTML)
	})
	chat.HandleFunc("POST /tools/call", func(w http.ResponseWriter, r *http.Request) {
		// The chat page a test has just left may still be asking.
		opened, _ := strconv.Atoi(r.URL.Query().Get("opened"))
		c.mu.Lock()
		refuse := c.offline.Load() || opened != c.opened || (c.firstOnly.Load() && c.answered == opened)
		if !refuse {
			c.answered = opened
		}
		c.mu.Unlock()
		if refuse {
			http.Error(w, "PDW did not answer", http.StatusBadGateway)
			return
		}
		var params mcp.CallToolParams
		_ = json.NewDecoder(r.Body).Decode(&params)
		result, err := rpc("tools/call", params)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(result)
	})

	c.page = browsertest.Open(t, map[string]http.Handler{
		"chat.example.com": chat,
		"pdw.example.com": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || !strings.HasPrefix(r.URL.Path, mutations.InlineReviewPath) {
				pdw.ServeHTTP(w, r)
				return
			}
			if slow := c.slow.Load(); slow != nil {
				*slow <- "started"
				<-r.Context().Done()
				*slow <- "called off"
				return
			}
			rec := httptest.NewRecorder()
			pdw.ServeHTTP(rec, r)
			for name, values := range rec.Header() {
				w.Header()[name] = values
			}
			w.WriteHeader(rec.Code)
			html := rec.Body.String()
			if c.shortLinkWait.Load() {
				html = withWait(t, html, "LINK_WAIT_MS", "15000", "700")
			}
			_, _ = io.WriteString(w, html)
		}),
	})
	return c
}

// show opens the chat with one request's card and waits for its buttons.
func (c *cardChat) show(id string) {
	c.t.Helper()
	c.mu.Lock()
	c.card = id
	c.mu.Unlock()
	c.page.Goto(cardChatOrigin + "/")
	approve := "Approve"
	if count := c.store.get(id).MutationCount; count > 1 {
		approve += " " + strconv.Itoa(count)
	}
	c.inFrame(id+"'s approve button", "self.origin === 'null' && !!button("+strconv.Quote(approve)+")")
}

// showOneMinuteLink shows a card whose link has a minute left and which gets no
// other until renew.
func (c *cardChat) showOneMinuteLink(id string) {
	c.t.Helper()
	c.ahead.Store(int64(-9 * time.Minute))
	c.firstOnly.Store(true)
	c.show(id)
}

func (c *cardChat) renew() {
	c.ahead.Store(0)
	c.firstOnly.Store(false)
}

// frameHelpers are what the expressions below use inside PDW's own page.
const frameHelpers = `
const shown = (el) => !!el && el.getClientRects().length > 0 && getComputedStyle(el).visibility !== "hidden";
const button = (label) => [...document.querySelectorAll("button")].find((b) => b.textContent === label && shown(b) && !b.disabled && b.getBoundingClientRect().left >= 0 && b.getBoundingClientRect().right <= innerWidth);
const press = (label) => { const b = button(label); if (!b) return false; b.click(); return true; };
const editor = () => [...document.querySelectorAll(".slack-compose-text, .editor")].find(shown);
const typed = () => { const e = editor(); return shown(e) ? (e.value ?? e.innerText).trim() : ""; };
const linkEnds = () => Number(document.getElementById("box").dataset.linkEnds);
const says = (text) => document.body.innerText.toLowerCase().includes(text.toLowerCase());
const write = (text) => {
  const e = editor();
  if (!shown(e)) return false;
  if ("value" in e) e.value = text; else e.textContent = text;
  e.dispatchEvent(new InputEvent("input", { bubbles: true }));
  return typed() === text;
};
`

// inFrame waits until expression is true in PDW's approval page.
func (c *cardChat) inFrame(what, expression string) {
	c.t.Helper()
	c.page.WaitForFrame(what, "(() => { if (!location.pathname.startsWith("+strconv.Quote(mutations.InlineReviewPath)+")) return false; "+frameHelpers+" return "+expression+"; })()")
}

func (c *cardChat) press(label string) {
	c.t.Helper()
	c.inFrame("a "+label+" button", "press("+strconv.Quote(label)+")")
}

// inView waits until expression is true in the card around PDW's page.
func (c *cardChat) inView(what, expression string) {
	c.t.Helper()
	c.page.WaitForFrame(what, "!!document.getElementById('inline-frame') && ("+expression+")")
}

func (c *cardChat) write(text string) {
	c.t.Helper()
	c.inFrame("the editor to take "+text, "write("+strconv.Quote(text)+")")
}

// stillThere fails unless the page the text was typed into is the one showing it.
func (c *cardChat) stillThere(text string) {
	c.t.Helper()
	c.inFrame("the typed text", "self.sameDocument === true && typed() === "+strconv.Quote(text))
}

func (c *cardChat) saves(id, text string) {
	c.t.Helper()
	c.page.Until("the saved text of "+id, func() bool { return savedText(c.store.get(id)) == text })
}

func saveLabel(kind string) string {
	if kind == "email" {
		return "Save changes"
	}
	return "Save message changes"
}

// Editing, approving and rejecting work on the card in a chat, on a laptop and
// on a phone.
func TestEditApproveAndRejectWorkInAChatsCardInABrowser(t *testing.T) {
	t.Parallel()
	requests := []mutations.Request{}
	for _, screen := range []string{"laptop", "phone"} {
		for _, kind := range cardKinds {
			requests = append(requests, messageRequest(screen+"-"+kind, kind))
		}
		requests = append(requests, messageRequest(screen+"-reject", "slack"))
	}
	c := openChat(t, requests...)
	for screen, size := range map[string][2]int{"laptop": {1280, 900}, "phone": {390, 844}} {
		c.page.Resize(size[0], size[1])
		for _, kind := range cardKinds {
			id := screen + "-" + kind
			c.show(id)
			c.write("Second draft")
			c.press(saveLabel(kind))
			c.inFrame("the save", "says('Saved changes.') && typed() === 'Second draft'")
			c.saves(id, "Second draft")
			if len(c.store.decided()) != 0 {
				t.Fatalf("saving decided: %v", c.store.decided())
			}
			c.press("Approve")
			c.press("Confirm approve: it runs")
			c.inFrame("the approval", "says('Approved. It runs shortly.')")
			if got := c.store.decided(); len(got) != 1 || got[0] != "approve "+id+" by app:inline" {
				t.Fatalf("decisions = %v", got)
			}
			c.inView("the card saying approved", "document.getElementById('status').textContent === 'approved'")
			c.store.mu.Lock()
			c.store.decisions = nil
			c.store.mu.Unlock()
		}

		id := screen + "-reject"
		c.show(id)
		c.press("Reject")
		c.inFrame("the reason", "(() => { const r = document.querySelector('.inline-reject-reason'); if (!shown(r)) return false; r.value = 'not now'; return true; })()")
		c.press("Confirm reject")
		c.inView("the card saying rejected", "document.getElementById('status').textContent === 'rejected'")
		if got := c.store.decided(); len(got) != 1 || got[0] != "reject "+id+" by app:inline" {
			t.Fatalf("decisions = %v", got)
		}
		c.store.mu.Lock()
		c.store.decisions = nil
		c.store.mu.Unlock()
		c.page.NoProblems(screen)
	}
}

// What a reviewer has typed outlives the 10-minute link, for every kind of
// message: the link is renewed under the open edit, and saving still takes a
// link that has not ended.
func TestEditsOutliveTheirReviewLinkInABrowser(t *testing.T) {
	t.Parallel()
	for _, kind := range cardKinds {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			requests := []mutations.Request{}
			for _, scenario := range []string{"renewed", "ended", "late"} {
				requests = append(requests, messageRequest(scenario+"-"+kind, kind))
			}
			c := openChat(t, requests...)

			// The renewal comes while an edit is open.
			id := "renewed-" + kind
			c.showOneMinuteLink(id)
			c.write("Typed before the renewal")
			c.inFrame("a mark", "(self.sameDocument = true)")
			c.renew()
			c.inFrame("the renewed link", "linkEnds() > Date.now() / 1000 + 300")
			c.stillThere("Typed before the renewal")
			c.press(saveLabel(kind))
			c.saves(id, "Typed before the renewal")

			// The link ends under an open edit; saving renews it first.
			id = "ended-" + kind
			c.show(id)
			c.write("Typed past the end")
			c.inFrame("a mark", "(self.sameDocument = true)")
			c.ahead.Store(int64(11 * time.Minute))
			c.press(saveLabel(kind))
			c.saves(id, "Typed past the end")
			c.ahead.Store(0)

			// The link ends and PDW cannot be asked for another: nothing is saved,
			// the text stays, the page says what to do, and doing it works.
			id = "late-" + kind
			c.shortLinkWait.Store(true)
			c.show(id)
			c.shortLinkWait.Store(false)
			c.write("Typed while offline")
			c.inFrame("a mark", "(self.sameDocument = true)")
			c.offline.Store(true)
			c.ahead.Store(int64(11 * time.Minute))
			c.press(saveLabel(kind))
			c.inFrame("what to do", "says('What you typed is still here') && says('try again')")
			c.stillThere("Typed while offline")
			if got := savedText(c.store.get(id)); got != "First draft" {
				t.Fatalf("an ended link saved %q", got)
			}
			c.offline.Store(false)
			c.inFrame("another link", "linkEnds() > Date.now() / 1000 + 900")
			c.press(saveLabel(kind))
			c.saves(id, "Typed while offline")
			c.ahead.Store(0)
		})
	}

	t.Run("idle_and_reloading", func(t *testing.T) {
		t.Parallel()
		c := openChat(t, messageRequest("idle", "slack"), messageRequest("reloading", "slack"))

		// With nothing typed, the renewal shows the request as it is now.
		c.showOneMinuteLink("idle")
		if _, err := c.store.edit("idle", "mut-1", func(p map[string]any) { p["text"] = "Changed elsewhere" }); err != nil {
			t.Fatal(err)
		}
		c.renew()
		c.inFrame("the latest text", "typed() === 'Changed elsewhere'")

		// Typing that starts while that reload is still on its way wins over it. The
		// page types by itself: a full Chromium runs nothing for a test meanwhile.
		c.showOneMinuteLink("reloading")
		c.inFrame("a mark", "(self.sameDocument = true)")
		c.inFrame("typing to come", "(addEventListener('beforeunload', () => setTimeout(() => write('Typed during the reload'), 500), { once: true }), true)")
		loads := make(chan string, 8)
		hears := func(want string) {
			t.Helper()
			select {
			case got := <-loads:
				if got != want {
					t.Fatalf("the reload %s, want %s", got, want)
				}
			case <-time.After(20 * time.Second):
				t.Fatalf("the reload was never %s", want)
			}
		}
		c.slow.Store(&loads)
		c.renew()
		hears("started")
		hears("called off")
		c.slow.Store(nil)
		c.press(saveLabel("slack"))
		c.saves("reloading", "Typed during the reload")
		c.inFrame("the same page", "self.sameDocument === true && says('Saved changes.')")
		if got := c.store.decided(); len(got) != 0 {
			t.Fatalf("decisions = %v", got)
		}
	})
}

// A request changed or decided elsewhere while an edit is open: the edit is not
// saved over it, is not lost either, and the page says what happened.
func TestEditsSurviveAChangeOrDecisionElsewhereInABrowser(t *testing.T) {
	t.Parallel()
	requests := []mutations.Request{}
	for _, kind := range cardKinds {
		for _, scenario := range []string{"changed", "approved", "rejected"} {
			requests = append(requests, messageRequest(scenario+"-"+kind, kind))
		}
	}
	c := openChat(t, requests...)
	for _, kind := range cardKinds {
		id := "changed-" + kind
		c.showOneMinuteLink(id)
		c.write("My version")
		c.inFrame("a mark", "(self.sameDocument = true)")
		if _, err := c.store.edit(id, "mut-1", func(p map[string]any) {
			if message, ok := p["message"].(map[string]any); ok {
				p["message"] = map[string]any{"to": message["to"], "subject": message["subject"], "body_text": "Their version", "body_html": "<div>Their version</div>"}
				return
			}
			p["text"] = "Their version"
		}); err != nil {
			t.Fatal(err)
		}
		c.renew()
		c.inFrame("the renewed link", "linkEnds() > Date.now() / 1000 + 300")
		c.press(saveLabel(kind))
		c.inFrame("the conflict", "says('changed elsewhere') && !!button('Drop my text and reload')")
		c.stillThere("My version")
		if got := savedText(c.store.get(id)); got != "Their version" {
			t.Fatalf("the edit overwrote a newer one: %q", got)
		}
		c.press("Drop my text and reload")
		c.inFrame("the latest text", "typed() === 'Their version'")

		// "approved" is not the end of a request and "rejected" is: the card
		// treats them differently, the open edit alike.
		for _, status := range []string{"approved", "rejected"} {
			id := status + "-" + kind
			c.show(id)
			c.write("Never saved")
			c.inFrame("a mark", "(self.sameDocument = true)")
			c.store.set(id, func(r *mutations.Request) { r.Status = status })
			c.inFrame("the news", "says('is now "+status+"') && says('not saved')")
			c.stillThere("Never saved")
			c.inFrame("no way to save or decide", "!button('Approve') && !button('Save & Approve') && !button("+strconv.Quote(saveLabel(kind))+")")
			c.press("Discard my text")
			if status == "rejected" {
				c.inView("the card without PDW's page", "!document.querySelector('#inline-frame iframe')")
			} else {
				c.inFrame("the plain news", "says('is now approved') && !editor()")
			}
			if got := savedText(c.store.get(id)); got != "First draft" {
				t.Fatalf("saved %q after the decision", got)
			}
		}
	}
	if got := c.store.decided(); len(got) != 0 {
		t.Fatalf("decisions = %v", got)
	}
}

// An email can come in several versions. Using or saving one leaves what is
// typed in another where it is, and that can still be saved. The other version
// follows the email's new delivery mode, so saving it cannot turn a draft back
// into a send.
func TestSavingOneEmailVersionKeepsWhatIsTypedInAnotherInABrowser(t *testing.T) {
	t.Parallel()
	version := func(id string) map[string]any {
		text := "Draft " + id
		return map[string]any{"id": id, "message": map[string]any{"to": []any{"friend@example.com"}, "subject": "Example", "body_text": text, "body_html": "<div>" + text + "</div>"}}
	}
	requests := []mutations.Request{}
	for _, id := range []string{"use", "draft"} {
		r := messageRequest(id, "email")
		r.Mutations[0].Payload["variants"] = []any{version("a"), version("b")}
		r.Mutations[0].Payload["selected_variant_id"] = "a"
		r.Mutations[0].Payload["message"] = version("a")["message"]
		requests = append(requests, r)
	}
	c := openChat(t, requests...)
	tab := func(n int) {
		t.Helper()
		c.inFrame("a version tab", fmt.Sprintf("(() => { const tab = document.querySelectorAll('.vtab')[%d]; if (!shown(tab)) return false; tab.click(); return true; })()", n))
	}
	for id, save := range map[string]string{"use": "Use this version", "draft": "Save as draft"} {
		mode := map[string]string{"use": "send", "draft": "draft"}[id]
		c.show(id)
		c.write("Typed in a")
		tab(1)
		c.inFrame("version b", "typed() === 'Draft b'")
		c.write("Typed in b")
		c.inFrame("a mark", "(self.sameDocument = true)")
		tab(0)
		c.press(save)
		c.saves(id, "Typed in a")
		c.inFrame("the save", "says('Saved changes.') && says('not saved') && typed() === 'Typed in a'")
		c.inFrame("no pending save for the version on show", "!!button('Approve') && !button('Save & Approve')")
		tab(1)
		c.stillThere("Typed in b")
		c.inFrame("the email's delivery mode", "[...document.querySelectorAll('input[type=radio]')].find((r) => shown(r) && r.checked)?.value === '"+mode+"'")
		c.inFrame("a pending save", "!!button('Save & Approve')")
		c.press("Use this version")
		c.saves(id, "Typed in b")
		c.inFrame("the second save", "says('Saved changes.') && !says('not saved') && typed() === 'Typed in b'")
		if got := c.store.get(id).Mutations[0].Payload["delivery_mode"]; got != mode {
			t.Fatalf("%s: delivery mode %v, want %s", id, got, mode)
		}
		tab(0)
		c.inFrame("the first version as saved", "typed() === 'Typed in a'")
	}
	if got := c.store.decided(); len(got) != 0 {
		t.Fatalf("decisions = %v", got)
	}
	c.page.NoProblems("versions")
}

// The approval page is shown inside a frame with no origin, inside whatever app
// shows the card. No framing rule can name that, so any framing rule at all
// breaks every card: see the comment above inlineReview.page.
func TestTheInlineReviewPageMayBeFramed(t *testing.T) {
	t.Parallel()
	store := &appsMutationStore{requests: map[string]mutations.Request{"req-1": messageRequest("req-1", "slack")}}
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	mutationSvc := mutations.NewService(store, mutations.Config{BaseURL: cardPDWOrigin})
	pdw := NewMux(config.Config{Addr: ":0", BaseURL: cardPDWOrigin, SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000}, authSvc, fakeRunner{results: map[string]query.RawResult{}}, mutationSvc)
	exp := time.Now().Add(time.Minute)
	signed := "?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + authSvc.SignInlineReview("req-1", exp)
	path := mutations.InlineReviewPath + "/requests/" + "req-1"
	for query, status := range map[string]int{signed: http.StatusOK, "": http.StatusForbidden} {
		rec := httptest.NewRecorder()
		pdw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path+query, nil))
		if rec.Code != status || rec.Header().Get("Content-Security-Policy") == "" {
			t.Fatalf("status %d, want %d, with a policy", rec.Code, status)
		}
		if got := rec.Header().Values("X-Frame-Options"); len(got) != 0 {
			t.Errorf("X-Frame-Options: %q", got)
		}
		for _, name := range []string{"Content-Security-Policy", "Content-Security-Policy-Report-Only"} {
			for _, policy := range rec.Header().Values(name) {
				if strings.Contains(strings.ToLower(policy), "frame-ancestors") || strings.Contains(strings.ToLower(policy), "sandbox") {
					t.Errorf("%s: %s", name, policy)
				}
			}
		}
	}
}

func TestChatReviewHeightInABrowser(t *testing.T) {
	t.Parallel()
	k := formKind{name: "sample", provider: "google_calendar", operation: mutations.CalendarCreateEventOperation,
		payload: map[string]any{"event": map[string]any{"summary": "Example"}},
		preview: map[string]any{"event": map[string]any{"summary": "Example"}}}
	c := openChat(t, k.request("yes"), k.request("no"))
	c.page.Resize(800, 1200)
	c.firstOnly.Store(true) // Inspect the decision before the next poll can remove the frame.
	measure := func(step string) float64 {
		t.Helper()
		c.inFrame(step+": the frame to fit its content", `innerHeight === Math.ceil(document.getElementById("box").getBoundingClientRect().height)`)
		// Long enough for a resize loop to show itself.
		c.page.Eval("new Promise(resolve => setTimeout(resolve, 200))")
		got := c.page.FrameValue(step, `document.getElementById("box") && [innerHeight, Math.ceil(document.getElementById("box").getBoundingClientRect().height)]`).([]any)
		resizes := c.page.FrameValue("resize count", "document.getElementById('inline-frame') && [self.resizes]").([]any)[0]
		if got[0] != got[1] || resizes.(float64) > 12 {
			t.Errorf("%s: frame %v, content %v, resize messages %v", step, got[0], got[1], resizes)
		}
		return got[0].(float64)
	}
	for _, id := range []string{"yes", "no"} {
		c.show(id)
		c.inView("resize counter", "(self.resizes=0, addEventListener('message', e=>{if(e.data?.state==='resized') self.resizes++}), true)")
		initial := measure("initial")
		c.press("Edit this change")
		if measure("editing") <= initial {
			t.Error("editor did not grow")
		}
		c.press("Close")
		measure("closed")
		c.press("Edit this change")
		if id == "yes" {
			c.press("Approve")
			c.press("Confirm approve: it runs")
		} else {
			c.press("Reject")
			c.press("Confirm reject")
		}
		c.inFrame("decision", "!!document.querySelector('.ok-msg')")
		measure(id)
	}
}

func TestCalendarReviewBoundaryZonesInABrowser(t *testing.T) {
	t.Parallel()
	for _, zone := range []string{"America/New_York", "Asia/Tokyo"} {
		t.Run(zone, func(t *testing.T) {
			t.Parallel()
			c := openChat(t, messageRequest("sample", "slack"))
			c.show("sample")
			c.page.SetTimeZone(zone)
			got := c.page.FrameValue("calendar labels", `(() => {
				if (!window.PDWMutationReview) return null;
				const { calendarWhen, calendarPatchValue, parseCalendarTime } = PDWMutationReview.V;
				const at = (dateTime, timeZone = "America/Los_Angeles") => ({dateTime, timeZone});
				const range = (start, end) => calendarWhen({start, end}).time;
				return [
					Intl.DateTimeFormat().resolvedOptions().timeZone,
					range(at("2032-02-09T12:00"), at("2032-02-09T13:00")),
					range(at("2032-03-14T01:30"), at("2032-03-14T03:30")),
					range(at("2032-11-07T00:30"), at("2032-11-07T02:30")),
					range(at("2032-11-07T01:30:00-07:00"), at("2032-11-07T01:30:00-08:00")),
					range(at("2032-02-09T20:00:00Z"), at("2032-02-09T16:30", "America/New_York")),
					range({dateTime:"2032-02-09T12:00:00+05:30"}),
					range({dateTime:"2032-02-09T12:00"}),
					range(at("2032-02-09T12:00", "Invalid/Example")),
					range({date:"2032-02-09"}, {date:"2032-02-10"}),
					calendarPatchValue("start", at("2032-02-09T12:00")).text,
					calendarPatchValue("end", at("2032-02-09T00:30:00Z")).text,
					parseCalendarTime(at("2032-03-14T03:30")).time.toISOString(),
				].join("\n");
			})()`)
			want := zone + `
12:00 – 1:00 PM PST (America/Los_Angeles)
1:30 AM PST – 3:30 AM PDT (America/Los_Angeles)
12:30 AM PDT – 2:30 AM PST (America/Los_Angeles)
1:30 AM PDT – 1:30 AM PST (America/Los_Angeles)
12:00 PM PST (America/Los_Angeles) – 4:30 PM EST (America/New_York)
12:00 PM UTC+05:30
12:00 PM (time zone not given)
12:00 PM (unknown time zone: Invalid/Example)
All day
Monday, February 9, 2032 12:00 PM PST (America/Los_Angeles)
Sunday, February 8, 2032 4:30 PM PST (America/Los_Angeles)
2032-03-14T10:30:00.000Z`
			if got != want {
				t.Errorf("calendar labels in %s:\n%s\nwant:\n%s", zone, got, want)
			}
		})
	}
}

func TestChatReviewThemeInABrowser(t *testing.T) {
	t.Parallel()
	k := formKind{name: "sample", provider: "google_calendar", operation: mutations.CalendarDeleteEventOperation,
		payload: map[string]any{"calendar_id": "primary", "event_id": "example"},
		preview: map[string]any{"event": map[string]any{"event_id": "example"}}}
	c := openChat(t, k.request("sample"))
	for _, browser := range []string{"light", "dark"} {
		c.show("sample")
		c.page.SetColorScheme(browser)
		c.press("Edit this change")
		c.inFrame("guest options", "shown(document.querySelector('select'))")
		for _, host := range []string{"", "dark", "light"} {
			want := host
			if want == "" {
				want = browser
			}
			if host != "" {
				c.page.Eval("post({jsonrpc:'2.0',method:'ui/notifications/host-context-changed',params:{theme:" + strconv.Quote(host) + "}})")
			}
			mix := fmt.Sprintf("host %q, browser %s: a %s ", host, browser, want)
			wantBG := map[string]string{"light": "rgb(255, 255, 255)", "dark": "rgb(24, 24, 27)"}[want]
			c.inView(mix+"card", "getComputedStyle(document.querySelector('.card')).backgroundColor === "+strconv.Quote(wantBG))
			c.inFrame(mix+"frame", "getComputedStyle(document.documentElement).colorScheme === "+strconv.Quote(want))
		}
	}
}
