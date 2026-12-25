package server

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
	"github.com/zachlatta/personal-data-warehouse/app/internal/webapp"
)

// The page that frames the card is on another site than PDW, as in a real chat.
const framingOrigin = "https://chat.example.org"

// The handler reads the setting on every request, and the browser tests of this
// package run in parallel, where t.Setenv cannot be used.
func init() { _ = os.Setenv(webapp.CardFrameAncestorsEnv, framingOrigin) }

func cardPath(id string) string { return "/mutation-review/requests/" + id + "/card" }

func reviewCardMux(store mutations.Store) (http.Handler, *pdwauth.Service) {
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	mutationSvc := mutations.NewService(store, mutations.Config{BaseURL: cardPDWOrigin})
	return NewMux(config.Config{Addr: ":0", BaseURL: cardPDWOrigin, SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000}, authSvc, fakeRunner{results: map[string]query.RawResult{}}, mutationSvc), authSvc
}

func newCardStore(requests ...mutations.Request) cardStore {
	store := cardStore{&appsMutationStore{requests: map[string]mutations.Request{}}}
	for _, r := range requests {
		store.requests[r.ID] = r
	}
	return store
}

func serve(h http.Handler, method, path string, headers map[string]string, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// PDW answers for the card page without looking at the id, whatever else the
// address or the caller brings.
func TestTheCardPageSaysNothingAboutARequest(t *testing.T) {
	pdw, authSvc := reviewCardMux(newCardStore(messageRequest("req-real", "slack")))
	want := serve(pdw, http.MethodGet, cardPath("req-real"), nil, "")
	if want.Code != http.StatusOK {
		t.Fatalf("status %d", want.Code)
	}
	exp := time.Now().Add(time.Minute)
	signed := "?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + authSvc.SignInlineReview("req-real", exp)
	for name, got := range map[string]*httptest.ResponseRecorder{
		"an unknown id": serve(pdw, http.MethodGet, cardPath("req-unknown"), nil, ""),
		"a signed link": serve(pdw, http.MethodGet, cardPath("req-real")+signed, nil, ""),
		"a sign-in":     serve(pdw, http.MethodGet, cardPath("req-real"), map[string]string{"Authorization": "Bearer web:" + muxAPITestSecret}, ""),
	} {
		if got.Code != want.Code || got.Body.String() != want.Body.String() || !maps.EqualFunc(got.Header(), want.Header(), slices.Equal) {
			t.Errorf("%s changes the answer: %d %v", name, got.Code, got.Header())
		}
	}
	for _, private := range []string{"req-real", "First draft", "Friend", "Example slack", "another-agent", "exp=", "sig="} {
		if strings.Contains(want.Body.String(), private) {
			t.Errorf("the page holds %q", private)
		}
	}
	if len(want.Result().Cookies()) != 0 {
		t.Error("the page sets a cookie")
	}
	if got := serve(pdw, http.MethodPost, cardPath("req-real"), nil, ""); got.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST: %d", got.Code)
	}
}

// Only the origins the setting names may frame the card, and a setting that is
// not a plain list of origins names none. No other page follows the setting.
func TestOnlyTheConfiguredOriginsMayFrameTheCard(t *testing.T) {
	pdw, authSvc := reviewCardMux(newCardStore(messageRequest("req-1", "slack")))
	exp := time.Now().Add(time.Minute)
	others := []string{
		"/", "/timeline", "/mutation-review", "/mutation-review/requests/req-1", "/mutation-review/requests/req-1/card/", "/approval-tokens", "/connections",
		"/oauth/authorize", mutations.InlineReviewPath + "/requests/req-1",
		mutations.InlineReviewPath + "/requests/req-1?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + authSvc.SignInlineReview("req-1", exp),
		mutations.ApprovalTokenInlinePath + "tok-1", mutations.APIPath + "/requests/req-1",
	}
	security := func(path string) map[string][]string {
		header := serve(pdw, http.MethodGet, path, nil, "").Header()
		kept := map[string][]string{}
		for _, name := range []string{"X-Frame-Options", "Referrer-Policy", "X-Content-Type-Options", "Content-Security-Policy", "Content-Security-Policy-Report-Only"} {
			for _, value := range header.Values(name) {
				// A nonce is new for every answer.
				if before, after, ok := strings.Cut(value, "'nonce-"); ok {
					_, after, _ = strings.Cut(after, "'")
					value = before + after
				}
				kept[name] = append(kept[name], value)
			}
		}
		return kept
	}
	t.Setenv(webapp.CardFrameAncestorsEnv, "")
	before := map[string]map[string][]string{}
	for _, path := range others {
		before[path] = security(path)
	}

	const none = "'none'"
	for setting, want := range map[string]string{
		"": none, "   ": none, "*": none, "https://*.example.org": none, "'self'": none, "https:": none, "null": none, "chat.example.org": none,
		"https://chat.example.org/": none, "https://chat.example.org/bots": none, "http://chat.example.org": none, "https://Chat.example.org": none,
		"https://user@chat.example.org": none, "https://chat.example.org; script-src *": none, "https://chat.example.org,https://b.example.org": none,
		"https://chat.example.org *": none, "https://chat.example.org \"><script>": none, "javascript:alert(1)": none, "https://chat.example.org:x": none,
		"https://chat.example.org":                           "https://chat.example.org",
		"https://chat.example.org:8443":                      "https://chat.example.org:8443",
		" https://chat.example.org\n http://127.0.0.1:8080 ": "https://chat.example.org http://127.0.0.1:8080",
		"http://localhost:3000 https://chat.example.org":     "http://localhost:3000 https://chat.example.org",
	} {
		t.Setenv(webapp.CardFrameAncestorsEnv, setting)
		header := serve(pdw, http.MethodGet, cardPath("req-1"), nil, "").Header()
		policies := header.Values("Content-Security-Policy")
		if len(policies) != 1 || strings.Count(policies[0], "frame-ancestors") != 1 || !strings.HasSuffix(policies[0], "; frame-ancestors "+want) {
			t.Errorf("%q: %q, want frame-ancestors %s", setting, policies, want)
		}
		if len(header.Values("X-Frame-Options")) != 0 || len(header.Values("Content-Security-Policy-Report-Only")) != 0 {
			t.Errorf("%q: another framing rule: %v", setting, header)
		}
		for _, path := range others {
			if now := security(path); !maps.EqualFunc(now, before[path], slices.Equal) {
				t.Errorf("%q changes %s: %v, was %v", setting, path, now, before[path])
			}
		}
	}
}

// The review API's side of the card: a decision from a framed page needs a
// sign-in that may review and PDW's own Origin, and one made on an earlier
// version of the request is refused.
func TestCardDecisionsPassTheReviewAPIsChecks(t *testing.T) {
	store := newCardStore(messageRequest("req-1", "slack"))
	pdw, _ := reviewCardMux(store)
	post := func(action, bearer, origin, body string) *httptest.ResponseRecorder {
		headers := map[string]string{"Authorization": "Bearer web-inline:" + bearer, "X-PDW-Client": "web-inline", "Content-Type": "application/json"}
		if origin != "" {
			headers["Origin"] = origin
		}
		return serve(pdw, http.MethodPost, mutations.APIPath+"/requests/req-1/"+action, headers, body)
	}
	save := "mutations/mut-1/update-slack-message"
	for _, origin := range []string{"", "null", framingOrigin, "http://pdw.example.com", cardPDWOrigin + ".example.org"} {
		for _, action := range []string{"approve", "reject", save} {
			if got := post(action, muxAPITestSecret, origin, `{"text":"x"}`); got.Code != http.StatusForbidden {
				t.Errorf("%s from %q: %d %s", action, origin, got.Code, got.Body)
			}
		}
	}
	for _, action := range []string{"approve", "reject", save} {
		if got := post(action, "wrong", cardPDWOrigin, `{"text":"x"}`); got.Code != http.StatusUnauthorized {
			t.Errorf("%s with a wrong token: %d", action, got.Code)
		}
	}
	read := serve(pdw, http.MethodGet, mutations.APIPath+"/requests/req-1", map[string]string{"Authorization": "Bearer web-inline:" + muxAPITestSecret, "X-PDW-Client": "web-inline", "Origin": framingOrigin}, "")
	if read.Code != http.StatusForbidden {
		t.Errorf("a read from the framing page: %d", read.Code)
	}
	if got := store.get("req-1"); len(store.decided()) != 0 || savedText(got) != "First draft" {
		t.Fatalf("something was done: %v %q", store.decided(), savedText(got))
	}

	if got := post(save+"?expected_revision=1", muxAPITestSecret, cardPDWOrigin, `{"text":"Second draft"}`); got.Code != http.StatusOK {
		t.Fatalf("save: %d %s", got.Code, got.Body)
	}
	for _, action := range []string{"approve", save} {
		got := post(action+"?expected_revision=1", muxAPITestSecret, cardPDWOrigin, `{"text":"Late"}`)
		if got.Code != http.StatusConflict || !strings.Contains(got.Body.String(), `"conflict":true`) {
			t.Errorf("%s of an earlier version: %d %s", action, got.Code, got.Body)
		}
	}
	if got := post("approve?expected_revision=x", muxAPITestSecret, cardPDWOrigin, ""); got.Code != http.StatusBadRequest {
		t.Errorf("a malformed revision: %d", got.Code)
	}
	if got := store.get("req-1"); len(store.decided()) != 0 || savedText(got) != "Second draft" {
		t.Fatalf("something was done: %v %q", store.decided(), savedText(got))
	}
	if got := post("approve?expected_revision=2", muxAPITestSecret, cardPDWOrigin, ""); got.Code != http.StatusOK || !slices.Equal(store.decided(), []string{"approve req-1 by app:web-inline"}) {
		t.Fatalf("approve: %d %s, %v", got.Code, got.Body, store.decided())
	}
}

// A browser shows no page which origin a message was meant for, so this reads
// the code: one place sends, to the trusted origin, and nothing listens.
func TestTheCardSendsToOneOriginAndListensToNone(t *testing.T) {
	source, err := os.ReadFile("../webapp/static/review_card.js")
	if err != nil {
		t.Fatal(err)
	}
	code := string(source)
	if strings.Count(code, "postMessage(") != 1 || !strings.Contains(code, "window.parent.postMessage({ jsonrpc: \"2.0\", method, params }, target)") {
		t.Error("a message goes somewhere else than to the trusted origin")
	}
	if strings.Contains(code, "\"message\"") || strings.Contains(code, "onmessage") {
		t.Error("the card listens to messages")
	}
}
