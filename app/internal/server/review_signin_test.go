package server

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/accesstokens"
	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/onepassword"
	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
)

// The `review` sign-in (auth/review_signin.go) through PDW's real handler: one
// configured page may show the review app for any request, and nothing else.

const (
	reviewOrigin   = "https://reviews.example.com"
	reviewRedirect = reviewOrigin + "/oauth/callback"
	reviewVerifier = "example-code-verifier-that-is-43-characters!"
)

// reviewStore also keeps who edited, left out and put back.
type reviewStore struct {
	cardStore
	edits *[]string
}

func (s reviewStore) EditMutation(ctx context.Context, id, mutationID string, input mutations.EditMutationInput, actor string) (mutations.Mutation, error) {
	m, err := s.cardStore.EditMutation(ctx, id, mutationID, input, actor)
	if err == nil {
		s.mu.Lock()
		*s.edits = append(*s.edits, "edit "+id+" by "+actor)
		s.mu.Unlock()
	}
	return m, err
}

func (s reviewStore) recorded(m mutations.Mutation, err error, action, actor string) (mutations.Mutation, error) {
	if err == nil {
		s.mu.Lock()
		*s.edits = append(*s.edits, action+" "+m.ID+" by "+actor)
		s.mu.Unlock()
	}
	return m, err
}

func (s reviewStore) RemoveMutation(ctx context.Context, id, mutationID string, revision int64, actor string) (mutations.Mutation, error) {
	m, err := s.cardStore.RemoveMutation(ctx, id, mutationID, revision, actor)
	return s.recorded(m, err, "remove", actor)
}

func (s reviewStore) RestoreMutation(ctx context.Context, id, mutationID string, revision int64, actor string) (mutations.Mutation, error) {
	m, err := s.cardStore.RestoreMutation(ctx, id, mutationID, revision, actor)
	return s.recorded(m, err, "restore", actor)
}

// flakyTokens is a token store that can stop answering.
type flakyTokens struct {
	accesstokens.Store
	down atomic.Bool
}

var errTokenStoreDown = errors.New("connection refused")

func (f *flakyTokens) Get(ctx context.Context, id string) (accesstokens.Token, string, error) {
	if f.down.Load() {
		return accesstokens.Token{}, "", errTokenStoreDown
	}
	return f.Store.Get(ctx, id)
}

func (f *flakyTokens) InsertNew(ctx context.Context, token accesstokens.Token, hash string) (bool, error) {
	if f.down.Load() {
		return false, errTokenStoreDown
	}
	return f.Store.InsertNew(ctx, token, hash)
}

func (f *flakyTokens) ReplaceSecret(ctx context.Context, id, oldHash, newHash string, at time.Time, check func(accesstokens.Token) error) error {
	if f.down.Load() {
		return errTokenStoreDown
	}
	return f.Store.ReplaceSecret(ctx, id, oldHash, newHash, at, check)
}

// reviewPDW is one or more PDW processes over one database.
type reviewPDW struct {
	t      *testing.T
	store  reviewStore
	tokens *flakyTokens
	ahead  atomic.Int64
	http.Handler
	auth   *pdwauth.Service
	grants *accesstokens.Service
}

func (p *reviewPDW) now() time.Time { return time.Now().Add(time.Duration(p.ahead.Load())) }

// process starts another PDW process over the same database.
func (p *reviewPDW) process(origin, redirect string) *reviewPDW {
	p.t.Helper()
	next := &reviewPDW{t: p.t, store: p.store, tokens: p.tokens}
	next.auth = pdwauth.NewService([]byte(muxAPITestSecret), p.now)
	mutationSvc := mutations.NewService(p.store, mutations.Config{BaseURL: cardPDWOrigin, Now: p.now, GmailAccounts: []string{"user@example.com"}})
	next.Handler = NewMux(config.Config{
		Addr: ":0", BaseURL: cardPDWOrigin, SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000,
		ReviewPageOrigin: origin, ReviewPageRedirectURI: redirect,
	}, next.auth, fakeRunner{results: map[string]query.RawResult{}}, mutationSvc)
	// The mux keeps its grants in memory without a database; these processes
	// share one store, and a clock.
	next.grants = accesstokens.NewService(p.tokens, p.now, nil)
	next.auth.SetOAuthGrants(next.grants)
	if page, err := pdwauth.NewReviewPage(origin, redirect); err == nil && page != nil {
		next.auth.SetReviewSignIn(page, next.grants)
	}
	return next
}

func newReviewPDW(t *testing.T, requests ...mutations.Request) *reviewPDW {
	t.Helper()
	first := &reviewPDW{t: t, tokens: &flakyTokens{Store: accesstokens.NewMemoryStore()}, store: reviewStore{newCardStore(requests...), &[]string{}}}
	next := first.process(reviewOrigin, reviewRedirect)
	// The clock of every process is the first one's.
	first.Handler, first.auth, first.grants = next.Handler, next.auth, next.grants
	return first
}

func challengeOf(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func reviewAuthorizeParams() url.Values {
	return url.Values{
		"client_id": {pdwauth.ReviewClientID}, "redirect_uri": {reviewRedirect}, "response_type": {"code"}, "scope": {"review"},
		"code_challenge": {challengeOf(reviewVerifier)}, "code_challenge_method": {"S256"}, "state": {"example-state"},
	}
}

func with(params url.Values, changes ...string) url.Values {
	out := url.Values{}
	for name, values := range params {
		out[name] = slices.Clone(values)
	}
	for i := 0; i < len(changes); i += 2 {
		if changes[i+1] == "" {
			out.Del(changes[i])
		} else {
			out.Set(changes[i], changes[i+1])
		}
	}
	return out
}

func postForm(h http.Handler, path, origin string, form url.Values) *httptest.ResponseRecorder {
	headers := map[string]string{"Content-Type": "application/x-www-form-urlencoded"}
	if origin != "" {
		headers["Origin"] = origin
	}
	return serve(h, http.MethodPost, path, headers, form.Encode())
}

type reviewTokens struct {
	Access    string `json:"access_token"`
	Refresh   string `json:"refresh_token"`
	Scope     string `json:"scope"`
	ExpiresIn int    `json:"expires_in"`
	Error     string `json:"error"`
}

func decodeTokens(t *testing.T, rec *httptest.ResponseRecorder) reviewTokens {
	t.Helper()
	var got reviewTokens
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("token answer: %d %s", rec.Code, rec.Body)
	}
	return got
}

func reviewCode(t *testing.T, h http.Handler) string {
	t.Helper()
	rec := postForm(h, "/oauth/authorize", cardPDWOrigin, with(reviewAuthorizeParams(), "secret_token", muxAPITestSecret))
	back, err := url.Parse(rec.Header().Get("Location"))
	if err != nil || rec.Code != http.StatusFound || !strings.HasPrefix(back.String(), reviewRedirect+"?") {
		t.Fatalf("sign-in: %d to %q: %s", rec.Code, rec.Header().Get("Location"), rec.Body)
	}
	if got := back.Query().Get("state"); got != "example-state" {
		t.Fatalf("state %q", got)
	}
	return back.Query().Get("code")
}

func exchangeForm(code string) url.Values {
	return url.Values{"grant_type": {"authorization_code"}, "client_id": {pdwauth.ReviewClientID}, "code": {code}, "redirect_uri": {reviewRedirect}, "code_verifier": {reviewVerifier}}
}

func refreshForm(refresh string) url.Values {
	return url.Values{"grant_type": {"refresh_token"}, "client_id": {pdwauth.ReviewClientID}, "refresh_token": {refresh}}
}

func reviewSignIn(t *testing.T, h http.Handler) reviewTokens {
	t.Helper()
	rec := postForm(h, "/oauth/token", reviewOrigin, exchangeForm(reviewCode(t, h)))
	got := decodeTokens(t, rec)
	if rec.Code != http.StatusOK || got.Access == "" || got.Refresh == "" || got.Scope != "review" {
		t.Fatalf("exchange: %d %s", rec.Code, rec.Body)
	}
	return got
}

// mcpFrom is one MCP request as a browser page at origin sends it.
func mcpFrom(h http.Handler, origin, bearer, method string, params any) *httptest.ResponseRecorder {
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	headers := map[string]string{"Content-Type": "application/json", "Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-06-18"}
	if bearer != "" {
		headers["Authorization"] = "Bearer " + bearer
	}
	if origin != "" {
		headers["Origin"] = origin
		headers["Sec-Fetch-Site"] = "cross-site"
	}
	return serve(h, http.MethodPost, "/mcp", headers, string(body))
}

func mcpResult(t *testing.T, rec *httptest.ResponseRecorder) json.RawMessage {
	t.Helper()
	var answer struct{ Result, Error json.RawMessage }
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &answer) != nil || answer.Error != nil {
		t.Fatalf("mcp: %d %s", rec.Code, rec.Body)
	}
	return answer.Result
}

func reviewStatus(t *testing.T, h http.Handler, access, id string) (mutations.ReviewStatus, bool) {
	t.Helper()
	text, isError := toolResultText(t, mcpResult(t, mcpFrom(h, reviewOrigin, access, "tools/call", map[string]any{"name": mutations.ReviewStatusToolName, "arguments": map[string]any{"request_id": id}})))
	var status mutations.ReviewStatus
	if !isError {
		if err := json.Unmarshal([]byte(text), &status); err != nil {
			t.Fatal(err)
		}
	}
	return status, isError
}

// signedLink splits an inline_url into the frame's path and its signed form.
func signedLink(t *testing.T, raw string) (string, url.Values) {
	t.Helper()
	link, err := url.Parse(raw)
	if err != nil || link.Query().Get("sig") == "" {
		t.Fatalf("inline_url %q", raw)
	}
	return link.Path, link.Query()
}

func (p *reviewPDW) onlyGrant() accesstokens.Token {
	p.t.Helper()
	listed, err := p.grants.List(context.Background())
	if err != nil || len(listed) != 1 {
		p.t.Fatalf("grants: %+v %v", listed, err)
	}
	return listed[0]
}

// The whole sign-in, and every kind of decision on requests somebody else filed.
func TestAReviewSignInShowsTheAppAndDecidesAnyRequest(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, messageRequest("req-1", "slack"), messageRequest("req-2", "slack"))
	tokens := reviewSignIn(t, pdw)
	if tokens.ExpiresIn != 15*60 {
		t.Errorf("access token lives %d s", tokens.ExpiresIn)
	}
	grant := pdw.onlyGrant()
	if grant.Scope != "review" || grant.Kind != accesstokens.KindOAuth || grant.IdleTimeout != 30*24*time.Hour {
		t.Errorf("grant %+v", grant)
	}
	app := string(mcpResult(t, mcpFrom(pdw, reviewOrigin, tokens.Access, "resources/read", map[string]any{"uri": mutations.ReviewAppURI})))
	if !strings.Contains(app, "mutation_review_status") || !strings.Contains(app, cardPDWOrigin) {
		t.Fatalf("the app: %.200s", app)
	}

	status, _ := reviewStatus(t, pdw, tokens.Access, "req-1")
	path, signed := signedLink(t, status.InlineURL)
	if got := serve(pdw, http.MethodGet, path+"?"+signed.Encode(), nil, ""); got.Code != http.StatusOK || !strings.Contains(got.Body.String(), `state: "ready"`) {
		t.Fatalf("frame: %d", got.Code)
	}
	actor := " by app:inline:grant:" + grant.ID
	edit := with(signed, "payload", `{"fields":{"text":"Second draft"}}`, "expected_revision", strconv.FormatInt(status.Revision, 10))
	if got := postForm(pdw, path+"/mutations/mut-1/edit", "null", edit); got.Code != http.StatusOK || savedText(pdw.store.get("req-1")) != "Second draft" {
		t.Fatalf("edit: %d %s", got.Code, got.Body)
	}
	if want := []string{"edit req-1" + actor}; !slices.Equal(*pdw.store.edits, want) {
		t.Errorf("edits %v, want %v", *pdw.store.edits, want)
	}
	if got := postForm(pdw, path+"/approve", "null", with(signed, "expected_revision", "2")); got.Code != http.StatusOK {
		t.Fatalf("approve: %d %s", got.Code, got.Body)
	}
	status, _ = reviewStatus(t, pdw, tokens.Access, "req-2")
	path, signed = signedLink(t, status.InlineURL)
	if got := postForm(pdw, path+"/reject", "null", signed); got.Code != http.StatusOK {
		t.Fatalf("reject: %d %s", got.Code, got.Body)
	}
	if got, want := pdw.store.decided(), []string{"approve req-1" + actor, "reject req-2" + actor}; !slices.Equal(got, want) {
		t.Errorf("decisions %v, want %v", got, want)
	}
	if status, _ := reviewStatus(t, pdw, tokens.Access, "req-1"); status.Status != "approved" || status.InlineURL != "" {
		t.Errorf("after the decision: %q %q", status.Status, status.InlineURL)
	}
	if _, isError := reviewStatus(t, pdw, tokens.Access, "no-such-request"); !isError {
		t.Error("a request that does not exist has a status")
	}
}

func TestTheReviewSignInPageSaysWhatItGrants(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t)
	ask := reviewAuthorizeParams()
	ask.Set("secret_token", "typed-into-an-address")
	ask.Set("client_name", "Somebody Else")
	rec := serve(pdw, http.MethodGet, "/oauth/authorize?"+ask.Encode(), nil, "")
	page := rec.Body.String()
	for _, want := range []string{"approve, edit and reject", reviewRedirect, `method="post"`, `action="/oauth/authorize"`, `name="secret_token"`, `value="` + challengeOf(reviewVerifier) + `"`} {
		if rec.Code != http.StatusOK || !strings.Contains(page, want) {
			t.Errorf("%d: the page lacks %q", rec.Code, want)
		}
	}
	for _, bad := range []string{`name="client_name"`, "Somebody Else", "typed-into-an-address"} {
		if strings.Contains(page, bad) {
			t.Errorf("the page has %q", bad)
		}
	}
	if rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("Referrer-Policy") != "no-referrer" || !strings.Contains(rec.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'") {
		t.Errorf("headers %v", rec.Header())
	}

	// A wrong secret asks again on the same page and repeats nothing typed.
	wrong := postForm(pdw, "/oauth/authorize", cardPDWOrigin, with(reviewAuthorizeParams(), "secret_token", "not-the-secret"))
	if wrong.Code != http.StatusUnauthorized || wrong.Header().Get("Location") != "" || !strings.Contains(wrong.Body.String(), "approve, edit and reject") || strings.Contains(wrong.Body.String(), "not-the-secret") {
		t.Errorf("wrong secret: %d %s", wrong.Code, wrong.Body)
	}
	// The secret counts only when it was typed into the form, never in the address.
	inAddress := postForm(pdw, "/oauth/authorize?secret_token="+url.QueryEscape(muxAPITestSecret), cardPDWOrigin, reviewAuthorizeParams())
	if inAddress.Code != http.StatusUnauthorized {
		t.Errorf("secret in the address: %d", inAddress.Code)
	}
	right := postForm(pdw, "/oauth/authorize", cardPDWOrigin, with(reviewAuthorizeParams(), "secret_token", muxAPITestSecret, "client_name", "Somebody Else"))
	if location := right.Header().Get("Location"); right.Code != http.StatusFound || strings.Contains(location, muxAPITestSecret) || !strings.HasPrefix(location, reviewRedirect+"?") {
		t.Fatalf("right secret: %d", right.Code)
	}
	code, _ := url.Parse(right.Header().Get("Location"))
	if got := postForm(pdw, "/oauth/token", reviewOrigin, exchangeForm(code.Query().Get("code"))); got.Code != http.StatusOK {
		t.Fatalf("exchange: %d %s", got.Code, got.Body)
	}
	if name := pdw.onlyGrant().ClientName; name != pdwauth.ReviewClientID {
		t.Errorf("client name %q", name)
	}
}

// registeredClient is an ordinary connector that asked for scope.
func registeredClient(t *testing.T, h http.Handler, redirect, scope string) string {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"redirect_uris": []string{redirect}, "scope": scope})
	rec := serve(h, http.MethodPost, "/oauth/register", map[string]string{"Content-Type": "application/json"}, string(body))
	var got struct {
		ClientID string `json:"client_id"`
	}
	if json.Unmarshal(rec.Body.Bytes(), &got) != nil || got.ClientID == "" {
		t.Fatalf("register: %d %s", rec.Code, rec.Body)
	}
	return got.ClientID
}

func TestReviewIsGivenToOneClientAtOneAddress(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t)
	other := registeredClient(t, pdw, reviewRedirect, "")
	for name, params := range map[string]url.Values{
		"another client":                 with(reviewAuthorizeParams(), "client_id", other),
		"another client, among scopes":   with(reviewAuthorizeParams(), "client_id", other, "scope", "query review"),
		"another client, second scope":   {"client_id": {other}, "redirect_uri": {reviewRedirect}, "response_type": {"code"}, "scope": {"query", "review"}, "code_challenge": {challengeOf(reviewVerifier)}, "code_challenge_method": {"S256"}},
		"no client":                      with(reviewAuthorizeParams(), "client_id", ""),
		"another address":                with(reviewAuthorizeParams(), "redirect_uri", "https://other.example.com/oauth/callback"),
		"another path":                   with(reviewAuthorizeParams(), "redirect_uri", reviewRedirect+"/"),
		"another query":                  with(reviewAuthorizeParams(), "redirect_uri", reviewRedirect+"?next=1"),
		"another case":                   with(reviewAuthorizeParams(), "redirect_uri", strings.ToUpper(reviewRedirect)),
		"loopback":                       with(reviewAuthorizeParams(), "redirect_uri", "http://127.0.0.1:8123/oauth/callback"),
		"localhost":                      with(reviewAuthorizeParams(), "redirect_uri", "http://localhost/oauth/callback"),
		"no address":                     with(reviewAuthorizeParams(), "redirect_uri", ""),
		"scope query":                    with(reviewAuthorizeParams(), "scope", "query"),
		"both scopes":                    with(reviewAuthorizeParams(), "scope", "review query"),
		"no scope":                       with(reviewAuthorizeParams(), "scope", ""),
		"no challenge":                   with(reviewAuthorizeParams(), "code_challenge", ""),
		"plain challenge":                with(reviewAuthorizeParams(), "code_challenge_method", "plain"),
		"no response type":               with(reviewAuthorizeParams(), "response_type", ""),
		"the review client and a second": {"client_id": {other, pdwauth.ReviewClientID}, "redirect_uri": {reviewRedirect}, "response_type": {"code"}, "scope": {"review"}, "code_challenge": {challengeOf(reviewVerifier)}, "code_challenge_method": {"S256"}},
	} {
		// Refused before anyone is asked for the secret, and with it.
		if rec := serve(pdw, http.MethodGet, "/oauth/authorize?"+params.Encode(), nil, ""); rec.Code != http.StatusBadRequest || strings.Contains(rec.Body.String(), "secret_token") {
			t.Errorf("%s: page %d", name, rec.Code)
		}
		if rec := postForm(pdw, "/oauth/authorize", cardPDWOrigin, with(params, "secret_token", muxAPITestSecret, "client_name", "claude")); rec.Code != http.StatusBadRequest || rec.Header().Get("Location") != "" {
			t.Errorf("%s: sign-in %d to %q", name, rec.Code, rec.Header().Get("Location"))
		}
	}
	if rec := serve(pdw, http.MethodPost, "/oauth/register", map[string]string{"Content-Type": "application/json"}, `{"redirect_uris":["`+reviewRedirect+`"],"scope":"review"}`); rec.Code != http.StatusBadRequest {
		t.Errorf("registering for review: %d %s", rec.Code, rec.Body)
	}
	// The same address as an ordinary connector stays an ordinary connector.
	form := with(reviewAuthorizeParams(), "client_id", other, "scope", "query", "secret_token", muxAPITestSecret, "client_name", "claude")
	back, _ := url.Parse(postForm(pdw, "/oauth/authorize", "", form).Header().Get("Location"))
	exchange := with(exchangeForm(back.Query().Get("code")), "client_id", other)
	if got := postForm(pdw, "/oauth/token", "", with(exchange, "scope", "review")); got.Code != http.StatusBadRequest {
		t.Errorf("query code exchanged for review: %d %s", got.Code, got.Body)
	}
	if got := decodeTokens(t, postForm(pdw, "/oauth/token", "", exchange)); got.Scope != "query" {
		t.Errorf("scope %q", got.Scope)
	}
}

func TestAReviewCodeIsBoundAndSingleUse(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t)
	other := registeredClient(t, pdw, reviewRedirect, "")
	for name, change := range map[string][]string{
		"another client": {"client_id", other}, "no client": {"client_id", ""}, "another address": {"redirect_uri", "https://other.example.com/"},
		"another verifier": {"code_verifier", "wrong"}, "scope query": {"scope", "query"}, "more scope": {"scope", "review query"},
	} {
		if got := postForm(pdw, "/oauth/token", reviewOrigin, with(exchangeForm(reviewCode(t, pdw)), change...)); got.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", name, got.Code, got.Body)
		}
	}
	// Another process, or this one after a restart, knows a used code too; and
	// a code that was used twice ends what it opened.
	code := reviewCode(t, pdw)
	first := decodeTokens(t, postForm(pdw, "/oauth/token", reviewOrigin, exchangeForm(code)))
	if first.Access == "" {
		t.Fatal("no first token")
	}
	again := postForm(pdw.process(reviewOrigin, reviewRedirect), "/oauth/token", reviewOrigin, exchangeForm(code))
	if got := decodeTokens(t, again); again.Code != http.StatusBadRequest || got.Error != "invalid_grant" {
		t.Errorf("code replay: %d %s", again.Code, again.Body)
	}
	if got := mcpFrom(pdw, reviewOrigin, first.Access, "tools/list", map[string]any{}); got.Code != http.StatusUnauthorized {
		t.Errorf("after a code replay: %d", got.Code)
	}
}

func TestAReviewTokenReachesTheReviewAppAndNothingElseOnMCP(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, messageRequest("req-1", "slack"))
	tokens := reviewSignIn(t, pdw)
	names := func(method, list, key string) []string {
		var listed map[string]json.RawMessage
		var items []map[string]any
		if err := json.Unmarshal(mcpResult(t, mcpFrom(pdw, reviewOrigin, tokens.Access, method, map[string]any{})), &listed); err != nil || json.Unmarshal(listed[list], &items) != nil {
			t.Fatalf("%s: %v", method, listed)
		}
		out := []string{}
		for _, item := range items {
			out = append(out, fmt.Sprint(item[key]))
		}
		return out
	}
	if got := names("tools/list", "tools", "name"); !slices.Equal(got, []string{mutations.ReviewStatusToolName}) {
		t.Errorf("tools %v", got)
	}
	if got := names("resources/list", "resources", "uri"); !slices.Equal(got, []string{mutations.ReviewAppURI}) {
		t.Errorf("resources %v", got)
	}

	// Every tool any other login has, and one of a connected server.
	query := oauthAccessTokenFrom(t, pdw)
	var all struct{ Tools []struct{ Name string } }
	if err := json.Unmarshal(mcpResult(t, mcpFrom(pdw, "", query, "tools/list", map[string]any{})), &all); err != nil || len(all.Tools) < 10 {
		t.Fatalf("%d tools: %v", len(all.Tools), err)
	}
	called := []string{"connections", "connection_call", "example__tool"}
	for _, tool := range all.Tools {
		if tool.Name != mutations.ReviewStatusToolName {
			called = append(called, tool.Name)
		}
	}
	for _, must := range []string{"query", "search", "propose_mutation", "withdraw_mutation", "cli_authorize", "readme"} {
		if !slices.Contains(called, must) {
			t.Errorf("%s was not tried", must)
		}
	}
	for _, name := range called {
		if got := mcpFrom(pdw, reviewOrigin, tokens.Access, "tools/call", map[string]any{"name": name, "arguments": map[string]any{}}); !strings.Contains(got.Body.String(), `unknown tool`) {
			t.Errorf("%s: %d %s", name, got.Code, got.Body)
		}
	}
	for _, uri := range []string{mutations.ApprovalTokenAppURI, "ui://connections/example/view", "file:///etc/passwd"} {
		if got := mcpFrom(pdw, reviewOrigin, tokens.Access, "resources/read", map[string]any{"uri": uri}); strings.Contains(got.Body.String(), `"contents"`) || !strings.Contains(got.Body.String(), `"error"`) {
			t.Errorf("%s: %d %.200s", uri, got.Code, got.Body)
		}
	}
	hello := string(mcpResult(t, mcpFrom(pdw, reviewOrigin, tokens.Access, "initialize", map[string]any{"protocolVersion": "2025-06-18", "clientInfo": map[string]any{"name": "page", "version": "1"}, "capabilities": map[string]any{}})))
	if strings.Contains(hello, "timeline.events") {
		t.Errorf("the warehouse guide went to the review page: %.200s", hello)
	}
}

// oauthAccessTokenFrom is oauthAccessToken without a listening server.
func oauthAccessTokenFrom(t *testing.T, h http.Handler) string {
	t.Helper()
	return queryLogin(t, h).Access
}

func queryLogin(t *testing.T, h http.Handler) reviewTokens {
	t.Helper()
	const redirect = "https://connector.example.org/callback"
	client := registeredClient(t, h, redirect, "")
	form := url.Values{"client_id": {client}, "redirect_uri": {redirect}, "response_type": {"code"}, "code_challenge": {challengeOf(reviewVerifier)}, "code_challenge_method": {"S256"}, "secret_token": {muxAPITestSecret}, "client_name": {"claude-test"}}
	back, _ := url.Parse(postForm(h, "/oauth/authorize", "", form).Header().Get("Location"))
	rec := postForm(h, "/oauth/token", "", url.Values{"grant_type": {"authorization_code"}, "client_id": {client}, "code": {back.Query().Get("code")}, "redirect_uri": {redirect}, "code_verifier": {reviewVerifier}})
	got := decodeTokens(t, rec)
	if got.Access == "" || got.Scope != "query" {
		t.Fatalf("query login: %d %s", rec.Code, rec.Body)
	}
	return got
}

// Every other route answers a review token as it answers a made-up one.
func TestAReviewTokenReachesNoOtherRoute(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, messageRequest("req-1", "slack"))
	tokens := reviewSignIn(t, pdw)
	for _, route := range []string{
		"GET /api/tools", "POST /api/tools/sql", "POST /api/tools/search", "POST /api/tools/propose_mutation", "POST /api/tools/withdraw_mutation", "POST /api/tools/connection_call",
		"GET /api/connections", "POST /api/connections/example/share", "GET " + onepassword.APIPath,
		"GET " + accesstokens.TokensPath, "POST " + accesstokens.TokensPath, "DELETE " + accesstokens.TokensPath + "/example", "GET " + pdwauth.IssuerChildrenPath, "POST " + pdwauth.IssuerChildrenPath,
		"GET " + mutations.APIPath + "/requests", "GET " + mutations.APIPath + "/requests/req-1", "POST " + mutations.APIPath + "/requests/req-1/approve", "POST " + mutations.APIPath + "/requests/req-1/reject", "POST " + mutations.APIPath + "/requests/req-1/close-unknown",
		"GET " + mutations.PolicyAPIPath, "GET " + mutations.ApprovalTokensAdminPath, "GET " + mutations.TextBlocksAPIPath,
		"POST " + pdwauth.ApprovalTokenRequestsPath, "GET " + mutations.ApprovalTokenPath + "/requests/req-1", "POST " + mutations.ApprovalTokenPath + "/requests/req-1/approve",
		"POST " + push.RegisterPath, "POST " + push.SendPath, "POST " + push.TestPath, "GET " + push.CategoriesPath,
		"GET /api/external-feeds", "GET /api/external-feeds/voice-memos", "GET /api/feed", "POST /api/feed/events", "GET /api/feed/article", "POST /api/cli/bootstrap",
		"GET " + mutations.InlineReviewPath + "/requests/req-1", "POST " + mutations.InlineReviewPath + "/requests/req-1/approve", "GET " + mutations.ApprovalTokenInlinePath + "example",
	} {
		method, path, _ := strings.Cut(route, " ")
		made := serve(pdw, method, path, map[string]string{"Authorization": "Bearer page:pdw_madeup0000000000_x", "Origin": "null"}, "")
		if made.Code < 400 {
			t.Fatalf("%s answers anybody: %d", route, made.Code)
		}
		for _, bearer := range []string{tokens.Access, "page:" + tokens.Access, "page:" + tokens.Refresh} {
			got := serve(pdw, method, path, map[string]string{"Authorization": "Bearer " + bearer, "Origin": "null"}, "")
			if got.Code != made.Code || got.Header().Get("Access-Control-Allow-Origin") == reviewOrigin {
				t.Errorf("%s: %d, a made-up token gets %d", route, got.Code, made.Code)
			}
		}
	}
	if len(pdw.store.decided()) != 0 {
		t.Errorf("decided %v", pdw.store.decided())
	}
}

// Nothing any other login holds gets review rights over MCP.
func TestNoOtherCredentialHasReviewRights(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, messageRequest("req-1", "slack"))
	admin := map[string]string{"Authorization": "Bearer admin:" + muxAPITestSecret, "Content-Type": "application/json"}
	credentials := map[string]string{"root": muxAPITestSecret, "approval token": pdwauth.ApprovalTokenPrefix + "example", "approval claim": pdwauth.ApprovalClaimPrefix + "example"}
	for _, scope := range []string{"full", "agent", "issuer", "feed_shelf", "reviewer"} {
		rec := serve(pdw, http.MethodPost, accesstokens.TokensPath, admin, `{"client_name":"example","scope":"`+scope+`","ttl":"30d"}`)
		var issued struct{ Token string }
		if json.Unmarshal(rec.Body.Bytes(), &issued) != nil || issued.Token == "" {
			t.Fatalf("%s: %d %s", scope, rec.Code, rec.Body)
		}
		credentials[scope] = issued.Token
	}
	for name, credential := range credentials {
		for _, bearer := range []string{credential, "example:" + credential} {
			for _, origin := range []string{"", reviewOrigin} {
				if got := mcpFrom(pdw, origin, bearer, "tools/call", map[string]any{"name": mutations.ReviewStatusToolName, "arguments": map[string]any{"request_id": "req-1"}}); got.Code != http.StatusUnauthorized {
					t.Errorf("%s on /mcp: %d %s", name, got.Code, got.Body)
				}
			}
		}
		if got := postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(credential)); got.Code != http.StatusBadRequest {
			t.Errorf("%s as a refresh token: %d", name, got.Code)
		}
		if got := postForm(pdw, "/oauth/token", reviewOrigin, exchangeForm(credential)); got.Code != http.StatusBadRequest {
			t.Errorf("%s as a code: %d", name, got.Code)
		}
	}
	if rec := serve(pdw, http.MethodPost, accesstokens.TokensPath, admin, `{"client_name":"example","scope":"review"}`); rec.Code != http.StatusBadRequest {
		t.Errorf("a static token with scope review: %d", rec.Code)
	}

	query := queryLogin(t, pdw)
	ask := map[string]any{"name": mutations.ReviewStatusToolName, "arguments": map[string]any{"request_id": "req-1"}}
	if text, isError := toolResultText(t, mcpResult(t, mcpFrom(pdw, "", query.Access, "tools/call", ask))); !isError || !strings.Contains(text, "no mutation request") {
		t.Errorf("a query login read another's request: %s", text)
	}
	// It is refused from the review page's origin, as from every other today.
	if got := mcpFrom(pdw, reviewOrigin, query.Access, "tools/list", map[string]any{}); got.Code != http.StatusForbidden {
		t.Errorf("a query login from the page: %d", got.Code)
	}
	if got := postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(query.Refresh)); got.Code != http.StatusBadRequest {
		t.Errorf("a query refresh as the review client: %d %s", got.Code, got.Body)
	}
	raise := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {query.Refresh}}
	if got := postForm(pdw, "/oauth/token", "", with(raise, "scope", "review")); got.Code != http.StatusBadRequest {
		t.Errorf("a query login raised to review: %d %s", got.Code, got.Body)
	}
	// Query refreshes as it did: the old refresh token keeps working.
	for range 2 {
		if got := decodeTokens(t, postForm(pdw, "/oauth/token", "", raise)); got.Scope != "query" || got.ExpiresIn != 86400 {
			t.Errorf("query refresh: %+v", got.Scope)
		}
	}
}

func preflight(h http.Handler, path, origin, method, headers string) *httptest.ResponseRecorder {
	return serve(h, http.MethodOptions, path, map[string]string{"Origin": origin, "Access-Control-Request-Method": method, "Access-Control-Request-Headers": headers}, "")
}

func TestOnlyTheReviewPageMayReadAcrossOrigins(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, messageRequest("req-1", "slack"))
	tokens := reviewSignIn(t, pdw)
	for path, asked := range map[string]string{"/mcp": "authorization,content-type,mcp-protocol-version,mcp-session-id,last-event-id,mcp-method,mcp-name,accept", "/oauth/token": "content-type"} {
		got := preflight(pdw, path, reviewOrigin, http.MethodPost, asked)
		h := got.Header()
		if got.Code != http.StatusNoContent || h.Get("Access-Control-Allow-Origin") != reviewOrigin || !strings.Contains(h.Get("Access-Control-Allow-Methods"), "POST") || len(h.Values("Access-Control-Allow-Credentials")) != 0 {
			t.Errorf("%s preflight: %d %v", path, got.Code, h)
		}
		for _, name := range strings.Split(asked, ",") {
			if !slices.Contains(strings.Split(strings.ToLower(h.Get("Access-Control-Allow-Headers")), ", "), name) {
				t.Errorf("%s preflight refuses %s", path, name)
			}
		}
	}

	others := []string{"null", "*", "https://other.example.com", "http://reviews.example.com", reviewOrigin + ":8443", reviewOrigin + ".example.org", strings.ToUpper(reviewOrigin), reviewOrigin + "/", ""}
	for _, origin := range others {
		for _, path := range []string{"/mcp", "/oauth/token"} {
			got := preflight(pdw, path, origin, http.MethodPost, "authorization")
			if got.Code < 400 || len(got.Header().Values("Access-Control-Allow-Origin")) != 0 || !slices.Contains(got.Header().Values("Vary"), "Origin") {
				t.Errorf("%s preflight from %q: %d %v", path, origin, got.Code, got.Header())
			}
		}
		if origin == "" {
			continue
		}
		if got := mcpFrom(pdw, origin, tokens.Access, "tools/list", map[string]any{}); got.Code != http.StatusForbidden || len(got.Header().Values("Access-Control-Allow-Origin")) != 0 {
			t.Errorf("/mcp from %q: %d %v", origin, got.Code, got.Header())
		}
		if got := postForm(pdw, "/oauth/token", origin, refreshForm(tokens.Refresh)); got.Code != http.StatusForbidden || len(got.Header().Values("Access-Control-Allow-Origin")) != 0 {
			t.Errorf("/oauth/token from %q: %d %s", origin, got.Code, got.Body)
		}
		if got := postForm(pdw, "/oauth/token", origin, exchangeForm(reviewCode(t, pdw))); got.Code != http.StatusForbidden {
			t.Errorf("a code from %q: %d", origin, got.Code)
		}
	}

	readable := func(what string, got *httptest.ResponseRecorder, code int) {
		t.Helper()
		h := got.Header()
		if got.Code != code || !slices.Equal(h.Values("Access-Control-Allow-Origin"), []string{reviewOrigin}) || !slices.Contains(h.Values("Vary"), "Origin") || len(h.Values("Access-Control-Allow-Credentials")) != 0 {
			t.Errorf("%s: %d (want %d) %v", what, got.Code, code, h)
		}
	}
	list := func(bearer string) *httptest.ResponseRecorder {
		return mcpFrom(pdw, reviewOrigin, bearer, "tools/list", map[string]any{})
	}
	readable("a good call", list(tokens.Access), http.StatusOK)
	readable("no token", list(""), http.StatusUnauthorized)
	readable("a bad token", list("made-up"), http.StatusUnauthorized)
	readable("a bad refresh", postForm(pdw, "/oauth/token", reviewOrigin, refreshForm("made-up")), http.StatusBadRequest)
	pdw.tokens.down.Store(true)
	readable("an outage", list(tokens.Access), http.StatusServiceUnavailable)
	readable("an outage at refresh", postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(tokens.Refresh)), http.StatusServiceUnavailable)
	pdw.tokens.down.Store(false)
	readable("a refresh", postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(tokens.Refresh)), http.StatusOK)

	// Nowhere else.
	for _, path := range []string{"/oauth/register", "/oauth/authorize", "/oauth/jwks", "/.well-known/oauth-protected-resource", "/.well-known/oauth-authorization-server", "/api/tools", "/healthz", "/version", "/"} {
		for _, got := range []*httptest.ResponseRecorder{preflight(pdw, path, reviewOrigin, http.MethodPost, "content-type"), serve(pdw, http.MethodGet, path, map[string]string{"Origin": reviewOrigin}, "")} {
			if len(got.Header().Values("Access-Control-Allow-Origin")) != 0 {
				t.Errorf("%s is readable from the page", path)
			}
		}
	}
	for _, path := range []string{"/.well-known/oauth-protected-resource", "/.well-known/oauth-authorization-server"} {
		if got := serve(pdw, http.MethodGet, path, nil, ""); !strings.Contains(got.Body.String(), `"scopes_supported":["query"]`) {
			t.Errorf("%s: %s", path, got.Body)
		}
	}
}

func TestAReviewRefreshReplacesTheTokenAndKeepsTheScope(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t)
	tokens := reviewSignIn(t, pdw)
	for name, change := range map[string][]string{
		"scope query": {"scope", "query"}, "more scope": {"scope", "review query"}, "no client": {"client_id", ""}, "another client": {"client_id", "example"},
	} {
		if got := postForm(pdw, "/oauth/token", reviewOrigin, with(refreshForm(tokens.Refresh), change...)); got.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", name, got.Code, got.Body)
		}
	}
	// None of those used the token up. Another process renews it, as after a restart.
	second := pdw.process(reviewOrigin, reviewRedirect)
	rec := postForm(second, "/oauth/token", reviewOrigin, with(refreshForm(tokens.Refresh), "scope", "review"))
	next := decodeTokens(t, rec)
	if rec.Code != http.StatusOK || next.Scope != "review" || next.ExpiresIn != 15*60 || next.Refresh == "" || next.Refresh == tokens.Refresh || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("refresh: %d %v %s", rec.Code, rec.Header(), rec.Body)
	}
	if got := mcpFrom(pdw, reviewOrigin, next.Access, "tools/list", map[string]any{}); got.Code != http.StatusOK {
		t.Fatalf("renewed access: %d", got.Code)
	}

	// The used one again: the grant ends, everywhere and for good.
	for range 2 {
		again := postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(tokens.Refresh))
		if got := decodeTokens(t, again); again.Code != http.StatusBadRequest || got.Error != "invalid_grant" {
			t.Errorf("a used refresh token: %d %s", again.Code, again.Body)
		}
	}
	if got := postForm(second, "/oauth/token", reviewOrigin, refreshForm(next.Refresh)); got.Code != http.StatusBadRequest {
		t.Errorf("the newest refresh token after a replay: %d", got.Code)
	}
	for _, process := range []http.Handler{pdw, second} {
		if got := mcpFrom(process, reviewOrigin, next.Access, "tools/list", map[string]any{}); got.Code != http.StatusUnauthorized {
			t.Errorf("access after a replay: %d", got.Code)
		}
	}
	if pdw.onlyGrant().RevokedAt.IsZero() {
		t.Error("the grant is not shown as ended")
	}
	// Signing in again works.
	reviewSignIn(t, pdw)
}

// Windows that renew at the same moment never leave two live chains.
func TestReviewRefreshesAtOnceLeaveAtMostOneChain(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t)
	tokens := reviewSignIn(t, pdw)
	processes := []http.Handler{pdw, pdw.process(reviewOrigin, reviewRedirect)}
	answers := make([]*httptest.ResponseRecorder, 8)
	var wg sync.WaitGroup
	for i := range answers {
		wg.Go(func() {
			answers[i] = postForm(processes[i%2], "/oauth/token", reviewOrigin, refreshForm(tokens.Refresh))
		})
	}
	wg.Wait()
	renewed, live := 0, 0
	for _, rec := range answers {
		got := decodeTokens(t, rec)
		if rec.Code != http.StatusOK {
			if got.Error != "invalid_grant" {
				t.Errorf("%d %s", rec.Code, rec.Body)
			}
			continue
		}
		renewed++
		if postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(got.Refresh)).Code == http.StatusOK {
			live++
		}
	}
	if renewed != 1 || live > 1 {
		t.Errorf("%d renewed, %d live", renewed, live)
	}
}

func TestAReviewGrantEnds(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	refused := func(t *testing.T, pdw *reviewPDW, tokens reviewTokens) {
		t.Helper()
		if got := mcpFrom(pdw, reviewOrigin, tokens.Access, "tools/list", map[string]any{}); got.Code != http.StatusUnauthorized {
			t.Errorf("/mcp: %d", got.Code)
		}
		for range 2 {
			rec := postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(tokens.Refresh))
			if got := decodeTokens(t, rec); rec.Code != http.StatusBadRequest || got.Error != "invalid_grant" {
				t.Errorf("refresh: %d %s", rec.Code, rec.Body)
			}
		}
	}
	t.Run("access token after 15 minutes", func(t *testing.T) {
		pdw := newReviewPDW(t)
		tokens := reviewSignIn(t, pdw)
		pdw.ahead.Store(int64(14 * time.Minute))
		if got := mcpFrom(pdw, reviewOrigin, tokens.Access, "tools/list", map[string]any{}); got.Code != http.StatusOK {
			t.Errorf("at 14 minutes: %d", got.Code)
		}
		pdw.ahead.Store(int64(15*time.Minute + time.Second))
		if got := mcpFrom(pdw, reviewOrigin, tokens.Access, "tools/list", map[string]any{}); got.Code != http.StatusUnauthorized {
			t.Errorf("at 15 minutes: %d", got.Code)
		}
	})
	t.Run("revoked", func(t *testing.T) {
		pdw := newReviewPDW(t)
		tokens := reviewSignIn(t, pdw)
		other := pdw.process(reviewOrigin, reviewRedirect)
		// The other process has just checked the grant, and must not remember it.
		if got := mcpFrom(other, reviewOrigin, tokens.Access, "tools/list", map[string]any{}); got.Code != http.StatusOK {
			t.Fatal(got.Code)
		}
		if err := pdw.grants.Revoke(context.Background(), pdw.onlyGrant().ID); err != nil {
			t.Fatal(err)
		}
		if got := mcpFrom(other, reviewOrigin, tokens.Access, "tools/list", map[string]any{}); got.Code != http.StatusUnauthorized {
			t.Errorf("another process after a revoke: %d", got.Code)
		}
		refused(t, pdw, tokens)
	})
	t.Run("30 days unused", func(t *testing.T) {
		pdw := newReviewPDW(t)
		tokens := reviewSignIn(t, pdw)
		pdw.ahead.Store(int64(30*day - time.Minute))
		tokens = decodeTokens(t, postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(tokens.Refresh)))
		if tokens.Access == "" {
			t.Fatal("refused before 30 days")
		}
		pdw.ahead.Store(int64(60 * day))
		refused(t, pdw, tokens)
	})
	t.Run("90 days after sign-in", func(t *testing.T) {
		pdw := newReviewPDW(t)
		tokens := reviewSignIn(t, pdw)
		for at := 20 * day; at < 90*day; at += 20 * day {
			pdw.ahead.Store(int64(at))
			if tokens = decodeTokens(t, postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(tokens.Refresh))); tokens.Access == "" {
				t.Fatalf("refused at %s", at)
			}
		}
		pdw.ahead.Store(int64(90*day - 5*time.Minute))
		if tokens = decodeTokens(t, postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(tokens.Refresh))); tokens.ExpiresIn <= 0 || tokens.ExpiresIn > 5*60 {
			t.Errorf("an access token of %d s outlives the grant", tokens.ExpiresIn)
		}
		pdw.ahead.Store(int64(90*day + time.Second))
		refused(t, pdw, tokens)
	})
}

// A store that cannot answer is "try later", and nothing is lost by it.
func TestAReviewGrantOutageIsTemporary(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, messageRequest("req-1", "slack"))
	tokens := reviewSignIn(t, pdw)
	code := reviewCode(t, pdw)
	status, _ := reviewStatus(t, pdw, tokens.Access, "req-1")
	path, signed := signedLink(t, status.InlineURL)
	pdw.tokens.down.Store(true)
	if got := mcpFrom(pdw, reviewOrigin, tokens.Access, "tools/list", map[string]any{}); got.Code != http.StatusServiceUnavailable || got.Header().Get("WWW-Authenticate") != "" {
		t.Errorf("/mcp: %d %v", got.Code, got.Header())
	}
	for _, form := range []url.Values{refreshForm(tokens.Refresh), exchangeForm(code)} {
		rec := postForm(pdw, "/oauth/token", reviewOrigin, form)
		if got := decodeTokens(t, rec); rec.Code != http.StatusServiceUnavailable || got.Error != "temporarily_unavailable" {
			t.Errorf("%s: %d %s", form.Get("grant_type"), rec.Code, rec.Body)
		}
	}
	if got := postForm(pdw, path+"/approve", "null", signed); got.Code != http.StatusServiceUnavailable || len(pdw.store.decided()) != 0 {
		t.Errorf("approve: %d %v", got.Code, pdw.store.decided())
	}
	pdw.tokens.down.Store(false)
	for _, form := range []url.Values{refreshForm(tokens.Refresh), exchangeForm(code)} {
		if got := postForm(pdw, "/oauth/token", reviewOrigin, form); got.Code != http.StatusOK {
			t.Errorf("%s after the outage: %d %s", form.Get("grant_type"), got.Code, got.Body)
		}
	}
	if got := postForm(pdw, path+"/approve", "null", with(signed, "expected_revision", "1")); got.Code != http.StatusOK {
		t.Errorf("approve after the outage: %d", got.Code)
	}
}

// Every kind that can be edited, through the frame of a review sign-in: the
// edit and the approval after it name the grant, and an edit of an older
// version is refused as for anyone else.
func TestEveryKindOfEditNamesTheReviewGrant(t *testing.T) {
	t.Parallel()
	kinds := map[string]mutations.Request{}
	for _, kind := range []string{"slack", "text", "email"} {
		kinds[kind] = messageRequest(kind, kind)
	}
	for _, kind := range append(formKinds(), moreFormKinds()...) {
		kinds[kind.name] = kind.request(kind.name)
	}
	fields := map[string]string{
		"slack":      `{"text":"Second draft"}`,
		"text":       `{"text":"Second draft"}`,
		"email":      `{"message.subject":"Second subject"}`,
		"print":      `{"copies":3}`,
		"create":     `{"event.summary":"Example dinner"}`,
		"all-day":    `{"event.location":"Room 3"}`,
		"update":     `{"patch.summary":"Example lunch, moved again"}`,
		"delete":     `{"send_updates":"none"}`,
		"thermostat": `{"heat_setpoint":67}`,
		"purge":      `{"display_index":"2"}`,
		"policy":     `{"policy.limits.max_per_day":6}`,
		"filter":     `{"criteria.from":"store@example.com"}`,
		"label":      `{"name":"Second Label"}`,
		"contact":    `{"operations.0.person.names":[{"givenName":"Alexis","familyName":"Rivera","displayName":"Alex Rivera"}]}`,
		"folder":     `{"name":"Example folder"}`,

		mutations.GmailModifyThreadLabelsOperation:     `{"add_labels":["Second Label"]}`,
		mutations.GmailReplaceFilterOperation:          `{"criteria.from":"store@example.com"}`,
		mutations.GmailUpdateLabelOperation:            `{"new_name":"Second Label"}`,
		mutations.GooglePeopleContactsOperation:        `{"operations.0.person.biographies":"Example note"}`,
		mutations.AppleNotesCreateNoteOperation:        `{"body":"Second words"}`,
		mutations.AppleNotesUpdateNoteOperation:        `{"append_body":"Second words"}`,
		mutations.AppleContactsCreateContactOperation:  `{"contact.given_name":"Alexis"}`,
		mutations.AppleContactsUpdateContactOperation:  `{"contact.given_name":"Alexis"}`,
		mutations.AppleContactsMergeContactsOperation:  `{"contact.given_name":"Alexis"}`,
		mutations.GoogleDriveUploadFileOperation:       `{"name":"second.txt"}`,
		mutations.GoogleDriveAddPermissionOperation:    `{"role":"writer"}`,
		mutations.GoogleDriveUpdatePermissionOperation: `{"role":"commenter"}`,
	}
	for name, request := range kinds {
		t.Run(name, func(t *testing.T) {
			pdw := newReviewPDW(t, request)
			tokens := reviewSignIn(t, pdw)
			actor := " by app:inline:grant:" + pdw.onlyGrant().ID
			status, _ := reviewStatus(t, pdw, tokens.Access, name)
			path, signed := signedLink(t, status.InlineURL)
			edit := with(signed, "payload", `{"fields":`+fields[name]+`}`, "expected_revision", "1")
			if got := postForm(pdw, path+"/mutations/mut-1/edit", "null", edit); got.Code != http.StatusOK || pdw.store.get(name).Revision != 2 {
				t.Fatalf("edit: %d %s", got.Code, got.Body)
			}
			if got := postForm(pdw, path+"/mutations/mut-1/edit", "null", edit); got.Code != http.StatusConflict || !strings.Contains(got.Body.String(), `"conflict":true`) {
				t.Errorf("an edit of the version before: %d %s", got.Code, got.Body)
			}
			if want := []string{"edit " + name + actor}; !slices.Equal(*pdw.store.edits, want) {
				t.Errorf("edits %v, want %v", *pdw.store.edits, want)
			}
			if got := postForm(pdw, path+"/approve", "null", with(signed, "expected_revision", "2")); got.Code != http.StatusOK {
				t.Fatalf("approve: %d %s", got.Code, got.Body)
			}
			if want := []string{"approve " + name + actor}; !slices.Equal(pdw.store.decided(), want) {
				t.Errorf("decided %v, want %v", pdw.store.decided(), want)
			}
		})
	}
}

// A link carries the grant it was issued to: the holder cannot change it, and
// it ends with the grant.
func TestAReviewLinkBelongsToItsGrant(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, messageRequest("req-1", "slack"), messageRequest("req-2", "slack"))
	tokens := reviewSignIn(t, pdw)
	grant := pdw.onlyGrant().ID
	status, _ := reviewStatus(t, pdw, tokens.Access, "req-1")
	path, signed := signedLink(t, status.InlineURL)
	sig := signed.Get("sig")
	if !strings.Contains(sig, "."+grant+".") {
		t.Fatalf("the link does not name grant %s", grant)
	}
	otherSignIn := reviewSignIn(t, pdw)
	var second string
	listed, _ := pdw.grants.List(context.Background())
	for _, g := range listed {
		if g.ID != grant {
			second = g.ID
		}
	}
	exp := time.Now().Add(5 * time.Minute)
	for name, changed := range map[string]url.Values{
		"another grant":                   with(signed, "sig", strings.Replace(sig, grant, second, 1)),
		"no grant":                        with(signed, "sig", strings.Replace(sig, "."+grant, "", 1)),
		"empty grant":                     with(signed, "sig", strings.Replace(sig, grant, "", 1)),
		"a later end":                     with(signed, "exp", strconv.FormatInt(exp.Add(time.Hour).Unix(), 10)),
		"an old link with a grant put in": {"exp": {strconv.FormatInt(exp.Unix(), 10)}, "sig": {strings.Replace(pdw.auth.SignInlineReview("req-1", exp), ".", "."+grant+".", 1)}},
	} {
		if got := postForm(pdw, path+"/approve", "null", changed); got.Code != http.StatusForbidden {
			t.Errorf("%s: %d %s", name, got.Code, got.Body)
		}
	}
	if got := postForm(pdw, strings.Replace(path, "req-1", "req-2", 1)+"/approve", "null", signed); got.Code != http.StatusForbidden {
		t.Errorf("another request: %d", got.Code)
	}

	if err := pdw.grants.Revoke(context.Background(), grant); err != nil {
		t.Fatal(err)
	}
	if got := serve(pdw, http.MethodGet, path+"?"+signed.Encode(), nil, ""); got.Code != http.StatusForbidden || strings.Contains(got.Body.String(), "First draft") {
		t.Errorf("the frame after a revoke: %d", got.Code)
	}
	for _, action := range []string{"/approve", "/reject", "/mutations/mut-1/edit"} {
		if got := postForm(pdw, path+action, "null", with(signed, "payload", `{"fields":{"text":"x"}}`)); got.Code != http.StatusForbidden {
			t.Errorf("%s after a revoke: %d", action, got.Code)
		}
	}
	if len(pdw.store.decided()) != 0 || len(*pdw.store.edits) != 0 {
		t.Fatalf("decided %v, edited %v", pdw.store.decided(), *pdw.store.edits)
	}
	// Another sign-in, and a link of the old kind, go on working.
	status, _ = reviewStatus(t, pdw, otherSignIn.Access, "req-1")
	path, signed = signedLink(t, status.InlineURL)
	if got := postForm(pdw, path+"/approve", "null", with(signed, "expected_revision", "1")); got.Code != http.StatusOK {
		t.Errorf("the other sign-in: %d", got.Code)
	}
	old := url.Values{"exp": {strconv.FormatInt(exp.Unix(), 10)}, "sig": {pdw.auth.SignInlineReview("req-2", exp)}}
	if got := postForm(pdw, mutations.InlineReviewPath+"/requests/req-2/reject", "null", old); got.Code != http.StatusOK || !slices.Contains(pdw.store.decided(), "reject req-2 by app:inline") {
		t.Errorf("an old link: %d %v", got.Code, pdw.store.decided())
	}
}

// A live link decides its request. Closing an outcome nobody knows is not among
// what it may do: that is for a web or phone session.
func TestAReviewLinkCannotCloseAnUnknownOutcome(t *testing.T) {
	t.Parallel()
	pdw := newReviewPDW(t, messageRequest("req-1", "slack"))
	status, _ := reviewStatus(t, pdw, reviewSignIn(t, pdw).Access, "req-1")
	path, signed := signedLink(t, status.InlineURL)
	if got := postForm(pdw, path+"/close-unknown", "null", signed); got.Code != http.StatusNotFound {
		t.Errorf("on the link's own page: %d %s", got.Code, got.Body)
	}
	if got := postForm(pdw, mutations.APIPath+"/requests/req-1/close-unknown?"+signed.Encode(), "null", signed); got.Code != http.StatusUnauthorized {
		t.Errorf("on the review API: %d %s", got.Code, got.Body)
	}
	if got := postForm(pdw, path+"/approve", "null", with(signed, "expected_revision", "1")); got.Code != http.StatusOK {
		t.Errorf("the same link approving: %d %s", got.Code, got.Body)
	}
}

// Without both settings, right and of one origin, there is no such sign-in.
func TestTheReviewSignInIsOffUntilConfigured(t *testing.T) {
	t.Parallel()
	on := newReviewPDW(t, messageRequest("req-1", "slack"))
	tokens := reviewSignIn(t, on)
	code := reviewCode(t, on)
	status, _ := reviewStatus(t, on, tokens.Access, "req-1")
	path, signed := signedLink(t, status.InlineURL)
	for name, setting := range map[string][2]string{
		"unset":              {"", ""},
		"no redirect":        {reviewOrigin, ""},
		"no origin":          {"", reviewRedirect},
		"another origin":     {"https://other.example.com", reviewRedirect},
		"another port":       {reviewOrigin + ":8443", reviewRedirect},
		"a path":             {reviewOrigin + "/", reviewRedirect},
		"plain http":         {"http://reviews.example.com", "http://reviews.example.com/oauth/callback"},
		"any origin":         {"*", reviewRedirect},
		"null":               {"null", reviewRedirect},
		"two origins":        {reviewOrigin + " https://other.example.com", reviewRedirect},
		"upper case":         {"https://Reviews.example.com", "https://Reviews.example.com/oauth/callback"},
		"the default port":   {reviewOrigin + ":443", reviewOrigin + ":443/oauth/callback"},
		"a user in it":       {reviewOrigin, "https://user@reviews.example.com/oauth/callback"},
		"a fragment":         {reviewOrigin, reviewRedirect + "#x"},
		"a query":            {reviewOrigin, reviewRedirect + "?x=1"},
		"a longer hostname":  {reviewOrigin, "https://reviews.example.com.example.org/oauth/callback"},
		"a relative address": {reviewOrigin, "/oauth/callback"},
	} {
		t.Run(name, func(t *testing.T) {
			off := on.process(setting[0], setting[1])
			for _, path := range []string{"/mcp", "/oauth/token"} {
				got := preflight(off, path, reviewOrigin, http.MethodPost, "authorization")
				if got.Code < 400 || len(got.Header().Values("Access-Control-Allow-Origin")) != 0 || len(got.Header().Values("Vary")) != 0 {
					t.Errorf("%s preflight: %d %v", path, got.Code, got.Header())
				}
			}
			form := with(reviewAuthorizeParams(), "secret_token", muxAPITestSecret, "client_name", "claude")
			if got := postForm(off, "/oauth/authorize", "", form); got.Code != http.StatusBadRequest {
				t.Errorf("sign-in: %d", got.Code)
			}
			if got := postForm(off, "/oauth/authorize", "", with(form, "scope", "")); got.Code != http.StatusBadRequest {
				t.Errorf("sign-in without a scope: %d", got.Code)
			}
			for _, form := range []url.Values{exchangeForm(code), refreshForm(tokens.Refresh), with(refreshForm(tokens.Refresh), "client_id", "")} {
				if got := postForm(off, "/oauth/token", "", form); got.Code != http.StatusBadRequest {
					t.Errorf("token: %d %s", got.Code, got.Body)
				}
			}
			if got := mcpFrom(off, "", tokens.Access, "tools/list", map[string]any{}); got.Code != http.StatusUnauthorized {
				t.Errorf("/mcp: %d", got.Code)
			}
			if got := postForm(off, path+"/approve", "null", signed); got.Code != http.StatusForbidden {
				t.Errorf("a link: %d", got.Code)
			}
			// An ordinary connector signs in and works as ever.
			if got := mcpFrom(off, "", oauthAccessTokenFrom(t, off), "tools/list", map[string]any{}); got.Code != http.StatusOK {
				t.Errorf("a connector: %d", got.Code)
			}
		})
	}
}

// Listed and revoked like any other grant, with its scope.
func TestAReviewGrantIsListedAndRevokedThroughTheTokenAPI(t *testing.T) {
	t.Parallel()
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	mutationSvc := mutations.NewService(newCardStore(), mutations.Config{BaseURL: cardPDWOrigin})
	pdw := NewMux(config.Config{Addr: ":0", BaseURL: cardPDWOrigin, SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000, ReviewPageOrigin: reviewOrigin, ReviewPageRedirectURI: reviewRedirect}, authSvc, fakeRunner{results: map[string]query.RawResult{}}, mutationSvc)
	tokens := reviewSignIn(t, pdw)
	admin := map[string]string{"Authorization": "Bearer admin:" + muxAPITestSecret}
	var listed struct{ Tokens []accesstokens.TokenView }
	if err := json.Unmarshal(serve(pdw, http.MethodGet, accesstokens.TokensPath, admin, "").Body.Bytes(), &listed); err != nil || len(listed.Tokens) != 1 {
		t.Fatalf("%v %+v", err, listed)
	}
	grant := listed.Tokens[0]
	if grant.Scope != "review" || grant.Kind != "oauth" || grant.Status != "active" || grant.ClientName != pdwauth.ReviewClientID || grant.IdleTimeout != "30d" || grant.ExpiresAt == nil {
		t.Errorf("listed as %+v", grant)
	}
	if got := serve(pdw, http.MethodDelete, accesstokens.TokensPath+"/"+grant.ID, admin, ""); got.Code != http.StatusOK {
		t.Fatalf("revoke: %d", got.Code)
	}
	if got := mcpFrom(pdw, reviewOrigin, tokens.Access, "tools/list", map[string]any{}); got.Code != http.StatusUnauthorized {
		t.Errorf("after a revoke: %d", got.Code)
	}
}

// No secret, code, token or signed link of the whole flow, refusals included,
// is in any log line at any level.
func TestAReviewSignInLeavesNoSecretInTheLogs(t *testing.T) {
	logs := &lockedBuffer{}
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(before) })

	pdw := newReviewPDW(t, messageRequest("req-1", "slack"))
	secrets := map[string]string{"the secret": muxAPITestSecret, "a mistyped secret": "a-mistyped-secret", "the verifier": reviewVerifier, "the state": "example-state"}
	serve(pdw, http.MethodGet, "/oauth/authorize?"+reviewAuthorizeParams().Encode(), nil, "")
	postForm(pdw, "/oauth/authorize", cardPDWOrigin, with(reviewAuthorizeParams(), "secret_token", "a-mistyped-secret"))
	secrets["the code"] = reviewCode(t, pdw)
	first := decodeTokens(t, postForm(pdw, "/oauth/token", reviewOrigin, exchangeForm(secrets["the code"])))
	secrets["access"], secrets["refresh"] = first.Access, first.Refresh
	mcpFrom(pdw, reviewOrigin, first.Access, "resources/read", map[string]any{"uri": mutations.ReviewAppURI})
	status, _ := reviewStatus(t, pdw, first.Access, "req-1")
	path, signed := signedLink(t, status.InlineURL)
	secrets["the link"] = signed.Get("sig")
	serve(pdw, http.MethodGet, path+"?"+signed.Encode(), nil, "")
	postForm(pdw, path+"/mutations/mut-1/edit", "null", with(signed, "payload", `{"fields":{"text":"Second draft"}}`, "expected_revision", "1"))
	postForm(pdw, path+"/approve", "null", with(signed, "expected_revision", "2"))
	next := decodeTokens(t, postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(first.Refresh)))
	secrets["next access"], secrets["next refresh"] = next.Access, next.Refresh
	pdw.tokens.down.Store(true)
	mcpFrom(pdw, reviewOrigin, next.Access, "tools/list", map[string]any{})
	postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(next.Refresh))
	postForm(pdw, path+"/approve", "null", with(signed, "expected_revision", "2"))
	pdw.tokens.down.Store(false)
	serve(pdw, http.MethodGet, "/api/tools", map[string]string{"Authorization": "Bearer page:" + next.Access}, "")
	postForm(pdw, "/oauth/token", "https://other.example.com", refreshForm(next.Refresh))
	postForm(pdw, "/oauth/token", reviewOrigin, exchangeForm(secrets["the code"]))
	postForm(pdw, "/oauth/token", reviewOrigin, refreshForm(first.Refresh))
	mcpFrom(pdw, reviewOrigin, next.Access, "tools/list", map[string]any{})
	postForm(pdw, path+"/approve", "null", with(signed, "expected_revision", "1"))

	logged := logs.String()
	for _, seen := range []string{mutations.ReviewStatusToolName, `"path":"/oauth/token"`, `"path":"/oauth/authorize"`, path + "/approve", "inline review link not checked"} {
		if !strings.Contains(logged, seen) {
			t.Errorf("the logs lack %s, so this test sees nothing", seen)
		}
	}
	for name, secret := range secrets {
		if len(secret) < 8 {
			t.Fatalf("no %s", name)
		}
		// Every part of a signed value, the shared key id aside, and its escaped form.
		for _, part := range append(strings.Split(secret, "."), secret, url.QueryEscape(secret)) {
			if len(part) >= 20 || part == secret {
				if strings.Contains(logged, part) {
					t.Errorf("a log line has %s", name)
				}
			}
		}
	}
	if regexp.MustCompile(`sig=|code=|secret_token=`).MatchString(logged) {
		t.Error("a log line has an address with its query")
	}
}
