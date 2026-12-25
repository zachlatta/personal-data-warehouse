package server

import (
	"context"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/objectstore"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pageheaders"
	"github.com/zachlatta/personal-data-warehouse/app/internal/webapp"
)

// The app answers on more than one hostname: its base URL's and others that
// point at it. Every page has the same headers on each.
var pageTestHosts = []string{"pdw.example.com", "mcp.example.com"}

const pageTestOrigin = "https://pdw.example.com"

var pageHeaderNames = []string{"Content-Security-Policy", "X-Frame-Options", "X-Content-Type-Options", "Referrer-Policy"}

func newPageTestMux(store mutations.Store) (http.Handler, *mutations.Service, *pdwauth.Service) {
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	mutationSvc := mutations.NewService(store, mutations.Config{BaseURL: pageTestOrigin, GmailAccounts: []string{"user@example.com"}})
	cfg := config.Config{Addr: ":0", BaseURL: pageTestOrigin, SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000}
	return NewMux(cfg, authSvc, newPipelinesTestRunner(), mutationSvc), mutationSvc, authSvc
}

func pageRequest(mux http.Handler, method, host, target, body string, headers ...string) *http.Response {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.Host = host
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec.Result()
}

func pagePaths() []string {
	paths := []string{"/", "/pipelines", "/oauth/authorize", "/oauth/authorize?client_id=x&state=y"}
	for _, route := range append(append([]string{}, webapp.Routes...), webapp.SubRoutes...) {
		paths = append(paths, route, route+"/", route+"/requests/some-id")
	}
	return paths
}

func cspDirectives(t *testing.T, policy string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for directive := range strings.SplitSeq(policy, ";") {
		name, value, _ := strings.Cut(strings.TrimSpace(directive), " ")
		if _, twice := out[name]; twice {
			t.Fatalf("%s is stated twice, and browsers ignore the second: %s", name, policy)
		}
		out[name] = value
	}
	return out
}

func TestEveryPageSendsTheSecurityHeadersOnEveryHost(t *testing.T) {
	mux, _, _ := newPageTestMux(&appsMutationStore{})
	for _, host := range pageTestHosts {
		for _, path := range pagePaths() {
			resp := pageRequest(mux, http.MethodGet, host, path, "")
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s%s: status %d", host, path, resp.StatusCode)
			}
			for name, want := range map[string]string{"X-Frame-Options": "DENY", "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer"} {
				if got := resp.Header.Values(name); len(got) != 1 || got[0] != want {
					t.Errorf("%s%s: %s = %q, want %q", host, path, name, got, want)
				}
			}
			policies := resp.Header.Values("Content-Security-Policy")
			if len(policies) != 1 {
				t.Fatalf("%s%s: %d policies", host, path, len(policies))
			}
			csp := cspDirectives(t, policies[0])
			for _, name := range []string{"default-src", "base-uri", "frame-ancestors"} {
				if csp[name] != "'none'" {
					t.Errorf("%s%s: %s %s, want 'none'", host, path, name, csp[name])
				}
			}
			for _, loose := range []string{"unsafe", "*", "http:", "https:", "data:"} {
				if strings.Contains(csp["script-src"], loose) {
					t.Errorf("%s%s: script-src %s", host, path, csp["script-src"])
				}
			}
		}
	}
}

// Chrome applies form-action to the redirect that answers the consent form, so
// stating it there would stop every connector from being authorized.
func TestTheConsentPagePolicyLeavesFormActionOut(t *testing.T) {
	mux, _, _ := newPageTestMux(&appsMutationStore{})
	csp := cspDirectives(t, pageRequest(mux, http.MethodGet, pageTestHosts[0], "/oauth/authorize", "").Header.Get("Content-Security-Policy"))
	if value, ok := csp["form-action"]; ok {
		t.Fatalf("form-action %s", value)
	}
}

var cspNonce = regexp.MustCompile(`'nonce-[A-Za-z0-9+/]+'`)

// The two pages shown inside cards keep exactly the headers they had before
// PDW's other pages got theirs, with the switch on or off: a chat app's
// sandboxed frame has no origin to list, so any framing rule breaks the card.
func TestTheInlineApprovalPagesKeepExactlyTheirOwnHeaders(t *testing.T) {
	store := &appsMutationStore{requests: map[string]mutations.Request{"req-1": {ID: "req-1", Status: mutations.StatusPendingReview, Title: "Example request", Revision: 1}}}
	mux, _, authSvc := newPageTestMux(store)
	exp := time.Now().Add(time.Minute)
	want := func(csp string) http.Header {
		return http.Header{
			"Content-Security-Policy": {csp},
			"Content-Type":            {"text/html; charset=utf-8"},
			"Cache-Control":           {"no-store"},
			"Referrer-Policy":         {"no-referrer"},
			"X-Content-Type-Options":  {"nosniff"},
		}
	}
	review := want("default-src 'none'; script-src NONCE; style-src 'unsafe-inline'; img-src https: data:; media-src " + pageTestOrigin + "; connect-src " + pageTestOrigin + "; form-action 'none'; base-uri 'none'")
	token := want("default-src 'none'; script-src NONCE; style-src 'unsafe-inline'; img-src data:; connect-src " + pageTestOrigin + "; form-action 'none'; base-uri 'none'")
	for _, flag := range []string{"", "off"} {
		t.Setenv(pageheaders.EnabledEnv, flag)
		for _, host := range pageTestHosts {
			for _, page := range []struct {
				path   string
				status int
				want   http.Header
			}{
				{signedPath(mutations.InlineReviewPath+"/requests/req-1", exp, authSvc.SignInlineReview("req-1", exp)), http.StatusOK, review},
				{mutations.InlineReviewPath + "/requests/req-1", http.StatusForbidden, review},
				{signedPath(mutations.ApprovalTokenInlinePath+"tok-1", exp, authSvc.SignInlineApprovalToken("tok-1", exp)), http.StatusOK, token},
				{mutations.ApprovalTokenInlinePath + "tok-1", http.StatusForbidden, token},
			} {
				resp := pageRequest(mux, http.MethodGet, host, page.path, "")
				got := resp.Header.Clone()
				got.Set("Content-Security-Policy", cspNonce.ReplaceAllString(got.Get("Content-Security-Policy"), "NONCE"))
				if resp.StatusCode != page.status || !sameHeaders(got, page.want) {
					t.Errorf("%s%s (switch %q): %d\n got %v\nwant %d %v", host, page.path, flag, resp.StatusCode, got, page.status, page.want)
				}
			}
		}
	}
}

func signedPath(path string, exp time.Time, sig string) string {
	return path + "?" + url.Values{"exp": {strconv.FormatInt(exp.Unix(), 10)}, "sig": {sig}}.Encode()
}

func sameHeaders(got, want http.Header) bool {
	if len(got) != len(want) {
		return false
	}
	for name, values := range want {
		if strings.Join(got.Values(name), "\n") != strings.Join(values, "\n") {
			return false
		}
	}
	return true
}

// Everything that is not a page is answered as before, and what already set a
// header of its own keeps exactly that one.
func TestOnlyPagesGetPageHeaders(t *testing.T) {
	store := &appsMutationStore{requests: map[string]mutations.Request{"req-1": {ID: "req-1", Mutations: []mutations.Mutation{{
		ID: "mut-1", Operation: mutations.PrinterPrintDocumentOperation, Payload: map[string]any{"filename": "example.pdf", "data_base64": "JVBERi0="},
	}}}}}
	mux, _, authSvc := newPageTestMux(store)
	exp := time.Now().Add(time.Minute)
	bearer := "Bearer test-client:" + muxAPITestSecret
	shell, _ := io.ReadAll(pageRequest(mux, http.MethodGet, pageTestHosts[0], "/timeline", "").Body)
	bundled := regexp.MustCompile(`/app/app-[A-Z0-9]{8}\.(?:js|css)`).FindAllString(string(shell), -1)
	if len(bundled) < 2 {
		t.Fatalf("the shell names the bundles %q", bundled)
	}
	asset := func(cacheControl string) map[string]string {
		return map[string]string{"X-Content-Type-Options": "nosniff", "Cache-Control": cacheControl}
	}
	pdf := signedPath(mutations.InlineReviewPath+"/requests/req-1/mutations/mut-1/pdf", exp, authSvc.SignObjectDownload("print-document:req-1", "mut-1", exp))
	for _, c := range []struct {
		name    string
		resp    *http.Response
		status  int
		headers map[string]string
	}{
		{"health", pageRequest(mux, http.MethodGet, pageTestHosts[0], "/healthz", ""), http.StatusNoContent, nil},
		{"api", pageRequest(mux, http.MethodGet, pageTestHosts[0], "/api/pipelines", "", "Authorization", bearer), http.StatusOK, nil},
		{"api refusal", pageRequest(mux, http.MethodGet, pageTestHosts[0], "/api/pipelines", ""), http.StatusUnauthorized, map[string]string{"X-Content-Type-Options": "nosniff"}},
		{"mcp refusal", pageRequest(mux, http.MethodPost, pageTestHosts[0], "/mcp", "{}"), http.StatusUnauthorized, map[string]string{"X-Content-Type-Options": "nosniff"}},
		{"oauth metadata", pageRequest(mux, http.MethodGet, pageTestHosts[0], "/.well-known/oauth-authorization-server", ""), http.StatusOK, nil},
		{"oauth keys", pageRequest(mux, http.MethodGet, pageTestHosts[0], "/oauth/jwks", ""), http.StatusOK, nil},
		{"oauth token", pageRequest(mux, http.MethodPost, pageTestHosts[0], "/oauth/token", ""), http.StatusBadRequest, nil},
		{"app links", pageRequest(mux, http.MethodGet, pageTestHosts[0], webapp.AssetLinksPath, ""), http.StatusOK, nil},
		{"unknown path", pageRequest(mux, http.MethodGet, pageTestHosts[0], "/nope", ""), http.StatusNotFound, map[string]string{"X-Content-Type-Options": "nosniff"}},
		{"stylesheet", pageRequest(mux, http.MethodGet, pageTestHosts[0], "/app/app.css", ""), http.StatusOK, asset("no-cache")},
		{"module", pageRequest(mux, http.MethodGet, pageTestHosts[0], "/app/app.js", ""), http.StatusOK, asset("no-cache")},
		{"bundled stylesheet", pageRequest(mux, http.MethodGet, pageTestHosts[0], bundled[0], ""), http.StatusOK, asset("public, max-age=31536000, immutable")},
		{"bundled script", pageRequest(mux, http.MethodGet, pageTestHosts[0], bundled[len(bundled)-1], ""), http.StatusOK, asset("public, max-age=31536000, immutable")},
		{"missing bundle", pageRequest(mux, http.MethodGet, pageTestHosts[0], "/app/app-GONE1234.js", ""), http.StatusNotFound, asset("no-store")},
		{"print document", pageRequest(mux, http.MethodGet, pageTestHosts[0], pdf, ""), http.StatusOK, map[string]string{"Content-Security-Policy": "sandbox", "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer"}},
		{"stored object", serveObjectRequest(t, &fakeObjectStore{
			meta:    objectstore.ObjectMetadata{StorageFileID: "FILE", ContentType: "image/png", SizeBytes: 5},
			content: []byte("image"),
		}, 1024, http.MethodGet, signedObjectPath("FILE", objectsTestNow.Add(time.Hour))).Result(), http.StatusOK, map[string]string{"Content-Security-Policy": "sandbox", "X-Content-Type-Options": "nosniff"}},
		{"avatar", func() *http.Response {
			rec := httptest.NewRecorder()
			writeAvatarResponse(rec, httptest.NewRequest(http.MethodGet, notificationAvatarPath, nil), "image/png", []byte("image"))
			return rec.Result()
		}(), http.StatusOK, map[string]string{"Content-Security-Policy": "sandbox", "X-Content-Type-Options": "nosniff"}},
	} {
		if c.resp.StatusCode != c.status {
			body, _ := io.ReadAll(c.resp.Body)
			t.Errorf("%s: status %d, want %d: %s", c.name, c.resp.StatusCode, c.status, body)
		}
		for _, name := range pageHeaderNames {
			if got := strings.Join(c.resp.Header.Values(name), "\n"); got != c.headers[name] {
				t.Errorf("%s: %s = %q, want %q", c.name, name, got, c.headers[name])
			}
		}
		if want, ok := c.headers["Cache-Control"]; ok && c.resp.Header.Get("Cache-Control") != want {
			t.Errorf("%s: Cache-Control = %q, want %q", c.name, c.resp.Header.Get("Cache-Control"), want)
		}
	}
}

func TestTheSwitchReturnsPagesToHowTheyWere(t *testing.T) {
	mux, _, _ := newPageTestMux(&appsMutationStore{})
	t.Setenv(pageheaders.EnabledEnv, "off")
	for _, host := range pageTestHosts {
		for _, path := range pagePaths() {
			resp := pageRequest(mux, http.MethodGet, host, path, "")
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s%s: status %d", host, path, resp.StatusCode)
			}
			for _, name := range pageHeaderNames {
				if got := resp.Header.Values(name); len(got) != 0 {
					t.Errorf("%s%s: %s = %q with the switch off", host, path, name, got)
				}
			}
		}
	}
}

// attachmentStore holds the one text message attachment the review page links.
type attachmentStore struct {
	appsMutationStore
	file mutations.TextMessageAttachmentFile
}

func (s *attachmentStore) GetTextMessageAttachment(context.Context, string, string, int) (mutations.TextMessageAttachmentFile, error) {
	return s.file, nil
}

func TestTheAppHandsOverReviewAttachmentsAsFiles(t *testing.T) {
	exp := time.Now().Add(time.Minute)
	for _, c := range []struct{ contentType, filename, disposition string }{
		{"text/xml", "page.xml", "attachment"},
		{"application/atom+xml", "news.atom", "attachment"},
		{"application/x-custom", "sample.custom", "attachment"},
		{"image/png", "photo.png", "inline"},
		{"video/mp4", "clip.mp4", "inline"},
	} {
		mux, _, authSvc := newPageTestMux(&attachmentStore{file: mutations.TextMessageAttachmentFile{Filename: c.filename, ContentType: c.contentType, Data: []byte(scriptedDocument)}})
		target := signedPath(mutations.InlineReviewPath+"/requests/req-1/mutations/mut-1/attachments/0", exp, authSvc.SignObjectDownload("text-message-attachment:req-1:mut-1", "0", exp))
		resp := pageRequest(mux, http.MethodGet, pageTestHosts[0], target, "")
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK || string(body) != scriptedDocument {
			t.Fatalf("%s: %d %q", c.contentType, resp.StatusCode, body)
		}
		disposition, params, err := mime.ParseMediaType(resp.Header.Get("Content-Disposition"))
		if err != nil || disposition != c.disposition || params["filename"] != c.filename || resp.Header.Get("Content-Security-Policy") != "sandbox" {
			t.Errorf("%s: headers %v", c.contentType, resp.Header)
		}
	}
}
