package feed

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/api"
	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

const shelfTestMaster = "test-secret-token-at-least-32-chars-long"

type shelfTokens map[string]pdwauth.Principal

func (s shelfTokens) AuthenticateToken(_ context.Context, raw string) (pdwauth.Principal, error) {
	if p, ok := s[raw]; ok {
		return p, nil
	}
	return pdwauth.Principal{}, pdwauth.ErrUnknownToken
}

type shelfEmpty struct{}

func fakeShelfTool(name string) tool.Tool {
	return &tool.Typed[shelfEmpty, map[string]string]{
		NameStr: name,
		Handle: func(context.Context, shelfEmpty) (map[string]string, error) {
			return map[string]string{"tool": name}, nil
		},
	}
}

// The calls `pdw feed shelf` makes (app/cmd/pdw-cli/feed_shelf.go), routed by
// the same feed handler and tools API the server mounts, behind the same
// static bearer: a feed_shelf token gets through on exactly these and is
// refused on every other tool and route.
func TestAFeedShelfTokenReachesTheShelfsCallsThroughTheRealRoutes(t *testing.T) {
	svc := pdwauth.NewService([]byte(shelfTestMaster), func() time.Time { return time.Unix(0, 0) })
	svc.SetTokenAuthenticator(shelfTokens{"pdw_kkkk_shelf": {Scope: pdwauth.ScopeFeedShelf, TokenID: "kkkk"}})
	bearer := svc.RequireStaticBearer()

	mux := http.NewServeMux()
	(&handler{articles: NewArticleReader(), logger: discardLogger()}).register(mux, bearer)
	tools := api.NewHandler(tool.NewRegistry([]tool.Tool{
		fakeShelfTool("feed_list"), fakeShelfTool("feed_get"), fakeShelfTool("sql"), fakeShelfTool("search"),
	}), discardLogger())
	mux.Handle("/api/tools", bearer(tools))
	mux.Handle("/api/tools/", bearer(tools))
	other := bearer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	for _, path := range []string{"/api/auth/tokens", "/api/mutations/", "/api/timeline", "/api/push/register"} {
		mux.Handle(path, other)
	}

	call := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req = req.WithContext(pdwauth.WithClientNameHolder(req.Context()))
		req.Header.Set("Authorization", "Bearer kindle-feed-shelf:pdw_kkkk_shelf")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	if rec := call(http.MethodPost, "/api/tools/feed_list", `{}`); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "feed_list") {
		t.Fatalf("feed_list: %d %s", rec.Code, rec.Body.String())
	}
	// No url: the article reader itself answers 400, so auth let it through.
	if rec := call(http.MethodGet, "/api/feed/article", ""); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "url is required") {
		t.Fatalf("article: %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(http.MethodPost, "/api/feed/events", `{"events": []}`); rec.Code != http.StatusOK {
		t.Fatalf("events: %d %s", rec.Code, rec.Body.String())
	}

	for _, c := range []struct{ method, path string }{
		{http.MethodPost, "/api/tools/sql"},
		{http.MethodPost, "/api/tools/search"},
		{http.MethodPost, "/api/tools/feed_get"},
		{http.MethodGet, "/api/tools"},
		{http.MethodGet, "/api/feed"},
		{http.MethodGet, "/api/feed/search"},
		{http.MethodGet, "/api/auth/tokens"},
		{http.MethodPost, "/api/mutations/requests/abc/approve"},
		{http.MethodGet, "/api/timeline"},
		{http.MethodPost, "/api/push/register"},
	} {
		if rec := call(c.method, c.path, `{}`); rec.Code != http.StatusForbidden {
			t.Fatalf("%s %s: %d %s", c.method, c.path, rec.Code, rec.Body.String())
		}
	}
}
