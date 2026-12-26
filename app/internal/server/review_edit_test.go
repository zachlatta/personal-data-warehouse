package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
)

// Only a review session edits a request: on the real mux, every other
// credential PDW gives out or takes is refused, on the shared route and on the
// older ones, and changes nothing.
func TestOnlyAReviewSessionEditsARequest(t *testing.T) {
	t.Parallel()
	const ingest = "an-ingest-secret-of-enough-characters-0123456789"
	store := newCardStore(messageRequest("req-1", "slack"))
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	pdw := NewMux(config.Config{Addr: ":0", BaseURL: cardPDWOrigin, SecretToken: muxAPITestSecret, IngestSecret: ingest, MaxRows: 100, MaxFieldChars: 1000},
		authSvc, fakeRunner{results: map[string]query.RawResult{}}, mutations.NewService(store, mutations.Config{BaseURL: cardPDWOrigin}))
	srv := httptest.NewServer(pdw)
	defer srv.Close()
	issue := func(body string) string {
		rec := serve(pdw, http.MethodPost, "/api/auth/tokens", map[string]string{"Authorization": "Bearer admin:" + muxAPITestSecret, "Content-Type": "application/json"}, body)
		var issued struct{ Token string }
		if json.Unmarshal(rec.Body.Bytes(), &issued) != nil || issued.Token == "" {
			t.Fatalf("issue %s: %d %s", body, rec.Code, rec.Body)
		}
		return issued.Token
	}
	exp := time.Now().Add(time.Minute)
	link := "&exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + authSvc.SignInlineReview("req-1", exp)
	const edit = mutations.APIPath + "/requests/req-1/mutations/mut-1/edit"
	body := map[string]string{
		edit: `{"fields":{"text":"Changed"}}`,
		mutations.APIPath + "/requests/req-1/mutations/mut-1/update-slack-message": `{"text":"Changed"}`,
		// Closing an outcome nobody knows is a review decision like the rest.
		mutations.APIPath + "/requests/req-1/close-unknown": "",
		// So is leaving a change out of a request, or putting one back.
		mutations.APIPath + "/requests/req-1/mutations/mut-1/remove":  "",
		mutations.APIPath + "/requests/req-1/mutations/mut-1/restore": "",
	}
	post := func(path, bearer, extra string) int {
		headers := map[string]string{"Content-Type": "application/json", "Origin": cardPDWOrigin}
		if bearer != "" {
			headers["Authorization"] = "Bearer " + bearer
		}
		return serve(pdw, http.MethodPost, path+"?expected_revision=1"+extra, headers, body[path]).Code
	}
	for name, bearer := range map[string]string{
		"nothing":               "",
		"a wrong token":         "web:wrong",
		"a full token":          "web:" + issue(`{"client_name":"a-host","scope":"full","ttl":"30d"}`),
		"an agent token":        "web:" + issue(`{"client_name":"a-bot","scope":"agent","ttl":"30d"}`),
		"an issuer token":       "web:" + issue(`{"client_name":"an-issuer","scope":"issuer","ttl":"30d","allowed_principals":["workflow:example"]}`),
		"an approval token":     "web:" + pdwauth.ApprovalTokenPrefix + "abcdefghijklmnop_" + strings.Repeat("a", 64),
		"an approval claim":     "web:" + pdwauth.ApprovalClaimPrefix + "abcdefghijklmnop_" + strings.Repeat("a", 64),
		"a bootstrap token":     "web:pdwb_abcdefghijklmnop_" + strings.Repeat("a", 64),
		"the ingest secret":     "web:" + ingest,
		"a connector's token":   oauthAccessToken(t, srv),
		"a connector's, as web": "web:" + oauthAccessToken(t, srv),
	} {
		for path := range body {
			// A review link is for the review page alone and adds nothing here.
			for _, extra := range []string{"", link} {
				if got := post(path, bearer, extra); got != http.StatusUnauthorized && got != http.StatusForbidden {
					t.Errorf("%s: %s = %d", name, path, got)
				}
			}
		}
	}
	if got := store.get("req-1"); got.Revision != 1 || savedText(got) != "First draft" {
		t.Fatalf("a refused edit was stored: %d %q", got.Revision, savedText(got))
	}
	if got := post(edit, "phone:"+issue(`{"client_name":"a-phone","scope":"reviewer","ttl":"30d"}`), ""); got != http.StatusOK {
		t.Errorf("a reviewer token: %d", got)
	}
	if got := savedText(store.get("req-1")); got != "Changed" {
		t.Errorf("saved %q", got)
	}
	// The link of one request opens no other, and an approval token's API has
	// no way to edit at all.
	store.set("req-2", func(r *mutations.Request) { *r = messageRequest("req-2", "slack") })
	inline := serve(pdw, http.MethodPost, mutations.InlineReviewPath+"/requests/req-2/mutations/mut-1/edit", map[string]string{"Content-Type": "application/x-www-form-urlencoded", "Origin": "null"},
		"expected_revision=1&payload=%7B%22fields%22%3A%7B%22text%22%3A%22Changed%22%7D%7D"+link)
	if inline.Code != http.StatusForbidden || savedText(store.get("req-2")) != "First draft" {
		t.Errorf("another request's link: %d", inline.Code)
	}
}
