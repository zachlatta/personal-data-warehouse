package sessionpublish

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

var testNow = time.Unix(1_700_000_000, 0).UTC()

func testSigner() *pdwauth.Service {
	return pdwauth.NewService([]byte("0123456789abcdef0123456789abcdef"), func() time.Time { return testNow })
}

type call struct {
	account, sessionKey string
	credential          Credential
}

type fakeStore struct {
	calls []call
	err   error
}

func (f *fakeStore) Upsert(_ context.Context, account, sessionKey string, credential Credential, _ time.Time) (Ack, error) {
	if f.err != nil {
		return nil, f.err
	}
	f.calls = append(f.calls, call{account, sessionKey, credential})
	return Ack{"account": account}, nil
}

// fullBody has every field the site declares, each with a value of its own.
func fullBody(site Site) map[string]string {
	body := map[string]string{"account": "user@example.com", "session_key": "second"}
	for _, field := range site.Fields {
		body[field] = "value-of-" + field
		if strings.HasSuffix(field, "_expires_at") {
			body[field] = "2026-09-22T21:03:24Z"
		}
	}
	return body
}

func encode(t *testing.T, body map[string]string) []byte {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func signedTarget(site Site, body []byte) string {
	sum := sha256.Sum256(body)
	sha := hex.EncodeToString(sum[:])
	exp := testNow.Add(time.Hour)
	return site.Endpoint + "?" + url.Values{
		"content_sha256": {sha},
		"exp":            {strconv.FormatInt(exp.Unix(), 10)},
		"sig":            {testSigner().SignObjectUpload(site.Endpoint, sha, exp)},
	}.Encode()
}

func send(site Site, store Store, method, target string, body []byte) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	handler := Handler(site, store, testSigner(), func() time.Time { return testNow }, slog.Default())
	handler.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(string(body))))
	return rec
}

func forEachSite(t *testing.T, test func(t *testing.T, site Site)) {
	for _, site := range Sites {
		t.Run(site.Name, func(t *testing.T) { test(t, site) })
	}
}

func siteFor(t *testing.T, table string) Site {
	t.Helper()
	for _, site := range Sites {
		if site.Table == table {
			return site
		}
	}
	t.Fatalf("no site for %s", table)
	return Site{}
}

func TestEveryDeclaredFieldReachesTheStore(t *testing.T) {
	forEachSite(t, func(t *testing.T, site Site) {
		store := &fakeStore{}
		want := fullBody(site)
		body := encode(t, want)
		rec := send(site, store, http.MethodPost, signedTarget(site, body), body)
		if rec.Code != http.StatusOK || len(store.calls) != 1 {
			t.Fatalf("status = %d, %d stored: %s", rec.Code, len(store.calls), rec.Body)
		}
		got := store.calls[0]
		if got.account != "user@example.com" || got.sessionKey != "second" {
			t.Errorf("stored under %q/%q", got.account, got.sessionKey)
		}
		for _, field := range site.Fields {
			if got.credential[field] != want[field] {
				t.Errorf("%s = %q, want %q", field, got.credential[field], want[field])
			}
		}
	})
}

func TestARequestThatIsNotTrustworthyNeverReachesTheStore(t *testing.T) {
	forEachSite(t, func(t *testing.T, site Site) {
		good := encode(t, fullBody(site))
		other := Sites[0]
		if other.Table == site.Table {
			other = Sites[1]
		}
		notText := []byte(`{"account":"a","` + site.Required[0] + `":7}`)
		large := append([]byte(`"`), append(make([]byte, maxBodyBytes), '"')...)
		for name, tt := range map[string]struct {
			method, target string
			body           []byte
			want           int
		}{
			"get":                    {http.MethodGet, site.Endpoint, nil, http.StatusMethodNotAllowed},
			"unsigned":               {http.MethodPost, site.Endpoint + "?content_sha256=deadbeef&exp=1&sig=nope", good, http.StatusForbidden},
			"signed for another":     {http.MethodPost, strings.Replace(signedTarget(other, good), other.Endpoint, site.Endpoint, 1), good, http.StatusForbidden},
			"body of another digest": {http.MethodPost, signedTarget(site, good), append([]byte(" "), good...), http.StatusBadRequest},
			"not json":               {http.MethodPost, signedTarget(site, []byte("no")), []byte("no"), http.StatusBadRequest},
			"a field that is a number": {
				http.MethodPost, signedTarget(site, notText), notText, http.StatusBadRequest,
			},
			"too large": {http.MethodPost, signedTarget(site, large), large, http.StatusRequestEntityTooLarge},
		} {
			store := &fakeStore{}
			if rec := send(site, store, tt.method, tt.target, tt.body); rec.Code != tt.want || len(store.calls) != 0 {
				t.Errorf("%s: status = %d, want %d; %d stored", name, rec.Code, tt.want, len(store.calls))
			}
		}
	})
}

func TestACredentialThatCannotSignInIsRefused(t *testing.T) {
	// The fields each site cannot work without, stated here on their own so that
	// dropping one from the table fails.
	required := map[string][]string{
		"chatgpt_sessions":       {"session_token"},
		"hacker_news_sessions":   {"session_token"},
		"whoop_private_sessions": {"refresh_token"},
		"slack_sessions":         {"session_token", "session_cookie"},
	}
	forEachSite(t, func(t *testing.T, site Site) {
		for _, field := range append([]string{"account"}, required[site.Table]...) {
			store := &fakeStore{}
			request := fullBody(site)
			delete(request, field)
			body := encode(t, request)
			if rec := send(site, store, http.MethodPost, signedTarget(site, body), body); rec.Code != http.StatusBadRequest || len(store.calls) != 0 {
				t.Errorf("without %s: status = %d, want 400; %d stored", field, rec.Code, len(store.calls))
			}
		}
		// Only those: a missing detail must not block a good credential.
		store := &fakeStore{}
		request := map[string]string{"account": "a"}
		for _, field := range required[site.Table] {
			request[field] = "x"
		}
		body := encode(t, request)
		if rec := send(site, store, http.MethodPost, signedTarget(site, body), body); rec.Code != http.StatusOK || len(store.calls) != 1 {
			t.Fatalf("the required fields alone: status = %d: %s", rec.Code, rec.Body)
		}
		if store.calls[0].sessionKey != "default" {
			t.Errorf("session key = %q, want default", store.calls[0].sessionKey)
		}
	})
}

func TestSlackRefusesAnEnterpriseIDInTheTeamIDField(t *testing.T) {
	site := siteFor(t, "slack_sessions")
	store := &fakeStore{}
	request := fullBody(site)
	request["team_id"] = "E0EXAMPLE"
	body := encode(t, request)
	if rec := send(site, store, http.MethodPost, signedTarget(site, body), body); rec.Code != http.StatusBadRequest || len(store.calls) != 0 {
		t.Fatalf("status = %d, want 400; %d stored", rec.Code, len(store.calls))
	}
}

func TestAStoreFailureIsReportedNotSwallowed(t *testing.T) {
	site := Sites[0]
	body := encode(t, fullBody(site))
	rec := send(site, &fakeStore{err: errors.New("postgres is down")}, http.MethodPost, signedTarget(site, body), body)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
}

// Run by tests/test_session_publish.py, which gives it an empty database and
// then compares the tables it made with the Python warehouse's own.
func TestPostgresStorePublishesEverySite(t *testing.T) {
	databaseURL := os.Getenv("PDW_SESSION_TEST_URL")
	if databaseURL == "" {
		t.Skip("set PDW_SESSION_TEST_URL")
	}
	forEachSite(t, func(t *testing.T, site Site) {
		store, err := NewPostgresStore(site, databaseURL, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		relation := warehouse.SQLRelation(site.Table)
		stored := func(column string) (value string) {
			t.Helper()
			query := "SELECT " + column + "::text FROM " + relation + " WHERE account = 'user@example.com' AND session_key = 'second'"
			if err := store.db.QueryRowContext(t.Context(), query).Scan(&value); err != nil {
				t.Fatalf("%s: %v", column, err)
			}
			return value
		}
		publish := func(credential Credential, now time.Time) Ack {
			t.Helper()
			ack, err := store.Upsert(t.Context(), "user@example.com", "second", credential, now)
			if err != nil {
				t.Fatal(err)
			}
			return ack
		}
		first := Credential(fullBody(site))
		publish(first, testNow)
		if _, err := store.db.ExecContext(t.Context(), "UPDATE "+relation+" SET status = 'action_required', error = 'expired'"); err != nil {
			t.Fatal(err)
		}
		// A table from before the later columns gets them on the next publish.
		for _, column := range site.AddedColumns {
			name, _, _ := strings.Cut(column, " ")
			if name == "status" || name == "error" {
				continue
			}
			if _, err := store.db.ExecContext(t.Context(), "ALTER TABLE "+relation+" DROP COLUMN "+name); err != nil {
				t.Fatal(err)
			}
		}

		second := Credential{}
		for field, value := range first {
			second[field] = "new-" + value
		}
		if _, timed := first["cookie_expires_at"]; timed {
			second["cookie_expires_at"] = "2027-01-02T03:04:05Z"
		}
		later := testNow.Add(time.Hour)
		ack := publish(second, later)
		for _, field := range site.Fields {
			want := second[field]
			if strings.HasSuffix(field, "_expires_at") {
				want = "1970-01-01 00:00:00+00" // "new-2026-..." is not a time
				if field == "cookie_expires_at" {
					want = "2027-01-02 03:04:05+00"
				}
			}
			if got := stored(field); got != want {
				t.Errorf("%s = %q, want %q", field, got, want)
			}
		}
		sum := sha256.Sum256([]byte(second[site.Required[0]]))
		if got := stored(site.HashColumn); got != hex.EncodeToString(sum[:]) || ack[site.HashColumn] != got {
			t.Errorf("%s = %q, acknowledged %v", site.HashColumn, got, ack[site.HashColumn])
		}
		if got := stored("sync_version"); got != strconv.FormatInt(later.UnixMicro(), 10) {
			t.Errorf("sync_version = %s", got)
		}
		wantStatus := "action_required" // a cookie poller clears it once the cookie works
		if site.Table == "slack_sessions" || site.Table == "whoop_private_sessions" {
			wantStatus = "ok"
		}
		if got := stored("status"); got != wantStatus {
			t.Errorf("status = %q, want %q", got, wantStatus)
		}
		// The acknowledgement lands in run logs, so no secret may be in it.
		encoded, err := json.Marshal(ack)
		if err != nil {
			t.Fatal(err)
		}
		for _, secret := range []string{"session_token", "session_cookie", "access_token", "refresh_token"} {
			if value := second[secret]; value != "" && strings.Contains(string(encoded), value) {
				t.Errorf("the acknowledgement holds %s: %s", secret, encoded)
			}
		}
	})
}
