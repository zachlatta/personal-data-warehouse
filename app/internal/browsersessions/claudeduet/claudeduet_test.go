package claudeduet_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/browsersessions/chromium"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsersessions/chromium/chromiumtest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsersessions/claudeduet"
	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
)

const uploadPath = "/ingest/claude-duet/credential"

// Every synthetic key contains this, so one check proves no key was printed.
const marker = "synthetic"

// network is the whole internet a test sees: claude.ai and the PDW app, each an
// httptest server. Any other host, and any plain-HTTP request, fails the test.
type network struct {
	t       *testing.T
	claude  *httptest.Server
	app     *httptest.Server
	probed  []string // session keys sent to claude.ai, one per organizations read
	probes  int
	uploads []string
	sleeps  int
}

// account is how the fake claude.ai answers one session key.
type account struct {
	status   int // organizations status, 0 = 200
	orgs     []string
	header   http.Header
	channels map[string]string // org -> body, "" = an empty list
	sessions map[string]string
	orgCode  map[string]int // org -> status of its Duet reads
}

func newNetwork(t *testing.T, accounts map[string]account) *network {
	t.Helper()
	n := &network{t: t}
	n.claude = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.probes++
		key := strings.TrimPrefix(r.Header.Get("Cookie"), "sessionKey=")
		if r.Method != http.MethodGet || strings.Contains(r.URL.String(), marker) {
			t.Errorf("claude.ai must only see GETs without the key in the URL: %s %s", r.Method, r.URL.Path)
		}
		if ua := r.Header.Get("User-Agent"); ua == "" || strings.HasPrefix(ua, "Go-http-client") {
			t.Errorf("claude.ai challenges Go's default User-Agent, got %q", ua)
		}
		a, ok := accounts[key]
		if !ok {
			a.status = http.StatusForbidden
		}
		for name, values := range a.header {
			w.Header()[name] = values
		}
		reply := func(code int, body string) { w.WriteHeader(code); fmt.Fprint(w, body) }
		if r.URL.Path == "/api/organizations" {
			n.probed = append(n.probed, key)
			if a.status != 0 {
				reply(a.status, `{}`)
				return
			}
			orgs := []map[string]string{}
			for _, id := range a.orgs {
				orgs = append(orgs, map[string]string{"uuid": id})
			}
			if err := json.NewEncoder(w).Encode(orgs); err != nil {
				t.Error(err)
			}
			return
		}
		org := r.Header.Get("x-organization-uuid")
		if strings.Contains(org, " ") {
			t.Error("a malformed organization ID was sent in a header")
		}
		for name, want := range map[string]string{
			"anthropic-version": "2023-06-01", "anthropic-beta": "ccr-byoc-2025-07-29",
			"anthropic-client-platform": "web_claude_ai", "anthropic-client-feature": "ccr",
			"anthropic-client-app": "com.anthropic.aibo.web",
		} {
			if r.Header.Get(name) != want {
				t.Errorf("%s = %q, want %q", name, r.Header.Get(name), want)
			}
		}
		if code := a.orgCode[org]; code != 0 {
			reply(code, `{}`)
			return
		}
		body := ""
		switch r.URL.Path {
		case "/v1/code/channels":
			if r.URL.Query().Get("scope") != "all" {
				t.Error("channels need an explicit scope")
			}
			body = a.channels[org]
		case "/v1/code/sessions":
			body = a.sessions[org]
		default:
			t.Errorf("unexpected claude.ai path %s", r.URL.Path)
		}
		if body == "" {
			body = `{"data":[]}`
		}
		reply(http.StatusOK, body)
	}))
	t.Cleanup(n.claude.Close)
	n.app = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			SessionKey string `json:"session_key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if r.Method != http.MethodPost || r.URL.Path != uploadPath || r.URL.Query().Get("sig") == "" || strings.Contains(r.URL.String(), marker) {
			t.Errorf("unexpected upload %s %s", r.Method, r.URL.Path)
		}
		n.uploads = append(n.uploads, body.SessionKey)
		fmt.Fprint(w, `{"ok":true}`)
	}))
	t.Cleanup(n.app.Close)
	return n
}

func (n *network) RoundTrip(r *http.Request) (*http.Response, error) {
	target := map[string]*httptest.Server{"claude.ai": n.claude, "pdw.example.com": n.app}[r.URL.Host]
	if target == nil || r.URL.Scheme != "https" {
		n.t.Errorf("request left the two allowed HTTPS hosts: %s://%s", r.URL.Scheme, r.URL.Host)
		return nil, errors.New("blocked")
	}
	out := r.Clone(r.Context())
	out.URL.Scheme, out.URL.Host = "http", strings.TrimPrefix(target.URL, "http://")
	return http.DefaultTransport.RoundTrip(out)
}

// stores maps "<support dir>/<profile>" to the cookies in it.
func browserHost(t *testing.T, stores map[string][]chromiumtest.Row) chromium.Host {
	t.Helper()
	support := t.TempDir()
	for dir, rows := range stores {
		path := filepath.Join(support, dir)
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
		chromiumtest.WriteCookieDB(t, filepath.Join(path, "Cookies"), chromiumtest.Key("pw"), rows)
	}
	return chromium.Host{
		ApplicationSupport: support,
		KeychainPassword:   func(string, string) (string, error) { return "pw", nil },
		FileExists:         func(string) bool { return false },
	}
}

func signedIn(key string) []chromiumtest.Row {
	return []chromiumtest.Row{{HostKey: ".claude.ai", Name: "sessionKey", Value: key}}
}

var (
	plain = account{orgs: []string{"org-plain"}}
	duet  = account{orgs: []string{"org-duet"}, channels: map[string]string{"org-duet": `{"data":[{"id":"chan"}]}`}}
	conf  = ingestclient.Config{BaseURL: "https://pdw.example.com", Token: strings.Repeat("t", 40)}
)

type result struct {
	code           int
	stdout, stderr string
}

func run(t *testing.T, n *network, host chromium.Host, stdin io.Reader, args ...string) result {
	t.Helper()
	return runConf(t, n, host, conf, stdin, args...)
}

func runConf(t *testing.T, n *network, host chromium.Host, cfg ingestclient.Config, stdin io.Reader, args ...string) result {
	t.Helper()
	var out, errOut bytes.Buffer
	code := claudeduet.RunWith(args, stdin, &out, &errOut, cfg, claudeduet.Deps{
		Host: host, Transport: n, Sleep: func(time.Duration) { n.sleeps++ },
	})
	if strings.Contains(out.String()+errOut.String(), marker) {
		t.Fatal("output disclosed a login")
	}
	return result{code, out.String(), errOut.String()}
}

func (n *network) expect(probed, uploads []string) {
	n.t.Helper()
	if !slices.Equal(n.probed, probed) {
		n.t.Errorf("probed %v, want %v", n.probed, probed)
	}
	if !slices.Equal(n.uploads, uploads) {
		n.t.Errorf("uploaded %v, want %v", n.uploads, uploads)
	}
}

func TestPicksTheProfileThatHasDuet(t *testing.T) {
	for name, first := range map[string]account{
		"another account": plain,
		"rejected login":  {status: http.StatusForbidden},
		"provider error":  {status: http.StatusBadGateway},
		"no organization": {},
	} {
		t.Run(name, func(t *testing.T) {
			n := newNetwork(t, map[string]account{"synthetic-one": first, "synthetic-two": duet})
			host := browserHost(t, map[string][]chromiumtest.Row{
				"Google/Chrome/Default":   signedIn("synthetic-one"),
				"Google/Chrome/Profile 1": signedIn("synthetic-two"),
			})
			got := run(t, n, host, nil)
			if got.code != 0 || !strings.Contains(got.stdout, "Google Chrome") || !strings.Contains(got.stdout, "Profile 1") {
				t.Fatalf("%+v", got)
			}
			n.expect([]string{"synthetic-one", "synthetic-two"}, []string{"synthetic-two"})
			if n.sleeps != n.probes-1 {
				t.Errorf("%d pauses for %d requests, want one between each", n.sleeps, n.probes)
			}
		})
	}
}

func TestFindsDuetInALaterBrowserAndOrganization(t *testing.T) {
	n := newNetwork(t, map[string]account{
		"synthetic-one": plain,
		"synthetic-two": {orgs: []string{"org-api", "bad id", "org-duet"}, orgCode: map[string]int{"org-api": 403}, channels: duet.channels},
	})
	host := browserHost(t, map[string][]chromiumtest.Row{
		"Google/Chrome/Default":                       signedIn("synthetic-one"),
		"BraveSoftware/Brave-Browser/Default/Network": signedIn("synthetic-two"),
	})
	if got := run(t, n, host, nil); got.code != 0 || !strings.Contains(got.stdout, "Brave, profile Default") {
		t.Fatalf("%+v", got)
	}
	n.expect([]string{"synthetic-one", "synthetic-two"}, []string{"synthetic-two"})
}

func TestStandaloneDuetChatsCountAsDuetAndClaudeCodeSessionsDoNot(t *testing.T) {
	for body, want := range map[string]int{
		`{"data":[{"tags":["aibo-app-start"]}]}`:                                             0,
		`{"data":[{"tags":["other"]},{}]}`:                                                   1,
		`{"data":[{"tags":["aibo-app-start"],"created_for_hearth_channel_id":"elsewhere"}]}`: 1,
		`{"data":null}`:      1,
		`<html>hello</html>`: 1,
	} {
		n := newNetwork(t, map[string]account{"synthetic": {orgs: []string{"org"}, sessions: map[string]string{"org": body}}})
		host := browserHost(t, map[string][]chromiumtest.Row{"Google/Chrome/Default": signedIn("synthetic")})
		if got := run(t, n, host, nil); got.code != want || len(n.uploads) != 1-want {
			t.Errorf("%s: %+v, %d uploads", body, got, len(n.uploads))
		}
	}
}

func TestNoProfileWithDuetUploadsNothing(t *testing.T) {
	n := newNetwork(t, map[string]account{"synthetic-one": plain})
	host := browserHost(t, map[string][]chromiumtest.Row{
		"Google/Chrome/Default":   signedIn("synthetic-one"),
		"Google/Chrome/Profile 1": signedIn("synthetic-dead"),
		"Google/Chrome/Profile 2": {{HostKey: ".claude.ai", Name: "sessionKey", Value: "synthetic-old", ExpiresUTC: 1}},
		"Google/Chrome/Profile 3": nil,
		// Look-alike hosts must never have their cookie sent to claude.ai.
		"Google/Chrome/Profile 4": {{HostKey: ".notclaude.ai", Name: "sessionKey", Value: "synthetic-other"}},
		"Google/Chrome/Profile 5": {{HostKey: ".claude.ai", Name: "sessionKey", Value: "synthetic; bad=1"}},
		"Google/Chrome/Profile 6": signedIn("synthetic-one"), // same login, probed once
	})
	got := run(t, n, host, nil)
	if got.code != 1 {
		t.Fatalf("%+v", got)
	}
	for _, want := range []string{"Default: signed in, but this account has no Duet", "Profile 1: claude.ai rejected", "Profile 2: the login has expired", "Profile 5: the login could not be decrypted", "Sign in"} {
		if !strings.Contains(got.stderr, want) {
			t.Errorf("stderr lacks %q: %s", want, got.stderr)
		}
	}
	n.expect([]string{"synthetic-one", "synthetic-dead"}, nil)
}

func TestStaleCopyOfALoginDoesNotHideTheCurrentOne(t *testing.T) {
	n := newNetwork(t, map[string]account{"synthetic": duet})
	host := browserHost(t, map[string][]chromiumtest.Row{
		"Google/Chrome/Default":         {{HostKey: ".claude.ai", Name: "sessionKey", Value: "synthetic", ExpiresUTC: 1}},
		"Google/Chrome/Default/Network": signedIn("synthetic"),
	})
	if got := run(t, n, host, nil); got.code != 0 {
		t.Fatalf("%+v", got)
	}
	n.expect([]string{"synthetic"}, []string{"synthetic"})
}

func TestNoBrowserAtAll(t *testing.T) {
	n := newNetwork(t, nil)
	got := run(t, n, browserHost(t, nil), nil)
	if got.code != 1 || !strings.Contains(got.stderr, "no Chrome-family browser") || n.probes != 0 {
		t.Fatalf("%+v", got)
	}
}

func TestUnreadableStoresAreReportedAndSkipped(t *testing.T) {
	n := newNetwork(t, map[string]account{"synthetic": duet})
	host := browserHost(t, map[string][]chromiumtest.Row{
		"Google/Chrome/Default":               signedIn("synthetic-locked"),
		"BraveSoftware/Brave-Browser/Default": nil,
		"Microsoft Edge/Default":              signedIn("synthetic"),
	})
	host.KeychainPassword = func(service, _ string) (string, error) {
		if service == "Chrome Safe Storage" {
			return "", context.DeadlineExceeded
		}
		return "pw", nil
	}
	broken := filepath.Join(host.ApplicationSupport, "BraveSoftware/Brave-Browser/Default/Cookies")
	if err := os.WriteFile(broken, []byte("not a database"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := run(t, n, host, nil); got.code != 0 || !strings.Contains(got.stdout, "Microsoft Edge") {
		t.Fatalf("%+v", got)
	}
	got := run(t, n, host, nil, "--browser", "brave")
	if got.code != 1 || !strings.Contains(got.stderr, "cookie store could not be read") {
		t.Fatalf("%+v", got)
	}
	got = run(t, n, host, nil, "--browser", "chrome")
	if got.code != 1 || !strings.Contains(got.stderr, "Chrome Safe Storage") || !strings.Contains(got.stderr, "timed out") {
		t.Fatalf("%+v", got)
	}
}

func TestBrowserAndProfileFlagsLimitTheSearch(t *testing.T) {
	stores := map[string][]chromiumtest.Row{
		"Google/Chrome/Default":               signedIn("synthetic-a"),
		"Google/Chrome/Profile 1":             signedIn("synthetic-b"),
		"BraveSoftware/Brave-Browser/Default": signedIn("synthetic-c"),
	}
	for _, tc := range []struct {
		args   []string
		probed []string
		upload []string
		code   int
	}{
		{[]string{"--profile", "profile 1"}, []string{"synthetic-b"}, []string{"synthetic-b"}, 0},
		{[]string{"--browser", "brave"}, []string{"synthetic-c"}, []string{"synthetic-c"}, 0},
		{[]string{"--browser", "chrome", "--profile", "Default"}, []string{"synthetic-a"}, nil, 1},
		{[]string{"--browser", "brave", "--profile", "Profile 1"}, nil, nil, 1},
		{[]string{"--browser", "netscape"}, nil, nil, 2},
	} {
		n := newNetwork(t, map[string]account{"synthetic-a": plain, "synthetic-b": duet, "synthetic-c": duet})
		if got := run(t, n, browserHost(t, stores), nil, tc.args...); got.code != tc.code {
			t.Errorf("%v: %+v", tc.args, got)
		}
		n.expect(tc.probed, tc.upload)
	}
}

func TestDryRunProbesButNeverUploads(t *testing.T) {
	n := newNetwork(t, map[string]account{"synthetic": duet})
	host := browserHost(t, map[string][]chromiumtest.Row{"Google/Chrome/Default": signedIn("synthetic")})
	// No app configuration either: a dry run must work before `pdw login`.
	got := runConf(t, n, host, ingestclient.Config{}, nil, "--dry-run")
	if got.code != 0 || !strings.Contains(got.stdout, "not uploading") {
		t.Fatalf("%+v", got)
	}
	n.expect([]string{"synthetic"}, nil)
}

// A challenge or a throttle says nothing about the login. Asking again with the
// next profile makes it worse, and guessing could replace a working login.
func TestChallengeAndThrottleStopTheSearch(t *testing.T) {
	for name, tc := range map[string]struct {
		first account
		want  string
	}{
		"challenge": {account{status: 403, header: http.Header{"Cf-Mitigated": {"challenge"}}}, "Cloudflare"},
		"throttle":  {account{status: 429}, "throttled"},
		"throttled organization": {
			account{orgs: []string{"org"}, orgCode: map[string]int{"org": 429}}, "throttled"},
	} {
		t.Run(name, func(t *testing.T) {
			n := newNetwork(t, map[string]account{"synthetic-one": tc.first, "synthetic-two": duet})
			host := browserHost(t, map[string][]chromiumtest.Row{
				"Google/Chrome/Default":   signedIn("synthetic-one"),
				"Google/Chrome/Profile 1": signedIn("synthetic-two"),
			})
			got := run(t, n, host, nil)
			if got.code != 1 || !strings.Contains(got.stderr, tc.want) || strings.Contains(got.stderr, "Sign in") {
				t.Fatalf("%+v", got)
			}
			n.expect([]string{"synthetic-one"}, nil)
		})
	}
}

func TestClaudeRedirectIsNeverFollowed(t *testing.T) {
	for _, code := range []int{301, 302, 307, 308} {
		for _, location := range []string{"https://other.example.com/", "/login"} {
			n := newNetwork(t, map[string]account{"synthetic": {status: code, header: http.Header{"Location": {location}}}})
			host := browserHost(t, map[string][]chromiumtest.Row{"Google/Chrome/Default": signedIn("synthetic")})
			got := run(t, n, host, nil)
			if got.code != 1 || n.probes != 1 || len(n.uploads) != 0 || !strings.Contains(got.stderr, fmt.Sprintf("HTTP %d", code)) {
				t.Errorf("%d to %s: %+v after %d requests", code, location, got, n.probes)
			}
		}
	}
}

func TestMissingConfigurationStopsBeforeAnyLoginIsRead(t *testing.T) {
	n := newNetwork(t, map[string]account{"synthetic": duet})
	host := browserHost(t, map[string][]chromiumtest.Row{"Google/Chrome/Default": signedIn("synthetic")})
	host.KeychainPassword = func(string, string) (string, error) { t.Error("read the keychain"); return "", errors.New("no") }
	got := runConf(t, n, host, ingestclient.Config{}, nil)
	if got.code != 1 || !strings.Contains(got.stderr, "pdw login") || n.probes != 0 {
		t.Fatalf("%+v", got)
	}
}

func TestStdinPublishesWithoutTouchingABrowser(t *testing.T) {
	for _, tc := range []struct {
		args    []string
		code    int
		uploads []string
	}{
		{[]string{"--stdin=synthetic"}, 2, nil},
		{[]string{"--bogus-synthetic"}, 2, nil},
		{[]string{"synthetic"}, 2, nil},
		{[]string{"--stdin", "--browser", "chrome"}, 2, nil},
		{[]string{"--stdin", "--profile", "Default"}, 2, nil},
		{[]string{"--stdin", "--dry-run"}, 0, nil},
		{[]string{"--stdin"}, 0, []string{"synthetic"}},
	} {
		n := newNetwork(t, nil)
		if got := run(t, n, chromium.Host{}, strings.NewReader("synthetic\r\n"), tc.args...); got.code != tc.code {
			t.Errorf("%v: %+v", tc.args, got)
		}
		n.expect(nil, tc.uploads)
	}
}

func TestStdinRejectsMalformedInput(t *testing.T) {
	for _, key := range []string{
		"", "synthetic; bad", "synthetic\r\ninvalid", "synthetic\x00", "synthetic\x7f", "synthetic\xff",
		"synthetic,second", strings.Repeat("synthetic", 2000),
	} {
		n := newNetwork(t, nil)
		if got := run(t, n, chromium.Host{}, strings.NewReader(key+"\n"), "--stdin"); got.code != 2 {
			t.Errorf("malformed input was accepted: %+v", got)
		}
		n.expect(nil, nil)
	}
	if got := run(t, newNetwork(t, nil), chromium.Host{}, nil, "--stdin"); got.code != 2 {
		t.Errorf("missing stdin was accepted: %+v", got)
	}
}

func TestStdinRefusesATerminal(t *testing.T) {
	// A character device stands in for the terminal.
	device, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	got := run(t, newNetwork(t, nil), chromium.Host{}, device, "--stdin")
	if got.code != 2 || !strings.Contains(got.stderr, "terminal") {
		t.Fatalf("%+v", got)
	}
}

func TestHelpNamesBothModes(t *testing.T) {
	got := run(t, newNetwork(t, nil), chromium.Host{}, nil, "--help")
	for _, want := range []string{"--browser", "--profile", "--dry-run", "--stdin"} {
		if got.code != 0 || !strings.Contains(got.stdout, want) {
			t.Errorf("help lacks %s: %+v", want, got)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPublishNeverFollowsARedirect(t *testing.T) {
	for _, location := range []string{"/elsewhere", "https://other.example.com/"} {
		calls := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			http.Redirect(w, r, location, http.StatusTemporaryRedirect)
		}))
		err := claudeduet.Publish(ingestclient.Config{BaseURL: srv.URL, Token: conf.Token}, "synthetic", nil)
		srv.Close()
		if err == nil || calls != 1 || strings.Contains(err.Error(), marker) || !strings.Contains(err.Error(), "HTTP 307") {
			t.Errorf("redirect to %s: err=%v after %d requests", location, err, calls)
		}
	}
}

func TestPublishOnlySendsToHTTPSOrLoopback(t *testing.T) {
	sent := ""
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		sent = r.URL.Host
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
	})
	for base, allowed := range map[string]bool{
		"https://pdw.example.com":           true,
		"https://pdw.example.com/":          true,
		"http://127.0.0.1:8080":             true,
		"http://localhost:8080":             true,
		"http://[::1]:8080":                 true,
		"http://pdw.example.com":            false,
		"http://localhost.example.com":      false,
		"http://127.0.0.1.example.com":      false,
		"ftp://localhost":                   false,
		"https://:443":                      false,
		"https://user@example.com":          false,
		"http://user@localhost":             false,
		"https://pdw.example.com?query":     false,
		"https://pdw.example.com?":          false,
		"https://pdw.example.com#fragment":  false,
		"https://pdw.example.com/%zz":       false,
		"pdw.example.com":                   false,
		"https://pdw.example.com\n.evil.io": false,
	} {
		sent = ""
		err := claudeduet.Publish(ingestclient.Config{BaseURL: base, Token: conf.Token}, "synthetic", transport)
		if (err == nil) != allowed || (sent != "") != allowed {
			t.Errorf("%q: err=%v sent=%q, want allowed=%v", base, err, sent, allowed)
		}
	}
}

func TestPublishNeedsTheAppsAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		code int
		body string
	}{{200, `{}`}, {200, `{"ok":false}`}, {200, `<html>`}, {400, `synthetic`}, {401, `synthetic`}} {
		transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: tc.code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
		})
		err := claudeduet.Publish(conf, "synthetic", transport)
		if err == nil || strings.Contains(err.Error(), marker) {
			t.Errorf("%d %s: err=%v", tc.code, tc.body, err)
		}
	}
}
