package objectstore

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"testing"
)

const (
	slackHopFirstURL  = "https://files.slack.com/files-pri/T01-" + slackTestFileID + "/sample"
	slackHopSecondURL = "https://slack-files.com/files-pri-safe/T01-" + slackTestFileID + "/sample?c=signed-value"
	slackLoginPage    = "<!DOCTYPE html><html><title>Sign in</title></html>"
)

// slackHop is one scripted download answer.
type slackHop struct {
	status      int
	contentType string
	locations   []string
	body        string
	err         error
}

// slackHopTransport answers files.info for one file and then each scripted
// hop in order, keeping every download request it was sent.
type slackHopTransport struct {
	mimetype string
	size     int64
	hops     []slackHop
	requests []*http.Request
}

func (f *slackHopTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/files.info") {
		return slackJSONResponse(map[string]any{"ok": true, "file": map[string]any{
			"id": slackTestFileID, "name": "sample", "mimetype": f.mimetype,
			"size": f.size, "url_private": slackHopFirstURL, "mode": "hosted",
		}}), nil
	}
	f.requests = append(f.requests, req)
	if len(f.requests) > len(f.hops) {
		return nil, errors.New("unexpected download request sent to transport")
	}
	hop := f.hops[len(f.requests)-1]
	if hop.err != nil {
		return nil, hop.err
	}
	header := http.Header{}
	if hop.contentType != "" {
		header.Set("Content-Type", hop.contentType)
	}
	for _, location := range hop.locations {
		header.Add("Location", location)
	}
	return &http.Response{StatusCode: hop.status, Header: header, Body: io.NopCloser(strings.NewReader(hop.body)), Request: req}, nil
}

func slackRedirectTo(locations ...string) slackHop {
	return slackHop{status: http.StatusFound, contentType: "text/html; charset=utf-8", locations: locations}
}

// get downloads through a real *http.Client whose cookie jar holds a cookie
// for every Slack file host, so nothing the client adds by itself is missed.
func (f *slackHopTransport) get(t *testing.T) ([]byte, error) {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{slackHopFirstURL, slackHopSecondURL} {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		jar.SetCookies(u, []*http.Cookie{{Name: "d", Value: "session-cookie", Path: "/"}})
	}
	store := NewSlackFileStore(SlackFileStoreOptions{Tokens: []string{"tok"}, HTTPClient: &http.Client{Transport: f, Jar: jar}})
	return store.GetObject(context.Background(), StoredObject{StorageFileID: slackTestFileID})
}

func TestSlackFileStoreFollowsOneRedirectToTheFileHostWithoutTheLogin(t *testing.T) {
	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		for _, mimetype := range []string{"application/pdf", "image/svg+xml", "text/xml"} {
			redirect := slackRedirectTo(slackHopSecondURL)
			redirect.status = code
			f := &slackHopTransport{mimetype: mimetype, size: 5, hops: []slackHop{
				redirect, {status: http.StatusOK, contentType: mimetype, body: "bytes"},
			}}
			data, err := f.get(t)
			if err != nil || string(data) != "bytes" {
				t.Fatalf("%d %s: data %q err %v", code, mimetype, data, err)
			}
			if len(f.requests) != 2 {
				t.Fatalf("%d requests, want 2", len(f.requests))
			}
			if got := f.requests[0].Header.Get("Authorization"); got != "Bearer tok" {
				t.Fatalf("first request Authorization = %q", got)
			}
			second := f.requests[1]
			if second.Method != http.MethodGet || second.URL.String() != slackHopSecondURL {
				t.Fatalf("second request = %s %s", second.Method, second.URL)
			}
			if len(second.Header) != 0 || second.URL.User != nil {
				t.Fatalf("second request carries headers %v", second.Header)
			}
		}
	}
}

func TestSlackFileStoreRefusesUnsafeRedirectTargetsWithZeroRequestsToThem(t *testing.T) {
	const path = "/files-pri-safe/T01-F01/a"
	for name, c := range map[string]struct {
		locations []string
		reason    string
	}{
		"other host":           {[]string{"https://external.example" + path}, "blocked:redirect_host"},
		"sign-in page":         {[]string{"https://workspace.slack.com/?redir=%2Fa"}, "blocked:redirect_host"},
		"login host again":     {[]string{"https://files.slack.com" + path}, "blocked:redirect_host"},
		"subdomain":            {[]string{"https://sub.slack-files.com" + path}, "blocked:redirect_host"},
		"suffix spoof":         {[]string{"https://evil-slack-files.com" + path}, "blocked:redirect_host"},
		"prefix spoof":         {[]string{"https://slack-files.com.external.example" + path}, "blocked:redirect_host"},
		"trailing dot":         {[]string{"https://slack-files.com." + path}, "blocked:redirect_host"},
		"http":                 {[]string{"http://slack-files.com" + path}, "blocked:redirect_scheme"},
		"scheme relative":      {[]string{"//slack-files.com" + path}, "blocked:redirect_scheme"},
		"path only":            {[]string{path}, "blocked:redirect_scheme"},
		"ipv4":                 {[]string{"https://127.0.0.1" + path}, "blocked:redirect_ip_literal"},
		"ipv6":                 {[]string{"https://[::1]" + path}, "blocked:redirect_ip_literal"},
		"user":                 {[]string{"https://user@slack-files.com" + path}, "blocked:redirect_userinfo"},
		"user and password":    {[]string{"https://user:pass@slack-files.com" + path}, "blocked:redirect_userinfo"},
		"allowed name as user": {[]string{"https://slack-files.com@external.example" + path}, "blocked:redirect_userinfo"},
		"port":                 {[]string{"https://slack-files.com:8443" + path}, "blocked:redirect_port"},
		"backslash":            {[]string{`https://slack-files.com/files-pri-safe\a`}, "blocked:redirect_url_ambiguous"},
		"no location":          {nil, "blocked:redirect"},
		"two locations":        {[]string{slackHopSecondURL, "https://external.example/a"}, "blocked:redirect"},
	} {
		t.Run(name, func(t *testing.T) {
			f := &slackHopTransport{mimetype: "application/pdf", size: 5, hops: []slackHop{slackRedirectTo(c.locations...)}}
			_, err := f.get(t)
			var blocked *SlackFileBlockedError
			if !errors.As(err, &blocked) || blocked.Reason != c.reason {
				t.Fatalf("err = %v, want %s", err, c.reason)
			}
			if len(f.requests) != 1 {
				t.Fatalf("%d requests, want only the first", len(f.requests))
			}
		})
	}
}

func TestSlackFileStoreRefusesASecondRedirect(t *testing.T) {
	for _, target := range []string{slackHopSecondURL, slackHopFirstURL, "https://external.example/a"} {
		f := &slackHopTransport{mimetype: "application/pdf", size: 5, hops: []slackHop{
			slackRedirectTo(slackHopSecondURL), slackRedirectTo(target),
		}}
		_, err := f.get(t)
		var blocked *SlackFileBlockedError
		if !errors.As(err, &blocked) || blocked.Reason != "blocked:redirect_second" {
			t.Fatalf("err = %v, want blocked:redirect_second", err)
		}
		if len(f.requests) != 2 {
			t.Fatalf("%d requests, want 2", len(f.requests))
		}
	}
}

// Go's client refuses an address it cannot parse by itself, and quotes it.
func TestSlackFileStoreKeepsAnUnreadableRedirectAddressOutOfErrors(t *testing.T) {
	for _, target := range []string{
		`https://slack-files.com\@external.example/a?c=signed-value`,
		"https://slack-files.com/%zz?c=signed-value",
	} {
		f := &slackHopTransport{mimetype: "application/pdf", size: 5, hops: []slackHop{slackRedirectTo(target)}}
		_, err := f.get(t)
		if err == nil || len(f.requests) != 1 {
			t.Fatalf("err = %v after %d requests, want a refusal after the first", err, len(f.requests))
		}
		for _, private := range []string{"signed-value", "slack-files.com", "external.example"} {
			if strings.Contains(err.Error(), private) {
				t.Fatalf("the error carries the address: %v", err)
			}
		}
	}
}

// The redirect address may be enough by itself to read the file.
func TestSlackFileStoreKeepsTheRedirectAddressOutOfErrors(t *testing.T) {
	for _, second := range []slackHop{
		{err: errors.New("connection reset")},
		{status: http.StatusForbidden},
		slackRedirectTo(slackHopSecondURL),
	} {
		f := &slackHopTransport{mimetype: "application/pdf", size: 5, hops: []slackHop{slackRedirectTo(slackHopSecondURL), second}}
		_, err := f.get(t)
		if err == nil || len(f.requests) != 2 {
			t.Fatalf("err = %v after %d requests, want a failure of the second", err, len(f.requests))
		}
		if strings.Contains(err.Error(), "signed-value") || strings.Contains(err.Error(), "slack-files.com") {
			t.Fatalf("the error carries the address: %v", err)
		}
	}
}

func TestSlackFileStoreTellsAnHTMLFileFromTheLoginPage(t *testing.T) {
	const page = "<!DOCTYPE html><html><body>report</body></html>"
	for name, c := range map[string]struct {
		mimetype, contentType, body string
		size                        int64
		served                      bool
	}{
		"html file, size matches":            {"text/html", "text/html; charset=utf-8", page, int64(len(page)), true},
		"html file, types in capitals":       {"Text/HTML", "TEXT/HTML", page, int64(len(page)), true},
		"html file sent as plain text":       {"text/html", "text/plain", page, int64(len(page)), true},
		"html file, login page":              {"text/html", "text/html", slackLoginPage, int64(len(page)), false},
		"html file, login page as text":      {"text/html", "text/plain", slackLoginPage, int64(len(page)), false},
		"html file, cut short":               {"text/html", "text/html", page[:10], int64(len(page)), false},
		"html file, no size":                 {"text/html", "text/html", page, 0, false},
		"html file, no size and no body":     {"text/html", "text/html", "", 0, false},
		"no type, size matches":              {"", "text/html", page, int64(len(page)), false},
		"pdf, login page":                    {"application/pdf", "text/html", slackLoginPage, 5, false},
		"pdf, login page of the same size":   {"application/pdf", "text/html", slackLoginPage, int64(len(slackLoginPage)), false},
		"pdf, login page in capitals":        {"application/pdf", "Text/HTML", slackLoginPage, 5, false},
		"pdf, login page without a type":     {"application/pdf", "", slackLoginPage, 5, false},
		"svg, login page":                    {"image/svg+xml", "text/html", slackLoginPage, 5, false},
		"pdf without a type on the response": {"application/pdf", "", "%PDF-1.7", 8, true},
	} {
		for hopName, before := range map[string][]slackHop{"direct": nil, "redirected": {slackRedirectTo(slackHopSecondURL)}} {
			t.Run(name+", "+hopName, func(t *testing.T) {
				f := &slackHopTransport{mimetype: c.mimetype, size: c.size, hops: append(before,
					slackHop{status: http.StatusOK, contentType: c.contentType, body: c.body})}
				data, err := f.get(t)
				if c.served && (err != nil || string(data) != c.body) {
					t.Fatalf("data %q err %v, want the file", data, err)
				}
				if !c.served && (err == nil || !strings.Contains(err.Error(), "HTML") || data != nil) {
					t.Fatalf("data %q err %v, want an HTML refusal", data, err)
				}
			})
		}
	}
}
