package x_test

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	x "github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/x"
)

func TestTheSessionCookieGoesOnlyToExactlyTheXOrigin(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		target string
		want   bool
	}{
		{"https://x.com/home", true},
		{"https://X.COM/i/api/graphql/id/Likes?x=1", true},
		{"https://x.com", true},
		{"https://x.com.example.net/home", false},
		{"https://x.com@example.net/home", false},
		{"https://user@x.com/home", false},
		{"https://x.comexample.net/home", false},
		{"http://x.com/home", false},
		{"https://abs.twimg.com/responsive-web/client-web/main.abc.js", false},
		{"https://api.x.com/home", false},
		{"/home", false},
		{"::not a url", false},
	} {
		if got := x.SameOrigin(tc.target, x.DefaultBaseURL); got != tc.want {
			t.Errorf("SameOrigin(%q) = %v, want %v", tc.target, got, tc.want)
		}
	}
}

// cdnRecorder plays x.com and X's bundle CDN on one transport, so the client
// runs against its real default base URL and the test sees every header each
// host received.
type cdnRecorder struct {
	mu       sync.Mutex
	requests []*http.Request
}

func (r *cdnRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.requests = append(r.requests, req.Clone(req.Context()))
	r.mu.Unlock()
	body := ""
	switch {
	case req.URL.Host == "x.com" && req.URL.Path == "/home":
		body = `<html><script src="https://abs.twimg.com/responsive-web/client-web/main.cdn123.js"></script>` +
			`<script src="https://abs.twimg.com/responsive-web/client-web/ondemand.s.0123abcda.js"></script></html>`
	case req.URL.Host == "abs.twimg.com" && strings.HasSuffix(req.URL.Path, "/main.cdn123.js"):
		body = fmt.Sprintf(`var a="Bearer %s";e.exports={queryId:"cdn-likes-id",operationName:"Likes",operationType:"query",metadata:{featureSwitches:[],fieldToggles:[]}}`, fakeBearer)
	case req.URL.Host == "abs.twimg.com":
		body = `// ondemand`
	case req.URL.Host == "x.com" && strings.HasPrefix(req.URL.Path, "/i/api/graphql/"):
		body = `{"data":{}}`
	default:
		return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}, Request: req}, nil
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}, Request: req}, nil
}

func TestTheSessionAndAPICredentialsNeverReachTheBundleCDN(t *testing.T) {
	t.Parallel()
	rec := &cdnRecorder{}
	c := x.NewClient(testSession(), "", "")
	c.HTTP = &http.Client{Transport: rec}
	if err := c.Discover(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Query("Likes", map[string]any{"userId": myID}); err != nil {
		t.Fatal(err)
	}
	var cdn, home, api int
	for _, r := range rec.requests {
		switch r.URL.Host {
		case "abs.twimg.com":
			cdn++
			for _, h := range []string{"Cookie", "Authorization", "x-csrf-token"} {
				if r.Header.Get(h) != "" {
					t.Errorf("%s sent to the CDN (%s)", h, r.URL.Path)
				}
			}
		case "x.com":
			if !strings.Contains(r.Header.Get("Cookie"), "auth_token="+fakeAuth) {
				t.Errorf("x.com request %s carried no session cookie", r.URL.Path)
			}
			if strings.HasPrefix(r.URL.Path, "/i/api/graphql/") {
				api++
			} else {
				home++
			}
		default:
			t.Errorf("request to an unexpected host %s", r.URL.Host)
		}
	}
	if cdn == 0 || home == 0 || api == 0 {
		t.Fatalf("the test must exercise the CDN, the page and the API: cdn=%d home=%d api=%d", cdn, home, api)
	}
}
