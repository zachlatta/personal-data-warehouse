package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
)

func TestDuetDryRunKeepsLoginPrivate(t *testing.T) {
	for _, key := range []string{
		"", "synthetic", "synthetic; bad", "synthetic\r\ninvalid", "synthetic\x00",
		"synthetic\x7f", "synthetic\xff", "synthetic,second", strings.Repeat("synthetic", 2000),
	} {
		var output bytes.Buffer
		code := runDuet([]string{"--dry-run", "--stdin"}, strings.NewReader(key+"\n"), &output, &output, nil, ingestclient.Config{})
		if (code == 0) != (key == "synthetic") || strings.Contains(output.String(), "synthetic") {
			t.Fatal("dry-run failed validation or disclosed the input")
		}
	}
}

func TestDuetStdinRequiresExplicitUpload(t *testing.T) {
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	calls := 0
	http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Method != http.MethodPost || r.URL.Scheme != "https" || r.URL.Host != "pdw.example.com" ||
			r.URL.Path != duetTestPath || strings.Contains(r.URL.String(), "synthetic") {
			t.Error("unexpected upload destination or secret in URL")
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
		}, nil
	})
	cfg := ingestclient.Config{BaseURL: "https://pdw.example.com", Token: strings.Repeat("t", 40)}
	for _, tc := range []struct {
		args           []string
		exit, requests int
	}{
		{[]string{"--stdin=synthetic"}, 2, 0},
		{[]string{"--stdin", "--dry-run"}, 0, 0},
		{[]string{"--stdin"}, 0, 1},
	} {
		var out bytes.Buffer
		code := runDuet(tc.args, strings.NewReader("synthetic\r\n"), &out, &out, nil, cfg)
		if code != tc.exit || calls != tc.requests || strings.Contains(out.String(), "synthetic") {
			t.Errorf("unexpected exit, request count or input disclosure (exit %d, calls %d)", code, calls)
		}
	}
}

const duetTestPath = "/ingest/claude-duet/credential"

func TestDuetNeverFollowsCrossOriginRedirect(t *testing.T) {
	calls := 0
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if calls != 1 || r.URL.Host != "pdw.example.com" {
			t.Fatal("redirect target received a request")
		}
		return &http.Response{
			StatusCode: http.StatusPermanentRedirect,
			Header:     http.Header{"Location": {"https://other.example.com/"}},
			Body:       http.NoBody,
		}, nil
	})}
	cfg := ingestclient.Config{BaseURL: "https://pdw.example.com", Token: strings.Repeat("t", 40)}
	if publishDuet(cfg, "synthetic", client) == nil || calls != 1 {
		t.Error("expected a rejected redirect and exactly one request")
	}
}

func TestDuetRejectsUnsafeOrigins(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("sent a request to an invalid destination")
		return nil, nil
	})}
	for _, base := range []string{
		"http://pdw.example.com", "https://:443", "https://user@example.com",
		"https://pdw.example.com?query", "https://pdw.example.com?", "https://pdw.example.com#fragment",
	} {
		cfg := ingestclient.Config{BaseURL: base, Token: strings.Repeat("t", 40)}
		if publishDuet(cfg, "synthetic", client) == nil {
			t.Error("accepted unsafe destination")
		}
	}
}

func TestDuetUploadRejectsRedirect(t *testing.T) {
	calls := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != duetTestPath || r.URL.Query().Get("sig") == "" {
			t.Error("unexpected request")
		}
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	if publishDuet(ingestclient.Config{BaseURL: srv.URL, Token: strings.Repeat("t", 40)}, "example", srv.Client()) == nil || calls != 1 {
		t.Fatal("redirect was accepted or followed")
	}
}
