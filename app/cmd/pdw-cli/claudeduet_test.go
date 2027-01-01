package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
)

func TestDuetDryRunKeepsLoginPrivate(t *testing.T) {
	for _, key := range []string{"", "synthetic", "synthetic; bad", "synthetic\r\ninvalid"} {
		var output bytes.Buffer
		code := runDuet([]string{"--dry-run", "--stdin"}, strings.NewReader(key+"\n"), &output, &output, nil, ingestclient.Config{})
		if (code == 0) != (key == "synthetic") || strings.Contains(output.String(), "synthetic") {
			t.Fatal("dry-run failed validation or disclosed the input")
		}
	}
}

func TestDuetUploadRejectsRedirect(t *testing.T) {
	calls := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/ingest/claude-duet/credential" || r.URL.Query().Get("sig") == "" {
			t.Error("unexpected request")
		}
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	if publishDuet(ingestclient.Config{BaseURL: srv.URL, Token: strings.Repeat("t", 40)}, "example", srv.Client()) == nil || calls != 1 {
		t.Fatal("redirect was accepted or followed")
	}
}
