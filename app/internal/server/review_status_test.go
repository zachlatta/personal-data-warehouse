package server

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// The review status holds a signed link; no log line carries it, at any level.
func TestSignedReviewLinksStayOutOfTheLogs(t *testing.T) {
	logs := &lockedBuffer{}
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(before) })

	srv := newMCPAppsTestServer(t, &appsMutationStore{requests: map[string]mutations.Request{}})
	proposer := oauthAccessToken(t, srv)
	mcpRPC(t, srv, proposer, "tools/call", map[string]any{"name": "propose_mutation", "arguments": map[string]any{
		"title": "Example", "reason": "an example",
		"mutations": []any{map[string]any{"type": "gmail.archive_threads", "account": "zach@example.test", "thread_ids": []any{"t1"}}},
	}})
	text, isError := toolResultText(t, mcpRPC(t, srv, proposer, "tools/call", map[string]any{"name": mutations.ReviewStatusToolName, "arguments": map[string]any{"request_id": "req-apps"}}))
	var answer struct {
		InlineURL string `json:"inline_url"`
	}
	if isError || json.Unmarshal([]byte(text), &answer) != nil {
		t.Fatal(text)
	}
	link, err := url.Parse(answer.InlineURL)
	if err != nil {
		t.Fatal(err)
	}
	if code, _ := inlineGet(t, srv, link.RequestURI()); code != http.StatusOK {
		t.Fatalf("open: %d", code)
	}
	logged, sig := logs.String(), link.Query().Get("sig")
	if !strings.Contains(logged, mutations.ReviewStatusToolName) {
		t.Fatal("the call itself is not in the logs, so this test sees nothing")
	}
	if sig == "" || strings.Contains(logged, sig) || strings.Contains(logged, url.QueryEscape(sig)) || strings.Contains(logged, "sig=") {
		t.Errorf("a log line carries the signed link (signature %q)", sig)
	}
}

// Only the status tool is listed with an annotation, and only this one.
func TestOnlyTheReviewStatusToolIsListedAsReadOnly(t *testing.T) {
	srv := newMCPAppsTestServer(t, &appsMutationStore{requests: map[string]mutations.Request{}})
	var listed struct{ Tools []*mcp.Tool }
	if err := json.Unmarshal(mcpRPC(t, srv, oauthAccessToken(t, srv), "tools/list", map[string]any{}), &listed); err != nil {
		t.Fatal(err)
	}
	var status *mcp.Tool
	for _, tl := range listed.Tools {
		if tl.Name == mutations.ReviewStatusToolName {
			status = tl
		} else if tl.Annotations != nil {
			t.Errorf("%s has annotations %+v", tl.Name, tl.Annotations)
		}
	}
	if status == nil || len(listed.Tools) < 10 {
		t.Fatalf("%d tools, status tool %v", len(listed.Tools), status)
	}
	if raw, _ := json.Marshal(status.Annotations); string(raw) != `{"readOnlyHint":true}` {
		t.Errorf("annotations %s", raw)
	}
	if ui, ok := mcpapps.ToolUIFromMeta(status.Meta); !ok || ui.ModelVisible() || ui.ResourceURI != mutations.ReviewAppURI {
		t.Errorf("_meta %v", status.Meta)
	}
}
