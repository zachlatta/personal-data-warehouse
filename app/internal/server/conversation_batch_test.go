package server

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

func conversationTestBatch(s string) []byte {
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	_, _ = w.Write([]byte(s))
	_ = w.Close()
	return out.Bytes()
}

func TestSignedConversationBatchIsScrubbedBeforeStorage(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := conversationTestBatch(`{"line":{"text":"4111-1111-1111-1111 CVV: 987"}}`)
	target := signedIngestTarget("/ingest/agent-sessions/batch", body, url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}})
	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatal("signed upload rejected")
	}
	put := stores["agent_sessions"].lastFile
	if put == nil || put.ContentSHA256 == sha256Hex(body) || put.ContentSHA256 != sha256Hex(put.Content) {
		t.Fatal("stored hash must describe sanitized bytes")
	}
	r, _ := gzip.NewReader(bytes.NewReader(put.Content))
	raw, _ := io.ReadAll(r)
	_ = r.Close()
	if strings.Contains(string(raw), "987") || !strings.Contains(string(raw), "[card ****1111]") {
		t.Fatal("stored bytes not sanitized")
	}
}
