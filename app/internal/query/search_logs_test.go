package query

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// failingProbe answers searches, and refuses the search_hybrid probe.
type failingProbe struct {
	*fakeSearchRunner
	err error
}

func (r failingProbe) Query(ctx context.Context, statement string, maxRows int) (RawResult, error) {
	if statement == searchHybridProbeSQL {
		return RawResult{}, r.err
	}
	return r.fakeSearchRunner.Query(ctx, statement, maxRows)
}

func TestASearchLogsWhyItFellBackByAFixedReason(t *testing.T) {
	const words = "cobalt harbor nine willow"
	// An embeddings server whose refusal repeats what it was sent.
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sent, _ := io.ReadAll(r.Body)
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write(sent)
	}))
	defer refusing.Close()
	runner := func() *fakeSearchRunner {
		return &fakeSearchRunner{
			fakeRunner:  fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{searchTextSQL: searchHit()},
		}
	}
	for name, c := range map[string]struct {
		runner        Runner
		embedder      Embedder
		told          string
		reason, class string
	}{
		"embedding refused": {
			runner:   runner(),
			embedder: NewEmbeddingsClient(EmbeddingsOptions{BaseURL: refusing.URL, Model: "m", Dimensions: 1}),
			told:     "embedding request failed: embeddings endpoint returned status 422: ",
			reason:   "embedding_failed", class: "http_422",
		},
		"embedding timed out": {
			runner:   runner(),
			embedder: &fakeEmbedder{model: "m", err: &url.Error{Op: "Post", URL: "http://embeddings.example/" + words, Err: context.DeadlineExceeded}},
			told:     "embedding request failed: ",
			reason:   "embedding_failed", class: "timeout",
		},
		"probe refused": {
			runner:   failingProbe{runner(), &pgconn.PgError{Severity: "ERROR", Code: "42501", Message: "refused for " + words}},
			embedder: &fakeEmbedder{model: "m", vector: []float64{1}},
			told:     "search_hybrid probe failed: ",
			reason:   "hybrid_probe_failed", class: "sqlstate_42501",
		},
	} {
		t.Run(name, func(t *testing.T) {
			var logs strings.Builder
			svc := NewService(c.runner, Options{
				SearchEmbedder: c.embedder,
				Logger:         slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			})
			svc.slowSearchThreshold = time.Nanosecond

			resp := svc.Search(context.Background(), SearchRequest{Query: words})
			if resp.Error != "" || resp.Mode != SearchModeKeyword {
				t.Fatalf("mode = %q error = %q", resp.Mode, resp.Error)
			}
			if !strings.HasPrefix(resp.FallbackReason, c.told) || !strings.Contains(resp.FallbackReason, words) {
				t.Errorf("the caller was told %q", resp.FallbackReason)
			}
			for _, word := range strings.Fields(words) {
				if strings.Contains(logs.String(), word) {
					t.Errorf("a log line carries %q:\n%s", word, logs.String())
				}
			}
			seen := map[string]bool{}
			for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
				var entry map[string]any
				if err := json.Unmarshal([]byte(line), &entry); err != nil {
					t.Fatal(err)
				}
				message, _ := entry["msg"].(string)
				if message != "search completed" && message != "slow search" {
					continue
				}
				seen[message] = true
				if entry["fallback_reason"] != c.reason || entry["fallback_error_class"] != c.class {
					t.Errorf("%s: reason %v, class %v; want %s, %s", message, entry["fallback_reason"], entry["fallback_error_class"], c.reason, c.class)
				}
			}
			if !seen["search completed"] || !seen["slow search"] {
				t.Errorf("lines seen: %v", seen)
			}
		})
	}
}
