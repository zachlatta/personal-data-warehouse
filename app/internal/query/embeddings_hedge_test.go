package query

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// hedgeServer answers each embeddings request with the handler for its
// arrival order, and counts the requests that arrived and the ones the client
// gave up on.
type hedgeServer struct {
	*httptest.Server
	calls    atomic.Int64
	canceled atomic.Int64
}

func newHedgeServer(t *testing.T, handlers ...func(w http.ResponseWriter, r *http.Request)) *hedgeServer {
	t.Helper()
	s := &hedgeServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(s.calls.Add(1))
		if n > len(handlers) {
			t.Errorf("request %d arrived, want at most %d", n, len(handlers))
			http.Error(w, "too many", http.StatusInternalServerError)
			return
		}
		handlers[n-1](w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *hedgeServer) client(delay time.Duration) *EmbeddingsClient {
	client := NewEmbeddingsClient(EmbeddingsOptions{BaseURL: s.URL, Dimensions: 2})
	client.hedgeDelay = delay
	return client
}

// hang holds a request until its client gives up on it. The body has to be
// read first: net/http notices a closed connection only after that.
func (s *hedgeServer) hang(_ http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	<-r.Context().Done()
	s.canceled.Add(1)
}

func (s *hedgeServer) waitCanceled(t *testing.T, want int64) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); s.canceled.Load() < want; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d requests were canceled, want %d", s.canceled.Load(), want)
		}
	}
}

func answerVector(body string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":` + body + `}]}`))
	}
}

func refuse(status int, after time.Duration) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(after)
		http.Error(w, "refused", status)
	}
}

func TestEmbedUsesASecondRequestWhenTheFirstIsLate(t *testing.T) {
	var srv *hedgeServer
	srv = newHedgeServer(t,
		func(w http.ResponseWriter, r *http.Request) { srv.hang(w, r) },
		answerVector(`[3,4]`))
	started := time.Now()
	vector, err := srv.client(20*time.Millisecond).Embed(context.Background(), "q")
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(vector) != 2 || vector[0] != 3 || vector[1] != 4 {
		t.Fatalf("vector = %v, want the second request's", vector)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("Embed took %s behind a request that never answers", elapsed)
	}
	srv.waitCanceled(t, 1)
	if srv.calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2", srv.calls.Load())
	}
}

func TestEmbedKeepsTheFirstAnswerWhenItBeatsTheSecond(t *testing.T) {
	var srv *hedgeServer
	secondArrived := make(chan struct{})
	srv = newHedgeServer(t,
		func(w http.ResponseWriter, r *http.Request) {
			<-secondArrived
			answerVector(`[1,2]`)(w, r)
		},
		func(w http.ResponseWriter, r *http.Request) {
			close(secondArrived)
			srv.hang(w, r)
		})
	vector, err := srv.client(10*time.Millisecond).Embed(context.Background(), "q")
	if err != nil || len(vector) != 2 || vector[0] != 1 {
		t.Fatalf("Embed = %v, %v; want the first request's vector", vector, err)
	}
	srv.waitCanceled(t, 1)
}

func TestEmbedSendsOneRequestWhenTheAnswerIsFast(t *testing.T) {
	srv := newHedgeServer(t, answerVector(`[1,2]`))
	if _, err := srv.client(200*time.Millisecond).Embed(context.Background(), "q"); err != nil {
		t.Fatalf("Embed: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if srv.calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1 on the normal path", srv.calls.Load())
	}
}

// A late first request that then fails must not end the search's semantic
// leg while the second is still running, and a bad second answer must not
// beat a good first one.
func TestEmbedWaitsForTheOtherRequestWhenOneFails(t *testing.T) {
	slowGood := func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(80 * time.Millisecond)
		answerVector(`[5,6]`)(w, r)
	}
	for name, handlers := range map[string][]func(http.ResponseWriter, *http.Request){
		"first fails":            {refuse(http.StatusBadGateway, 40*time.Millisecond), slowGood},
		"second fails":           {slowGood, refuse(http.StatusBadRequest, 0)},
		"second is wrong length": {slowGood, answerVector(`[1]`)},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newHedgeServer(t, handlers...)
			vector, err := srv.client(10*time.Millisecond).Embed(context.Background(), "q")
			if err != nil || len(vector) != 2 || vector[0] != 5 {
				t.Fatalf("Embed = %v, %v; want the good answer", vector, err)
			}
			if srv.calls.Load() != 2 {
				t.Fatalf("calls = %d, want 2", srv.calls.Load())
			}
		})
	}
}

func TestEmbedSendsNoThirdRequestWhenBothFail(t *testing.T) {
	srv := newHedgeServer(t,
		refuse(http.StatusBadGateway, 40*time.Millisecond),
		refuse(http.StatusServiceUnavailable, 60*time.Millisecond))
	_, err := srv.client(10*time.Millisecond).Embed(context.Background(), "q")
	if err == nil || !strings.Contains(err.Error(), "embeddings endpoint returned status") {
		t.Fatalf("err = %v, want the endpoint's refusal", err)
	}
	if srv.calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2", srv.calls.Load())
	}
}

func TestEmbedStopsBothRequestsWhenTheCallerCancels(t *testing.T) {
	var srv *hedgeServer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hang := func(w http.ResponseWriter, r *http.Request) { srv.hang(w, r) }
	srv = newHedgeServer(t, hang, func(w http.ResponseWriter, r *http.Request) {
		cancel()
		hang(w, r)
	})
	started := time.Now()
	if _, err := srv.client(10*time.Millisecond).Embed(ctx, "q"); err == nil {
		t.Fatal("expected an error after the caller canceled")
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("Embed returned %s after the caller canceled", elapsed)
	}
	srv.waitCanceled(t, 2)
}

func TestEmbedDoesNotSendTheRetryAfterTheCallerCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := newHedgeServer(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "refused", http.StatusBadGateway)
		time.AfterFunc(50*time.Millisecond, cancel)
	})
	started := time.Now()
	if _, err := srv.client(time.Minute).Embed(ctx, "q"); err == nil {
		t.Fatal("expected an error")
	}
	if elapsed := time.Since(started); elapsed > embeddingsRetryPause {
		t.Fatalf("Embed held a canceled search for %s", elapsed)
	}
	if srv.calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", srv.calls.Load())
	}
}

// Both requests failing is today's fallback: the search answers by keyword and
// says why. A late first answer keeps the semantic leg.
func TestHybridSearchWithALateEmbeddingAnswer(t *testing.T) {
	newRunner := func() *fakeSearchRunner {
		return &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows(),
				searchHybridFuseSQL:     searchHit(),
				searchTextSQL:           searchHit(),
			},
		}
	}
	t.Run("second answers", func(t *testing.T) {
		var srv *hedgeServer
		srv = newHedgeServer(t,
			func(w http.ResponseWriter, r *http.Request) { srv.hang(w, r) },
			answerVector(`[1,2]`))
		resp := NewService(newRunner(), Options{SearchEmbedder: srv.client(10 * time.Millisecond)}).
			Search(context.Background(), SearchRequest{Query: "offer letter"})
		if resp.Error != "" || resp.Mode != SearchModeHybrid || resp.FallbackReason != "" {
			t.Fatalf("search = mode %q, fallback %q, error %q", resp.Mode, resp.FallbackReason, resp.Error)
		}
	})
	t.Run("both fail", func(t *testing.T) {
		srv := newHedgeServer(t,
			refuse(http.StatusBadGateway, 40*time.Millisecond),
			refuse(http.StatusBadGateway, 40*time.Millisecond))
		resp := NewService(newRunner(), Options{SearchEmbedder: srv.client(10 * time.Millisecond)}).
			Search(context.Background(), SearchRequest{Query: "offer letter"})
		if resp.Error != "" || resp.Mode != SearchModeKeyword || !strings.Contains(resp.FallbackReason, "embedding request failed: ") {
			t.Fatalf("search = mode %q, fallback %q, error %q", resp.Mode, resp.FallbackReason, resp.Error)
		}
	})
}

// The hedge must change when the vector arrives and nothing else: the same
// statements with the same arguments, so the same hits in the same order.
func TestTheHedgeChangesNoHitAndNoOrder(t *testing.T) {
	const vector = `[0.123456789012,-0.987654321098]`
	hits := RawResult{Columns: []string{"ref", "score"}, Rows: []map[string]any{
		{"ref": "gmail_email:a|m2", "score": -0.031}, {"ref": "gmail_email:a|m9", "score": -0.030}, {"ref": "slack_message:c|1", "score": -0.030},
	}}
	search := func(embedder Embedder) (map[string]string, string) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL: searchRefRows("gmail_email:a|m2", "gmail_email:a|m9"), searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL: searchRefRows("slack_message:c|1"), searchHybridFuseSQL: hits,
			},
		}
		resp := NewService(runner, Options{SearchEmbedder: embedder}).Search(context.Background(), SearchRequest{Query: "offer letter"})
		if resp.Error != "" || resp.Mode != SearchModeHybrid {
			t.Fatalf("search = mode %q, error %q", resp.Mode, resp.Error)
		}
		sent := map[string]string{}
		for i, statement := range runner.statements {
			sent[statement] = fmt.Sprint(runner.args[i])
		}
		return sent, fmt.Sprint(resp.Rows)
	}
	var parsed []float64
	if err := json.Unmarshal([]byte(vector), &parsed); err != nil {
		t.Fatal(err)
	}
	wantSent, wantRows := search(&fakeEmbedder{model: DefaultEmbeddingsModel, vector: parsed})

	one := newHedgeServer(t, answerVector(vector))
	var late *hedgeServer
	late = newHedgeServer(t, func(w http.ResponseWriter, r *http.Request) { late.hang(w, r) }, answerVector(vector))
	for name, client := range map[string]*EmbeddingsClient{"one request": one.client(time.Minute), "second request": late.client(10 * time.Millisecond)} {
		sent, rows := search(client)
		if !maps.Equal(sent, wantSent) {
			t.Errorf("%s: sent %v, want %v", name, sent, wantSent)
		}
		if rows != wantRows {
			t.Errorf("%s: rows %s, want %s", name, rows, wantRows)
		}
	}
}
