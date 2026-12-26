package query

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The tests whose legs take time run in a synctest bubble. Its clock moves only
// while every goroutine waits, so each leg takes exactly its delay however busy
// the machine is.

// fakeSearchRunner implements both Runner (the hybrid-probe path) and
// ArgsRunner (the parameterized search statements), recording every
// parameterized call so tests can assert on the statement and bind values.
type fakeSearchRunner struct {
	fakeRunner
	argsResults map[string]RawResult
	argsErrs    map[string]error
	delays      map[string]time.Duration
	onStart     func(statement string)
	mu          sync.Mutex
	active      int
	maxActive   int
	statements  []string
	args        [][]any
	cancelled   []string
}

func (r *fakeSearchRunner) QueryArgs(ctx context.Context, statement string, args []any, maxRows int) (RawResult, error) {
	r.mu.Lock()
	r.statements = append(r.statements, statement)
	r.args = append(r.args, args)
	r.active++
	if r.active > r.maxActive {
		r.maxActive = r.active
	}
	r.mu.Unlock()
	if r.onStart != nil {
		r.onStart(statement)
	}
	if delay := r.delays[statement]; delay > 0 {
		// A cancelled context ends the statement the way pgx's cancel
		// request ends it on the server.
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			r.mu.Lock()
			r.active--
			r.cancelled = append(r.cancelled, statement)
			r.mu.Unlock()
			return RawResult{}, ctx.Err()
		}
	}
	r.mu.Lock()
	r.active--
	r.mu.Unlock()
	if err := r.argsErrs[statement]; err != nil {
		return RawResult{}, err
	}
	result := r.argsResults[statement]
	if maxRows > 0 && len(result.Rows) > maxRows {
		result.Rows = result.Rows[:maxRows]
	}
	return result, nil
}

func (r *fakeSearchRunner) callsFor(statement string) [][]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	var calls [][]any
	for index, got := range r.statements {
		if got == statement {
			calls = append(calls, r.args[index])
		}
	}
	return calls
}

type fakeEmbedder struct {
	model     string
	vector    []float64
	err       error
	delay     time.Duration
	onStart   func()
	onEnd     func()
	mu        sync.Mutex
	calls     int
	cancelled bool
}

func (f *fakeEmbedder) Model() string { return f.model }

func (f *fakeEmbedder) Embed(ctx context.Context, _ string) ([]float64, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.onStart != nil {
		f.onStart()
	}
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			f.mu.Lock()
			f.cancelled = true
			f.mu.Unlock()
			if f.onEnd != nil {
				f.onEnd()
			}
			return nil, ctx.Err()
		}
	}
	if f.onEnd != nil {
		f.onEnd()
	}
	return f.vector, f.err
}

func searchHit() RawResult {
	return RawResult{
		Columns: []string{"source", "who", "text", "score"},
		Rows: []map[string]any{
			{"source": "slack", "who": "zach", "text": "offer letter attached", "score": -3.2},
		},
	}
}

func searchRefRows(refs ...string) RawResult {
	rows := make([]map[string]any, 0, len(refs))
	for _, ref := range refs {
		rows = append(rows, map[string]any{"ref": ref})
	}
	return RawResult{Columns: []string{"ref"}, Rows: rows}
}

func semanticHits() RawResult {
	return RawResult{
		Columns: []string{"ref", "best", "fuse", "chunk_id"},
		Rows: []map[string]any{{
			"ref": "slack_message:zrl|T1|C1|1.0", "best": int64(1),
			"fuse": 1.0 / 61.0, "chunk_id": "chunk-1",
		}},
	}
}

func hybridProbeResult(installed bool) map[string]RawResult {
	return map[string]RawResult{
		searchHybridProbeSQL: {
			Columns: []string{"installed"},
			Rows:    []map[string]any{{"installed": installed}},
		},
	}
}

func TestSearchKeywordModeRunsSearchText(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: searchHit()}}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	if resp.Mode != SearchModeKeyword || resp.FallbackReason != "" {
		t.Fatalf("mode = %q fallback = %q", resp.Mode, resp.FallbackReason)
	}
	if len(runner.statements) != 1 || runner.statements[0] != searchTextSQL {
		t.Fatalf("statements = %#v", runner.statements)
	}
	args := runner.args[0]
	if len(args) != 5 || args[0] != "offer letter" || args[1] != searchDefaultMaxResults || args[2] != nil || args[3] != nil || args[4] != nil {
		t.Fatalf("args = %#v", args)
	}
	if resp.TotalRows != 1 || len(resp.ColumnNames) != 4 {
		t.Fatalf("total_rows = %d columns = %#v", resp.TotalRows, resp.ColumnNames)
	}
	rows, ok := resp.Rows.([]map[string]any)
	if !ok || len(rows) != 1 || rows[0]["text"] != "offer letter attached" {
		t.Fatalf("rows = %#v", resp.Rows)
	}
}

func TestSearchDefaultResultCountBoundsLLMOutput(t *testing.T) {
	t.Parallel()
	if searchDefaultMaxResults != 10 {
		t.Fatalf("default max_results = %d, want 10", searchDefaultMaxResults)
	}
}

func TestSearchExactModeRunsSearchTextExact(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchExactSQL: searchHit()}}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{Query: "1234.56", Mode: "exact"})
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	if resp.Mode != SearchModeExact {
		t.Fatalf("mode = %q", resp.Mode)
	}
	if len(runner.statements) != 1 || runner.statements[0] != searchExactSQL {
		t.Fatalf("statements = %#v", runner.statements)
	}
}

func TestSearchPassesMaxResultsSourcesAndSince(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: searchHit()}}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{
		Query:      "reunion",
		Mode:       "keyword",
		MaxResults: 7,
		Sources:    []string{"slack", "gmail"},
		Since:      "2026-03-01",
	})
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	args := runner.args[0]
	if args[1] != 7 {
		t.Fatalf("max_results arg = %#v", args[1])
	}
	sources, ok := args[2].([]string)
	if !ok || len(sources) != 2 || sources[0] != "slack" || sources[1] != "gmail" {
		t.Fatalf("sources arg = %#v", args[2])
	}
	if args[3] != "2026-03-01" {
		t.Fatalf("since arg = %#v", args[3])
	}
}

// Agents write `--since 7d` far more often than a date (the week to
// 2026-10-19: every relative since failed the hybrid lexical leg with
// "invalid input syntax for type timestamp with time zone"), so a relative
// window resolves against the clock before it reaches SQL.
func TestSearchResolvesARelativeSinceAgainstTheClock(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC)
	cases := map[string]string{
		"7d":      "2026-10-12T12:00:00Z",
		"30 days": "2026-09-19T12:00:00Z",
		"12h":     "2026-10-19T00:00:00Z",
		"2w":      "2026-10-05T12:00:00Z",
		"1 week":  "2026-10-12T12:00:00Z",
		"90min":   "2026-10-19T10:30:00Z",
	}
	for since, want := range cases {
		runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: searchHit()}}
		svc := NewService(runner, Options{})
		svc.now = func() time.Time { return now }

		resp := svc.Search(context.Background(), SearchRequest{Query: "reunion", Mode: "keyword", Since: since})
		if resp.Error != "" {
			t.Fatalf("since %q: error: %s", since, resp.Error)
		}
		if got := runner.args[0][3]; got != want {
			t.Fatalf("since %q: arg = %#v, want %q", since, got, want)
		}
	}
}

func TestSearchRejectsAnUnreadableSinceBeforeAnyLegRuns(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: searchHit()}}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{Query: "reunion", Mode: "keyword", Since: "last tuesday"})
	if !strings.Contains(resp.Error, "since") || !strings.Contains(resp.Error, "7d") {
		t.Fatalf("error = %q, want a since error naming the relative form", resp.Error)
	}
	if len(runner.args) != 0 {
		t.Fatalf("ran %d statements for an unreadable since", len(runner.args))
	}
}

func TestSearchHybridModeFansIndependentLegsOutThenFuses(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows(),
				searchHybridFuseSQL:     searchHit(),
			},
			delays: map[string]time.Duration{
				searchHybridLexicalSQL:  25 * time.Millisecond,
				searchHybridSemanticSQL: 25 * time.Millisecond,
				searchHybridExactSQL:    25 * time.Millisecond,
			},
		}
		embedder := &fakeEmbedder{model: "test-model", vector: []float64{0.5, -1.25}}
		svc := NewService(runner, Options{SearchEmbedder: embedder})

		resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
		if resp.Error != "" {
			t.Fatalf("error: %s", resp.Error)
		}
		if resp.Mode != SearchModeHybrid || resp.FallbackReason != "" {
			t.Fatalf("mode = %q fallback = %q", resp.Mode, resp.FallbackReason)
		}
		if embedder.calls != 1 {
			t.Fatalf("embedder calls = %d", embedder.calls)
		}
		if runner.maxActive < 3 {
			t.Fatalf("hybrid retrieval legs ran serially; max concurrent calls = %d", runner.maxActive)
		}
		if len(runner.statements) != 4 || runner.statements[len(runner.statements)-1] != searchHybridFuseSQL {
			t.Fatalf("statements = %#v", runner.statements)
		}
		for _, statement := range []string{searchHybridLexicalSQL, searchHybridSemanticSQL, searchHybridExactSQL, searchHybridFuseSQL} {
			if !slices.Contains(runner.statements, statement) {
				t.Fatalf("missing %q from statements %#v", statement, runner.statements)
			}
		}
		semanticArgs := runner.callsFor(searchHybridSemanticSQL)
		if len(semanticArgs) != 1 || len(semanticArgs[0]) != 6 {
			t.Fatalf("semantic args = %#v", semanticArgs)
		}
		if semanticArgs[0][0] != "[0.5,-1.25]" || semanticArgs[0][1] != "test-model" || semanticArgs[0][2] != searchDefaultMaxResults {
			t.Fatalf("semantic args = %#v", semanticArgs[0])
		}
		if semanticArgs[0][5] != nil {
			t.Fatalf("the original query leg must keep the measured full candidate pool: %#v", semanticArgs[0])
		}
		fuseCalls := runner.callsFor(searchHybridFuseSQL)
		if len(fuseCalls) != 1 {
			t.Fatalf("fuse calls = %#v", fuseCalls)
		}
		args := fuseCalls[0]
		if len(args) != 6 {
			t.Fatalf("args = %#v", args)
		}
		if args[0] != "offer letter" || args[1] != searchDefaultMaxResults {
			t.Fatalf("args = %#v", args)
		}
		if refs, ok := args[2].([]string); !ok || len(refs) != 1 || refs[0] != "gmail_email:a|m1" {
			t.Fatalf("lexical refs = %#v", args[2])
		}
		if semanticJSON, ok := args[3].(string); !ok || !strings.Contains(semanticJSON, "chunk-1") {
			t.Fatalf("semantic JSON = %#v", args[3])
		}
	})
}

func TestSearchHybridUsesSingleMeasuredQueryRepresentation(t *testing.T) {
	t.Parallel()
	// The live-agent benchmark now covers sentence, scoped, and priority-
	// filtered calls. On that set the instructed vector alone improved MRR,
	// hit@1, hit@5, and found@50 while eliminating the other ANN scans.
	runner := &fakeSearchRunner{
		fakeRunner: fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{
			searchHybridSemanticSQL: semanticHits(),
			searchHybridFuseSQL:     searchHit(),
		},
	}
	embedder := &fakeEmbedder{model: "test-model", vector: []float64{0.5, -1.25}}
	svc := NewService(runner, Options{SearchEmbedder: embedder})

	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	calls := runner.callsFor(searchHybridSemanticSQL)
	if len(calls) != 1 {
		t.Fatalf("semantic calls = %#v", calls)
	}
	if calls[0][0] != "[0.5,-1.25]" {
		t.Fatalf("semantic embedding = %#v", calls[0][0])
	}
	if embedder.calls != 1 {
		t.Fatalf("embedding calls = %d", embedder.calls)
	}
}

func TestSearchHybridEncodesEmptySemanticEvidenceAsJSONArray(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{
		fakeRunner: fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{
			searchHybridSemanticSQL: {},
			searchHybridFuseSQL:     searchHit(),
		},
	}
	svc := NewService(runner, Options{
		SearchEmbedder: &fakeEmbedder{model: "test-model", vector: []float64{0.5}},
	})

	resp := svc.Search(context.Background(), SearchRequest{Query: "warehouse health"})
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	calls := runner.callsFor(searchHybridFuseSQL)
	if len(calls) != 1 || calls[0][3] != "[]" {
		t.Fatalf("semantic JSON = %#v, want an empty array", calls)
	}
}

func TestSearchHybridFallsBackWhenEmbeddingsUnconfigured(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: searchHit()}}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	if resp.Mode != SearchModeKeyword {
		t.Fatalf("mode = %q, want keyword fallback", resp.Mode)
	}
	if resp.FallbackReason != "embeddings unconfigured: set SEARCH_EMBEDDINGS_API_KEY or SEARCH_EMBEDDINGS_BASE_URL" {
		t.Fatalf("fallback_reason = %q", resp.FallbackReason)
	}
	if len(runner.statements) != 1 || runner.statements[0] != searchTextSQL {
		t.Fatalf("statements = %#v", runner.statements)
	}
}

func TestSearchHybridFallsBackWhenHybridFunctionMissing(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{
		fakeRunner:  fakeRunner{results: hybridProbeResult(false)},
		argsResults: map[string]RawResult{searchTextSQL: searchHit()},
	}
	embedder := &fakeEmbedder{model: "test-model", vector: []float64{1}}
	svc := NewService(runner, Options{SearchEmbedder: embedder})

	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	if resp.Mode != SearchModeKeyword {
		t.Fatalf("mode = %q, want keyword fallback", resp.Mode)
	}
	if resp.FallbackReason != "search_hybrid not installed: postgres image lacks pgvector" {
		t.Fatalf("fallback_reason = %q", resp.FallbackReason)
	}
	// The embedder MAY have been called: the probe and the embedding request
	// are deliberately overlapped (two independent round trips, one to
	// Postgres and one to the GPU box), so a host without pgvector pays one
	// speculative embed per search while every properly equipped host saves
	// the probe's latency on every search. What must not change is the
	// verdict: the probe still decides, and it still names the fix.
	if len(runner.statements) != 1 || runner.statements[0] != searchTextSQL {
		t.Fatalf("statements = %#v", runner.statements)
	}
}

func TestSearchHybridFallsBackWhenEmbeddingFails(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{
		fakeRunner:  fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{searchTextSQL: searchHit()},
	}
	embedder := &fakeEmbedder{model: "test-model", err: errors.New("endpoint down")}
	svc := NewService(runner, Options{SearchEmbedder: embedder})

	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	if resp.Mode != SearchModeKeyword {
		t.Fatalf("mode = %q, want keyword fallback", resp.Mode)
	}
	if !strings.Contains(resp.FallbackReason, "embedding request failed") || !strings.Contains(resp.FallbackReason, "endpoint down") {
		t.Fatalf("fallback_reason = %q", resp.FallbackReason)
	}
	// Lexical and exact legs may have started speculatively while the
	// embedding request was in flight, then been cancelled when it failed;
	// semantic and fuse must not run, and the final query must be keyword
	// fallback.
	if len(runner.statements) == 0 || runner.statements[len(runner.statements)-1] != searchTextSQL {
		t.Fatalf("statements = %#v, want final statement %q", runner.statements, searchTextSQL)
	}
	for _, forbidden := range []string{searchHybridSemanticSQL, searchHybridFuseSQL} {
		if slices.Contains(runner.statements, forbidden) {
			t.Fatalf("unexpected %q in statements %#v", forbidden, runner.statements)
		}
	}
}

func TestSearchHybridOverlapsEmbeddingWithLexicalAndExactLegs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		embedDone := make(chan struct{})
		var lexicalStartedBeforeEmbedDone, exactStartedBeforeEmbedDone atomic.Bool
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows("slack_message:zrl|T1|C1|1.0"),
				searchHybridFuseSQL:     searchHit(),
			},
			delays: map[string]time.Duration{
				searchHybridLexicalSQL:  60 * time.Millisecond,
				searchHybridExactSQL:    60 * time.Millisecond,
				searchHybridSemanticSQL: 25 * time.Millisecond,
			},
			onStart: func(statement string) {
				select {
				case <-embedDone:
				default:
					if statement == searchHybridLexicalSQL {
						lexicalStartedBeforeEmbedDone.Store(true)
					}
					if statement == searchHybridExactSQL {
						exactStartedBeforeEmbedDone.Store(true)
					}
				}
			},
		}
		embedder := &fakeEmbedder{
			model:  "test-model",
			vector: []float64{0.5, -1.25},
			delay:  60 * time.Millisecond,
			onEnd:  func() { close(embedDone) },
		}
		svc := NewService(runner, Options{SearchEmbedder: embedder})

		started := time.Now()
		resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
		elapsed := time.Since(started)
		if resp.Error != "" {
			t.Fatalf("error: %s", resp.Error)
		}
		if resp.Mode != SearchModeHybrid || resp.FallbackReason != "" {
			t.Fatalf("mode = %q fallback = %q", resp.Mode, resp.FallbackReason)
		}
		if !lexicalStartedBeforeEmbedDone.Load() || !exactStartedBeforeEmbedDone.Load() {
			t.Fatalf("expected lexical and exact to start before embedding returned (lexical=%v exact=%v)",
				lexicalStartedBeforeEmbedDone.Load(), exactStartedBeforeEmbedDone.Load())
		}
		// Serial would be 60ms embed + 60ms lexical/exact = 120ms+ (or 145ms);
		// overlapped is max(60ms+25ms, 60ms) = 85ms.
		if elapsed != 85*time.Millisecond {
			t.Fatalf("expected overlapped wall time of 85ms, got %s", elapsed)
		}
	})
}

func TestSearchHybridExactLegGraceWaitsForEmbeddingAndSemantic(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows("slack_message:zrl|T1|C1|1.0"),
				searchHybridFuseSQL:     searchHit(),
			},
			delays: map[string]time.Duration{
				searchHybridLexicalSQL:  5 * time.Millisecond,
				searchHybridSemanticSQL: 25 * time.Millisecond,
				searchHybridExactSQL:    95 * time.Millisecond,
			},
		}
		embedder := &fakeEmbedder{
			model:  "test-model",
			vector: []float64{0.5, -1.25},
			delay:  60 * time.Millisecond,
		}
		svc := NewService(runner, Options{SearchEmbedder: embedder})
		svc.exactLegGrace = 50 * time.Millisecond
		// No deadline: only the grace past the other legs can cut here.
		svc.exactLegDeadline = 0

		resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
		if resp.Error != "" {
			t.Fatalf("error: %s", resp.Error)
		}
		if resp.FallbackReason != "" {
			t.Fatalf("exact leg should not be cut while embed+semantic are still running; fallback = %q", resp.FallbackReason)
		}
		fuseCalls := runner.callsFor(searchHybridFuseSQL)
		if len(fuseCalls) != 1 {
			t.Fatalf("fuse calls = %#v", fuseCalls)
		}
		if refs, ok := fuseCalls[0][4].([]string); !ok || len(refs) != 1 {
			t.Fatalf("expected exact refs preserved, got %#v", fuseCalls[0][4])
		}
	})
}

func TestSearchHybridCancelsSpeculativeLegsWhenEmbeddingFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchTextSQL: searchHit(),
			},
			delays: map[string]time.Duration{
				searchHybridLexicalSQL: 2 * time.Second,
				searchHybridExactSQL:   2 * time.Second,
			},
		}
		embedder := &fakeEmbedder{
			model: "test-model",
			err:   errors.New("endpoint down"),
			delay: 25 * time.Millisecond,
		}
		svc := NewService(runner, Options{SearchEmbedder: embedder})

		started := time.Now()
		resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
		elapsed := time.Since(started)
		if resp.Error != "" {
			t.Fatalf("error: %s", resp.Error)
		}
		if resp.Mode != SearchModeKeyword {
			t.Fatalf("mode = %q, want keyword fallback", resp.Mode)
		}
		if !strings.Contains(resp.FallbackReason, "embedding request failed") {
			t.Fatalf("fallback_reason = %q", resp.FallbackReason)
		}
		if elapsed != 25*time.Millisecond {
			t.Fatalf("expected speculative legs to be cancelled promptly on embed failure, took %s", elapsed)
		}
		if !slices.Contains(runner.cancelled, searchHybridLexicalSQL) || !slices.Contains(runner.cancelled, searchHybridExactSQL) {
			t.Fatalf("expected both lexical and exact to be cancelled, got cancelled=%#v", runner.cancelled)
		}
	})
}

func TestSearchRejectsMissingQuery(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{Query: "   "})
	if resp.Error == "" || !strings.Contains(resp.Error, "query must be") {
		t.Fatalf("error = %q", resp.Error)
	}
	if len(runner.statements) != 0 {
		t.Fatalf("no SQL should run on a missing query; statements = %#v", runner.statements)
	}
}

func TestSearchRejectsUnknownMode(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "semantic"})
	if resp.Error == "" || !strings.Contains(resp.Error, `"semantic"`) {
		t.Fatalf("error = %q", resp.Error)
	}
	if len(runner.statements) != 0 {
		t.Fatalf("no SQL should run on an unknown mode; statements = %#v", runner.statements)
	}
}

func TestSearchRequiresParameterizedRunner(t *testing.T) {
	t.Parallel()
	svc := NewService(fakeRunner{}, Options{})
	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if resp.Error == "" || !strings.Contains(resp.Error, "parameterized") {
		t.Fatalf("error = %q", resp.Error)
	}
}

func TestSearchSurfacesQueryErrorsWithHints(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{argsErrs: map[string]error{
		searchTextSQL: errors.New("ERROR: canceling statement due to statement timeout (SQLSTATE 57014)"),
	}}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if resp.Error == "" || !strings.Contains(resp.Error, "statement timeout") {
		t.Fatalf("error = %q", resp.Error)
	}
	// The shared query-error hint machinery applies to search failures too.
	if !strings.Contains(resp.Error, "hint:") {
		t.Fatalf("error should carry a recovery hint: %q", resp.Error)
	}
}

func TestSearchTruncatesLongFieldsLikeQueryResults(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("x", 50)
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: {
		Columns: []string{"text"},
		Rows:    []map[string]any{{"text": long}},
	}}}
	svc := NewService(runner, Options{MaxFieldChars: 10})

	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	rows := resp.Rows.([]map[string]any)
	if rows[0]["text"] != strings.Repeat("x", 10) {
		t.Fatalf("truncated text = %q", rows[0]["text"])
	}
	if len(resp.Truncations) != 1 || resp.Truncations[0].Total != 50 || resp.Truncations[0].Returned != 10 {
		t.Fatalf("truncations = %#v", resp.Truncations)
	}
}

func TestSearchCapsEachPreviewBelowTheGeneralFieldLimit(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("y", 3000)
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: {
		Columns: []string{"text", "title"},
		Rows:    []map[string]any{{"text": long, "title": long}},
	}}}
	svc := NewService(runner, Options{MaxFieldChars: 4000})
	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	rows := resp.Rows.([]map[string]any)
	if got := rows[0]["text"].(string); len([]rune(got)) != searchPreviewMaxRunes+1 || !strings.HasSuffix(got, "…") {
		t.Fatalf("text preview should be capped at %d runes, got %d", searchPreviewMaxRunes, len([]rune(got)))
	}
	if rows[0]["title"] != long {
		t.Fatal("only the preview column is capped")
	}
}

func TestSearchLabelsATextlessSlackHitInsteadOfEchoingItsActor(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: {
		Columns: []string{"source", "who", "context", "title", "text"},
		Rows: []map[string]any{
			{"source": "slack", "who": "Birbuh", "context": "#stardance", "title": "", "text": "Birbuh\n#stardance"},
			{"source": "slack", "who": "Birbuh", "context": "#stardance", "title": "", "text": "Birbuh #stardance here is the deck"},
			{"source": "gmail", "who": "a@b.c", "context": "a@b.c", "title": "", "text": "a@b.c"},
		},
	}}}
	svc := NewService(runner, Options{MaxFieldChars: 4000})
	rows := svc.Search(context.Background(), SearchRequest{Query: "stardance", Mode: "keyword"}).Rows.([]map[string]any)
	if rows[0]["text"] != searchEmptyMessageNote {
		t.Fatalf("a bare actor+channel document must be labelled, got %q", rows[0]["text"])
	}
	if rows[1]["text"] == searchEmptyMessageNote || rows[2]["text"] == searchEmptyMessageNote {
		t.Fatal("a hit with words of its own, or from another source, is left alone")
	}
}

func TestSearchResponseGuidesTheNextStep(t *testing.T) {
	t.Parallel()
	withHit := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: searchHit()}}
	resp := NewService(withHit, Options{}).Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if !strings.Contains(resp.Guidance, "timeline.context") || !strings.Contains(resp.Guidance, "source_table") {
		t.Fatalf("hit guidance is not actionable: %q", resp.Guidance)
	}

	withoutHit := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: {}}}
	resp = NewService(withoutHit, Options{}).Search(context.Background(), SearchRequest{Query: "missing", Mode: "keyword"})
	for _, want := range []string{"not proof of absence", "exact", "ILIKE"} {
		if !strings.Contains(resp.Guidance, want) {
			t.Fatalf("zero-result guidance missing %q: %q", want, resp.Guidance)
		}
	}
}

func TestUnscopedSearchGuidesTheNextSearchToAPriorityScope(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: searchHit()}}
	svc := NewService(runner, Options{})
	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	for _, want := range []string{"all tiers", `["self","direct","cc"]`, `["self","background"]`} {
		if !strings.Contains(resp.Guidance, want) {
			t.Fatalf("unscoped guidance missing %q: %q", want, resp.Guidance)
		}
	}
	resp = svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword", Priorities: []string{"self"}})
	if strings.Contains(resp.Guidance, "all tiers") {
		t.Fatalf("a scoped search must not be told it was unscoped: %q", resp.Guidance)
	}
	// A miss is told to drop words, not to narrow further.
	empty := NewService(&fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: {}}}, Options{})
	resp = empty.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if strings.Contains(resp.Guidance, "all tiers") {
		t.Fatalf("an empty search must not be told to scope further: %q", resp.Guidance)
	}
	// The attention hint already names the scope; the guidance does not repeat it.
	noisy := NewService(&fakeSearchRunner{argsResults: map[string]RawResult{
		searchTextSQL: bulkHits("noise", "noise", "background", "direct", "self", "noise"),
	}}, Options{})
	resp = noisy.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if !slices.Contains(resp.HintCodes, "consider_attention_scope") || strings.Contains(resp.Guidance, "all tiers") {
		t.Fatalf("unscoped guidance repeats the attention hint: codes=%#v guidance=%q", resp.HintCodes, resp.Guidance)
	}
}

func TestSearchHintsWhenTheQueryIsPhrasedAsASentence(t *testing.T) {
	t.Parallel()
	// The caller is itself an LLM, so query rewriting belongs in guidance, not
	// in an extra model in the search path. It is worth guiding: on the labeled
	// benchmark, sentence-shaped queries score MRR 0.27 against 0.53 for
	// term-bag queries, and rewording the nine unanswerable questions as the
	// words their answering record would contain recovered five of them, from
	// nothing-in-the-top-50 to ranks 10, 10, 12, 15 and 48.
	runner := &fakeSearchRunner{
		fakeRunner:  fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{searchHybridFuseSQL: searchHit()},
	}
	embedder := &fakeEmbedder{model: "test-model", vector: []float64{0.5}}
	svc := NewService(runner, Options{SearchEmbedder: embedder})

	resp := svc.Search(context.Background(), SearchRequest{
		Query: "how long our money lasts at the current pace of expenses",
	})
	if resp.Hint == "" {
		t.Fatal("a sentence-shaped query should carry a reformulation hint")
	}
	if !strings.Contains(resp.Hint, "record") {
		t.Fatalf("the hint must say what to rewrite TOWARD; got %q", resp.Hint)
	}
}

func bulkHits(tiers ...string) RawResult {
	rows := make([]map[string]any, 0, len(tiers))
	for i, tier := range tiers {
		rows = append(rows, map[string]any{"source": "gmail", "ref": fmt.Sprintf("r%d", i), "priority": tier})
	}
	return RawResult{Columns: []string{"source", "ref", "priority"}, Rows: rows}
}

func TestSearchHintsWhenAnUnscopedResultIsMostlyNoise(t *testing.T) {
	t.Parallel()
	// 14 days of agent sessions: the priorities filter appeared on 6% of search
	// calls, and unscoped searches came back 8/20 noise + 6/20 background. The
	// hint is measured on THIS response, so a scoped call or a clean result
	// set gets nothing.
	mostlyBulk := bulkHits("noise", "noise", "background", "noise", "direct", "self")
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: mostlyBulk}}
	resp := NewService(runner, Options{}).Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if !strings.Contains(resp.Hint, "priorities") || !strings.Contains(resp.Hint, "direct") {
		t.Fatalf("an unscoped, mostly-noise result must suggest scoping by tier; got %q", resp.Hint)
	}

	scoped := NewService(runner, Options{}).Search(context.Background(), SearchRequest{
		Query: "offer letter", Mode: "keyword", Priorities: []string{"noise"},
	})
	if strings.Contains(scoped.Hint, "priorities") {
		t.Fatalf("a scoped call already chose its tiers; got %q", scoped.Hint)
	}

	clean := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: bulkHits("self", "direct", "cc", "noise", "direct")}}
	resp = NewService(clean, Options{}).Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if strings.Contains(resp.Hint, "priorities") {
		t.Fatalf("a mostly-attention result must not be nagged; got %q", resp.Hint)
	}

	tiny := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: bulkHits("noise", "noise")}}
	resp = NewService(tiny, Options{}).Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword"})
	if strings.Contains(resp.Hint, "priorities") {
		t.Fatalf("two rows say nothing about the mix; got %q", resp.Hint)
	}
}

func TestSearchResponseMakesTheEffectivePriorityScopeVisible(t *testing.T) {
	t.Parallel()
	mostlyBulk := bulkHits("noise", "noise", "background", "direct", "self", "noise")
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: mostlyBulk}}
	svc := NewService(runner, Options{})

	unscoped := svc.Search(context.Background(), SearchRequest{
		Query: "offer letter", Mode: SearchModeKeyword,
	})
	if unscoped.PriorityScope != "all" {
		t.Fatalf("priority_scope = %q, want all", unscoped.PriorityScope)
	}
	if len(unscoped.SelectedPriorities) != 0 {
		t.Fatalf("selected_priorities = %#v, want empty", unscoped.SelectedPriorities)
	}
	wantCounts := map[string]int{"self": 1, "direct": 1, "noise": 3, "background": 1}
	if !reflect.DeepEqual(unscoped.ReturnedPriorityCounts, wantCounts) {
		t.Fatalf("returned_priority_counts = %#v, want %#v", unscoped.ReturnedPriorityCounts, wantCounts)
	}
	if !slices.Contains(unscoped.HintCodes, "consider_attention_scope") {
		t.Fatalf("hint_codes = %#v, want consider_attention_scope", unscoped.HintCodes)
	}
	if !slices.Equal(unscoped.SuggestedPriorities, []string{"self", "direct", "cc"}) {
		t.Fatalf("suggested_priorities = %#v", unscoped.SuggestedPriorities)
	}

	scoped := svc.Search(context.Background(), SearchRequest{
		Query: "offer letter", Mode: SearchModeKeyword, Priorities: []string{"self", "background"},
	})
	if scoped.PriorityScope != "selected" || !slices.Equal(scoped.SelectedPriorities, []string{"self", "background"}) {
		t.Fatalf("selected scope not echoed: scope=%q priorities=%#v", scoped.PriorityScope, scoped.SelectedPriorities)
	}
	if slices.Contains(scoped.HintCodes, "consider_attention_scope") || len(scoped.SuggestedPriorities) != 0 {
		t.Fatalf("a selected scope must not receive the unscoped suggestion: %#v %#v", scoped.HintCodes, scoped.SuggestedPriorities)
	}
}

func TestSearchResponseMarksAnInvalidPriorityScopeBeforeReturning(t *testing.T) {
	t.Parallel()
	resp := NewService(&fakeSearchRunner{}, Options{}).Search(context.Background(), SearchRequest{
		Query: "offer letter", Mode: SearchModeKeyword, Priorities: []string{"urgent"},
	})
	if resp.Error == "" {
		t.Fatal("expected an invalid priority error")
	}
	if resp.PriorityScope != "invalid" || !slices.Equal(resp.SelectedPriorities, []string{"urgent"}) {
		t.Fatalf("invalid scope is invisible: scope=%q selected=%#v", resp.PriorityScope, resp.SelectedPriorities)
	}
	if resp.ReturnedPriorityCounts == nil || resp.HintCodes == nil {
		t.Fatalf("structured scope fields must be present even on errors: %#v", resp)
	}
}

func TestSearchHintsOnALongUnanchoredTermBag(t *testing.T) {
	t.Parallel()
	// Measured on the labeled set 2026-08-27: adding generic words to a
	// distinctive anchor hurts ("Zorbin Hall" #1, "Casey Zorbin Hall cancelled
	// postponed weather" absent from the top 50). A long query with no name,
	// number or identifier in it is the shape that loses, so it gets told to
	// shorten -- and told what an anchor is.
	runner := &fakeSearchRunner{
		fakeRunner:  fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{searchHybridFuseSQL: searchHit()},
	}
	embedder := &fakeEmbedder{model: "test-model", vector: []float64{0.5}}
	svc := NewService(runner, Options{SearchEmbedder: embedder})

	for _, query := range []string{
		"startup founder venture capital book recommendations reading list",
		"street art political posters sidewalk tree lined murals",
	} {
		resp := svc.Search(context.Background(), SearchRequest{Query: query})
		if resp.Hint == "" {
			t.Fatalf("%q is a long unanchored bag and should be hinted", query)
		}
		if !strings.Contains(resp.Hint, "distinctive") {
			t.Fatalf("the hint must say to shorten toward distinctive words; got %q", resp.Hint)
		}
	}
}

func TestSearchDoesNotHintOnATermBagQuery(t *testing.T) {
	t.Parallel()
	// A hint on every response is noise nobody reads. Term-bag queries are
	// already the strong case, so they get nothing.
	runner := &fakeSearchRunner{
		fakeRunner:  fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{searchHybridFuseSQL: searchHit()},
	}
	embedder := &fakeEmbedder{model: "test-model", vector: []float64{0.5}}
	svc := NewService(runner, Options{SearchEmbedder: embedder})

	for _, query := range []string{
		"vision insurance VSP EyeMed glasses member ID",
		"pickup truck rear differential fluid",
		"admin/api-keys",
		"DDP duties customs prepaid shipment fulfillment quote",
		"invoice 4086724 shipping duties customs prepaid quote order",
		"mortgage interest rate refinance",
	} {
		resp := svc.Search(context.Background(), SearchRequest{Query: query})
		if resp.Hint != "" {
			t.Fatalf("%q should not be hinted; got %q", query, resp.Hint)
		}
	}
}

func TestSearchHintSurvivesTheKeywordFallback(t *testing.T) {
	t.Parallel()
	// The advice is about phrasing, not about which retriever ran, so a
	// deployment without embeddings needs it just as much.
	runner := &fakeSearchRunner{
		fakeRunner:  fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{searchTextSQL: searchHit()},
	}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{
		Query: "notice that someone will be unreachable for a while",
	})
	if resp.Mode != SearchModeKeyword || resp.FallbackReason == "" {
		t.Fatalf("expected the keyword fallback; mode=%q reason=%q", resp.Mode, resp.FallbackReason)
	}
	if resp.Hint == "" {
		t.Fatal("the phrasing hint must not depend on the retriever that ran")
	}
}

func TestSearchScopesEveryModeToPriorityTiers(t *testing.T) {
	t.Parallel()
	// Priority is the difference between "what needs my attention" and 48M
	// rows, so it has to reach the SQL call in EVERY mode -- including the
	// hybrid path, whose extra parameters make it the easy one to forget.
	cases := []struct {
		mode      string
		statement string
		index     int
	}{
		{SearchModeKeyword, searchTextSQL, 4},
		{SearchModeExact, searchExactSQL, 4},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			runner := &fakeSearchRunner{
				fakeRunner:  fakeRunner{results: hybridProbeResult(true)},
				argsResults: map[string]RawResult{tc.statement: searchHit()},
			}
			opts := Options{}
			if tc.mode == SearchModeHybrid {
				opts.SearchEmbedder = &fakeEmbedder{model: "test-model", vector: []float64{1}}
			}
			svc := NewService(runner, opts)

			resp := svc.Search(context.Background(), SearchRequest{
				Query:      "offer letter",
				Mode:       tc.mode,
				Priorities: []string{"self", "direct"},
			})
			if resp.Error != "" {
				t.Fatalf("error: %s", resp.Error)
			}
			if len(runner.args) != 1 {
				t.Fatalf("args = %#v", runner.args)
			}
			tiers, ok := runner.args[0][tc.index].([]string)
			if !ok || len(tiers) != 2 || tiers[0] != "self" || tiers[1] != "direct" {
				t.Fatalf("priorities missing from %s args: %#v", tc.mode, runner.args[0])
			}
		})
	}
	t.Run(SearchModeHybrid, func(t *testing.T) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridFuseSQL: searchHit(),
			},
		}
		svc := NewService(runner, Options{
			SearchEmbedder: &fakeEmbedder{model: "test-model", vector: []float64{1}},
		})

		resp := svc.Search(context.Background(), SearchRequest{
			Query:      "offer letter",
			Mode:       SearchModeHybrid,
			Priorities: []string{"self", "direct"},
		})
		if resp.Error != "" {
			t.Fatalf("error: %s", resp.Error)
		}
		for _, check := range []struct {
			statement string
			index     int
		}{
			{searchHybridExactSQL, 4},
			{searchHybridFuseSQL, 5},
		} {
			calls := runner.callsFor(check.statement)
			if len(calls) != 1 {
				t.Fatalf("%s calls = %#v", check.statement, calls)
			}
			tiers, ok := calls[0][check.index].([]string)
			if !ok || !slices.Equal(tiers, []string{"self", "direct"}) {
				t.Fatalf("priorities missing from %s args: %#v", check.statement, calls[0])
			}
		}
	})
}

func TestSearchWithoutPrioritiesBindsNull(t *testing.T) {
	t.Parallel()
	// Omitting the filter must be byte-identical to the old behavior: a NULL
	// bind, which the SQL side reads as "every tier". Binding an empty array
	// instead would be a silent corpus-wide change of meaning.
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: searchHit()}}
	svc := NewService(runner, Options{})

	svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: "keyword", Priorities: []string{}})
	if runner.args[0][4] != nil {
		t.Fatalf("empty priorities must bind NULL; args = %#v", runner.args[0])
	}
}

func TestSearchRejectsUnknownPriorityTier(t *testing.T) {
	t.Parallel()
	// Loud, and naming the valid set: silently dropping the token would answer
	// a tier-scoped question with the whole corpus, which reads as a correct
	// answer to anyone downstream.
	runner := &fakeSearchRunner{argsResults: map[string]RawResult{searchTextSQL: searchHit()}}
	svc := NewService(runner, Options{})

	resp := svc.Search(context.Background(), SearchRequest{
		Query:      "offer letter",
		Mode:       "keyword",
		Priorities: []string{"self", "urgent"},
	})
	if resp.Error == "" {
		t.Fatal("an unknown priority tier must be an error, not a silently wider search")
	}
	if !strings.Contains(resp.Error, `unknown priority "urgent"`) {
		t.Fatalf("error = %q", resp.Error)
	}
	for _, tier := range SearchPriorities {
		if !strings.Contains(resp.Error, tier) {
			t.Fatalf("error must list every valid tier (missing %q): %q", tier, resp.Error)
		}
	}
	if len(runner.statements) != 0 {
		t.Fatalf("rejected search must not reach the database; statements = %#v", runner.statements)
	}
}

func TestSearchHitsCarryPriority(t *testing.T) {
	t.Parallel()
	// A hit that does not say which tier it came from cannot be triaged, and
	// an agent filtering by tier has no way to show its work. The column list
	// is explicit precisely so this cannot drift silently.
	if !strings.Contains(searchResultColumns, "priority") {
		t.Fatalf("searchResultColumns must select priority: %q", searchResultColumns)
	}
	for _, statement := range []string{searchTextSQL, searchExactSQL, searchHybridFuseSQL} {
		if !strings.Contains(statement, "priority") {
			t.Fatalf("statement must select priority: %q", statement)
		}
	}
}

func TestSearchSQLPassesPrioritiesToEverySQLFunction(t *testing.T) {
	t.Parallel()
	// The SQL functions gained a trailing priorities parameter; the probe has
	// to match the new signature too or hybrid silently falls back to keyword
	// on a perfectly healthy deployment.
	if !strings.Contains(searchTextSQL, "$5::text[]") || !strings.Contains(searchExactSQL, "$5::text[]") {
		t.Fatalf("search_text/search_text_exact must pass priorities: %q %q", searchTextSQL, searchExactSQL)
	}
	if !strings.Contains(searchHybridExactSQL, "$5::text[]") || !strings.Contains(searchHybridFuseSQL, "$6::text[]") {
		t.Fatalf("parallel exact/fuse helpers must pass priorities: %q %q", searchHybridExactSQL, searchHybridFuseSQL)
	}
	for _, function := range []string{"search_hybrid_semantic", "search_hybrid_exact", "search_hybrid_fuse"} {
		if !strings.Contains(searchHybridProbeSQL, function) {
			t.Fatalf("the hybrid probe must require %s: %q", function, searchHybridProbeSQL)
		}
	}
	if strings.Contains(searchHybridProbeSQL, "timeline.search_hybrid(") {
		t.Fatalf("the app never calls the compatibility wrapper; probing it wedges rolling signature upgrades: %q", searchHybridProbeSQL)
	}
}

func TestSlowHybridSearchLogsEachLegAndTheHostPressure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// C6 asks whether a search that took more than two seconds used the host.
		// That is a question about one request, so the request has to record it:
		// which leg was the long pole, and how busy the CPU and disks were then.
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows(),
				searchHybridFuseSQL:     searchHit(),
			},
			delays: map[string]time.Duration{searchHybridExactSQL: 40 * time.Millisecond},
		}
		var logs strings.Builder
		logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		svc := NewService(runner, Options{
			SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}},
			Logger:         logger,
		})
		svc.slowSearchThreshold = 10 * time.Millisecond
		svc.readHostFile = func(path string) ([]byte, error) {
			switch path {
			case "/proc/pressure/cpu":
				return []byte("some avg10=1.50 avg60=0.00 avg300=0.00 total=1\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"), nil
			case "/proc/pressure/io":
				return []byte("some avg10=12.25 avg60=0.00 avg300=0.00 total=1\nfull avg10=9.75 avg60=0.00 avg300=0.00 total=1\n"), nil
			case "/proc/loadavg":
				return []byte("3.70 2.55 1.99 2/900 1234\n"), nil
			}
			return nil, errors.New("unexpected " + path)
		}

		resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
		if resp.Error != "" {
			t.Fatalf("error: %s", resp.Error)
		}
		out := logs.String()
		slow := ""
		for _, line := range strings.Split(out, "\n") {
			if strings.Contains(line, `msg="slow search"`) {
				slow = line
			}
		}
		if slow == "" {
			t.Fatalf("no slow-search line in:\n%s", out)
		}
		for _, want := range []string{
			"exact_ms=", "lexical_ms=", "semantic_ms=", "fuse_ms=", "embed_ms=",
			"slowest_leg=exact", "cpu_some_avg10=1.5", "io_full_avg10=9.75", "load_1m=3.7", "cpu_count=",
		} {
			if !strings.Contains(slow, want) {
				t.Fatalf("slow-search line lacks %q: %s", want, slow)
			}
		}
		if !strings.Contains(out, `msg="search completed"`) || !strings.Contains(out, "exact_ms=") {
			t.Fatalf("every completed hybrid search must carry its leg timings:\n%s", out)
		}
	})
}

func TestFastSearchDoesNotReadHostPressure(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{
		fakeRunner:  fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{searchTextSQL: searchHit()},
	}
	svc := NewService(runner, Options{})
	read := 0
	svc.readHostFile = func(string) ([]byte, error) { read++; return nil, errors.New("no") }
	svc.Search(context.Background(), SearchRequest{Query: "offer letter", Mode: SearchModeKeyword})
	if read != 0 {
		t.Fatalf("a fast search read host files %d times", read)
	}
}

// One leg exhausting the statement budget used to fail the whole hybrid search
// -- five sessions in the week to 2026-10-10, four of them the lexical leg on a
// recent `since` -- while the other legs had already answered. A timed-out leg
// now contributes nothing, the survivors are fused, and the response says
// which leg is missing, the same contract as the keyword fallback.
func TestSearchHybridFusesTheSurvivingLegsWhenOneTimesOut(t *testing.T) {
	t.Parallel()
	timeout := errors.New("ERROR: canceling statement due to statement timeout (SQLSTATE 57014)")
	runner := &fakeSearchRunner{
		fakeRunner: fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{
			searchHybridSemanticSQL: semanticHits(),
			searchHybridExactSQL:    searchRefRows("gmail_email:a|m2"),
			searchHybridFuseSQL:     searchHit(),
		},
		argsErrs: map[string]error{searchHybridLexicalSQL: timeout},
	}
	svc := NewService(runner, Options{SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}}})

	resp := svc.Search(context.Background(), SearchRequest{Query: "Hack Club be global", Since: "2026-10-07"})
	if resp.Error != "" {
		t.Fatalf("a single timed-out leg should not fail the search: %s", resp.Error)
	}
	if resp.Mode != SearchModeHybrid || !strings.Contains(resp.FallbackReason, "lexical leg") || !strings.Contains(resp.FallbackReason, "statement timeout") {
		t.Fatalf("mode = %q fallback = %q", resp.Mode, resp.FallbackReason)
	}
	fuse := runner.callsFor(searchHybridFuseSQL)
	if len(fuse) != 1 {
		t.Fatalf("fuse calls = %#v", fuse)
	}
	if refs, ok := fuse[0][2].([]string); !ok || len(refs) != 0 {
		t.Fatalf("a timed-out leg contributes no refs: %#v", fuse[0][2])
	}
	if refs, ok := fuse[0][4].([]string); !ok || len(refs) != 1 {
		t.Fatalf("the literal leg's refs are still fused: %#v", fuse[0][4])
	}
}

// The literal leg is cut once the other two legs have answered and it has had
// exactLegGrace more. On 2026-10-27 a needle whose trigrams are everywhere kept
// it busy 15-37s while lexical and semantic had answered in 1-3s; the search
// waited for it. A cut is not a failure: the two answering legs are fused, the
// response says what was left out, and the timing names the leg.
func TestSearchHybridCutsTheLiteralLegOnceTheOtherLegsHaveAnswered(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows("gmail_email:a|m2"),
				searchHybridFuseSQL:     searchHit(),
			},
			delays: map[string]time.Duration{
				searchHybridLexicalSQL:  10 * time.Millisecond,
				searchHybridSemanticSQL: 20 * time.Millisecond,
				searchHybridExactSQL:    time.Minute,
			},
		}
		recorder := &capturingRecorder{}
		svc := NewService(runner, Options{SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}}, TimingRecorder: recorder})
		svc.exactLegGrace = 50 * time.Millisecond
		// The other legs answer after the deadline, so the grace is what cuts.
		svc.exactLegDeadline = 5 * time.Millisecond

		started := time.Now()
		resp := svc.Search(context.Background(), SearchRequest{Query: "zach@hackclub.com Zach Latta"})
		if elapsed := time.Since(started); elapsed != 70*time.Millisecond {
			t.Fatalf("search waited %s for the literal leg", elapsed)
		}
		if resp.Error != "" {
			t.Fatalf("a cut literal leg must not fail the search: %s", resp.Error)
		}
		if resp.Mode != SearchModeHybrid || !strings.Contains(resp.FallbackReason, "literal (exact substring) leg") || !strings.Contains(resp.FallbackReason, "exact mode") {
			t.Fatalf("mode = %q fallback = %q", resp.Mode, resp.FallbackReason)
		}
		if strings.Contains(resp.FallbackReason, "statement timeout") {
			t.Fatalf("a cut is not a statement timeout: %q", resp.FallbackReason)
		}
		if !slices.Contains(runner.cancelled, searchHybridExactSQL) {
			t.Fatalf("the literal statement was not cancelled: %#v", runner.cancelled)
		}
		fuse := runner.callsFor(searchHybridFuseSQL)
		if len(fuse) != 1 {
			t.Fatalf("fuse calls = %#v", fuse)
		}
		if refs, ok := fuse[0][2].([]string); !ok || len(refs) != 1 {
			t.Fatalf("the lexical refs are fused: %#v", fuse[0][2])
		}
		if refs, ok := fuse[0][4].([]string); !ok || len(refs) != 0 {
			t.Fatalf("a cut literal leg contributes no refs: %#v", fuse[0][4])
		}
		if len(recorder.timings) != 1 || recorder.timings[0].DegradedLegs != "exact" || recorder.timings[0].Status != "ok" {
			t.Fatalf("timings = %#v", recorder.timings)
		}
	})
}

// The grace alone cut every literal scan longer than the other legs plus
// 350ms: from 2026-12-11 that was 30-40% of real hybrid searches, among them
// short phrases with a few hundred matching chunks whose scan needs ~1.2s, while
// most of C6's two seconds were still unspent. When the other legs answer early,
// the literal leg runs on to its deadline from the start of the search.
func TestSearchHybridLetsTheLiteralLegRunToItsDeadlineWhenTheOtherLegsAnswerEarly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows("gmail_email:a|m2"),
				searchHybridFuseSQL:     searchHit(),
			},
			// Scaled from production: others at 100ms, literal at 900ms, grace
			// 350ms, deadline 1500ms.
			delays: map[string]time.Duration{
				searchHybridLexicalSQL:  10 * time.Millisecond,
				searchHybridSemanticSQL: 10 * time.Millisecond,
				searchHybridExactSQL:    90 * time.Millisecond,
			},
		}
		recorder := &capturingRecorder{}
		svc := NewService(runner, Options{SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}}, TimingRecorder: recorder})
		svc.exactLegGrace = 35 * time.Millisecond
		svc.exactLegDeadline = 300 * time.Millisecond

		resp := svc.Search(context.Background(), SearchRequest{Query: "flight confirmation"})
		if resp.Error != "" || resp.FallbackReason != "" {
			t.Fatalf("error = %q fallback = %q", resp.Error, resp.FallbackReason)
		}
		fuse := runner.callsFor(searchHybridFuseSQL)
		if len(fuse) != 1 {
			t.Fatalf("fuse calls = %#v", fuse)
		}
		if refs, ok := fuse[0][4].([]string); !ok || len(refs) != 1 {
			t.Fatalf("the literal refs are fused: %#v", fuse[0][4])
		}
		if len(runner.cancelled) != 0 {
			t.Fatalf("nothing should be cancelled: %#v", runner.cancelled)
		}
		if len(recorder.timings) != 1 || recorder.timings[0].DegradedLegs != "" {
			t.Fatalf("timings = %#v", recorder.timings)
		}
	})
}

// The deadline is still a cut: a needle whose scan runs for seconds must not
// push a hybrid search past C6's two seconds, however early the others answered.
func TestSearchHybridStillCutsTheLiteralLegAtItsDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows("gmail_email:a|m2"),
				searchHybridFuseSQL:     searchHit(),
			},
			delays: map[string]time.Duration{
				searchHybridLexicalSQL:  10 * time.Millisecond,
				searchHybridSemanticSQL: 10 * time.Millisecond,
				searchHybridExactSQL:    time.Minute,
			},
		}
		recorder := &capturingRecorder{}
		svc := NewService(runner, Options{SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}}, TimingRecorder: recorder})
		svc.exactLegGrace = 35 * time.Millisecond
		svc.exactLegDeadline = 300 * time.Millisecond

		started := time.Now()
		resp := svc.Search(context.Background(), SearchRequest{Query: "the"})
		elapsed := time.Since(started)
		if elapsed != 300*time.Millisecond {
			t.Fatalf("the literal leg was cut at %s, want its 300ms deadline", elapsed)
		}
		if resp.Error != "" {
			t.Fatalf("a cut literal leg must not fail the search: %s", resp.Error)
		}
		if !strings.Contains(resp.FallbackReason, searchExactLegCutNote) {
			t.Fatalf("fallback = %q", resp.FallbackReason)
		}
		if !slices.Contains(runner.cancelled, searchHybridExactSQL) {
			t.Fatalf("the literal statement was not cancelled: %#v", runner.cancelled)
		}
		if len(recorder.timings) != 1 || recorder.timings[0].DegradedLegs != "exact" {
			t.Fatalf("timings = %#v", recorder.timings)
		}
	})
}

// A literal leg that answers within the grace is kept, however long the other
// legs took: rare identifiers, the case the leg exists for, take milliseconds.
func TestSearchHybridKeepsALiteralLegThatAnswersWithinTheGrace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows("gmail_email:a|m2"),
				searchHybridFuseSQL:     searchHit(),
			},
			delays: map[string]time.Duration{
				searchHybridLexicalSQL:  10 * time.Millisecond,
				searchHybridSemanticSQL: 10 * time.Millisecond,
				searchHybridExactSQL:    60 * time.Millisecond,
			},
		}
		recorder := &capturingRecorder{}
		svc := NewService(runner, Options{SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}}, TimingRecorder: recorder})
		svc.exactLegGrace = 2 * time.Second

		resp := svc.Search(context.Background(), SearchRequest{Query: "INV-4831"})
		if resp.Error != "" || resp.FallbackReason != "" {
			t.Fatalf("error = %q fallback = %q", resp.Error, resp.FallbackReason)
		}
		fuse := runner.callsFor(searchHybridFuseSQL)
		if refs, ok := fuse[0][4].([]string); !ok || len(refs) != 1 {
			t.Fatalf("the literal refs are fused: %#v", fuse[0][4])
		}
		if len(runner.cancelled) != 0 {
			t.Fatalf("nothing should be cancelled: %#v", runner.cancelled)
		}
		if recorder.timings[0].DegradedLegs != "" {
			t.Fatalf("degraded legs = %q", recorder.timings[0].DegradedLegs)
		}
	})
}

// The grace starts when the OTHER legs answer, not when the search starts: a
// literal leg is never cut while lexical or semantic is still working.
func TestSearchHybridNeverCutsTheLiteralLegWhileAnotherLegIsStillRunning(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		runner := &fakeSearchRunner{
			fakeRunner: fakeRunner{results: hybridProbeResult(true)},
			argsResults: map[string]RawResult{
				searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
				searchHybridSemanticSQL: semanticHits(),
				searchHybridExactSQL:    searchRefRows("gmail_email:a|m2"),
				searchHybridFuseSQL:     searchHit(),
			},
			delays: map[string]time.Duration{
				searchHybridLexicalSQL:  10 * time.Millisecond,
				searchHybridSemanticSQL: 300 * time.Millisecond,
				searchHybridExactSQL:    200 * time.Millisecond,
			},
		}
		svc := NewService(runner, Options{SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}}})
		svc.exactLegGrace = 20 * time.Millisecond
		// No deadline: only the grace past the other legs can cut here.
		svc.exactLegDeadline = 0

		resp := svc.Search(context.Background(), SearchRequest{Query: "INV-4831"})
		if resp.Error != "" || resp.FallbackReason != "" {
			t.Fatalf("error = %q fallback = %q", resp.Error, resp.FallbackReason)
		}
		if fuse := runner.callsFor(searchHybridFuseSQL); len(fuse[0][4].([]string)) != 1 {
			t.Fatalf("the literal refs are fused: %#v", fuse[0][4])
		}
	})
}

// Anything other than a timeout is still an error: an invalid tier, a broken
// function or a dead connection is not an answer with a piece missing.
func TestSearchHybridStillFailsOnANonTimeoutLegError(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{
		fakeRunner: fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{
			searchHybridSemanticSQL: semanticHits(),
			searchHybridExactSQL:    searchRefRows(),
			searchHybridFuseSQL:     searchHit(),
		},
		argsErrs: map[string]error{searchHybridLexicalSQL: errors.New(`ERROR: unknown priority "urgent" (SQLSTATE 22023)`)},
	}
	svc := NewService(runner, Options{SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}}})
	resp := svc.Search(context.Background(), SearchRequest{Query: "budget"})
	if !strings.Contains(resp.Error, "unknown priority") {
		t.Fatalf("error = %q", resp.Error)
	}
}

// When every leg times out there is nothing to fuse, and the timeout is the answer.
func TestSearchHybridFailsWhenEveryLegTimesOut(t *testing.T) {
	t.Parallel()
	timeout := errors.New("ERROR: canceling statement due to statement timeout (SQLSTATE 57014)")
	runner := &fakeSearchRunner{
		fakeRunner: fakeRunner{results: hybridProbeResult(true)},
		argsErrs: map[string]error{
			searchHybridLexicalSQL: timeout, searchHybridSemanticSQL: timeout, searchHybridExactSQL: timeout,
		},
	}
	svc := NewService(runner, Options{SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}}})
	resp := svc.Search(context.Background(), SearchRequest{Query: "budget"})
	if !strings.Contains(resp.Error, "statement timeout") {
		t.Fatalf("error = %q", resp.Error)
	}
}

// An unknown source token used to surface as "hybrid lexical leg: ... call
// search_text_sources()" -- a SQL function a CLI caller cannot see -- so
// `--source google_calendar` (a natural guess for the calendar token) ended
// the search with no list to pick from.
func TestSearchUnknownSourceNamesTheValidTokens(t *testing.T) {
	t.Parallel()
	runner := &fakeSearchRunner{
		fakeRunner: fakeRunner{results: map[string]RawResult{
			searchSourcesSQL: {Columns: []string{"source"}, Rows: []map[string]any{{"source": "calendar"}, {"source": "gmail"}}},
		}},
		argsErrs: map[string]error{
			searchTextSQL: errors.New(`ERROR: search_text: unknown source google_calendar (SQLSTATE P0001) HINT: call search_text_sources() to list the valid source tokens`),
		},
	}
	svc := NewService(runner, Options{})
	resp := svc.Search(context.Background(), SearchRequest{Query: "Capitol", Mode: "keyword", Sources: []string{"google_calendar"}})
	if !strings.Contains(resp.Error, `unknown source "google_calendar"`) || !strings.Contains(resp.Error, "calendar, gmail") {
		t.Fatalf("error = %q", resp.Error)
	}
}
