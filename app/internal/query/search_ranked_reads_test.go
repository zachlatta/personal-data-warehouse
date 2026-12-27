package query

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestSlowestLegNamesThePhaseTheSearchWaitedOn(t *testing.T) {
	ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
	for _, tc := range []struct {
		name    string
		timings hybridTimings
		want    string
	}{
		{"embedding wait", hybridTimings{Embed: ms(4000), Lexical: ms(300), Exact: ms(1000), Semantic: ms(300)}, "embed"},
		// The literal leg is cut only after the others answer, so it always
		// outlasts a slow one: that is their time, not its own.
		{"literal leg waiting on the ranked leg", hybridTimings{Embed: ms(30), Lexical: ms(3000), Exact: ms(3350), Semantic: ms(400)}, "lexical"},
		{"literal leg waiting on the semantic leg", hybridTimings{Embed: ms(30), Lexical: ms(300), Exact: ms(2850), Semantic: ms(2500)}, "semantic"},
		{"literal leg waiting on the embedding", hybridTimings{Embed: ms(5000), Lexical: ms(1000), Exact: ms(5400), Semantic: ms(900)}, "embed"},
		{"literal leg slow by itself", hybridTimings{Embed: ms(30), Lexical: ms(300), Exact: ms(1505), Semantic: ms(400)}, "exact"},
		{"ranked leg", hybridTimings{Embed: ms(30), Lexical: ms(900), Exact: ms(20), Semantic: ms(400)}, "lexical"},
	} {
		if got := tc.timings.slowestLeg(); got != tc.want {
			t.Errorf("%s: slowest leg = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// lockedRecorder is capturingRecorder for timings that arrive from another
// goroutine.
type lockedRecorder struct{ got chan SearchTiming }

func (r *lockedRecorder) Record(t SearchTiming) { r.got <- t }

func (r *lockedRecorder) wait(t *testing.T) SearchTiming {
	t.Helper()
	select {
	case timing := <-r.got:
		return timing
	case <-time.After(5 * time.Second):
		t.Fatal("the search's timing was never recorded")
		return SearchTiming{}
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	out strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.out.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.out.String()
}

// countersRunner is a hybrid search over a pg_stat_statements whose ranked-leg
// row moves by otherCalls+1 calls when the leg ends.
type countersRunner struct {
	*fakeSearchRunner
	mu         sync.Mutex
	legEnded   bool
	otherCalls int64
	readWait   float64
	readErr    error
	readDelay  time.Duration
	// holdAfter keeps the second reading waiting until it is closed.
	holdAfter chan struct{}
	// changeAfter edits the row the second reading sees; twoRows adds another
	// statement with the same text.
	changeAfter func(map[string]any)
	twoRows     bool
	byText      int
	byID        int
}

func newCountersRunner(lexical time.Duration) *countersRunner {
	return &countersRunner{readWait: 900, fakeSearchRunner: &fakeSearchRunner{
		fakeRunner: fakeRunner{results: hybridProbeResult(true)},
		argsResults: map[string]RawResult{
			searchHybridLexicalSQL:  searchRefRows("gmail_email:a|m1"),
			searchHybridSemanticSQL: semanticHits(),
			searchHybridExactSQL:    searchRefRows(),
			searchHybridFuseSQL:     searchHit(),
		},
		delays: map[string]time.Duration{searchHybridLexicalSQL: lexical},
	}}
}

func (r *countersRunner) QueryArgs(ctx context.Context, statement string, args []any, maxRows int) (RawResult, error) {
	switch statement {
	case rankedCountersByTextSQL, rankedCountersByIDSQL:
		r.mu.Lock()
		if statement == rankedCountersByTextSQL {
			r.byText++
		} else {
			r.byID++
		}
		row := map[string]any{"queryid": int64(-77), "stats_since": "2020-01-01T00:00:00Z", "calls": int64(10), "blocks": int64(1000), "wait_ms": 500.0}
		if r.legEnded {
			row["calls"], row["blocks"], row["wait_ms"] = 11+r.otherCalls, int64(5400), 500+r.readWait
			if r.changeAfter != nil {
				r.changeAfter(row)
			}
		}
		rows := []map[string]any{row}
		if r.twoRows {
			rows = append(rows, map[string]any{"queryid": int64(-78), "stats_since": "2020-01-02T00:00:00Z", "calls": int64(3), "blocks": int64(9), "wait_ms": 1.0})
		}
		r.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return RawResult{}, err
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > rankedCountersTimeout {
			return RawResult{}, errors.New("counter read has no bounded deadline")
		}
		if r.readErr != nil {
			return RawResult{}, r.readErr
		}
		time.Sleep(r.readDelay)
		if r.holdAfter != nil && row["calls"] != int64(10) {
			<-r.holdAfter
		}
		return RawResult{Rows: rows}, nil
	}
	raw, err := r.fakeSearchRunner.QueryArgs(ctx, statement, args, maxRows)
	if statement == searchHybridLexicalSQL {
		r.mu.Lock()
		r.legEnded = true
		r.mu.Unlock()
	}
	return raw, err
}

func (r *countersRunner) reads() (byText, byID int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byText, r.byID
}

// The tests of what a slow search reads run in synctest bubbles. The clock there
// moves only while every goroutine waits, so the first reading always comes back
// while the ranked leg is still running, however busy the machine is.
func rankedReadsService(runner Runner, logs *lockedBuffer) (*Service, *lockedRecorder) {
	recorder := &lockedRecorder{got: make(chan SearchTiming, 8)}
	svc := NewService(runner, Options{
		SearchEmbedder: &fakeEmbedder{model: "m", vector: []float64{1}},
		TimingRecorder: recorder,
		Logger:         slog.New(slog.NewTextHandler(logs, nil)),
	})
	svc.slowSearchThreshold = 20 * time.Millisecond
	return svc, recorder
}

func TestASlowRankedLegRecordsItsDiskReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner, logs := newCountersRunner(80*time.Millisecond), &lockedBuffer{}
		svc, recorder := rankedReadsService(runner, logs)

		for range 2 {
			runner.mu.Lock()
			runner.legEnded = false
			runner.mu.Unlock()
			if resp := svc.Search(context.Background(), SearchRequest{Query: "private words"}); resp.Error != "" {
				t.Fatalf("error: %s", resp.Error)
			}
			got := recorder.wait(t)
			if got.LexicalBlocksRead != 4400 || got.LexicalReadWaitMillis != 900 {
				t.Fatalf("ranked reads = %d blocks, %d ms; want 4400, 900", got.LexicalBlocksRead, got.LexicalReadWaitMillis)
			}
		}
		// The text lookup reads every statement's text; only the first one pays.
		if byText, byID := runner.reads(); byText != 1 || byID != 3 {
			t.Fatalf("counter reads = %d by text, %d by id; want 1, 3", byText, byID)
		}
		synctest.Wait() // the line is written behind the answer
		if !strings.Contains(logs.String(), `msg="slow search"`) {
			t.Fatalf("no slow-search line in:\n%s", logs.String())
		}
		out := logs.String()
		if !strings.Contains(out, "lexical_blocks_read=4400") || !strings.Contains(out, "lexical_read_wait_ms=900") {
			t.Fatalf("slow-search line lacks the ranked leg's reads:\n%s", out)
		}
		if strings.Contains(out, "private words") {
			t.Fatalf("the log carries the search's text:\n%s", out)
		}
	})
}

func TestANormalSearchReadsNoCounters(t *testing.T) {
	runner := newCountersRunner(0)
	svc, recorder := rankedReadsService(runner, &lockedBuffer{})
	svc.slowSearchThreshold = time.Minute
	svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
	if got := recorder.wait(t); got.LexicalBlocksRead != -1 || got.LexicalReadWaitMillis != -1 {
		t.Fatalf("ranked reads = %d, %d; want unmeasured", got.LexicalBlocksRead, got.LexicalReadWaitMillis)
	}
	if byText, byID := runner.reads(); byText+byID != 0 {
		t.Fatalf("a normal search read the counters %d times", byText+byID)
	}
}

// Only a difference that is this search's alone is a measurement.
func TestRankedReadsAreUnmeasuredWhenTheyMightBeAnotherSearchs(t *testing.T) {
	for name, change := range map[string]func(*countersRunner){
		"another search ended in between":  func(r *countersRunner) { r.otherCalls = 1 },
		"the leg ended before the reading": func(r *countersRunner) { r.readDelay = 200 * time.Millisecond },
		"the counters are unreadable":      func(r *countersRunner) { r.readErr = errors.New("connection reset") },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner := newCountersRunner(80 * time.Millisecond)
				change(runner)
				svc, recorder := rankedReadsService(runner, &lockedBuffer{})
				if resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"}); resp.Error != "" {
					t.Fatalf("error: %s", resp.Error)
				}
				if got := recorder.wait(t); got.LexicalBlocksRead != -1 || got.LexicalReadWaitMillis != -1 {
					t.Fatalf("ranked reads = %d, %d; want unmeasured", got.LexicalBlocksRead, got.LexicalReadWaitMillis)
				}
			})
		})
	}
}

func TestReadWaitIsUnmeasuredWhenPostgresDoesNotTimeReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner := newCountersRunner(80 * time.Millisecond)
		runner.readWait = 0
		svc, recorder := rankedReadsService(runner, &lockedBuffer{})
		svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
		if got := recorder.wait(t); got.LexicalBlocksRead != 4400 || got.LexicalReadWaitMillis != -1 {
			t.Fatalf("ranked reads = %d, %d; want 4400 blocks and no wait", got.LexicalBlocksRead, got.LexicalReadWaitMillis)
		}
	})
}

// The HTTP request can end before the final counter read even starts.
func TestRankedCountersHaveTheirOwnDeadlineAfterTheRequestEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner := newCountersRunner(0)
		svc, _ := rankedReadsService(runner, &lockedBuffer{})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if svc.readRankedCounters(ctx, runner) == nil {
			t.Fatal("counter read needs its own live, bounded context after request cancellation")
		}
	})
}

func TestAnswersDoNotWaitForTheCounters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner := newCountersRunner(60 * time.Millisecond)
		runner.readDelay = 700 * time.Millisecond
		svc, recorder := rankedReadsService(runner, &lockedBuffer{})
		started := time.Now()
		svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
		if elapsed := time.Since(started); elapsed != 60*time.Millisecond {
			t.Fatalf("the answer took %s, want the ranked leg's 60ms: it waited for the counters", elapsed)
		}
		recorder.wait(t)
	})
}

func TestAHostWithoutTheCountersIsAskedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner := newCountersRunner(60 * time.Millisecond)
		runner.readErr = &pgconn.PgError{Code: "42P01"}
		svc, recorder := rankedReadsService(runner, &lockedBuffer{})
		for range 3 {
			svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
			recorder.wait(t)
		}
		if byText, byID := runner.reads(); byText != 1 || byID != 0 {
			t.Fatalf("counter reads = %d by text, %d by id; want one", byText, byID)
		}
	})
}

// The wait is stored in whole milliseconds, rounded down: 0 beside blocks is a
// measured wait under 1 ms, which is not "unmeasured".
func TestAReadWaitUnderAMillisecondIsMeasured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner := newCountersRunner(80 * time.Millisecond)
		runner.readWait = 0.5
		svc, recorder := rankedReadsService(runner, &lockedBuffer{})
		svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
		if got := recorder.wait(t); got.LexicalBlocksRead != 4400 || got.LexicalReadWaitMillis != 0 {
			t.Fatalf("ranked reads = %d blocks, %d ms; want 4400, 0", got.LexicalBlocksRead, got.LexicalReadWaitMillis)
		}
	})
}

// scriptWire answers what ScriptRunner sends as Postgres would: the wrapped
// statement's rows as one JSON value.
type scriptWire struct{ *countersRunner }

func (w scriptWire) Query(ctx context.Context, statement string, maxRows int) (RawResult, error) {
	return w.answer(statement, func(inner string) (RawResult, error) { return w.countersRunner.Query(ctx, inner, maxRows) })
}

func (w scriptWire) QueryArgs(ctx context.Context, statement string, args []any, maxRows int) (RawResult, error) {
	return w.answer(statement, func(inner string) (RawResult, error) {
		return w.countersRunner.QueryArgs(ctx, inner, args, maxRows)
	})
}

func (w scriptWire) answer(statement string, run func(string) (RawResult, error)) (RawResult, error) {
	_, inner, _ := strings.Cut(statement, "FROM (\n")
	inner, _, wrapped := strings.Cut(inner, "\n) t LIMIT")
	if !wrapped {
		return RawResult{}, errors.New("not a script statement: " + statement)
	}
	raw, err := run(inner)
	if err != nil {
		return RawResult{}, err
	}
	encoded, err := json.Marshal(append([]map[string]any{}, raw.Rows...))
	return RawResult{Rows: []map[string]any{{"script_rows": string(encoded)}}}, err
}

// A script's ranked leg is another statement to Postgres, so the direct
// statement's row holds other searches' reads: read nothing, credit nothing.
func TestASlowScriptSearchReadsNoCounters(t *testing.T) {
	counters := newCountersRunner(80 * time.Millisecond)
	svc, recorder := rankedReadsService(ScriptRunner{Runner: scriptWire{counters}}, &lockedBuffer{})
	resp := svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
	if resp.Error != "" || resp.Mode != SearchModeHybrid {
		t.Fatalf("search = mode %q, error %q", resp.Mode, resp.Error)
	}
	got := recorder.wait(t)
	if got.Lexical < 80*time.Millisecond || got.LexicalBlocksRead != -1 || got.LexicalReadWaitMillis != -1 {
		t.Fatalf("timing = %+v; want a slow, unmeasured ranked leg", got)
	}
	if byText, byID := counters.reads(); byText+byID != 0 {
		t.Fatalf("a script search read the counters %d times", byText+byID)
	}
}

// Every way the two readings can fail to be one execution of one statement
// must read as unmeasured, never as a number.
func TestAnAmbiguousReadingIsUnmeasured(t *testing.T) {
	for name, change := range map[string]func(*countersRunner){
		"another statement id": func(r *countersRunner) { r.changeAfter = func(row map[string]any) { row["queryid"] = int64(-99) } },
		"no statement id":      func(r *countersRunner) { r.changeAfter = func(row map[string]any) { row["queryid"] = int64(0) } },
		"counters were reset": func(r *countersRunner) {
			r.changeAfter = func(row map[string]any) { row["stats_since"] = "2020-01-03T00:00:00Z" }
		},
		"no reset time":         func(r *countersRunner) { r.changeAfter = func(row map[string]any) { row["stats_since"] = nil } },
		"blocks went down":      func(r *countersRunner) { r.changeAfter = func(row map[string]any) { row["blocks"] = int64(999) } },
		"read wait went down":   func(r *countersRunner) { r.changeAfter = func(row map[string]any) { row["wait_ms"] = 499.0 } },
		"calls went down":       func(r *countersRunner) { r.otherCalls = -2 },
		"no completion":         func(r *countersRunner) { r.otherCalls = -1 },
		"two completions":       func(r *countersRunner) { r.otherCalls = 1 },
		"three completions":     func(r *countersRunner) { r.otherCalls = 2 },
		"two rows for the text": func(r *countersRunner) { r.twoRows = true },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner := newCountersRunner(80 * time.Millisecond)
				change(runner)
				svc, recorder := rankedReadsService(runner, &lockedBuffer{})
				svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
				if got := recorder.wait(t); got.LexicalBlocksRead != -1 || got.LexicalReadWaitMillis != -1 {
					t.Fatalf("ranked reads = %d, %d; want unmeasured", got.LexicalBlocksRead, got.LexicalReadWaitMillis)
				}
				if id := svc.rankedStatementID.Load(); runner.twoRows && id != 0 {
					t.Fatalf("kept statement id %d from an ambiguous text", id)
				}
			})
		})
	}
}

// Another role's statement can share the text and the id.
func TestBothCounterReadingsAreScopedToTheExecutingRole(t *testing.T) {
	for _, statement := range []string{rankedCountersByTextSQL, rankedCountersByIDSQL} {
		for _, want := range []string{
			"userid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user)",
			"dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())",
			"toplevel", "queryid", "stats_since",
		} {
			if !strings.Contains(statement, want) {
				t.Errorf("statement lacks %q: %s", want, statement)
			}
		}
	}
}

// pressureGauge is a /proc whose I/O pressure a test can change.
type pressureGauge struct{ ioFull atomic.Value }

func (g *pressureGauge) read(path string) ([]byte, error) {
	switch path {
	case "/proc/pressure/io":
		return []byte("some avg10=0.00 avg60=0 avg300=0 total=1\nfull avg10=" + g.ioFull.Load().(string) + " avg60=0 avg300=0 total=1\n"), nil
	case "/proc/pressure/cpu":
		return []byte("some avg10=1.50 avg60=0 avg300=0 total=1\n"), nil
	case "/proc/loadavg":
		return []byte("3.70 2.55 1.99 2/900 1234\n"), nil
	}
	return nil, errors.New("unexpected " + path)
}

// The counters can come back seconds after the answer. The pressure that
// judges the search is the one it ended under, in the row and the log alike.
func TestASlowSearchKeepsThePressureItEndedUnder(t *testing.T) {
	for name, fuseErr := range map[string]error{"answered": nil, "failed": errors.New("connection reset")} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner, logs, gauge := newCountersRunner(80*time.Millisecond), &lockedBuffer{}, &pressureGauge{}
				runner.holdAfter = make(chan struct{})
				runner.argsErrs = map[string]error{searchHybridFuseSQL: fuseErr}
				gauge.ioFull.Store("2.25")
				svc, recorder := rankedReadsService(runner, logs)
				svc.readHostFile = gauge.read

				svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
				gauge.ioFull.Store("88.00")
				synctest.Wait()
				select {
				case <-recorder.got:
					t.Fatal("the timing was recorded before the delayed counters came back")
				default:
				}
				close(runner.holdAfter)
				got := recorder.wait(t)
				if got.LexicalBlocksRead != 4400 {
					t.Fatalf("blocks = %d, want 4400", got.LexicalBlocksRead)
				}
				if got.Pressure == nil || got.Pressure.IOFullAvg10 != 2.25 || got.Pressure.CPUSomeAvg10 != 1.5 || got.Pressure.Load1m != 3.7 {
					t.Fatalf("stored pressure = %+v, want the sample taken when the search ended", got.Pressure)
				}
				if fuseErr != nil {
					return
				}
				synctest.Wait() // the line is written behind the answer
				if !strings.Contains(logs.String(), `msg="slow search"`) {
					t.Fatalf("no slow-search line in:\n%s", logs.String())
				}
				if out := logs.String(); !strings.Contains(out, "io_full_avg10=2.25") || strings.Contains(out, "io_full_avg10=88") {
					t.Fatalf("the slow-search line does not carry the same sample:\n%s", out)
				}
			})
		})
	}
}

func TestANormalSearchLeavesPressureToItsRecorder(t *testing.T) {
	runner := newCountersRunner(0)
	svc, recorder := rankedReadsService(runner, &lockedBuffer{})
	svc.slowSearchThreshold = time.Minute
	svc.readHostFile = func(string) ([]byte, error) {
		t.Error("a normal search read the host's pressure on its own path")
		return nil, errors.New("no")
	}
	svc.Search(context.Background(), SearchRequest{Query: "offer letter"})
	if got := recorder.wait(t); got.Pressure != nil {
		t.Fatalf("pressure = %+v, want none", got.Pressure)
	}
}
