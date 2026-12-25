package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
)

const (
	answeredSentence = "amber lantern seven quartz" // what the warehouse answers
	askedSentence    = "cobalt harbor nine willow"  // what the caller sends
	refusedMarker    = "refuse_this_one"            // makes the runner fail
)

// echoingRunner answers every read with one row, or with an error that repeats
// the statement and its arguments, as Postgres does.
type echoingRunner struct{}

func (r echoingRunner) Query(ctx context.Context, sql string, maxRows int) (query.RawResult, error) {
	return r.QueryArgs(ctx, sql, nil, maxRows)
}

func (echoingRunner) QueryArgs(_ context.Context, sql string, args []any, _ int) (query.RawResult, error) {
	if said := fmt.Sprint(sql, args); strings.Contains(said, refusedMarker) {
		return query.RawResult{}, errors.New(`ERROR: syntax error at or near "` + said + `" (SQLSTATE 42601)`)
	}
	return query.RawResult{Columns: []string{"title"}, Rows: []map[string]any{{"title": answeredSentence}}}, nil
}

// captureLogs sends every log line, at any level, to the returned buffer.
func captureLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	logs := &lockedBuffer{}
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(before) })
	return logs
}

// resultLine is the last line that says how a call of name ended.
func resultLine(t *testing.T, logs, name string) map[string]any {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(logs), "\n")
	for _, line := range slices.Backward(lines) {
		var fields map[string]any
		if json.Unmarshal([]byte(line), &fields) == nil && fields["tool"] == name && strings.HasSuffix(fmt.Sprint(fields["msg"]), "tool result") {
			return fields
		}
	}
	t.Fatalf("no line says how %s ended:\n%s", name, logs)
	return nil
}

type readCall struct {
	name, tool string
	args       map[string]any
	answers    string // what the caller must be told
	failed     bool
}

func readCalls(surface string) []readCall {
	ask := func(sql string) map[string]any {
		statement := map[string]any{"question": "Where is the " + askedSentence + "?", "sql": sql}
		if surface == "mcp" {
			return map[string]any{"queries": []any{statement}}
		}
		return statement
	}
	sqlTool := map[string]string{"mcp": "query", "api": "sql"}[surface]
	unasked := map[string]any{"question": "", "sql": "SELECT '" + askedSentence + "'"}
	if surface == "mcp" {
		unasked = map[string]any{"queries": []any{unasked}}
	}
	return []readCall{
		{"sql", sqlTool, ask("SELECT '" + askedSentence + "' AS title"), answeredSentence, false},
		{"sql the database refuses", sqlTool, ask("SELECT '" + askedSentence + "' " + refusedMarker), askedSentence, true},
		{"sql that writes", sqlTool, ask("DELETE FROM notes WHERE body = '" + askedSentence + "'"), "error", true},
		{"sql without a question", sqlTool, unasked, "question must be", true},
		{"search", "search", map[string]any{"query": askedSentence, "sources": []any{askedSentence}}, answeredSentence, false},
		{"keyword search", "search", map[string]any{"query": askedSentence, "mode": "keyword"}, answeredSentence, false},
		{"search the database refuses", "search", map[string]any{"query": askedSentence + " " + refusedMarker}, askedSentence, true},
		{"search in no known mode", "search", map[string]any{"query": "x", "mode": askedSentence}, askedSentence, true},
		{"context", "context", map[string]any{"ref": "note:" + askedSentence}, answeredSentence, false},
		{"context the database refuses", "context", map[string]any{"ref": "note:" + askedSentence + refusedMarker}, askedSentence, true},
		{"describe_table", "describe_table", map[string]any{"relation": askedSentence}, "", true},
		{"schema_overview", "schema_overview", map[string]any{"schema": askedSentence}, "", true},
		{"run", "run", map[string]any{"code": "return '" + askedSentence + "'"}, "", true}, // the runner has no query role
	}
}

// What a caller asks the warehouse and what it answers reach the caller and no
// log line, at any level. A line says which tool, who called, how long it took,
// how much it answered and whether it failed.
func TestWarehouseReadsAreLoggedWithoutTheirWords(t *testing.T) {
	logs := captureLogs(t)
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	mux := NewMux(config.Config{BaseURL: "https://pdw.example.test", SecretToken: muxAPITestSecret, MaxRows: 100, MaxFieldChars: 1000}, authSvc, echoingRunner{})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	bearer := oauthAccessToken(t, srv)

	for _, surface := range []string{"api", "mcp"} {
		for _, c := range readCalls(surface) {
			t.Run(surface+"/"+c.name, func(t *testing.T) {
				before := len(logs.String())
				var told string
				if surface == "mcp" {
					var failed bool
					told, failed = toolResultText(t, mcpRPC(t, srv, bearer, "tools/call", map[string]any{"name": c.tool, "arguments": c.args}))
					if failed != c.failed {
						t.Fatalf("isError = %v: %s", failed, told)
					}
				} else {
					body, _ := json.Marshal(c.args)
					var code int
					if code, told = callAPI(t, mux, http.MethodPost, "/api/tools/"+c.tool, string(body)); code != http.StatusOK {
						t.Fatalf("%d %s", code, told)
					}
				}
				if !strings.Contains(told, c.answers) {
					t.Fatalf("the caller was told %s, want %q in it", told, c.answers)
				}
				logged := logs.String()[before:]
				for _, words := range []string{answeredSentence, askedSentence} {
					if strings.Contains(logged, words) {
						t.Errorf("a log line carries %q:\n%s", words, logged)
					}
				}
				line := resultLine(t, logged, c.tool)
				duration, _ := line["duration"].(float64)
				size, _ := line["size_bytes"].(float64)
				if line["is_error"] != c.failed || duration <= 0 || size <= 0 || line["client"] == nil || line["client"] == "" {
					t.Errorf("the line does not say how it went: %v", line)
				}
			})
		}
	}
}

// A field the tool does not have is named to the caller only.
func TestARefusedArgumentIsNamedToTheCallerOnly(t *testing.T) {
	logs := captureLogs(t)
	mux := NewMux(config.Config{BaseURL: "https://pdw.example.test", SecretToken: muxAPITestSecret}, pdwauth.NewService([]byte(muxAPITestSecret), time.Now), echoingRunner{})
	code, body := callAPI(t, mux, http.MethodPost, "/api/tools/sql", `{"`+askedSentence+`":1}`)
	if code != http.StatusBadRequest || !strings.Contains(body, askedSentence) {
		t.Fatalf("%d %s", code, body)
	}
	if strings.Contains(logs.String(), askedSentence) {
		t.Errorf("a log line carries the request:\n%s", logs.String())
	}
	if line := resultLine(t, logs.String(), "sql"); line["is_error"] != true || line["error_class"] != "invalid_input" {
		t.Errorf("line = %v", line)
	}
}

func TestNoToolOfTheAppLogsItsOutput(t *testing.T) {
	seen := map[string]bool{}
	for _, tl := range everyTool(pdwauth.NewService([]byte(muxAPITestSecret), time.Now)) {
		seen[tl.Name()] = true
		policy, ok := tl.(interface{ LogOutput() bool })
		if !ok || policy.LogOutput() {
			t.Errorf("%s logs its output", tl.Name())
		}
	}
	for _, name := range []string{"sql", "query", "search", "context", "run", cliAuthorizeToolName} {
		if !seen[name] {
			t.Errorf("%s was not checked", name)
		}
	}
}

type timingList []query.SearchTiming

func (l *timingList) Record(timing query.SearchTiming) { *l = append(*l, timing) }

func TestSearchTimingsAreRecordedBesideTheShorterLogLines(t *testing.T) {
	logs := captureLogs(t)
	var timings timingList
	registry, _ := buildRegistry(echoingRunner{}, query.Options{TimingRecorder: &timings}, nil, slog.Default())
	for _, asked := range []string{askedSentence, askedSentence + " " + refusedMarker} {
		input, _ := json.Marshal(map[string]any{"query": asked, "mode": "keyword"})
		if _, _, err := registry.ByName("search").Invoke(context.Background(), input); err != nil {
			t.Fatal(err)
		}
	}
	if len(timings) != 2 || timings[0].Status != "ok" || timings[0].Rows != 1 || timings[1].Status != "error" || timings[1].ErrorSQLState != "42601" {
		t.Fatalf("timings = %+v", timings)
	}
	if out := logs.String(); !strings.Contains(out, `"msg":"search completed"`) || !strings.Contains(out, `"error_class":"sqlstate_42601"`) || strings.Contains(out, askedSentence) {
		t.Errorf("logs:\n%s", out)
	}
}
