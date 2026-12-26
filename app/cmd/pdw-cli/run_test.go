package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/cliclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
	pdwserver "github.com/zachlatta/personal-data-warehouse/app/internal/server"
)

const cliTestToken = "test-secret-token-at-least-32-chars-x"

type stubServer struct {
	*httptest.Server
	lastAuth        string
	lastPath        string
	lastMethod      string
	lastBody        []byte
	lastContentType string
}

func newStubServer(t *testing.T, handler func(http.ResponseWriter, *http.Request)) *stubServer {
	t.Helper()
	s := &stubServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.lastAuth = r.Header.Get("Authorization")
		s.lastPath = r.URL.Path
		s.lastMethod = r.Method
		s.lastContentType = r.Header.Get("Content-Type")
		s.lastBody, _ = io.ReadAll(r.Body)
		handler(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

type cliIntegrationRunner struct{}

func (cliIntegrationRunner) Query(_ context.Context, sql string, _ int) (query.RawResult, error) {
	if sql != "SELECT 1 AS n" {
		return query.RawResult{}, fmt.Errorf("unexpected SQL: %s", sql)
	}
	return query.RawResult{
		Columns: []string{"n"},
		Rows: []map[string]any{
			{"n": int64(1)},
			{"n": int64(2)},
		},
	}, nil
}

func runCLI(t *testing.T, baseURL string, stdin string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	env := map[string]string{
		"PDW_API_URL":      baseURL,
		"PDW_SECRET_TOKEN": cliTestToken,
		"PDW_CLIENT_NAME":  "pdw-cli-test",
	}
	code = run(args, strings.NewReader(stdin), &outBuf, &errBuf, func(k string) string { return env[k] })
	return outBuf.String(), errBuf.String(), code
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newTransportClient(t *testing.T, transport http.RoundTripper) *cliclient.Client {
	t.Helper()
	client, err := cliclient.New("http://example.test", "pdw-cli-test", cliTestToken)
	if err != nil {
		t.Fatalf("new CLI client: %v", err)
	}
	client.SetHTTPClient(&http.Client{Transport: transport})
	return client
}

func successfulSQLResponse(req *http.Request) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`{"data":{"rows":"n\n1"}}`)),
		Request:    req,
	}
}

func TestSQLCommandDefaultDeadlineOutlivesServerStatementBudget(t *testing.T) {
	t.Parallel()
	// The client deadline must sit ABOVE the server's 60s statement timeout
	// (config.QueryTimeout) so a slow query surfaces the server's SQL error —
	// which carries a rewrite hint — instead of a client-side abort that
	// leaves the statement burning server-side.
	var remaining time.Duration
	client := newTransportClient(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		deadline, ok := req.Context().Deadline()
		if !ok {
			t.Fatal("default SQL request context has no deadline")
		}
		remaining = time.Until(deadline)
		return successfulSQLResponse(req), nil
	}))

	var stdout, stderr bytes.Buffer
	code := runSQL(client, []string{"SELECT 1"}, strings.NewReader(""), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, stderr.String())
	}
	if remaining <= 60*time.Second || remaining > defaultSQLTimeout {
		t.Fatalf("SQL deadline remaining = %s, want above the server's 60s budget (approximately %s)", remaining, defaultSQLTimeout)
	}
}

func TestSQLCommandNoTimeoutLeavesRequestWithoutDeadline(t *testing.T) {
	t.Parallel()
	client := newTransportClient(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if deadline, ok := req.Context().Deadline(); ok {
			t.Fatalf("--no-timeout request has deadline %s", deadline)
		}
		return successfulSQLResponse(req), nil
	}))

	var stdout, stderr bytes.Buffer
	code := runSQL(client, []string{"--no-timeout", "SELECT 1"}, strings.NewReader(""), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, stderr.String())
	}
}

func TestSQLCommandTimeoutErrorPointsToNoTimeoutFlag(t *testing.T) {
	t.Parallel()
	client := newTransportClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	}))

	var stdout, stderr bytes.Buffer
	code := runSQL(client, []string{"SELECT 1"}, strings.NewReader(""), &stdout, &stderr)
	if code == 0 {
		t.Fatal("expected timeout to return a non-zero exit code")
	}
	if !strings.Contains(stderr.String(), "no response after 1m15s") || !strings.Contains(stderr.String(), "--no-timeout") {
		t.Fatalf("timeout error is not actionable: %s", stderr.String())
	}
}

func TestSQLCommandDefaultOutputsNoteAndCSV(t *testing.T) {
	t.Parallel()
	authSvc := pdwauth.NewService([]byte(cliTestToken), func() time.Time { return time.Unix(0, 0) })
	handler := pdwserver.NewMux(config.Config{
		Addr:          ":0",
		BaseURL:       "http://example.test",
		SecretToken:   cliTestToken,
		MaxRows:       10,
		MaxFieldChars: 10,
	}, authSvc, cliIntegrationRunner{})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	out, errOut, code := runCLI(t, srv.URL, "", "sql", "-q", "How many rows do we get?", "SELECT 1 AS n")
	if code != 0 {
		t.Fatalf("expected zero exit, got %d (stderr=%s)", code, errOut)
	}
	wantOut := "n\n1\n2\n"
	if out != wantOut {
		t.Fatalf("sql CLI output = %q, want %q (no note line: it cost a line on every call)", out, wantOut)
	}
	if strings.Contains(out, `"rows"`) || strings.Contains(out, `"total_rows"`) {
		t.Fatalf("sql CLI should print row output, not response metadata:\n%s", out)
	}
}

func TestSQLCommandExplicitJSONOmitsDefaultNote(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"question":"What is one?","sql":"SELECT 1 AS n","format":"json","rows":[{"n":1}],"total_rows":1}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "sql", "--output", "json", "-q", "What is one?", "SELECT 1 AS n")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	if srv.lastPath != "/api/tools/sql" || srv.lastMethod != http.MethodPost {
		t.Fatalf("server got %s %s", srv.lastMethod, srv.lastPath)
	}
	var input map[string]string
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("request body is not JSON: %v\n%s", err, srv.lastBody)
	}
	if input["sql"] != "SELECT 1 AS n" || input["format"] != "json" || input["question"] != "What is one?" {
		t.Fatalf("request input = %#v", input)
	}
	if !strings.Contains(out, "[\n  {\n    \"n\": 1\n  }\n]") {
		t.Fatalf("json rows were not pretty-printed:\n%s", out)
	}
}

func TestSQLCommandNDJSONFlagMapsToToolFormat(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"sql":"SELECT 1 AS n","format":"ndjson","rows":"{\"n\":1}\n{\"n\":2}","total_rows":2}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "sql", "--output", "nd-json", "-q", "Which rows come back?", "SELECT 1 AS n")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	var input map[string]string
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("request body is not JSON: %v\n%s", err, srv.lastBody)
	}
	if input["format"] != "ndjson" {
		t.Fatalf("format = %q, want ndjson", input["format"])
	}
	if out != "{\"n\":1}\n{\"n\":2}\n" {
		t.Fatalf("nd-json output = %q", out)
	}
}

func TestSQLCommandRejectsInvalidOutputFormat(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "sql", "--output", "table", "SELECT 1")
	if code == 0 {
		t.Fatalf("expected non-zero exit")
	}
	if !strings.Contains(errOut, "invalid --output") {
		t.Fatalf("stderr missing invalid output message: %s", errOut)
	}
}

func TestSQLCommandReturnsDomainErrorsOnStderr(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"question":"Delete everything?","sql":"DELETE FROM gmail.messages","format":"csv","error":"query tool is read-only"}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "sql", "-q", "Delete everything?", "DELETE FROM gmail.messages")
	if code == 0 {
		t.Fatalf("expected non-zero exit")
	}
	if out != "" {
		t.Fatalf("stdout = %q, want empty", out)
	}
	if !strings.Contains(errOut, "query tool is read-only") {
		t.Fatalf("stderr missing domain error: %s", errOut)
	}
}

// TestSQLCommandSQLOnlyPositionalSucceeds covers the headline ergonomics fix:
// `pdw sql "SELECT 1"` with no question runs, and the server still receives a
// populated intent field (the defaultSQLQuestion marker) so intent logging is
// preserved even when -q is omitted.
func TestSQLCommandSQLOnlyPositionalSucceeds(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"rows":"n\n1"}}`)
	})
	_, errOut, code := runCLI(t, srv.URL, "", "sql", "SELECT 1 AS n")
	if code != 0 {
		t.Fatalf("expected zero exit for SQL-only positional, got %d (stderr=%s)", code, errOut)
	}
	var input map[string]any
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v\n%s", err, srv.lastBody)
	}
	if input["sql"] != "SELECT 1 AS n" {
		t.Fatalf("sql = %q", input["sql"])
	}
	question, _ := input["question"].(string)
	if strings.TrimSpace(question) == "" {
		t.Fatalf("question must stay populated for server intent logging, got %q", input["question"])
	}
	if input["question"] != defaultSQLQuestion {
		t.Fatalf("omitted question should fall back to the default marker, got %q", input["question"])
	}
}

// TestSQLCommandQuestionFlagReachesServer verifies both -q and --question send
// the caller's intent through to the server unchanged.
func TestSQLCommandQuestionFlagReachesServer(t *testing.T) {
	t.Parallel()
	for _, flagName := range []string{"-q", "--question"} {
		srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"data":{"rows":"n\n1"}}`)
		})
		_, errOut, code := runCLI(t, srv.URL, "", "sql", flagName, "How many?", "SELECT 1 AS n")
		if code != 0 {
			t.Fatalf("%s exit = %d, stderr=%s", flagName, code, errOut)
		}
		var input map[string]any
		if err := json.Unmarshal(srv.lastBody, &input); err != nil {
			t.Fatalf("%s body not JSON: %v\n%s", flagName, err, srv.lastBody)
		}
		if input["question"] != "How many?" || input["sql"] != "SELECT 1 AS n" {
			t.Fatalf("%s input = %#v", flagName, input)
		}
	}
}

// TestSQLCommandTooManyArgsErrorIsOneLineWithExample covers the old
// two-positional footgun: passing question + SQL positionally now fails with a
// single actionable line that points at -q, never the full usage blob.
func TestSQLCommandAcceptsTheOldPositionalQuestionWithAWarning(t *testing.T) {
	t.Parallel()
	// `pdw sql "<question>" "<sql>"` was the command's shape until 2026-09
	// and agents still type it (14 dead calls in one fortnight). It runs, and
	// the one-line stderr note names -q.
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"sql":"SELECT 1","format":"csv","rows":"n\n1","total_rows":1}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "sql", "What is one?", "SELECT 1")
	if code != 0 {
		t.Fatalf("old positional form should be accepted, exit %d: %s", code, errOut)
	}
	var input map[string]any
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatal(err)
	}
	if input["question"] != "What is one?" || input["sql"] != "SELECT 1" {
		t.Fatalf("request input = %#v", input)
	}
	if out != "n\n1\n" {
		t.Fatalf("stdout = %q", out)
	}
	assertSQLErrorErgonomic(t, errOut)
	if !strings.Contains(errOut, "-q") || !strings.Contains(errOut, sqlExample) {
		t.Fatalf("the note should point at -q with an example: %s", errOut)
	}
}

func TestSQLCommandTooManyArgsErrorIsOneLineWithExample(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "sql", "SELECT 1", "SELECT 2")
	if code == 0 {
		t.Fatalf("expected non-zero exit for two SQL positional args")
	}
	assertSQLErrorErgonomic(t, errOut)
	if !strings.Contains(errOut, "-q") {
		t.Fatalf("too-many-args error should point at -q: %s", errOut)
	}
	if !strings.Contains(errOut, sqlExample) {
		t.Fatalf("error should embed a copy-pasteable example: %s", errOut)
	}
}

// TestSQLCommandNoSQLErrorIsOneLineWithExample covers an empty invocation (no
// positional, empty stdin): one actionable line with a copy-pasteable example.
func TestSQLCommandNoSQLErrorIsOneLineWithExample(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "sql")
	if code == 0 {
		t.Fatalf("expected non-zero exit when no SQL is provided")
	}
	assertSQLErrorErgonomic(t, errOut)
	if !strings.Contains(errOut, sqlExample) || !strings.Contains(errOut, sqlStdinExample) {
		t.Fatalf("no-SQL error should embed copy-pasteable examples: %s", errOut)
	}
}

// TestSQLCommandFileAndPositionalConflict covers passing SQL both via --file
// and as a positional: a single actionable line, not the usage blob.
func TestSQLCommandFileAndPositionalConflict(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "q.sql")
	if err := os.WriteFile(path, []byte("SELECT 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "sql", "--file", path, "SELECT 2")
	if code == 0 {
		t.Fatalf("expected non-zero exit when SQL comes from both --file and a positional")
	}
	assertSQLErrorErgonomic(t, errOut)
	if !strings.Contains(errOut, "--file") {
		t.Fatalf("conflict error should mention --file: %s", errOut)
	}
}

// assertSQLErrorErgonomic enforces the contract that sql errors are a single
// actionable line and never dump the full usage blob.
func assertSQLErrorErgonomic(t *testing.T, errOut string) {
	t.Helper()
	if strings.Contains(errOut, "USAGE") || strings.Contains(errOut, "COMMANDS") || strings.Contains(errOut, "EXAMPLES") {
		t.Fatalf("sql error must not dump the full usage blob:\n%s", errOut)
	}
	if lines := strings.Count(strings.TrimRight(errOut, "\n"), "\n"); lines != 0 {
		t.Fatalf("sql error should be a single line, got %d newlines:\n%s", lines, errOut)
	}
}

func TestHelpExitsZero(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("server should not be called")
	})
	out, _, code := runCLI(t, srv.URL, "", "help")
	if code != 0 {
		t.Fatalf("exit code = %d", code)
	}
	for _, want := range []string{"list", "describe", "call", "--no-timeout", "PDW_API_URL", "PDW_SECRET_TOKEN"} {
		if !strings.Contains(out, want) {
			t.Fatalf("help missing %q in output:\n%s", want, out)
		}
	}
}

func TestSchemaCommandRunsSchemaOverview(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"results":[{"sql":"SCHEMA","csv":"# default.gmail.messages\nsubject\nhello\n"}]}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "schema")
	if code != 0 {
		t.Fatalf("expected zero exit, got %d (stderr=%s)", code, errOut)
	}
	if srv.lastPath != "/api/tools/schema_overview" || srv.lastMethod != http.MethodPost {
		t.Fatalf("expected POST /api/tools/schema_overview, got %s %s", srv.lastMethod, srv.lastPath)
	}
	if !strings.Contains(out, "default.gmail.messages") || !strings.Contains(out, "subject") {
		t.Fatalf("schema CSV not printed:\n%s", out)
	}
	// Schema is step 2; the search-first nudge lands on stderr, where the
	// sessions that open with `pdw schema` will read it, and never on stdout.
	if !strings.Contains(errOut, "pdw search") || strings.Contains(out, "pdw search") {
		t.Fatalf("search-first nudge missing from stderr or leaked to stdout:\nstdout=%s\nstderr=%s", out, errOut)
	}
}

func TestSchemaCommandRejectsArguments(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("server should not be called")
	})
	if _, errOut, code := runCLI(t, srv.URL, "", "schema", "marts", "base"); code != 2 || !strings.Contains(errOut, "at most one") {
		t.Fatalf("two filters: code=%d stderr=%s", code, errOut)
	}
	if _, errOut, code := runCLI(t, srv.URL, "", "schema", "marts; drop"); code != 2 || !strings.Contains(errOut, "schema name or prefix") {
		t.Fatalf("malformed filter: code=%d stderr=%s", code, errOut)
	}
}

func TestSchemaCommandForwardsAFilterAndSkipsTheNudge(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"results":[{"csv":"# marts_finance (1 relation)\n  marts_finance.net_worth\n"}]}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "schema", "marts_finance")
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	var input map[string]string
	_ = json.Unmarshal(srv.lastBody, &input)
	if input["schema"] != "marts_finance" || !strings.Contains(out, "marts_finance.net_worth") {
		t.Fatalf("input=%#v out=%q", input, out)
	}
}

func TestSchemaWithoutConfigReportsMissingCredentials(t *testing.T) {
	t.Parallel()
	// Bare `pdw` prints the guide without configuration (readme_test.go);
	// a command that needs the server must still say what is missing.
	var outBuf, errBuf bytes.Buffer
	code := run([]string{"schema"}, strings.NewReader(""), &outBuf, &errBuf, func(string) string { return "" })
	if code == 0 {
		t.Fatalf("expected non-zero exit when unconfigured")
	}
	if !strings.Contains(errBuf.String(), "PDW_API_URL") && !strings.Contains(errBuf.String(), "PDW_SECRET_TOKEN") {
		t.Fatalf("stderr should hint at missing credentials: %s", errBuf.String())
	}
}

func TestMissingEnvErrors(t *testing.T) {
	t.Parallel()
	var outBuf, errBuf bytes.Buffer
	code := run([]string{"list"}, strings.NewReader(""), &outBuf, &errBuf, func(string) string { return "" })
	if code == 0 {
		t.Fatalf("expected non-zero exit")
	}
	if !strings.Contains(errBuf.String(), "PDW_API_URL") && !strings.Contains(errBuf.String(), "PDW_SECRET_TOKEN") {
		t.Fatalf("stderr missing env hint: %s", errBuf.String())
	}
}

func TestListRendersToolTable(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":[
			{"name":"query","title":"Query","description":"run read-only SQL against the warehouse","input_schema":{"type":"object"}},
			{"name":"schema_overview","title":"Schema Overview","description":"sample every table","input_schema":{"type":"object"}}
		]}`)
	})
	out, _, code := runCLI(t, srv.URL, "", "list")
	if code != 0 {
		t.Fatalf("exit code = %d, stdout=%s", code, out)
	}
	if !strings.Contains(out, "query") || !strings.Contains(out, "schema_overview") {
		t.Fatalf("listing missing tool names:\n%s", out)
	}
	if !strings.Contains(out, "run read-only SQL") {
		t.Fatalf("listing missing description:\n%s", out)
	}
	if srv.lastPath != "/api/tools" || srv.lastMethod != http.MethodGet {
		t.Fatalf("server got %s %s", srv.lastMethod, srv.lastPath)
	}
	wantAuth := "Bearer pdw-cli-test:" + cliTestToken
	if srv.lastAuth != wantAuth {
		t.Fatalf("auth = %q want %q", srv.lastAuth, wantAuth)
	}
}

func TestListJSONFlagEmitsRawArray(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":[{"name":"query","title":"","description":"","input_schema":{"type":"object"}}]}`)
	})
	out, _, code := runCLI(t, srv.URL, "", "list", "--json")
	if code != 0 {
		t.Fatalf("exit code = %d, stdout=%s", code, out)
	}
	var arr []map[string]any
	if err := json.Unmarshal([]byte(out), &arr); err != nil {
		t.Fatalf("not JSON array: %v\n%s", err, out)
	}
	if len(arr) != 1 || arr[0]["name"] != "query" {
		t.Fatalf("unexpected json: %#v", arr)
	}
}

func TestDescribePrintsSchema(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":[
			{"name":"query","title":"Query","description":"run SQL","input_schema":{"type":"object","properties":{"sql":{"type":"string"}}}},
			{"name":"schema_overview","title":"Schema","description":"overview","input_schema":{"type":"object"}}
		]}`)
	})
	out, _, code := runCLI(t, srv.URL, "", "describe", "schema_overview")
	if code != 0 {
		t.Fatalf("exit code = %d", code)
	}
	for _, want := range []string{"schema_overview", "Schema", "overview", "object"} {
		if !strings.Contains(out, want) {
			t.Fatalf("describe output missing %q:\n%s", want, out)
		}
	}
}

func TestDescribeQueryRedirectsToTheOnlyCLI_SQLPath(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":[]}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "describe", "query")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	for _, want := range []string{"MCP-only", "pdw sql"} {
		if !strings.Contains(out, want) {
			t.Fatalf("redirect missing %q: %s", want, out)
		}
	}
}

func TestDescribeUnknownToolExitsNonZero(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":[{"name":"query","title":"","description":"","input_schema":{}}]}`)
	})
	_, errOut, code := runCLI(t, srv.URL, "", "describe", "missing")
	if code == 0 {
		t.Fatalf("expected non-zero exit")
	}
	if !strings.Contains(errOut, "missing") {
		t.Fatalf("stderr missing tool name: %s", errOut)
	}
}

func TestCallPassesDataFlagAsBody(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"data":{"echo":%s}}`, `"hi"`)
	})
	out, _, code := runCLI(t, srv.URL, "", "call", "get_rows", "--data", `{"sql":"SELECT 1"}`)
	if code != 0 {
		t.Fatalf("exit code = %d, out=%s", code, out)
	}
	if srv.lastPath != "/api/tools/get_rows" || srv.lastMethod != http.MethodPost {
		t.Fatalf("server got %s %s", srv.lastMethod, srv.lastPath)
	}
	if string(srv.lastBody) != `{"sql":"SELECT 1"}` {
		t.Fatalf("body = %q", srv.lastBody)
	}
	if srv.lastContentType != "application/json" {
		t.Fatalf("content-type = %q", srv.lastContentType)
	}
	if !strings.Contains(out, `"echo": "hi"`) {
		t.Fatalf("output not pretty-printed JSON:\n%s", out)
	}
}

func TestCallReadsStdinWhenNoDataFlag(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
	})
	out, _, code := runCLI(t, srv.URL, `  {"x":1}  `, "call", "get_rows")
	if code != 0 {
		t.Fatalf("exit code = %d, out=%s", code, out)
	}
	if string(srv.lastBody) != `{"x":1}` {
		t.Fatalf("body = %q", srv.lastBody)
	}
}

func TestCallRejectsInvalidJSONInput(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("server should not be hit")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "call", "get_rows", "--data", `{nope`)
	if code == 0 {
		t.Fatalf("expected non-zero exit")
	}
	if !strings.Contains(errOut, "invalid") {
		t.Fatalf("stderr missing reason: %s", errOut)
	}
}

func TestCallRequiresToolName(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {})
	_, errOut, code := runCLI(t, srv.URL, "", "call")
	if code == 0 {
		t.Fatalf("expected non-zero exit")
	}
	if !strings.Contains(errOut, "tool name") {
		t.Fatalf("stderr missing reason: %s", errOut)
	}
}

func TestCallServerErrorReturnsNonZeroAndStructuredMessage(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, `{"error":{"code":"tool_error","message":"postgres unreachable"}}`)
	})
	_, errOut, code := runCLI(t, srv.URL, "", "call", "get_rows", "--data", `{}`)
	if code == 0 {
		t.Fatalf("expected non-zero exit")
	}
	if !strings.Contains(errOut, "tool_error") || !strings.Contains(errOut, "postgres unreachable") {
		t.Fatalf("stderr missing message: %s", errOut)
	}
}

func TestCallTopLevelSoftErrorReturnsNonZero(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		// The HTTP tool surface deliberately returns domain errors as 200 so it
		// matches MCP. The CLI must still provide truthful process semantics.
		_, _ = io.WriteString(w, `{"data":{"query":"kernel magazine","mode":"hybrid","total_rows":0,"error":"ERROR: canceling statement due to statement timeout (SQLSTATE 57014)"}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "call", "get_rows", "--data", `{"query_id":"q"}`)
	if code == 0 {
		t.Fatalf("soft tool error must fail; stdout=%s", out)
	}
	if out != "" {
		t.Fatalf("error-shaped data must not be printed as successful JSON: %s", out)
	}
	if !strings.Contains(errOut, "statement timeout") {
		t.Fatalf("stderr missing domain error: %s", errOut)
	}
}

func TestCallRedirectsSQLToolsToSQLCommand(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"sql", "query"} {
		srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
			t.Fatalf("server should not be hit for call %s", name)
		})
		_, errOut, code := runCLI(t, srv.URL, "", "call", name, "--data", `{"sql":"SELECT 1"}`)
		if code == 0 {
			t.Fatalf("call %s should be rejected, not run", name)
		}
		if !strings.Contains(errOut, "pdw sql") {
			t.Fatalf("call %s should redirect to the sql command, got: %s", name, errOut)
		}
	}
}

func TestCallRedirectsSearchToSearchCommand(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit through the legacy call syntax")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "call", "search", "--data", `{"query":"offer letter"}`)
	if code == 0 {
		t.Fatal("legacy call search syntax should redirect")
	}
	for _, want := range []string{"pdw search", "--source", "--mode exact"} {
		if !strings.Contains(errOut, want) {
			t.Fatalf("search redirect missing %q:\n%s", want, errOut)
		}
	}
}

func TestSearchCommandBuildsToolInputWithoutJSONQuoting(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"query":"budget approval","mode":"hybrid","total_rows":1,"rows":[{"source":"slack","occurred_at":"2026-08-20T12:00:00Z","who":"sender","title":"Budget","text":"The budget was approved.","ref":"slack_message:abc"}]}}`)
	})
	// Flags may appear after the query, matching common shell/agent usage.
	out, errOut, code := runCLI(t, srv.URL, "", "search", "budget", "approval", "--mode", "hybrid", "--max-results", "7", "--source", "slack,gmail", "--since", "2026-08-01")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	if srv.lastPath != "/api/tools/search" || srv.lastMethod != http.MethodPost {
		t.Fatalf("server got %s %s", srv.lastMethod, srv.lastPath)
	}
	var input struct {
		Query      string   `json:"query"`
		Mode       string   `json:"mode"`
		MaxResults int      `json:"max_results"`
		Sources    []string `json:"sources"`
		Since      string   `json:"since"`
	}
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v\n%s", err, srv.lastBody)
	}
	if input.Query != "budget approval" || input.Mode != "hybrid" || input.MaxResults != 7 || input.Since != "2026-08-01" {
		t.Fatalf("input = %#v", input)
	}
	if fmt.Sprint(input.Sources) != "[slack gmail]" {
		t.Fatalf("sources = %#v", input.Sources)
	}
	for _, want := range []string{"1 result", "slack", "sender", "The budget was approved.", "slack_message:abc"} {
		if !strings.Contains(out, want) {
			t.Fatalf("text output missing %q:\n%s", want, out)
		}
	}
}

func TestSearchCommandJSONOutputIsClean(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"query":"admin/api-keys","mode":"exact","total_rows":0,"guidance":"Try widening the scope."}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "search", "--output", "json", "--mode", "exact", "admin/api-keys")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("output is not clean JSON: %v\n%s", err, out)
	}
	if got["query"] != "admin/api-keys" || got["mode"] != "exact" {
		t.Fatalf("output = %#v", got)
	}
}

func TestSearchCommandReturnsNonZeroOnToolError(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"query":"kernel magazine","mode":"hybrid","total_rows":0,"error":"ERROR: canceling statement due to statement timeout (SQLSTATE 57014)"}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "search", "kernel", "magazine")
	if code == 0 {
		t.Fatalf("search error must fail; stdout=%s", out)
	}
	if !strings.Contains(errOut, "statement timeout") {
		t.Fatalf("stderr missing search error: %s", errOut)
	}
}

func TestSearchCommandRejectsMissingQuery(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "search", "--mode", "hybrid")
	if code == 0 || !strings.Contains(errOut, "query") {
		t.Fatalf("code=%d stderr=%s", code, errOut)
	}
}

// The CLI and MCP surfaces must return the identical catalog, so columns calls
// the describe_table tool instead of hand-rolling an information_schema query.
func TestColumnsCommandCallsDescribeTableTool(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"results":[{"csv":"# gmail.messages (~1,234,567 rows, estimated)\n\naccount (text),is_deleted (bigint)\n"}]}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "columns", "gmail.messages")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	if srv.lastPath != "/api/tools/describe_table" || srv.lastMethod != http.MethodPost {
		t.Fatalf("server got %s %s", srv.lastMethod, srv.lastPath)
	}
	var input map[string]string
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v\n%s", err, srv.lastBody)
	}
	if input["relation"] != "gmail.messages" {
		t.Fatalf("relation = %q", input["relation"])
	}
	if !strings.Contains(out, "# gmail.messages") || !strings.Contains(out, "is_deleted (bigint)") {
		t.Fatalf("columns output:\n%s", out)
	}
}

// A bare table name is resolved server-side, so the CLI must forward it rather
// than insisting on a schema prefix the caller may not know yet.
func TestColumnsCommandForwardsBareTableName(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"results":[{"csv":"# gmail.messages\n"}]}}`)
	})
	_, errOut, code := runCLI(t, srv.URL, "", "columns", "messages")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	var input map[string]string
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v\n%s", err, srv.lastBody)
	}
	if input["relation"] != "messages" {
		t.Fatalf("relation = %q", input["relation"])
	}
}

func TestColumnsCommandSurfacesServerRelationError(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"results":[{"error":"no relation named message. Closest matches: gmail.messages."}]}}`)
	})
	_, errOut, code := runCLI(t, srv.URL, "", "columns", "message")
	if code == 0 {
		t.Fatalf("expected non-zero exit when the relation does not exist")
	}
	if !strings.Contains(errOut, "gmail.messages") {
		t.Fatalf("stderr should carry the server's candidate list: %s", errOut)
	}
}

func TestColumnsCommandRejectsBadIdentifier(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "columns", "gmail; DROP TABLE x")
	if code == 0 {
		t.Fatalf("expected non-zero exit for an injection-y table name")
	}
	if !strings.Contains(errOut, "identifier") {
		t.Fatalf("stderr = %s", errOut)
	}
}

func TestSQLCommandReadsSQLFromStdin(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"rows":"n\n1"}}`)
	})
	_, errOut, code := runCLI(t, srv.URL, "SELECT 1 AS n", "sql", "-q", "What is one?")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	var input map[string]any
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v\n%s", err, srv.lastBody)
	}
	if input["sql"] != "SELECT 1 AS n" || input["question"] != "What is one?" {
		t.Fatalf("input = %#v", input)
	}
}

// TestSQLCommandReadsMultiLineSQLFromStdin confirms piped multi-line SQL works
// without -q, exercising the stdin path agents use to dodge shell quoting.
func TestSQLCommandReadsMultiLineSQLFromStdin(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"rows":"n\n1"}}`)
	})
	multiLine := "SELECT 1 AS n\nFROM (VALUES (1)) AS t(x)\n"
	_, errOut, code := runCLI(t, srv.URL, multiLine, "sql")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	var input map[string]any
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v\n%s", err, srv.lastBody)
	}
	if input["sql"] != strings.TrimSpace(multiLine) {
		t.Fatalf("sql = %q", input["sql"])
	}
}

func TestSQLCommandReadsSQLFromFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "q.sql")
	if err := os.WriteFile(path, []byte("SELECT 1 AS n\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"rows":"n\n1"}}`)
	})
	_, errOut, code := runCLI(t, srv.URL, "", "sql", "--file", path, "-q", "What is one?")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	var input map[string]any
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v\n%s", err, srv.lastBody)
	}
	if input["sql"] != "SELECT 1 AS n" {
		t.Fatalf("sql = %q", input["sql"])
	}
}

func TestHelpFlagsExitZero(t *testing.T) {
	t.Parallel()
	for _, arg := range []string{"--help", "-h"} {
		var outBuf, errBuf bytes.Buffer
		code := run([]string{arg}, strings.NewReader(""), &outBuf, &errBuf, func(string) string { return "" })
		if code != 0 {
			t.Fatalf("%s exit = %d (stderr=%s)", arg, code, errBuf.String())
		}
		if !strings.Contains(outBuf.String(), "USAGE") {
			t.Fatalf("%s did not print usage to stdout:\n%s", arg, outBuf.String())
		}
	}
}

func TestCallHelpFlagExitsZero(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit")
	})
	out, _, code := runCLI(t, srv.URL, "", "call", "--help")
	if code != 0 {
		t.Fatalf("call --help exit = %d", code)
	}
	if !strings.Contains(out, "USAGE") {
		t.Fatalf("call --help did not print usage:\n%s", out)
	}
}

func TestSubcommandHelpFlagsDoNotRequireConfig(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"list", "--help"},
		{"describe", "--help"},
		{"call", "--help"},
		{"search", "--help"},
		{"sql", "--help"},
		{"columns", "--help"},
		{"schema", "--help"},
	} {
		var outBuf, errBuf bytes.Buffer
		code := run(args, strings.NewReader(""), &outBuf, &errBuf, func(string) string { return "" })
		if code != 0 {
			t.Fatalf("%v exit = %d (stderr=%s)", args, code, errBuf.String())
		}
		if !strings.Contains(outBuf.String(), "USAGE") {
			t.Fatalf("%v did not print usage to stdout:\n%s", args, outBuf.String())
		}
	}
}

func TestCallUnknownToolSuggestsClosest(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/tools" {
			_, _ = io.WriteString(w, `{"data":[{"name":"get_rows","title":"","description":"","input_schema":{}},{"name":"schema_overview","title":"","description":"","input_schema":{}}]}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error":{"code":"tool_not_found","message":"no tool named get_row"}}`)
	})
	_, errOut, code := runCLI(t, srv.URL, "", "call", "get_row", "--data", `{}`)
	if code == 0 {
		t.Fatalf("expected non-zero exit")
	}
	if !strings.Contains(errOut, "did you mean") || !strings.Contains(errOut, "get_rows") {
		t.Fatalf("stderr should suggest the closest tool: %s", errOut)
	}
}

func TestCallAcceptsDataAliasFlags(t *testing.T) {
	t.Parallel()
	for _, flagName := range []string{"--args", "--input", "--json"} {
		srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
		})
		_, errOut, code := runCLI(t, srv.URL, "", "call", "get_rows", flagName, `{"x":1}`)
		if code != 0 {
			t.Fatalf("%s exit = %d, stderr=%s", flagName, code, errOut)
		}
		if string(srv.lastBody) != `{"x":1}` {
			t.Fatalf("%s body = %q", flagName, srv.lastBody)
		}
	}
}

func TestCallKeyValueArgsGivesHelpfulError(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "call", "get_rows", "question=hi", "sql=SELECT 1")
	if code == 0 {
		t.Fatalf("expected non-zero exit for key=value args")
	}
	if !strings.Contains(errOut, "--data") {
		t.Fatalf("stderr should steer to --data/JSON: %s", errOut)
	}
}

func TestFlagsOverrideEnv(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":[]}`)
	})
	var outBuf, errBuf bytes.Buffer
	code := run(
		[]string{"--base-url", srv.URL, "--token", cliTestToken, "--client", "override", "list"},
		strings.NewReader(""), &outBuf, &errBuf, func(string) string { return "" },
	)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errBuf.String())
	}
	if srv.lastAuth != "Bearer override:"+cliTestToken {
		t.Fatalf("auth = %q", srv.lastAuth)
	}
}

func TestSearchCommandSendsPriorityTiers(t *testing.T) {
	t.Parallel()
	// --priority has to work in both positions (before and after the query),
	// like every other value flag this command accepts, and it has to arrive
	// as the plural JSON key the tool actually declares.
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"query":"budget","mode":"hybrid","total_rows":1,"rows":[{"source":"gmail","priority":"direct","occurred_at":"2026-08-20T12:00:00Z","who":"sender","title":"Budget","text":"approved","ref":"gmail_email:abc"}]}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "search", "budget", "--priority", "self,direct")
	if code != 0 {
		t.Fatalf("exit code = %d, stderr=%s", code, errOut)
	}
	var input struct {
		Query      string   `json:"query"`
		Priorities []string `json:"priorities"`
	}
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v\n%s", err, srv.lastBody)
	}
	if input.Query != "budget" {
		t.Fatalf("query = %q", input.Query)
	}
	if fmt.Sprint(input.Priorities) != "[self direct]" {
		t.Fatalf("priorities = %#v", input.Priorities)
	}
	// The tier is printed with the hit: a filtered search that does not show
	// what it filtered to cannot be checked by the person reading it.
	if !strings.Contains(out, "direct") {
		t.Fatalf("text output must show the hit's priority tier:\n%s", out)
	}
}

func TestSearchCommandPrintsTheEffectiveScopeAndReturnedMix(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"query":"budget","mode":"hybrid","priority_scope":"selected","selected_priorities":["self","direct"],"returned_priority_counts":{"self":1,"direct":2},"hint_codes":[],"suggested_priorities":[],"total_rows":3,"rows":[]}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "search", "budget", "--priority", "self,direct")
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q stdout=%q", code, errOut, out)
	}
	if !strings.Contains(out, "Scope: self, direct") {
		t.Fatalf("selected scope is not visible:\n%s", out)
	}
	if !strings.Contains(out, "Returned priorities: self=1, direct=2") {
		t.Fatalf("returned mix is not visible:\n%s", out)
	}

	srvAll := newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"query":"budget","mode":"hybrid","priority_scope":"all","selected_priorities":[],"returned_priority_counts":{},"hint_codes":[],"suggested_priorities":[],"total_rows":0,"rows":[]}}`)
	})
	out, errOut, code = runCLI(t, srvAll.URL, "", "search", "budget")
	if code != 0 || errOut != "" || !strings.Contains(out, "Scope: all tiers") {
		t.Fatalf("all-tier scope is not visible: code=%d stderr=%q stdout=%q", code, errOut, out)
	}
	// A miss is not told to narrow further.
	if strings.Contains(out, "Next search:") {
		t.Fatalf("an empty unscoped search must not carry the scope nudge:\n%s", out)
	}
	// An unscoped result with hits names the flag the next search most likely wants.
	srvHits := newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"query":"budget","mode":"hybrid","priority_scope":"all","selected_priorities":[],"returned_priority_counts":{"self":2},"hint_codes":[],"suggested_priorities":[],"total_rows":2,"rows":[]}}`)
	})
	out, _, _ = runCLI(t, srvHits.URL, "", "search", "budget")
	if !strings.Contains(out, "--priority self,direct,cc") || !strings.Contains(out, "--priority self,background") {
		t.Fatalf("unscoped search does not name the attention and agent-work scopes:\n%s", out)
	}
	// The attention hint already names the scope; the Scope line does not repeat it.
	srvNoisy := newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"query":"budget","mode":"hybrid","priority_scope":"all","selected_priorities":[],"returned_priority_counts":{"noise":6},"hint":"re-issue with priorities","hint_codes":["consider_attention_scope"],"suggested_priorities":["self","direct","cc"],"total_rows":6,"rows":[]}}`)
	})
	out, _, _ = runCLI(t, srvNoisy.URL, "", "search", "budget")
	if strings.Contains(out, "Next search:") {
		t.Fatalf("the scope nudge must not repeat the attention hint:\n%s", out)
	}
	out, _, _ = runCLI(t, srv.URL, "", "search", "budget", "--priority", "self,direct")
	if strings.Contains(out, "Next search:") {
		t.Fatalf("a scoped search must not carry the unscoped nudge:\n%s", out)
	}
}

func TestCLISearchGuidanceDropsTheServersUnscopedSentence(t *testing.T) {
	t.Parallel()
	// The CLI's Scope line already names the --priority flags, so the server's
	// MCP-spelled sentence is cut. Pinned to the server's text so a rewording
	// there cannot silently leave both in the CLI output.
	got := cliSearchGuidance("Read the hit. " + query.SearchUnscopedGuidance)
	if got != "Read the hit." {
		t.Fatalf("server's unscoped sentence was not dropped: %q", got)
	}
}

func TestCallRedirectsContextToContextCommand(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) {
		t.Fatal("server should not be hit through call context")
	})
	_, errOut, code := runCLI(t, srv.URL, "", "call", "context", "--data", `{"ref":"gmail_email:a|b"}`)
	if code != 2 || !strings.Contains(errOut, "pdw context") {
		t.Fatalf("call context must redirect to pdw context: code=%d %s", code, errOut)
	}
}

// TestSQLCommandAcceptsFlagsAfterTheSQL pins the habit that produced the most
// common pdw sql failure of 2026-09-19..10-03: `pdw sql -q '…' "SELECT …"
// --output json` answered "too many arguments" in 42 agent sessions, because
// Go's flag package stops at the first positional. Flags may go anywhere.
func TestSQLCommandAcceptsFlagsAfterTheSQL(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"rows":[{"n":1}]}}`)
	})
	_, errOut, code := runCLI(t, srv.URL, "", "sql", "-q", "How many?", "SELECT 1 AS n", "--output", "json")
	if code != 0 {
		t.Fatalf("exit = %d, stderr=%s", code, errOut)
	}
	var input map[string]string
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v\n%s", err, srv.lastBody)
	}
	if input["sql"] != "SELECT 1 AS n" || input["question"] != "How many?" || input["format"] != "json" {
		t.Fatalf("input = %#v", input)
	}
}

// A statement that opens with a SQL comment is still the statement, not a flag.
func TestSQLCommandTreatsALeadingSQLCommentAsTheStatement(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"rows":"n\n1"}}`)
	})
	stmt := "-- count one\nSELECT 1 AS n"
	_, errOut, code := runCLI(t, srv.URL, "", "sql", "-q", "why", stmt)
	if code != 0 {
		t.Fatalf("exit = %d, stderr=%s", code, errOut)
	}
	var input map[string]any
	if err := json.Unmarshal(srv.lastBody, &input); err != nil {
		t.Fatalf("body not JSON: %v", err)
	}
	if input["sql"] != stmt {
		t.Fatalf("sql = %q", input["sql"])
	}
}

func TestCommandRedirectJSONFieldsMatchToolSchemas(t *testing.T) {
	t.Parallel()
	authSvc := pdwauth.NewService([]byte(cliTestToken), time.Now)
	cfg := config.Config{BaseURL: "http://example.test", SecretToken: cliTestToken, ObjectStoreBackend: "google_drive", ObjectStoreGoogleDriveFolderID: "test-folder", ObjectStoreGoogleDriveDisableAuth: true}
	srv := httptest.NewServer(pdwserver.NewMux(cfg, authSvc, cliIntegrationRunner{}, mutations.NewService(nil, mutations.Config{})))
	defer srv.Close()
	out, diagnostics, code := runCLI(t, srv.URL, "", "list", "--json")
	if code != 0 {
		t.Fatalf("list: %s", diagnostics)
	}
	var tools []cliclient.ToolInfo
	if err := json.Unmarshal([]byte(out), &tools); err != nil {
		t.Fatal(err)
	}
	schemas := map[string]map[string]json.RawMessage{}
	for _, tool := range tools {
		var schema struct {
			Properties map[string]json.RawMessage `json:"properties"`
		}
		if err := json.Unmarshal(tool.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		schemas[tool.Name] = schema.Properties
	}
	examples := regexp.MustCompile("pdw call ([a-z_]+) --data '([^']+)'")
	checked := 0
	for command, redirect := range commandRedirects {
		for _, match := range examples.FindAllStringSubmatch(redirect, -1) {
			var input map[string]json.RawMessage
			if err := json.Unmarshal([]byte(match[2]), &input); err != nil {
				continue
			}
			checked++
			properties, ok := schemas[match[1]]
			if !ok {
				t.Errorf("%s: tool %s absent", command, match[1])
				continue
			}
			for field := range input {
				if _, ok := properties[field]; !ok {
					t.Errorf("%s teaches unknown %s field %s", command, match[1], field)
				}
			}
		}
	}
	if checked == 0 {
		t.Fatal("no redirect JSON examples checked")
	}
}

func TestDescribeExplainsBuiltInOutput(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"data":[{"name":"propose_mutation_help","input_schema":{}},{"name":"remote__list","input_schema":{}}]}`)
	})
	for _, name := range []string{"propose_mutation_help", "remote__list"} {
		out, diagnostics, code := runCLI(t, srv.URL, "", "describe", name)
		has := strings.Contains(out, "Output: a plain JSON object (no MCP content array); --output text prints it")
		if code != 0 || has != (name == "propose_mutation_help") {
			t.Fatalf("%s code=%d out=%s stderr=%s", name, code, out, diagnostics)
		}
	}
}

func TestListFiltersByConnectionOrPrefix(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"data":[
			{"name":"acme_crm__list_orgs","title":"List Orgs","description":"List organizations"},
			{"name":"acme_crm__get_org","title":"Get Org","description":"Fetch one organization"},
			{"name":"skills__skill_read","title":"Read Skill","description":"Read a skill"}
		]}`)
	})
	for _, filter := range []string{"acme_crm", "acme_crm__", "acme_crm__*"} {
		out, diagnostics, code := runCLI(t, srv.URL, "", "list", filter)
		if code != 0 {
			t.Fatalf("list %q failed: code=%d stderr=%s", filter, code, diagnostics)
		}
		if !strings.Contains(out, "acme_crm__list_orgs") || !strings.Contains(out, "acme_crm__get_org") {
			t.Fatalf("list %q missing acme_crm tools:\n%s", filter, out)
		}
		if strings.Contains(out, "skills__skill_read") {
			t.Fatalf("list %q included unrelated tool:\n%s", filter, out)
		}
	}
}

func TestDescribeConnectionPrintsToolsAndArgSummary(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"data":[
			{"name":"acme_crm__list_orgs","title":"List Orgs","description":"List organizations","input_schema":{"type":"object","properties":{"limit":{"type":"integer"},"query":{"type":"string"}},"required":["query"]}},
			{"name":"acme_crm__get_org","title":"Get Org","description":"Fetch one organization","input_schema":{"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}},
			{"name":"skills__skill_read","title":"Read Skill","description":"Read a skill","input_schema":{}}
		]}`)
	})
	for _, arg := range []string{"acme_crm", "acme_crm__*"} {
		out, diagnostics, code := runCLI(t, srv.URL, "", "describe", arg)
		if code != 0 {
			t.Fatalf("describe %q failed: code=%d stderr=%s", arg, code, diagnostics)
		}
		if !strings.Contains(out, "acme_crm__list_orgs") || !strings.Contains(out, "query") || !strings.Contains(out, "limit") {
			t.Fatalf("describe %q missing tool or args:\n%s", arg, out)
		}
		if !strings.Contains(out, "acme_crm__get_org") || !strings.Contains(out, "id") {
			t.Fatalf("describe %q missing second tool:\n%s", arg, out)
		}
		if strings.Contains(out, "skills__skill_read") {
			t.Fatalf("describe %q included unrelated connection:\n%s", arg, out)
		}
	}
	out, diagnostics, code := runCLI(t, srv.URL, "", "describe", "connections")
	if code != 0 || !strings.Contains(out, "pdw list") {
		t.Fatalf("describe connections code=%d out=%q stderr=%q", code, out, diagnostics)
	}
}

func TestToolsNamesConnectionCommands(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":[{"name":"acme_bot__get_thread","title":"","description":"","input_schema":{}},`+
			`{"name":"search","title":"","description":"","input_schema":{}}]}`)
	})
	for _, tc := range []struct{ args, list, describe string }{
		{"acme_bot", "`pdw list acme_bot`", "`pdw describe acme_bot__<tool>`"},
		{"acme_bot__*", "`pdw list acme_bot__*`", "`pdw describe acme_bot__<tool>`"},
		{"acme_bot__get_thread", "`pdw list acme_bot__get_thread`", "`pdw describe acme_bot__<tool>`"},
		{"acme_bot --json", "`pdw list --json acme_bot`", "`pdw describe acme_bot__<tool>`"},
		// Neither names a connection.
		{"acme*", "`pdw list acme*`", "`pdw describe <connection>__<tool>`"},
		{"search", "`pdw list search`", "`pdw describe <connection>__<tool>`"},
	} {
		out, diagnostics, code := runCLI(t, srv.URL, "", append([]string{"tools"}, strings.Fields(tc.args)...)...)
		if code != 0 || out == "" {
			t.Fatalf("tools %s code=%d stdout=%q stderr=%q", tc.args, code, out, diagnostics)
		}
		if !strings.Contains(diagnostics, tc.list) || !strings.Contains(diagnostics, tc.describe) {
			t.Fatalf("tools %s stderr = %q, want %s and %s", tc.args, diagnostics, tc.list, tc.describe)
		}
	}
}

func TestAConnectionWithoutToolsIsNamedEverywhere(t *testing.T) {
	t.Parallel()
	const why = "the acme_docs connection exists but has no tools (connection_failed)"
	srv := newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"data":[{"name":"skills__skill_read","title":"Read","description":"Read one skill.","input_schema":{}}],"connections_without_tools":[{"name":"acme_docs","status":"connection_failed","message":"`+why+`"}]}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error":{"code":"tool_not_found","message":"no tool named acme_docs__read"}}`)
	})
	for _, args := range [][]string{{"list"}, {"list", "acme_docs"}, {"list", "acme_docs__*"}} {
		out, _, code := runCLI(t, srv.URL, "", args...)
		if code != 0 || !strings.Contains(out, why) {
			t.Errorf("%v: exit %d: %s", args, code, out)
		}
	}
	if out, _, _ := runCLI(t, srv.URL, "", "list", "skills"); strings.Contains(out, "acme_docs") {
		t.Errorf("a listing of another connection names it: %s", out)
	}
	out, errOut, code := runCLI(t, srv.URL, "", "list", "--json", "acme_docs")
	if code != 0 || strings.Contains(out, "acme_docs") || !strings.Contains(errOut, why) {
		t.Errorf("--json keeps stdout a list of tools: exit %d, stdout %s, stderr %s", code, out, errOut)
	}
	for _, args := range [][]string{{"describe", "acme_docs"}, {"describe", "acme_docs__read"}, {"call", "acme_docs__read", "--data", "{}"}} {
		_, errOut, code := runCLI(t, srv.URL, "", args...)
		if code == 0 || !strings.Contains(errOut, why) || strings.Contains(errOut, "there is no acme_docs connection") {
			t.Errorf("%v: exit %d: %s", args, code, errOut)
		}
	}
}
