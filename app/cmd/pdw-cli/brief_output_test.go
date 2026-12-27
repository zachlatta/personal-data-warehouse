package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const briefSearchBody = `{"data":{"query":"sample poster","mode":"hybrid","priority_scope":"all","selected_priorities":[],"returned_priority_counts":{"direct":1},"total_rows":1,"rows":[{"source":"slack","priority":"direct","occurred_at":"2026-01-02T17:55:00Z","who":"pat","title":"","text":"DM with pat pat: Hi Zach. This is an invented message about a sample poster, written only for this test. It has to run well past the length of one brief line, so it repeats itself: an invented message about a sample poster, written only for this test. The last words appear only in the full layout: purple lighthouse.","ref":"slack_message:zrl|T0266FRGM|D0EXAMPLE01|1700000000.000100"}]}}`

func TestSearchDefaultsToOneLinePerHit(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, briefSearchBody) })
	out, errOut, code := runCLI(t, srv.URL, "", "search", "sample", "poster")
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	var input struct {
		MaxResults int `json:"max_results"`
	}
	_ = json.Unmarshal(srv.lastBody, &input)
	if input.MaxResults != 10 {
		t.Fatalf("default max_results = %d, want 10", input.MaxResults)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	var hit, ref string
	for i, line := range lines {
		if strings.HasPrefix(line, "1. ") {
			hit, ref = line, lines[i+1]
		}
	}
	if !strings.HasPrefix(hit, "1. slack · direct · 2026-01-02 17:55 · pat — DM with pat pat: Hi Zach.") {
		t.Fatalf("brief line = %q", hit)
	}
	if len(hit) > 260 {
		t.Fatalf("brief line is %d chars; the preview must be bounded: %q", len(hit), hit)
	}
	if strings.TrimSpace(ref) != "ref: slack_message:zrl|T0266FRGM|D0EXAMPLE01|1700000000.000100" {
		t.Fatalf("ref line = %q", ref)
	}
	if strings.Contains(out, "purple lighthouse") {
		t.Fatal("the default output printed the long preview")
	}
}

func TestSearchFullFlagPrintsTheLongPreview(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, briefSearchBody) })
	out, _, code := runCLI(t, srv.URL, "", "search", "--full", "sample", "poster")
	if code != 0 || !strings.Contains(out, "purple lighthouse") {
		t.Fatalf("--full should print the long preview: %s", out)
	}
}

func TestSearchRejectsUnknownFlagsAnywhereAndAcceptsLimit(t *testing.T) {
	t.Parallel()
	hit := false
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) { hit = true; _, _ = io.WriteString(w, briefSearchBody) })
	_, errOut, code := runCLI(t, srv.URL, "", "search", "Acme", "--limitt", "15")
	if code != 2 || hit || !strings.Contains(errOut, "unknown flag --limitt") {
		t.Fatalf("a trailing unknown flag must be refused, not searched for: code=%d hit=%v stderr=%s", code, hit, errOut)
	}
	_, errOut, code = runCLI(t, srv.URL, "", "search", "Acme", "--limit", "15")
	if code != 0 {
		t.Fatalf("--limit should alias -n: %s", errOut)
	}
	var input struct {
		Query      string `json:"query"`
		MaxResults int    `json:"max_results"`
	}
	_ = json.Unmarshal(srv.lastBody, &input)
	if input.Query != "Acme" || input.MaxResults != 15 {
		t.Fatalf("input = %#v", input)
	}
}

func TestContextCommandNamesColumnsAndPrintsOneLinePerEvent(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"ref":"slack_message:zrl|T|C|1.0","before":2,"after":3,"total_rows":2,"rows":[{"adapter":"slack_message","event_id":"zrl|T|C|1.0","priority":"direct","occurred_at":"2026-01-02T15:38:00Z","actor":"sam","title":"","snippet":"is the blue sample ready?"},{"adapter":"slack_message","event_id":"zrl|T|C|2.0","priority":"direct","occurred_at":"2026-01-02T15:41:00Z","actor":"lee","title":"","snippet":"yes, the blue sample is ready"}]}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "context", "slack_message:zrl|T|C|1.0", "--before", "2", "-a", "3")
	if code != 0 || errOut != "" {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	// One path on both surfaces: the CLI calls the same context tool MCP
	// agents call, rather than composing timeline.context() SQL itself.
	if srv.lastPath != "/api/tools/context" {
		t.Fatalf("context should run through the context tool, got %s", srv.lastPath)
	}
	var input struct {
		Ref    string `json:"ref"`
		Before int    `json:"before"`
		After  int    `json:"after"`
	}
	_ = json.Unmarshal(srv.lastBody, &input)
	if input.Ref != "slack_message:zrl|T|C|1.0" || input.Before != 2 || input.After != 3 {
		t.Fatalf("input = %#v", input)
	}
	want := "Context: slack_message:zrl|T|C|1.0 (2 before, 3 after) — 2 events\n2026-01-02 15:38 · direct · sam — is the blue sample ready?\n2026-01-02 15:41 · direct · lee — yes, the blue sample is ready\n"
	if out != want {
		t.Fatalf("out = %q\nwant %q", out, want)
	}
	if _, errOut, code := runCLI(t, srv.URL, "", "context"); code != 2 || !strings.Contains(errOut, "exactly one ref") {
		t.Fatalf("missing ref: code=%d stderr=%s", code, errOut)
	}
	if _, errOut, code := runCLI(t, srv.URL, "", "context", "x'; DROP"); code != 2 || !strings.Contains(errOut, "ref must be") {
		t.Fatalf("quote in ref: code=%d stderr=%s", code, errOut)
	}
}

func TestSQLHintOnlyForCSVAndAfterRows(t *testing.T) {
	t.Parallel()
	body := `{"data":{"sql":"SELECT 1","format":"%s","rows":%s,"total_rows":1,"hint":"(hint: add a priority predicate)"}}`
	var srv *stubServer
	srv = newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(string(srv.lastBody), `"json"`) {
			_, _ = io.WriteString(w, strings.NewReplacer("%s", "json").Replace(`{"data":{"sql":"SELECT 1","format":"json","rows":[{"n":1}],"total_rows":1,"hint":"(hint: add a priority predicate)"}}`))
			return
		}
		_, _ = io.WriteString(w, strings.Replace(strings.Replace(body, "%s", "csv", 1), "%s", `"n\n1"`, 1))
	})
	out, errOut, code := runCLI(t, srv.URL, "", "sql", "--output", "json", "-q", "why", "SELECT 1")
	if code != 0 || errOut != "" {
		t.Fatalf("json output must carry no stderr hint (2>&1 | json.load broke in a real session): code=%d stderr=%q", code, errOut)
	}
	if !strings.HasPrefix(out, "[") {
		t.Fatalf("json stdout = %q", out)
	}
	out, errOut, code = runCLI(t, srv.URL, "", "sql", "--output", "text", "-q", "why", "SELECT 1")
	if code != 0 || out != "n\n1\n" || !strings.Contains(errOut, "priority predicate") {
		t.Fatalf("csv (text alias) should print rows then the hint on stderr: code=%d out=%q stderr=%q", code, out, errOut)
	}
}

// Rows for a statement the server corrected are never printed without saying
// so: on stderr before the rows (a caller piping to head sees it) and after
// them (tail), and the rows themselves stay clean on stdout.
func TestSQLSaysWhatTheServerCorrected(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"sql":"SELECT ts FROM base_slack.messages","corrections":["ts -> message_datetime (base_slack.messages)"],"corrected_sql":"SELECT message_datetime FROM base_slack.messages","format":"csv","rows":"message_datetime\n2026-01-01","total_rows":1}}`)
	})
	out, errOut, code := runCLI(t, srv.URL, "", "sql", "-q", "why", "SELECT ts FROM base_slack.messages")
	if code != 0 || out != "message_datetime\n2026-01-01\n" {
		t.Fatalf("code=%d stdout=%q", code, out)
	}
	if strings.Count(errOut, "pdw sql: NOTE: ") != 2 || strings.Count(errOut, "ts -> message_datetime (base_slack.messages)") != 2 {
		t.Fatalf("stderr = %q", errOut)
	}
	if !strings.Contains(errOut, "The rows answer this SQL:\nSELECT message_datetime FROM base_slack.messages\n") {
		t.Fatalf("the guide says to check the SQL the note prints: %q", errOut)
	}
	if strings.Contains(errOut, "ERROR") {
		t.Fatalf("a statement that ran must not read as an error: %q", errOut)
	}
}

// A CLI newer than its server still runs SQL: the server refuses the field it
// does not know, and the statement goes again without it, once.
func TestSQLRunsAgainstAServerWithoutCorrections(t *testing.T) {
	t.Parallel()
	var bodies []string
	refuse := `unknown field "allow_corrections" for tool sql; valid fields are question, sql, format`
	var srv *stubServer
	handler := func(w http.ResponseWriter, _ *http.Request) {
		bodies = append(bodies, string(srv.lastBody))
		if strings.Contains(string(srv.lastBody), "allow_corrections") {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": "invalid_input", "message": refuse}})
			return
		}
		_, _ = io.WriteString(w, `{"data":{"sql":"SELECT 1","format":"csv","rows":"n\n1","total_rows":1}}`)
	}
	srv = newStubServer(t, handler)
	out, errOut, code := runCLI(t, srv.URL, "", "sql", "-q", "why", "SELECT 1")
	if code != 0 || out != "n\n1\n" || errOut != "" {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, out, errOut)
	}
	if len(bodies) != 2 || strings.Contains(bodies[1], "allow_corrections") {
		t.Fatalf("requests = %q", bodies)
	}

	// Any other refusal is reported, not retried.
	bodies, refuse = nil, `unknown field "format" for tool sql`
	if _, errOut, code := runCLI(t, srv.URL, "", "sql", "-q", "why", "SELECT 1"); code == 0 || len(bodies) != 1 || !strings.Contains(errOut, refuse) {
		t.Fatalf("code=%d requests=%d stderr=%q", code, len(bodies), errOut)
	}
}

// Corrections are asked for only when they can be shown: a JSON reader gets
// rows alone, and `2>/dev/null` hides the note.
func TestSQLAsksForCorrectionsOnlyWhenItCanShowThem(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"sql":"SELECT 1","format":"csv","rows":"n\n1","total_rows":1}}`)
	})
	asked := func() bool {
		var input struct {
			AllowCorrections bool `json:"allow_corrections"`
		}
		if err := json.Unmarshal(srv.lastBody, &input); err != nil {
			t.Fatal(err)
		}
		return input.AllowCorrections
	}
	runCLI(t, srv.URL, "", "sql", "-q", "why", "SELECT 1")
	if !asked() {
		t.Fatal("csv output must allow corrections")
	}
	for _, format := range []string{"json", "nd-json"} {
		runCLI(t, srv.URL, "", "sql", "--output", format, "-q", "why", "SELECT 1")
		if asked() {
			t.Fatalf("%s output cannot carry the note", format)
		}
	}
	null, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = null.Close() }()
	file, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	if !writesToNull(null) || writesToNull(io.Discard) || writesToNull(file) {
		t.Fatal("writesToNull must recognize /dev/null and nothing else")
	}
}

const drillSearchBody = `{"data":{"query":"example","mode":"hybrid","priority_scope":"all","selected_priorities":[],"returned_priority_counts":{"self":1},"total_rows":1,"guidance":"For an email, chat/channel, or agent-turn hit, read the conversation around it with timeline.context(ref, 5, 5) — a Gmail hit returns its thread. For a hit's whole authoritative row run its drill_sql verbatim.","rows":[{"source":"gmail","priority":"self","occurred_at":"2026-01-02T03:04:00Z","who":"zach@hackclub.com","title":"Re: Example project","text":"Hi Alex","ref":"gmail_email:zach@hackclub.com|1111aaaa2222bbbb","drill_sql":"SELECT * FROM base_gmail.messages WHERE account = 'zach@hackclub.com' AND message_id = '1111aaaa2222bbbb'"}]}}`

// A hit's whole record used to be a hand-built second query against a
// relation the agent had to guess (base_gmail.messages.id, timeline.events.ref,
// agent_sessions.turns: 50+ error sessions in the 30 days to 2026-10-13). The
// CLI prints the server's ready statement under the ref, in both layouts, and
// speaks its own command for the conversation instead of the SQL function.
func TestSearchPrintsEachHitsDrillStatementAndTheCLIContextCommand(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, drillSearchBody) })
	for _, args := range [][]string{{"search", "example"}, {"search", "--full", "example"}} {
		out, errOut, code := runCLI(t, srv.URL, "", args...)
		if code != 0 {
			t.Fatalf("code=%d stderr=%q", code, errOut)
		}
		want := `   sql: pdw sql "SELECT * FROM base_gmail.messages WHERE account = 'zach@hackclub.com' AND message_id = '1111aaaa2222bbbb'"`
		if !strings.Contains(out, want+"\n") {
			t.Fatalf("%v: missing drill line %q in:\n%s", args, want, out)
		}
		if strings.Contains(out, "timeline.context(ref, 5, 5)") || !strings.Contains(out, "pdw context '<ref>'") {
			t.Fatalf("%v: the CLI guidance must name pdw context, not the SQL function:\n%s", args, out)
		}
	}
}
