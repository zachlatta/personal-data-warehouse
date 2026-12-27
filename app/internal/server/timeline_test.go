package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// fakeTimelineRunner satisfies both query.Runner and timelineQuerier. QueryArgs
// dispatches on a substring of the SQL so handler tests can canned-respond per
// endpoint without depending on exact whitespace.
type fakeTimelineRunner struct {
	fakeRunner
	mu         sync.Mutex
	argResults map[string]query.RawResult
	argErrs    map[string]error
	calls      []fakeArgsCall
}

type fakeArgsCall struct {
	SQL  string
	Args []any
}

func (f *fakeTimelineRunner) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeTimelineRunner) call(i int) fakeArgsCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[i]
}

func (f *fakeTimelineRunner) QueryArgs(_ context.Context, sql string, args []any, maxRows int) (query.RawResult, error) {
	f.mu.Lock()
	f.calls = append(f.calls, fakeArgsCall{SQL: sql, Args: args})
	f.mu.Unlock()
	for fragment, err := range f.argErrs {
		if strings.Contains(sql, fragment) {
			return query.RawResult{}, err
		}
	}
	for fragment, result := range f.argResults {
		if strings.Contains(sql, fragment) {
			if maxRows > 0 && len(result.Rows) > maxRows {
				result.Rows = result.Rows[:maxRows]
			}
			return result, nil
		}
	}
	return query.RawResult{}, nil
}

func timelineEventRow(eventID string, seq int64, ts string) map[string]any {
	return map[string]any{
		"adapter": "gmail_email", "event_id": eventID, "source": "gmail", "kind": "email",
		"priority":    "direct",
		"occurred_at": ts, "end_ts": "1970-01-01T00:00:00Z", "actor": "alice@example.test",
		"title": "Hello", "snippet": "hi there", "context": "z@x.test",
		"source_table": "gmail_messages",
		"source_pk":    `{"account": "z@x.test", "message_id": "m1"}`,
		"metadata":     `{"thread_id": "th1"}`,
		"seq":          seq,
	}
}

const timelineTestMediaBase = "http://media.example.test"

func newTimelineTestServer(t *testing.T, runner *fakeTimelineRunner) *httptest.Server {
	t.Helper()
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), func() time.Time { return time.Unix(0, 0) })
	cfg := config.Config{
		Addr:                    ":0",
		BaseURL:                 "http://example.test",
		SecretToken:             muxAPITestSecret,
		TimelineMediaBaseURL:    timelineTestMediaBase,
		TimelineMediaSigningKey: "media-signing-key-at-least-32-chars-long",
		ObjectStoreURLTTL:       time.Hour,
	}
	mux := NewMux(cfg, authSvc, runner)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func timelineGET(t *testing.T, srv *httptest.Server, path string, authed bool) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if authed {
		req.Header.Set("Authorization", "Bearer test-client:"+muxAPITestSecret)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, body
}

func TestTimelineAPIRequiresBearer(t *testing.T) {
	t.Parallel()
	srv := newTimelineTestServer(t, &fakeTimelineRunner{})
	for _, path := range []string{
		"/api/timeline",
		"/api/timeline/sources",
		"/api/timeline/item?adapter=a&event_id=b",
		"/api/timeline/item/children?adapter=a&event_id=b&child=c",
	} {
		resp, _ := timelineGET(t, srv, path, false)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s without bearer: got %d, want 401", path, resp.StatusCode)
		}
	}
}

// The browser UI is the SPA shell: served without auth (it is inert until a
// token is pasted), and it reads the same /api/timeline endpoints the phone does.
func TestTimelinePageIsServedWithoutAuth(t *testing.T) {
	t.Parallel()
	srv := newTimelineTestServer(t, &fakeTimelineRunner{})
	resp, body := timelineGET(t, srv, "/timeline", false)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	if !strings.Contains(resp.Header.Get("Content-Type"), "text/html") {
		t.Fatalf("timeline page content type = %q", resp.Header.Get("Content-Type"))
	}
	if !strings.Contains(string(body), `<div id="app"`) || !strings.Contains(string(body), "/app/app-") {
		t.Fatalf("timeline page is not the SPA shell: %q", body[:min(len(body), 200)])
	}
	_, inspector := timelineGET(t, srv, "/app/inspector.js", false)
	for _, needle := range []string{"timeline.children(", "timeline.context(", "load more"} {
		if !strings.Contains(string(inspector), needle) {
			t.Fatalf("event inspector is missing %q", needle)
		}
	}
	_, api := timelineGET(t, srv, "/app/api.js", false)
	for _, needle := range []string{`"/api/timeline"`, `"/api/timeline/item/children"`, `"/api/timeline/item/context"`, `"/api/mutations/requests"`, `"/api/tools/search"`} {
		if !strings.Contains(string(api), needle) {
			t.Fatalf("the web app must call the same JSON API the phone does; missing %q", needle)
		}
	}
}

func TestTimelineEndpointsAbsentWithoutArgsRunner(t *testing.T) {
	t.Parallel()
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), func() time.Time { return time.Unix(0, 0) })
	cfg := config.Config{Addr: ":0", BaseURL: "http://example.test", SecretToken: muxAPITestSecret}
	mux := NewMux(cfg, authSvc, fakeRunner{})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	resp, _ := timelineGET(t, srv, "/api/timeline", false)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("timeline API should be unregistered for a runner without QueryArgs; got %d", resp.StatusCode)
	}
}

func TestTimelineListReturnsItemsAndCursor(t *testing.T) {
	t.Parallel()
	rows := make([]map[string]any, 0, 2)
	rows = append(rows, timelineEventRow("e1", 20, "2026-06-01T12:00:00Z"))
	rows = append(rows, timelineEventRow("e2", 10, "2026-06-01T11:00:00Z"))
	runner := &fakeTimelineRunner{argResults: map[string]query.RawResult{
		"FROM " + warehouse.SQLRelation("timeline_events"): {Columns: []string{"adapter"}, Rows: rows},
	}}
	srv := newTimelineTestServer(t, runner)

	resp, body := timelineGET(t, srv, "/api/timeline?limit=2&sources=gmail,slack", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d: %s", resp.StatusCode, body)
	}
	var payload struct {
		Items      []map[string]any `json:"items"`
		NextCursor string           `json:"next_cursor"`
		HasMore    bool             `json:"has_more"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Items) != 2 || !payload.HasMore {
		t.Fatalf("items=%d has_more=%v", len(payload.Items), payload.HasMore)
	}
	if payload.NextCursor != "2026-06-01T11:00:00Z|10" {
		t.Fatalf("next_cursor = %q", payload.NextCursor)
	}
	pk, ok := payload.Items[0]["source_pk"].(map[string]any)
	if !ok || pk["message_id"] != "m1" {
		t.Fatalf("source_pk not decoded as JSON: %#v", payload.Items[0]["source_pk"])
	}
	// The filters must ride as bind args, not spliced SQL.
	call := runner.call(0)
	if call.Args[0] != "gmail,slack" {
		t.Fatalf("sources arg = %#v", call.Args[0])
	}
	if fmt.Sprint(call.Args[3]) != "infinity" {
		t.Fatalf("first page cursor ts = %#v", call.Args[3])
	}
}

func TestTimelineListPassesPriorityFilter(t *testing.T) {
	t.Parallel()
	runner := &fakeTimelineRunner{}
	srv := newTimelineTestServer(t, runner)
	resp, _ := timelineGET(t, srv, "/api/timeline?priorities=self,direct", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d", resp.StatusCode)
	}
	if runner.call(0).Args[2] != "self,direct" {
		t.Fatalf("priorities arg = %#v", runner.call(0).Args[2])
	}
	// Bare digits are no longer valid priority labels; the enum labels are lowercase.
	resp, _ = timelineGET(t, srv, "/api/timeline?priorities=1,2", true)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("numeric priorities filter: got %d, want 400", resp.StatusCode)
	}
	resp, _ = timelineGET(t, srv, "/api/timeline?priorities=self%3BDROP", true)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad priorities filter: got %d, want 400", resp.StatusCode)
	}
}

func TestTimelineListSecondPageUsesCursor(t *testing.T) {
	t.Parallel()
	runner := &fakeTimelineRunner{}
	srv := newTimelineTestServer(t, runner)
	resp, _ := timelineGET(t, srv, "/api/timeline?before="+
		"2026-06-01T11%3A00%3A00Z%7C10", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d", resp.StatusCode)
	}
	call := runner.call(0)
	if fmt.Sprint(call.Args[3]) != "2026-06-01T11:00:00Z" || fmt.Sprint(call.Args[4]) != "10" {
		t.Fatalf("cursor args = %#v", call.Args)
	}
}

func TestTimelineListRejectsBadInput(t *testing.T) {
	t.Parallel()
	srv := newTimelineTestServer(t, &fakeTimelineRunner{})
	for _, path := range []string{
		"/api/timeline?before=garbage",
		"/api/timeline?before=2026-06-01T11:00:00Z%7Cnope",
		"/api/timeline?limit=zero",
		"/api/timeline?sources=gmail%27%3BDROP",
		"/api/timeline?jump=not-a-date",
	} {
		resp, _ := timelineGET(t, srv, path, true)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s: got %d, want 400", path, resp.StatusCode)
		}
	}
}

func TestTimelineItemReturnsDetailWithChildrenAndSourceRow(t *testing.T) {
	t.Parallel()
	runner := &fakeTimelineRunner{argResults: map[string]query.RawResult{
		"FROM " + warehouse.SQLRelation("timeline_events"): {Rows: []map[string]any{timelineEventRow("e1", 20, "2026-06-01T12:00:00Z")}},
		"FROM " + warehouse.SQLRelation("gmail_attachments") + " WHERE": {Rows: []map[string]any{
			{"filename": "doc.pdf", "mime_type": "application/pdf", "size": int64(1234)},
		}},
		"row_to_json": {Rows: []map[string]any{
			{"row": `{"account":"z@x.test","message_id":"m1","body_text":"full body"}`},
		}},
	}}
	srv := newTimelineTestServer(t, runner)
	resp, body := timelineGET(t, srv, "/api/timeline/item?adapter=gmail_email&event_id=z%40x.test%7Cm1", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d: %s", resp.StatusCode, body)
	}
	var payload struct {
		Item      map[string]any             `json:"item"`
		SourceRow map[string]any             `json:"source_row"`
		Children  map[string]json.RawMessage `json:"children"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Item["adapter"] != "gmail_email" {
		t.Fatalf("item = %#v", payload.Item)
	}
	if payload.SourceRow["body_text"] != "full body" {
		t.Fatalf("source_row = %#v", payload.SourceRow)
	}
	var attachments []map[string]any
	if err := json.Unmarshal(payload.Children["attachments"], &attachments); err != nil {
		t.Fatal(err)
	}
	if len(attachments) != 1 || attachments[0]["filename"] != "doc.pdf" {
		t.Fatalf("attachments = %#v", attachments)
	}
	// The source-row query must be built from the jsonb primary key with
	// parameter placeholders only.
	found := false
	for i := 0; i < runner.callCount(); i++ {
		call := runner.call(i)
		if strings.Contains(call.SQL, "row_to_json") {
			found = true
			if !strings.Contains(call.SQL, "FROM "+warehouse.SQLRelation("gmail_messages")+" t WHERE \"account\" = $1 AND \"message_id\" = $2") {
				t.Fatalf("source row SQL = %q", call.SQL)
			}
			if call.Args[0] != "z@x.test" || call.Args[1] != "m1" {
				t.Fatalf("source row args = %#v", call.Args)
			}
		}
	}
	if !found {
		t.Fatal("source row query never ran")
	}
}

func TestTimelineWhoopItemReturnsAuthoritativeSourceRow(t *testing.T) {
	t.Parallel()
	item := timelineEventRow("whoop-event", 21, "2026-01-02T03:04:05Z")
	item["adapter"] = "whoop_recovery"
	item["source"] = "whoop"
	item["kind"] = "recovery"
	item["source_table"] = "whoop_recoveries"
	item["source_pk"] = `{"account":"z@x.test","cycle_id":"cycle-1"}`

	runner := &fakeTimelineRunner{argResults: map[string]query.RawResult{
		"FROM " + warehouse.SQLRelation("timeline_events"): {Rows: []map[string]any{item}},
		"row_to_json": {Rows: []map[string]any{
			{"row": `{"cycle_id":"cycle-1","recovery_score":70,"resting_heart_rate":60}`},
		}},
	}}
	srv := newTimelineTestServer(t, runner)
	resp, body := timelineGET(t, srv, "/api/timeline/item?adapter=whoop_recovery&event_id=whoop-event", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d: %s", resp.StatusCode, body)
	}
	var payload struct {
		SourceRow map[string]any             `json:"source_row"`
		Children  map[string]json.RawMessage `json:"children"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.SourceRow["recovery_score"] != float64(70) {
		t.Fatalf("source_row = %#v", payload.SourceRow)
	}
	if len(payload.Children) != 0 {
		t.Fatalf("WHOOP recovery should not have child tables: %#v", payload.Children)
	}

	found := false
	for i := 0; i < runner.callCount(); i++ {
		call := runner.call(i)
		if !strings.Contains(call.SQL, "row_to_json") {
			continue
		}
		found = true
		if !strings.Contains(call.SQL, "FROM "+warehouse.SQLRelation("whoop_recoveries")+" t WHERE \"account\" = $1 AND \"cycle_id\" = $2") {
			t.Fatalf("WHOOP source row SQL = %q", call.SQL)
		}
		if call.Args[0] != "z@x.test" || call.Args[1] != "cycle-1" {
			t.Fatalf("WHOOP source row args = %#v", call.Args)
		}
	}
	if !found {
		t.Fatal("WHOOP source row query never ran")
	}
}

func TestTimelineItemNotFound(t *testing.T) {
	t.Parallel()
	srv := newTimelineTestServer(t, &fakeTimelineRunner{})
	resp, _ := timelineGET(t, srv, "/api/timeline/item?adapter=gmail_email&event_id=missing", true)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("got %d, want 404", resp.StatusCode)
	}
}

// oldRefTimelineRunner has one event, which timeline.context() also knows by
// the id it had before its adapter's event_id changed shape.
type oldRefTimelineRunner struct{ present, old string }

func (r oldRefTimelineRunner) QueryArgs(_ context.Context, sql string, args []any, _ int) (query.RawResult, error) {
	event := query.RawResult{Rows: []map[string]any{timelineEventRow(r.present, 20, "2026-06-01T12:00:00Z")}}
	switch {
	case sql == timelineItemSQL && args[1] == r.present:
		return event, nil
	case sql == timelineContextSQL:
		if ref := args[0]; ref == "gmail_email:"+r.present || ref == "gmail_email:"+r.old {
			return event, nil
		}
		return query.RawResult{}, fmt.Errorf("ERROR: context: no timeline event for ref %v", args[0])
	}
	return query.RawResult{}, nil
}

func TestTimelineItemOpensAnEventByTheIDItHadBefore(t *testing.T) {
	t.Parallel()
	runner := oldRefTimelineRunner{present: "a|1|2026", old: "a|1"}
	svc := newTimelineService(runner, runner, nil, slog.Default())
	for id, want := range map[string]int{"a%7C1%7C2026": http.StatusOK, "a%7C1": http.StatusOK, "a%7C2": http.StatusNotFound} {
		resp := httptest.NewRecorder()
		svc.handleItem(resp, httptest.NewRequest(http.MethodGet, "/api/timeline/item?adapter=gmail_email&event_id="+id, nil))
		if resp.Code != want {
			t.Fatalf("%s got %d, want %d: %s", id, resp.Code, want, resp.Body)
		}
		if want == http.StatusOK && !strings.Contains(resp.Body.String(), `"event_id":"a|1|2026"`) {
			t.Fatalf("%s: %s", id, resp.Body)
		}
	}
}

// statsTimelineRunner answers the sidebar's count statements by what they
// bind, so a test can tell an estimate from an exact count and see exactly
// which values were counted.
type statsTimelineRunner struct {
	mu     sync.Mutex
	stats  []map[string]any
	exact  map[string]int64 // "source=x", "source=x,kind=y", "priority=x"
	calls  []fakeArgsCall
	oldest string
	newest string
	fail   error
	// gate, when set, holds the statistics query until it is closed.
	gate chan struct{}
}

func (f *statsTimelineRunner) QueryArgs(_ context.Context, sql string, args []any, _ int) (query.RawResult, error) {
	f.mu.Lock()
	f.calls = append(f.calls, fakeArgsCall{SQL: sql, Args: args})
	fail := f.fail
	f.mu.Unlock()
	if fail != nil {
		return query.RawResult{}, fail
	}
	switch sql {
	case timelineCountStatsSQL:
		if f.gate != nil {
			<-f.gate
		}
		return query.RawResult{Rows: f.stats}, nil
	case timelineSpanSQL:
		return query.RawResult{Rows: []map[string]any{{"oldest": f.oldest, "newest": f.newest}}}, nil
	case timelineSourceCountSQL:
		return f.count("source=" + fmt.Sprint(args[0])), nil
	case timelineSourceKindCountSQL:
		return f.count("source=" + fmt.Sprint(args[0]) + ",kind=" + fmt.Sprint(args[1])), nil
	case timelinePriorityCountSQL:
		return f.count("priority=" + fmt.Sprint(args[0])), nil
	case timelineSyncStateSQL:
		return query.RawResult{Rows: []map[string]any{{"adapter": "gmail_email"}}}, nil
	}
	return query.RawResult{}, fmt.Errorf("unexpected statement: %s", sql)
}

func (f *statsTimelineRunner) count(key string) query.RawResult {
	return query.RawResult{Rows: []map[string]any{{"count": f.exact[key]}}}
}

func (f *statsTimelineRunner) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

type timelineCountsPayload struct {
	Sources []struct {
		Source    string `json:"source"`
		Count     *int64 `json:"count"`
		Estimated bool   `json:"estimated"`
	} `json:"sources"`
	Kinds []struct {
		Kind      string `json:"kind"`
		Count     *int64 `json:"count"`
		Estimated bool   `json:"estimated"`
	} `json:"kinds"`
	Priorities []struct {
		Priority  string `json:"priority"`
		Count     *int64 `json:"count"`
		Estimated bool   `json:"estimated"`
	} `json:"priorities"`
	Total  int64            `json:"total"`
	Oldest string           `json:"oldest"`
	Newest string           `json:"newest"`
	Sync   []map[string]any `json:"sync"`
}

func TestTimelineSourcesCountWithoutScanningTheTimeline(t *testing.T) {
	t.Parallel()
	// The sidebar's GROUP BY source, kind read the whole 38 GB timeline heap
	// (37 GB per call, 332 GB in 3.5 days on 2026-11-11, the largest reader
	// in the database), flushing the search indexes out of the page cache.
	// A common value's count is now the planner's own statistics; a rare one
	// is counted exactly through an index, and only when its source is small.
	runner := &statsTimelineRunner{
		stats: []map[string]any{
			{"dimension": "total", "name": "", "count": int64(2_000_200)},
			{"dimension": "source", "name": "slack", "count": int64(2_000_000)},
			{"dimension": "kind", "name": "message", "count": int64(1_900_000)},
			{"dimension": "priority", "name": "noise", "count": int64(1_900_000)},
		},
		exact: map[string]int64{
			"source=whoop":                       int64(7),
			"source=whoop,kind=sleep":            int64(3),
			"source=whoop,kind=recovery":         int64(2),
			"source=apple_messages,kind=message": int64(99),
			"priority=self":                      int64(150),
		},
		oldest: "2020-01-01T00:00:00Z",
		newest: "2026-11-11T00:00:00Z",
	}
	svc := newTimelineService(runner, runner, nil, slog.Default())
	fetch := func() timelineCountsPayload {
		recorder := httptest.NewRecorder()
		svc.handleSources(recorder, httptest.NewRequest(http.MethodGet, "/api/timeline/sources", nil))
		if recorder.Code != http.StatusOK {
			t.Fatalf("got %d: %s", recorder.Code, recorder.Body.String())
		}
		var payload timelineCountsPayload
		if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		return payload
	}
	payload := fetch()

	for _, call := range runner.calls {
		if strings.Contains(call.SQL, "GROUP BY") {
			t.Fatalf("a whole-timeline aggregate ran: %s", call.SQL)
		}
	}
	for _, call := range runner.calls {
		if call.SQL == timelineSourceKindCountSQL && call.Args[0] == "slack" {
			t.Fatalf("counted a kind inside a %d-row source row by row: %v", 2_000_000, call.Args)
		}
	}

	source := map[string]struct {
		count     *int64
		estimated bool
	}{}
	for _, row := range payload.Sources {
		source[row.Source] = struct {
			count     *int64
			estimated bool
		}{row.Count, row.Estimated}
	}
	if got := source["slack"]; got.count == nil || *got.count != 2_000_000 || !got.estimated {
		t.Fatalf("slack = %+v, want the 2,000,000 estimate", got)
	}
	if got := source["whoop"]; got.count == nil || *got.count != 7 || got.estimated {
		t.Fatalf("whoop = %+v, want an exact 7", got)
	}
	if _, ok := source["comma"]; !ok {
		t.Fatalf("every catalog source must have a chip, even an empty one: %+v", payload.Sources)
	}

	kind := map[string]*int64{}
	estimatedKind := map[string]bool{}
	for _, row := range payload.Kinds {
		kind[row.Kind] = row.Count
		estimatedKind[row.Kind] = row.Estimated
	}
	if got := kind["message"]; got == nil || *got != 1_900_000 || !estimatedKind["message"] {
		t.Fatalf("message = %v, want the estimate", got)
	}
	if got := kind["sleep"]; got == nil || *got != 3 || estimatedKind["sleep"] {
		t.Fatalf("sleep = %v, want an exact 3", got)
	}
	if got, ok := kind["file_share"]; !ok || got != nil {
		t.Fatalf("file_share (only in the huge slack source) = %v, want a chip with no count", got)
	}

	priority := map[string]*int64{}
	for _, row := range payload.Priorities {
		priority[row.Priority] = row.Count
	}
	if got := priority["self"]; got == nil || *got != 150 {
		t.Fatalf("self = %v, want an exact 150", got)
	}
	if got := priority["noise"]; got == nil || *got != 1_900_000 {
		t.Fatalf("noise = %v, want the estimate", got)
	}
	if _, ok := priority["unclassified"]; ok {
		t.Fatalf("the sidebar must not offer the unclassified sentinel: %+v", payload.Priorities)
	}
	if payload.Total != 2_000_200 || payload.Oldest == "" || payload.Newest == "" || len(payload.Sync) != 1 {
		t.Fatalf("payload = %+v", payload)
	}

	calls := runner.callCount()
	fetch()
	if runner.callCount() != calls {
		t.Fatalf("a read inside the cache window must not re-query; calls %d -> %d", calls, runner.callCount())
	}
}

func TestTimelineChildQueriesCoverEveryEventTable(t *testing.T) {
	t.Parallel()
	// Keep the Go-side detail map aligned with the Python adapter registry:
	// every adapter source_table must have an entry (possibly empty).
	expected := []string{
		"gmail_messages", "slack_messages", "slack_files", "apple_messages",
		"whatsapp_messages", "ai_conversation_events", "apple_note_revisions",
		"marts_voice_memos_recordings", "calendar_events", "google_drive_files",
		"photo_assets", "contact_cards", "whoop_cycles", "whoop_recoveries",
		"whoop_sleeps", "whoop_workouts", "upstream_mutations",
		"upstream_mutation_requests", "agent_runs",
		"finance_transactions", "finance_observations", "manual_finance_documents",
	}
	for _, table := range expected {
		if _, ok := timelineChildQueries[table]; !ok {
			t.Fatalf("timelineChildQueries missing %s", table)
		}
	}
	if len(timelineChildQueries) != len(expected) {
		t.Fatalf("timelineChildQueries has %d entries, want %d", len(timelineChildQueries), len(expected))
	}
}

func TestTimelineDetailQueriesExposeEveryKnownRelationship(t *testing.T) {
	t.Parallel()
	apple := timelineChildQueries["apple_messages"]
	whatsapp := timelineChildQueries["whatsapp_messages"]
	joined := func(queries []timelineChildQuery) string {
		parts := make([]string, 0, len(queries))
		for _, query := range queries {
			parts = append(parts, query.name+" "+query.sql)
		}
		return strings.Join(parts, "\n")
	}
	appleSQL := joined(apple)
	for _, required := range []string{"content_type", "chats", "attachment_enrichments"} {
		if !strings.Contains(appleSQL, required) {
			t.Fatalf("Apple Messages detail queries missing %q: %s", required, appleSQL)
		}
	}
	if !strings.Contains(joined(whatsapp), "attachment_enrichments") {
		t.Fatalf("WhatsApp detail queries must expose attachment enrichment text")
	}
	if queries := timelineChildQueries["ai_conversation_events"]; len(queries) != 1 || queries[0].name != "events" {
		t.Fatalf("agent session detail must use one pageable event stream: %#v", queries)
	}
	for table, queries := range timelineChildQueries {
		for _, query := range queries {
			if strings.Contains(strings.ToUpper(query.sql), " LIMIT ") {
				t.Fatalf("%s/%s still has a fixed detail cap: %s", table, query.name, query.sql)
			}
		}
	}
}

func TestTimelineItemChildrenArePageable(t *testing.T) {
	t.Parallel()
	item := timelineEventRow("e1", 20, "2026-06-01T12:00:00Z")
	rows := make([]map[string]any, 0, 51)
	for i := 0; i < 51; i++ {
		rows = append(rows, map[string]any{"part_id": fmt.Sprintf("p-%02d", i)})
	}
	runner := &fakeTimelineRunner{argResults: map[string]query.RawResult{
		"FROM " + warehouse.SQLRelation("timeline_events"):   {Rows: []map[string]any{item}},
		"FROM " + warehouse.SQLRelation("gmail_attachments"): {Rows: rows},
		"row_to_json": {Rows: []map[string]any{{"row": `{"account":"z@x.test"}`}}},
	}}
	srv := newTimelineTestServer(t, runner)

	resp, body := timelineGET(t, srv, "/api/timeline/item?adapter=gmail_email&event_id=e1", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("item got %d: %s", resp.StatusCode, body)
	}
	var detail struct {
		Children     map[string][]map[string]any `json:"children"`
		ChildrenMeta map[string]struct {
			HasMore    bool `json:"has_more"`
			NextOffset int  `json:"next_offset"`
		} `json:"children_meta"`
	}
	if err := json.Unmarshal(body, &detail); err != nil {
		t.Fatal(err)
	}
	if len(detail.Children["attachments"]) != 50 || !detail.ChildrenMeta["attachments"].HasMore || detail.ChildrenMeta["attachments"].NextOffset != 50 {
		t.Fatalf("first attachment page = %#v, meta = %#v", detail.Children["attachments"], detail.ChildrenMeta["attachments"])
	}

	resp, body = timelineGET(t, srv, "/api/timeline/item/children?adapter=gmail_email&event_id=e1&child=attachments&offset=50", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("children got %d: %s", resp.StatusCode, body)
	}
	var page struct {
		Rows       []map[string]any `json:"rows"`
		HasMore    bool             `json:"has_more"`
		NextOffset int              `json:"next_offset"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Rows) != 50 || !page.HasMore || page.NextOffset != 100 {
		t.Fatalf("child page = %#v", page)
	}
	last := runner.call(runner.callCount() - 1)
	if !strings.Contains(last.SQL, "LIMIT $3 OFFSET $4") || fmt.Sprint(last.Args) != "[z@x.test m1 51 50]" {
		t.Fatalf("page query = %q args=%#v", last.SQL, last.Args)
	}
}

func TestParseTimelineCursor(t *testing.T) {
	t.Parallel()
	ts, seq, err := parseTimelineCursor("")
	if err != nil || ts != "infinity" || seq <= 0 {
		t.Fatalf("empty cursor: %v %v %v", ts, seq, err)
	}
	ts, seq, err = parseTimelineCursor("2026-06-01T11:00:00.123456Z|42")
	if err != nil || ts != "2026-06-01T11:00:00.123456Z" || seq != 42 {
		t.Fatalf("cursor parse: %v %v %v", ts, seq, err)
	}
	for _, bad := range []string{"x", "|1", "2026-06-01T11:00:00Z|", "nope|1"} {
		if _, _, err := parseTimelineCursor(bad); err == nil {
			t.Fatalf("cursor %q should be rejected", bad)
		}
	}
}

func TestTimelineChildRowsGetSignedMediaURLs(t *testing.T) {
	t.Parallel()
	item := timelineEventRow("e1", 20, "2026-06-01T12:00:00Z")
	item["adapter"] = "whatsapp_message"
	item["source_table"] = "whatsapp_messages"
	item["source_pk"] = `{"account": "z@x.test", "chat_id": "c1", "message_id": "wm1"}`
	runner := &fakeTimelineRunner{argResults: map[string]query.RawResult{
		"FROM " + warehouse.SQLRelation("timeline_events"): {Rows: []map[string]any{item}},
		"FROM " + warehouse.SQLRelation("whatsapp_media_items"): {Rows: []map[string]any{
			{"filename": "photo.jpg", "mime_type": "image/jpeg", "is_missing": int64(0), "storage_file_id": "blob123"},
			{"filename": "gone.jpg", "mime_type": "image/jpeg", "is_missing": int64(1), "storage_file_id": "blob999"},
			{"filename": "voice.caf", "mime_type": "application/octet-stream", "content_type": "audio/x-caf", "is_missing": int64(0), "storage_file_id": "audio123"},
		}},
		"row_to_json": {Rows: []map[string]any{{"row": `{"account":"z@x.test"}`}}},
	}}
	srv := newTimelineTestServer(t, runner)
	resp, body := timelineGET(t, srv, "/api/timeline/item?adapter=whatsapp_message&event_id=x", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d: %s", resp.StatusCode, body)
	}
	var payload struct {
		Children map[string][]map[string]any `json:"children"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	media := payload.Children["media"]
	if len(media) != 3 {
		t.Fatalf("media rows = %#v", media)
	}
	stored := media[0]
	url, _ := stored["media_url"].(string)
	if !strings.HasPrefix(url, timelineTestMediaBase+"/objects/blob123?exp=") || !strings.Contains(url, "&sig=") {
		t.Fatalf("media_url = %q", url)
	}
	if stored["media_kind"] != "image" {
		t.Fatalf("media_kind = %v", stored["media_kind"])
	}
	if _, ok := media[1]["media_url"]; ok {
		t.Fatalf("missing blob must not get a media_url: %#v", media[1])
	}
	if media[2]["media_kind"] != "audio" {
		t.Fatalf("normalized content_type must win over generic mime_type: %#v", media[2])
	}
}

func TestTimelineVoiceMemoGetsItemMedia(t *testing.T) {
	t.Parallel()
	item := timelineEventRow("e1", 20, "2026-06-01T12:00:00Z")
	item["adapter"] = "voice_memo"
	// One adapter over the conforming mart covers every voice source, so the
	// mart is what the row records as its source_table.
	item["source_table"] = "marts_voice_memos_recordings"
	item["source_pk"] = `{"source": "apple_voice_memos", "account": "z@x.test", "recording_id": "rec1"}`
	runner := &fakeTimelineRunner{argResults: map[string]query.RawResult{
		"FROM " + warehouse.SQLRelation("timeline_events"): {Rows: []map[string]any{item}},
		"row_to_json": {Rows: []map[string]any{
			{"row": `{"account":"z@x.test","recording_id":"rec1","storage_file_id":"audio42","content_type":"audio/mp4","filename":"standup.m4a"}`},
		}},
	}}
	srv := newTimelineTestServer(t, runner)
	resp, body := timelineGET(t, srv, "/api/timeline/item?adapter=voice_memo&event_id=x", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d: %s", resp.StatusCode, body)
	}
	var payload struct {
		ItemMedia map[string]any `json:"item_media"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.ItemMedia == nil {
		t.Fatalf("item_media missing: %s", body)
	}
	url, _ := payload.ItemMedia["media_url"].(string)
	if !strings.HasPrefix(url, timelineTestMediaBase+"/objects/audio42?exp=") {
		t.Fatalf("item media url = %q", url)
	}
	if payload.ItemMedia["media_kind"] != "audio" || payload.ItemMedia["filename"] != "standup.m4a" {
		t.Fatalf("item_media = %#v", payload.ItemMedia)
	}
}

func TestTimelinePhotoGetsItemMedia(t *testing.T) {
	t.Parallel()
	item := timelineEventRow("e1", 20, "2026-06-01T12:00:00Z")
	item["adapter"] = "photo"
	item["source_table"] = "photo_assets"
	item["source_pk"] = `{"photo_id": "ph1"}`
	runner := &fakeTimelineRunner{argResults: map[string]query.RawResult{
		"FROM " + warehouse.SQLRelation("timeline_events"): {Rows: []map[string]any{item}},
		"row_to_json": {Rows: []map[string]any{
			{"row": `{"photo_id":"ph1","thumbnail_storage_file_id":"thumb42","thumbnail_content_type":"image/jpeg","best_file_filename":"IMG_0001.HEIC"}`},
		}},
	}}
	srv := newTimelineTestServer(t, runner)
	resp, body := timelineGET(t, srv, "/api/timeline/item?adapter=photo&event_id=ph1", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d: %s", resp.StatusCode, body)
	}
	var payload struct {
		ItemMedia map[string]any `json:"item_media"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.ItemMedia == nil {
		t.Fatalf("item_media missing: %s", body)
	}
	url, _ := payload.ItemMedia["media_url"].(string)
	if !strings.HasPrefix(url, timelineTestMediaBase+"/objects/thumb42?exp=") {
		t.Fatalf("item media url = %q", url)
	}
	if payload.ItemMedia["media_kind"] != "image" {
		t.Fatalf("item_media = %#v", payload.ItemMedia)
	}
}

func TestTimelineMediaKindClassification(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"image/jpeg": "image", "image/heic": "image", "audio/mp4": "audio",
		"video/quicktime": "video", "application/pdf": "pdf", "text/plain": "file", "": "file",
	}
	for contentType, want := range cases {
		if got := timelineMediaKind(contentType); got != want {
			t.Fatalf("timelineMediaKind(%q) = %q, want %q", contentType, got, want)
		}
	}
}

func TestCapJSONStringsTruncates(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("a", 100)
	raw, err := truncateJSONStrings([]byte(`{"short":"ok","long":"`+long+`","nested":{"v":"`+long+`"}}`), 10)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if out["short"] != "ok" {
		t.Fatalf("short = %v", out["short"])
	}
	if !strings.HasSuffix(out["long"].(string), "… (truncated)") {
		t.Fatalf("long = %v", out["long"])
	}
}

// TestSlackReactionDetailResolvesReactorsAndRollsUpEmoji pins the promise the
// timeline coverage registry makes for slack_message_reactions. The table is
// registered `_detail("slack_messages")` — "surfaced through the detail view of
// their parent table's timeline events" — and its 4.4M rows of real signal
// about what Zach reacted to were reachable only as raw Slack user ids.
func TestSlackReactionDetailResolvesReactorsAndRollsUpEmoji(t *testing.T) {
	t.Parallel()
	reactions, ok := timelineChildByName(timelineChildQueries["slack_messages"], "reactions")
	if !ok {
		t.Fatal("slack_messages must expose a reactions detail collection")
	}
	// The join key is the reactions PK minus (reaction_name, user_id), which
	// is exactly what a slack timeline row's source_pk carries.
	if got := strings.Join(reactions.params, ","); got != "account,team_id,conversation_id,message_ts" {
		t.Fatalf("reactions params = %q", got)
	}
	if !strings.Contains(reactions.sql, warehouse.SQLRelation("slack_users")) {
		t.Fatal("reactions must resolve the reactor through slack_users, not report a raw Uxxxxxxx id")
	}
	// Slack keeps three names per user and in this corpus they genuinely
	// differ — a full name, an unrelated login handle, and a self-chosen
	// nickname — so all three are reported rather than one silently chosen.
	for _, column := range []string{"reacted_by", "handle", "display_name"} {
		if !strings.Contains(reactions.sql, column) {
			t.Fatalf("reactions must report %q distinctly: %s", column, reactions.sql)
		}
	}
	// Most-used emoji first: one production message carries 1,043 reaction
	// rows, so alphabetical order made the bounded first page an arbitrary
	// slice of whatever happened to sort first.
	if !strings.Contains(reactions.sql, "ORDER BY r.reaction_count DESC") {
		t.Fatalf("reactions must lead with the most-used emoji: %s", reactions.sql)
	}

	summary, ok := timelineChildByName(timelineChildQueries["slack_messages"], "reaction_summary")
	if !ok {
		t.Fatal("slack_messages must expose the per-emoji roll-up; a 50-row page of reactors cannot show it")
	}
	if !strings.Contains(summary.sql, "GROUP BY reaction_name") {
		t.Fatalf("reaction_summary must roll up per emoji: %s", summary.sql)
	}
	// Slack truncates a reaction's users[] at ~50, so the count it reports and
	// the number of reactors we hold are different facts and are named as such.
	if !strings.Contains(summary.sql, "reactors_known") {
		t.Fatalf("reaction_summary must not imply we know every reactor: %s", summary.sql)
	}
}

// TestSlackReactionDetailIsBounded guards the one property that makes this
// cheap enough to run on every Slack detail view.
func TestSlackReactionDetailIsBounded(t *testing.T) {
	t.Parallel()
	item := timelineEventRow("slack-1", 30, "2026-06-01T12:00:00Z")
	item["adapter"] = "slack_message"
	item["source"] = "slack"
	item["source_table"] = "slack_messages"
	item["source_pk"] = `{"account":"zrl","team_id":"T1","conversation_id":"C1","message_ts":"1.1"}`

	// More reactors than a page, as the real corpus has.
	rows := make([]map[string]any, 0, 60)
	for i := 0; i < 60; i++ {
		rows = append(rows, map[string]any{
			"reaction_name": "upvote", "reaction_count": int64(452),
			"reacted_by": fmt.Sprintf("Reactor %d", i), "handle": fmt.Sprintf("reactor%d", i),
			"display_name": "r", "user_id": fmt.Sprintf("U%03d", i),
		})
	}
	runner := &fakeTimelineRunner{argResults: map[string]query.RawResult{
		"FROM " + warehouse.SQLRelation("timeline_events"):         {Rows: []map[string]any{item}},
		"FROM " + warehouse.SQLRelation("slack_message_reactions"): {Rows: rows},
		"row_to_json": {Rows: []map[string]any{{"row": `{"text":"hi"}`}}},
	}}
	srv := newTimelineTestServer(t, runner)
	resp, body := timelineGET(t, srv, "/api/timeline/item?adapter=slack_message&event_id=slack-1", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d: %s", resp.StatusCode, body)
	}
	var payload struct {
		Children     map[string][]map[string]any `json:"children"`
		ChildrenMeta map[string]struct {
			HasMore    bool `json:"has_more"`
			NextOffset int  `json:"next_offset"`
		} `json:"children_meta"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if got := len(payload.Children["reactions"]); got != 50 {
		t.Fatalf("reactions page = %d rows, want the 50-row cap", got)
	}
	if !payload.ChildrenMeta["reactions"].HasMore {
		t.Fatal("a message with more reactors than a page must report has_more")
	}
	if payload.Children["reactions"][0]["reacted_by"] != "Reactor 0" {
		t.Fatalf("reactor name did not survive to the payload: %#v", payload.Children["reactions"][0])
	}
	for i := 0; i < runner.callCount(); i++ {
		call := runner.call(i)
		if strings.Contains(call.SQL, warehouse.SQLRelation("slack_message_reactions")) &&
			!strings.Contains(call.SQL, "LIMIT $") {
			t.Fatalf("reaction query ran unbounded: %s", call.SQL)
		}
	}
}

// TestTimelineChildPagingNormalizesRenamedSourceTables covers the half-failure
// the reactions work surfaced: handleItem resolved a pre-rename source_table
// but handleItemChildren did not, so "load more" 404'd on a detail view whose
// first page had just rendered fine.
func TestTimelineChildPagingNormalizesRenamedSourceTables(t *testing.T) {
	t.Parallel()
	legacy, current := "", ""
	for from, to := range warehouse.RenamedTimelineSourceTables {
		legacy, current = from, to
		break
	}
	if legacy == "" {
		t.Skip("no renamed source tables in the catalog")
	}
	children := timelineChildQueries[current]
	if len(children) == 0 {
		t.Skipf("%s has no child collections to page", current)
	}

	item := timelineEventRow("renamed-1", 31, "2026-06-01T12:00:00Z")
	item["source_table"] = legacy
	item["source_pk"] = `{"source":"claude_code","session_id":"s1"}`

	runner := &fakeTimelineRunner{argResults: map[string]query.RawResult{
		"FROM " + warehouse.SQLRelation("timeline_events"): {Rows: []map[string]any{item}},
	}}
	srv := newTimelineTestServer(t, runner)
	resp, body := timelineGET(t, srv,
		"/api/timeline/item/children?adapter=gmail_email&event_id=renamed-1&child="+children[0].name+"&offset=0", true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("paging a renamed source table got %d: %s", resp.StatusCode, body)
	}
}

func TestTimelineSourcesServeTheLastGoodCountsWhenARefreshFails(t *testing.T) {
	t.Parallel()
	runner := &statsTimelineRunner{
		stats:  []map[string]any{{"dimension": "total", "name": "", "count": int64(42)}},
		exact:  map[string]int64{},
		oldest: "2020-01-01T00:00:00Z",
		newest: "2026-11-11T00:00:00Z",
	}
	svc := newTimelineService(runner, runner, nil, slog.Default())
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		svc.handleSources(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}
	first := get("/api/timeline/sources")
	if first.Code != http.StatusOK {
		t.Fatalf("first read = %d: %s", first.Code, first.Body.String())
	}

	runner.mu.Lock()
	runner.fail = fmt.Errorf("canceling statement due to statement timeout")
	runner.mu.Unlock()
	refreshed := get("/api/timeline/sources?refresh=1")
	if refreshed.Code != http.StatusOK {
		t.Fatalf("a failed refresh with counts cached = %d, want the cached payload", refreshed.Code)
	}
	if refreshed.Body.String() != first.Body.String() {
		t.Fatalf("served %s, want the last good payload %s", refreshed.Body.String(), first.Body.String())
	}

	cold := newTimelineService(runner, runner, nil, slog.Default())
	recorder := httptest.NewRecorder()
	cold.handleSources(recorder, httptest.NewRequest(http.MethodGet, "/api/timeline/sources", nil))
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("a failure with nothing cached = %d, want 500", recorder.Code)
	}
}

func TestTimelineSourcesConcurrentRefreshesShareOneRebuild(t *testing.T) {
	t.Parallel()
	runner := &statsTimelineRunner{
		stats:  []map[string]any{{"dimension": "total", "name": "", "count": int64(42)}},
		exact:  map[string]int64{},
		oldest: "2020-01-01T00:00:00Z",
		newest: "2026-11-11T00:00:00Z",
		gate:   make(chan struct{}),
	}
	svc := newTimelineService(runner, runner, nil, slog.Default())
	const readers = 8
	var wg sync.WaitGroup
	codes := make([]int, readers)
	for i := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			recorder := httptest.NewRecorder()
			svc.handleSources(recorder, httptest.NewRequest(http.MethodGet, "/api/timeline/sources", nil))
			codes[i] = recorder.Code
		}()
	}
	// Let every reader reach the rebuild before the first one can finish it.
	deadline := time.Now().Add(5 * time.Second)
	for {
		runner.mu.Lock()
		started := 0
		for _, call := range runner.calls {
			if call.SQL == timelineCountStatsSQL {
				started++
			}
		}
		runner.mu.Unlock()
		if started >= 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	close(runner.gate)
	wg.Wait()

	statsCalls := 0
	for _, call := range runner.calls {
		if call.SQL == timelineCountStatsSQL {
			statsCalls++
		}
	}
	if statsCalls != 1 {
		t.Fatalf("%d concurrent readers ran %d rebuilds, want 1", readers, statsCalls)
	}
	for i, code := range codes {
		if code != http.StatusOK {
			t.Fatalf("reader %d got %d", i, code)
		}
	}
}
