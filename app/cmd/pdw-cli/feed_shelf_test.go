package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/leotaku/mobi/pdb"
)

func TestFeedShelfEndToEndWritesAZW3PrunesAndLogsUIEvent(t *testing.T) {
	origNow := feedShelfNow
	feedShelfNow = func() time.Time { return time.Date(2026, 12, 10, 19, 30, 0, 0, time.UTC) }
	t.Cleanup(func() { feedShelfNow = origNow })

	dir := t.TempDir()
	// Pre-populate 7 older shelf docs + 1 unrelated book so writing Dec 10 prunes Dec 03.
	for day := 3; day <= 9; day++ {
		name := fmt.Sprintf("pdw-feed-shelf-2026-12-%02d.azw3", day)
		if err := os.WriteFile(filepath.Join(dir, name), []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "PersonalBook.azw3"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}

	var postedEvents struct {
		Device string `json:"device"`
		Events []struct {
			EventID  string         `json:"event_id"`
			Type     string         `json:"type"`
			ItemID   string         `json:"item_id"`
			Metadata map[string]any `json:"metadata"`
		} `json:"events"`
	}
	eventsCalled := 0

	longHTML := func(label string) string {
		return "<p>" + label + " " + strings.Repeat("reading ", 700) + "</p>"
	}

	srv := newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/tools/feed_list":
			_, _ = io.WriteString(w, `{"data":{"count":4,"items":[`+
				`{"item_id":"picks:seen","source":"picks","title":"Already Seen","url":"https://seen.test/1","resurfaced":true,"engagement":{"impressions":2}},`+
				`{"item_id":"picks:short","source":"picks","title":"Too Short","url":"https://short.test/1","engagement":{"impressions":0}},`+
				`{"item_id":"picks:fail","source":"picks","title":"Reader Fails","url":"https://fail.test/1","engagement":{"impressions":0}},`+
				`{"item_id":"picks:good1","source":"picks","title":"Deep Essay One","site":"essay.test","url":"https://essay.test/1","metadata":{"why":"Matches your hardware interest"},"engagement":{"impressions":0}},`+
				`{"item_id":"picks:good2","source":"picks","title":"Deep Essay Two","site":"essay.test","url":"https://essay.test/2","metadata":{"why":"Long-form profile"},"engagement":{"impressions":0}}`+
				`]}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/feed/article":
			u := r.URL.Query().Get("url")
			switch u {
			case "https://short.test/1":
				_, _ = io.WriteString(w, `{"url":"https://short.test/1","title":"Too Short","words":250,"html":"<p>short</p>"}`)
			case "https://fail.test/1":
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = io.WriteString(w, `{"error":"no readable article on this page"}`)
			case "https://essay.test/1":
				resp, _ := json.Marshal(map[string]any{
					"url": u, "title": "Deep Essay One", "site": "essay.test", "words": 701, "html": longHTML("ESSAY_ONE"),
				})
				_, _ = w.Write(resp)
			case "https://essay.test/2":
				resp, _ := json.Marshal(map[string]any{
					"url": u, "title": "Deep Essay Two", "site": "essay.test", "words": 702, "html": longHTML("ESSAY_TWO"),
				})
				_, _ = w.Write(resp)
			default:
				t.Errorf("unexpected article fetch: %s", u)
				w.WriteHeader(http.StatusNotFound)
			}
		case r.Method == http.MethodPost && r.URL.Path == "/api/feed/events":
			eventsCalled++
			_, _ = io.WriteString(w, `{"accepted":1,"duplicates":0}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})

	out, stderr, code := runCLI(t, srv.URL, "", "feed", "shelf", "--dir", dir)
	if code != 0 {
		t.Fatalf("code=%d stderr=%s stdout=%s", code, stderr, out)
	}

	// Verify file written and parses as PalmDB BOOKMOBI.
	docPath := filepath.Join(dir, "pdw-feed-shelf-2026-12-10.azw3")
	raw, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read written shelf doc: %v", err)
	}
	if _, err := pdb.ReadDatabase(bytes.NewReader(raw)); err != nil {
		t.Fatalf("written shelf doc is not a valid PalmDB: %v", err)
	}

	// Verify Dec 03 was pruned, Dec 04..10 kept, and PersonalBook.azw3 untouched.
	if _, err := os.Stat(filepath.Join(dir, "pdw-feed-shelf-2026-12-03.azw3")); !os.IsNotExist(err) {
		t.Fatalf("expected 2026-12-03 shelf doc to be pruned")
	}
	if _, err := os.Stat(filepath.Join(dir, "pdw-feed-shelf-2026-12-04.azw3")); err != nil {
		t.Fatalf("expected 2026-12-04 shelf doc to be kept: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "PersonalBook.azw3")); err != nil {
		t.Fatalf("expected PersonalBook.azw3 to be preserved: %v", err)
	}

	// Verify exactly one ui kindle_shelf event posted, with no impression/item_id.
	if err := json.Unmarshal(srv.lastBody, &postedEvents); err != nil {
		t.Fatalf("decode posted events (%q): %v", string(srv.lastBody), err)
	}
	if eventsCalled != 1 || len(postedEvents.Events) != 1 {
		t.Fatalf("eventsCalled=%d len=%d, want 1", eventsCalled, len(postedEvents.Events))
	}
	ev := postedEvents.Events[0]
	if postedEvents.Device != "kindle" || ev.Type != "ui" || ev.ItemID != "" {
		t.Fatalf("unexpected event envelope: %+v", postedEvents)
	}
	if ev.Metadata["action"] != "kindle_shelf" || ev.Metadata["document"] != "pdw-feed-shelf-2026-12-10.azw3" {
		t.Fatalf("unexpected event metadata: %+v", ev.Metadata)
	}
	rawIDs, _ := ev.Metadata["item_ids"].([]any)
	if len(rawIDs) != 2 || rawIDs[0] != "picks:good1" || rawIDs[1] != "picks:good2" {
		t.Fatalf("unexpected item_ids: %#v", ev.Metadata["item_ids"])
	}
	if !strings.Contains(out, "Feed: Thu Dec 10") || !strings.Contains(out, "Deep Essay One") {
		t.Fatalf("unexpected stdout:\n%s", out)
	}
}

func TestFeedShelfDryRunDoesNotWriteOrPostEvent(t *testing.T) {
	origNow := feedShelfNow
	feedShelfNow = func() time.Time { return time.Date(2026, 12, 10, 19, 30, 0, 0, time.UTC) }
	t.Cleanup(func() { feedShelfNow = origNow })

	dir := t.TempDir()
	srv := newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/tools/feed_list":
			_, _ = io.WriteString(w, `{"data":{"count":1,"items":[`+
				`{"item_id":"picks:1","source":"picks","title":"Essay","site":"a.test","url":"https://a.test/1","engagement":{"impressions":0}}`+
				`]}}`)
		case "/api/feed/article":
			_, _ = io.WriteString(w, `{"url":"https://a.test/1","title":"Essay","words":750,"html":"<p>`+strings.Repeat("word ", 750)+`</p>"}`)
		case "/api/feed/events":
			t.Errorf("dry-run must not post feed events")
		}
	})

	out, stderr, code := runCLI(t, srv.URL, "", "feed", "shelf", "--dir", dir, "--dry-run", "--output", "json")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if _, err := os.Stat(filepath.Join(dir, "pdw-feed-shelf-2026-12-10.azw3")); !os.IsNotExist(err) {
		t.Fatalf("dry-run must not write shelf document")
	}
	if !strings.Contains(out, `"dry_run": true`) || !strings.Contains(out, `"event_logged": false`) {
		t.Fatalf("unexpected json output:\n%s", out)
	}
}

func TestFeedShelfUsesNewYorkDateForLateEveningUTC(t *testing.T) {
	origNow := feedShelfNow
	// 01:00 UTC on Fri Dec 11 is 20:00 EST on Thu Dec 10.
	feedShelfNow = func() time.Time { return time.Date(2026, 12, 11, 1, 0, 0, 0, time.UTC) }
	t.Cleanup(func() { feedShelfNow = origNow })

	dir := t.TempDir()
	srv := newStubServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/tools/feed_list":
			_, _ = io.WriteString(w, `{"data":{"count":1,"items":[`+
				`{"item_id":"picks:1","source":"picks","title":"Evening Essay","site":"a.test","url":"https://a.test/1","engagement":{"impressions":0}}`+
				`]}}`)
		case "/api/feed/article":
			_, _ = io.WriteString(w, `{"url":"https://a.test/1","title":"Evening Essay","words":750,"html":"<p>`+strings.Repeat("word ", 750)+`</p>"}`)
		case "/api/feed/events":
			_, _ = io.WriteString(w, `{"accepted":1,"duplicates":0}`)
		}
	})

	out, stderr, code := runCLI(t, srv.URL, "", "feed", "shelf", "--dir", dir, "--no-event", "--output", "json")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if _, err := os.Stat(filepath.Join(dir, "pdw-feed-shelf-2026-12-10.azw3")); err != nil {
		t.Fatalf("expected NY date filename pdw-feed-shelf-2026-12-10.azw3: %v", err)
	}
	if !strings.Contains(out, `"title": "Feed: Thu Dec 10"`) || !strings.Contains(out, `"document": "pdw-feed-shelf-2026-12-10.azw3"`) {
		t.Fatalf("unexpected output:\n%s", out)
	}

	// Explicit --tz UTC uses UTC date.
	outUTC, stderrUTC, codeUTC := runCLI(t, srv.URL, "", "feed", "shelf", "--dir", dir, "--tz", "UTC", "--dry-run", "--output", "json")
	if codeUTC != 0 {
		t.Fatalf("UTC code=%d stderr=%s", codeUTC, stderrUTC)
	}
	if !strings.Contains(outUTC, `"title": "Feed: Fri Dec 11"`) || !strings.Contains(outUTC, `"document": "pdw-feed-shelf-2026-12-11.azw3"`) {
		t.Fatalf("unexpected UTC output:\n%s", outUTC)
	}

	// Invalid --tz fails with exit 2 before contacting server.
	_, _, codeBad := runCLI(t, srv.URL, "", "feed", "shelf", "--dir", dir, "--tz", "Not/A_Zone")
	if codeBad != 2 {
		t.Fatalf("invalid tz exit = %d, want 2", codeBad)
	}
}
